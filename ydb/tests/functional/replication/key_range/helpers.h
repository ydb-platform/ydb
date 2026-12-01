#pragma once

#include <ydb/core/transfer/ut/common/utils.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/algorithm.h>

namespace NReplicationTest::NKeyRange {

inline TString GetTablePath(const std::string& table) {
    return TStringBuilder() << "/" << GetEnv("YDB_DATABASE") << "/" << table;
}

inline NYdb::NTable::TTableDescription DescribeTable(MainTestCase& testCase, const std::string& table,
        const NYdb::NTable::TDescribeTableSettings& settings = {})
{
    NYdb::NTable::TTableClient client(testCase.Driver);
    auto session = client.GetSession().GetValueSync();
    UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
    auto result = session.GetSession().DescribeTable(GetTablePath(table), settings).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result.GetTableDescription();
}

inline TString WaitReplicationTopicPath(MainTestCase& testCase) {
    for (size_t attempt = 0; attempt < 60; ++attempt) {
        const auto changefeeds = DescribeTable(testCase, testCase.SourceTableName).GetChangefeedDescriptions();
        if (!changefeeds.empty()) {
            return GetTablePath(testCase.SourceTableName) + "/" + TString(changefeeds.front().GetName());
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("Replication has not created a changefeed");
    return {};
}

inline size_t CountActivePartitions(MainTestCase& testCase, const TString& topicPath) {
    auto result = testCase.TopicClient.DescribeTopic(topicPath).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
    return CountIf(result.GetTopicDescription().GetPartitions(), [](const auto& partition) {
        return partition.GetActive();
    });
}

inline size_t CountTablePartitions(MainTestCase& testCase) {
    return DescribeTable(testCase, testCase.SourceTableName,
        NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetKeyRanges().size();
}

inline size_t CountColumns(MainTestCase& testCase, const std::string& table) {
    return DescribeTable(testCase, table).GetColumns().size();
}

inline std::pair<ui64, ui64> ReadCountAndSum(MainTestCase& testCase, const std::string& table, const TString& expression) {
    auto result = testCase.ExecuteQuery(Sprintf(
        "SELECT COUNT(*) AS count, SUM(%s) AS sum FROM `%s`;", expression.data(), table.data()), false);
    if (!result.IsSuccess()) {
        return {Max<ui64>(), Max<ui64>()};
    }
    auto parser = result.GetResultSetParser(0);
    UNIT_ASSERT(parser.TryNextRow());
    return {parser.ColumnParser("count").GetUint64(), parser.ColumnParser("sum").GetOptionalUint64().value_or(0)};
}

inline std::pair<ui64, ui64> ReadCountAndChecksum(MainTestCase& testCase, const std::string& table) {
    return ReadCountAndSum(testCase, table, "Key % 1000003ul");
}

inline void UpsertTransaction(MainTestCase& testCase, size_t rows, bool withExtra = false) {
    TStringBuilder query;
    query << "$value = ListConcat(ListReplicate(\"x\", 20000));\n";
    query << "UPSERT INTO `" << testCase.SourceTableName << "` (Key, Value" << (withExtra ? ", Extra" : "") << ") VALUES ";
    for (size_t i = 0; i < rows; ++i) {
        query << (i ? ", " : "") << "(" << RandomNumber<ui64>() << "ul, $value" << (withExtra ? ", 1ul" : "") << ")";
    }
    query << ";";
    auto result = testCase.ExecuteQuery(query);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

inline void CreateGlobalReplication(MainTestCase& testCase, const TString& tablePartitioning) {
    const TString sourceTableDdl = TStringBuilder() << R"(
        CREATE TABLE `%s` (
            Key Uint64 NOT NULL,
            Value String,
            PRIMARY KEY (Key)
        ) WITH ()" << tablePartitioning << R"();
    )";
    testCase.CreateSourceTable(std::string(sourceTableDdl.data(), sourceTableDdl.size()));
    testCase.ExecuteDDL(Sprintf(R"(
        CREATE ASYNC REPLICATION `%s` FOR `%s` AS `%s`
        WITH (CONNECTION_STRING = "grpc://%s", CONSISTENCY_LEVEL = "GLOBAL");
    )", testCase.ReplicationName.data(), testCase.SourceTableName.data(), testCase.TableName.data(),
            testCase.ConnectionString.data()));
}

inline size_t LoadUntilTopicSplits(MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction) {
    size_t transactions = 0;
    for (; transactions < 240 && CountActivePartitions(testCase, topicPath) < 2; ++transactions) {
        UpsertTransaction(testCase, rowsPerTransaction);
        const auto [count, checksum] = ReadCountAndChecksum(testCase, testCase.TableName);
        Y_UNUSED(checksum);
        UNIT_ASSERT_C(count == Max<ui64>() || count % rowsPerTransaction == 0,
            "Replica shows a partial transaction before split: " << count);
    }
    UNIT_ASSERT_C(transactions < 240, "Topic partition has not split under load");
    return transactions;
}

template <typename TRead>
void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction, TRead read) {
    const auto expected = read(testCase.SourceTableName);
    std::pair<ui64, ui64> actual;
    for (size_t wait = 0; wait < 300 && actual != expected; ++wait) {
        actual = read(testCase.TableName);
        UNIT_ASSERT_C(actual.first == Max<ui64>() || actual.first % rowsPerTransaction == 0,
            "Replica shows a partial transaction: " << actual.first);
        if (actual != expected) {
            Sleep(TDuration::Seconds(1));
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(actual.first, expected.first);
    UNIT_ASSERT_VALUES_EQUAL(actual.second, expected.second);
}

inline void DropReplicationAndTables(MainTestCase& testCase) {
    testCase.DropReplication();
    testCase.DropSourceTable();
    testCase.ExecuteDDL(Sprintf("DROP TABLE `%s`;", testCase.TableName.data()));
}

}
