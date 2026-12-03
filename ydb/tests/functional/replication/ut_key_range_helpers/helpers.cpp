#include "helpers.h"

#include <util/generic/algorithm.h>

namespace NReplicationTest::NKeyRange {

namespace {

TString GetTablePath(const std::string& table) {
    return TStringBuilder() << "/" << GetEnv("YDB_DATABASE") << "/" << table;
}

TString MakeSummaryQuery(const std::string& table, const char* expression) {
    return Sprintf("SELECT COUNT(*) AS count, SUM(%s) AS sum FROM `%s` GROUP BY TxId;", expression, table.data());
}

TTableSummary ParseSummary(const NYdb::NQuery::TExecuteQueryResult& result, size_t rowsPerTransaction) {
    TTableSummary summary;
    auto parser = result.GetResultSetParser(0);
    while (parser.TryNextRow()) {
        const ui64 rows = parser.ColumnParser("count").GetUint64();
        summary.Rows += rows;
        summary.Sum += parser.ColumnParser("sum").GetOptionalUint64().value_or(0);
        if (rows != rowsPerTransaction) {
            ++summary.PartialTransactions;
        }
    }
    return summary;
}

std::optional<TTableSummary> ReadReplicaSummary(
    MainTestCase& testCase, size_t rowsPerTransaction, const char* expression)
{
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(testCase.TableName, expression), false);
    if (!result.IsSuccess()) {
        return std::nullopt;
    }
    const auto summary = ParseSummary(result, rowsPerTransaction);
    UNIT_ASSERT_VALUES_EQUAL_C(summary.PartialTransactions, 0, "Replica shows partially applied transactions");
    return summary;
}

}

NYdb::NTable::TTableDescription DescribeTable(MainTestCase& testCase, const std::string& table,
    const NYdb::NTable::TDescribeTableSettings& settings)
{
    NYdb::NTable::TTableClient client(testCase.Driver);
    auto session = client.GetSession().GetValueSync();
    UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
    auto result = session.GetSession().DescribeTable(GetTablePath(table), settings).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return result.GetTableDescription();
}

TString WaitReplicationTopicPath(MainTestCase& testCase) {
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

size_t CountActivePartitions(MainTestCase& testCase, const TString& topicPath) {
    auto result = testCase.TopicClient.DescribeTopic(topicPath).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
    return CountIf(result.GetTopicDescription().GetPartitions(), [](const auto& partition) {
        return partition.GetActive();
    });
}

size_t CountSourceTableShards(MainTestCase& testCase) {
    return DescribeTable(testCase, testCase.SourceTableName,
        NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetKeyRanges().size();
}

void WaitSourceTableSplit(MainTestCase& testCase) {
    for (size_t attempt = 0; attempt < 120; ++attempt) {
        if (CountSourceTableShards(testCase) > 1) {
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("Source table has not split into several shards");
}

TTableSummary ReadSourceSummary(MainTestCase& testCase, size_t rowsPerTransaction, const char* expression) {
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(testCase.SourceTableName, expression));
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    const auto summary = ParseSummary(result, rowsPerTransaction);
    UNIT_ASSERT_VALUES_EQUAL_C(summary.PartialTransactions, 0, "Source table has transactions of unexpected size");
    return summary;
}

void UpsertTransaction(MainTestCase& testCase, ui64 txId, size_t rows, bool withExtra) {
    TStringBuilder query;
    query << "$value = ListConcat(ListReplicate(\"x\", 20000));\n";
    query << "UPSERT INTO `" << testCase.SourceTableName << "` (Key, TxId, Value" << (withExtra ? ", Extra" : "") << ") VALUES ";
    for (size_t i = 0; i < rows; ++i) {
        query << (i ? ", " : "") << "(" << RandomNumber<ui64>() << "ul, " << txId << "ul, $value" << (withExtra ? ", 1ul" : "") << ")";
    }
    query << ";";
    auto result = testCase.ExecuteQuery(query);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void CreateGlobalReplication(MainTestCase& testCase, const TString& tablePartitioning) {
    const TString sourceTableDdl = TStringBuilder() << R"(
        CREATE TABLE `%s` (
            Key Uint64 NOT NULL,
            TxId Uint64,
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

size_t LoadUntilTopicSplits(MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction) {
    constexpr size_t maxTransactions = 600;
    size_t transactions = 0;
    for (; transactions < maxTransactions && CountActivePartitions(testCase, topicPath) < 2; ++transactions) {
        UpsertTransaction(testCase, transactions, rowsPerTransaction);
        ReadReplicaSummary(testCase, rowsPerTransaction, KeyChecksumExpression);
    }
    UNIT_ASSERT_C(transactions < maxTransactions, "Topic partition has not split under load");
    return transactions;
}

void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction, const char* expression) {
    const auto expected = ReadSourceSummary(testCase, rowsPerTransaction, expression);
    std::optional<TTableSummary> actual;
    for (size_t wait = 0; wait < 300; ++wait) {
        actual = ReadReplicaSummary(testCase, rowsPerTransaction, expression);
        if (actual && actual->Rows == expected.Rows && actual->Sum == expected.Sum) {
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_ASSERT_C(actual, "Replica read has failed");
    UNIT_ASSERT_VALUES_EQUAL(actual->Rows, expected.Rows);
    UNIT_ASSERT_VALUES_EQUAL(actual->Sum, expected.Sum);
}

void DropReplicationAndTables(MainTestCase& testCase) {
    testCase.DropReplication();
    testCase.DropSourceTable();
    testCase.DropTable();
}

}
