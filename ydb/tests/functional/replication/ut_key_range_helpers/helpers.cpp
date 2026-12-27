#include "helpers.h"

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>
#include <util/string/cast.h>

namespace NReplicationTest::NKeyRange {

namespace {

TString GetTablePath(const std::string& table) {
    return TStringBuilder() << "/" << GetEnv("YDB_DATABASE") << "/" << table;
}

const char* GetTablePartitioning(ESourceTable sourceTable) {
    return sourceTable == ESourceTable::Sharded
        ? "AUTO_PARTITIONING_BY_SIZE = ENABLED, AUTO_PARTITIONING_PARTITION_SIZE_MB = 1"
        : "AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_BY_LOAD = DISABLED";
}

size_t CountSourceTableShards(MainTestCase& testCase) {
    return DescribeTable(testCase, testCase.SourceTableName,
        NYdb::NTable::TDescribeTableSettings().WithKeyShardBoundary(true)).GetKeyRanges().size();
}

TString MakeSummaryQuery(const std::string& table, const char* expression) {
    return Sprintf("SELECT TxId, COUNT(*) AS count, SUM(%s) AS sum FROM `%s` GROUP BY TxId;",
        expression, table.data());
}

TTableSummary ParseSummary(
    const NYdb::NQuery::TExecuteQueryResult& result, const std::string& table, size_t rowsPerTransaction)
{
    TTableSummary summary;
    auto parser = result.GetResultSetParser(0);
    while (parser.TryNextRow()) {
        const auto txId = parser.ColumnParser("TxId").GetOptionalUint64();
        const ui64 rows = parser.ColumnParser("count").GetUint64();
        UNIT_ASSERT_C(rows == rowsPerTransaction, "Table " << table << " shows transaction "
            << (txId ? ToString(*txId) : TString("NULL")) << " with " << rows << " of " << rowsPerTransaction
            << " rows");
        summary.Rows += rows;
        summary.Sum += parser.ColumnParser("sum").GetOptionalUint64().value_or(0);
    }
    return summary;
}

std::optional<TTableSummary> TryReadReplicaSummary(MainTestCase& testCase, size_t rowsPerTransaction) {
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(testCase.TableName, KeyChecksumExpression), false);
    if (!result.IsSuccess()) {
        return std::nullopt;
    }
    return ParseSummary(result, testCase.TableName, rowsPerTransaction);
}

void WaitStreamCreatorTopicSettings(MainTestCase& testCase, const TString& topicPath) {
    for (size_t attempt = 0; attempt < 60; ++attempt) {
        auto result = testCase.TopicClient.DescribeTopic(topicPath).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
        if (result.GetTopicDescription().GetPartitionWriteSpeedBytesPerSecond() == 10_MB) {
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("Replication has not configured the changefeed topic");
}

void AllowSingleTopicSplitUnderLightLoad(MainTestCase& testCase, const TString& topicPath) {
    WaitStreamCreatorTopicSettings(testCase, topicPath);
    NYdb::NTopic::TAlterTopicSettings settings;
    settings
        .BeginAlterPartitioningSettings()
            .MaxActivePartitions(2)
            .BeginAlterAutoPartitioningSettings()
                .UpUtilizationPercent(1)
                .StabilizationWindow(TDuration::Seconds(5))
            .EndAlterAutoPartitioningSettings()
        .EndAlterTopicPartitioningSettings();
    for (size_t attempt = 0; attempt < 60; ++attempt) {
        const auto result = testCase.TopicClient.AlterTopic(topicPath, settings).ExtractValueSync();
        if (result.GetStatus() != NYdb::EStatus::OVERLOADED) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToOneLineString());
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("The changefeed topic stayed under operation");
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

void CheckSourceTableShards(MainTestCase& testCase, ESourceTable sourceTable) {
    const size_t shards = CountSourceTableShards(testCase);
    if (sourceTable == ESourceTable::SingleShard) {
        UNIT_ASSERT_VALUES_EQUAL(shards, 1);
    } else {
        UNIT_ASSERT_C(shards > 1, "Source table has " << shards << " shards");
    }
}

TTableSummary ReadSummary(MainTestCase& testCase, const std::string& table, size_t rowsPerTransaction,
    const char* expression)
{
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(table, expression));
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return ParseSummary(result, table, rowsPerTransaction);
}

void CheckReplicaTransactions(MainTestCase& testCase, size_t rowsPerTransaction) {
    TryReadReplicaSummary(testCase, rowsPerTransaction);
}

void UpsertTransaction(MainTestCase& testCase, ui64 txId, size_t rows, bool withExtra) {
    TStringBuilder query;
    query << "$value = ListConcat(ListReplicate(\"x\", 20000));\n";
    query << "UPSERT INTO `" << testCase.SourceTableName << "` (Key, TxId, Value" << (withExtra ? ", Extra" : "") << ") VALUES ";
    for (size_t row = 0; row < rows; ++row) {
        query << (row ? ", " : "") << "(" << RandomNumber<ui64>() << "ul, " << txId << "ul, $value" << (withExtra ? ", 1ul" : "") << ")";
    }
    query << ";";
    auto result = testCase.ExecuteQuery(query);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void CreateGlobalReplication(MainTestCase& testCase, ESourceTable sourceTable) {
    const TString sourceTableDdl = TStringBuilder() << R"(
        CREATE TABLE `%s` (
            Key Uint64 NOT NULL,
            TxId Uint64,
            Value String,
            PRIMARY KEY (Key)
        ) WITH ()" << GetTablePartitioning(sourceTable) << R"();
    )";
    testCase.CreateSourceTable(std::string(sourceTableDdl.data(), sourceTableDdl.size()));
    testCase.ExecuteDDL(Sprintf(R"(
        CREATE ASYNC REPLICATION `%s` FOR `%s` AS `%s`
        WITH (CONNECTION_STRING = "grpc://%s", CONSISTENCY_LEVEL = "GLOBAL");
    )", testCase.ReplicationName.data(), testCase.SourceTableName.data(), testCase.TableName.data(),
            testCase.ConnectionString.data()));
}

size_t LoadUntilSplits(
    MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction, ESourceTable sourceTable)
{
    constexpr size_t maxTransactions = 600;
    AllowSingleTopicSplitUnderLightLoad(testCase, topicPath);
    bool tableSplit = sourceTable == ESourceTable::SingleShard;
    for (size_t transactions = 0;; ++transactions) {
        const bool topicSplit = CountActivePartitions(testCase, topicPath) > 1;
        tableSplit = tableSplit || CountSourceTableShards(testCase) > 1;
        if (topicSplit && tableSplit) {
            return transactions;
        }
        UNIT_ASSERT_C(transactions < maxTransactions,
            (topicSplit ? "Source table" : "Topic partition") << " has not split under load of "
            << maxTransactions << " transactions");
        UpsertTransaction(testCase, transactions, rowsPerTransaction);
        CheckReplicaTransactions(testCase, rowsPerTransaction);
    }
}

void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction) {
    const auto expected = ReadSummary(testCase, testCase.SourceTableName, rowsPerTransaction);
    std::optional<TTableSummary> actual;
    for (size_t wait = 0; wait < 300; ++wait) {
        actual = TryReadReplicaSummary(testCase, rowsPerTransaction);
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
