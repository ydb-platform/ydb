#include "helpers.h"

#include <util/generic/algorithm.h>
#include <util/string/cast.h>

namespace NReplicationTest::NKeyRange {

namespace {

constexpr char KeyChecksumExpression[] = "Key % 1000003ul";

struct TTableSummary {
    ui64 Rows = 0;
    ui64 Sum = 0;
};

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

std::optional<TTableSummary> ReadReplicaSummary(
    MainTestCase& testCase, size_t rowsPerTransaction, const char* expression)
{
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(testCase.TableName, expression), false);
    if (!result.IsSuccess()) {
        return std::nullopt;
    }
    return ParseSummary(result, testCase.TableName, rowsPerTransaction);
}

TTableSummary ReadSourceSummary(MainTestCase& testCase, size_t rowsPerTransaction) {
    const auto result = testCase.ExecuteQuery(MakeSummaryQuery(testCase.SourceTableName, KeyChecksumExpression));
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    return ParseSummary(result, testCase.SourceTableName, rowsPerTransaction);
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

void WaitSourceTableShards(MainTestCase& testCase, ESourceTable sourceTable) {
    if (sourceTable == ESourceTable::SingleShard) {
        UNIT_ASSERT_VALUES_EQUAL(CountSourceTableShards(testCase), 1);
        return;
    }
    for (size_t attempt = 0; attempt < 120; ++attempt) {
        if (CountSourceTableShards(testCase) > 1) {
            return;
        }
        Sleep(TDuration::Seconds(1));
    }
    UNIT_FAIL("Source table has not split into several shards");
}

ui64 CountSourceRows(MainTestCase& testCase, size_t rowsPerTransaction) {
    return ReadSourceSummary(testCase, rowsPerTransaction).Rows;
}

ui64 ReadReplicaColumnSum(MainTestCase& testCase, size_t rowsPerTransaction, const char* column) {
    const auto summary = ReadReplicaSummary(testCase, rowsPerTransaction, column);
    UNIT_ASSERT_C(summary, "Replica read of column " << column << " has failed");
    return summary->Sum;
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

void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction) {
    const auto expected = ReadSourceSummary(testCase, rowsPerTransaction);
    std::optional<TTableSummary> actual;
    for (size_t wait = 0; wait < 300; ++wait) {
        actual = ReadReplicaSummary(testCase, rowsPerTransaction, KeyChecksumExpression);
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
