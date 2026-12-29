#pragma once

#include <ydb/core/transfer/ut/common/utils.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NReplicationTest::NKeyRange {

enum class ESourceTable {
    SingleShard,
    Sharded,
};

inline constexpr char KeyChecksumExpression[] = "Key % 1000003ul";

struct TTableSummary {
    ui64 Rows = 0;
    ui64 Sum = 0;
};

NYdb::NTable::TTableDescription DescribeTable(MainTestCase& testCase, const std::string& table,
    const NYdb::NTable::TDescribeTableSettings& settings = {});

TString WaitReplicationTopicPath(MainTestCase& testCase);

void AllowSingleTopicSplitUnderLightLoad(MainTestCase& testCase, const TString& topicPath);

size_t CountActivePartitions(MainTestCase& testCase, const TString& topicPath);

void CheckSourceTableShards(MainTestCase& testCase, ESourceTable sourceTable);

TTableSummary ReadSummary(MainTestCase& testCase, const std::string& table, size_t rowsPerTransaction,
    const char* expression = KeyChecksumExpression);

void CheckReplicaTransactions(MainTestCase& testCase, size_t rowsPerTransaction);

void UpsertTransaction(MainTestCase& testCase, ui64 txId, size_t rows, bool withExtra = false);

void CreateGlobalReplication(MainTestCase& testCase, ESourceTable sourceTable);

size_t LoadUntilSplits(
    MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction, ESourceTable sourceTable);

void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction);

void DropReplicationAndTables(MainTestCase& testCase);

}
