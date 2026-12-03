#pragma once

#include <ydb/core/transfer/ut/common/utils.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NReplicationTest::NKeyRange {

inline constexpr char KeyChecksumExpression[] = "Key % 1000003ul";

struct TTableSummary {
    ui64 Rows = 0;
    ui64 Sum = 0;
    ui64 PartialTransactions = 0;
};

NYdb::NTable::TTableDescription DescribeTable(MainTestCase& testCase, const std::string& table,
    const NYdb::NTable::TDescribeTableSettings& settings = {});

TString WaitReplicationTopicPath(MainTestCase& testCase);

size_t CountActivePartitions(MainTestCase& testCase, const TString& topicPath);

size_t CountSourceTableShards(MainTestCase& testCase);

void WaitSourceTableSplit(MainTestCase& testCase);

TTableSummary ReadSourceSummary(
    MainTestCase& testCase, size_t rowsPerTransaction, const char* expression = KeyChecksumExpression);

void UpsertTransaction(MainTestCase& testCase, ui64 txId, size_t rows, bool withExtra = false);

void CreateGlobalReplication(MainTestCase& testCase, const TString& tablePartitioning);

size_t LoadUntilTopicSplits(MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction);

void WaitReplicaMatches(
    MainTestCase& testCase, size_t rowsPerTransaction, const char* expression = KeyChecksumExpression);

void DropReplicationAndTables(MainTestCase& testCase);

}
