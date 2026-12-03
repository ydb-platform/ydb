#pragma once

#include <ydb/core/transfer/ut/common/utils.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NReplicationTest::NKeyRange {

enum class ESourceTable {
    SingleShard,
    Sharded,
};

NYdb::NTable::TTableDescription DescribeTable(MainTestCase& testCase, const std::string& table,
    const NYdb::NTable::TDescribeTableSettings& settings = {});

TString WaitReplicationTopicPath(MainTestCase& testCase);

size_t CountActivePartitions(MainTestCase& testCase, const TString& topicPath);

void WaitSourceTableShards(MainTestCase& testCase, ESourceTable sourceTable);

ui64 CountSourceRows(MainTestCase& testCase, size_t rowsPerTransaction);

ui64 ReadReplicaColumnSum(MainTestCase& testCase, size_t rowsPerTransaction, const char* column);

void UpsertTransaction(MainTestCase& testCase, ui64 txId, size_t rows, bool withExtra = false);

void CreateGlobalReplication(MainTestCase& testCase, ESourceTable sourceTable);

size_t LoadUntilTopicSplits(MainTestCase& testCase, const TString& topicPath, size_t rowsPerTransaction);

void WaitReplicaMatches(MainTestCase& testCase, size_t rowsPerTransaction);

void DropReplicationAndTables(MainTestCase& testCase);

}
