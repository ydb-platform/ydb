#include <ydb/tests/functional/replication/ut_key_range_helpers/helpers.h>

using namespace NReplicationTest;
using namespace NReplicationTest::NKeyRange;

Y_UNIT_TEST_SUITE(ReplicationKeyRange)
{
    void CheckGlobalTransactionsAcrossTopicPartitionSplit(ESourceTable sourceTable)
    {
        // given
        constexpr size_t rowsPerTransaction = 40;
        constexpr size_t transactionsAfterSplit = 5;
        MainTestCase testCase;
        CreateGlobalReplication(testCase, sourceTable);
        const auto topicPath = WaitReplicationTopicPath(testCase);
        UNIT_ASSERT_VALUES_EQUAL(CountActivePartitions(testCase, topicPath), 1);

        // when
        size_t transactions = LoadUntilSplits(testCase, topicPath, rowsPerTransaction, sourceTable);
        CheckSourceTableShards(testCase, sourceTable);
        for (size_t written = 0; written < transactionsAfterSplit; ++written, ++transactions) {
            UpsertTransaction(testCase, transactions, rowsPerTransaction);
            CheckReplicaTransactions(testCase, rowsPerTransaction);
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadSummary(testCase, testCase.SourceTableName, rowsPerTransaction).Rows,
            transactions * rowsPerTransaction);
        WaitReplicaMatches(testCase, rowsPerTransaction);
        testCase.CheckReplicationState(TReplicationDescription::EState::Running);
        DropReplicationAndTables(testCase);
    }

    Y_UNIT_TEST(GlobalKeyRangeKeepsTransactionsWholeAcrossTopicPartitionSplit)
    {
        CheckGlobalTransactionsAcrossTopicPartitionSplit(ESourceTable::Sharded);
    }

    Y_UNIT_TEST(GlobalKeyRangeSplitsTopicPartitionOfSingleShardTable)
    {
        CheckGlobalTransactionsAcrossTopicPartitionSplit(ESourceTable::SingleShard);
    }
}
