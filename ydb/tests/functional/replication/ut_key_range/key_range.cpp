#include <ydb/tests/functional/replication/ut_key_range_helpers/helpers.h>

using namespace NReplicationTest;
using namespace NReplicationTest::NKeyRange;

Y_UNIT_TEST_SUITE(ReplicationKeyRange)
{
    void CheckGlobalTransactionsAcrossTopicPartitionSplit(const TString& tablePartitioning, bool singleTableShard)
    {
        // given
        constexpr size_t rowsPerTransaction = 40;
        constexpr size_t transactionsAfterSplit = 5;
        MainTestCase testCase;
        CreateGlobalReplication(testCase, tablePartitioning);
        const auto topicPath = WaitReplicationTopicPath(testCase);
        UNIT_ASSERT_VALUES_EQUAL(CountActivePartitions(testCase, topicPath), 1);

        // when
        size_t transactions = LoadUntilTopicSplits(testCase, topicPath, rowsPerTransaction);
        if (singleTableShard) {
            UNIT_ASSERT_VALUES_EQUAL(CountSourceTableShards(testCase), 1);
        } else {
            WaitSourceTableSplit(testCase);
        }
        for (size_t i = 0; i < transactionsAfterSplit; ++i, ++transactions) {
            UpsertTransaction(testCase, transactions, rowsPerTransaction);
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadSourceSummary(testCase, rowsPerTransaction).Rows,
            transactions * rowsPerTransaction);
        WaitReplicaMatches(testCase, rowsPerTransaction);
        testCase.CheckReplicationState(TReplicationDescription::EState::Running);
        DropReplicationAndTables(testCase);
    }

    Y_UNIT_TEST(GlobalKeyRangeKeepsTransactionsWholeAcrossTopicPartitionSplit)
    {
        CheckGlobalTransactionsAcrossTopicPartitionSplit(R"(
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1
            )", false);
    }

    Y_UNIT_TEST(GlobalKeyRangeSplitsTopicPartitionOfSingleShardTable)
    {
        CheckGlobalTransactionsAcrossTopicPartitionSplit(R"(
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED
            )", true);
    }
}
