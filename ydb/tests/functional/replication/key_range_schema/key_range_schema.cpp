#include <ydb/tests/functional/replication/key_range/helpers.h>

using namespace NReplicationTest;
using namespace NReplicationTest::NKeyRange;

Y_UNIT_TEST_SUITE(ReplicationKeyRangeSchemaChanges)
{
    void CheckSchemaChangesAcrossTopicPartitionSplit(const TString& tablePartitioning)
    {
        // given
        constexpr size_t rowsPerTransaction = 40;
        constexpr size_t transactionsPerSchema = 5;
        MainTestCase testCase;
        CreateGlobalReplication(testCase, tablePartitioning);
        const auto topicPath = WaitReplicationTopicPath(testCase);
        size_t transactions = LoadUntilTopicSplits(testCase, topicPath, rowsPerTransaction);

        // when
        testCase.ExecuteDDL(Sprintf("ALTER TABLE `%s` ADD COLUMN Extra Uint64;", testCase.SourceTableName.data()));
        for (size_t i = 0; i < transactionsPerSchema; ++i, ++transactions) {
            UpsertTransaction(testCase, rowsPerTransaction, true);
        }

        // then
        WaitReplicaMatches(testCase, rowsPerTransaction, "Extra");
        UNIT_ASSERT_VALUES_EQUAL(DescribeTable(testCase, testCase.TableName).GetColumns().size(), 3);

        // when
        testCase.ExecuteDDL(Sprintf("ALTER TABLE `%s` DROP COLUMN Extra;", testCase.SourceTableName.data()));
        for (size_t i = 0; i < transactionsPerSchema; ++i, ++transactions) {
            UpsertTransaction(testCase, rowsPerTransaction);
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadCountAndSum(testCase, testCase.SourceTableName).first,
            transactions * rowsPerTransaction);
        WaitReplicaMatches(testCase, rowsPerTransaction);
        UNIT_ASSERT_VALUES_EQUAL(DescribeTable(testCase, testCase.TableName).GetColumns().size(), 2);
        testCase.CheckReplicationState(TReplicationDescription::EState::Running);
        DropReplicationAndTables(testCase);
    }

    Y_UNIT_TEST(GlobalKeyRangeAppliesSchemaChangesAcrossTopicPartitionSplitOfSingleShardTable)
    {
        CheckSchemaChangesAcrossTopicPartitionSplit(R"(
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED
            )");
    }

    Y_UNIT_TEST(GlobalKeyRangeAppliesSchemaChangesAcrossTopicPartitionSplitOfShardedTable)
    {
        CheckSchemaChangesAcrossTopicPartitionSplit(R"(
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1
            )");
    }
}
