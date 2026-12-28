#include <ydb/tests/functional/replication/ut_key_range_helpers/helpers.h>

using namespace NReplicationTest;
using namespace NReplicationTest::NKeyRange;

Y_UNIT_TEST_SUITE(ReplicationKeyRangeSchemaChanges)
{
    void CheckSchemaChangesAcrossTopicPartitionSplit(ESourceTable sourceTable)
    {
        // given
        constexpr size_t rowsPerTransaction = 40;
        constexpr size_t transactionsPerSchema = 5;
        MainTestCase testCase;
        CreateGlobalReplication(testCase, sourceTable);
        const auto topicPath = WaitReplicationTopicPath(testCase);
        size_t transactions = LoadUntilSplits(testCase, topicPath, rowsPerTransaction, sourceTable);
        CheckSourceTableShards(testCase, sourceTable);

        // when
        testCase.ExecuteDDL(Sprintf("ALTER TABLE `%s` ADD COLUMN Extra Uint64;", testCase.SourceTableName.data()));
        for (size_t written = 0; written < transactionsPerSchema; ++written, ++transactions) {
            UpsertTransaction(testCase, transactions, rowsPerTransaction, true);
            CheckReplicaTransactions(testCase, rowsPerTransaction);
        }

        // then
        WaitReplicaMatches(testCase, rowsPerTransaction);
        UNIT_ASSERT_VALUES_EQUAL(ReadSummary(testCase, testCase.TableName, rowsPerTransaction, "Extra").Sum,
            transactionsPerSchema * rowsPerTransaction);
        UNIT_ASSERT_VALUES_EQUAL(DescribeTable(testCase, testCase.TableName).GetColumns().size(), 4);

        // when
        testCase.ExecuteDDL(Sprintf("ALTER TABLE `%s` DROP COLUMN Extra;", testCase.SourceTableName.data()));
        for (size_t written = 0; written < transactionsPerSchema; ++written, ++transactions) {
            UpsertTransaction(testCase, transactions, rowsPerTransaction);
            CheckReplicaTransactions(testCase, rowsPerTransaction);
        }

        // then
        UNIT_ASSERT_VALUES_EQUAL(ReadSummary(testCase, testCase.SourceTableName, rowsPerTransaction).Rows,
            transactions * rowsPerTransaction);
        WaitReplicaMatches(testCase, rowsPerTransaction);
        UNIT_ASSERT_VALUES_EQUAL(DescribeTable(testCase, testCase.TableName).GetColumns().size(), 3);
        testCase.CheckReplicationState(TReplicationDescription::EState::Running);
        DropReplicationAndTables(testCase);
    }

    Y_UNIT_TEST(GlobalKeyRangeAppliesSchemaChangesAcrossTopicPartitionSplitOfSingleShardTable)
    {
        CheckSchemaChangesAcrossTopicPartitionSplit(ESourceTable::SingleShard);
    }

    Y_UNIT_TEST(GlobalKeyRangeAppliesSchemaChangesAcrossTopicPartitionSplitOfShardedTable)
    {
        CheckSchemaChangesAcrossTopicPartitionSplit(ESourceTable::Sharded);
    }
}
