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

    constexpr ui64 VersionedRows = 40;

    void UpsertVersion(MainTestCase& testCase, ui64 version)
    {
        TStringBuilder query;
        query << "$value = ListConcat(ListReplicate(\"x\", 20000));\n";
        query << "UPSERT INTO `" << testCase.SourceTableName << "` (Key, Version, Value) VALUES ";
        for (ui64 key = 0; key < VersionedRows; ++key) {
            query << (key ? ", " : "") << "(" << key << "ul, " << version << "ul, $value)";
        }
        query << ";";
        const auto result = testCase.ExecuteQuery(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    bool IsTopicRead(MainTestCase& testCase, const TString& topicPath, ui64 messages)
    {
        const auto result = testCase.TopicClient.DescribeConsumer(topicPath, "replicationConsumer",
            NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).ExtractValueSync();
        if (!result.IsSuccess()) {
            return false;
        }
        ui64 written = 0;
        for (const auto& partition : result.GetConsumerDescription().GetPartitions()) {
            const auto& topicStats = partition.GetPartitionStats();
            const auto& consumerStats = partition.GetPartitionConsumerStats();
            if (!topicStats || !consumerStats || consumerStats->GetCommittedOffset() != topicStats->GetEndOffset()) {
                return false;
            }
            written += topicStats->GetEndOffset();
        }
        return written >= messages;
    }

    void WaitTopicRead(MainTestCase& testCase, const TString& topicPath, ui64 messages)
    {
        for (size_t wait = 0; wait < 300; ++wait) {
            if (IsTopicRead(testCase, topicPath, messages)) {
                return;
            }
            Sleep(TDuration::Seconds(1));
        }
        UNIT_FAIL("Replication has not read " << messages << " messages from the changefeed topic");
    }

    ui64 CountTopicMessages(MainTestCase& testCase, const TString& topicPath)
    {
        const auto result = testCase.TopicClient.DescribeTopic(topicPath,
            NYdb::NTopic::TDescribeTopicSettings().IncludeStats(true)).ExtractValueSync();
        if (!result.IsSuccess()) {
            return 0;
        }
        ui64 messages = 0;
        for (const auto& partition : result.GetTopicDescription().GetPartitions()) {
            if (const auto& stats = partition.GetPartitionStats()) {
                messages += stats->GetEndOffset();
            }
        }
        return messages;
    }

    void WaitTopicWritten(MainTestCase& testCase, const TString& topicPath, ui64 messages)
    {
        for (size_t wait = 0; wait < 300; ++wait) {
            if (CountTopicMessages(testCase, topicPath) >= messages) {
                return;
            }
            Sleep(TDuration::Seconds(1));
        }
        UNIT_FAIL("The changefeed topic has not received " << messages << " messages");
    }

    ui64 CountReplicaRows(MainTestCase& testCase, ui64 version)
    {
        const TString query = TStringBuilder() << "SELECT COUNT(*) AS count FROM `" << testCase.TableName
            << "` WHERE Version = " << version << "ul;";
        const auto result = testCase.ExecuteQuery(query);
        auto parser = result.GetResultSetParser(0);
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser("count").GetUint64();
    }

    Y_UNIT_TEST(RowKeyRangeKeepsLastVersionAcrossTopicPartitionSplit)
    {
        // given
        constexpr ui64 maxVersions = 600;
        MainTestCase testCase;
        testCase.CreateSourceTable(R"(
            CREATE TABLE `%s` (
                Key Uint64 NOT NULL,
                Version Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )");
        testCase.CreateReplication();
        const auto topicPath = WaitReplicationTopicPath(testCase);
        ui64 version = 1;
        UpsertVersion(testCase, version);
        WaitTopicRead(testCase, topicPath, VersionedRows);
        testCase.PauseReplication();
        testCase.CheckReplicationState(TReplicationDescription::EState::Paused);
        AllowSingleTopicSplitUnderLightLoad(testCase, topicPath);

        // when
        while (CountActivePartitions(testCase, topicPath) == 1) {
            UNIT_ASSERT_C(version < maxVersions, "Topic partition has not split under load of "
                << maxVersions << " versions");
            UpsertVersion(testCase, ++version);
        }
        UpsertVersion(testCase, ++version);
        WaitTopicWritten(testCase, topicPath, version * VersionedRows);
        testCase.ResumeReplication();

        // then
        WaitTopicRead(testCase, topicPath, version * VersionedRows);
        UNIT_ASSERT_VALUES_EQUAL(CountReplicaRows(testCase, version), VersionedRows);
        testCase.CheckReplicationState(TReplicationDescription::EState::Running);
        testCase.DropReplication();
        testCase.DropSourceTable();
    }
}
