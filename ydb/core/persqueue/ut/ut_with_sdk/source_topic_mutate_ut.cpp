#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/client.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/testlib/helpers.h>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <optional>

namespace NKikimr::NPersQueueTests {
namespace {

using namespace NYdb::NTopic;

const TString CONSUMER = "reader";
const TString REPLICATION_CONSUMER = "replicator";
const TString RESTRICTION_REASON = "Topic mutations are temporarily disabled";

enum class ERestriction {
    FeatureFlag,
    DatabaseReadOnly,
};

class TSourceTopicMutateEnv {
public:
    explicit TSourceTopicMutateEnv(ERestriction restriction, bool replicationConsumer = false)
        : Restriction(restriction)
        , Database(restriction == ERestriction::DatabaseReadOnly ? "/Root/ReadOnlyDatabase" : "/Root")
        , Setup("SourceTopicMutate", MakeSettings(restriction), false)
        , Topic(Database + "/source")
        , Driver(MakeDriverConfig())
        , Client(Driver)
    {
        if (replicationConsumer) {
            NYdb::NPersQueue::TPersQueueClient pqClient(Driver);
            const auto result = pqClient.CreateTopic(Topic, NYdb::NPersQueue::TCreateTopicSettings()
                .PartitionsCount(1)
                .ReadRules({
                    NYdb::NPersQueue::TReadRuleSettings().ConsumerName(CONSUMER),
                    NYdb::NPersQueue::TReadRuleSettings().ConsumerName(REPLICATION_CONSUMER),
                })
                .ReplicationConsumer(REPLICATION_CONSUMER)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return;
        }

        const auto result = Client.CreateTopic(Topic, TCreateTopicSettings()
            .BeginConfigurePartitioningSettings()
                .MinActivePartitions(1)
            .EndConfigurePartitioningSettings()
            .BeginAddConsumer(CONSUMER)
            .EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    TWriteSessionSettings WriteSettings() const {
        return TWriteSessionSettings().Path(Topic).PartitionId(0)
            .DirectWriteToPartition(Restriction == ERestriction::FeatureFlag)
            .ProducerId("producer").MessageGroupId("producer").Codec(ECodec::RAW)
            .RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy());
    }

    void Write(ui64 seqNo, NYdb::TTransactionBase* tx = nullptr) {
        auto writer = Client.CreateSimpleBlockingWriteSession(WriteSettings());
        const auto data = "message-" + ToString(seqNo);
        TWriteMessage message(data);
        message.SeqNo(seqNo);
        UNIT_ASSERT(writer->Write(std::move(message), tx, TDuration::Seconds(10)));
        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
    }

    void AssertOffsets(ui64 committedOffset, ui64 endOffset, const TString& consumer = CONSUMER) {
        auto reader = Client.CreateReadSession(TReadSessionSettings()
            .ConsumerName(consumer).AppendTopics(TTopicReadSettings(Topic))
            .RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        bool started = false;
        while (!started && TInstant::Now() < deadline) {
            UNIT_ASSERT_C(reader->WaitEvent().Wait(deadline - TInstant::Now()), "Read session did not start");
            auto event = reader->GetEvent(false);
            UNIT_ASSERT(event);
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                // Session offsets are authoritative, unlike cached Describe statistics.
                UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), committedOffset);
                UNIT_ASSERT_VALUES_EQUAL(start->GetEndOffset(), endOffset);
                start->Confirm();
                started = true;
            } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
        UNIT_ASSERT(started);
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
    }

    NActors::TTestActorRuntime& GetRuntime() {
        return Setup.GetRuntime();
    }

    void SetRestricted(bool restricted) {
        if (Restriction == ERestriction::DatabaseReadOnly) {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path(Database);
            request.set_data_read_only(restricted);
            request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);

            auto cms = Ydb::Cms::V1::CmsService::NewStub(
                grpc::CreateChannel(Setup.GetEndpoint(), grpc::InsecureChannelCredentials()));
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            context.AddMetadata("x-ydb-auth-ticket", "root@builtin");
            Ydb::Cms::AlterDatabaseResponse response;
            const auto status = cms->AlterDatabase(&context, request, &response);
            UNIT_ASSERT_C(status.ok(), status.error_message());
            UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
            return;
        }

        auto& runtime = GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableSourceTopicMutateRestricted(restricted);
        }
    }

private:
    static Tests::TServerSettings MakeSettings(ERestriction restriction) {
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.FeatureFlags.SetEnableSourceTopicMutateRestricted(false);
        if (restriction == ERestriction::DatabaseReadOnly) {
            settings.SetDynamicNodeCount(1);
        }
        return settings;
    }

    NYdb::TDriverConfig MakeDriverConfig() {
        auto config = Setup.MakeDriverConfig();
        if (Restriction == ERestriction::DatabaseReadOnly) {
            Tenants.emplace(Setup.GetServer().CleverServer.Get());
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path(Database);
            auto* storage = request.mutable_resources()->add_storage_units();
            // Use the existing pool kind so FullInit can create root tables before tenant creation.
            storage->set_unit_kind("test");
            storage->set_count(1);
            Tenants->CreateTenant(std::move(request));
            config.SetDatabase(Database).SetDiscoveryMode(NYdb::EDiscoveryMode::Off);
        }
        return config;
    }

    const ERestriction Restriction;
    const TString Database;
    NYdb::NTopic::NTests::TTopicSdkTestSetup Setup;
    std::optional<Tests::TTenants> Tenants;

public:
    const TString Topic;
    NYdb::TDriver Driver;
    TTopicClient Client;
};

TWriteSessionEvent::TEvent WaitWriteEvent(const std::shared_ptr<IWriteSession>& writer) {
    UNIT_ASSERT_C(writer->WaitEvent().Wait(TDuration::Seconds(30)), "Timed out waiting for write session event");
    auto event = writer->GetEvent(false);
    UNIT_ASSERT(event);
    return std::move(*event);
}

TContinuationToken WaitReady(const std::shared_ptr<IWriteSession>& writer) {
    for (;;) {
        auto event = WaitWriteEvent(writer);
        if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&event)) {
            return std::move(ready->ContinuationToken);
        }
        if (auto* closed = std::get_if<TSessionClosedEvent>(&event)) {
            UNIT_FAIL(closed->DebugString());
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TSourceTopicMutateRestricted) {
    Y_UNIT_TEST_TWIN(ReplicationConsumerCommitsWithClientModificationsDisabled, largeMessage) {
        TSourceTopicMutateEnv env(ERestriction::FeatureFlag, true);
        auto writer = env.Client.CreateSimpleBlockingWriteSession(env.WriteSettings());
        const TString data(largeMessage ? 600 * 1024 : 16, 'x');
        UNIT_ASSERT(writer->Write(data, 1));
        UNIT_ASSERT(writer->Write(data, 2));
        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));

        auto& runtime = env.GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableClientModifications(false);
        }

        const auto settings = TCommitOffsetSettings().ClientTimeout(TDuration::Seconds(10));
        const auto rejected = env.Client.CommitOffset(env.Topic, 0, CONSUMER, 1, settings).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED,
            rejected.GetIssues().ToString());
        env.AssertOffsets(0, 2, CONSUMER);

        const auto committed = env.Client.CommitOffset(env.Topic, 0, REPLICATION_CONSUMER, 1, settings).GetValueSync();
        UNIT_ASSERT_C(committed.IsSuccess(), committed.GetIssues().ToString());
        env.AssertOffsets(1, 2, REPLICATION_CONSUMER);

        auto reader = env.Client.CreateReadSession(TReadSessionSettings()
            .ConsumerName(REPLICATION_CONSUMER).AppendTopics(TTopicReadSettings(env.Topic))
            .RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        bool acknowledged = false;
        while (!acknowledged && TInstant::Now() < deadline) {
            UNIT_ASSERT_C(reader->WaitEvent().Wait(deadline - TInstant::Now()), "Commit was not acknowledged");
            auto event = reader->GetEvent(false);
            UNIT_ASSERT(event);
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), 1);
                start->Confirm();
            } else if (auto* received = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                received->Commit();
            } else if (auto* ack = std::get_if<NYdb::NTopic::TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(ack->GetCommittedOffset(), 2);
                acknowledged = true;
            } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
        UNIT_ASSERT(acknowledged);
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
        env.AssertOffsets(2, 2, REPLICATION_CONSUMER);
    }

    void CheckRejectOrdinaryWrite(ERestriction restriction) {
        TSourceTopicMutateEnv env(restriction);
        auto writer = env.Client.CreateWriteSession(env.WriteSettings());
        writer->Write(WaitReady(writer), "before-restriction", 1);
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(TDuration::Seconds(30)));
        UNIT_ASSERT(flushed.GetValue());
        env.AssertOffsets(0, 1);

        auto token = WaitReady(writer);
        env.SetRestricted(true);
        writer->Write(std::move(token), "must-not-be-written", 2);

        bool closed = false;
        while (!closed) {
            auto event = WaitWriteEvent(writer);
            if (auto* result = std::get_if<TSessionClosedEvent>(&event)) {
                UNIT_ASSERT_VALUES_EQUAL_C(result->GetStatus(), NYdb::EStatus::UNAVAILABLE, result->DebugString());
                UNIT_ASSERT_STRING_CONTAINS(result->GetIssues().ToString(), RESTRICTION_REASON);
                closed = true;
            } else if (auto* acks = std::get_if<TWriteSessionEvent::TAcksEvent>(&event)) {
                for (const auto& ack : acks->Acks) {
                    UNIT_ASSERT_C(ack.SeqNo != 2 || ack.State == TWriteSessionEvent::TWriteAck::EES_DISCARDED,
                        "Restricted write was acknowledged");
                }
            }
        }
        env.AssertOffsets(0, 1);
    }

    Y_UNIT_TEST(RejectOrdinaryWriteAfterEnablingFlag) {
        CheckRejectOrdinaryWrite(ERestriction::FeatureFlag);
    }

    Y_UNIT_TEST(RejectOrdinaryWriteAfterSettingDatabaseReadOnly) {
        CheckRejectOrdinaryWrite(ERestriction::DatabaseReadOnly);
    }

    void CheckRejectOffsetCommit(ERestriction restriction) {
        TSourceTopicMutateEnv env(restriction);
        env.Write(1);
        env.Write(2);
        const auto initial = env.Client.CommitOffset(env.Topic, 0, CONSUMER, 1).GetValueSync();
        UNIT_ASSERT_C(initial.IsSuccess(), initial.GetIssues().ToString());
        env.AssertOffsets(1, 2);

        env.SetRestricted(true);
        const auto rejected = env.Client.CommitOffset(env.Topic, 0, CONSUMER, 2,
            TCommitOffsetSettings().ClientTimeout(TDuration::Seconds(10))).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::UNAVAILABLE, rejected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), RESTRICTION_REASON);
        env.AssertOffsets(1, 2);
    }

    Y_UNIT_TEST(RejectOffsetCommitAfterEnablingFlag) {
        CheckRejectOffsetCommit(ERestriction::FeatureFlag);
    }

    Y_UNIT_TEST(RejectOffsetCommitAfterSettingDatabaseReadOnly) {
        CheckRejectOffsetCommit(ERestriction::DatabaseReadOnly);
    }

    void CheckAllowOnlyReplicationOffsetCommit(ERestriction restriction) {
        TSourceTopicMutateEnv env(restriction, true);
        env.Write(1);
        env.Write(2);
        const auto commitSettings = TCommitOffsetSettings().ClientTimeout(TDuration::Seconds(10));
        for (const auto& consumer : {CONSUMER, REPLICATION_CONSUMER}) {
            const auto initial = env.Client.CommitOffset(env.Topic, 0, consumer, 1, commitSettings).GetValueSync();
            UNIT_ASSERT_C(initial.IsSuccess(), initial.GetIssues().ToString());
            env.AssertOffsets(1, 2, consumer);
        }

        env.SetRestricted(true);
        const auto rejected = env.Client.CommitOffset(env.Topic, 0, CONSUMER, 2, commitSettings).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::UNAVAILABLE, rejected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), RESTRICTION_REASON);
        env.AssertOffsets(1, 2, CONSUMER);

        const auto committed = env.Client.CommitOffset(env.Topic, 0, REPLICATION_CONSUMER, 2, commitSettings).GetValueSync();
        UNIT_ASSERT_C(committed.IsSuccess(), committed.GetIssues().ToString());
        env.AssertOffsets(2, 2, REPLICATION_CONSUMER);

        env.SetRestricted(false);
        const auto resumed = env.Client.CommitOffset(env.Topic, 0, CONSUMER, 2, commitSettings).GetValueSync();
        UNIT_ASSERT_C(resumed.IsSuccess(), resumed.GetIssues().ToString());
        env.AssertOffsets(2, 2, CONSUMER);
    }

    Y_UNIT_TEST(AllowOnlyReplicationOffsetCommitAfterEnablingFlag) {
        CheckAllowOnlyReplicationOffsetCommit(ERestriction::FeatureFlag);
    }

    Y_UNIT_TEST(AllowOnlyReplicationOffsetCommitAfterSettingDatabaseReadOnly) {
        CheckAllowOnlyReplicationOffsetCommit(ERestriction::DatabaseReadOnly);
    }

    void CheckAbortTransaction(ERestriction restriction) {
        TSourceTopicMutateEnv env(restriction);
        NYdb::NQuery::TQueryClient queryClient(env.Driver);
        const auto sessionResult = queryClient.GetSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto beginTx = [&] {
            const auto result = session.BeginTransaction(NYdb::NQuery::TTxSettings()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetTransaction();
        };

        auto committedTx = beginTx();
        env.Write(1, &committedTx);
        const auto committed = committedTx.Commit().GetValueSync();
        UNIT_ASSERT_C(committed.IsSuccess(), committed.GetIssues().ToString());
        env.AssertOffsets(0, 1);

        auto abortedTx = beginTx();
        // Wait for the SDK write acknowledgement before restricting mutations:
        // the failure must come from transaction commit, not from staging data.
        env.Write(2, &abortedTx);
        env.SetRestricted(true);
        const auto aborted = abortedTx.Commit().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(aborted.GetStatus(), NYdb::EStatus::ABORTED, aborted.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(aborted.GetIssues().ToString(), RESTRICTION_REASON);
        env.AssertOffsets(0, 1);
    }

    Y_UNIT_TEST(AbortTransactionAfterEnablingFlag) {
        CheckAbortTransaction(ERestriction::FeatureFlag);
    }

    Y_UNIT_TEST(AbortTransactionAfterSettingDatabaseReadOnly) {
        CheckAbortTransaction(ERestriction::DatabaseReadOnly);
    }
}

} // namespace NKikimr::NPersQueueTests
