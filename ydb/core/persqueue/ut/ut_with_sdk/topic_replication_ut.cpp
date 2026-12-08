#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/mlp/ut/common/common.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/persqueue/ut/common/autoscaling_ut_common.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

#include <library/cpp/http/simple/http_client.h>
#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <util/stream/str.h>
#include <util/system/mutex.h>

#include <chrono>

namespace NKikimr::NPersQueueTests {
namespace {

class TObservedMirrorReaderFactory : public NPQ::TPersQueueMirrorReaderFactory {
public:
    std::shared_ptr<NYdb::NTopic::IReadSession> GetReadSession(
        const NKikimrPQ::TMirrorPartitionConfig& config,
        ui32 partition,
        std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory,
        ui64 maxMemoryUsageBytes,
        TMaybe<TLog> logger = Nothing()) const override
    {
        auto session = TPersQueueMirrorReaderFactory::GetReadSession(
            config, partition, std::move(credentialsProviderFactory), maxMemoryUsageBytes, std::move(logger));
        auto released = NThreading::NewPromise<void>();
        {
            TGuard<TMutex> guard(Mutex);
            SessionReleased = released;
        }
        // Keep the real SDK session, but signal when the mirrorer releases it.
        auto* ptr = session.get();
        return std::shared_ptr<NYdb::NTopic::IReadSession>(ptr,
            [session = std::move(session), released](auto*) mutable {
                session.reset();
                released.SetValue();
            });
    }

    NThreading::TFuture<void> GetSessionReleasedFuture() const {
        TGuard<TMutex> guard(Mutex);
        return SessionReleased.GetFuture();
    }

private:
    mutable TMutex Mutex;
    mutable NThreading::TPromise<void> SessionReleased = NThreading::NewPromise<void>();
};

class TTopicReplicationEnv {
public:
    // The factory must outlive the server and its mirrorer actors.
    std::shared_ptr<NPQ::TPersQueueMirrorReaderFactory> Factory;
    NYdb::NTopic::NTests::TTopicSdkTestSetup Setup;
    NYdb::TDriver Driver;
    NYdb::NTopic::TTopicClient Client;
    std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> Stub;

    explicit TTopicReplicationEnv(
        bool useTopicApi = false,
        const Tests::TServerSettings& settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings(),
        std::shared_ptr<NPQ::TPersQueueMirrorReaderFactory> factory = std::make_shared<NPQ::TPersQueueMirrorReaderFactory>())
        : Factory(std::move(factory))
        , Setup("TopicReplication", settings, false)
        , Driver(Setup.MakeDriverConfig())
        , Client(Driver)
        , Stub(Ydb::PersQueue::V1::PersQueueService::NewStub(grpc::CreateChannel(
            Setup.GetEndpoint(), grpc::InsecureChannelCredentials())))
        , UseTopicApi(useTopicApi)
    {
        auto& runtime = Setup.GetRuntime();
        Factory->Initialize(runtime.GetAnyNodeActorSystem(), runtime.GetAppData().PQConfig.GetMirrorConfig().GetPQLibSettings());
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).PersQueueMirrorReaderFactory = Factory.get();
        }
    }

    void Create(const TString& path, bool replicationConsumer) {
        if (UseTopicApi) {
            NYdb::NTopic::TCreateTopicSettings settings;
            settings.PartitioningSettings(1, 1)
                .RetentionPeriod(TDuration::Days(1))
                .SetSupportedCodecs({NYdb::NTopic::ECodec::RAW});
            for (const auto* name : {"reader", "replicator"}) {
                settings.BeginAddConsumer(name)
                    .SetSupportedCodecs({NYdb::NTopic::ECodec::RAW})
                    .EndAddConsumer();
            }
            if (replicationConsumer) {
                settings.AddAttribute("_ydb_replication_consumer", "replicator");
            }
            const auto result = Client.CreateTopic(path, settings).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return;
        }

        Ydb::PersQueue::V1::CreateTopicRequest request;
        request.set_path(path);
        auto* settings = request.mutable_settings();
        settings->set_partitions_count(1);
        settings->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
        settings->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
        settings->add_supported_codecs(Ydb::PersQueue::V1::CODEC_RAW);
        for (const auto* name : {"reader", "replicator"}) {
            auto* rule = settings->add_read_rules();
            rule->set_consumer_name(name);
            rule->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            rule->add_supported_codecs(Ydb::PersQueue::V1::CODEC_RAW);
        }
        if (replicationConsumer) {
            (*settings->mutable_attributes())["_ydb_replication_consumer"] = "replicator";
        }
        grpc::ClientContext context;
        InitContext(context);
        Ydb::PersQueue::V1::CreateTopicResponse response;
        UNIT_ASSERT(Stub->CreateTopic(&context, request, &response).ok());
        AssertSuccess(response.operation());
    }

    void AssertReplicationConsumer(const TString& path) {
        if (UseTopicApi) {
            const auto result = Client.DescribeTopic(path).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& attributes = result.GetTopicDescription().GetAttributes();
            const auto it = attributes.find("_ydb_replication_consumer");
            UNIT_ASSERT_C(it != attributes.end(), "Missing replication consumer attribute for " << path);
            UNIT_ASSERT_VALUES_EQUAL(it->second, "replicator");
        } else {
            const auto settings = Describe(path);
            const auto it = settings.attributes().find("_ydb_replication_consumer");
            UNIT_ASSERT_C(it != settings.attributes().end(), "Missing replication consumer attribute for " << path);
            UNIT_ASSERT_VALUES_EQUAL(it->second, "replicator");
        }
    }

    // Remote mirror rules are configured through PQv1 in both variants: Topic API
    // does not expose remote_mirror_rule.
    Ydb::PersQueue::V1::TopicSettings Describe(const TString& path) {
        Ydb::PersQueue::V1::DescribeTopicRequest request;
        request.set_path(path);
        grpc::ClientContext context;
        InitContext(context);
        Ydb::PersQueue::V1::DescribeTopicResponse response;
        UNIT_ASSERT(Stub->DescribeTopic(&context, request, &response).ok());
        AssertSuccess(response.operation());
        Ydb::PersQueue::V1::DescribeTopicResult result;
        UNIT_ASSERT(response.operation().result().UnpackTo(&result));
        return result.settings();
    }

    void Alter(const TString& path, const Ydb::PersQueue::V1::TopicSettings& settings,
        Ydb::StatusIds::StatusCode expectedStatus = Ydb::StatusIds::SUCCESS) {
        Ydb::PersQueue::V1::AlterTopicRequest request;
        request.set_path(path);
        *request.mutable_settings() = settings;
        grpc::ClientContext context;
        InitContext(context);
        Ydb::PersQueue::V1::AlterTopicResponse response;
        UNIT_ASSERT(Stub->AlterTopic(&context, request, &response).ok());
        UNIT_ASSERT(response.operation().ready());
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), expectedStatus, response.operation().ShortDebugString());
    }

    NKikimrSchemeOp::TPersQueueGroupDescription DescribeScheme(const TString& path) {
        auto& runtime = Setup.GetRuntime();
        NPQ::NTest::CreateDescriberActor(runtime, Setup.GetDatabase(), path);
        const auto description = NPQ::NTest::GetDescriberResponse(runtime);
        const auto& topic = description->Topics.at(path);
        UNIT_ASSERT_VALUES_EQUAL(topic.Status, NPQ::NDescriber::EStatus::Success);
        return topic.Info->Description;
    }

    void Alter(const Ydb::Topic::AlterTopicRequest& request) {
        auto stub = Ydb::Topic::V1::TopicService::NewStub(grpc::CreateChannel(
            Setup.GetEndpoint(), grpc::InsecureChannelCredentials()));
        grpc::ClientContext context;
        InitContext(context);
        Ydb::Topic::AlterTopicResponse response;
        UNIT_ASSERT(stub->AlterTopic(&context, request, &response).ok());
        AssertSuccess(response.operation());
    }

    void EnableMirroring(const TString& source, const TString& destination, TInstant readFrom = TInstant::Zero()) {
        auto settings = Describe(destination);
        auto* mirror = settings.mutable_remote_mirror_rule();
        mirror->set_endpoint(Setup.GetEndpoint());
        mirror->set_database(Setup.GetDatabase());
        mirror->set_topic_path(source);
        mirror->set_consumer_name("replicator");
        mirror->set_starting_message_timestamp_ms(readFrom.MilliSeconds());
        mirror->mutable_credentials()->set_oauth_token("");
        (*settings.mutable_attributes())["_ydb_mirror_consumer_offsets"] = "true";
        Alter(destination, settings);
    }

    void Commit(const TString& path, ui64 offset) {
        const auto result = Client.CommitOffset(path, 0, "reader", offset).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NYdb::NTopic::TPartitionInfo DescribePartition(const TString& path, const TString& consumer) {
        const auto result = Client.DescribeConsumer(path, consumer,
            NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true).IncludeLocation(true)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& partitions = result.GetConsumerDescription().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        return partitions.front();
    }

    NYdb::NTopic::TPartitionInfo DescribePartition(const TString& path) {
        // DescribeConsumer filters partition status by consumer and omits PartitionSize.
        const auto result = Client.DescribePartition(path, 0,
            NYdb::NTopic::TDescribePartitionSettings().IncludeStats(true)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result.GetPartitionDescription().GetPartition();
    }

    void WaitForOffsets(const TString& path, ui64 expectedCommittedOffset, ui64 expectedEndOffset,
        const TString& consumer = "reader", TMaybe<ui64> expectedStartOffset = Nothing()) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        ui64 committedOffset = 0;
        ui64 endOffset = 0;
        ui64 startOffset = 0;
        while (TInstant::Now() < deadline) {
            const auto partition = DescribePartition(path, consumer);
            const auto& consumerStats = partition.GetPartitionConsumerStats();
            const auto& partitionStats = partition.GetPartitionStats();
            if (consumerStats && partitionStats) {
                committedOffset = consumerStats->GetCommittedOffset();
                endOffset = partitionStats->GetEndOffset();
                startOffset = partitionStats->GetStartOffset();
                if (committedOffset == expectedCommittedOffset && endOffset == expectedEndOffset
                    && (!expectedStartOffset.Defined() || startOffset == *expectedStartOffset)) {
                    return;
                }
            }
            Sleep(TDuration::MilliSeconds(200));
        }
        UNIT_ASSERT_VALUES_EQUAL_C(committedOffset, expectedCommittedOffset,
            "Timed out waiting for consumer offset: topic=" << path << ", consumer=" << consumer
            << ", endOffset=" << endOffset << ", expectedEndOffset=" << expectedEndOffset);
        UNIT_ASSERT_VALUES_EQUAL_C(endOffset, expectedEndOffset,
            "Timed out waiting for mirrored messages: topic=" << path << ", consumer=" << consumer);
        if (expectedStartOffset.Defined()) {
            UNIT_ASSERT_VALUES_EQUAL_C(startOffset, *expectedStartOffset,
                "Timed out waiting for start offset: topic=" << path);
        }
    }

    void AssertEmpty(const TString& path, ui64 committedOffset, ui64 endOffset) {
        const auto partition = DescribePartition(path);
        UNIT_ASSERT(partition.GetPartitionStats());
        const auto& stats = *partition.GetPartitionStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetStartOffset(), endOffset);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetEndOffset(), endOffset);

        using TEvent = NYdb::NTopic::TReadSessionEvent;
        auto reader = Client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .ConsumerName("reader").AppendTopics(NYdb::NTopic::TTopicReadSettings(path)));
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        NYdb::NTopic::TPartitionSession::TPtr session;
        bool reachedEnd = false;
        while (!reachedEnd && TInstant::Now() < deadline) {
            if (session) {
                session->RequestStatus();
            }
            if (!reader->WaitEvent().Wait(TDuration::MilliSeconds(200))) {
                continue;
            }
            auto event = reader->GetEvent(false);
            if (!event) {
                continue;
            }
            if (auto* start = std::get_if<TEvent::TStartPartitionSessionEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), committedOffset);
                UNIT_ASSERT_VALUES_EQUAL(start->GetEndOffset(), endOffset);
                session = start->GetPartitionSession();
                // StartOffset == EndOffset was checked above. Reading from zero
                // would be rejected because it is below the replicated commit.
                start->Confirm(stats.GetStartOffset());
            } else if (auto* data = std::get_if<TEvent::TDataReceivedEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL_C(data->GetMessagesCount(), 0, "Unexpected data in " << path);
            } else if (auto* status = std::get_if<TEvent::TPartitionSessionStatusEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(status->GetEndOffset(), endOffset);
                reachedEnd = status->GetReadOffset() == endOffset;
            } else if (auto* stop = std::get_if<TEvent::TStopPartitionSessionEvent>(&*event)) {
                session.Reset();
                stop->Confirm();
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
        UNIT_ASSERT_C(reachedEnd, "Reader did not reach the end of empty topic " << path);
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
    }

    void Write(const TString& path, ui64 first, ui64 count, const TString& payloadSuffix = {}) {
        auto writer = Client.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
            .Path(path).ProducerId("producer").MessageGroupId("producer").Codec(NYdb::NTopic::ECodec::RAW));
        for (ui64 offset = first; offset < first + count; ++offset) {
            UNIT_ASSERT_C(writer->Write("message-" + ToString(offset) + payloadSuffix,
                offset + 1, std::nullopt, TDuration::Seconds(10)), offset);
        }
        UNIT_ASSERT_C(writer->Close(TDuration::Seconds(30)), path);
    }

    void AddMLPConsumer(const TString& path) {
        if (UseTopicApi) {
            NYdb::NTopic::TAlterTopicSettings settings;
            settings.BeginAddSharedConsumer("mlp-consumer")
                .SetSupportedCodecs({NYdb::NTopic::ECodec::RAW})
                .KeepMessagesOrder(false)
                .EndAddConsumer();
            // Do not resend the attribute: an unrelated alter must retain the type.
            const auto result = Client.AlterTopic(path, settings).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return;
        }

        // Use PQv1 so the existing _ydb_replication_consumer attribute is
        // reapplied when rebuilding the consumer list.
        auto settings = Describe(path);
        auto* rule = settings.add_read_rules();
        rule->set_consumer_name("mlp-consumer");
        rule->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
        rule->add_supported_codecs(Ydb::PersQueue::V1::CODEC_RAW);
        rule->mutable_shared_consumer_type()->set_keep_messages_order(false);
        Alter(path, settings);
    }

    void ReadMLP(const TString& path, ui64 first, ui64 count, const TString& payloadSuffix) {
        auto& runtime = Setup.GetRuntime();
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        ui64 received = 0;
        while (received < count && TInstant::Now() < deadline) {
            NPQ::NMLP::CreateReaderActor(runtime, {
                .DatabasePath = Setup.GetDatabase(),
                .TopicName = path,
                .Consumer = "mlp-consumer",
                .WaitTime = TDuration::Seconds(1),
                .ProcessingTimeout = TDuration::Minutes(5),
                .MaxNumberOfMessage = 1,
            });
            auto response = NPQ::NMLP::GetReadResponse(runtime, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL_C(response->Status, Ydb::StatusIds::SUCCESS, response->ErrorDescription);
            if (response->Messages.empty()) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL(response->Messages.size(), 1);
            const auto& message = response->Messages.front();
            UNIT_ASSERT_VALUES_EQUAL(message.MessageId.PartitionId, 0);
            UNIT_ASSERT_VALUES_EQUAL(message.MessageId.Offset, first + received);
            UNIT_ASSERT_VALUES_EQUAL(message.Data, "message-" + ToString(first + received) + payloadSuffix);
            ++received;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(received, count, path);
    }

    void CommitMLP(const TString& path, const TVector<ui64>& offsets) {
        NPQ::NMLP::TCommitterSettings settings{
            .DatabasePath = Setup.GetDatabase(),
            .TopicName = path,
            .Consumer = "mlp-consumer",
        };
        for (auto offset : offsets) {
            settings.Messages.push_back({0, offset});
        }
        auto& runtime = Setup.GetRuntime();
        NPQ::NMLP::CreateCommitterActor(runtime, std::move(settings));
        auto response = NPQ::NMLP::GetChangeResponse(runtime, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(response->Status, Ydb::StatusIds::SUCCESS, response->ErrorDescription);
        UNIT_ASSERT_VALUES_EQUAL(response->Messages.size(), offsets.size());
        for (const auto& message : response->Messages) {
            UNIT_ASSERT_C(message.Status == NPQ::NMLP::EOperationResult::Success, message.MessageId.Offset);
        }
    }

    void Read(const TString& path, ui64 first, ui64 count, ui64 endOffset) {
        using TEvent = NYdb::NTopic::TReadSessionEvent;
        auto reader = Client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .ConsumerName("reader").AppendTopics(NYdb::NTopic::TTopicReadSettings(path)));
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        ui64 received = 0;
        ui64 committed = first;
        bool started = false;
        while ((received < count || committed < first + count) && TInstant::Now() < deadline) {
            if (!reader->WaitEvent().Wait(TDuration::Seconds(1))) {
                continue;
            }
            // Deliver one message at a time to stop at the requested offset.
            auto event = reader->GetEvent(false, 1);
            if (!event) {
                continue;
            }
            if (auto* start = std::get_if<TEvent::TStartPartitionSessionEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), first);
                UNIT_ASSERT_VALUES_EQUAL(start->GetEndOffset(), endOffset);
                started = true;
                start->Confirm(std::nullopt, std::nullopt, first + count - 1);
            } else if (auto* data = std::get_if<TEvent::TDataReceivedEvent>(&*event)) {
                for (auto& message : data->GetMessages()) {
                    UNIT_ASSERT_C(received < count, "Read more messages than requested");
                    UNIT_ASSERT_VALUES_EQUAL(message.GetOffset(), first + received);
                    UNIT_ASSERT_VALUES_EQUAL(message.GetData(), "message-" + ToString(first + received));
                    message.Commit();
                    ++received;
                }
            } else if (auto* ack = std::get_if<TEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
                committed = ack->GetCommittedOffset();
            } else if (auto* stop = std::get_if<TEvent::TStopPartitionSessionEvent>(&*event)) {
                stop->Confirm();
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
        UNIT_ASSERT(started);
        UNIT_ASSERT_VALUES_EQUAL_C(received, count, path);
        UNIT_ASSERT_VALUES_EQUAL(committed, first + count);
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
        // DescribeConsumer statistics may lag behind the commit acknowledgement.
        ui64 describedOffset = first;
        while (TInstant::Now() < deadline) {
            const auto description = Client.DescribeConsumer(path, "reader",
                NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).GetValueSync();
            UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
            const auto& partitions = description.GetConsumerDescription().GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            UNIT_ASSERT(partitions.front().GetPartitionConsumerStats());
            describedOffset = partitions.front().GetPartitionConsumerStats()->GetCommittedOffset();
            if (describedOffset == first + count) {
                break;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL(describedOffset, first + count);
    }

private:
    void InitContext(grpc::ClientContext& context) {
        context.AddMetadata("x-ydb-database", Setup.GetDatabase());
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
    }

    void AssertSuccess(const Ydb::Operations::Operation& operation) {
        UNIT_ASSERT_C(operation.ready(), operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
    }

private:
    const bool UseTopicApi;
};

} // namespace

Y_UNIT_TEST_SUITE(TTopicReplication) {
    Y_UNIT_TEST(ReplicateSchemaWhileWritingReadingAndCommitting) {
        using NYdb::NTopic::ECodec;
        using NYdb::NTopic::TAlterTopicSettings;
        using NYdb::NTopic::TReadSessionEvent;
        using NYdb::NTopic::TReadSessionSettings;
        using NYdb::NTopic::TSessionClosedEvent;
        using NYdb::NTopic::TTopicReadSettings;
        using NYdb::NTopic::TWriteSessionSettings;
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.FeatureFlags.SetEnableTopicSchemaReplication(true);
        settings.PQConfig.ClearValidWriteSpeedLimitsKbPerSec();
        TTopicReplicationEnv env(true, settings);
        auto& runtime = env.Setup.GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            UNIT_ASSERT(runtime.GetAppData(node).FeatureFlags.GetEnableTopicSchemaReplication());
        }
        const TString source = "/Root/schema_replication_source";
        const TString destination = "/Root/schema_replication_destination";
        env.Create(source, true);
        // This local service consumer must survive every replicated alter.
        env.Create(destination, true);
        env.EnableMirroring(source, destination);
        const auto localConfig = env.DescribeScheme(destination).GetPQTabletConfig();

        auto writer = env.Client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
            .Path(source).ProducerId("producer").MessageGroupId("producer").Codec(ECodec::RAW));
        auto sourceReader = env.Client.CreateReadSession(TReadSessionSettings()
            .ConsumerName("reader").AppendTopics(TTopicReadSettings(source)));
        // Read every mirrored message, independently of the replicated consumer offset.
        auto destinationReader = env.Client.CreateReadSession(TReadSessionSettings()
            .WithoutConsumer().AppendTopics(TTopicReadSettings(destination).AppendPartitionIds(0)));

        ui64 written = 0;
        ui64 sourceRead = 0;
        ui64 destinationRead = 0;
        ui64 committed = 0;
        const auto payload = [](ui64 offset) {
            TString data = "message-" + ToString(offset);
            if (offset % 8 == 0) {
                data += TString(600 * 1024, 'x');
            }
            return data;
        };
        const auto drain = [&](const std::shared_ptr<NYdb::NTopic::IReadSession>& reader, ui64& received, bool commit) {
            while (auto event = reader->GetEvent(false)) {
                if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    start->Confirm(received);
                } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    for (auto& message : data->GetMessages()) {
                        UNIT_ASSERT_C(received < written, "Received more messages than written");
                        UNIT_ASSERT_VALUES_EQUAL(message.GetOffset(), received);
                        UNIT_ASSERT_VALUES_EQUAL(message.GetData(), payload(received));
                        ++received;
                    }
                    if (commit) {
                        data->Commit();
                    }
                } else if (auto* ack = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
                    committed = Max(committed, ack->GetCommittedOffset());
                } else if (auto* stop = std::get_if<TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                    stop->Confirm();
                } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                    UNIT_FAIL(closed->DebugString());
                }
            }
        };
        const auto pumpTraffic = [&] {
            for (ui32 i = 0; i < 2; ++i) {
                UNIT_ASSERT(writer->Write(payload(written), written + 1, std::nullopt, TDuration::Seconds(10)));
                ++written;
            }
            drain(sourceReader, sourceRead, true);
            drain(destinationReader, destinationRead, false);
        };
        const auto waitForSchema = [&](const NKikimrSchemeOp::TPersQueueGroupDescription& expected, ui64 expectedVersion) {
            NKikimrPQ::TPQTabletConfig actual;
            const ui64 trafficCheckpoint = written + 2;
            const auto deadline = TInstant::Now() + TDuration::Seconds(90);
            do {
                pumpTraffic();
                actual = env.DescribeScheme(destination).GetPQTabletConfig();
                if (actual.HasReplicatedConfigVersion() && actual.GetReplicatedConfigVersion() == expectedVersion
                    && sourceRead >= trafficCheckpoint && destinationRead >= trafficCheckpoint
                    && committed >= trafficCheckpoint) {
                    break;
                }
                Sleep(TDuration::MilliSeconds(100));
            } while (TInstant::Now() < deadline);
            UNIT_ASSERT_C(actual.HasReplicatedConfigVersion(), "Source config has not been applied");
            // Topology belongs to SchemeShard's partition records, not the persisted config blob.
            UNIT_ASSERT_VALUES_EQUAL(actual.PartitionIdsSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(actual.PartitionsSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(actual.AllPartitionsSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL_C(actual.GetReplicatedConfigVersion(), expectedVersion,
                "Destination config: " << actual.ShortDebugString()
                << "; source config: " << expected.GetPQTabletConfig().ShortDebugString()
                << "; written: " << written << "; source read: " << sourceRead
                << "; destination read: " << destinationRead << "; committed: " << committed);
            UNIT_ASSERT_GE(sourceRead, trafficCheckpoint);
            UNIT_ASSERT_GE(destinationRead, trafficCheckpoint);
            UNIT_ASSERT_GE(committed, trafficCheckpoint);
            const auto& expectedConfig = expected.GetPQTabletConfig();
            UNIT_ASSERT_VALUES_EQUAL(actual.GetPartitionConfig().GetLifetimeSeconds(),
                expectedConfig.GetPartitionConfig().GetLifetimeSeconds());
            UNIT_ASSERT_VALUES_EQUAL(actual.GetPartitionConfig().GetWriteSpeedInBytesPerSecond(),
                expectedConfig.GetPartitionConfig().GetWriteSpeedInBytesPerSecond());
            UNIT_ASSERT_VALUES_EQUAL(actual.GetPartitionConfig().GetBurstSize(),
                expectedConfig.GetPartitionConfig().GetBurstSize());
            ui32 ordinaryConsumers = 0;
            for (const auto& consumer : expectedConfig.GetConsumers()) {
                if (consumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
                    continue;
                }
                ++ordinaryConsumers;
                const auto* mirrored = NPQ::GetConsumer(actual, consumer.GetName());
                UNIT_ASSERT_C(mirrored, consumer.GetName());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(mirrored->GetType()), static_cast<int>(consumer.GetType()));
                UNIT_ASSERT_VALUES_EQUAL(mirrored->GetImportant(), consumer.GetImportant());
            }
            UNIT_ASSERT_VALUES_EQUAL(actual.ConsumersSize(), ordinaryConsumers + 1);
            const auto* localConsumer = NPQ::GetConsumer(actual, "replicator");
            UNIT_ASSERT(localConsumer);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(localConsumer->GetType()),
                static_cast<int>(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION));
            UNIT_ASSERT_VALUES_EQUAL(actual.GetId().SerializeAsString(), localConfig.GetId().SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(actual.GetTopicPath(), localConfig.GetTopicPath());
            UNIT_ASSERT_VALUES_EQUAL(actual.GetPartitionConfig().GetMirrorFrom().SerializeAsString(),
                localConfig.GetPartitionConfig().GetMirrorFrom().SerializeAsString());
        };

        // Create sends tablet config version 0; SchemeShard reports AlterVersion 1 after completing it.
        waitForSchema(env.DescribeScheme(source), 0);
        for (ui32 stage = 0; stage < 3; ++stage) {
            TAlterTopicSettings alter;
            alter.SetRetentionPeriod(TDuration::Hours(12 + stage))
                .SetPartitionWriteSpeedBytesPerSecond((16 + stage) * 1024 * 1024)
                .SetPartitionWriteBurstBytes((16 + stage) * 1024 * 1024);
            if (stage == 0) {
                alter.BeginAddConsumer("temporary").SetSupportedCodecs({ECodec::RAW}).EndAddConsumer();
            } else if (stage == 1) {
                alter.BeginAlterConsumer("temporary").SetImportant(true).EndAlterConsumer();
            } else {
                alter.AppendDropConsumers("temporary");
                alter.BeginAddConsumer("final").SetSupportedCodecs({ECodec::RAW}).EndAddConsumer();
            }
            auto altered = env.Client.AlterTopic(source, alter);
            const auto deadline = TInstant::Now() + TDuration::Seconds(60);
            do {
                pumpTraffic();
                Sleep(TDuration::MilliSeconds(100));
            } while (!altered.HasValue() && TInstant::Now() < deadline);
            UNIT_ASSERT_C(altered.HasValue(), "Source alter timed out");
            const auto result = altered.GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto expected = env.DescribeScheme(source);
            waitForSchema(expected, expected.GetAlterVersion());
        }

        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
        const auto deadline = TInstant::Now() + TDuration::Seconds(90);
        while ((sourceRead < written || destinationRead < written || committed < written) && TInstant::Now() < deadline) {
            drain(sourceReader, sourceRead, true);
            drain(destinationReader, destinationRead, false);
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL(sourceRead, written);
        UNIT_ASSERT_VALUES_EQUAL(destinationRead, written);
        UNIT_ASSERT_VALUES_EQUAL(committed, written);
        env.WaitForOffsets(source, written, written);
        env.WaitForOffsets(destination, written, written);
        UNIT_ASSERT(sourceReader->Close(TDuration::Seconds(10)));
        UNIT_ASSERT(destinationReader->Close(TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(ReplicateSchemaWithFixedPartitionCountIncrease) {
        using TReadEvent = NYdb::NTopic::TReadSessionEvent;
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.FeatureFlags.SetEnableTopicSchemaReplication(true);
        TTopicReplicationEnv env(true, settings);
        const TString source = "/Root/fixed_replication_source";
        const TString destination = "/Root/fixed_replication_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.EnableMirroring(source, destination);
        UNIT_ASSERT(!NPQ::SplitMergeEnabled(env.DescribeScheme(source).GetPQTabletConfig()));

        Ydb::Topic::AlterTopicRequest request;
        request.set_path(source);
        request.mutable_alter_partitioning_settings()->set_set_min_active_partitions(3);
        env.Alter(request);
        const auto expectedVersion = env.DescribeScheme(source).GetAlterVersion();

        NKikimrSchemeOp::TPersQueueGroupDescription actual;
        const auto schemaDeadline = TInstant::Now() + TDuration::Seconds(60);
        do {
            actual = env.DescribeScheme(destination);
            if (actual.GetPQTabletConfig().GetReplicatedConfigVersion() == expectedVersion) {
                break;
            }
            Sleep(TDuration::MilliSeconds(100));
        } while (TInstant::Now() < schemaDeadline);
        UNIT_ASSERT_VALUES_EQUAL(actual.GetPQTabletConfig().GetReplicatedConfigVersion(), expectedVersion);
        UNIT_ASSERT_VALUES_EQUAL(actual.GetTotalGroupCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(actual.PartitionsSize(), 3);
        UNIT_ASSERT(!NPQ::SplitMergeEnabled(actual.GetPQTabletConfig()));

        // The new destination root must start its own mirrorer and receive source writes.
        auto writer = env.Client.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
            .Path(source).PartitionId(2).ProducerId("new-root").MessageGroupId("new-root")
            .Codec(NYdb::NTopic::ECodec::RAW));
        const TString payload = "message-in-new-root";
        UNIT_ASSERT(writer->Write(payload, 1, std::nullopt, TDuration::Seconds(10)));
        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
        auto reader = env.Client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .WithoutConsumer().AppendTopics(NYdb::NTopic::TTopicReadSettings(destination).AppendPartitionIds(2)));
        bool received = false;
        const auto readDeadline = TInstant::Now() + TDuration::Seconds(60);
        while (!received && TInstant::Now() < readDeadline) {
            if (!reader->WaitEvent().Wait(TDuration::Seconds(1))) {
                continue;
            }
            auto event = reader->GetEvent(false);
            if (!event) {
                continue;
            }
            if (auto* start = std::get_if<TReadEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm(0);
            } else if (auto* data = std::get_if<TReadEvent::TDataReceivedEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(data->GetMessages().size(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(data->GetMessages().front().GetOffset(), 0);
                UNIT_ASSERT_VALUES_EQUAL(data->GetMessages().front().GetData(), payload);
                received = true;
            } else if (auto* stop = std::get_if<TReadEvent::TStopPartitionSessionEvent>(&*event)) {
                stop->Confirm();
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
        UNIT_ASSERT_C(received, "The new root partition did not mirror the message");
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(DisabledSchemaReplicationStillMirrorsDataAndOffsets) {
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.FeatureFlags.SetEnableTopicSchemaReplication(false);
        TTopicReplicationEnv env(true, settings);
        const TString source = "/Root/schema_replication_disabled_source";
        const TString destination = "/Root/schema_replication_disabled_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.EnableMirroring(source, destination);
        for (ui64 stage = 0; stage < 3; ++stage) {
            const auto altered = env.Client.AlterTopic(source, NYdb::NTopic::TAlterTopicSettings()
                .SetRetentionPeriod(TDuration::Hours(12 + stage))
                .BeginAddConsumer("extra-" + ToString(stage)).EndAddConsumer()).GetValueSync();
            UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
            env.Write(source, stage * 10, 10);
            env.Read(source, stage * 10, 10, (stage + 1) * 10);
            env.WaitForOffsets(destination, (stage + 1) * 10, (stage + 1) * 10);
            const auto config = env.DescribeScheme(destination).GetPQTabletConfig();
            UNIT_ASSERT(!config.HasReplicatedConfigVersion());
            UNIT_ASSERT_VALUES_EQUAL(config.GetPartitionConfig().GetLifetimeSeconds(), TDuration::Days(1).Seconds());
            UNIT_ASSERT(!NPQ::GetConsumer(config, "extra-" + ToString(stage)));
        }
    }

    Y_UNIT_TEST(WriteAndCommitAfterDisablingActiveReplicationWithConsumerOffsets) {
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.FeatureFlags.SetEnableDstTopicReplicationDisabled(false);
        auto factory = std::make_shared<TObservedMirrorReaderFactory>();
        TTopicReplicationEnv env(false, settings, factory);
        const TString source = "/Root/active_replication_source";
        const TString destination = "/Root/active_replication_destination";
        env.Create(source, true);
        const auto created = env.Client.CreateTopic(destination, NYdb::NTopic::TCreateTopicSettings()
            .RetentionPeriod(TDuration::Days(1))
            .BeginAddConsumer("reader").EndAddConsumer()
            .BeginAddConsumer("replicator").EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        env.Commit(destination, 0);
        env.EnableMirroring(source, destination);

        env.Write(source, 0, 3);
        env.Commit(source, 1);
        env.WaitForOffsets(destination, 1, 3);

        env.Write(source, 3, 2);
        env.Commit(source, 2);
        env.WaitForOffsets(destination, 2, 5);

        const auto commitResult = env.Client.CommitOffset(destination, 0, "reader", 3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(commitResult.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(commitResult.GetIssues().ToString(), "Commits for consumer are disabled");
        env.WaitForOffsets(destination, 2, 5);

        auto& runtime = env.Setup.GetRuntime();
        auto setReplicateOffsets = [&](bool replicateOffsets) {
            Ydb::Topic::AlterTopicRequest request;
            request.set_path(destination);
            auto* consumer = request.add_alter_consumers();
            consumer->set_name("reader");
            consumer->set_set_replicate_offsets(replicateOffsets);
            env.Alter(request);

            NPQ::NTest::CreateDescriberActor(runtime, env.Setup.GetDatabase(), destination);
            const auto description = NPQ::NTest::GetDescriberResponse(runtime);
            const auto& topic = description->Topics.at(destination);
            UNIT_ASSERT_VALUES_EQUAL(topic.Status, NPQ::NDescriber::EStatus::Success);
            const auto* persisted = NPQ::GetConsumer(topic.Info->Description.GetPQTabletConfig(), "reader");
            UNIT_ASSERT(persisted);
            UNIT_ASSERT_VALUES_EQUAL(persisted->GetReplicateOffsets(), replicateOffsets);
            return topic.Info->Description.GetPartitions(0).GetTabletId();
        };

        const ui64 tabletId = setReplicateOffsets(false);
        // Rebuilding consumers for unrelated changes must preserve reader=false,
        // while a newly added consumer still gets the default true.
        const auto altered = env.Client.AlterTopic(destination, NYdb::NTopic::TAlterTopicSettings()
            .SetRetentionPeriod(TDuration::Hours(12))
            .BeginAddConsumer("extra").EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        const auto described = env.Describe(destination);
        UNIT_ASSERT_VALUES_EQUAL(described.read_rules_size(), 3);
        for (const auto& consumer : described.read_rules()) {
            UNIT_ASSERT_VALUES_EQUAL(consumer.replicate_offsets(), consumer.consumer_name() != "reader");
        }
        ui64 commitTxId = 100000;
        ui64 planStep = 0;
        auto checkTransactionalCommits = [&](bool allowed) {
            for (bool immediate : {false, true}) {
                const auto edge = runtime.AllocateEdgeActor();
                const auto id = ++commitTxId;
                auto request = MakeHolder<TEvPersQueue::TEvProposeTransactionBuilder>();
                request->Record.SetTxId(id);
                ActorIdToProto(edge, request->Record.MutableSourceActor());
                auto* data = request->Record.MutableData();
                data->SetImmediate(immediate);
                auto* operation = data->AddOperations();
                operation->SetPartitionId(0);
                operation->SetPath(destination);
                operation->SetConsumer("reader");
                operation->SetCommitOffsetsBegin(2);
                operation->SetCommitOffsetsEnd(3);
                auto& tabletRuntime = static_cast<NKikimr::TTestActorRuntime&>(runtime);
                tabletRuntime.SendToPipe(tabletId, edge, request.Release());
                auto response = runtime.GrabEdgeEvent<TEvPersQueue::TEvProposeTransactionResult>(edge, TDuration::Seconds(30));
                UNIT_ASSERT(response);
                if (!immediate) {
                    UNIT_ASSERT_C(response->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::PREPARED,
                        response->Get()->Record.ShortDebugString());
                    planStep = Max(planStep + 1, response->Get()->Record.GetMinStep());
                    auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>();
                    plan->Record.SetStep(planStep);
                    auto* tx = plan->Record.AddTransactions();
                    tx->SetTxId(id);
                    ActorIdToProto(edge, tx->MutableAckTo());
                    tabletRuntime.SendToPipe(tabletId, edge, plan.Release());
                    response = runtime.GrabEdgeEvent<TEvPersQueue::TEvProposeTransactionResult>(edge, TDuration::Seconds(30));
                    UNIT_ASSERT(response);
                }
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetTxId(), id);
                UNIT_ASSERT_C(response->Get()->Record.GetStatus() ==
                    (allowed ? NKikimrPQ::TEvProposeTransactionResult::COMPLETE : NKikimrPQ::TEvProposeTransactionResult::ABORTED),
                    response->Get()->Record.ShortDebugString());
                env.WaitForOffsets(destination, allowed ? 3 : 2, 5);
                if (allowed) {
                    env.Commit(destination, 2);
                    env.WaitForOffsets(destination, 2, 5);
                }
            }
        };
        checkTransactionalCommits(true);
        const auto allowed = env.Client.CommitOffset(destination, 0, "reader", 3,
            NYdb::NTopic::TCommitOffsetSettings().ClientTimeout(TDuration::Seconds(10))).GetValueSync();
        UNIT_ASSERT_C(allowed.IsSuccess(), allowed.GetIssues().ToString());
        env.WaitForOffsets(destination, 3, 5);
        env.Commit(destination, 2);
        env.WaitForOffsets(destination, 2, 5);

        const auto otherConsumer = env.Client.CommitOffset(destination, 0, "replicator", 0).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(otherConsumer.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(otherConsumer.GetIssues().ToString(), "Commits for consumer are disabled");

        // Send directly to the tablet: the public API rejects unknown consumers before reaching it.
        const auto edge = runtime.AllocateEdgeActor();
        auto unknownConsumer = MakeHolder<TEvPersQueue::TEvRequest>();
        auto* partition = unknownConsumer->Record.MutablePartitionRequest();
        partition->SetPartition(0);
        partition->MutableCmdSetClientOffset()->SetClientId("unknown");
        partition->MutableCmdSetClientOffset()->SetOffset(0);
        static_cast<NKikimr::TTestActorRuntime&>(runtime).SendToPipe(tabletId, edge, unknownConsumer.Release());
        auto unknownResponse = runtime.GrabEdgeEvent<TEvPersQueue::TEvResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_C(unknownResponse->Get()->Record.GetErrorCode() == NPersQueue::NErrorCode::BAD_REQUEST,
            unknownResponse->Get()->Record.ShortDebugString());
        UNIT_ASSERT_STRING_CONTAINS(unknownResponse->Get()->Record.GetErrorReason(), "Commits for consumer are disabled");

        // The source offset is already mirrored and no new source commits follow.
        // Re-enabling must restore it from the cache, both forward and backward.
        for (ui64 localOffset : {1u, 3u}) {
            setReplicateOffsets(false);
            env.Commit(destination, localOffset);
            env.WaitForOffsets(destination, localOffset, 5);
            setReplicateOffsets(true);
            env.WaitForOffsets(destination, 2, 5);
        }
        checkTransactionalCommits(false);
        const auto disabled = env.Client.CommitOffset(destination, 0, "reader", 3).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(disabled.GetStatus(), NYdb::EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(disabled.GetIssues().ToString(), "Commits for consumer are disabled");

        auto sessionReleased = factory->GetSessionReleasedFuture();
        UNIT_ASSERT(!sessionReleased.HasValue());
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableDstTopicReplicationDisabled(true);
        }

        env.Write(source, 5, 3, "-source-only");
        // A disabled destination stops its mirrorer. Wait for the real read
        // session to be released before checking that no new data was mirrored.
        UNIT_ASSERT_C(sessionReleased.Wait(TDuration::Seconds(30)), "Mirrorer did not release its read session");
        env.WaitForOffsets(destination, 2, 5);
        env.Commit(destination, 2);

        // Keep the mirror rule and continue writing after the replicated data.
        env.Write(destination, 5, 2);
        env.Read(destination, 2, 5, 7);
        env.WaitForOffsets(destination, 7, 7);
        const auto destinationSettings = env.Describe(destination);
        UNIT_ASSERT(destinationSettings.has_remote_mirror_rule());
        UNIT_ASSERT_VALUES_EQUAL(destinationSettings.attributes().at("_ydb_mirror_consumer_offsets"), "true");
    }

    Y_UNIT_TEST(WriteWithDisabledReplicationAndRetainedMirrorRule) {
        TTopicReplicationEnv env;
        auto& runtime = env.Setup.GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableDstTopicReplicationDisabled(true);
        }

        const TString source = "/Root/disabled_replication_source";
        const TString destination = "/Root/disabled_replication_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.Write(source, 0, 3);
        env.Commit(source, 2);
        env.EnableMirroring(source, destination);

        env.Write(destination, 0, 1);
        env.Read(destination, 0, 1, 1);
        const auto settings = env.Describe(destination);
        UNIT_ASSERT(settings.has_remote_mirror_rule());
        UNIT_ASSERT_VALUES_EQUAL(settings.attributes().at("_ydb_mirror_consumer_offsets"), "true");

        env.Setup.GetServer().KillTopicPqTablets(destination);
        // Replaying the producer sequence after restart must still be deduplicated.
        env.Write(destination, 0, 2);
        env.Read(destination, 1, 1, 2);
        env.WaitForOffsets(destination, 2, 2);
    }

    Y_UNIT_TEST(RejectInvalidReplicationAttributes) {
        TTopicReplicationEnv env;
        const TString path = "/Root/replication_attributes";
        env.Create(path, false);
        const auto original = env.Describe(path);
        for (const auto& [name, value] : TVector<std::pair<TString, TString>>{
                 {"_ydb_replication_consumer", "unknown"},
                 {"_ydb_mirror_consumer_offsets", "not-a-bool"},
                 {"_ydb_mirror_consumer_offsets", "true"}}) {
            auto settings = original;
            (*settings.mutable_attributes())[name] = value;
            env.Alter(path, settings, Ydb::StatusIds::BAD_REQUEST);
        }
    }

    void TestReplicateInitialAndUpdatedConsumerOffsets(bool useTopicApi, bool assignViaAlter = false) {
        TTopicReplicationEnv env(useTopicApi);
        const TString source = "/Root/replication_source";
        const TString destination = "/Root/replication_destination";
        env.Create(source, !assignViaAlter);
        env.Create(destination, false);
        if (assignViaAlter) {
            NYdb::NTopic::TAlterTopicSettings settings;
            settings.BeginAlterAttributes()
                .Add("_ydb_replication_consumer", "replicator")
                .EndAlterAttributes();
            const auto result = env.Client.AlterTopic(source, settings).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        env.Write(source, 0, 1000);
        env.Read(source, 0, 500, 1000);
        env.AssertReplicationConsumer(source);

        env.EnableMirroring(source, destination);
        UNIT_ASSERT_VALUES_EQUAL(env.Describe(destination).attributes().at("_ydb_mirror_consumer_offsets"), "true");

        env.WaitForOffsets(destination, 500, 1000);
        env.Read(source, 500, 100, 1000);
        env.WaitForOffsets(destination, 600, 1000);

        auto settings = env.Describe(destination);
        UNIT_ASSERT(settings.has_remote_mirror_rule());
        settings.clear_remote_mirror_rule();
        settings.mutable_attributes()->erase("_ydb_mirror_consumer_offsets");
        env.Alter(destination, settings);

        env.Write(destination, 1000, 100);
        env.Read(destination, 600, 500, 1100);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedConsumerOffsets) {
        TestReplicateInitialAndUpdatedConsumerOffsets(false);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedConsumerOffsetsViaTopicApi) {
        TestReplicateInitialAndUpdatedConsumerOffsets(true);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedConsumerOffsetsViaTopicApiAlter) {
        TestReplicateInitialAndUpdatedConsumerOffsets(true, true);
    }

    Y_UNIT_TEST(ReplicateConsumerOffsetRewindViaViewer) {
        TPortManager ports;
        const ui16 monPort = ports.GetPort();
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.InitKikimrRunConfig().SetMonitoringPortOffset(monPort, true);
        TTopicReplicationEnv env(false, settings);
        const TString source = "/Root/replication_source";
        const TString destination = "/Root/replication_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.Write(source, 0, 10);
        env.Read(source, 0, 6, 10);
        env.EnableMirroring(source, destination);
        env.WaitForOffsets(destination, 6, 10);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (true) {
            TStringStream response;
            const auto status = httpClient.DoGet("/viewer/capabilities", &response);
            if (status == HTTP_OK) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, status << ": " << response.Str());
            Sleep(TDuration::MilliSeconds(100));
        }

        // Rewind the source consumer through the same endpoint as the UI.
        // No new messages are written: offset changes must propagate on their own.
        TKeepAliveHttpClient::THeaders headers;
        headers["Authorization"] = "root@builtin";
        TStringStream response;
        const auto status = httpClient.DoPost(TStringBuilder()
            << "/viewer/commit_offset?database=/Root&path=" << source
            << "&consumer=reader&partition_id=0&offset=0", "", &response, headers);
        UNIT_ASSERT_VALUES_EQUAL_C(status, HTTP_OK, response.Str());
        env.WaitForOffsets(source, 0, 10);
        env.WaitForOffsets(destination, 0, 10);

        // The SDK starts reading from the beginning again, and subsequent commits
        // below the old offset must also reach the destination.
        env.Read(source, 0, 2, 10);
        env.WaitForOffsets(destination, 2, 10);
    }

    Y_UNIT_TEST(ReplicateOffsetsWithoutMessages) {
        constexpr ui64 sourceStartOffset = 300000000000;
        constexpr ui64 sourceEndOffset = sourceStartOffset + 3;
        constexpr ui64 consumerOffset = sourceStartOffset + 2;
        auto settings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        settings.PQConfig.SetMinOffset(sourceStartOffset);
        settings.PQConfig.MutableMirrorConfig()->SetRewindCommitDelaySeconds(0);
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableSkipMessagesWithObsoleteTimestamp(true);
        settings.SetFeatureFlags(flags);
        TTopicReplicationEnv env(false, settings);
        const TString source = "/Root/old_replication_source";
        const TString destination = "/Root/empty_replication_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.Write(source, sourceStartOffset, 3);
        // Verify that the source actually contains readable messages. StoreSizeBytes
        // is a metering value and can be zero for a small nonempty partition.
        env.Commit(source, sourceStartOffset);
        env.Read(source, sourceStartOffset, 2, sourceEndOffset);
        env.WaitForOffsets(source, consumerOffset, sourceEndOffset, "reader", sourceStartOffset);
        env.WaitForOffsets(destination, 0, 0, "reader", 0);

        // All existing writes precede the mirror's read timestamp. This models
        // an idle source without waiting for messages to age in wall-clock time.
        // No messages are written after mirroring starts.
        env.EnableMirroring(source, destination, TInstant::Now() + TDuration::Seconds(1));
        env.WaitForOffsets(destination, consumerOffset, sourceEndOffset, "reader", sourceEndOffset);
        env.AssertEmpty(destination, consumerOffset, sourceEndOffset);

        // Consumer offsets must keep replicating even though no data was mirrored.
        env.Commit(source, sourceEndOffset);
        env.WaitForOffsets(destination, sourceEndOffset, sourceEndOffset, "reader", sourceEndOffset);

        auto destinationSettings = env.Describe(destination);
        destinationSettings.clear_remote_mirror_rule();
        destinationSettings.mutable_attributes()->erase("_ydb_mirror_consumer_offsets");
        env.Alter(destination, destinationSettings);
        env.Setup.GetServer().KillTopicPqTablets(destination);
        env.WaitForOffsets(destination, sourceEndOffset, sourceEndOffset, "reader", sourceEndOffset);
        env.AssertEmpty(destination, sourceEndOffset, sourceEndOffset);
    }

    void TestReplicateInitialAndUpdatedMLPConsumerOffsets(bool largeMessages, bool useTopicApi = false) {
        TTopicReplicationEnv env(useTopicApi);
        const TString source = "/Root/mlp_replication_source";
        const TString destination = "/Root/mlp_replication_destination";
        const TString payloadSuffix = largeMessages ? TString(600 * 1024, 'x') : TString{};
        env.Create(source, true);
        env.Create(destination, false);
        env.AddMLPConsumer(source);
        env.AddMLPConsumer(destination);
        env.AssertReplicationConsumer(source);
        env.Write(source, 0, 10, payloadSuffix);

        // An acknowledgement beyond a gap must not advance the committed prefix.
        env.ReadMLP(source, 0, 5, payloadSuffix);
        env.CommitMLP(source, {0, 1, 2, 4});
        env.WaitForOffsets(source, 3, 10, "mlp-consumer");

        // The first replication session delivers the existing MLP offset.
        env.EnableMirroring(source, destination);
        env.WaitForOffsets(destination, 3, 10, "mlp-consumer");

        // Closing the gap advances the mirror without writing any new messages.
        env.CommitMLP(source, {3});
        env.WaitForOffsets(source, 5, 10, "mlp-consumer");
        env.WaitForOffsets(destination, 5, 10, "mlp-consumer");

        auto settings = env.Describe(destination);
        settings.clear_remote_mirror_rule();
        settings.mutable_attributes()->erase("_ydb_mirror_consumer_offsets");
        env.Alter(destination, settings);

        // Restart without a source that could reapply the offset: the MLP state
        // itself must be durable, and the uncommitted suffix must remain readable.
        env.Setup.GetServer().KillTopicPqTablets(destination);
        env.WaitForOffsets(destination, 5, 10, "mlp-consumer");
        env.ReadMLP(destination, 5, 5, payloadSuffix);
        env.CommitMLP(destination, {5, 6, 7, 8, 9});
        env.WaitForOffsets(destination, 10, 10, "mlp-consumer");
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedMLPConsumerOffsets) {
        TestReplicateInitialAndUpdatedMLPConsumerOffsets(false);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedMLPConsumerOffsetsWithLargeMessages) {
        TestReplicateInitialAndUpdatedMLPConsumerOffsets(true);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedMLPConsumerOffsetsViaTopicApi) {
        TestReplicateInitialAndUpdatedMLPConsumerOffsets(false, true);
    }

    Y_UNIT_TEST(ReplicateInitialAndUpdatedMLPConsumerOffsetsWithLargeMessagesViaTopicApi) {
        TestReplicateInitialAndUpdatedMLPConsumerOffsets(true, true);
    }

    Y_UNIT_TEST(ConsumerOffsetsSurviveSourceTabletRestart) {
        TTopicReplicationEnv env;
        const TString source = "/Root/replication_source";
        const TString destination = "/Root/replication_destination";
        env.Create(source, true);
        env.Create(destination, false);
        env.Write(source, 0, 100);
        env.Commit(source, 20);
        env.EnableMirroring(source, destination);
        env.WaitForOffsets(destination, 20, 100);

        const auto sourceBefore = env.DescribePartition(source, "replicator");
        const auto destinationBefore = env.DescribePartition(destination, "reader");
        UNIT_ASSERT(sourceBefore.GetPartitionConsumerStats());
        UNIT_ASSERT(sourceBefore.GetPartitionLocation());
        UNIT_ASSERT(destinationBefore.GetPartitionLocation());
        const auto readSessionId = sourceBefore.GetPartitionConsumerStats()->GetReadSessionId();
        UNIT_ASSERT_C(!readSessionId.empty(), "Mirrorer must have an active source read session before the restart");
        const auto sourceGeneration = sourceBefore.GetPartitionLocation()->GetGeneration();
        const auto destinationGeneration = destinationBefore.GetPartitionLocation()->GetGeneration();

        // Keep the frontend and mirror alive, restarting only the source PQ tablet.
        env.Setup.GetServer().KillTopicPqTablets(source);

        // No new messages: restoring delivery must also work through HasDataInfo.
        env.Commit(source, 40);
        env.WaitForOffsets(destination, 40, 100);

        auto checkSessionsAndGenerations = [&] {
            const auto sourceAfter = env.DescribePartition(source, "replicator");
            const auto destinationAfter = env.DescribePartition(destination, "reader");
            UNIT_ASSERT(sourceAfter.GetPartitionConsumerStats());
            UNIT_ASSERT(sourceAfter.GetPartitionLocation());
            UNIT_ASSERT(destinationAfter.GetPartitionLocation());
            UNIT_ASSERT_GT(sourceAfter.GetPartitionLocation()->GetGeneration(), sourceGeneration);
            UNIT_ASSERT_VALUES_EQUAL_C(sourceAfter.GetPartitionConsumerStats()->GetReadSessionId(), readSessionId,
                "Replication must recover without recreating the source read session");
            UNIT_ASSERT_VALUES_EQUAL_C(destinationAfter.GetPartitionLocation()->GetGeneration(), destinationGeneration,
                "Replication must recover without restarting the mirror tablet");
        };
        checkSessionsAndGenerations();

        // Ordinary messages and subsequent consumer commits must keep progressing.
        env.Write(source, 100, 20);
        env.Commit(source, 60);
        env.WaitForOffsets(destination, 60, 120);
        checkSessionsAndGenerations();
    }
}

} // namespace NKikimr::NPersQueueTests
