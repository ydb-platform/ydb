#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/ut/common/sdk_ut_common.h>

#include <ydb/public/sdk/cpp/src/library/kafka/ut/ut_common.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/test_server.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/data_plane_helpers.h>

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>

#include <ydb/core/persqueue/pqtablet/partition/mirrorer/mirrorer.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>

#include <deque>

namespace NKikimr::NPersQueueTests {

Y_UNIT_TEST_SUITE(TPersQueueMirrorer) {
    Y_UNIT_TEST(TestBasicRemote) {
        NPersQueue::TTestServer server;
        const auto& settings = server.CleverServer->GetRuntime()->GetAppData().PQConfig.GetMirrorConfig().GetPQLibSettings();

        auto fabric = std::make_shared<NKikimr::NPQ::TPersQueueMirrorReaderFactory>();
        fabric->Initialize(server.CleverServer->GetRuntime()->GetAnyNodeActorSystem(), settings);
        for (ui32 nodeId = 0; nodeId < server.CleverServer->GetRuntime()->GetNodeCount(); ++nodeId) {
            server.CleverServer->GetRuntime()->GetAppData(nodeId).PersQueueMirrorReaderFactory = fabric.get();
        }

        ui32 partitionsCount = 2;
        TString srcTopic = "topic2";
        TString dstTopic = "topic1";
        TString srcTopicFullName = "rt3.dc1--" + srcTopic;
        TString dstTopicFullName = "rt3.dc1--" + dstTopic;

        server.AnnoyingClient->CreateTopic(
            srcTopicFullName,
            partitionsCount,
            /*ui32 lowWatermark =*/ 8_MB,
            /*ui64 lifetimeS =*/ 86400,
            /*ui64 writeSpeed =*/ 20000000,
            /*TString user =*/ "",
            /*ui64 readSpeed =*/ 200000000,
            /*TVector<TString> rr =*/ {"some_user", "user"},
            /*TVector<TString> important =*/ {}
        );

        NKikimrPQ::TMirrorPartitionConfig mirrorFrom;
        mirrorFrom.SetEndpoint("localhost");
        mirrorFrom.SetEndpointPort(server.GrpcPort);
        mirrorFrom.SetTopic(srcTopic);
        mirrorFrom.SetConsumer("some_user");
        mirrorFrom.SetSyncWriteTime(true);
        //mirrorFrom.SetDatabase("/Root");
        //mirrorFrom.MutableCredentials()->SetOauthToken("test_user@" BUILTIN_ACL_DOMAIN);

        server.AnnoyingClient->CreateTopic(
            dstTopicFullName,
            partitionsCount,
            /*ui32 lowWatermark =*/ 8_MB,
            /*ui64 lifetimeS =*/ 86400,
            /*ui64 writeSpeed =*/ 20000000,
            /*TString user =*/ "",
            /*ui64 readSpeed =*/ 200000000,
            /*TVector<TString> rr =*/ {"user"},
            /*TVector<TString> important =*/ {},
            mirrorFrom
        );
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_MIRRORER});

        auto driver = server.AnnoyingClient->GetDriver();

        using namespace NYdb;

        {   // write to mirrored topic (must fail)
            auto writer = CreateSimpleWriter(*driver, dstTopic, "123");
            writer->GetInitSeqNo();

            auto res = writer->Write(TString(10, 'a'), 0);
            UNIT_ASSERT(res);
            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(!res);
        }

        {
            auto channel = grpc::CreateChannel(
                    "localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials()
            );
            auto topicStub = Ydb::Topic::V1::TopicService::NewStub(channel);
            grpc::ClientContext rcontext;
            auto writeSession = topicStub->StreamWrite(&rcontext);
            UNIT_ASSERT(writeSession);
            Ydb::Topic::StreamWriteMessage::FromClient req;
            Ydb::Topic::StreamWriteMessage::FromServer resp;
            auto* init = req.mutable_init_request();
            init->set_path(srcTopic);
            init->set_producer_id("directRpcSession");
            init->set_message_group_id("directRpcSession");
            if (!writeSession->Write(req)) {
                UNIT_FAIL("Grpc write fail");
            }
            UNIT_ASSERT(writeSession->Read(&resp));
            Cerr << "Write session init response: " << resp.DebugString() << Endl;
            req = Ydb::Topic::StreamWriteMessage::FromClient{};
            auto* write = req.mutable_write_request();
            write->set_codec(1);
            auto* msg = write->add_messages();
            msg->set_seq_no(1);
            msg->set_data("data");
            msg->mutable_created_at()->set_seconds(1000);
            {
                auto* meta = msg->add_metadata_items();
                meta->set_key("meta-key");
                meta->set_value("meta-value");
            };
            {
                auto* meta = msg->add_metadata_items();
                meta->set_key("meta-key2");
                meta->set_value("meta-value2");
            };

            if (!writeSession->Write(req)) {
                UNIT_FAIL("Grpc write fail");
            }
            UNIT_ASSERT(writeSession->Read(&resp));
            Cerr << "Write session write response: " << resp.DebugString() << Endl;

        }
        auto createTopicReader = [&](const TString& topic) {
            auto settings = NTopic::TReadSessionSettings()
                    .AppendTopics(NTopic::TTopicReadSettings(topic))
                    .ConsumerName("user")
                    .Decompress(false);

            return NTopic::TTopicClient(*driver).CreateReadSession(settings);
        };
        auto getMessagesFromTopic = [&](auto& reader) {
            TMaybe<NTopic::TReadSessionEvent::TDataReceivedEvent> result;
            while (true) {
                auto event = reader->GetEvent(true);
                if (!event)
                    return result;
                if (auto dataEvent = std::get_if<NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    result = *dataEvent;
                    break;
                } else if (auto *lockEv = std::get_if<NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    lockEv->Confirm();
                } else if (auto *releaseEv = std::get_if<NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                    releaseEv->Confirm();
                } else if (auto *closeSessionEvent = std::get_if<NTopic::TSessionClosedEvent>(&*event)) {
                    return result;
                }
            }
            return result;
        };
        auto srcReader = createTopicReader(srcTopic);
        auto dstReader = createTopicReader(dstTopic);
        auto dstEvent = getMessagesFromTopic(dstReader);
        UNIT_ASSERT(dstEvent);
        Cerr << "Destination read message: " << dstEvent->DebugString() << "\n";
        auto srcEvent = getMessagesFromTopic(srcReader);
        UNIT_ASSERT(srcEvent);
        Cerr << "Source read message: " << srcEvent->DebugString() << "\n";
        const auto& dstMessages = dstEvent->GetCompressedMessages();
        const auto& srcMessages = srcEvent->GetCompressedMessages();
        UNIT_ASSERT(srcMessages.size());
        UNIT_ASSERT_VALUES_EQUAL(srcMessages.size(), dstMessages.size());
        for (auto i = 0u; i < srcMessages.size(); i++) {
            UNIT_ASSERT_VALUES_EQUAL(dstMessages[i].GetMessageMeta()->Fields.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(srcMessages[i].GetMessageMeta()->Fields, dstMessages[i].GetMessageMeta()->Fields);

        }

        srcReader->Close(TDuration::Zero());
        dstReader->Close(TDuration::Zero());

        // write to source topic
        TVector<ui32> messagesPerPartition(partitionsCount, 0);
        for (ui32 partition = 0; partition < partitionsCount; ++partition) {
            TString sourceId = "some_sourceid_" + ToString(partition);
            std::unordered_map<std::string, std::string> sessionMeta = {
                {"some_extra_field", "some_value"},
                {"some_extra_field2", "another_value" + std::to_string(partition)},
                {"file", "/home/user/log" + std::to_string(partition)}
            };
            auto writer = CreateSimpleWriter(*driver, srcTopic, sourceId, partition + 1, std::nullopt, std::nullopt, sessionMeta);

            ui64 seqNo = writer->GetInitSeqNo();

            for (ui32 i = 1; i <= 11; ++i) {
                auto res = writer->Write(std::string(i, 'a'), ++seqNo);
                UNIT_ASSERT(res);
                ++messagesPerPartition[partition];
            }
            auto res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }
        {
            TVector<TString> base64sourceIds = {"base64:ZHNmc2Rm", "MTIzNDU=", "cXdlcnR5", "base64:bG9nYnJva2Vy", "base64:aa"};

            ui32 partition = 0;
            for (auto& sourceId : base64sourceIds) {
                auto writer = CreateSimpleWriter(*driver, srcTopic, sourceId, partition + 1);
                ui64 seqNo = writer->GetInitSeqNo();

                auto res = writer->Write("message with source id: " + sourceId, ++seqNo);
                UNIT_ASSERT(res);
                ++messagesPerPartition[partition];

                res = writer->Close(TDuration::Seconds(10));
                UNIT_ASSERT(res);
            }
        }

        auto createReader = [&](const TString& topic, ui32 partition) {
            return CreateReader(
                *driver,
                NYdb::NPersQueue::TReadSessionSettings()
                    .AppendTopics(
                        NYdb::NPersQueue::TTopicReadSettings(topic)
                            .AppendPartitionGroupIds(partition + 1)
                    )
                    .ConsumerName("shared/user")
                    .ReadOnlyOriginal(true)
                    .Decompress(false)
            );
        };

        for (ui32 partition = 0; partition < partitionsCount; ++partition) {
            auto srcReader = createReader(srcTopic, partition);
            auto dstReader = createReader(dstTopic, partition);

            for (ui32 i = 0; i < messagesPerPartition[partition]; ++i) {
                auto dstEvent = GetNextMessageSkipAssignment(dstReader, TDuration::Seconds(1));
                UNIT_ASSERT(dstEvent);
                Cerr << "Destination read message: " << dstEvent->DebugString() << "\n";
                auto srcEvent = GetNextMessageSkipAssignment(srcReader, TDuration::Seconds(1));
                UNIT_ASSERT(srcEvent);
                Cerr << "Source read message: " << srcEvent->DebugString() << "\n";

                ui64 dstPartition = dstEvent->GetPartitionStream()->GetPartitionId();
                ui64 srcPartition = srcEvent->GetPartitionStream()->GetPartitionId();
                UNIT_ASSERT_EQUAL(dstPartition, partition);
                UNIT_ASSERT_EQUAL(srcPartition, partition);

                const auto& dstMessages = dstEvent->GetCompressedMessages();
                const auto& srcMessages = srcEvent->GetCompressedMessages();

                UNIT_ASSERT_EQUAL(dstMessages.size(), srcMessages.size());

                for (size_t i = 0; i < dstMessages.size(); ++i) {
                    UNIT_ASSERT_EQUAL(srcMessages[i].GetBlocksCount(), 1);
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetBlocksCount(), 1);
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetData(), srcMessages[i].GetData());
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetCodec(), srcMessages[i].GetCodec());
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetOffset(0), srcMessages[i].GetOffset(0));
                    Cerr << "SRC " << srcMessages[i].GetMessageGroupId(0) << " DST " << dstMessages[i].GetMessageGroupId(0) << "\n";
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetMessageGroupId(0), srcMessages[i].GetMessageGroupId(0));
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetSeqNo(0), srcMessages[i].GetSeqNo(0));
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetCreateTime(0), srcMessages[i].GetCreateTime(0));
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetWriteTime(0), srcMessages[i].GetWriteTime(0));
                    UNIT_ASSERT_EQUAL(dstMessages[i].GetIp(0), srcMessages[i].GetIp(0));

                    const auto& dstMeta = dstMessages[i].GetMeta(0)->Fields;
                    const auto& srcMeta = srcMessages[i].GetMeta(0)->Fields;
                    UNIT_ASSERT_VALUES_EQUAL(dstMeta.size(), srcMeta.size());
                    for (auto& item : srcMeta) {
                        UNIT_ASSERT(dstMeta.count(item.first));
                        UNIT_ASSERT_EQUAL(dstMeta.at(item.first), item.second);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(MirrorKafkaBatchesAsBatches) {
        auto pqSettings = NYdb::NTopic::NTests::TTopicSdkTestSetup::MakeServerSettings();
        NPQ::NTest::EnableTopicBatching(pqSettings);

        NYdb::NTopic::NTests::TTopicSdkTestSetup setup("MirrorKafkaBatchesAsBatches", pqSettings, false);
        auto& server = setup.GetServer();
        const auto& settings = server.CleverServer->GetRuntime()->GetAppData().PQConfig.GetMirrorConfig().GetPQLibSettings();

        auto fabric = std::make_shared<NKikimr::NPQ::TPersQueueMirrorReaderFactory>();
        fabric->Initialize(server.CleverServer->GetRuntime()->GetAnyNodeActorSystem(), settings);
        for (ui32 nodeId = 0; nodeId < server.CleverServer->GetRuntime()->GetNodeCount(); ++nodeId) {
            server.CleverServer->GetRuntime()->GetAppData(nodeId).PersQueueMirrorReaderFactory = fabric.get();
        }

        const TString srcTopic = "batch_source";
        const TString dstTopic = "batch_mirror";
        const TString srcTopicFullName = "rt3.dc1--" + srcTopic;
        const TString dstTopicFullName = "rt3.dc1--" + dstTopic;
        const TString srcTopicSdkPath = "PQ/" + srcTopicFullName;
        const TString dstTopicPath = "/Root/" + dstTopicFullName;
        const TString mirrorConsumer = "mirror_user";
        const TString readerConsumer = "reader";

        setup.CreateTopic(srcTopicSdkPath, mirrorConsumer, 1);

        NKikimrPQ::TMirrorPartitionConfig mirrorFrom;
        mirrorFrom.SetEndpoint("localhost");
        mirrorFrom.SetEndpointPort(server.GrpcPort);
        mirrorFrom.SetTopic(setup.GetFullTopicPath(srcTopicSdkPath));
        mirrorFrom.SetConsumer(mirrorConsumer);

        auto driver = server.AnnoyingClient->GetDriver();
        NYdb::NTopic::TTopicClient client(*driver);

        TRequestCreatePQ createDstTopic(
            dstTopicFullName,
            /*partitionsCount =*/ 1,
            /*cacheSize =*/ 0,
            /*lifetimeS =*/ 86400,
            /*lowWatermark =*/ 8_MB,
            /*writeSpeed =*/ 20000000,
            /*user =*/ "",
            /*readSpeed =*/ 200000000,
            /*rr =*/ {readerConsumer},
            /*important =*/ {},
            mirrorFrom
        );
        server.AnnoyingClient->CreateTopic(createDstTopic, false);

        const TInstant createDeadline = TInstant::Now() + TDuration::Seconds(30);
        bool dstTopicCreated = false;
        while (TInstant::Now() < createDeadline) {
            auto describeResult = client.DescribeTopic(dstTopicPath).GetValueSync();
            if (describeResult.IsSuccess()) {
                dstTopicCreated = true;
                break;
            }
            Sleep(TDuration::MilliSeconds(500));
        }
        UNIT_ASSERT_C(dstTopicCreated, TStringBuilder() << "Timed out waiting for topic " << dstTopicPath);

        constexpr size_t dataSize = 16;
        constexpr ui64 maxBatchMessageCount = 5;
        constexpr ui64 sequenceModulus = static_cast<ui64>(Max<i32>()) + 1;
        const TVector<std::tuple<ui64, ui32, char>> writes = {
            {sequenceModulus - 2, 5, 'a'},
            {sequenceModulus + 3, 3, 'b'},
        };

        NPQ::NTest::WriteKafkaBatchMessages(
            client,
            setup.GetFullTopicPath(srcTopicSdkPath),
            "batch_producer",
            dataSize,
            maxBatchMessageCount,
            writes
        );

        auto dstReader = client.CreateReadSession(
            NYdb::NTopic::TReadSessionSettings()
                .AppendTopics(NYdb::NTopic::TTopicReadSettings(dstTopicPath).AppendPartitionIds(0))
                .ConsumerName(readerConsumer)
                .Decompress(false)
        );

        TVector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage> mirroredBatches;
        const TInstant deadline = TInstant::Now() + TDuration::Seconds(60);
        while (mirroredBatches.size() < writes.size() && TInstant::Now() < deadline) {
            auto event = GetNextMessageSkipAssignment(dstReader, TDuration::Seconds(5));
            UNIT_ASSERT_C(event, "Timed out waiting for mirrored batch");
            UNIT_ASSERT(event->HasCompressedMessages());
            for (auto& message : event->GetCompressedMessages()) {
                mirroredBatches.push_back(std::move(message));
            }
        }
        dstReader->Close(TDuration::Zero());

        UNIT_ASSERT_VALUES_EQUAL(mirroredBatches.size(), writes.size());

        ui64 expectedOffset = 0;
        for (size_t i = 0; i < writes.size(); ++i) {
            const auto& [firstSeqNo, messageCount, fill] = writes[i];
            const auto& message = mirroredBatches[i];

            UNIT_ASSERT_VALUES_EQUAL(message.GetCodec(), NYdb::NTopic::ECodec::KAFKA_BATCH);
            UNIT_ASSERT_VALUES_EQUAL(message.GetOffset(), expectedOffset);
            UNIT_ASSERT_VALUES_EQUAL(message.GetSeqNo(), firstSeqNo % sequenceModulus);

            auto header = NKafka::ReadKafkaBatchHeader(message.GetData());
            UNIT_ASSERT(header);
            UNIT_ASSERT_VALUES_EQUAL(header->RecordsCount, static_cast<i32>(messageCount));

            auto [error, maxSeqNo] = NKafka::GetBatchMaxSeqNo(*header, message.GetSeqNo());
            UNIT_ASSERT_VALUES_EQUAL(error, NKafka::EKafkaErrors::NONE_ERROR);
            UNIT_ASSERT_VALUES_EQUAL(maxSeqNo, (firstSeqNo + messageCount - 1) % sequenceModulus);

            auto batch = NKafka::ReadKafkaRecordBatch(message.GetData());
            UNIT_ASSERT_VALUES_EQUAL(batch.Records.size(), messageCount);
            NKafka::NTest::AssertKafkaBatchPayload(message.GetData(), messageCount, fill, dataSize);
            for (ui32 recordIndex = 0; recordIndex < messageCount; ++recordIndex) {
                UNIT_ASSERT_VALUES_EQUAL(batch.Records[recordIndex].OffsetDelta, recordIndex);
                UNIT_ASSERT_VALUES_EQUAL(NKafka::GetRecordSeqNo(batch, recordIndex, batch.Records[recordIndex]),
                    (firstSeqNo + recordIndex) % sequenceModulus);
                const auto ydbSeqNo = NKafka::GetYdbRecordSeqNo(batch.Records[recordIndex]);
                UNIT_ASSERT(ydbSeqNo);
                UNIT_ASSERT_VALUES_EQUAL(*ydbSeqNo, firstSeqNo + recordIndex);
            }

            expectedOffset += messageCount;
        }
    }

    Y_UNIT_TEST(StopsPackingOnOffsetGap) {
        using TCompressedMessage = NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage;
        using TMessageInformation = NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessageInformation;

        auto makeMessage = [](ui64 offset, ui64 seqNo) {
            auto meta = MakeIntrusive<NYdb::NTopic::TWriteSessionMeta>();
            auto messageMeta = MakeIntrusive<NYdb::NTopic::TMessageMeta>();
            const TString data = "payload";
            TMessageInformation info(
                offset,
                "producer",
                seqNo,
                TInstant::MilliSeconds(1000),
                TInstant::MilliSeconds(2000),
                meta,
                messageMeta,
                data.size(),
                "producer"
            );
            return TCompressedMessage(NYdb::NTopic::ECodec::RAW, data, std::move(info), nullptr);
        };

        auto fillWriteRequest = [](NKikimrClient::TPersQueuePartitionRequest& request, std::deque<TCompressedMessage>& queue) {
            bool incorrectRequest = false;
            ui64 nextOffset = 0;
            size_t packed = 0;
            while (!queue.empty() && NPQ::AppendToWriteRequest(request, queue.front(), incorrectRequest, nextOffset)) {
                queue.pop_front();
                ++packed;
            }
            UNIT_ASSERT(!incorrectRequest);
            return packed;
        };

        std::deque<TCompressedMessage> queue;
        queue.push_back(makeMessage(0, 1));
        queue.push_back(makeMessage(1, 2));
        queue.push_back(makeMessage(3, 3));

        NKikimrClient::TPersQueuePartitionRequest prefix;
        UNIT_ASSERT_VALUES_EQUAL(fillWriteRequest(prefix, queue), 2u);
        UNIT_ASSERT_VALUES_EQUAL(prefix.GetCmdWriteOffset(), 0);
        UNIT_ASSERT_VALUES_EQUAL(prefix.CmdWriteSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(prefix.GetCmdWrite(0).GetSeqNo(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prefix.GetCmdWrite(1).GetSeqNo(), 2);

        UNIT_ASSERT_VALUES_EQUAL(queue.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(queue.front().GetOffset(), 3u);

        NKikimrClient::TPersQueuePartitionRequest rest;
        UNIT_ASSERT_VALUES_EQUAL(fillWriteRequest(rest, queue), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rest.GetCmdWriteOffset(), 3);
        UNIT_ASSERT_VALUES_EQUAL(rest.CmdWriteSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rest.GetCmdWrite(0).GetSeqNo(), 3);
        UNIT_ASSERT(queue.empty());
    }

    Y_UNIT_TEST(ValidStartStream) {
        using namespace NYdb::NTopic;

        NPersQueue::TTestServer server;
        TString topic = "topic1";
        TString topicFullName = "rt3.dc1--" + topic;

        server.AnnoyingClient->CreateTopic(topicFullName, 1);

        auto driver = server.AnnoyingClient->GetDriver();
        auto writer = CreateSimpleWriter(*driver, topic, "src-id-test");
        for (auto i = 0u; i < 5; i++) {
            auto res = writer->Write(TString(10, 'a'));
            UNIT_ASSERT(res);
        }

        auto createTopicReader = [&](const TString& topic) {
            auto settings = TReadSessionSettings()
                    .AppendTopics(TTopicReadSettings(topic))
                    .ConsumerName("shared/user")
                    .Decompress(false);

            return TTopicClient(*driver).CreateReadSession(settings);
        };
        auto reader = createTopicReader(topic);
        ui64 messagesGot = 0;
        while(true) {
            auto event = reader->GetEvent(true);
            UNIT_ASSERT(event);
            if (auto* dataEvent = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (auto msg : dataEvent->GetCompressedMessages()) {
                    msg.Commit();
                    messagesGot++;
                }
                if (messagesGot == 5) {
                    reader->Close();
                }
            } else if (auto* lockEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    lockEv->Confirm();
            } else if (auto* releaseEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                releaseEv->Confirm();
            } else if (std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_ASSERT_VALUES_EQUAL(messagesGot, 5);
                break;
            }
        }

        for (auto i = 0u; i < 5; i++) {
            auto res = writer->Write(TString(10, 'b'));
            UNIT_ASSERT(res);
        }

        auto res = writer->Close(TDuration::Seconds(10));
        UNIT_ASSERT(res);

        reader = createTopicReader(topic);
        bool gotData = false;
        while(!gotData) {
            auto event = reader->GetEvent(true);
            UNIT_ASSERT(event);
            if (std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                gotData = true;
            } else if (auto* lockEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    lockEv->Confirm(5);
            } else if (auto* closeSessionEvent = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closeSessionEvent->DebugString());
                break;
            }
        }
    }

    void SkipMessagesWithObsoleteTimestampImpl(TMaybe<TDuration> retentionPeriod, const ui32 dstTopicPrefillSize, TExplicitType<bool> withRestart) {
        NKikimrConfig::TFeatureFlags ff;
        ff.SetEnableSkipMessagesWithObsoleteTimestamp(true);

        auto pqSettings = NKikimr::NPersQueueTests::PQSettings(0);
        pqSettings.SetFeatureFlags(ff);
        pqSettings.PQConfig.MutableCompactionConfig()->SetBlobsCount(0);
        pqSettings.PQConfig.MutableCompactionConfig()->SetBlobsSize(8_MB);
        pqSettings.PQConfig.MutableMirrorConfig()->SetRewindCommitDelaySeconds(3);

        NPersQueue::TTestServer server(pqSettings);

        const auto& mirrorSettings = server.CleverServer->GetRuntime()->GetAppData().PQConfig.GetMirrorConfig().GetPQLibSettings();
        auto fabric = std::make_shared<NKikimr::NPQ::TPersQueueMirrorReaderFactory>();
        fabric->Initialize(server.CleverServer->GetRuntime()->GetAnyNodeActorSystem(), mirrorSettings);
        for (ui32 nodeId = 0; nodeId < server.CleverServer->GetRuntime()->GetNodeCount(); ++nodeId) {
            server.CleverServer->GetRuntime()->GetAppData(nodeId).PersQueueMirrorReaderFactory = fabric.get();
        }
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_MIRRORER, NKikimrServices::PERSQUEUE});

        constexpr ui32 nMsg = 1000;
        constexpr ui32 messageSize = 90_KB;
        const TString srcTopic = "src_topic";
        const TString dstTopic = "dst_topic";
        const TString srcTopicFullName = "rt3.dc1--" + srcTopic;
        const TString dstTopicFullName = "rt3.dc1--" + dstTopic;
        const TString mirrorConsumer = "mirror_consumer";

        server.AnnoyingClient->CreateTopic(
            srcTopicFullName,
            /*partitionsCount =*/ 1,
            /*lowWatermark =*/ 8_MB,
            /*lifetimeS =*/ retentionPeriod.GetOrElse(TDuration::Hours(24)).Seconds(),
            /*writeSpeed =*/ 20000000,
            /*user =*/ "",
            /*readSpeed =*/ 200000000,
            /*rr =*/ {mirrorConsumer}
        );

        auto driver = server.AnnoyingClient->GetDriver();

        auto writeMessagesToTopic = [&driver](const TString& topicName, ui32 n) {
            auto writer = CreateSimpleWriter(*driver, topicName, "src_writer", 1, "raw");
            ui64 seqNo = writer->GetInitSeqNo();
            for (ui32 i = 0; i < n; ++i) {
                UNIT_ASSERT(writer->Write(TString("payload-") + ToString(i) + TString(messageSize, '-'), ++seqNo));
            }
            UNIT_ASSERT(writer->Close(TDuration::Seconds(10)));
        };
        // Write nMsg messages to the source topic.
        writeMessagesToTopic(srcTopicFullName, nMsg);

        if (dstTopicPrefillSize) {
            server.AnnoyingClient->CreateTopic(
                dstTopicFullName,
                /*partitionsCount =*/1,
                /*lowWatermark =*/8_MB,
                /*lifetimeS =*/86400,
                /*writeSpeed =*/20000000,
                /*user =*/"",
                /*readSpeed =*/200000000,
                /*rr =*/{"reader"},
                /*important =*/{},
                {}
            );
            writeMessagesToTopic(dstTopicFullName, dstTopicPrefillSize);
        }



        NYdb::NTopic::TTopicClient topicClient(*driver);

        auto waitForStartOffsetChange = [&topicClient](const TString& topicFullName, TDuration waitDuration = TDuration::Seconds(30)) {
            const TInstant describeDeadline = waitDuration.ToDeadLine();
            bool shiftedStartOffset = false;
            while (TInstant::Now() < describeDeadline) {
                Cerr << "Waiting for blobs cleanup\n";
                auto descr = topicClient.DescribePartition(
                                            "/Root/PQ/" + topicFullName,
                                            0,
                                            NYdb::NTopic::TDescribePartitionSettings().IncludeStats(true))
                                 .GetValueSync();
                if (!descr.IsSuccess()) {
                    Cerr << "DescribeConsumer failed: " << descr.GetIssues().ToString() << Endl;
                    Sleep(TDuration::Seconds(1));
                    continue;
                }

                const auto& stats = descr.GetPartitionDescription().GetPartition().GetPartitionStats();
                UNIT_ASSERT(stats.has_value());

                Cerr << "PartitionStats: " << LabeledOutput(stats->GetStartOffset(), stats->GetEndOffset(), stats->GetStoreSizeBytes()) << "\n";
                if (stats->GetStartOffset() != 0) {
                    shiftedStartOffset = true;
                    break;
                }
                Sleep(TDuration::MilliSeconds(250));
            }
            UNIT_ASSERT_C(shiftedStartOffset, "Start offset not changed in topic " << topicFullName);
        };

        if (!retentionPeriod.Empty()) {
            waitForStartOffsetChange(srcTopicFullName);
        }

        Sleep(TDuration::Seconds(2));
        const TInstant readFromTs = TInstant::Now() + TDuration::Seconds(1);

        NKikimrPQ::TMirrorPartitionConfig mirrorFrom;
        mirrorFrom.SetEndpoint("localhost");
        mirrorFrom.SetEndpointPort(server.GrpcPort);
        mirrorFrom.SetTopic(srcTopic);
        mirrorFrom.SetConsumer(mirrorConsumer);
        mirrorFrom.SetSyncWriteTime(true);
        mirrorFrom.SetReadFromTimestampsMs(readFromTs.MilliSeconds());

        if (dstTopicPrefillSize) {
            server.AnnoyingClient->AlterTopic(
                dstTopicFullName,
                1,
                0,
                86400,
                true,
                mirrorFrom
            );
        } else {
            server.AnnoyingClient->CreateTopic(
                dstTopicFullName,
                /*partitionsCount =*/ 1,
                /*lowWatermark =*/ 8_MB,
                /*lifetimeS =*/ 86400,
                /*writeSpeed =*/ 20000000,
                /*user =*/ "",
                /*readSpeed =*/ 200000000,
                /*rr =*/ {"reader"},
                /*important =*/ {},
                mirrorFrom
            );
        }
        // Repeatedly Describe the source topic until the mirror_consumer commits all messages.
        const TInstant describeDeadline = TDuration::Seconds(180).ToDeadLine();
        bool committed = false;
        while (TInstant::Now() < describeDeadline) {
            auto descr = topicClient.DescribeConsumer(
                "/Root/PQ/" + srcTopicFullName,
                mirrorConsumer,
                NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)
            ).GetValueSync();
            if (!descr.IsSuccess()) {
                Cerr << "DescribeConsumer failed: " << descr.GetIssues().ToString() << Endl;
                Sleep(TDuration::Seconds(1));
                continue;
            }
            const auto& partitions = descr.GetConsumerDescription().GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            const auto& stats = partitions[0].GetPartitionConsumerStats();
            if (stats) {
                Cerr << "ConsumerStats: reader=" << stats->GetReaderName()
                     << " committed=" << stats->GetCommittedOffset() << Endl;
                if (!stats->GetReaderName().empty() && stats->GetCommittedOffset() == nMsg) {
                    committed = true;
                    break;
                }
            }
            Sleep(TDuration::MilliSeconds(250));
        }
        UNIT_ASSERT_C(committed, "mirror_consumer did not commit all skipped messages within timeout");

        if (withRestart) {
            server.KillTopicPqTablets("/Root/PQ/" + dstTopicFullName);
            Sleep(TDuration::Seconds(1));
        }

        const TInstant allCommitedTimestamp = TInstant::Now();

        // Read from the destination topic; nothing must be there except the prefill messages
        auto dstReader = topicClient.CreateReadSession(
            NYdb::NTopic::TReadSessionSettings()
                .AppendTopics(NYdb::NTopic::TTopicReadSettings(dstTopic).AppendPartitionIds(0))
                .ConsumerName("reader")
        );

        NYdb::NTopic::TPartitionSession::TPtr session;
        size_t messageCount = 0;
        TInstant dstDeadline = TInstant::Max();
        TInstant lastStatusRequest = TInstant::Zero();
        bool actualWriteTimeHighWatermark = false;
        while (TInstant::Now() < dstDeadline || !actualWriteTimeHighWatermark) {
            dstReader->WaitEvent().Wait(Min(dstDeadline, TDuration::MilliSeconds(100).ToDeadLine()));
            auto event = dstReader->GetEvent(false);
            if (!event) {
                if (TInstant::Now() - lastStatusRequest > TDuration::Seconds(1) && session) {
                    lastStatusRequest = TInstant::Now();
                    session->RequestStatus();
                }
                continue;
            }
            if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                messageCount += data->GetMessagesCount();
            } else if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                session = start->GetPartitionSession();
                start->Confirm();
                dstDeadline = TDuration::Seconds(10).ToDeadLine();
            } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                session.Reset();
                stop->Confirm();
            } else if (auto* status = std::get_if<NYdb::NTopic::TReadSessionEvent::TPartitionSessionStatusEvent>(&*event)) {
                Cerr << "Status event:"
                    << " " << status->DebugString()
                    << " " << LabeledOutput(allCommitedTimestamp)
                    << " " << "diff_ms=" << (allCommitedTimestamp - status->GetWriteTimeHighWatermark()).MilliSeconds()
                    << "\n";
                actualWriteTimeHighWatermark = (status->GetWriteTimeHighWatermark() >= allCommitedTimestamp);
            } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                break;
            }
        }
        dstReader->Close(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(messageCount, dstTopicPrefillSize);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestamp) {
        SkipMessagesWithObsoleteTimestampImpl(Nothing(), 0, false);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampWithRetention) {
        SkipMessagesWithObsoleteTimestampImpl(TDuration::Seconds(1), 0, false);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampInNonEmptyDestinationTopic) {
        SkipMessagesWithObsoleteTimestampImpl(Nothing(), 250, false);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampWithRetentionInNonEmptyDestinationTopic) {
        SkipMessagesWithObsoleteTimestampImpl(TDuration::Seconds(1), 250, false);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampWithRestart) {
        SkipMessagesWithObsoleteTimestampImpl(Nothing(), 0, true);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampWithRetentionWithRestart) {
        SkipMessagesWithObsoleteTimestampImpl(TDuration::Seconds(1), 0, true);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampInNonEmptyDestinationTopicWithRestart) {
        SkipMessagesWithObsoleteTimestampImpl(Nothing(), 250, true);
    }

    Y_UNIT_TEST(SkipMessagesWithObsoleteTimestampWithRetentionInNonEmptyDestinationTopicWithRestart) {
        SkipMessagesWithObsoleteTimestampImpl(TDuration::Seconds(1), 250, true);
    }

}
} // NKikimr::NPersQueueTests
