#include "actors/read_session_actor.h"
#include "actors/helpers.h"
#include <cmath>
#include <ydb/services/persqueue_v1/ut/pq_data_writer.h>
#include <ydb/services/persqueue_v1/ut/api_test_setup.h>
#include <ydb/services/persqueue_v1/ut/rate_limiter_test_setup.h>
#include <ydb/services/persqueue_v1/ut/test_utils.h>
#include <ydb/services/persqueue_v1/ut/persqueue_test_fixture.h>
#include <ydb/services/persqueue_v1/ut/functions_executor_wrapper.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc_bi_streaming.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/testlib/test_pq_client.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>

#include <ydb/library/aclib/aclib.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/src/library/persqueue/obfuscate/obfuscate.h>
#include <ydb/library/persqueue/tests/counters.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>

#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <google/protobuf/text_format.h>
#include <google/protobuf/util/message_differencer.h>

#include <util/string/join.h>
#include <util/system/sanitizers.h>
#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/generic/scope.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>

#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>

#include <ydb/public/sdk/cpp/src/client/persqueue_public/persqueue.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/data_plane_helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/coordination/coordination.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/rate_limiter/rate_limiter.h>

#include <thread>
#include <mutex>
#include <atomic>


namespace NKikimr::NPersQueueTests {

using namespace Tests;
using namespace NKikimrClient;
using namespace Ydb::PersQueue;
using namespace Ydb::PersQueue::V1;
using namespace NThreading;
using namespace NNetClassifier;

TAutoPtr<IEventHandle> GetClassifierUpdate(TServer& server, const TActorId sender) {
    auto& actorSystem = *server.GetRuntime();
    actorSystem.Send(
            new IEventHandle(MakeNetClassifierID(), sender,
            new TEvNetClassifier::TEvSubscribe()
        ));

    TAutoPtr<IEventHandle> handle;
    actorSystem.GrabEdgeEvent<NNetClassifier::TEvNetClassifier::TEvClassifierUpdate>(handle);

    UNIT_ASSERT(handle);
    UNIT_ASSERT_VALUES_EQUAL(handle->Recipient, sender);

    return handle;
}

THolder<TTempFileHandle> CreateNetDataFile(const TString& content) {
    auto netDataFile = MakeHolder<TTempFileHandle>();

    netDataFile->Write(content.data(), content.size());
    netDataFile->FlushData();

    return netDataFile;
}

static TString FormNetData() {
    return "10.99.99.224/32\tSAS\n"
           "::1/128\tVLA\n";
}

NYdb::NPersQueue::TTopicReadSettings MakeTopicReadSettings(const TString& topic,
                                                           const TVector<ui32>& groupIds)
{
    NYdb::NPersQueue::TTopicReadSettings settings{topic};
    for (ui32 groupId : groupIds) {
        settings.AppendPartitionGroupIds(groupId);
    }
    return settings;
}

NYdb::NPersQueue::TReadSessionSettings MakeReadSessionSettings(const NYdb::NPersQueue::TTopicReadSettings& topicSettings,
                                                               const TString& consumer,
                                                               bool readOnlyOriginal)
{
    NYdb::NPersQueue::TReadSessionSettings settings;
    settings.AppendTopics(topicSettings);
    settings.ConsumerName(consumer);
    settings.ReadOnlyOriginal(readOnlyOriginal);
    return settings;
}

namespace {
    const static TString DEFAULT_TOPIC_NAME = "rt3.dc1--topic1";
    const static TString SHORT_TOPIC_NAME = "topic1";
}

#define MAKE_INSECURE_STUB(Service)                                       \
    std::shared_ptr<grpc::Channel> Channel_;                              \
    std::unique_ptr<Service::Stub> StubP_;                                \
                                                                          \
    {                                                                     \
        grpc::ChannelArguments args;                                      \
        args.SetMaxReceiveMessageSize(64_MB);                             \
        args.SetMaxSendMessageSize(64_MB);                                \
        Channel_ = grpc::CreateCustomChannel(                             \
            "localhost:" + ToString(server.Server->GrpcPort),             \
            grpc::InsecureChannelCredentials(),                           \
            args                                                          \
        );                                                                \
        StubP_ = Service::NewStub(Channel_);                              \
    }                                                                     \
    grpc::ClientContext rcontext;

Y_UNIT_TEST_SUITE(TPersQueueTest) {
    Y_UNIT_TEST(AllEqual) {
        using NGRpcProxy::V1::AllEqual;

        UNIT_ASSERT(AllEqual(0));
        UNIT_ASSERT(AllEqual(0, 0));
        UNIT_ASSERT(AllEqual(0, 0, 0));
        UNIT_ASSERT(AllEqual(1, 1, 1));
        UNIT_ASSERT(AllEqual(1, 1, 1, 1, 1, 1));
        UNIT_ASSERT(!AllEqual(1, 0));
        UNIT_ASSERT(!AllEqual(0, 1));
        UNIT_ASSERT(!AllEqual(0, 1, 0));
        UNIT_ASSERT(!AllEqual(1, 1, 0));
        UNIT_ASSERT(!AllEqual(0, 1, 1));
        UNIT_ASSERT(!AllEqual(1, 1, 1, 1, 1, 0));
    }

    Y_UNIT_TEST(SetupLockSession2) {
        Cerr << "=== Start server\n";
        TPersQueueV1TestServer server;
        Cerr << "=== Started server\n";
        SET_LOCALS;
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);

        const TString topicPath = server.GetTopicPathMultipleDC();

        auto driver = server.Server->AnnoyingClient->GetDriver();

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{topicPath}).ReadMirrored("dc1");
        Cerr << "=== Create reader\n";
        auto reader = CreateReader(*driver, settings);

        Cerr << "===Start reader event loop\n";
        for (ui32 i = 0; i < 2; ++i) {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << "===Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev);

            UNIT_ASSERT(ev->GetPartitionStream()->GetTopicPath() == topicPath);
            UNIT_ASSERT(ev->GetPartitionStream()->GetCluster() == "dc1" || ev->GetPartitionStream()->GetCluster() == "dc2");
            UNIT_ASSERT(ev->GetPartitionStream()->GetPartitionId() == 0);

        }
        auto wait = reader->WaitEvent();
        UNIT_ASSERT(!wait.Wait(TDuration::Seconds(1)));
        Cerr << "======Altering topic\n";
        pqClient->AlterTopicNoLegacy("/Root/PQ/rt3.dc2--acc--topic2dc", 2);
        Cerr << "======Alter topic done\n";
        UNIT_ASSERT(wait.Wait(TDuration::Seconds(5)));

        auto msg = reader->GetEvent(true, 1);
        UNIT_ASSERT(msg);

        Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

        auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

        UNIT_ASSERT(ev);

        UNIT_ASSERT(ev->GetPartitionStream()->GetTopicPath() == topicPath);
        UNIT_ASSERT(ev->GetPartitionStream()->GetCluster() == "dc2");
        UNIT_ASSERT(ev->GetPartitionStream()->GetPartitionId() == 1);
    }


    Y_UNIT_TEST(SetupLockSession) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::PersQueue::V1::PersQueueService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

        auto readStream = StubP_->MigrationStreamingRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            MigrationStreamingReadClientMessage  req;
            MigrationStreamingReadServerMessage resp;

            req.mutable_init_request()->add_topics_read_settings()->set_topic("acc/topic1");

            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_read_only_original(true);
            req.mutable_init_request()->mutable_read_params()->set_max_read_messages_count(1);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.response_case() == MigrationStreamingReadServerMessage::kInitResponse);
            //send some reads
            req.Clear();
            req.mutable_read();
            for (ui32 i = 0; i < 10; ++i) {
                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }
        Cerr << "===First block done\n";
        {
            Sleep(TDuration::Seconds(10));
            ReadInfoRequest request;
            ReadInfoResponse response;
            request.mutable_consumer()->set_path("user");
            request.set_get_only_original(true);
            request.add_topics()->set_path("acc/topic1");
            grpc::ClientContext rcontext;
            auto status = StubP_->GetReadSessionsInfo(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            ReadInfoResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << "Read info response: " << response << Endl << res << Endl;
            UNIT_ASSERT_VALUES_EQUAL(res.topics_size(), 1);
            UNIT_ASSERT(res.topics(0).status() == Ydb::StatusIds::SUCCESS);
        }
        Cerr << "===Second block done\n";

        ui64 assignId = 0;
        {
            MigrationStreamingReadClientMessage  req;
            MigrationStreamingReadServerMessage resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.response_case() == MigrationStreamingReadServerMessage::kAssigned);
            UNIT_ASSERT(resp.assigned().topic().path() == "acc/topic1");
            UNIT_ASSERT(resp.assigned().cluster() == "dc1");
            UNIT_ASSERT(resp.assigned().partition() == 0);

            assignId = resp.assigned().assign_id();

            req.Clear();
            req.mutable_start_read()->mutable_topic()->set_path("acc/topic1");
            req.mutable_start_read()->set_cluster("dc1");
            req.mutable_start_read()->set_partition(0);
            req.mutable_start_read()->set_assign_id(354235); // invalid id should receive no reaction

            req.mutable_start_read()->set_read_offset(10);
            UNIT_ASSERT_C(readStream->Write(req), "write fail");

            Sleep(TDuration::MilliSeconds(100));

            req.Clear();
            req.mutable_start_read()->mutable_topic()->set_path("acc/topic1");
            req.mutable_start_read()->set_cluster("dc1");
            req.mutable_start_read()->set_partition(0);
            req.mutable_start_read()->set_assign_id(assignId);

            req.mutable_start_read()->set_read_offset(10);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

        }
        Cerr << "===Third block done\n";

        auto driver = server.Server->AnnoyingClient->GetDriver();

        {
            auto writer = CreateSimpleWriter(*driver, "acc/topic1", "source");
            for (int i = 1; i < 17; ++i) {
                bool res = writer->Write("valuevaluevalue" + ToString(i), i);
                UNIT_ASSERT(res);
            }
            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }
        Cerr << "===4th block done\n";

        //check read results
        MigrationStreamingReadServerMessage resp;
        for (ui32 i = 10; i < 16; ++i) {
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Got read response " << resp << "\n";
            UNIT_ASSERT_C(resp.response_case() == MigrationStreamingReadServerMessage::kDataBatch, resp);
            UNIT_ASSERT(resp.data_batch().partition_data_size() == 1);
            UNIT_ASSERT(resp.data_batch().partition_data(0).batches_size() == 1);
            UNIT_ASSERT(resp.data_batch().partition_data(0).batches(0).message_data_size() == 1);
            UNIT_ASSERT(resp.data_batch().partition_data(0).batches(0).message_data(0).offset() == i);
        }
        //TODO: restart here readSession and read from position 10
        {
            MigrationStreamingReadClientMessage  req;
            MigrationStreamingReadServerMessage resp;

            auto cookie = req.mutable_commit()->add_cookies();
            cookie->set_assign_id(assignId);
            cookie->set_partition_cookie(1);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT_C(resp.response_case() == MigrationStreamingReadServerMessage::kCommitted, resp);
        }


        Cerr << "=== ===AlterTopic\n";
        pqClient->AlterTopic("rt3.dc1--acc--topic1", 10);
        {
            ReadInfoRequest request;
            ReadInfoResponse response;
            request.mutable_consumer()->set_path("user");
            request.set_get_only_original(false);
            request.add_topics()->set_path("acc/topic1");
            grpc::ClientContext rcontext;
            auto status = StubP_->GetReadSessionsInfo(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            ReadInfoResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << "Get read session info response: " << response << "\n" << res << "\n";
//            UNIT_ASSERT(res.sessions_size() == 1);
            UNIT_ASSERT_VALUES_EQUAL(res.topics_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(res.topics(0).partitions_size(), 10);
        }
        Cerr << "=== ===AlterTopic block done\n";
        {
            ReadInfoRequest request;
            ReadInfoResponse response;
            request.mutable_consumer()->set_path("user");
            request.set_get_only_original(false);
            request.add_topics()->set_path("acc/topic1");
            grpc::ClientContext rcontext;

            pqClient->MarkNodeInHive(runtime, 0, false);
            pqClient->MarkNodeInHive(runtime, 1, false);

            pqClient->RestartBalancerTablet(runtime, "rt3.dc1--acc--topic1");
            auto status = StubP_->GetReadSessionsInfo(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            ReadInfoResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << "Read sessions info response: " << response << "\nResult: " << res << "\n";
            UNIT_ASSERT(res.topics().size() == 1);
            UNIT_ASSERT(res.topics(0).partitions(0).status() == Ydb::StatusIds::UNAVAILABLE);
        }
    }

    void TestStreamReadCreateAndDestroyMsgs(bool directRead = false) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // add 2nd partition in this topic
        pqClient->AlterTopic("rt3.dc1--acc--topic1", 2);

        // init 1st read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");
            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_direct_read(directRead);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            //send some reads
            req.Clear();
            req.mutable_read_request()->set_bytes_size(256);
            for (ui32 i = 0; i < 10; ++i) {
                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }

        // await both CreatePartitionStreamRequest from Server
        // confirm both
        ui64 assignId = 0;
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            TVector<i64> partition_ids;
            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().path() == "acc/topic1");
            partition_ids.push_back(resp.start_partition_session_request().partition_session().partition_id());

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().path() == "acc/topic1");
            partition_ids.push_back(resp.start_partition_session_request().partition_session().partition_id());

            std::sort(partition_ids.begin(), partition_ids.end());
            UNIT_ASSERT((partition_ids == TVector<i64>{0, 1}));

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();

            req.Clear();

            // invalid id should receive no reaction
            req.mutable_start_partition_session_response()->set_partition_session_id(1124134);

            UNIT_ASSERT_C(readStream->Write(req), "write fail");

            Sleep(TDuration::MilliSeconds(100));

            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        Cerr << "=== Create second stream" << Endl;
        grpc::ClientContext rcontextSecond;
        auto readStreamSecond = StubP_->StreamRead(&rcontextSecond);
        UNIT_ASSERT(readStreamSecond);
        Cerr << "=== Second stream created" << Endl;

        // init 2nd read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");
            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_direct_read(directRead);

            if (!readStreamSecond->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStreamSecond->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
        }

        // await DestroyPartitionStreamRequest
        // confirm it
        // await CreatePartitionStream
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "=== Got response (expect destroy): " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT(resp.stop_partition_session_request().graceful());
            auto stream_id = resp.stop_partition_session_request().partition_session_id();

            req.Clear();
            req.mutable_stop_partition_session_response()->set_partition_session_id(stream_id);
            if (directRead) {
                req.mutable_stop_partition_session_response()->set_graceful(resp.stop_partition_session_request().graceful());
            }

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            resp.Clear();
            UNIT_ASSERT(readStreamSecond->Read(&resp));
            Cerr << "=== Got response (expect create): " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().path() == "acc/topic1");

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);

            if (!readStreamSecond->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }


        // kill balancer and await forceful parition stream destroy signal
        pqClient->RestartBalancerTablet(runtime, "rt3.dc1--acc--topic1");
        Cerr << "Balancer killed\n";
        {
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "=== Got response (expect forceful destroy): " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT(!resp.stop_partition_session_request().graceful());

            resp.Clear();
            UNIT_ASSERT(readStreamSecond->Read(&resp));
            Cerr << "=== Got response (expect forceful destroy): " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT(!resp.stop_partition_session_request().graceful());
        }
    }

    Y_UNIT_TEST(StreamReadCreateAndDestroyMsgs) {
        TestStreamReadCreateAndDestroyMsgs(false);
    }

    Y_UNIT_TEST(StreamReadCreateAndDestroyMsgs_DirectRead) {
        TestStreamReadCreateAndDestroyMsgs(true);
    }

    Y_UNIT_TEST(StreamReadCommitAndStatusMsgs) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

        const TString databaseName = "/" + server.GetServerSettings().DomainName;
        rcontext.AddMetadata(NYdb::YDB_DATABASE_HEADER, databaseName);

        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");

            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            //send some reads
            req.Clear();
            req.mutable_read_request()->set_bytes_size(256);
            for (ui32 i = 0; i < 10; ++i) {
                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }

        // await and confirm CreatePartitionStreamRequest from server
        i64 assignId = 0;
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), "acc/topic1");
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);

            req.mutable_start_partition_session_response()->set_read_offset(10);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        // write to partition in 1 session
        auto driver = pqClient->GetDriver();
        {
            auto writer = CreateSimpleWriter(*driver, "acc/topic1", "source");
            for (int i = 1; i < 17; ++i) {
                bool res = writer->Write("valuevaluevalue" + ToString(i), i);
                UNIT_ASSERT(res);
            }
            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        //check read results
        Ydb::Topic::StreamReadMessage::FromServer resp;
        for (ui32 i = 10; i < 16; ) {
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Got read response " << resp << "\n";
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
            UNIT_ASSERT_VALUES_EQUAL(resp.read_response().partition_data_size(), 1);
            UNIT_ASSERT_GE(resp.read_response().partition_data(0).batches_size(), 1);
            for (const auto& batch : resp.read_response().partition_data(0).batches()) {
                UNIT_ASSERT_GE(batch.message_data_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(batch.message_data(0).offset(), i);
                i += batch.message_data_size();
            }
        }

        // send commit, await commitDone
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            auto commit = req.mutable_commit_offset_request()->add_commit_offsets();
            commit->set_partition_session_id(assignId);

            auto offsets = commit->add_offsets();
            offsets->set_start(0);
            offsets->set_end(13);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kCommitOffsetResponse, resp);
            UNIT_ASSERT(resp.commit_offset_response().partitions_committed_offsets_size() == 1);
            UNIT_ASSERT(resp.commit_offset_response().partitions_committed_offsets(0).partition_session_id() == assignId);
            UNIT_ASSERT(resp.commit_offset_response().partitions_committed_offsets(0).committed_offset() == 13);
        }

        // send status request, await status
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_partition_session_status_request()->set_partition_session_id(assignId);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kPartitionSessionStatusResponse, resp);
            UNIT_ASSERT(resp.partition_session_status_response().partition_session_id() == assignId);
            UNIT_ASSERT(resp.partition_session_status_response().committed_offset() == 13);
            UNIT_ASSERT(resp.partition_session_status_response().partition_offsets().end() == 16);
            UNIT_ASSERT(resp.partition_session_status_response().write_time_high_watermark().seconds() > 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().read_offset(), 16);
        }

        // send update token request, await response
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            const TString token = TString("test_user_0@") + BUILTIN_ACL_DOMAIN;;

            req.mutable_update_token_request()->set_token(token);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect UpdateTokenResponse, got response: " << resp.ShortDebugString() << Endl;

            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kUpdateTokenResponse, resp);
        }

        // write and read some more
        {
            auto writer = CreateSimpleWriter(*driver, "acc/topic1", "source");
            for (int i = 17; i < 37; ++i) {
                bool res = writer->Write("valuevaluevalue" + ToString(i), i);
                UNIT_ASSERT(res);
            }
            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);

            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_read_request()->set_bytes_size(1_MB);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }
        // expect answer to read
        resp.Clear();
        UNIT_ASSERT(readStream->Read(&resp));
        Cerr << "Got response " << resp << "\n";
        UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
    }

    void StreamReadFromTimestampImpl(const TInstant readFromTimestamp, bool hasData) {
        TPersQueueV1TestServer server(true, true);
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);
        server.Server->GetRuntime()->GetAppData().FeatureFlags.SetEnableSkipMessagesWithObsoleteTimestamp(true);

        const TString topicPath = "/Root/acc/topic1";
        const TString consumerName = "user";
        //server.Server->AnnoyingClient->CreateConsumer(consumerName);

        const int nMsg = 100;
        // write to partition in 1 session
        auto driver = pqClient->GetDriver();
        {
            auto writer = CreateSimpleWriter(*driver, topicPath, "source");
            for (int i = 1; i <= nMsg; ++i) {
                bool res = writer->Write(ToString(i) + TString(800_KB, ' '), i);
                UNIT_ASSERT(res);
                Sleep(TDuration::MilliSeconds(1));
            }
            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            auto* topicSettings = req.mutable_init_request()->add_topics_read_settings();
            topicSettings->set_path(topicPath);
            *topicSettings->mutable_read_from() = ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(readFromTimestamp.MilliSeconds());
            req.mutable_init_request()->set_consumer("user");

            Y_ENSURE(readStream->Write(req));
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
        }

        // await and confirm CreatePartitionStreamRequest from server
        i64 assignId = 0;
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();

            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
            Y_ENSURE(readStream->Write(req));
        }

        // send status request, await status
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_partition_session_status_request()->set_partition_session_id(assignId);
            Y_ENSURE(readStream->Write(req));

            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kPartitionSessionStatusResponse, resp);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().partition_session_id(), assignId);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().committed_offset(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().partition_offsets().end(), nMsg);
            UNIT_ASSERT_GE(resp.partition_session_status_response().write_time_high_watermark().seconds(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().read_offset(), 0);
        }

        //send some reads
        {
            Ydb::Topic::StreamReadMessage::FromClient req;

            req.Clear();
            req.mutable_read_request()->set_bytes_size(800_MB);
            Y_ENSURE(readStream->Write(req));
        }

        if (hasData) {
             Ydb::Topic::StreamReadMessage::FromServer resp;
             for (int i = 0; i < nMsg;) {
                 UNIT_ASSERT(readStream->Read(&resp));

                 UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
                 UNIT_ASSERT_VALUES_EQUAL(resp.read_response().partition_data_size(), 1);
                 UNIT_ASSERT_GE(resp.read_response().partition_data(0).batches_size(), 1);
                 for (const auto& batch : resp.read_response().partition_data(0).batches()) {
                     UNIT_ASSERT_GE(batch.message_data_size(), 1);
                     UNIT_ASSERT_VALUES_EQUAL(batch.message_data(0).offset(), i);
                     i += batch.message_data_size();
                 }
             }
        }

        // send status request, await status
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            do {
                req.Clear();
                req.mutable_partition_session_status_request()->set_partition_session_id(assignId);
                Y_ENSURE(readStream->Write(req));
                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT(resp.server_message_case() != Ydb::Topic::StreamReadMessage::FromServer::kReadResponse);
            } while (resp.server_message_case() != Ydb::Topic::StreamReadMessage::FromServer::kPartitionSessionStatusResponse || resp.partition_session_status_response().read_offset() == 0);
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kPartitionSessionStatusResponse, resp);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().partition_session_id(), assignId);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().committed_offset(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().partition_offsets().end(), nMsg);
            UNIT_ASSERT_GE(resp.partition_session_status_response().write_time_high_watermark().seconds(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.partition_session_status_response().read_offset(), nMsg);
        }
    }

    Y_UNIT_TEST(StreamReadFromPastTimestamp) {
        StreamReadFromTimestampImpl(TInstant::Now() - TDuration::Hours(2), true);
    }

    Y_UNIT_TEST(StreamReadFromFutureTimestamp) {
         StreamReadFromTimestampImpl(TInstant::Now() + TDuration::Hours(2), false);
    }


    Y_UNIT_TEST(UpdatePartitionLocation) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY, NKikimrServices::PERSQUEUE});
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");

            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_direct_read(true);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
        }

        // await and confirm CreatePartitionStreamRequest from server
        i64 assignId;
        i64 generation;
        {
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));

            Cerr << "GOT SERVER MESSAGE1: " << resp.DebugString() << "\n";

            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), "acc/topic1");
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);
            UNIT_ASSERT(resp.start_partition_session_request().partition_location().generation() > 0);
            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            generation = resp.start_partition_session_request().partition_location().generation();
        }

        server.Server->AnnoyingClient->RestartPartitionTablets(server.Server->CleverServer->GetRuntime(), "rt3.dc1--acc--topic1");

        {
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //update partition location
            UNIT_ASSERT(readStream->Read(&resp));

            Cerr << "GOT SERVER MESSAGE2: " << resp.DebugString() << "\n";

            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kUpdatePartitionSession);
            UNIT_ASSERT(resp.update_partition_session().partition_session_id() == assignId);
            UNIT_ASSERT(resp.update_partition_session().partition_location().generation() > generation);
        }
    }

    using namespace Ydb;
    class TDirectReadTestSetup {
        using Service = Ydb::Topic::V1::TopicService;
    private:
        std::shared_ptr<grpc::Channel> Channel;
        std::unique_ptr<Service::Stub> Stub;
        THolder<grpc::ClientContext> ControlContext;
        THolder<grpc::ClientContext> DirectContext;
        NPersQueue::TTestServer* Server;
        TAtomicCounter ForgetReadsDone = 0;

    public:
        std::unique_ptr<grpc::ClientReaderWriter<Topic::StreamReadMessage_FromClient, Topic::StreamReadMessage_FromServer>> ControlStream;
        std::unique_ptr<grpc::ClientReaderWriter<Topic::StreamDirectReadMessage_FromClient, Topic::StreamDirectReadMessage_FromServer>> DirectStream;
        TString SessionId;

        TDirectReadTestSetup(TPersQueueV1TestServer& server)
            : DirectContext(MakeHolder<grpc::ClientContext>())
            , Server(server.Server.Get())
        {
            server.EnablePQLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PERSQUEUE });
            server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
            server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

            Connect(server);
            Server->GetRuntime()->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->CastAsLocal<TEvPQ::TEvForgetDirectRead>()) {
                    ForgetReadsDone.Inc();
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }
        ~TDirectReadTestSetup() {
            Server->GetRuntime()->SetObserverFunc([&](auto&) {
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }

        // Cancel the control session stream: unblocks a pending Read on it
        // (used to join the background reader thread on any exit path).
        void CancelControlSession() {
            if (ControlContext) {
                ControlContext->TryCancel();
            }
        }

        void Connect(TPersQueueV1TestServer& server) {
            grpc::ChannelArguments args;
            args.SetMaxReceiveMessageSize(64_MB);
            args.SetMaxSendMessageSize(64_MB);
            Channel = grpc::CreateCustomChannel(
                "localhost:" + ToString(server.Server->GrpcPort),
                grpc::InsecureChannelCredentials(),
                args
            );
            Stub = Service::NewStub(Channel);
        }

        void InitControlSession(const TString& topic, ui64 readRequestBytes = 40_MB) {
            // Send InitRequest, get InitResponse, send ReadRequest.

            ControlContext = MakeHolder<grpc::ClientContext>();
            ControlStream = Stub->StreamRead(ControlContext.Get());
            UNIT_ASSERT(ControlStream);

            Topic::StreamReadMessage::FromClient req;
            req.mutable_init_request()->add_topics_read_settings()->set_path(topic);
            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_direct_read(true);
            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(ControlStream->Read(&resp));
            Cerr << "Got init response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            SessionId = resp.init_response().session_id();

            SendReadRequest(readRequestBytes);
        }
        void SendReadRequest(ui64 size) {
            Topic::StreamReadMessage::FromClient req;
            req.mutable_read_request()->set_bytes_size(size);
            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }
        struct TAssignInfo {
            ui64 AssignId;
            ui64 Generation;
            ui64 PartitionId;
        };

        TAssignInfo GetNextAssign(const TString& topic, ui64 prevGeneration=0, ui64 readOffset=0, ui64 commitOffset=0, ui64 maxOffset=0) {
            // Get StartPartitionSessionRequest, send StartPartitionSessionResponse.

            Cerr << "Get next assign id\n";
            Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(ControlStream->Read(&resp));

            TStringBuilder msg;
            msg << "GOT SERVER MESSAGE (expect start partition session): " << resp.DebugString() << "\n";
            Cerr << msg;
            TAssignInfo result;
            if (!prevGeneration) {
                UNIT_ASSERT(resp.server_message_case() == Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
                UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), topic);
                result.PartitionId = resp.start_partition_session_request().partition_session().partition_id();
                result.Generation = resp.start_partition_session_request().partition_location().generation();
                UNIT_ASSERT(result.Generation > 0);
                result.AssignId = resp.start_partition_session_request().partition_session().partition_session_id();

                Topic::StreamReadMessage::FromClient req;
                req.mutable_start_partition_session_response()->set_partition_session_id(result.AssignId);
                if (readOffset)
                    req.mutable_start_partition_session_response()->set_read_offset(readOffset);
                if (commitOffset)
                    req.mutable_start_partition_session_response()->set_commit_offset(commitOffset);
                if (maxOffset)
                    req.mutable_start_partition_session_response()->set_max_offset(maxOffset);
                if (!ControlStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            } else {
                UNIT_ASSERT(resp.server_message_case() == Topic::StreamReadMessage::FromServer::kUpdatePartitionSession);
                result.Generation = resp.update_partition_session().partition_location().generation();
                UNIT_ASSERT(result.Generation > prevGeneration);
                result.AssignId = resp.update_partition_session().partition_session_id();
            }
            return result;
        }

        void ExpectDestroyPartitionSession(ui64 assignId) {
            Topic::StreamDirectReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(DirectStream->Read(&resp));
            TStringBuilder msg;
            if (resp.server_message_case() != Topic::StreamDirectReadMessage::FromServer::kDirectReadResponse) {
                msg  << "GOT SERVER MESSAGE (expect stop partition session): " << resp.ShortDebugString() << "\n";
            } else {
                msg  << "GOT SERVER MESSAGE with data while (expecting stop partition session). ReadId: " << resp.direct_read_response().direct_read_id() << Endl;

            }
            Cerr << msg;
            UNIT_ASSERT(resp.server_message_case() == Topic::StreamDirectReadMessage::FromServer::kStopDirectReadPartitionSession);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_direct_read_partition_session().partition_session_id(), assignId);
        }

        void ExpectPartitionRelease(ui64 assignId) {
            Cerr << "Get next assign id\n";
            Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(ControlStream->Read(&resp));

            TStringBuilder msg;
            msg << "Got message from control session (expect partition release): " << resp.DebugString() << "\n";

            Cerr << msg;
            UNIT_ASSERT(resp.server_message_case() == Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_partition_session_request().partition_session_id(), assignId);
            Topic::StreamReadMessage::FromClient req;
            req.mutable_stop_partition_session_response()->set_partition_session_id(assignId);
            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        ui64 ExpectAnyPartitionRelease() {
            Cerr << "Get StopPartitionSessionRequest\n";
            Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(ControlStream->Read(&resp));

            TStringBuilder msg;
            msg << "Got message from control session (expect partition release): " << resp.DebugString() << "\n";

            Cerr << msg;
            UNIT_ASSERT(resp.server_message_case() == Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            auto assignId = resp.stop_partition_session_request().partition_session_id();
            Topic::StreamReadMessage::FromClient req;
            req.mutable_stop_partition_session_response()->set_partition_session_id(assignId);
            req.mutable_stop_partition_session_response()->set_graceful(resp.stop_partition_session_request().graceful());
            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            return assignId;
        }

        void DoWrite(NYdb::TDriver* driver, const TString& topic, ui64 size, ui32 count,
                     const TString& srcId = "srcID", const std::optional<ui64>& partGroup = {})
        {
            auto writer = CreateSimpleWriter(*driver, topic, srcId, partGroup, {"raw"});

            for (ui32 i = 0; i < count; ++i) {
                TString data(size, 'x');
                UNIT_ASSERT(writer->Write(data));
            }
            writer->Close();
        }

        struct TReadDataNoAckResult {
            // Start offset, end offset. E.g. if the messages in the response have offsets 1, 2, 3, then Range = {1, 4}.
            std::pair<i64, i64> Range;
            Ydb::Topic::StreamDirectReadMessage::FromServer Response;
        };

        TReadDataNoAckResult ReadDataNoAck(ui64 assignId, i64 directReadId) {
            Cerr << "Wait for direct read id " << directReadId << Endl;
            Ydb::Topic::StreamDirectReadMessage::FromServer resp;
            UNIT_ASSERT(DirectStream->Read(&resp));
            bool success = resp.status() == Ydb::StatusIds::SUCCESS;
            bool isDirectReadResponse = resp.server_message_case() == Ydb::Topic::StreamDirectReadMessage::FromServer::kDirectReadResponse;

            UNIT_ASSERT(success);
            UNIT_ASSERT(isDirectReadResponse);
            UNIT_ASSERT_VALUES_EQUAL(resp.direct_read_response().direct_read_id(), directReadId);

            i64 id = resp.direct_read_response().partition_session_id();
            UNIT_ASSERT_VALUES_EQUAL(id, assignId);

            Cerr << (TStringBuilder() << "Got direct read response: direct_read_id=" << resp.direct_read_response().direct_read_id()
                                      << " bytes_size=" << resp.direct_read_response().bytes_size() << Endl);

            const auto& data = resp.direct_read_response().partition_data();
            if (data.batches_size() == 0) {
                // This case is possible on DirectRead restarts. See test DirectReadBudgetOnRestart.
                return { .Range = {0, 0}, .Response = resp };
            }
            UNIT_ASSERT_GE_C(data.batches_size(), 1, "data.batches_size()=" << data.batches_size());
            const auto& firstBatch = data.batches(0);
            const auto firstOffset = firstBatch.message_data(0).offset();
            const auto& lastBatch = data.batches(data.batches_size() - 1);
            const auto lastOffset = lastBatch.message_data(lastBatch.message_data_size() - 1).offset();
            Cerr << (TStringBuilder() << "First offset: " << firstOffset << ", last offset: " << lastOffset << Endl);
            return { .Range = {firstOffset, lastOffset + 1}, .Response = resp };
        };

        auto Commit(std::pair<ui64, ui64> offsets, ui64 assignId) {
            Cerr << "Commit offsets: " << offsets.first << " - " << offsets.second << Endl;
            Ydb::Topic::StreamReadMessage::FromClient req;
            auto* commit = req.mutable_commit_offset_request()->add_commit_offsets();
            commit->set_partition_session_id(assignId);
            auto* range = commit->add_offsets();
            range->set_start(offsets.first);
            range->set_end(offsets.second + 1);
            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        void WaitCommitAck() {
            Topic::StreamReadMessage::FromServer resp;
            Cerr << "Got message from control session (expect commit ack): " << resp.DebugString() << "\n";
            UNIT_ASSERT(ControlStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Topic::StreamReadMessage::FromServer::kCommitOffsetResponse);
        }

        void DoRead(ui64 assignId, ui64& nextReadId, ui32& currTotalMessages, const ui32 messageCountMin, const ui32 messageCountMax = 0) {
            // Get DirectReadResponse messages, send DirectReadAck messages.

            auto endTime = TInstant::Now() + TDuration::Seconds(10);
            while (currTotalMessages < messageCountMin && endTime > TInstant::Now()) {
                Cerr << "Wait for direct read id: " << nextReadId << ", currently have " << currTotalMessages << " messages, expected count is " << messageCountMin << Endl;

                Ydb::Topic::StreamDirectReadMessage::FromServer resp;
                UNIT_ASSERT(DirectStream->Read(&resp));
                Cerr << "Got direct read response: " << resp.direct_read_response().direct_read_id() << Endl;
                UNIT_ASSERT_C(resp.status() == Ydb::StatusIds::SUCCESS, resp.DebugString());
                if (resp.server_message_case() != Ydb::Topic::StreamDirectReadMessage::FromServer::kDirectReadResponse) {
                    TStringBuilder msg;
                    msg << "Unexpected server message (expect direct read response): " << resp.DebugString() << "\n";
                    Cerr << msg;
                    UNIT_FAIL("Unexpected server message");
                }

                for (const auto& batch : resp.direct_read_response().partition_data().batches()) {
                    currTotalMessages += batch.message_data_size();
                }

                UNIT_ASSERT_VALUES_EQUAL(resp.direct_read_response().direct_read_id(), nextReadId);
                Ydb::Topic::StreamReadMessage::FromClient req;
                req.mutable_direct_read_ack()->set_partition_session_id(assignId);
                req.mutable_direct_read_ack()->set_direct_read_id(nextReadId);
                if (!ControlStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
                nextReadId++;
            }
            if (messageCountMax) {
                UNIT_ASSERT(currTotalMessages >= messageCountMin);
                UNIT_ASSERT(currTotalMessages <= messageCountMax);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(currTotalMessages, messageCountMin);
            }
        }

        void InitDirectSession(
            const TString& topic,
            const Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS,
            const TString& consumer = "user"
        ) {
            // Send InitRequest, get InitResponse.
            if (DirectStream) {
                DirectStream->Finish();
                DirectStream = nullptr;
                DirectContext = MakeHolder<grpc::ClientContext>();
            }
            DirectStream = Stub->StreamDirectRead(DirectContext.Get());
            UNIT_ASSERT(DirectStream);

            Topic::StreamDirectReadMessage::FromClient req;
            req.mutable_init_request()->add_topics_read_settings()->set_path(topic);
            req.mutable_init_request()->set_consumer(consumer);
            req.mutable_init_request()->set_session_id(SessionId);
            Cerr << "Send direct read init request: " << req.ShortDebugString() << Endl;
            if (!DirectStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            Topic::StreamDirectReadMessage::FromServer resp;
            UNIT_ASSERT(DirectStream->Read(&resp));
            Cerr << "Got direct read init response: " << resp.ShortDebugString() << Endl;

            UNIT_ASSERT_EQUAL(resp.status(), status);

            if (status != Ydb::StatusIds::SUCCESS) {
                return;
            }

            UNIT_ASSERT_EQUAL(resp.server_message_case(), Ydb::Topic::StreamDirectReadMessage::FromServer::kInitResponse);
        }

        void SendReadSessionAssign(const ui64 assignId, i64 generation, ui64 lastId = 0,
                                   const Ydb::StatusIds::StatusCode operationStatus = Ydb::StatusIds::SUCCESS,
                                   const Ydb::StatusIds::StatusCode stopStatus = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
            // opStatus is for resp.status()
            // stopStatus is for resp.stop_direct_read_partition_session.status(), if specified
            // Send StartDirectReadPartitionSessionRequest, get StartDirectReadPartitionSessionResponse.

            Cerr << "Send next assign to data session " << assignId << Endl;

            Topic::StreamDirectReadMessage::FromClient req;
            auto x = req.mutable_start_direct_read_partition_session_request();
            x->set_partition_session_id(assignId);
            x->set_last_direct_read_id(lastId);
            x->set_generation(generation);
            if (!DirectStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            Topic::StreamDirectReadMessage::FromServer resp;
            UNIT_ASSERT(DirectStream->Read(&resp));
            Cerr << "Got response: " << resp.ShortDebugString() << Endl;

            UNIT_ASSERT_EQUAL(resp.status(), operationStatus);

            if (operationStatus != Ydb::StatusIds::SUCCESS) {
                return;
            }

            if (stopStatus != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
                UNIT_ASSERT_EQUAL(resp.server_message_case(), Ydb::Topic::StreamDirectReadMessage::FromServer::kStopDirectReadPartitionSession);
                UNIT_ASSERT_EQUAL(resp.stop_direct_read_partition_session().status(), stopStatus);
                return;
            }

            UNIT_ASSERT_EQUAL(resp.server_message_case(), Ydb::Topic::StreamDirectReadMessage::FromServer::kStartDirectReadPartitionSessionResponse);
            UNIT_ASSERT_EQUAL(resp.start_direct_read_partition_session_response().partition_session_id(), static_cast<i64>(assignId));
            UNIT_ASSERT_EQUAL(resp.start_direct_read_partition_session_response().generation(), generation);
        }

        void SendDirectReadAck(ui64 assignId, ui64 directReadId) {
            auto currentForgetDone = ForgetReadsDone.Val();
            Topic::StreamReadMessage::FromClient req;
            auto& ack = *req.mutable_direct_read_ack();
            ack.set_partition_session_id(assignId);
            ack.set_direct_read_id(directReadId);
            Cerr << "Send direct read ack for id" << directReadId << Endl;

            if (!ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            for (auto i = 0u; i < 10; i++) {
                if (ForgetReadsDone.Val() == currentForgetDone) {
                    Sleep(TDuration::Seconds(1));
                    continue;
                }
                UNIT_ASSERT_EQUAL(ForgetReadsDone.Val(), currentForgetDone + 1);
                return;
            }
        }
    };

    THolder<TEvPQ::TEvGetFullDirectReadData> RequestCacheData(TTestActorRuntime* runtime, TEvPQ::TEvGetFullDirectReadData* request) {
        const auto& edgeId = runtime->AllocateEdgeActor();
        runtime->Send(NPQ::MakePQDReadCacheServiceActorId(), edgeId, request);
        auto resp = runtime->GrabEdgeEvent<TEvPQ::TEvGetFullDirectReadData>(TDuration::Seconds(10));
        UNIT_ASSERT(resp);
        return resp;
    }

    Y_UNIT_TEST(DirectReadPreCached) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TDirectReadTestSetup setup{server};
        setup.DoWrite(pqClient->GetDriver(), "acc/topic1", 1_MB, 30);

        setup.InitControlSession("acc/topic1");
        auto assignResult = setup.GetNextAssign("acc/topic1");
        UNIT_ASSERT_VALUES_EQUAL(assignResult.PartitionId, 0);
        setup.InitDirectSession("acc/topic1");

        // Without retrying the test is flaky as the cachedData might be empty.
        THolder<TEvPQ::TEvGetFullDirectReadData> cachedData;
        while (true) {
            cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
            if (!cachedData->Data.empty()) {
                break;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 1);
        setup.SendReadSessionAssign(assignResult.AssignId, assignResult.Generation);

        ui32 totalMsg = 0;
        ui64 nextReadId = 1;
        setup.DoRead(assignResult.AssignId, nextReadId, totalMsg, 30);

        Sleep(TDuration::Seconds(1));
        cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.begin()->second.StagedReads.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.begin()->second.Reads.size(), 0);
    }

    Y_UNIT_TEST(DirectReadNotCached) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TDirectReadTestSetup setup{server};

        setup.InitControlSession("acc/topic1");
        auto assignResult = setup.GetNextAssign("acc/topic1");
        auto assignId = assignResult.AssignId;
        UNIT_ASSERT_VALUES_EQUAL(assignResult.PartitionId, 0);
        setup.InitDirectSession("acc/topic1");
        setup.SendReadSessionAssign(assignId, assignResult.Generation);

        ui32 totalMsg = 0;
        ui64 nextReadId = 1;
        Sleep(TDuration::Seconds(3));
        setup.DoWrite(pqClient->GetDriver(), "acc/topic1", 1_MB, 50);

        Cerr << "First read\n";
        setup.DoRead(assignId, nextReadId, totalMsg, 40, 48);

        Topic::StreamReadMessage::FromClient req;
        req.mutable_read_request()->set_bytes_size(50_MB);
        if (!setup.ControlStream->Write(req)) {
            ythrow yexception() << "write fail";
        }
        Cerr << "Second read\n";
        setup.DoRead(assignId, nextReadId, totalMsg, 50);

        Sleep(TDuration::Seconds(1));
        auto cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.begin()->second.StagedReads.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.begin()->second.Reads.size(), 0);
    }

    Y_UNIT_TEST(DirectReadBudgetOnRestart) {
        // Correct bytes bookkeeping on tablet restarts.
        // Write a message. Read it without acknowledging it.
        // Write more messages, ensure that the old message is deleted by retention period.
        // Restart the tablet.
        // Set up a new direct read session. Receive DirectReadResponse with proper bytes_size, but no offsets.

        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"acc/topic2"};
        TString oldPath{"/Root/PQ/rt3.dc1--acc--topic2"};

        server.Server->AnnoyingClient->CreateTopicNoLegacy({
            .Name = oldPath,
            .PartsCount = 1,
            // Set small retention period to get empty DirectReadResponse with proper bytes_size after restart.
            .RetentionPeriod = TDuration::Seconds(5),
        });
        TDirectReadTestSetup setup{server};

        {
            // 1. Write one message.
            Cerr << (TStringBuilder() << "XXXXX Write 1 message" << Endl);
            setup.DoWrite(pqClient->GetDriver(), topicPath, 1_MB, 1);
        }

        Cerr << (TStringBuilder() << "XXXXX InitControlSession" << Endl);
        setup.InitControlSession(topicPath, 100_KB);

        // Get StartPartitionSessionRequest, send StartPartitionSessionResponse.
        auto assignRes = setup.GetNextAssign(topicPath);
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;

        Cerr << (TStringBuilder() << "XXXXX InitDirectSession" << Endl);
        setup.InitDirectSession(topicPath);

        // Send StartDirectReadPartitionSessionRequest, get StartDirectReadPartitionSessionResponse
        setup.SendReadSessionAssign(assignId, assignRes.Generation);

        // 2. Read the message back. It should contain only one offset.
        ui64 nextReadId = 1;
        Cerr << (TStringBuilder() << "XXXXX ReadDataNoAck" << Endl);
        auto resp = setup.ReadDataNoAck(assignId, nextReadId);

        // 3. Log the bytes_size and offsets. Ensure that we've got 1MB of data.
        const auto grpcByteSize = resp.Response.ByteSize();
        const auto directReadResponseBytesSize = resp.Response.direct_read_response().bytes_size();
        const auto startOffset = resp.Range.first;
        const auto endOffset = resp.Range.second;
        Cerr << (TStringBuilder() << "XXXXX grpcByteSize = " << grpcByteSize << " bytes_size = " << directReadResponseBytesSize
                                  << " startOffset = " << startOffset << " endOffset = " << endOffset << Endl);

        // 4. Write 40MB of data, so the first message is deleted by retention period.
        Cerr << (TStringBuilder() << "XXXXX Write 40_MB" << Endl);
        setup.DoWrite(pqClient->GetDriver(), topicPath, 1_MB, 20);
        setup.DoWrite(pqClient->GetDriver(), topicPath, 1_MB, 20);

        // 5. Ensure that the StartOffset has been incremented.
        while (true) {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            auto desc = client.DescribeTopic(oldPath, settings)
                            .ExtractValueSync()
                            .GetTopicDescription();

            Cerr << ">>>Describe result: partitions count is " << desc.GetTotalPartitionsCount() << Endl;
            UNIT_ASSERT(desc.GetPartitions().size() == 1);
            UNIT_ASSERT(desc.GetPartitions()[0].GetPartitionStats().has_value());
            auto startOffset = desc.GetPartitions()[0].GetPartitionStats().value().GetStartOffset();
            if (startOffset > 0) {
                break;
            } else {
                Sleep(TDuration::Seconds(1));
            }
        }

        // 6. Kill the tablet.
        Cerr << "XXXXX Kill tablet\n";
        auto pathDescr = server.Server->AnnoyingClient->Ls(oldPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetPartitions(0).GetTabletId();
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);

        Cerr << "XXXXX ExpectDestroyPartitionSession\n";
        setup.ExpectDestroyPartitionSession(assignId);

        Cerr << "XXXXX Sleep 5 seconds\n";
        Sleep(TDuration::Seconds(5));

        // 7. Wait for the update_partition_session and set up a new direct read session.
        Cerr << "XXXXX Get next assing\n";
        auto nextAssignRes = setup.GetNextAssign(topicPath, assignRes.Generation);
        assignId = nextAssignRes.AssignId;

        Cerr << "XXXXX Sleep 6 seconds\n";
        Sleep(TDuration::Seconds(6));

        Cerr << "XXXXX SendReadSessionAssign\n";
        setup.SendReadSessionAssign(assignId, nextAssignRes.Generation);

        Cerr << "XXXXX Sleep 3 seconds\n";
        Sleep(TDuration::Seconds(3));

        // 8. Read data again, ensure that the bytes_size is the same as in the first response, and there are no offsets.
        Cerr << "XXXXX ReadDataNoAck\n";
        resp = setup.ReadDataNoAck(assignId, nextReadId);
        Cerr << (TStringBuilder() << "XXXXX grpcByteSize = " << resp.Response.ByteSize() << " bytes_size = " << resp.Response.direct_read_response().bytes_size()
                                  << " firstOffset = " << resp.Range.first << " lastOffset = " << resp.Range.second << Endl);
        UNIT_ASSERT(resp.Response.direct_read_response().bytes_size() == directReadResponseBytesSize);
        UNIT_ASSERT_VALUES_EQUAL(resp.Range.first, 0);
        UNIT_ASSERT_LE_C(resp.Range.first, resp.Range.second, "resp.Range.first=" << resp.Range.first << ", resp.Range.second=" << resp.Range.second);
    }

    Y_UNIT_TEST(DirectReadCorrectOffsetsOnRestart) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"acc/topic1"};
        TString oldPath{"/Root/PQ/rt3.dc1--acc--topic1"};
        TDirectReadTestSetup setup{server};

        {
            // 1. Write one message.
            Cerr << (TStringBuilder() << "XXXXX Write 1 message" << Endl);
            setup.DoWrite(pqClient->GetDriver(), topicPath, 1_MB, 1);
        }

        Cerr << (TStringBuilder() << "XXXXX InitControlSession" << Endl);
        setup.InitControlSession(topicPath, 100_KB);

        Cerr << "XXXXX GetNextAssign\n";
        auto assignRes = setup.GetNextAssign(topicPath);
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;

        Cerr << (TStringBuilder() << "XXXXX InitDirectSession" << Endl);
        setup.InitDirectSession(topicPath);

        // Send StartDirectReadPartitionSessionRequest, get StartDirectReadPartitionSessionResponse
        setup.SendReadSessionAssign(assignId, assignRes.Generation);

        // 2. Read the message back. It should contain only one offset.
        Cerr << "XXXXX ReadDataNoAck\n";
        auto resp = setup.ReadDataNoAck(assignId, 1);
        auto startOffset = resp.Range.first;
        auto endOffset = resp.Range.second;
        Cerr << (TStringBuilder() << "XXXXX startOffset = " << startOffset << " endOffset = " << endOffset << Endl);

        Cerr << "XXXXX Write one more message\n";
        setup.DoWrite(pqClient->GetDriver(), topicPath, 1_MB, 1);

        Cerr << "XXXXX Kill tablet\n";
        auto pathDescr = server.Server->AnnoyingClient->Ls(oldPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetPartitions(0).GetTabletId();
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);
        Cerr << "XXXXX ExpectDestroyPartitionSession\n";
        setup.ExpectDestroyPartitionSession(assignId);

        Cerr << "XXXXX Sleep 1 seconds\n";
        Sleep(TDuration::Seconds(1));

        Cerr << "XXXXX GetNextAssign\n";
        auto nextAssignRes = setup.GetNextAssign(topicPath, assignRes.Generation);
        assignId = nextAssignRes.AssignId;

        Cerr << "XXXXX Sleep 2 seconds\n";
        Sleep(TDuration::Seconds(2));

        Cerr << "XXXXX SendReadSessionAssign\n";
        setup.SendReadSessionAssign(assignId, nextAssignRes.Generation);

        Cerr << "XXXXX Sleep 3 seconds\n";
        Sleep(TDuration::Seconds(3));

        Cerr << "XXXXX ReadDataNoAck direct_read_id = 1\n";
        resp = setup.ReadDataNoAck(assignId, 1);
        Cerr << (TStringBuilder() << "XXXXX grpcByteSize = " << resp.Response.ByteSize() << " bytes_size = " << resp.Response.direct_read_response().bytes_size()
                                  << " startOffset = " << resp.Range.first << " endOffset = " << resp.Range.second << Endl);
        UNIT_ASSERT_VALUES_EQUAL(startOffset, resp.Range.first);
        UNIT_ASSERT_VALUES_EQUAL(endOffset, resp.Range.second);

        startOffset = resp.Range.first;
        endOffset = resp.Range.second;

        setup.SendReadRequest(2_MB);

        Cerr << "XXXXX ReadDataNoAck direct_read_id = 2\n";
        resp = setup.ReadDataNoAck(assignId, 2);
        Cerr << (TStringBuilder() << "XXXXX grpcByteSize = " << resp.Response.ByteSize() << " bytes_size = " << resp.Response.direct_read_response().bytes_size()
                                  << " startOffset = " << resp.Range.first << " endOffset = " << resp.Range.second << Endl);
        UNIT_ASSERT_VALUES_EQUAL(endOffset, resp.Range.first);
        UNIT_ASSERT_VALUES_EQUAL(resp.Range.second, 2);
    }

    Y_UNIT_TEST(DirectReadCorrectMaxOffsetOnRestart) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"acc/topic1"};
        TString oldPath{"/Root/PQ/rt3.dc1--acc--topic1"};
        TDirectReadTestSetup setup{server};

        {
            // 1. Write 10 messages.
            Cerr << (TStringBuilder() << "XXXXX Write 10 messages" << Endl);
            setup.DoWrite(pqClient->GetDriver(), topicPath, 10_KB, 10);
        }

        Cerr << (TStringBuilder() << "XXXXX InitControlSession" << Endl);
        setup.InitControlSession(topicPath, 1_MB);

        Cerr << "XXXXX GetNextAssign\n";
        auto assignRes = setup.GetNextAssign(topicPath, 0, /*read_offset*/5, /*commit_offset*/2, /*max_offset*/8);
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;

        Cerr << (TStringBuilder() << "XXXXX InitDirectSession" << Endl);
        setup.InitDirectSession(topicPath);

        // Send StartDirectReadPartitionSessionRequest, get StartDirectReadPartitionSessionResponse
        setup.SendReadSessionAssign(assignId, assignRes.Generation);

        // 2. Read the message back. It should contain 4 messages from 5 to 8 (inclusive).
        Cerr << "XXXXX ReadDataNoAck\n";
        auto resp = setup.ReadDataNoAck(assignId, 1);
        auto startOffset = resp.Range.first;
        auto endOffset = resp.Range.second;
        Cerr << (TStringBuilder() << "XXXXX startOffset = " << startOffset << " endOffset = " << endOffset << Endl);
        UNIT_ASSERT_VALUES_EQUAL(5, startOffset);
        UNIT_ASSERT_VALUES_EQUAL(8 + 1, endOffset);

        // The end_partition_session event for the exhausted max_offset window
        // is deferred by the server until all in-flight direct reads are
        // acked. This test deliberately leaves direct read 1 un-acked so the
        // batch is re-delivered after the tablet restart, so no EOF arrives
        // here and none must be expected.
        Cerr << "XXXXX Kill tablet\n";
        auto pathDescr = server.Server->AnnoyingClient->Ls(oldPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetPartitions(0).GetTabletId();
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);
        Cerr << "XXXXX ExpectDestroyPartitionSession\n";
        setup.ExpectDestroyPartitionSession(assignId);

        Cerr << "XXXXX Sleep 1 seconds\n";
        Sleep(TDuration::Seconds(1));

        Cerr << "XXXXX GetNextAssign\n";
        auto nextAssignRes = setup.GetNextAssign(topicPath, assignRes.Generation);
        assignId = nextAssignRes.AssignId;

        Cerr << "XXXXX Sleep 2 seconds\n";
        Sleep(TDuration::Seconds(2));

        Cerr << "XXXXX SendReadSessionAssign\n";
        setup.SendReadSessionAssign(assignId, nextAssignRes.Generation);

        Cerr << "XXXXX Sleep 3 seconds\n";
        Sleep(TDuration::Seconds(3));

        Cerr << "XXXXX ReadDataNoAck direct_read_id = 1\n";
        resp = setup.ReadDataNoAck(assignId, 1);
        Cerr << (TStringBuilder() << "XXXXX grpcByteSize = " << resp.Response.ByteSize() << " bytes_size = " << resp.Response.direct_read_response().bytes_size()
                                  << " startOffset = " << resp.Range.first << " endOffset = " << resp.Range.second << Endl);
        UNIT_ASSERT_VALUES_EQUAL(startOffset, resp.Range.first);
        UNIT_ASSERT_VALUES_EQUAL(endOffset, resp.Range.second);


    }

    Y_UNIT_TEST(DirectReadMaxOffsetEndPartitionSessionDeferredUntilAck) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"acc/topic1"};
        TDirectReadTestSetup setup{server};

        Cerr << (TStringBuilder() << "XXXXX Write 10 messages" << Endl);
        setup.DoWrite(pqClient->GetDriver(), topicPath, 10_KB, 10);

        Cerr << (TStringBuilder() << "XXXXX InitControlSession" << Endl);
        setup.InitControlSession(topicPath, 1_MB);

        Cerr << "XXXXX GetNextAssign\n";
        auto assignRes = setup.GetNextAssign(topicPath, 0, /*read_offset*/0, /*commit_offset*/0, /*max_offset*/4);
        auto assignId = assignRes.AssignId;

        Cerr << "XXXXX InitDirectSession\n";
        setup.InitDirectSession(topicPath);
        setup.SendReadSessionAssign(assignId, assignRes.Generation);

        // Exhaust the max_offset window with an un-acked batch [0, 5)
        // (offset 4 is the last one below/at the window bound).
        Cerr << "XXXXX ReadDataNoAck\n";
        auto resp = setup.ReadDataNoAck(assignId, 1);
        UNIT_ASSERT_VALUES_EQUAL(resp.Range.first, 0);
        UNIT_ASSERT_VALUES_EQUAL(resp.Range.second, 5);

        // The end_partition_session for the exhausted window goes to the
        // control stream. Pump it from a background thread, because the
        // deferred-EOF check below needs a bounded wait.
        std::mutex controlMsgsMutex;
        TVector<Ydb::Topic::StreamReadMessage::FromServer> controlMsgs;
        std::atomic<bool> eofSeen{false};
        std::thread controlReader([&]() {
            while (true) {
                Ydb::Topic::StreamReadMessage::FromServer r;
                if (!setup.ControlStream->Read(&r)) {
                    return;
                }
                bool msgIsEof = r.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kEndPartitionSession;
                {
                    std::lock_guard lock(controlMsgsMutex);
                    controlMsgs.push_back(std::move(r));
                }
                if (msgIsEof) {
                    eofSeen.store(true);
                    return;
                }
            }
        });

        // RAII: cancel the control session and join the reader thread on any
        // exit path, including a failed UNIT_ASSERT (otherwise the blocked
        // Read leaves a joinable thread behind and the framework aborts on
        // the test teardown).
        struct TControlReaderJoinGuard {
            TDirectReadTestSetup& Setup;
            std::thread& Thread;
            bool Joined = false;

            ~TControlReaderJoinGuard() {
                Join();
            }

            void Join() {
                if (!Joined) {
                    Joined = true;
                    Setup.CancelControlSession();
                    Thread.join();
                }
            }
        } controlReaderGuard{setup, controlReader};

        // While the direct read is not acked, the EOF must be deferred: no
        // control stream messages at all are expected in this window (nothing
        // else is in flight, so any message seen here is the bug).
        Sleep(TDuration::Seconds(3));
        {
            std::lock_guard lock(controlMsgsMutex);
            UNIT_ASSERT_C(controlMsgs.empty(),
                "Unexpected control stream message while direct read is un-acked: expected deferred end_partition_session");
        }

        // Acks go over the control stream; concurrent Write from the main
        // thread with the background Read is the intended gRPC usage. The
        // server must flush the deferred EOF to the control stream once the
        // last in-flight direct read is acked.
        Cerr << "XXXXX Send direct read ack\n";
        Ydb::Topic::StreamReadMessage::FromClient ackReq;
        auto& ack = *ackReq.mutable_direct_read_ack();
        ack.set_partition_session_id(assignId);
        ack.set_direct_read_id(1);
        UNIT_ASSERT(setup.ControlStream->Write(ackReq));

        auto deadline = TInstant::Now() + TDuration::Seconds(10);
        while (!eofSeen.load() && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(eofSeen.load(), "Timed out waiting for end_partition_session after the direct read ack");

        {
            std::lock_guard lock(controlMsgsMutex);
            UNIT_ASSERT_VALUES_EQUAL(controlMsgs.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(controlMsgs[0].end_partition_session().partition_session_id(), assignId);
        }

        controlReaderGuard.Join();
    }

    Y_UNIT_TEST(DirectReadBadCases) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TDirectReadTestSetup setup{server};
        setup.InitControlSession("acc/topic1");
        auto sessionId = setup.SessionId;
        auto assignId = setup.GetNextAssign("acc/topic1").AssignId;
        setup.SessionId = "bad-session";
        Cerr << "First init bad session\n";
        setup.InitDirectSession("acc/topic1");
        // No control session:
        setup.SendReadSessionAssign(assignId, 1, 0, Ydb::StatusIds::BAD_REQUEST);
        setup.SessionId = sessionId;
        Cerr << "Init bad topic session\n";
        setup.InitDirectSession("acc/topic-bad", Ydb::StatusIds::SCHEME_ERROR);
        //setup.InitReadSession("acc/topic1", Ydb::StatusIds::SCHEME_ERROR, "bad-user"); //ToDo - enable ACL (read rules) check

        setup.ControlStream->WritesDone();
        Cerr << "Close control session\n";
        setup.ControlStream->Finish();
        Cerr << "Close control session - done\n";
        setup.ControlStream = nullptr;

        setup.DoWrite(pqClient->GetDriver(), "acc/topic1", 100_KB, 10);
        Cerr << "Init read session\n";
        setup.InitDirectSession("acc/topic1");
        // No control session:
        setup.SendReadSessionAssign(assignId, 1, 0, Ydb::StatusIds::BAD_REQUEST);

        auto cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 0);
    }

    Y_UNIT_TEST(DirectReadWrongGeneration) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TDirectReadTestSetup setup{server};
        setup.InitControlSession("acc/topic1");
        auto assignId = setup.GetNextAssign("acc/topic1").AssignId;
        setup.InitDirectSession("acc/topic1");
        i64 wrongGeneration = 2;
        setup.SendReadSessionAssign(assignId, wrongGeneration, 0, Ydb::StatusIds::SUCCESS, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(DirectReadStop) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;

        server.Server->AnnoyingClient->AlterTopicNoLegacy("Root/PQ/rt3.dc1--acc--topic1", 2);

        TDirectReadTestSetup setup{server};
        setup.DoWrite(pqClient->GetDriver(), "acc/topic1", 100_KB, 1, "src1", 0);
        setup.DoWrite(pqClient->GetDriver(), "acc/topic1", 100_KB, 1, "src2", 1);

        setup.InitControlSession("acc/topic1");
        auto assign1Res = setup.GetNextAssign("acc/topic1");
        auto assign2Res = setup.GetNextAssign("acc/topic1");
        auto assignId1 = assign1Res.AssignId;
        auto assignId2 = assign2Res.AssignId;
        UNIT_ASSERT(assign1Res.PartitionId + assign2Res.PartitionId == 1); // partitions 0 and 1;
        UNIT_ASSERT(assignId1 != assignId2);

        auto readData = [&](i64 assignId) {
            Cerr << "Wait for direct read" << Endl;
            Ydb::Topic::StreamDirectReadMessage::FromServer resp;
            UNIT_ASSERT(setup.DirectStream->Read(&resp));
            Cerr << "Got direct read response: " << resp.direct_read_response().direct_read_id() << Endl;
            UNIT_ASSERT_C(resp.status() == Ydb::StatusIds::SUCCESS, resp.DebugString());
            UNIT_ASSERT_EQUAL(resp.server_message_case(), Ydb::Topic::StreamDirectReadMessage::FromServer::kDirectReadResponse);
            UNIT_ASSERT_EQUAL(resp.direct_read_response().direct_read_id(), 1);
            i64 id = resp.direct_read_response().partition_session_id();
            UNIT_ASSERT_EQUAL(id, assignId);

            Ydb::Topic::StreamReadMessage::FromClient req;
            req.mutable_direct_read_ack()->set_partition_session_id(id);
            req.mutable_direct_read_ack()->set_direct_read_id(1);
            if (!setup.ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        };

        setup.InitDirectSession("acc/topic1");
        setup.SendReadSessionAssign(assignId1, assign1Res.Generation);
        readData(assignId1);
        setup.SendReadSessionAssign(assignId2, assign2Res.Generation);
        readData(assignId2);

        // Read from both parts so that LastReadId goes forward;

        NYdb::NTopic::TTopicClient topicClient(*pqClient->GetDriver());
        NYdb::NTopic::TReadSessionSettings rSettings;
        rSettings.ConsumerName("user").AppendTopics({"acc/topic1"});
        auto readSession = topicClient.CreateReadSession(rSettings);

        auto assignId = 0u;
        {
            Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(setup.ControlStream->Read(&resp));

            Cerr << "GOT SERVER MESSAGE (stop session): " << resp.DebugString() << "\n";

            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_partition_session_request().graceful(), true);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_partition_session_request().last_direct_read_id(), 1);

            assignId = resp.stop_partition_session_request().partition_session_id();
            UNIT_ASSERT(assignId == assignId1 || assignId == assignId2);

            Topic::StreamReadMessage::FromClient req;
            req.mutable_stop_partition_session_response()->set_partition_session_id(assignId);
            req.mutable_stop_partition_session_response()->set_graceful(true);
            if (!setup.ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        {
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(setup.ControlStream->Read(&resp));

            Cerr << "GOT SERVER MESSAGE (stop session 2): " << resp.DebugString() << "\n";

            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStopPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_partition_session_request().graceful(), false);
            UNIT_ASSERT_VALUES_EQUAL(resp.stop_partition_session_request().partition_session_id(), assignId);
            Ydb::Topic::StreamReadMessage::FromClient req;
            req.mutable_stop_partition_session_response()->set_partition_session_id(assignId);
            req.mutable_stop_partition_session_response()->set_graceful(false);
            if (!setup.ControlStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }
    }

    Y_UNIT_TEST(DirectReadCleanCache) {
        TPersQueueV1TestServer server{{.NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"/Root/PQ/rt3.dc1--acc--topic2"};
        server.Server->AnnoyingClient->CreateTopicNoLegacy(topicPath, 1);
        auto pathDescr = server.Server->AnnoyingClient->Ls(topicPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetPartitions(0).GetTabletId();
        Cerr << "PQ descr: " << pathDescr.DebugString() << Endl;

        TDirectReadTestSetup setup{server};

        setup.InitControlSession("acc/topic2");
        setup.InitDirectSession("acc/topic2");
        auto assignRes = setup.GetNextAssign("acc/topic2");
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;
        setup.SendReadSessionAssign(assignId, assignRes.Generation);
        // auto cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        // UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 1);
        setup.DoWrite(pqClient->GetDriver(), "acc/topic2", 10_MB, 1);
        Ydb::Topic::StreamDirectReadMessage::FromServer resp;
        Cerr << "Request initial read data\n";
        UNIT_ASSERT(setup.DirectStream->Read(&resp));

        Cerr << "Request cache data\n";
        auto cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 1);

        Cerr << "Kill the tablet\n";
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);
        Cerr << "Get session closure\n";
        setup.ExpectDestroyPartitionSession(assignId);
        Cerr << "Check caching service data empty\n";
        cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
        UNIT_ASSERT_VALUES_EQUAL(cachedData->Data.size(), 0);
    }

    Y_UNIT_TEST(DirectReadRestartPQRB) {
        TPersQueueV1TestServer server{{.NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"/Root/PQ/rt3.dc1--acc--topic3"};
        server.Server->AnnoyingClient->CreateTopicNoLegacy(topicPath, 1);
        auto pathDescr = server.Server->AnnoyingClient->Ls(topicPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetBalancerTabletID();

        TDirectReadTestSetup setup{server};
        setup.InitControlSession("acc/topic3");
        setup.InitDirectSession("acc/topic3");
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_KB, 1);
        auto assignRes = setup.GetNextAssign("acc/topic3");
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;
        setup.SendReadSessionAssign(assignId, assignRes.Generation);
        Cerr << "Read data for id = 1\n";

        auto range = setup.ReadDataNoAck(assignId, 1).Range;
        Y_UNUSED(range);
        setup.Commit(range, assignId);
        setup.WaitCommitAck();
        Cerr << "Kill PQRB \n";
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1);
        setup.ExpectPartitionRelease(assignId);
        setup.ExpectDestroyPartitionSession(assignId);
        assignRes = setup.GetNextAssign("acc/topic3");
        setup.SendReadSessionAssign(assignRes.AssignId, assignRes.Generation);
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_KB, 1);
        setup.Commit(range, assignRes.AssignId);
        setup.SendDirectReadAck(assignId, 2);
    }

    Y_UNIT_TEST(DirectReadRestartTablet) {
        // TODO(abcdef): temporarily deleted
        return;

        TPersQueueV1TestServer server{{.NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"/Root/PQ/rt3.dc1--acc--topic3"};
        server.Server->AnnoyingClient->CreateTopicNoLegacy(topicPath, 1);
        auto pathDescr = server.Server->AnnoyingClient->Ls(topicPath)->Record.GetPathDescription().GetPersQueueGroup();
        auto tabletId = pathDescr.GetPartitions(0).GetTabletId();

        TDirectReadTestSetup setup{server};

        setup.InitControlSession("acc/topic3");
        setup.InitDirectSession("acc/topic3");
        auto assignRes = setup.GetNextAssign("acc/topic3");
        UNIT_ASSERT_VALUES_EQUAL(assignRes.PartitionId, 0);
        auto assignId = assignRes.AssignId;
        setup.SendReadSessionAssign(assignId, assignRes.Generation);
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1);
        Ydb::Topic::StreamDirectReadMessage::FromServer resp;
        Cerr << "Read data for id = 1\n";
        setup.ReadDataNoAck(assignId, 1);

        auto checkCachedData = [&](ui64 assignId, ui64 firstReadId, ui64 expectedCount, ui64 generation = 0, bool doFail = true) {

#define CHECK_EQUAL(a, b)               \
    if (doFail) {                       \
        UNIT_ASSERT_VALUES_EQUAL(a, b); \
    } else if (a != b) {                \
        return false;                   \
    }

            Cerr << " checkCachedData for Gen: " << generation << Endl;
            auto cachedData = RequestCacheData(runtime, new TEvPQ::TEvGetFullDirectReadData());
            CHECK_EQUAL(cachedData->Data.size(), 1);
            CHECK_EQUAL(cachedData->Data[0].first.PartitionSessionId, assignId);
            if (generation) {
                CHECK_EQUAL(cachedData->Data[0].second.Generation, generation);
            }
            CHECK_EQUAL(cachedData->Data[0].second.Reads.size(), expectedCount);
            if (expectedCount > 0 && firstReadId > 0) {
                CHECK_EQUAL(cachedData->Data[0].second.Reads.begin()->first, firstReadId);
            }
            return true;
#undef CHECK_EQUAL
        };

        checkCachedData(assignId, 1, 1);
        setup.SendDirectReadAck(assignId, 1);
        Cerr << "Check cached data after ack\n";
        checkCachedData(assignId, 0, 0);

        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1); // 2
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1); // 3
        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1); // 4
        Cerr << "Read data for id = 2-4\n";
        setup.ReadDataNoAck(assignId, 2);
        setup.ReadDataNoAck(assignId, 3);
        setup.ReadDataNoAck(assignId, 4);

        Cerr << "Kill the tablet\n";
        server.Server->AnnoyingClient->KillTablet(*(server.Server->CleverServer), tabletId);
        setup.SendDirectReadAck(assignId, 2);
        setup.ExpectDestroyPartitionSession(assignId);
        setup.SendDirectReadAck(assignId, 3);
        Cerr << "Get next assing\n";
        auto nextAssignRes = setup.GetNextAssign("acc/topic3", assignRes.Generation);
        assignId = nextAssignRes.AssignId;
        //setup.SendReadSessionAssign(assignId, nextAssignRes.Generation, 4);
        setup.SendReadSessionAssign(assignId, nextAssignRes.Generation, 3);

        bool checked = false;
        for (auto i = 0u; i < 50 && !checked; ++i) {
            checked = checkCachedData(nextAssignRes.AssignId, 4, 1, nextAssignRes.Generation, false);
            Sleep(TDuration::MilliSeconds(200));
        }
        if (!checked)
            checkCachedData(nextAssignRes.AssignId, 4, 1, nextAssignRes.Generation);

        setup.DoWrite(pqClient->GetDriver(), "acc/topic3", 10_MB, 1); // 5
        setup.ReadDataNoAck(assignId, 4);
        Cerr << "Ack direct read 4\n";
        setup.SendDirectReadAck(assignId, 4);

        Cerr << "Wait direct read 5\n";
        checkCachedData(nextAssignRes.AssignId, 0, 0, nextAssignRes.Generation);
        setup.SendReadRequest(40_MB);

        setup.ReadDataNoAck(assignId, 5);
        checkCachedData(nextAssignRes.AssignId, 5, 1, nextAssignRes.Generation);
    }

    Y_UNIT_TEST(DirectReadTwoSessions) {
        TPersQueueV1TestServer server{{.CheckACL=true, .NodeCount=1}};
        SET_LOCALS;
        TString topicPath{"acc/topic2"};
        TString oldPath{"/Root/PQ/rt3.dc1--acc--topic2"};

        // Create a topic with two partitions:
        server.Server->AnnoyingClient->CreateTopicNoLegacy({ .Name = oldPath, .PartsCount = 2 });

        TDirectReadTestSetup setup1{server};
        TDirectReadTestSetup setup2{server};

        setup1.InitControlSession(topicPath);
        auto assignResult1 = setup1.GetNextAssign(topicPath);
        auto assignResult2 = setup1.GetNextAssign(topicPath);
        UNIT_ASSERT(assignResult1.PartitionId == 0 && assignResult2.PartitionId == 1 ||
                    assignResult1.PartitionId == 1 && assignResult2.PartitionId == 0);
        setup1.InitDirectSession(topicPath);

        setup1.SendReadSessionAssign(assignResult1.AssignId, assignResult1.Generation);
        setup1.SendReadSessionAssign(assignResult2.AssignId, assignResult2.Generation);

        setup2.InitControlSession(topicPath);

        auto releasedAssignId = setup1.ExpectAnyPartitionRelease();
        auto partitionId = releasedAssignId == assignResult1.AssignId
            ? assignResult1.PartitionId
            : assignResult2.PartitionId;

        auto assignResult3 = setup2.GetNextAssign(topicPath);
        UNIT_ASSERT(assignResult3.PartitionId == partitionId);
        setup2.InitDirectSession(topicPath);

        setup2.SendReadSessionAssign(assignResult3.AssignId, assignResult3.Generation);

    }

    Y_UNIT_TEST(StreamReadManyUpdateTokenAndRead) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);

        const TString databaseName = "/" + server.GetServerSettings().DomainName;
        rcontext.AddMetadata(NYdb::YDB_DATABASE_HEADER, databaseName);
        rcontext.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_ACL_DOMAIN);

        std::vector<std::pair<std::string, std::vector<std::string>>> permissions;
        permissions.push_back({"user@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}});
        for (ui32 i = 0; i < 10; ++i) {
            permissions.push_back({"test_user_" + ToString(i) + "@" + BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}});
        }
        server.ModifyTopicACL("/Root/PQ/rt3.dc1--acc--topic1", permissions);

        std::vector<std::pair<std::string, std::vector<std::string>>> consumerPermissions;
        consumerPermissions.push_back({"user@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read", "ydb.granular.write_attributes"}});
        for (ui32 i = 0; i < 10; ++i) {
            consumerPermissions.push_back({"test_user_" + ToString(i) + "@" + BUILTIN_ACL_DOMAIN, {"ydb.generic.read", "ydb.granular.write_attributes"}});
        }
        server.ModifyTopicACL("/Root/PQ/shared/user", consumerPermissions);

        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");

            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            // send some reads
            req.Clear();
            req.mutable_read_request()->set_bytes_size(200_MB);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        // await and confirm CreatePartitionStreamRequest from server
        i64 assignId = 0;
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), "acc/topic1");
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        // write to partition in 1 session
        auto driver = pqClient->GetDriver();
        auto writer = CreateSimpleWriter(*driver, "acc/topic1", "source", /*partitionGroup=*/{}, /*codec=*/{"raw"});

        //check read results
        Ydb::Topic::StreamReadMessage::FromClient req;
        Ydb::Topic::StreamReadMessage::FromServer resp;

        int seqNo = 1;
        for (ui32 i = 0; i < 10; ++i) {
            bool result = writer->Write(TString(2_KB, 'x'), seqNo++);
            UNIT_ASSERT(result);

            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect ReadResponse, got " << resp << "\n";
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);

            // send update token request, await response
            const TString token = "test_user_" + ToString(i) + "@" + BUILTIN_ACL_DOMAIN;
            req.Clear();
            resp.Clear();
            req.mutable_update_token_request()->set_token(token);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect UpdateTokenResponse, got response: " << resp.ShortDebugString() << Endl;

            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kUpdateTokenResponse, resp);
        }

        {
            bool result = writer->Write(TString(2_KB, 'x'), seqNo++);
            UNIT_ASSERT(result);

            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect ReadResponse, got " << resp << "\n";
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);

            const TString token = "user_without_rights@" BUILTIN_ACL_DOMAIN;
            req.Clear();
            resp.Clear();
            req.mutable_update_token_request()->set_token(token);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect UpdateTokenResponse, got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kUpdateTokenResponse, resp);

            result = writer->Write(TString(2_KB, 'x'), seqNo++);
            UNIT_ASSERT(result);

            // why successful?
            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect ReadResponse, got " << resp.ShortDebugString() << "\n";
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);

            // await checking auth because of timeout
            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect UNAUTHORIZED, got response: " << resp.ShortDebugString() << Endl;

            UNIT_ASSERT_C(resp.status() == Ydb::StatusIds::UNAUTHORIZED, resp);
        }

        bool res = writer->Close(TDuration::Seconds(10));
        UNIT_ASSERT(res);

    }

    THolder<NPersQueue::TTestServer> SetupLbFederationServer() {
        const TString dbRoot = "/Root/LbAccount";
        auto settings = PQSettings(0).SetDomainName("Root").SetNodeCount(1);
        settings.PQConfig.MutablePQDiscoveryConfig()->SetLbUserDatabaseRoot(dbRoot);
        settings.PQConfig.SetTestDatabaseRoot(dbRoot);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(false);

        auto server = MakeHolder<NPersQueue::TTestServer>(settings, true);
        server->EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_WRITE_PROXY });
        server->AnnoyingClient->MkDir("/Root", "LbAccount");
        server->AnnoyingClient->MkDir("/Root/LbAccount", "account");
        return server;
    }

    THolder<NPersQueue::TTestServer> SetupLbFederationServerWithTopic(
            const TString& shortTopicName, ui64 partsCount,
            const std::vector<TString>& consumers = {"user"})
    {
        auto server = SetupLbFederationServer();
        server->AnnoyingClient->CreateTopicNoLegacy(
            "/Root/LbAccount/account/" + shortTopicName, partsCount,
            /*doWait=*/true, /*canWrite=*/true, "dc1", consumers, "account");
        server->WaitInit("account/" + shortTopicName);
        return server;
    }

    Y_UNIT_TEST_QUAD(ClientDataWrites, enableClientModifications, topicProtocol) {
        auto settings = PQSettings();
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        settings.PQConfig.SetUseSrcIdMetaMappingInFirstClass(false);

        NPersQueue::TTestServer server(settings);
        const TString topic = "/Root/PQ/client-data-writes";
        server.AnnoyingClient->CreateTopicNoLegacy(topic, 1);

        // The test server populates its cluster configuration tables through SQL during initialization.
        server.CleverServer->GetRuntime()->GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);
        auto channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());

        for (size_t size : {size_t(16), size_t(600 * 1024)}) {
            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/Root");
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));

            auto stream = [&] {
                if constexpr (topicProtocol) {
                    return Ydb::Topic::V1::TopicService::NewStub(channel)->StreamWrite(&context);
                } else {
                    return Ydb::PersQueue::V1::PersQueueService::NewStub(channel)->StreamingWrite(&context);
                }
            }();

            std::conditional_t<topicProtocol, Ydb::Topic::StreamWriteMessage::FromClient,
                Ydb::PersQueue::V1::StreamingWriteClientMessage> request;
            std::conditional_t<topicProtocol, Ydb::Topic::StreamWriteMessage::FromServer,
                Ydb::PersQueue::V1::StreamingWriteServerMessage> response;

            auto* init = request.mutable_init_request();
            init->set_message_group_id(ToString(size));

            if constexpr (topicProtocol) {
                init->set_path(topic);
                init->set_producer_id(ToString(size));
            } else {
                init->set_topic(topic);
            }

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());

            request.Clear();
            auto* write = request.mutable_write_request();
            const TString data(size, 'x');

            if constexpr (topicProtocol) {
                write->set_codec(Ydb::Topic::CODEC_RAW);
                for (ui32 i = 1; i <= 2; ++i) {
                    auto* message = write->add_messages();
                    message->set_seq_no(i);
                    message->set_data(data);
                    message->set_uncompressed_size(size);
                }
            } else {
                for (ui32 i = 1; i <= 2; ++i) {
                    write->add_sequence_numbers(i);
                    write->add_message_sizes(size);
                    write->add_created_at_ms(TInstant::Now().MilliSeconds());
                    write->add_sent_at_ms(TInstant::Now().MilliSeconds());
                    write->add_blocks_offsets(i - 1);
                    write->add_blocks_part_numbers(0);
                    write->add_blocks_message_counts(1);
                    write->add_blocks_uncompressed_sizes(size);
                    write->add_blocks_headers(TString(1, '\0'));
                    write->add_blocks_data(data);
                }
            }

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(),
                enableClientModifications ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED,
                response.ShortDebugString());

            if (!enableClientModifications) {
                UNIT_ASSERT_STRING_CONTAINS(response.ShortDebugString(), "Client data writes are disabled");
            }

            context.TryCancel();
        }
    }

    Y_UNIT_TEST(TopicServiceRejectsInvalidWriteRequestFormat) {
        auto settings = PQSettings();
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        settings.PQConfig.SetUseSrcIdMetaMappingInFirstClass(false);

        NPersQueue::TTestServer server(settings);
        const TString topic = "/Root/PQ/mixed-write-request";
        server.AnnoyingClient->CreateTopicNoLegacy(topic, 1);
        auto channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        auto stub = Ydb::Topic::V1::TopicService::NewStub(channel);

        for (const auto& [codec, mixed] : std::initializer_list<std::pair<i32, bool>>{
                 {Ydb::Topic::CODEC_RAW, true},
                 {Ydb::Topic::CODEC_BATCH_KAFKA, true},
                 {Ydb::Topic::CODEC_BATCH_KAFKA, false},
                 {20001, false}}) {
            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/Root");
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            auto stream = stub->StreamWrite(&context);

            Ydb::Topic::StreamWriteMessage::FromClient request;
            Ydb::Topic::StreamWriteMessage::FromServer response;
            auto* init = request.mutable_init_request();
            init->set_path(topic);
            init->set_producer_id(TStringBuilder() << codec << "-" << mixed);
            init->set_partition_id(0);

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());

            request.Clear();
            auto* write = request.mutable_write_request();
            write->set_codec(codec);
            auto* message = write->add_messages();
            message->set_seq_no(1);
            message->set_data("ordinary message");
            if (mixed) {
                auto* batch = write->add_encoded_batch();
                batch->set_min_seq_no(2);
                batch->set_max_seq_no(3);
                batch->set_messages_count(2);
                batch->set_data("encoded batch");
            }

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::BAD_REQUEST, response.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(response.ShortDebugString(), mixed
                ? "Write request contains both messages and encoded batches"
                : "requires encoded_batch instead of messages");
            UNIT_ASSERT(!stream->Read(&response));
        }
    }

    Y_UNIT_TEST(TopicServiceAcceptsBatchCodecsInRange) {
        auto settings = PQSettings();
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        settings.PQConfig.SetUseSrcIdMetaMappingInFirstClass(false);
        settings.FeatureFlags.SetEnableTopicMessagesBatching(true);
        settings.FeatureFlags.SetEnableTopicWriteOffsetDeltaInKeys(true);

        NPersQueue::TTestServer server(settings);
        const TString topic = "/Root/PQ/batch-codec-range";
        server.AnnoyingClient->CreateTopicNoLegacy(topic, 1);
        std::atomic<bool> validKeySizes = true;
        std::atomic<bool> sawSmallBatch = false;
        std::atomic<bool> sawLargeBatch = false;
        std::atomic<bool> sawContinuation = false;
        auto& runtime = *server.CleverServer->GetRuntime();
        auto previousFilter = runtime.SetEventFilter([&](NActors::TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (const auto* write = ev->CastAsLocal<TEvPQ::TEvWrite>()) {
                for (const auto& msg : write->Msgs) {
                    if (!msg.IsBatch) {
                        continue;
                    }
                    if (msg.PartNo > 0) {
                        sawContinuation = true;
                        if (!msg.PartitionKeys.empty()) {
                            validKeySizes = false;
                        }
                        continue;
                    }
                    if (msg.TotalParts > 1) {
                        sawLargeBatch = true;
                    } else {
                        sawSmallBatch = true;
                    }
                    if (msg.LogicalMessageCount != 5 || msg.PartitionKeys.size() != 3) {
                        validKeySizes = false;
                        continue;
                    }
                    for (size_t i = 0; i < msg.PartitionKeys.size(); ++i) {
                        const auto& [key, size] = msg.PartitionKeys[i];
                        if (key != (i < 2 ? "a" : "b") || size != msg.TotalSize / 3 + (i < msg.TotalSize % 3)) {
                            validKeySizes = false;
                        }
                    }
                }
            }
            return false;
        });
        Y_DEFER { runtime.SetEventFilter(std::move(previousFilter)); };

        auto channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        auto stub = Ydb::Topic::V1::TopicService::NewStub(channel);

        for (const auto& [codec, expectedStatus] : std::initializer_list<std::pair<i32, Ydb::StatusIds::StatusCode>>{
                 {19999, Ydb::StatusIds::BAD_REQUEST},
                 {20001, Ydb::StatusIds::SUCCESS},
                 {29999, Ydb::StatusIds::SUCCESS},
                 {30000, Ydb::StatusIds::BAD_REQUEST}}) {
            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/Root");
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            auto stream = stub->StreamWrite(&context);

            Ydb::Topic::StreamWriteMessage::FromClient request;
            Ydb::Topic::StreamWriteMessage::FromServer response;
            auto* init = request.mutable_init_request();
            init->set_path(topic);
            init->set_producer_id(ToString(codec));
            init->set_partition_id(0);

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());

            request.Clear();
            auto* write = request.mutable_write_request();
            write->set_codec(codec);
            auto* batch = write->add_encoded_batch();
            batch->set_min_seq_no(1);
            batch->set_max_seq_no(5);
            batch->set_messages_count(5);
            batch->set_data(codec == 29999 ? TString(1_MB, 'x') : TString("opaque encoded batch"));
            batch->set_uncompressed_size(batch->data().size());
            batch->mutable_created_at()->set_seconds(1234);
            batch->mutable_created_at()->set_nanos(567000000);
            batch->add_partition_keys_sample("a");
            batch->add_partition_keys_sample("a");
            batch->add_partition_keys_sample("b");

            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), expectedStatus, response.ShortDebugString());
            if (expectedStatus == Ydb::StatusIds::SUCCESS) {
                UNIT_ASSERT(response.has_write_response());
                UNIT_ASSERT_VALUES_EQUAL(response.write_response().acks_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(response.write_response().acks(0).seq_no(), 1);
            } else {
                UNIT_ASSERT_STRING_CONTAINS(response.ShortDebugString(), "Encoded batches require a codec in the range");
            }
            context.TryCancel();
        }
        UNIT_ASSERT(validKeySizes.load());
        UNIT_ASSERT(sawSmallBatch.load());
        UNIT_ASSERT(sawLargeBatch.load());
        UNIT_ASSERT(sawContinuation.load());

        grpc::ClientContext readContext;
        readContext.AddMetadata("x-ydb-database", "/Root");
        readContext.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
        auto readStream = stub->StreamRead(&readContext);

        Ydb::Topic::StreamReadMessage::FromClient readRequest;
        Ydb::Topic::StreamReadMessage::FromServer readResponse;
        auto* readInit = readRequest.mutable_init_request();
        auto* topicSettings = readInit->add_topics_read_settings();
        topicSettings->set_path(topic);
        topicSettings->add_partition_ids(0);
        readInit->mutable_client_codecs()->add_codecs(20001);
        readInit->mutable_client_codecs()->add_codecs(29999);

        UNIT_ASSERT(readStream->Write(readRequest));
        UNIT_ASSERT(readStream->Read(&readResponse));
        UNIT_ASSERT_VALUES_EQUAL_C(readResponse.status(), Ydb::StatusIds::SUCCESS, readResponse.ShortDebugString());
        UNIT_ASSERT(readResponse.has_init_response());

        UNIT_ASSERT(readStream->Read(&readResponse));
        UNIT_ASSERT(readResponse.has_start_partition_session_request());
        const auto partitionSessionId = readResponse.start_partition_session_request().partition_session().partition_session_id();
        readRequest.Clear();
        auto* start = readRequest.mutable_start_partition_session_response();
        start->set_partition_session_id(partitionSessionId);
        start->set_read_offset(2);
        UNIT_ASSERT(readStream->Write(readRequest));

        readRequest.Clear();
        readRequest.mutable_read_request()->set_bytes_size(2_MB);
        UNIT_ASSERT(readStream->Write(readRequest));

        ui64 received = 0;
        while (received < 2) {
            UNIT_ASSERT(readStream->Read(&readResponse));
            UNIT_ASSERT_VALUES_EQUAL_C(readResponse.status(), Ydb::StatusIds::SUCCESS, readResponse.ShortDebugString());
            UNIT_ASSERT(readResponse.has_read_response());
            for (const auto& partitionData : readResponse.read_response().partition_data()) {
                UNIT_ASSERT_VALUES_EQUAL(partitionData.partition_session_id(), partitionSessionId);
                for (const auto& batch : partitionData.batches()) {
                    UNIT_ASSERT_VALUES_EQUAL(batch.message_data_size(), 0);
                    for (const auto& encodedBatch : batch.encoded_batch()) {
                        UNIT_ASSERT(received < 2);
                        UNIT_ASSERT_VALUES_EQUAL(batch.codec(), received == 0 ? 20001 : 29999);
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.messages_count(), 5);
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.offsets().start(), received * 5);
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.offsets().end(), (received + 1) * 5);
                        UNIT_ASSERT(encodedBatch.has_created_at());
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.created_at().seconds(), 1234);
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.created_at().nanos(), 567000000);
                        const TString expectedPayload = received == 0 ? TString("opaque encoded batch") : TString(1_MB, 'x');
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.data(), expectedPayload);
                        UNIT_ASSERT_VALUES_EQUAL(encodedBatch.uncompressed_size(), expectedPayload.size());
                        ++received;
                    }
                }
            }
        }
        readContext.TryCancel();
    }

    Y_UNIT_TEST_QUAD(ClientModificationsStreamOffsets, enableClientModifications, topicProtocol) {
        for (bool initialCommit : {false, true}) {
            auto server = SetupLbFederationServerWithTopic("topic1", 1, {"user"});
            const TString topic = "account/topic1";

            NYdb::TDriver driver(NYdb::TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << server->GrpcPort).SetDatabase("/Root"));

            auto writer = CreateSimpleWriter(driver, topic, "source");
            UNIT_ASSERT(writer->Write(TString(initialCommit ? 600 * 1024 : 16, 'x'), 1));
            UNIT_ASSERT(writer->Close(TDuration::Seconds(10)));

            server->CleverServer->GetRuntime()->GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);
            auto channel = grpc::CreateChannel("localhost:" + ToString(server->GrpcPort), grpc::InsecureChannelCredentials());

            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            auto stream = [&] {
                if constexpr (topicProtocol) {
                    return Ydb::Topic::V1::TopicService::NewStub(channel)->StreamRead(&context);
                } else {
                    return Ydb::PersQueue::V1::PersQueueService::NewStub(channel)->MigrationStreamingRead(&context);
                }
            }();

            std::conditional_t<topicProtocol, Ydb::Topic::StreamReadMessage::FromClient,
                Ydb::PersQueue::V1::MigrationStreamingReadClientMessage> request;
            std::conditional_t<topicProtocol, Ydb::Topic::StreamReadMessage::FromServer,
                Ydb::PersQueue::V1::MigrationStreamingReadServerMessage> response;

            auto* init = request.mutable_init_request();
            init->set_consumer("user");
            if constexpr (topicProtocol) {
                init->add_topics_read_settings()->set_path(topic);
            } else {
                init->add_topics_read_settings()->set_topic(topic);
                init->set_ranges_mode(true);
            }
            UNIT_ASSERT(stream->Write(request));
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());

            request.Clear();

            ui64 assignId;
            if constexpr (topicProtocol) {
                assignId = response.start_partition_session_request().partition_session().partition_session_id();
                auto* start = request.mutable_start_partition_session_response();
                start->set_partition_session_id(assignId);

                if (initialCommit) {
                    start->set_read_offset(1);
                    start->set_commit_offset(1);
                }
            } else {
                assignId = response.assigned().assign_id();
                auto* start = request.mutable_start_read();
                start->set_assign_id(assignId);

                if (initialCommit) {
                    start->set_read_offset(1);
                    start->set_commit_offset(1);
                }
            }
            UNIT_ASSERT(stream->Write(request));

            if (!initialCommit) {
                request.Clear();

                if constexpr (topicProtocol) {
                    request.mutable_read_request()->set_bytes_size(2_MB);
                } else {
                    request.mutable_read();
                }

                UNIT_ASSERT(stream->Write(request));
                UNIT_ASSERT(stream->Read(&response));
                UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());
                request.Clear();

                if constexpr (topicProtocol) {
                    auto* commit = request.mutable_commit_offset_request()->add_commit_offsets();
                    commit->set_partition_session_id(assignId);
                    auto* range = commit->add_offsets();
                    range->set_start(0);
                    range->set_end(1);
                } else {
                    auto* range = request.mutable_commit()->add_offset_ranges();
                    range->set_assign_id(assignId);
                    range->set_start_offset(0);
                    range->set_end_offset(1);
                }

                UNIT_ASSERT(stream->Write(request));
            }

            if (!enableClientModifications || !initialCommit) {
                UNIT_ASSERT(stream->Read(&response));

                if (enableClientModifications) {
                    UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(response.status(), Ydb::StatusIds::PRECONDITION_FAILED, response.ShortDebugString());
                    UNIT_ASSERT_STRING_CONTAINS(response.ShortDebugString(), "Consumer offset commits are disabled");
                }
            }

            context.TryCancel();
            stream->Finish();
        }
    }

    Y_UNIT_TEST(TopicServiceCommitOffset) {
        auto server = SetupLbFederationServerWithTopic("topic1", 1, {"user"});
        server->EnableLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server->EnableLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server->EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);
        server->EnableLogs({ NKikimrServices::PERSQUEUE }, NLog::EPriority::PRI_DEBUG);

        const TString topicPath = "account/topic1";

        auto Channel_ = grpc::CreateChannel("localhost:" + ToString(server->GrpcPort), grpc::InsecureChannelCredentials());

        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server->GrpcPort).SetDatabase("/Root");
        NYdb::TDriver driver(driverCfg);
        {
            auto writer = CreateSimpleWriter(driver, topicPath, "source");
            for (int i = 1; i < 17; ++i) {
                bool res = writer->Write("valuevaluevalue" + ToString(i), i);
                UNIT_ASSERT(res);
            }
            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        auto TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

        grpc::ClientContext readContext;
        readContext.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
        auto readStream = TopicStubP_ -> StreamRead(&readContext);
        UNIT_ASSERT(readStream);

        i64 assignId = 0;
        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path(topicPath);

            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);

            req.Clear();
            // await and confirm StartPartitionSessionRequest from server
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), topicPath);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);
            UNIT_ASSERT(resp.start_partition_session_request().committed_offset() == 0);

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);

            req.mutable_start_partition_session_response()->set_read_offset(0);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            //send some reads
            req.Clear();
            req.mutable_read_request()->set_bytes_size(1);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Got read response " << resp << "\n";
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
            UNIT_ASSERT(resp.read_response().partition_data_size() == 1);
            UNIT_ASSERT_GE(resp.read_response().partition_data(0).batches_size(), 1);
            UNIT_ASSERT(resp.read_response().partition_data(0).batches(0).message_data_size() >= 1);
        }

        // commit offset
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("user");
            req.set_offset(5);
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }


        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_read_request()->set_bytes_size(10000);

            // Strict CommitOffset kills the read session. The proxy may already
            // have closed the stream with SESSION_EXPIRED (HasData invalidation),
            // in which case Write fails; that is a valid race, not a product error.
            const bool wrote = readStream->Write(req);
            UNIT_ASSERT_C(readStream->Read(&resp),
                TStringBuilder() << "expected a stream response after CommitOffset, wrote=" << wrote);
            Cerr << "=== Got response (expect session expired, wrote=" << wrote << "): "
                 << resp.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(resp.status(), Ydb::StatusIds::SESSION_EXPIRED);
        }
    }

    // CommitOffset while the partition actor is waiting for data via HasData must close the
    // stream with SESSION_EXPIRED without the client sending another Read.
    Y_UNIT_TEST(TopicServiceCommitOffsetWhileWaitingForData) {
        auto server = SetupLbFederationServerWithTopic("topic_wait_hasdata", 1, {"user"});
        server->EnableLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server->EnableLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server->EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);
        server->EnableLogs({ NKikimrServices::PERSQUEUE }, NLog::EPriority::PRI_DEBUG);

        const TString topicPath = "account/topic_wait_hasdata";

        auto Channel_ = grpc::CreateChannel("localhost:" + ToString(server->GrpcPort), grpc::InsecureChannelCredentials());
        auto TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

        grpc::ClientContext readContext;
        readContext.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
        auto readStream = TopicStubP_->StreamRead(&readContext);
        UNIT_ASSERT(readStream);

        // Empty topic: after StartPartitionSession the partition actor enters WaitForData / HasData.
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path(topicPath);
            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);

            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), topicPath);

            const i64 assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
            req.mutable_start_partition_session_response()->set_read_offset(0);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        // Let HasData reach the tablet and stay pending (no data on empty topic).
        Sleep(TDuration::Seconds(1));

        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("user");
            req.set_offset(0);
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }

        {
            Ydb::Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "=== Got response (expect session expired via HasData invalidate): "
                 << resp.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(resp.status(), Ydb::StatusIds::SESSION_EXPIRED);
            UNIT_ASSERT_GE(resp.issues_size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(resp.issues(0).message(), "no such session");
        }
    }

    Y_UNIT_TEST(TopicServiceCommitOffsetBadOffsets) {
        auto server = SetupLbFederationServer();
        server->EnableLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server->EnableLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server->EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);
        server->EnableLogs({ NKikimrServices::PERSQUEUE }, NLog::EPriority::PRI_DEBUG);

        const TString topicPath = "account/topic2";
        const TString fullTopicPath = "/Root/LbAccount/account/topic2";

        auto Channel_ = grpc::CreateChannel("localhost:" + ToString(server->GrpcPort), grpc::InsecureChannelCredentials());
        auto TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(fullTopicPath);
            (*request.mutable_attributes())["_federation_account"] = "account";

            request.set_retention_storage_mb(1);

            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_RAW);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_GZIP);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            server->AnnoyingClient->WaitTopicInit(topicPath);
            server->AnnoyingClient->AddTopic(fullTopicPath, "dc1");
        }

        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server->GrpcPort).SetDatabase("/Root");
        NYdb::TDriver driver(driverCfg);
        {
            auto writer = CreateSimpleWriter(driver, topicPath, "source", /*partitionGroup=*/{}, /*codec=*/{"raw"});
            TString blob{1_MB, 'x'};
            for (int i = 1; i <= 20; ++i) {
                bool res = writer->Write(blob + ToString(i), i);
                UNIT_ASSERT(res);
            }

            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(driver);
            auto desc = client.DescribeTopic(fullTopicPath, settings)
                            .ExtractValueSync()
                            .GetTopicDescription();
            Cerr << ">>>Describe result: partitions count is " << desc.GetTotalPartitionsCount() << Endl;
            for (const auto& partInfo: desc.GetPartitions()) {
                Cerr << ">>>Describe result: partition id = " << partInfo.GetPartitionId() << ", ";
                auto stats = partInfo.GetPartitionStats();
                UNIT_ASSERT(stats.has_value());
                Cerr << "offsets: [ " << stats.value().GetStartOffset() << ", " << stats.value().GetEndOffset() << " )" << Endl;
            }

            TAlterTopicSettings alterSettings;
            alterSettings
                .BeginAddConsumer("first-consumer")
                .EndAddConsumer()
                .BeginAddConsumer("second-consumer").Important(true)
                .EndAddConsumer();
            auto res = client.AlterTopic(fullTopicPath, alterSettings);
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());

        }
        // unimportant consumer
        // commit to future - expect bad request
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("first-consumer");
            req.set_offset(25);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }

        // commit to past - expect commit to start offset
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("first-consumer");
            req.set_offset(3);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }

        // commit to valid offset - expect successful commit
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("first-consumer");
            req.set_offset(18);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }

        // important consumer
        // normal commit - expect successful commit
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("second-consumer");
            req.set_offset(18);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }

        // commit to past - expect commit to start offset
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("second-consumer");
            req.set_offset(3);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::SUCCESS);
        }

        // commit to future - expect bad request
        {
            Ydb::Topic::CommitOffsetRequest req;
            Ydb::Topic::CommitOffsetResponse resp;

            req.set_path(topicPath);
            req.set_consumer("second-consumer");
            req.set_offset(25);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CommitOffset(&rcontext, req, &resp);

            Cerr << resp << "\n";
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(resp.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
    }


    Y_UNIT_TEST(TopicServiceReadBudget) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY});
        server.EnablePQLogs({NKikimrServices::KQP_PROXY}, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({NKikimrServices::FLAT_TX_SCHEMESHARD}, NLog::EPriority::PRI_ERROR);

        auto readStream = StubP_ -> StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        auto driver = pqClient -> GetDriver();

        Ydb::Topic::StreamReadMessage::FromClient req;
        Ydb::Topic::StreamReadMessage::FromServer resp;

        auto WriteSome = [&](ui64 size) {
            TString data(size, 'x');
            auto writer = CreateSimpleWriter(*driver, "acc/topic1", "source", /*partitionGroup=*/{}, /*codec=*/{"raw"});
            UNIT_ASSERT(writer->Write(data));
            UNIT_ASSERT(writer->Close(TDuration::Seconds(10)));
        };

        i64 budget = 0;
        auto AwaitExpected = [&](int count) {
            while (count > 0) {
                UNIT_ASSERT(readStream->Read(&resp));
                Cerr << "Got read response " << resp << "\n";
                UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse,
                              resp);
                UNIT_ASSERT(resp.read_response().partition_data_size() == 1);

                for (int i = 0; i < resp.read_response().partition_data(0).batches_size(); ++i) {
                    int got = resp.read_response().partition_data(0).batches(i).message_data_size();
                    Cerr << "TAGX got response batch " << i << " with " << got << " messages, awaited for " << count << " more\n";
                    UNIT_ASSERT(got >= 1 && got <= count);
                    count -= got;
                }
                budget -= resp.read_response().bytes_size();
                Cerr << "TAGX Budget deced, now " << budget << "\n";
            }
        };

        // init read session
        {
            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic1");
            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
        }

        WriteSome(10_KB);

        req.Clear();
        req.mutable_read_request()->set_bytes_size(50_KB);
        budget += 50_KB;
        Cerr << "TAGX Budget inced with 50k, now " << budget << "\n";
        if (!readStream->Write(req)) {
            ythrow yexception() << "write fail";
        }

        // await and confirm CreatePartitionStreamRequest from server
        i64 assignId = 0;
        {
            // lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() ==
                        Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT_VALUES_EQUAL(resp.start_partition_session_request().partition_session().path(), "acc/topic1");
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().partition_id() == 0);

            assignId = resp.start_partition_session_request().partition_session().partition_session_id();
            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        AwaitExpected(1);

        for (int i = 0; i < 3; ++i) {
            WriteSome(10_KB);
        }

        AwaitExpected(3);

        for (int i = 0; i < 6; ++i) {
            WriteSome(10_KB);
        }

        AwaitExpected(1);

        req.Clear();
        req.mutable_read_request()->set_bytes_size(25_KB);
        budget += 25_KB;
        Cerr << "TAGX Budget inced with 25k, now " << budget << "\n";
        if (!readStream->Write(req)) {
            ythrow yexception() << "write fail";
        }

        AwaitExpected(3); //why 3? 2!

        req.Clear();
        req.mutable_read_request()->set_bytes_size(7_KB);
        budget += 7_KB;
        Cerr << "TAGX Budget inced with 7k, now " << budget << "\n";

        if (!readStream->Write(req)) {
            ythrow yexception() << "write fail";
        }

        AwaitExpected(1);

        req.Clear();
        req.mutable_read_request()->set_bytes_size(14_KB);
        budget += 14_KB;
        Cerr << "TAGX Budget inced with 14k, now " << budget << "\n";
        if (!readStream->Write(req)) {
            ythrow yexception() << "write fail";
        }

        AwaitExpected(1);
    } // Y_UNIT_TEST(TopicServiceReadBudget)

    Y_UNIT_TEST(TopicServiceSimpleHappyWrites) {
        NPersQueue::TTestServer server;
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });
        TString topic3 = "acc/topic3";

        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> TopicStubP_;

        {
            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);
        }

        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/rt3.dc1--acc--topic3");

            request.mutable_partitioning_settings()->set_min_active_partitions(2);
            request.mutable_retention_period()->set_seconds(TDuration::Days(1).Seconds());
            (*request.mutable_attributes())["_max_partition_storage_size"] = "1000";
            request.set_partition_write_speed_bytes_per_second(1000);
            request.set_partition_write_burst_bytes(1000);

            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_RAW);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM + 42);

            {
                auto consumer = request.add_consumers();
                consumer->set_name("first-consumer");
                consumer->set_important(false);
            }
            {
                auto consumer = request.add_consumers();
                consumer->set_name("user");
                consumer->set_important(false);
            }
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            server.AnnoyingClient->WaitTopicInit(topic3);
            server.AnnoyingClient->AddTopic(topic3);
        }

        grpc::ClientContext rcontextWrite1;
        auto writeStream1 = TopicStubP_->StreamWrite(&rcontextWrite1);
        UNIT_ASSERT(writeStream1);

        grpc::ClientContext rcontextWrite2;
        auto writeStream2 = TopicStubP_->StreamWrite(&rcontextWrite2);
        UNIT_ASSERT(writeStream2);

        grpc::ClientContext rcontext;
        auto readStream = TopicStubP_ -> StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init write session 1
        {
            Ydb::Topic::StreamWriteMessage::FromClient req;
            Ydb::Topic::StreamWriteMessage::FromServer resp;

            req.mutable_init_request()->set_path("acc/topic3");

            req.mutable_init_request()->set_producer_id("A");
            req.mutable_init_request()->set_partition_id(0);

            if (!writeStream1->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream1->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kInitResponse);
            UNIT_ASSERT_C(resp.init_response().partition_id() == 0, "unexpected partition_id");
            //send some reads
            req.Clear();

            auto* write = req.mutable_write_request();
            write->set_codec(Ydb::Topic::CODEC_RAW);

            for (ui32 i = 0; i < 10; ++i) {
                auto* msg = write->add_messages();
                msg->set_seq_no(i + 1);
                msg->set_data(TString("x") * (i + 1));
                *msg->mutable_created_at() = ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(TInstant::Now().MilliSeconds());
                msg->set_uncompressed_size(msg->data().size());
            }
            if (!writeStream1->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream1->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kWriteResponse);
        }

        // init write session 2
        {
            Ydb::Topic::StreamWriteMessage::FromClient req;
            Ydb::Topic::StreamWriteMessage::FromServer resp;

            req.mutable_init_request()->set_path("acc/topic3");

            req.mutable_init_request()->set_producer_id("B");
            req.mutable_init_request()->set_partition_id(1);

            if (!writeStream2->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream2->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kInitResponse);
            UNIT_ASSERT_C(resp.init_response().partition_id() == 1, "unexpected partition_id");
            //send some reads
            req.Clear();

            auto* write = req.mutable_write_request();
            write->set_codec(Ydb::Topic::CODEC_CUSTOM + 42);

            for (ui32 i = 0; i < 10; ++i) {
                auto* msg = write->add_messages();
                msg->set_seq_no(i + 1);
                msg->set_data(TString("y") * (i + 1));
                *msg->mutable_created_at() = ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(TInstant::Now().MilliSeconds());
                msg->set_uncompressed_size(msg->data().size());
            }
            if (!writeStream2->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream2->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kWriteResponse);
        }

        // init 1st read session
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path("acc/topic3");

            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            //send some reads
            req.Clear();
            req.mutable_read_request()->set_bytes_size(256);
            for (ui32 i = 0; i < 10; ++i) {
                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }

        // await both CreatePartitionStreamRequest from Server
        // confirm both
        {
            Ydb::Topic::StreamReadMessage::FromClient req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            TVector<i64> partition_ids;
            //lock partition
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect 1st start part, Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().path() == "acc/topic3");
            partition_ids.push_back(resp.start_partition_session_request().partition_session().partition_id());

            ui64 assignIdFirst = resp.start_partition_session_request().partition_session().partition_session_id();

            resp.Clear();
            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "===Expect 2nd start part, Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest);
            UNIT_ASSERT(resp.start_partition_session_request().partition_session().path() == "acc/topic3");
            partition_ids.push_back(resp.start_partition_session_request().partition_session().partition_id());

            std::sort(partition_ids.begin(), partition_ids.end());
            UNIT_ASSERT((partition_ids == TVector<i64>{0, 1}));

            ui64 assignIdSecond = resp.start_partition_session_request().partition_session().partition_session_id();

            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignIdFirst);
            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            req.Clear();

            // invalid id should receive no reaction
            req.mutable_start_partition_session_response()->set_partition_session_id(1124134);

            UNIT_ASSERT_C(readStream->Write(req), "write fail");

            Sleep(TDuration::MilliSeconds(100));

            req.Clear();
            req.mutable_start_partition_session_response()->set_partition_session_id(assignIdSecond);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
        }

        Ydb::Topic::StreamReadMessage::FromServer resp;
        UNIT_ASSERT(readStream->Read(&resp));
        Cerr << "Got read response " << resp << "\n";
        UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);

        // second partition data goes to separate response - remove when reads return data from many partitions
        UNIT_ASSERT(readStream->Read(&resp));
        Cerr << "Got read response " << resp << "\n";
        UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
    }

    enum class ECustomCodecsMode {
        None,
        Known,
        Mixed,
        CustomOnly,
    };

    static  TVector<i32> GetCustomCodecs(ECustomCodecsMode customCodecsMode) {
        TVector<i32> customCodecs;
        switch (customCodecsMode) {
            case ECustomCodecsMode::None:
                break;
            case ECustomCodecsMode::Known:
                customCodecs = {Ydb::Topic::CODEC_RAW, Ydb::Topic::CODEC_ZSTD};
                break;
            case ECustomCodecsMode::Mixed:
                customCodecs = {Ydb::Topic::CODEC_RAW, Ydb::Topic::CODEC_CUSTOM + 5, Ydb::Topic::CODEC_ZSTD, Ydb::Topic::CODEC_CUSTOM + 7};
                break;
            case ECustomCodecsMode::CustomOnly:
                customCodecs = {Ydb::Topic::CODEC_CUSTOM, Ydb::Topic::CODEC_CUSTOM + 1};
                break;
        }
        return customCodecs;
    }

    static void TopicServiceCustomCodecsInInitResponse(const ECustomCodecsMode customCodecsMode) {
        NPersQueue::TTestServer server;
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY});

        auto channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        auto topicStub = Ydb::Topic::V1::TopicService::NewStub(channel);

        const TString topicShortName = "acc/custom-codecs-topic";
        TVector<i32> customCodecs = GetCustomCodecs(customCodecsMode);
        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--custom-codecs-topic");
            request.mutable_partitioning_settings()->set_min_active_partitions(1);
            for (const auto codec : customCodecs) {
                request.mutable_supported_codecs()->add_codecs(static_cast<Ydb::Topic::Codec>(codec));
            }
            request.add_consumers()->set_name("user");

            grpc::ClientContext rcontext;
            auto status = topicStub->CreateTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            server.AnnoyingClient->WaitTopicInit(topicShortName);
            server.AnnoyingClient->AddTopic(topicShortName);
        }

        grpc::ClientContext wcontext;
        auto writeStream = topicStub->StreamWrite(&wcontext);
        UNIT_ASSERT(writeStream);

        Ydb::Topic::StreamWriteMessage::FromClient req;
        Ydb::Topic::StreamWriteMessage::FromServer resp;
        req.mutable_init_request()->set_path(topicShortName);
        req.mutable_init_request()->set_producer_id("producer");
        req.mutable_init_request()->set_message_group_id("producer");

        UNIT_ASSERT(writeStream->Write(req));
        UNIT_ASSERT(writeStream->Read(&resp));
        Cerr << "===Got init response: " << resp.ShortDebugString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL(resp.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kInitResponse);

        const auto& initCodecs = resp.init_response().supported_codecs().codecs();
        TVector<i32> gotCodecs(initCodecs.begin(), initCodecs.end());
        Sort(customCodecs);
        Sort(gotCodecs);
        UNIT_ASSERT_VALUES_EQUAL_C(gotCodecs, customCodecs, resp.init_response().ShortDebugString());
    }

    Y_UNIT_TEST(TopicServiceCustomCodecsInInitResponseNone) {
        TopicServiceCustomCodecsInInitResponse(ECustomCodecsMode::None);
    }

    Y_UNIT_TEST(TopicServiceCustomCodecsInInitResponseKnown) {
        TopicServiceCustomCodecsInInitResponse(ECustomCodecsMode::Known);
    }

    Y_UNIT_TEST(TopicServiceCustomCodecsInInitResponseMixed) {
        TopicServiceCustomCodecsInInitResponse(ECustomCodecsMode::Mixed);
    }

    Y_UNIT_TEST(TopicServiceCustomCodecsInInitResponseCustomOnly) {
        TopicServiceCustomCodecsInInitResponse(ECustomCodecsMode::CustomOnly);
    }

    static void PersQueueServiceCustomCodecsInInitResponse(const ECustomCodecsMode customCodecsMode) {
        NPersQueue::TTestServer server;
        server.EnableLogs({NKikimrServices::PQ_WRITE_PROXY});

        auto channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        auto topicStub = Ydb::Topic::V1::TopicService::NewStub(channel);
        auto pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);

        const TString topicShortName = "acc/custom-codecs-topic-pqv1";
        TVector<i32> customCodecs = GetCustomCodecs(customCodecsMode);
        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--custom-codecs-topic-pqv1");
            request.mutable_partitioning_settings()->set_min_active_partitions(1);
            for (const auto codec : customCodecs) {
                request.mutable_supported_codecs()->add_codecs(static_cast<Ydb::Topic::Codec>(codec));
            }
            request.add_consumers()->set_name("user");

            grpc::ClientContext rcontext;
            auto status = topicStub->CreateTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            server.AnnoyingClient->WaitTopicInit(topicShortName);
            server.AnnoyingClient->AddTopic(topicShortName);
        }

        grpc::ClientContext wcontext;
        auto writeStream = pqStub->StreamingWrite(&wcontext);
        UNIT_ASSERT(writeStream);

        Ydb::PersQueue::V1::StreamingWriteClientMessage req;
        Ydb::PersQueue::V1::StreamingWriteServerMessage resp;
        req.mutable_init_request()->set_topic(topicShortName);
        req.mutable_init_request()->set_message_group_id("producer");

        UNIT_ASSERT(writeStream->Write(req));
        UNIT_ASSERT(writeStream->Read(&resp));
        Cerr << "===Got init response: " << resp.ShortDebugString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL(resp.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(resp.server_message_case() == Ydb::PersQueue::V1::StreamingWriteServerMessage::kInitResponse);

        TVector<i32> expectedCodecs;
        for (const auto codec : customCodecs) {
            if (Ydb::PersQueue::V1::Codec_IsValid(codec)) {
                expectedCodecs.push_back(codec);
            }
        }

        const auto& initCodecs = resp.init_response().supported_codecs();
        TVector<i32> gotCodecs(initCodecs.begin(), initCodecs.end());
        Sort(expectedCodecs);
        Sort(gotCodecs);
        UNIT_ASSERT_VALUES_EQUAL_C(gotCodecs, expectedCodecs, resp.init_response().ShortDebugString());
    }

    Y_UNIT_TEST(PersQueueServiceCustomCodecsInInitResponseNone) {
        PersQueueServiceCustomCodecsInInitResponse(ECustomCodecsMode::None);
    }

    Y_UNIT_TEST(PersQueueServiceCustomCodecsInInitResponseKnown) {
        PersQueueServiceCustomCodecsInInitResponse(ECustomCodecsMode::Known);
    }

    Y_UNIT_TEST(PersQueueServiceCustomCodecsInInitResponseMixed) {
        PersQueueServiceCustomCodecsInInitResponse(ECustomCodecsMode::Mixed);
    }

    Y_UNIT_TEST(PersQueueServiceCustomCodecsInInitResponseCustomOnly) {
        PersQueueServiceCustomCodecsInInitResponse(ECustomCodecsMode::CustomOnly);
    }

    Y_UNIT_TEST(SetupWriteSession) {
        NPersQueue::TTestServer server{PQSettings(0, 2), false};
        server.StartServer();

        server.EnableLogs({ NKikimrServices::PERSQUEUE }, NActors::NLog::PRI_INFO);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);

        TPQDataWriter writer("source", server);

        ui32 p = writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"});

        server.AnnoyingClient->AlterTopic(DEFAULT_TOPIC_NAME, 15);

        ui32 pp = writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue2"});
        UNIT_ASSERT_VALUES_EQUAL(p, pp);

        writer.Write(SHORT_TOPIC_NAME, {"1", "2", "3", "4", "5"});

        writer.Write("topic2", {"valuevaluevalue1"}, true);

        p = writer.InitSession("sid1", 2, true);
        pp = writer.InitSession("sid1", 0, true);

        UNIT_ASSERT(p = pp);
        UNIT_ASSERT(p == 1);

        {
            p = writer.InitSession("sidx", 0, true);
            pp = writer.InitSession("sidx", 0, true);

            UNIT_ASSERT(p == pp);
        }

        writer.InitSession("sid1", 3, false);

        //check round robin;
        TMap<ui32, ui32> ss;
        for (ui32 i = 0; i < 15*5; ++i) {
            ss[writer.InitSession("sid_rand_" + ToString<ui32>(i), 0, true)]++;
        }
        for (auto& s : ss) {
            Cerr << "Round robin check: " << s.first << ":" << s.second << "\n";
            UNIT_ASSERT(s.second >= 4 && s.second <= 6);
        }
    }

    Y_UNIT_TEST(StoreNoMoreThanXSourceIDs) {
        ui16 X = 4;
        ui64 SOURCEID_COUNT_DELETE_BATCH_SIZE = 100;
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PERSQUEUE, NKikimrServices::PQ_WRITE_PROXY });
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1, 8_MB, 86400, 20000000, "", 200000000, {}, {}, {}, X, 86400);

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer1 = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "test source ID " << 0, {}, {}, true);
        writer1->GetInitSeqNo();

        bool res = writer1->Write("x", 1);
        UNIT_ASSERT(res);

        Sleep(TDuration::Seconds(5));

        auto writer2 = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "test source ID Del " << 0);
        writer2->GetInitSeqNo();

        res = writer2->Write("x", 1);
        UNIT_ASSERT(res);

        Sleep(TDuration::Seconds(5));

        res = writer1->Write("x", 2);
        UNIT_ASSERT(res);

        Sleep(TDuration::Seconds(5));

        for (ui32 nProducer=1; nProducer < X + SOURCEID_COUNT_DELETE_BATCH_SIZE + 1; ++nProducer) {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "test source ID " << nProducer);

            res = writer->Write("x", 1);
            UNIT_ASSERT(res);

            UNIT_ASSERT(writer->IsAlive());

            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);

        }

        res = writer1->Write("x", 3);
        UNIT_ASSERT(res);
        res = writer1->Close(TDuration::Seconds(5));
        UNIT_ASSERT(res);

        res = writer2->Write("x", 4);
        UNIT_ASSERT(res);

        UNIT_ASSERT(!writer2->Close());
    }

    Y_UNIT_TEST(EachMessageGetsExactlyOneAcknowledgementInCorrectOrder) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic("rt3.dc1--topic", 1);

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer = CreateSimpleWriter(*driver, "topic", "test source ID");

        bool res = true;

        ui32 messageCount = 1000;

        for (ui32 sequenceNumber = 1; sequenceNumber <= messageCount; ++sequenceNumber) {
                res = writer->Write("x", sequenceNumber);
                UNIT_ASSERT(res);
        }
        UNIT_ASSERT(writer->IsAlive());
        res = writer->Close(TDuration::Seconds(10));
        UNIT_ASSERT(res);
    }

    Y_UNIT_TEST(BadTopic) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic("rt3.dc1--topic", 1);

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer = CreateSimpleWriter(*driver, "/topic/", "test source ID");
        bool gotException = false;
        try {
        writer->GetInitSeqNo();
        } catch(...) {
            gotException = true;
        }
        UNIT_ASSERT(gotException);
    }


    Y_UNIT_TEST(SetupWriteSessionOnDisabledCluster) {
        TPersQueueV1TestServer server;
        SET_LOCALS;

        TPQDataWriter writer("source", *server.Server);

        pqClient->DisableDC();

        Sleep(TDuration::Seconds(5));
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"}, true);
    }

    Y_UNIT_TEST(CloseActiveWriteSessionOnClusterDisable) {
        NPersQueue::TTestServer server;

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);

        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY });


        TPQDataWriter writer2("source", server);

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer = CreateWriter(*driver, SHORT_TOPIC_NAME, "123", 0, "raw");

        auto msg = writer->GetEvent(true);
        UNIT_ASSERT(msg); // ReadyToAcceptEvent

        Cerr << DebugString(*msg) << "\n";

        server.AnnoyingClient->DisableDC();

        UNIT_ASSERT(writer->WaitEvent().Wait(TDuration::Seconds(30)));
        msg = writer->GetEvent(true);
        UNIT_ASSERT(msg);


        Cerr << DebugString(*msg) << "\n";

        auto ev = std::get_if<NYdb::NPersQueue::TSessionClosedEvent>(&*msg);

        UNIT_ASSERT(ev);

        Cerr << "is dead res: " << ev->DebugString() << "\n";
        UNIT_ASSERT_EQUAL(ev->GetIssues().back().GetCode(), Ydb::PersQueue::ErrorCode::CLUSTER_DISABLED);
    }

    Y_UNIT_TEST(BadSids) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY });
        TPQDataWriter writer2("source", server);
        TString topic = SHORT_TOPIC_NAME;

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer = CreateSimpleWriter(*driver, topic, "base64:a***");
        UNIT_ASSERT(!writer->Write("x"));
        writer = CreateSimpleWriter(*driver, topic, "base64:aa==");
        UNIT_ASSERT(!writer->Write("x"));
        writer = CreateSimpleWriter(*driver, topic, "base64:a");
        UNIT_ASSERT(!writer->Write("x"));
        writer = CreateSimpleWriter(*driver, topic, "base64:aa");
        UNIT_ASSERT(writer->Write("x"));
        UNIT_ASSERT(writer->Close());
    }

    Y_UNIT_TEST(ReadFromSeveralPartitions) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_METACACHE });

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);

        TPQDataWriter writer("source1", server);
        Cerr << "===Writer started\n";
        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> StubP_;

        Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        StubP_ = Ydb::PersQueue::V1::PersQueueService::NewStub(Channel_);


        //Write some data
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"});

        TPQDataWriter writer2("source2", server);
        writer2.Write(SHORT_TOPIC_NAME, {"valuevaluevalue2"});
        Cerr << "===Writer - writes done\n";

        grpc::ClientContext rcontext;
        auto readStream = StubP_->MigrationStreamingRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            MigrationStreamingReadClientMessage  req;
            MigrationStreamingReadServerMessage resp;

            req.mutable_init_request()->add_topics_read_settings()->set_topic(SHORT_TOPIC_NAME);

            req.mutable_init_request()->set_consumer("user");
            req.mutable_init_request()->set_read_only_original(true);

            req.mutable_init_request()->mutable_read_params()->set_max_read_messages_count(1000);

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            Cerr << "===Try to get read response\n";

            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Read server response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.response_case() == MigrationStreamingReadServerMessage::kInitResponse);

            //send some reads
            Sleep(TDuration::Seconds(5));
            for (ui32 i = 0; i < 10; ++i) {
                req.Clear();
                req.mutable_read();

                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }

        //check read results
        MigrationStreamingReadServerMessage resp;
        for (ui32 i = 0; i < 2;) {
            MigrationStreamingReadServerMessage resp;
            UNIT_ASSERT(readStream->Read(&resp));
            if (resp.response_case() == MigrationStreamingReadServerMessage::kAssigned) {
                auto assignId = resp.assigned().assign_id();
                MigrationStreamingReadClientMessage req;
                req.mutable_start_read()->mutable_topic()->set_path(SHORT_TOPIC_NAME);
                req.mutable_start_read()->set_cluster("dc1");
                req.mutable_start_read()->set_assign_id(assignId);
                UNIT_ASSERT(readStream->Write(req));
                continue;
            }

            UNIT_ASSERT_C(resp.response_case() == MigrationStreamingReadServerMessage::kDataBatch, resp);
            i += resp.data_batch().partition_data_size();
        }
    }

    Y_UNIT_TEST(ReadFromSeveralPartitionsMigrated) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_METACACHE });

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);

        TPQDataWriter writer("source1", server);
        Cerr << "===Writer started\n";
        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> StubP_;

        Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        StubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);


        //Write some data
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"});

        TPQDataWriter writer2("source2", server);
        writer2.Write(SHORT_TOPIC_NAME, {"valuevaluevalue2"});
        Cerr << "===Writer - writes done\n";

        grpc::ClientContext rcontext;
        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        // init read session
        {
            Ydb::Topic::StreamReadMessage::FromClient  req;
            Ydb::Topic::StreamReadMessage::FromServer resp;

            req.mutable_init_request()->add_topics_read_settings()->set_path(SHORT_TOPIC_NAME);

            req.mutable_init_request()->set_consumer("user");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }
            Cerr << "===Try to get read response\n";

            UNIT_ASSERT(readStream->Read(&resp));
            Cerr << "Read server response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);

            //send some reads
            Sleep(TDuration::Seconds(5));
            for (ui32 i = 0; i < 10; ++i) {
                req.Clear();
                req.mutable_read_request()->set_bytes_size(256000);

                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }
            }
        }

        //check read results
        for (ui32 i = 0; i < 2;) {
            Ydb::Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(readStream->Read(&resp));
            if (resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest) {
                auto assignId = resp.start_partition_session_request().partition_session().partition_session_id();
                Ydb::Topic::StreamReadMessage::FromClient req;
                req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
                UNIT_ASSERT(readStream->Write(req));
                continue;
            }

            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
            i += resp.read_response().partition_data_size();
        }
    }


    void SetupReadSessionTest() {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);
        server.AnnoyingClient->CreateTopicNoLegacy("rt3.dc2--topic1", 2, true, false);

        TPQDataWriter writer("source1", server);

        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue0"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue2"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue3"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue4"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue5"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue6"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue7"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue8"});
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue9"});

        writer.Read(SHORT_TOPIC_NAME, "user", "", false, false);
    }

    Y_UNIT_TEST(SetupReadSession) {
        SetupReadSessionTest();
    }


    Y_UNIT_TEST(WriteExisting) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        {
            THolder<NMsgBusProxy::TBusPersQueue> request = TRequestDescribePQ().GetRequest({DEFAULT_TOPIC_NAME});

            NKikimrClient::TResponse response;

            auto channel = grpc::CreateChannel("localhost:"+ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            auto stub(NKikimrClient::TGRpcServer::NewStub(channel));
            grpc::ClientContext context;
            auto status = stub->PersQueueRequest(&context, request->Record, &response);

            UNIT_ASSERT(status.ok());
        }

        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "abacaba", 1, "valuevaluevalue1", "");
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "abacaba", 2, "valuevaluevalue1", "");
    }

    Y_UNIT_TEST(WriteExistingBigValue) {
        auto settings = PQSettings(0).SetDomainName("Root").SetNodeCount(2);
        settings.PQConfig.MutableQuotingConfig()->SetEnableQuoting(true);
        NPersQueue::TTestServer server{settings};
        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2, 8_MB, 86400, 100000);


        TInstant now(Now());

        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "abacaba", 1, TString(1000000, 'a'));
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "abacaba", 2, TString(1, 'a'));
        UNIT_ASSERT(TInstant::Now() - now > TDuration::MilliSeconds(5990)); //speed limit is 200kb/s and burst is 200kb, so to write 1mb it will take at least 4 seconds
    }

    Y_UNIT_TEST(WriteEmptyData) {
        NPersQueue::TTestServer server{PQSettings(0).SetDomainName("Root").SetNodeCount(2)};

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        server.EnableLogs({ NKikimrServices::PERSQUEUE });

        // empty data and sourceId
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "", 1, "", "", NMsgBusProxy::MSTATUS_ERROR);
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "a", 1, "", "", NMsgBusProxy::MSTATUS_ERROR);
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "", 1, "a", "", NMsgBusProxy::MSTATUS_ERROR);
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "a", 1, "a", "", NMsgBusProxy::MSTATUS_OK);
    }


    Y_UNIT_TEST(WriteNonExistingPartition) {
        NPersQueue::TTestServer server{PQSettings(0).SetDomainName("Root").SetNodeCount(2)};
        server.EnableLogs({ NKikimrServices::PQ_METACACHE });
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        server.AnnoyingClient->WriteToPQ(
                DEFAULT_TOPIC_NAME, 100500, "abacaba", 1, "valuevaluevalue1", "",
                NMsgBusProxy::MSTATUS_ERROR, NMsgBusProxy::MSTATUS_ERROR
        );
    }

    Y_UNIT_TEST(WriteNonExistingTopic) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(2));
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);
        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        server.AnnoyingClient->WriteToPQ(
                DEFAULT_TOPIC_NAME + "000", 1, "abacaba", 1, "valuevaluevalue1", "",
                NMsgBusProxy::MSTATUS_ERROR, NMsgBusProxy::MSTATUS_ERROR
        );
    }

    Y_UNIT_TEST(SchemeshardRestart) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(1));
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);
        TString secondTopic = "rt3.dc1--topic2";
        server.AnnoyingClient->CreateTopic(secondTopic, 2);

        // force topic1 into cache and establish pipe from cache to schemeshard
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 1, "abacaba", 1, "valuevaluevalue1");

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD,
            NKikimrServices::PERSQUEUE,
            NKikimrServices::PQ_METACACHE });

        server.AnnoyingClient->RestartSchemeshard(server.CleverServer->GetRuntime());

        server.AnnoyingClient->WriteToPQ(secondTopic, 1, "abacaba", 1, "valuevaluevalue1");
    }

    Y_UNIT_TEST(WriteAfterAlter) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(2));
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);


        server.AnnoyingClient->WriteToPQ(
                DEFAULT_TOPIC_NAME, 5, "abacaba", 1, "valuevaluevalue1", "",
                NMsgBusProxy::MSTATUS_ERROR,  NMsgBusProxy::MSTATUS_ERROR
        );

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD,
            NKikimrServices::PERSQUEUE,
            NKikimrServices::PQ_METACACHE });

        server.AnnoyingClient->AlterTopic(DEFAULT_TOPIC_NAME, 10);
        Sleep(TDuration::Seconds(1));
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 5, "abacaba", 1, "valuevaluevalue1");
        server.AnnoyingClient->WriteToPQ(
                DEFAULT_TOPIC_NAME, 15, "abacaba", 1, "valuevaluevalue1", "",
                NMsgBusProxy::MSTATUS_ERROR,  NMsgBusProxy::MSTATUS_ERROR
        );

        server.AnnoyingClient->AlterTopic(DEFAULT_TOPIC_NAME, 20);
        Sleep(TDuration::Seconds(1));
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 5, "abacaba", 1, "valuevaluevalue1");
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 15, "abacaba", 1, "valuevaluevalue1");
    }

    Y_UNIT_TEST(Delete) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(2));

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE});

        // Delete non-existing
        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME, NPersQueue::NErrorCode::UNKNOWN_TOPIC);

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        // Delete existing
        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);

        // Double delete - "What Is Dead May Never Die"
        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME, NPersQueue::NErrorCode::UNKNOWN_TOPIC);

        // Resurrect deleted topic
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);
        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);
    }

    // expects that L2 size is 32Mb
    Y_UNIT_TEST(Cache) {
        auto settings = PQSettings(0).SetDomainName("Root").SetGrpcMaxMessageSize(48_MB);
        settings.PQConfig.MutableCompactionConfig()->SetBlobsCount(1);
        settings.PQConfig.MutableCompactionConfig()->SetMaxBlobsCount(1);
        settings.PQConfig.MutableCompactionConfig()->SetMaxWTimeLagSec(1);
        settings.PQConfig.MutableCompactionConfig()->SetBlobsSize(1_MB);
        NPersQueue::TTestServer server(settings);
        // LowWatermark is not expressible via Topic API; msgbus create keeps 8MB.
        server.AnnoyingClient->CreateTopicViaMsgBus(
            TRequestCreatePQ(DEFAULT_TOPIC_NAME, 1, 0, 86400, 8_MB));

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        TString value(1_MB, 'x');
        for (ui32 i = 0; i < 32; ++i) {
            server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 0, "source1", i}, value);
        }

        Cerr << ">>>>> 1" << Endl << Flush;
        auto info0 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 0, 16, "user"}, 16);
        Cerr << ">>>>> 2" << Endl << Flush;
        auto info16 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 16, 16, "user"}, 16);

        auto readAfterCompaction = [&]() {
            auto res = info0.BlobsFromCache == 2 && info16.BlobsFromCache == 1 && (info0.BlobsFromDisk + info16.BlobsFromDisk == 2);
            if (!res) {
                Cerr << "info0, from cache: " << info0.BlobsFromCache << ", info16 from cache: " << info16.BlobsFromCache << ", info0 from disk: " << info0.BlobsFromDisk << ", info16 from disk: " << info16.BlobsFromDisk << Endl << Flush;
            }
            return res;
        };

        auto readBeforeCompaction = [&]() {
            return info0.BlobsFromCache == 1 && info16.BlobsFromCache == 1 && (info0.BlobsFromDisk + info16.BlobsFromDisk == 3);
        };

        UNIT_ASSERT(readAfterCompaction() || readBeforeCompaction());

        for (ui32 i = 0; i < 8; ++i)
            server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 0, "source1", 32+i}, value);

        Cerr << ">>>>> 3" << Endl << Flush;
        info0 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 0, 16, "user"}, 16);
        Cerr << ">>>>> 4" << Endl << Flush;
        info16 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 16, 16, "user"}, 16);

        ui32 fromDisk = info0.BlobsFromDisk + info16.BlobsFromDisk;
        ui32 fromCache = info0.BlobsFromCache + info16.BlobsFromCache;
        UNIT_ASSERT_GE(fromDisk, 0);
        UNIT_ASSERT_LE(fromDisk, 6);
        UNIT_ASSERT_GT(fromCache, 0);
        UNIT_ASSERT_LE(fromCache, 6);

        // ======================
        // SYNC INIT DATA KEY: d0000000000_00000000000000000000_00000_0000000007_00016 size 8365489
        // SYNC INIT DATA KEY: d0000000000_00000000000000000007_00002_0000000008_00015 size 7878213
        // SYNC INIT DATA KEY: d0000000000_00000000000000000015_00001_0000000008_00015 size 7878213
        // SYNC INIT DATA KEY: d0000000000_00000000000000000023_00000_0000000007_00016 size 8365489
        // SYNC INIT DATA KEY: d0000000000_00000000000000000030_00002_0000000008_00015 size 7878213
        // SYNC INIT HEAD KEY: d0000000000_00000000000000000038_00001_0000000001_00001| size 536753
        // SYNC INIT HEAD KEY: d0000000000_00000000000000000039_00000_0000000001_00002| size 1048780

        Cerr << ">>>>> 5" << Endl << Flush;
        auto info9 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 9, 12, "user"}, 12);
        Cerr << ">>>>> 6" << Endl << Flush;
        auto info25 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 25, 10, "user"}, 10);

        UNIT_ASSERT_VALUES_EQUAL(info9.BlobsFromDisk, 0);
        UNIT_ASSERT_VALUES_EQUAL(info9.BlobsFromCache, 2);
        UNIT_ASSERT_VALUES_EQUAL(info25.BlobsFromDisk, 0);
        UNIT_ASSERT_VALUES_EQUAL(info25.BlobsFromCache, 2);

        server.KillTopicPqTablets("/Root/PQ/" + DEFAULT_TOPIC_NAME);

        Cerr << ">>>>> 7" << Endl << Flush;
        info9 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 9, 12, "user"}, 12);
        Cerr << ">>>>> 8" << Endl << Flush;
        info25 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 25, 10, "user"}, 10);

        UNIT_ASSERT_VALUES_EQUAL(info9.BlobsFromDisk, 2);
        UNIT_ASSERT_VALUES_EQUAL(info9.BlobsFromCache, 0);
        UNIT_ASSERT_VALUES_EQUAL(info25.BlobsFromDisk, 2);
        UNIT_ASSERT_VALUES_EQUAL(info25.BlobsFromCache, 0);
    }

    Y_UNIT_TEST(CacheHead) {
        auto settings = PQSettings(0).SetDomainName("Root").SetGrpcMaxMessageSize(16_MB);
        settings.PQConfig.MutableCompactionConfig()->SetBlobsCount(1);
        settings.PQConfig.MutableCompactionConfig()->SetMaxBlobsCount(1);
        settings.PQConfig.MutableCompactionConfig()->SetMaxWTimeLagSec(1);
        settings.PQConfig.MutableCompactionConfig()->SetBlobsSize(1_MB);
        NPersQueue::TTestServer server(settings);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1, 6_MB, 86400);

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        ui64 seqNo = 0;
        for (ui32 blobSizeKB = 256; blobSizeKB < 4096; blobSizeKB *= 2) {
            static const ui32 maxEventKB = 24_KB;
            ui32 blobSize = blobSizeKB * 1_KB;
            ui32 count = maxEventKB / blobSizeKB;
            count -= count%2;
            ui32 half = count/2;

            ui64 offset = seqNo;
            TString value(blobSize, 'a');
            for (ui32 i = 0; i < count; ++i) {
                server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 0, "source1", seqNo++}, value);
            }

            auto info_half1 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, offset, half, "user1"}, half);
            auto info_half2 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, offset, half, "user1"}, half);

            UNIT_ASSERT(info_half1.BlobsFromCache > 0);
            UNIT_ASSERT(info_half2.BlobsFromCache > 0);
            UNIT_ASSERT_VALUES_EQUAL(info_half1.BlobsFromDisk, 0);
            UNIT_ASSERT_VALUES_EQUAL(info_half2.BlobsFromDisk, 0);
        }
    }

    Y_UNIT_TEST(SameOffset) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetGrpcMaxMessageSize(48_MB));
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1, 6_MB, 86400);
        TString secondTopic = DEFAULT_TOPIC_NAME + "2";
        server.AnnoyingClient->CreateTopic(secondTopic, 1, 6_MB, 86400);

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });

        ui32 valueSize = 128;
        TString value1(valueSize, 'a');
        TString value2(valueSize, 'b');
        server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 0, "source1", 0}, value1);
        server.AnnoyingClient->WriteToPQ({secondTopic, 0, "source1", 0}, value2);

        // avoid reading from head
        TString mb(1_MB, 'x');
        for (ui32 i = 1; i < 16; ++i) {
            server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 0, "source1", i}, mb);
            server.AnnoyingClient->WriteToPQ({secondTopic, 0, "source1", i}, mb);
        }

        auto info1 = server.AnnoyingClient->ReadFromPQ({DEFAULT_TOPIC_NAME, 0, 0, 1, "user1"}, 1);
        auto info2 = server.AnnoyingClient->ReadFromPQ({secondTopic, 0, 0, 1, "user1"}, 1);

        UNIT_ASSERT_VALUES_EQUAL(info1.BlobsFromCache, 1);
        UNIT_ASSERT_VALUES_EQUAL(info2.BlobsFromCache, 1);
        UNIT_ASSERT_VALUES_EQUAL(info1.Values.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(info2.Values.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(info1.Values[0].size(), valueSize);
        UNIT_ASSERT_VALUES_EQUAL(info2.Values[0].size(), valueSize);
        UNIT_ASSERT(info1.Values[0] == value1);
        UNIT_ASSERT(info2.Values[0] == value2);
    }


    Y_UNIT_TEST(FetchRequest) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root"));
        TString secondTopic = DEFAULT_TOPIC_NAME + "2";

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);
        server.AnnoyingClient->CreateTopic(secondTopic, 10);

        ui32 valueSize = 128;
        TString value1(valueSize, 'a');
        TString value2(valueSize, 'b');
        server.AnnoyingClient->WriteToPQ({secondTopic, 5, "source1", 0}, value2);
        server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 1, "source1", 0}, value1);
        server.AnnoyingClient->WriteToPQ({DEFAULT_TOPIC_NAME, 1, "source1", 1}, value2);

        server.EnableLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD, NKikimrServices::PERSQUEUE });
        TInstant tm(TInstant::Now());
        server.AnnoyingClient->FetchRequestPQ({{secondTopic, 5, 0, 400},{DEFAULT_TOPIC_NAME, 1, 0, 400},{DEFAULT_TOPIC_NAME, 3, 0, 400}}, 400, 1000000);
        UNIT_ASSERT((TInstant::Now() - tm).Seconds() < 1);
        tm = TInstant::Now();
        server.AnnoyingClient->FetchRequestPQ({{secondTopic, 5, 1, 400}}, 400, 5000);
        UNIT_ASSERT((TInstant::Now() - tm).Seconds() > 2);
        server.AnnoyingClient->FetchRequestPQ({{secondTopic, 5, 0, 400},{DEFAULT_TOPIC_NAME, 1, 0, 400},{DEFAULT_TOPIC_NAME, 3, 0, 400}}, 1, 1000000);
        server.AnnoyingClient->FetchRequestPQ({{secondTopic, 5, 500, 400},{secondTopic, 4, 0, 400},{DEFAULT_TOPIC_NAME, 1, 0, 400}}, 400, 1000000);
    }

    Y_UNIT_TEST(Init) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(2));
        if (!true) {
            server.EnableLogs( {
                NKikimrServices::FLAT_TX_SCHEMESHARD,
                NKikimrServices::TX_DATASHARD,
                NKikimrServices::HIVE,
                NKikimrServices::PERSQUEUE,
                NKikimrServices::TABLET_MAIN,
                NKikimrServices::BS_PROXY_DISCOVER,
                NKikimrServices::PIPE_CLIENT,
                NKikimrServices::PQ_METACACHE });
        }

        server.AnnoyingClient->DescribeTopic({DEFAULT_TOPIC_NAME}, true);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {5}}}, 0, 0, false);

        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 10);
        server.AnnoyingClient->AlterTopic(DEFAULT_TOPIC_NAME, 20);
        TString secondTopic = DEFAULT_TOPIC_NAME + "2";
        TString thirdTopic = DEFAULT_TOPIC_NAME + "3";
        server.AnnoyingClient->CreateTopic(secondTopic, 25);

        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 5, "abacaba", 1, "valuevaluevalue1");
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 5, "abacaba", 2, "valuevaluevalue2");
        server.AnnoyingClient->WriteToPQ(DEFAULT_TOPIC_NAME, 5, "abacabae", 1, "valuevaluevalue3");
        server.AnnoyingClient->ReadFromPQ(DEFAULT_TOPIC_NAME, 5, 0, 10, 3);

        server.AnnoyingClient->SetClientOffsetPQ(DEFAULT_TOPIC_NAME, 5, 2);

        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {5}}}, 1, 1, true);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {0}}}, 1, 0, true);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {}}}, 20, 1, true);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {5, 5}}}, 0, 0, false);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {111}}}, 0, 0, false);
        server.AnnoyingClient->TestCase({{thirdTopic, {}}}, 0, 0, false);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {}}, {thirdTopic, {}}}, 0, 0, false);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {}}, {secondTopic, {}}}, 45, 1, true);
        server.AnnoyingClient->TestCase({{DEFAULT_TOPIC_NAME, {0, 3, 5}}, {secondTopic, {1, 4, 6, 8}}}, 7, 1, true);

        server.AnnoyingClient->DescribeTopic({DEFAULT_TOPIC_NAME});
        server.AnnoyingClient->DescribeTopic({secondTopic});
        server.AnnoyingClient->DescribeTopic({secondTopic, DEFAULT_TOPIC_NAME});
        server.AnnoyingClient->DescribeTopic({thirdTopic}, true);
    }

    void WaitResolveSuccess(TFlatMsgBusPQClient& annoyingClient, TString topic, ui32 numParts) {
        const TInstant start = TInstant::Now();
        while (true) {
            TAutoPtr<NMsgBusProxy::TBusPersQueue> request(new NMsgBusProxy::TBusPersQueue);
            auto req = request->Record.MutableMetaRequest();
            auto partOff = req->MutableCmdGetPartitionLocations();
            auto treq = partOff->AddTopicRequest();
            treq->SetTopic(topic);
            for (ui32 i = 0; i < numParts; ++i)
                treq->AddPartition(i);

            TAutoPtr<NBus::TBusMessage> reply;
            NBus::EMessageStatus status = annoyingClient.SyncCall(request, reply);
            UNIT_ASSERT_VALUES_EQUAL(status, NBus::MESSAGE_OK);
            const NMsgBusProxy::TBusResponse* response = dynamic_cast<NMsgBusProxy::TBusResponse*>(reply.Get());
            UNIT_ASSERT(response);
            if (response->Record.GetStatus() == NMsgBusProxy::MSTATUS_OK)
                break;
            UNIT_ASSERT(TInstant::Now() - start < ::DEFAULT_DISPATCH_TIMEOUT);
            Sleep(TDuration::MilliSeconds(10));
        }
    }

    Y_UNIT_TEST(WhenDisableNodeAndCreateTopic_ThenAllPartitionsAreOnOtherNode) {
        NPersQueue::TTestServer server(PQSettings(0).SetDomainName("Root").SetNodeCount(2));
        server.EnableLogs({ NKikimrServices::PERSQUEUE, NKikimrServices::HIVE });
        TString unusedTopic = "rt3.dc1--unusedtopic";
        server.AnnoyingClient->CreateTopic(unusedTopic, 1);
        WaitResolveSuccess(*server.AnnoyingClient, unusedTopic, 1);

        // Act
        // Disable node #0
        server.AnnoyingClient->MarkNodeInHive(server.CleverServer->GetRuntime(), 0, false);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 3);
        WaitResolveSuccess(*server.AnnoyingClient, DEFAULT_TOPIC_NAME, 3);

        // Assert that all partitions are on node #1
        const ui32 node1Id = server.CleverServer->GetRuntime()->GetNodeId(1);
        UNIT_ASSERT_VALUES_EQUAL(
            server.AnnoyingClient->GetPartLocation({{DEFAULT_TOPIC_NAME, {0, 1}}}, 2, true),
            TVector<ui32>({node1Id, node1Id})
        );
    }

    void PrepareForGrpc(NPersQueue::TTestServer& server) {
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);
    }

    class TTestCredentialsProvider : public NYdb::ICredentialsProvider {
        public:

        TTestCredentialsProvider(const std::string& token)
        : Token(token)
        {}

        virtual ~TTestCredentialsProvider()
        {}

        std::string GetAuthInfo() const override {
            return Token;
        }

        void SetToken(const std::string& token) {
            Token = token;
        }
        bool IsValid() const override {
            return true;
        }

        std::string Token;
    };

    class TTestCredentialsProviderFactory : public NYdb::ICredentialsProviderFactory {
    public:
        TTestCredentialsProviderFactory(const std::string& token)
        : CredentialsProvider(new TTestCredentialsProvider(token))
        {}

        TTestCredentialsProviderFactory(const TTestCredentialsProviderFactory&) = delete;
        TTestCredentialsProviderFactory& operator = (const TTestCredentialsProviderFactory&) = delete;

        virtual ~TTestCredentialsProviderFactory()
        {}

        std::shared_ptr<NYdb::ICredentialsProvider> CreateProvider() const override {
            return CredentialsProvider;
        }

        std::string GetClientIdentity() const override {
            return CreateGuidAsString();
        }

        void SetToken(const std::string& token) {
            CredentialsProvider->SetToken(token);
        }
    private:
        std::shared_ptr<TTestCredentialsProvider> CredentialsProvider;


    };


    Y_UNIT_TEST(CheckACLForGrpcWrite) {
        NPersQueue::TTestServer server(PQSettings(0, 1));
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY });
        PrepareForGrpc(server);

        TPQDataWriter writer("source1", server);
        TPQDataWriter writer2("source1", server);

        server.CleverServer->GetRuntime()->GetAppData().PQConfig.SetRequireCredentialsInNewProtocol(true);

        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"}, true, TString()); // Fail if user set empty token
        writer.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"}, true, "topic1@" BUILTIN_ACL_DOMAIN);

        const auto& driver = server.GetDriver();


        ModifyTopicACL(&driver, "/Root/PQ/" + DEFAULT_TOPIC_NAME, {{"topic1@" BUILTIN_ACL_DOMAIN, {"ydb.generic.write"}}});


        writer2.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"}, false, "topic1@" BUILTIN_ACL_DOMAIN);
        writer2.Write(SHORT_TOPIC_NAME, {"valuevaluevalue1"}, true, "invalid_ticket");


        for (ui32 i = 0; i < 2; ++i) {
            std::shared_ptr<NYdb::ICredentialsProviderFactory> creds = std::make_shared<TTestCredentialsProviderFactory>("topic1@" BUILTIN_ACL_DOMAIN);
            dynamic_cast<TTestCredentialsProviderFactory*>(creds.get())->SetToken("topic1@" BUILTIN_ACL_DOMAIN);

            auto writer = CreateWriter(driver, SHORT_TOPIC_NAME, "123", {}, {}, {}, creds);

            auto msg = writer->GetEvent(true);
            UNIT_ASSERT(msg); // ReadyToAcceptEvent

            Cerr << DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
            UNIT_ASSERT(ev);

            writer->Write(std::move(ev->ContinuationToken), "a");

            msg = writer->GetEvent(true);
            UNIT_ASSERT(msg);
            Cerr << DebugString(*msg) << "\n";
            ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
            UNIT_ASSERT(ev);

            msg = writer->GetEvent(true);
            UNIT_ASSERT(msg);
            Cerr << DebugString(*msg) << "\n";
            auto ack = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TAcksEvent>(&*msg);
            UNIT_ASSERT(ack);

            std::string token = i == 0 ? "user_without_rights@" BUILTIN_ACL_DOMAIN : "invalid_ticket";
            Cerr << "Set token " << token << "\n";

            dynamic_cast<TTestCredentialsProviderFactory*>(creds.get())->SetToken(token);

            writer->Write(std::move(ev->ContinuationToken), "a");
            ui32 events = 0;
            while(true) {
                UNIT_ASSERT(writer->WaitEvent().Wait(TDuration::Seconds(10)));
                msg = writer->GetEvent(true);
                UNIT_ASSERT(msg);
                Cerr << DebugString(*msg) << "\n";
                if (std::holds_alternative<NYdb::NPersQueue::TSessionClosedEvent>(*msg))
                    break;
                UNIT_ASSERT(++events <= 2); // Before close only one ack and one ready-to-accept can be received
            }
        }
    }


    Y_UNIT_TEST(CheckACLForGrpcRead) {
        NPersQueue::TTestServer server(PQSettings(0, 1));
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_METACACHE });
        //server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_METACACHE });
        server.EnableLogs({ NKikimrServices::PERSQUEUE }, NActors::NLog::PRI_INFO);
        TString topic2 = DEFAULT_TOPIC_NAME + "2";
        TString shortTopic2Name = "topic12";
        PrepareForGrpc(server);

        server.AnnoyingClient->CreateTopic(topic2, 1, 8_MB, 86400, 20000000, "", 200000000, {"user1", "user2"});
        server.WaitInit(shortTopic2Name);
        server.AnnoyingClient->CreateConsumer("user1");
        server.AnnoyingClient->CreateConsumer("user2");
        server.AnnoyingClient->CreateConsumer("user5");
        server.AnnoyingClient->GrantConsumerAccess("user1", "user2@" BUILTIN_ACL_DOMAIN);
        server.AnnoyingClient->GrantConsumerAccess("user1", "user3@" BUILTIN_ACL_DOMAIN);

        server.AnnoyingClient->GrantConsumerAccess("user1", "1@" BUILTIN_ACL_DOMAIN);
        server.AnnoyingClient->GrantConsumerAccess("user2", "2@" BUILTIN_ACL_DOMAIN);
        server.AnnoyingClient->GrantConsumerAccess("user5", "1@" BUILTIN_ACL_DOMAIN);
        server.AnnoyingClient->GrantConsumerAccess("user5", "2@" BUILTIN_ACL_DOMAIN);
        Cerr << "=== Create writer\n";
        TPQDataWriter writer("source1", server);

        server.CleverServer->GetRuntime()->GetAppData().PQConfig.SetRequireCredentialsInNewProtocol(true);

        const auto& driver = server.GetDriver();

        ModifyTopicACL(&driver, "/Root/PQ/" + topic2, {{"1@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}},
                                                      {"2@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}},
                                                      {"user1@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}},
                                                      {"user2@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}}});
        auto ticket1 = "1@" BUILTIN_ACL_DOMAIN;
        auto ticket2 = "2@" BUILTIN_ACL_DOMAIN;

        Cerr << "=== Writer - do reads\n";
        writer.Read(shortTopic2Name, "user1", ticket1, false, false, true);

        writer.Read(shortTopic2Name, "user1", "user2@" BUILTIN_ACL_DOMAIN, false, false, true);
        writer.Read(shortTopic2Name, "user1", "user3@" BUILTIN_ACL_DOMAIN, true, false, true); //for topic
        writer.Read(shortTopic2Name, "user1", "user1@" BUILTIN_ACL_DOMAIN, true, false, true); //for consumer
        writer.Read(shortTopic2Name, "user2", ticket1, true, false, true);
        writer.Read(shortTopic2Name, "user2", ticket2, false, false, true);

        writer.Read(shortTopic2Name, "user5", ticket1, true, false, true);
        writer.Read(shortTopic2Name, "user5", ticket2, true, false, true);

        ModifyTopicACL(&driver, "/Root/PQ/" + topic2, {{"user3@" BUILTIN_ACL_DOMAIN, {"ydb.generic.read"}}});


        Cerr << "==== Writer - read\n";
        writer.Read(shortTopic2Name, "user1", "user3@" BUILTIN_ACL_DOMAIN, false, true, true);

        auto Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        auto StubP_ = Ydb::PersQueue::V1::PersQueueService::NewStub(Channel_);

/*        auto driver = server.AnnoyingClient->GetDriver();

        Cerr << "==== Start consuming loop\n";
        for (ui32 i = 0; i < 2; ++i) {

            std::shared_ptr<NYdb::ICredentialsProviderFactory> creds = std::make_shared<TTestCredentialsProviderFactory>(NYdb::TStringType("user3@" BUILTIN_ACL_DOMAIN));

            NYdb::NPersQueue::TReadSessionSettings settings;
            settings.ConsumerName("user1").AppendTopics(shortTopic2Name).ReadOriginal({"dc1"});
            auto reader = CreateReader(*driver, settings, creds);

            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev);
            dynamic_cast<TTestCredentialsProviderFactory*>(creds.get())->SetToken(i == 0 ? "user_without_rights@" BUILTIN_ACL_DOMAIN : "invalid_ticket");

            ev->Confirm();

            Cerr << "=== Wait for consumer death (" << i << ")" << Endl;

            msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto closeEv = std::get_if<NYdb::NPersQueue::TSessionClosedEvent>(&*msg);

            UNIT_ASSERT(closeEv);
        }
*/
        Cerr << "==== Start second loop\n";
        server.AnnoyingClient->CreateTopic("rt3.dc1--account--test-topic123", 1);
        for (ui32 i = 0; i < 3; ++i){
            server.AnnoyingClient->GetClientInfo({topic2}, "user1", true);

            ReadInfoRequest request;
            ReadInfoResponse response;
            request.mutable_consumer()->set_path("user1");
            request.set_get_only_original(true);
            request.add_topics()->set_path(shortTopic2Name);
            grpc::ClientContext rcontext;
            rcontext.AddMetadata("x-ydb-database", "/Root");
            if (i == 0) {
                rcontext.AddMetadata("x-ydb-auth-ticket", "user_without_rights@" BUILTIN_ACL_DOMAIN);
            }
            if (i == 1) {
                rcontext.AddMetadata("x-ydb-auth-ticket", "invalid_ticket");
            }
            if (i == 2) {
                rcontext.AddMetadata("x-ydb-auth-ticket", "user3@" BUILTIN_ACL_DOMAIN);
            }
            auto status = StubP_->GetReadSessionsInfo(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            ReadInfoResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << "Response: " << response << "\n" << res << "\n";
            UNIT_ASSERT(response.operation().ready() == true);
            UNIT_ASSERT(response.operation().status() == (i < 2) ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(EventBatching) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        PrepareForGrpc(server);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateSyncExecutorWrapper();

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);
        auto reader = CreateReader(*driver, settings);

        for (ui32 i = 0; i < 2; ++i) {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
            UNIT_ASSERT(ev);

            ev->Confirm();
        }

        auto writeDataAndWaitForDecompressionTasks = [&](const TString &message,
                                                         const TString &sourceId,
                                                         ui32 partitionId,
                                                         size_t tasksCount) {
            //
            // write data
            //
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, sourceId, partitionId, "raw");
            writer->Write(message, 1);

            writer->Close(TDuration::Seconds(10));

            //
            // wait for decompression tasks
            //
            while (decompressor->GetFuncsCount() < tasksCount) {
                Sleep(TDuration::Seconds(1));
            }
        };

        //
        // stream #1: [0-, 2-]
        // stream #2: [1-, 3-]
        // session  : []
        //
        writeDataAndWaitForDecompressionTasks("111", "source_id_0", 1, 1); // 0
        writeDataAndWaitForDecompressionTasks("333", "source_id_1", 2, 2); // 1
        writeDataAndWaitForDecompressionTasks("222", "source_id_2", 1, 3); // 2
        writeDataAndWaitForDecompressionTasks("444", "source_id_3", 2, 4); // 3

        //
        // stream #1: [0+, 2+]
        // stream #2: [1+, 3+]
        // session  : [(#1: 1), (#2: 1), (#1, 1)]
        //
        decompressor->StartFuncs({0, 3, 1, 2});

        auto messages = reader->GetEvents(true);
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 3);

        {
            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&messages[0]);
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages().size(), 1);

            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages()[0].GetData(), "111");
        }

        {
            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&messages[1]);
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages().size(), 2);

            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages()[0].GetData(), "333");
            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages()[1].GetData(), "444");
        }

        {
            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&messages[2]);
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages().size(), 1);

            UNIT_ASSERT_VALUES_EQUAL(ev->GetMessages()[0].GetData(), "222");
        }

        //
        // stream #1: []
        // stream #2: []
        // session  : []
        //
        auto msg = reader->GetEvent(false);
        UNIT_ASSERT(!msg);
    }

    Y_UNIT_TEST(BalancerDisconnectWithFailedReleaseWrite) {
        using TStreamContext = NRpcService::TLocalRpcBiStreamingCtx<
            Ydb::Topic::StreamReadMessage::FromClient, Ydb::Topic::StreamReadMessage::FromServer>;

        class TFailReleaseStreamContext : public TStreamContext {
        public:
            TFailReleaseStreamContext(const TActorSystem* actorSystem, TActorId owner,
                                      TPromise<ui32> releaseAttemptsOnDestruction)
                : TStreamContext(actorSystem, owner, {.Database = "/Root"})
                , ReleaseAttemptsOnDestruction(std::move(releaseAttemptsOnDestruction))
            {}

            ~TFailReleaseStreamContext() override {
                ReleaseAttemptsOnDestruction.SetValue(ReleaseAttempts);
            }

            bool Write(Ydb::Topic::StreamReadMessage::FromServer&& message,
                       const grpc::WriteOptions& options) override {
                if (message.has_stop_partition_session_request()) {
                    ++ReleaseAttempts;
                    return false;
                }
                return TStreamContext::Write(std::move(message), options);
            }

        private:
            TPromise<ui32> ReleaseAttemptsOnDestruction;
            ui32 ReleaseAttempts = 0;
        };

        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        auto* runtime = server.CleverServer->GetRuntime();
        const auto edge = runtime->AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(10);
        auto destroyed = NewPromise<ui32>();

        runtime->Send(new IEventHandle(NGRpcProxy::V1::GetPQReadServiceActorID(), edge,
            new NGRpcService::TEvStreamTopicReadRequest(
                MakeIntrusive<TFailReleaseStreamContext>(runtime->GetActorSystem(0), edge, destroyed))));

        auto attached = runtime->GrabEdgeEvent<TStreamContext::TRpcEvents::TEvActorAttached>(edge, timeout);
        UNIT_ASSERT(attached);
        const auto session = attached->Get()->RpcActor;
        UNIT_ASSERT(runtime->GrabEdgeEvent<TStreamContext::TRpcEvents::TEvReadRequest>(edge, timeout));

        auto init = MakeHolder<TStreamContext::TEvReadFinished>();
        init->Success = true;
        init->Record.mutable_init_request()->set_consumer("shared/user");
        init->Record.mutable_init_request()->add_topics_read_settings()->set_path(TString(SHORT_TOPIC_NAME));
        runtime->Send(new IEventHandle(session, edge, init.Release()));

        auto acknowledgeWrite = [&] {
            auto result = MakeHolder<TStreamContext::TEvWriteFinished>();
            result->Success = true;
            runtime->Send(new IEventHandle(session, edge, result.Release()));
        };

        using TEvWriteRequest = TStreamContext::TRpcEvents::TEvWriteRequest;
        auto initResponse = runtime->GrabEdgeEvent<TEvWriteRequest>(edge, timeout);
        UNIT_ASSERT(initResponse);
        UNIT_ASSERT(initResponse->Get()->Message.has_init_response());
        acknowledgeWrite();

        auto assignment = runtime->GrabEdgeEvent<TEvWriteRequest>(edge, timeout);
        UNIT_ASSERT(assignment);
        UNIT_ASSERT(assignment->Get()->Message.has_start_partition_session_request());
        acknowledgeWrite();

        server.AnnoyingClient->RestartBalancerTablet(runtime, DEFAULT_TOPIC_NAME);

        // The stream context is destroyed with the session after the handler returns.
        auto result = destroyed.GetFuture();
        UNIT_ASSERT(result.Wait(timeout));
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue(), 1);
    }

    Y_UNIT_TEST(CheckKillBalancer) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateThreadPoolExecutorWrapper(2);

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);
        auto reader = CreateReader(*driver, settings);

        auto counters = reader->GetCounters();

        auto DumpCounters = [&](const char *message) {
            Cerr << "===== " << message << " =====" << Endl;
            Cerr << "MessagesInflight: " << counters->MessagesInflight->Val() << Endl;
            Cerr << "BytesInflightUncompressed: " << counters->BytesInflightUncompressed->Val() << Endl;
            Cerr << "BytesInflightCompressed: " << counters->BytesInflightCompressed->Val() << Endl;
            Cerr << "BytesInflightTotal: " << counters->BytesInflightTotal->Val() << Endl;
            Cerr << "============" << Endl;
        };

        DumpCounters("CreateReader");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);

        for (ui32 i = 0; i < 2; ++i) {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev);

            ev->Confirm();
        }


        for (ui32 i = 0; i < 10; ++i) {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << i);
            bool res = writer->Write("valuevaluevalue", 1);
            UNIT_ASSERT(res);
            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        DumpCounters("Write");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 10);

        ui32 createEv = 0, destroyEv = 0, dataEv = 0;
        std::vector<ui32> gotDestroy{0, 0};

        auto doRead = [&]() {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << "Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";


            if (std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&*msg)) {
                ++dataEv;
                return;
            }

            auto ev1 = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamClosedEvent>(&*msg);
            auto ev2 = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev1 || ev2);

            if (ev1) {
                ++destroyEv;
                UNIT_ASSERT(ev1->GetPartitionStream()->GetPartitionId() < 2);
                gotDestroy[ev1->GetPartitionStream()->GetPartitionId()]++;
            }
            if (ev2) {
                ev2->Confirm(ev2->GetEndOffset());
                ++createEv;
                UNIT_ASSERT(ev2->GetPartitionStream()->GetPartitionId() < 2);
                UNIT_ASSERT_VALUES_EQUAL(gotDestroy[ev2->GetPartitionStream()->GetPartitionId()], 1);

            }
        };

        decompressor->StartFuncs({0, 1, 2, 3, 4});

        DumpCounters("StartFuncs-1");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 10);

        for (ui32 i = 0; i < 5; ++i) {
            doRead();
        }

        UNIT_ASSERT_VALUES_EQUAL(dataEv, 5);

        DumpCounters("doRead(5)");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 5);

        Cerr << ">>>> Restart balancer" << Endl;
        server.AnnoyingClient->RestartBalancerTablet(server.CleverServer->GetRuntime(), DEFAULT_TOPIC_NAME);
        Cerr << ">>>> Balancer restarted" << Endl;

        Sleep(TDuration::Seconds(5));

        decompressor->StartFuncs({5, 6, 7, 8, 9});

        DumpCounters("StartFuncs-2");

        for (ui32 i = 0; i < 4; ++i) {
            doRead();
        }

        UNIT_ASSERT_VALUES_EQUAL(createEv, 2);
        UNIT_ASSERT_VALUES_EQUAL(destroyEv, 2);
        UNIT_ASSERT_VALUES_EQUAL(dataEv, 5);

        DumpCounters("doRead(4)");

        Sleep(TDuration::Seconds(5));

        auto msg = reader->GetEvent(false, 1);
        UNIT_ASSERT(!msg);

        UNIT_ASSERT(!reader->WaitEvent().Wait(TDuration::Seconds(1)));

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

        DumpCounters("End");
    }

    Y_UNIT_TEST(CheckDeleteTopic) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 2);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateThreadPoolExecutorWrapper(2);

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);
        auto reader = CreateReader(*driver, settings);

        auto counters = reader->GetCounters();

        auto DumpCounters = [&](const char *message) {
            Cerr << "===== " << message << " =====" << Endl;
            Cerr << "MessagesInflight: " << counters->MessagesInflight->Val() << Endl;
            Cerr << "BytesInflightUncompressed: " << counters->BytesInflightUncompressed->Val() << Endl;
            Cerr << "BytesInflightCompressed: " << counters->BytesInflightCompressed->Val() << Endl;
            Cerr << "BytesInflightTotal: " << counters->BytesInflightTotal->Val() << Endl;
            Cerr << "============" << Endl;
        };

        DumpCounters("CreateReader");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);

        for (ui32 i = 0; i < 2; ++i) {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev);

            ev->Confirm();
        }


        for (ui32 i = 0; i < 10; ++i) {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << i);
            bool res = writer->Write("valuevaluevalue", 1);
            UNIT_ASSERT(res);
            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        DumpCounters("Write");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 10);

        ui32 createEv = 0, destroyEv = 0, dataEv = 0;
        std::vector<ui32> gotDestroy{0, 0};

        auto doRead = [&]() {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << "Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";


            if (std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&*msg)) {
                ++dataEv;
                return;
            }

            auto ev1 = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamClosedEvent>(&*msg);
            auto ev2 = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);

            UNIT_ASSERT(ev1 || ev2);

            if (ev1) {
                ++destroyEv;
                UNIT_ASSERT(ev1->GetPartitionStream()->GetPartitionId() < 2);
                gotDestroy[ev1->GetPartitionStream()->GetPartitionId()]++;
            }
            if (ev2) {
                ev2->Confirm(ev2->GetEndOffset());
                ++createEv;
                UNIT_ASSERT(ev2->GetPartitionStream()->GetPartitionId() < 2);
                UNIT_ASSERT_VALUES_EQUAL(gotDestroy[ev2->GetPartitionStream()->GetPartitionId()], 1);

            }
        };

        decompressor->StartFuncs({0, 1, 2, 3, 4});

        DumpCounters("StartFuncs-1");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 10);

        for (ui32 i = 0; i < 5; ++i) {
            doRead();
        }

        UNIT_ASSERT_VALUES_EQUAL(dataEv, 5);

        DumpCounters("doRead(5)");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 5);

        Cerr << ">>>> Delete topic" << Endl;
        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);
        Cerr << ">>>> Topic deleted" << Endl;

        Sleep(TDuration::Seconds(5));

        doRead();
        doRead();

        //
        // there should be 2 TPartitionStreamClosedEvent events in the queue
        //
        UNIT_ASSERT_VALUES_EQUAL(createEv, 0);
        UNIT_ASSERT_VALUES_EQUAL(destroyEv, 2);
        UNIT_ASSERT_VALUES_EQUAL(dataEv, 5);

        UNIT_ASSERT_VALUES_EQUAL(decompressor->GetExecutedCount(), 5);

        decompressor->StartFuncs({5, 6, 7, 8, 9});

        DumpCounters("StartFuncs-2");

        while (decompressor->GetExecutedCount() < 10) {
            Sleep(TDuration::Seconds(1));
        }

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

        DumpCounters("End");
    }

    Y_UNIT_TEST(NoDecompressionMemoryLeaks) {

        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateThreadPoolExecutorWrapper(2);

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);
        settings.MaxMemoryUsageBytes(5_MB);
        settings.Decompress(true);

        auto reader = CreateReader(*driver, settings);

        //
        // there should be 1 TCreatePartitionStreamEvent events in the queue
        //
        {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << ">>>> message: " << NYdb::NPersQueue::DebugString(*msg) << Endl;

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
            UNIT_ASSERT(ev);

            ev->Confirm();
        }

        for (ui32 i = 0; i < 10; ++i) {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << i);

            std::string message(1_MB - 1_KB, 'x');

            bool res = writer->Write(message, 1);
            UNIT_ASSERT(res);

            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        decompressor->StartFuncs({0, 1, 2});
        Sleep(TDuration::Seconds(1));
    }

    enum WhenTheTopicIsDeletedMode {
        AFTER_WRITES,
        AFTER_START_TASKS,
        AFTER_DOREAD
    };

    void WhenTheTopicIsDeletedImpl(WhenTheTopicIsDeletedMode mode, i64 maxMemoryUsageSize, bool decompress, i64 decompressedSize, i64 compressedSize) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateThreadPoolExecutorWrapper(2);

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);
        settings.MaxMemoryUsageBytes(maxMemoryUsageSize);
        settings.Decompress(decompress);

        auto reader = CreateReader(*driver, settings);
        auto counters = reader->GetCounters();

        auto DumpCounters = [&](const char *message) {
            Cerr << "===== " << message << " =====" << Endl;
            Cerr << "MessagesInflight: " << counters->MessagesInflight->Val() << Endl;
            Cerr << "BytesInflightUncompressed: " << counters->BytesInflightUncompressed->Val() << Endl;
            Cerr << "BytesInflightCompressed: " << counters->BytesInflightCompressed->Val() << Endl;
            Cerr << "BytesInflightTotal: " << counters->BytesInflightTotal->Val() << Endl;
            Cerr << "============" << Endl;
        };

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);

        //
        // there should be 1 TCreatePartitionStreamEvent events in the queue
        //
        {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << ">>>> message: " << NYdb::NPersQueue::DebugString(*msg) << Endl;

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
            UNIT_ASSERT(ev);

            ev->Confirm();
        }

        for (ui32 i = 0; i < 2; ++i) {
            std::optional<TString> codec;
            if (!decompress) {
                codec = "raw";
            }

            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << i, {}, codec);

            std::string message(decompressedSize, 'x');

            bool res = writer->Write(message, 1);
            UNIT_ASSERT(res);

            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        Sleep(TDuration::Seconds(1));

        DumpCounters("write");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), compressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), compressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);

        if (mode == AFTER_WRITES) {
            Cerr << ">>>> Delete topic" << Endl;
            server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);
            Cerr << ">>>> Topic deleted" << Endl;

            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);
            UNIT_ASSERT(std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamClosedEvent>(&*msg));

            decompressor->RunAllTasks();
            Sleep(TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

            return;
        }

        ui32 dataEv = 0;

        auto doRead = [&]() {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            if (!std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&*msg)) {
                UNIT_FAIL("a TDataReceivedEvent event is expected");
            }

            ++dataEv;
        };

        decompressor->StartFuncs({0});
        Sleep(TDuration::Seconds(1));

        DumpCounters("task #0");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), compressedSize + decompressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), compressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), decompressedSize);

        if (mode == AFTER_START_TASKS) {
            Cerr << ">>>> Delete topic" << Endl;
            server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);
            Cerr << ">>>> Topic deleted" << Endl;

            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);
            UNIT_ASSERT(std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent>(&*msg));

            msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);
            UNIT_ASSERT(std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamClosedEvent>(&*msg));

            decompressor->RunAllTasks();
            Sleep(TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

            return;
        }

        doRead();
        Sleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(dataEv, 1);

        DumpCounters("read");

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), compressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), compressedSize);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);

        if (mode == AFTER_DOREAD) {
            Cerr << ">>>> Delete topic" << Endl;
            server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME);
            Cerr << ">>>> Topic deleted" << Endl;

            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);
            UNIT_ASSERT(std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamClosedEvent>(&*msg));

            decompressor->RunAllTasks();
            Sleep(TDuration::Seconds(1));

            UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

            return;
        }

        UNIT_FAIL("incorrect mode");
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedBeforeDataIsDecompressed_Compressed) {
        WhenTheTopicIsDeletedImpl(AFTER_WRITES, 1_MB + 1, true, 1_MB - 1_KB, 1050);
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedAfterDecompressingTheData_Compressed) {
        WhenTheTopicIsDeletedImpl(AFTER_START_TASKS, 1_MB + 1, true, 1_MB - 1_KB, 1050);
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedAfterReadingTheData_Compressed) {
        WhenTheTopicIsDeletedImpl(AFTER_DOREAD, 1_MB + 1, true, 1_MB - 1_KB, 1050);
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedBeforeDataIsDecompressed_Uncompressed) {
        WhenTheTopicIsDeletedImpl(AFTER_WRITES, 1_MB + 1, false, 1_MB - 1_KB, 1_MB - 1_KB);
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedAfterDecompressingTheData_Uncompressed) {
        WhenTheTopicIsDeletedImpl(AFTER_START_TASKS, 1_MB + 1, false, 1_MB - 1_KB, 1_MB - 1_KB);
    }

    Y_UNIT_TEST(WhenTheTopicIsDeletedAfterReadingTheData_Uncompressed) {
        WhenTheTopicIsDeletedImpl(AFTER_DOREAD, 1_MB + 1, false, 1_MB - 1_KB, 1_MB - 1_KB);
    }

    Y_UNIT_TEST(CheckDecompressionTasksWithoutSession) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        auto driver = server.AnnoyingClient->GetDriver();
        auto decompressor = CreateThreadPoolExecutorWrapper(2);

        NYdb::NPersQueue::TReadSessionSettings settings;
        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.DecompressionExecutor(decompressor);

        auto reader = CreateReader(*driver, settings);
        auto counters = reader->GetCounters();

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);

        {
            auto msg = reader->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
            UNIT_ASSERT(ev);

            ev->Confirm();
        }

        for (ui32 i = 0; i < 2; ++i) {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << i);

            bool res = writer->Write("abracadabra", 1);
            UNIT_ASSERT(res);

            res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 2);

        reader = nullptr;

        decompressor->RunAllTasks();
        Sleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 2);
    }

    Y_UNIT_TEST(TestWriteStat) {
        auto testWriteStat = [](const TString& originallyProvidedConsumerName,
                                const TString& consumerName,
                                const TString& consumerPath) {
            auto checkCounters = [](auto monPort, const TString& session,
                                    const std::set<std::string>& canonicalSensorNames,
                                    const TString& clientDc, const TString& originDc,
                                    const TString& client,
                                    const TString& consumerPath) {
                NJson::TJsonValue counters;

                if (clientDc.empty() && originDc.empty()) {
                    counters = GetClientCountersLegacy(monPort, "pqproxy", session, client, consumerPath);
                } else {
                    counters = GetCountersLegacy(monPort, "pqproxy", session, "account/topic1",
                                                 clientDc, originDc, client, consumerPath);
                }
                const auto sensors = counters["sensors"].GetArray();
                std::set<std::string> sensorNames;
                std::transform(sensors.begin(), sensors.end(),
                               std::inserter(sensorNames, sensorNames.begin()),
                               [](auto& el) {
                                   return el["labels"]["sensor"].GetString();
                               });
                auto equal = sensorNames == canonicalSensorNames;
                UNIT_ASSERT(equal);
            };

            auto checkUserAgentCounters = [](
                auto monPort,
                const TString& sensor,
                const TString& protocol,
                const TString& userAgent,
                const TString& topic,
                const TString& consumer
            ) {
                auto counters = SendQuery(monPort, "/counters/counters=pqproxy/subsystem=userAgents/json");
                const auto sensors = counters["sensors"].GetArray();
                for (const auto& s : sensors) {
                    const auto& labels = s["labels"];
                    if (labels["sensor"].GetString() != sensor) {
                        continue;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(labels["host"].GetString(), "");
                    UNIT_ASSERT_VALUES_EQUAL(labels["protocol"].GetString(), protocol);
                    if (!topic.empty()) {
                        UNIT_ASSERT_VALUES_EQUAL(labels["topic"].GetString(), topic);
                    } else if (!consumer.empty()) {
                        UNIT_ASSERT_VALUES_EQUAL(labels["consumer"].GetString(), consumer);
                    } else {
                        UNIT_FAIL("Neither topic nor consumer were provided");
                    }
                    UNIT_ASSERT_VALUES_EQUAL(labels["user_agent"].GetString(), "test-client/v0.1");
                    UNIT_ASSERT_VALUES_EQUAL(labels["user_agent"].GetString(), NGRpcProxy::V1::DropUserAgentSuffix(NGRpcProxy::V1::CleanupCounterValueString(userAgent)));
                }
            };

            auto settings = PQSettings(0, 1, "10");
            settings.PQConfig.MutableQuotingConfig()->SetEnableQuoting(true);

            NPersQueue::TTestServer server{settings, false};
            auto netDataUpdated = server.PrepareNetDataFile(FormNetData());
            UNIT_ASSERT(netDataUpdated);
            server.StartServer();

            const auto monPort = TPortManager().GetPort();
            auto Counters = server.CleverServer->GetGRpcServerRootCounters();
            NActors::TMon Monitoring({
                .Port = monPort,
                .Address = "localhost",
                .Threads = 3,
                .Title = "root",
                .Host = "localhost",
            });
            Monitoring.RegisterCountersPage("counters", "Counters", Counters);
            Monitoring.Start(server.CleverServer->GetRuntime()->SingleSys());

            server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::NET_CLASSIFIER });
            server.EnableLogs({ NKikimrServices::PERSQUEUE }, NActors::NLog::PRI_ERROR);

            auto sender = server.CleverServer->GetRuntime()->AllocateEdgeActor();

            GetClassifierUpdate(*server.CleverServer, sender); //wait for initializing

            server.AnnoyingClient->CreateTopic(
                "rt3.dc1--account--topic1",
                10,
                10000,
                10000,
                2000,
                "",
                200000000,
                { consumerName }
            );

            auto driver = server.AnnoyingClient->GetDriver();

            static constexpr auto userAgent = "test-client/v0.1 ' ?*'\"`| (some build info (codename); os 1.0)";

            auto writer = CreateWriter(
                *driver,
                NYdb::NPersQueue::TWriteSessionSettings()
                    .Path("account/topic1")
                    .MessageGroupId("base64:AAAAaaaa____----12")
                    .PartitionGroupId(0)
                    .Codec(NYdb::NPersQueue::ECodec::RAW)
                    .Header({{NYdb::YDB_APPLICATION_NAME, userAgent}}),
                nullptr
            );

            auto msg = writer->GetEvent(true);
            UNIT_ASSERT(msg); // ReadyToAcceptEvent

            auto ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
            UNIT_ASSERT(ev);

            TInstant st(TInstant::Now());
            for (ui32 i = 1; i <= 5; ++i) {
                writer->Write(std::move(ev->ContinuationToken), TString(2000, 'a'));
                msg = writer->GetEvent(true);
                UNIT_ASSERT(msg); // ReadyToAcceptEvent

                ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
                UNIT_ASSERT(ev);

                msg = writer->GetEvent(true);

                Cerr << DebugString(*msg) << "\n";

                auto ack = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TAcksEvent>(&*msg);
                UNIT_ASSERT(ack);
                if (i == 5) {
                    UNIT_ASSERT(TInstant::Now() - st > TDuration::Seconds(3));
                    UNIT_ASSERT(!ack->Acks.empty());
                    UNIT_ASSERT(ack->Acks.back().Stat);
                }
            }
            checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                          "writeSession",
                          {
                              "BytesWrittenOriginal",
                              "CompactedBytesWrittenOriginal",
                              "DiscardedBytes",
                              "DiscardedMessages",
                              "MessagesWrittenOriginal",
                              "UncompressedBytesWrittenOriginal"
                          },
                          "", "cluster", "", ""
                          );

            checkCounters(monPort,
                          "writeSession",
                          {
                              "BytesInflight",
                              "BytesInflightTotal",
                              "MessagesWrittenByCodec",
                              "Errors",
                              "SessionsActive",
                              "SessionsCreated",
                              // "WithoutAuth" - this counter just not present in this test
                          },
                          "", "cluster", "", ""
                          );

            checkUserAgentCounters(monPort, "BytesWrittenByUserAgent", "pqv1", userAgent, "account/topic1", "");

            {
                NYdb::NPersQueue::TReadSessionSettings settings;
                settings.ConsumerName(originallyProvidedConsumerName)
                    .AppendTopics(std::string{"account/topic1"})
                    .ReadOriginal({"dc1"})
                    .Header({{NYdb::YDB_APPLICATION_NAME, userAgent}});

                auto reader = CreateReader(*driver, settings);

                auto msg = GetNextMessageSkipAssignment(reader);
                UNIT_ASSERT(msg);

                Cerr << NYdb::NPersQueue::DebugString(*msg) << "\n";

                checkCounters(monPort,
                              "readSession",
                              {
                                  "Commits",
                                  "PartitionsErrors",
                                  "PartitionsInfly",
                                  "PartitionsLocked",
                                  "PartitionsReleased",
                                  "PartitionsToBeLocked",
                                  "PartitionsToBeReleased",
                                  "WaitsForData",
                              },
                              "", "cluster", "", ""
                              );

                checkCounters(monPort,
                              "readSession",
                              {
                                  "BytesInflight",
                                  "Errors",
                                  "PipeReconnects",
                                  "SessionsActive",
                                  "SessionsCreated",
                                  "PartsPerSession"
                              },
                              "", "", consumerName, consumerPath
                              );

                checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                              "readSession",
                              {
                                  "BytesReadFromDC"
                              },
                              "Vla", "", "", ""
                              );

                checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                              "readSession",
                              {
                                  "BytesRead",
                                  "MessagesRead"
                              },
                              "", "Dc1", "", ""
                              );

                checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                              "readSession",
                              {
                                  "BytesRead",
                                  "MessagesRead"
                              },
                              "", "cluster", "", ""
                              );

                checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                              "readSession",
                              {
                                  "BytesRead",
                                  "MessagesRead"
                              },
                              "", "cluster", "", ""
                              );

                checkCounters(server.CleverServer->GetRuntime()->GetMonPort(),
                              "readSession",
                              {
                                  "BytesRead",
                                  "MessagesRead"
                              },
                              "", "Dc1", consumerName, consumerPath
                              );

                checkUserAgentCounters(monPort, "BytesReadByUserAgent", "pqv1", userAgent, "", consumerPath);
            }
            Monitoring.Stop();
        };

        testWriteStat("some@random@consumer", "some@random@consumer", "some/random/consumer");
        testWriteStat("some@user", "some@user", "some/user");
        testWriteStat("shared@user", "shared@user", "shared/user");
        testWriteStat("shared/user", "user", "shared/user");
        testWriteStat("user", "user", "shared/user");
        testWriteStat("some@random/consumer", "some@random@consumer", "some/random/consumer");
        testWriteStat("/some/user", "some@user", "some/user");
    }


    Y_UNIT_TEST(TestWriteSessionsConflicts) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        TPQDataWriter writer("source", server);

        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY });

        TString topic = SHORT_TOPIC_NAME;
        TString sourceId = "123";


        auto driver = server.AnnoyingClient->GetDriver();

        auto writer1 = CreateWriter(*driver, topic, sourceId);

        auto msg = writer1->GetEvent(true);
        UNIT_ASSERT(msg); // ReadyToAcceptEvent

        Cerr << DebugString(*msg) << "\n";

        auto ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
        UNIT_ASSERT(ev);

        auto writer2 = CreateWriter(*driver, topic, sourceId);

        msg = writer2->GetEvent(true);
        UNIT_ASSERT(msg); // ReadyToAcceptEvent

        Cerr << DebugString(*msg) << "\n";

        ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
        UNIT_ASSERT(ev);

        // First session dies.
        UNIT_ASSERT(writer1->WaitEvent().Wait(TDuration::Seconds(10)));

        msg = writer1->GetEvent(true);
        UNIT_ASSERT(msg);

        Cerr << DebugString(*msg) << "\n";

        auto closeEv = std::get_if<NYdb::NPersQueue::TSessionClosedEvent>(&*msg);
        UNIT_ASSERT(closeEv);

        UNIT_ASSERT(!writer2->WaitEvent().Wait(TDuration::Seconds(1)));
    }

/*
    Y_UNIT_TEST(TestLockErrors) {
        return;  // Test is ignored. FIX: KIKIMR-7881

        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        auto pqLib = TPQLib::WithCerrLogger();

        {
            auto [producer, pcResult] = CreateProducer(pqLib, server.GrpcPort, SHORT_TOPIC_NAME, "123");
            for (ui32 i = 1; i <= 11; ++i) {
                auto f = producer->Write(i,  TString(10, 'a'));
                f.Wait();
            }
        }

        TConsumerSettings ss;
        ss.Consumer = "user";
        ss.Server = TServerSetting{"localhost", server.GrpcPort};
        ss.Topics.push_back({SHORT_TOPIC_NAME, {}});
        ss.MaxCount = 1;
        ss.Unpack = false;

        auto [consumer, ccResult] = CreateConsumer(pqLib, ss);
        auto msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        auto pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{0, 5, false});
        auto future = consumer->IsDead();
        future.Wait();
        Cerr << future.GetValue() << "\n";

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{12, 12, false});
        future = consumer->IsDead();
        future.Wait();
        Cerr << future.GetValue() << "\n";

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{6, 7, false});
        future = consumer->IsDead();
        future.Wait();
        Cerr << future.GetValue() << "\n";

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);
        auto assignId = msg.GetValue().Response.assigned().assign_id();
        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{5, 0, false});
        consumer->Commit({{assignId, 0}});
        while (true) {
            msg = consumer->GetNextMessage();
            msg.Wait();
            Cerr << msg.GetValue().Response << "\n";
            if (msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kCommitted) {
                UNIT_ASSERT(msg.GetValue().Response.committed().cookies_size() == 1);
                UNIT_ASSERT(msg.GetValue().Response.committed().cookies(0).assign_id() == assignId);
                UNIT_ASSERT(msg.GetValue().Response.committed().cookies(0).partition_cookie() == 0);
                break;
            }
        }

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 5);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{11, 11, false});
        Sleep(TDuration::Seconds(5));

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 11);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{1, 0, true});
        future = consumer->IsDead();
        future.Wait();
        Cerr << future.GetValue() << "\n";

        std::tie(consumer, ccResult) = CreateConsumer(pqLib, ss);
        msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);
        UNIT_ASSERT(msg.GetValue().Response.assigned().read_offset() == 11);
        UNIT_ASSERT(msg.GetValue().Response.assigned().end_offset() == 11);

        pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo{0, 0, false});
        future = consumer->IsDead();
        UNIT_ASSERT(!future.Wait(TDuration::Seconds(5)));
    }
*/

    Y_UNIT_TEST(TestBigMessage) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY });

        TPQDataWriter writer2("source", server);

        auto driver = server.AnnoyingClient->GetDriver();

        auto writer = CreateWriter(*driver, SHORT_TOPIC_NAME, "123", 0, "raw");

        auto msg = writer->GetEvent(true);
        UNIT_ASSERT(msg); // ReadyToAcceptEvent

        auto ev = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
        UNIT_ASSERT(ev);

        writer->Write(std::move(ev->ContinuationToken), TString(60_MB, 'a')); //TODO: Increase GRPC_ARG_MAX_SEND_MESSAGE_LENGTH
        {
            msg = writer->GetEvent(true);
            UNIT_ASSERT(msg); // ReadyToAcceptEvent
            auto ev2 = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
            UNIT_ASSERT(ev2);
        }
        {
            msg = writer->GetEvent(true);
            UNIT_ASSERT(msg); // ReadyToAcceptEvent
            auto ev2 = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TAcksEvent>(&*msg);
            UNIT_ASSERT(ev2);
        }
    }

/*
    void TestRereadsWhenDataIsEmptyImpl(bool withWait) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        TPQDataWriter writer("source", server);
        auto pqLib = TPQLib::WithCerrLogger();

        // Write nonempty data
        NKikimr::NPersQueueTests::TRequestWritePQ writeReq(DEFAULT_TOPIC_NAME, 0, "src", 4);

        auto write = [&](const TString& data, bool empty = false) {
            NKikimrPQClient::TDataChunk dataChunk;
            dataChunk.SetCreateTime(42);
            dataChunk.SetSeqNo(++writeReq.SeqNo);
            dataChunk.SetData(data);
            if (empty) {
                dataChunk.SetChunkType(NKikimrPQClient::TDataChunk::GROW); // this guarantees that data will be threated as empty
            }
            TString serialized;
            UNIT_ASSERT(dataChunk.SerializeToString(&serialized));
            server.AnnoyingClient->WriteToPQ(writeReq, serialized);
        };
        write("data1");
        write("data2", true);
        if (!withWait) {
            write("data3");
        }

        ui32 maxCount = 1;
        bool unpack = false;
        ui32 maxInflyRequests = 1;
        ui32 maxMemoryUsage = 1;
        auto [consumer, ccResult] = CreateConsumer(
                pqLib, server.GrpcPort, "user", {SHORT_TOPIC_NAME, {}},
                maxCount, unpack, {}, maxInflyRequests, maxMemoryUsage
        );
        UNIT_ASSERT_C(ccResult.Response.response_case() == MigrationStreamingReadServerMessage::kInitResponse, ccResult.Response);

        auto msg1 = GetNextMessageSkipAssignment(consumer).GetValueSync().Response;

        auto assertHasData = [](const MigrationStreamingReadServerMessage& msg, const TString& data) {
            const auto& d = msg.data_batch();
            UNIT_ASSERT_VALUES_EQUAL_C(d.partition_data_size(), 1, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(d.partition_data(0).batches_size(), 1, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(d.partition_data(0).batches(0).message_data_size(), 1, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(d.partition_data(0).batches(0).message_data(0).data(), data, msg);
        };
        UNIT_ASSERT_VALUES_EQUAL_C(msg1.data_batch().partition_data(0).cookie().partition_cookie(), 1, msg1);
        assertHasData(msg1, "data1");

        auto resp2Future = consumer->GetNextMessage();
        if (withWait) {
            // no data
            UNIT_ASSERT(!resp2Future.HasValue());
            UNIT_ASSERT(!resp2Future.HasException());

            // waits and data doesn't arrive
            Sleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT(!resp2Future.HasValue());
            UNIT_ASSERT(!resp2Future.HasException());

            // write data
            write("data3");
        }
        const auto& msg2 = resp2Future.GetValueSync().Response;
        UNIT_ASSERT_VALUES_EQUAL_C(msg2.data_batch().partition_data(0).cookie().partition_cookie(), 2, msg2);

        assertHasData(msg2, "data3");
    }

    Y_UNIT_TEST(TestRereadsWhenDataIsEmpty) {
        TestRereadsWhenDataIsEmptyImpl(false);
    }

    Y_UNIT_TEST(TestRereadsWhenDataIsEmptyWithWait) {
        TestRereadsWhenDataIsEmptyImpl(true);
    }


    Y_UNIT_TEST(TestLockAfterDrop) {
        NPersQueue::TTestServer server{false};
        server.GrpcServerOptions.SetMaxMessageSize(130_MB);
        server.StartServer();
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        server.WaitInit(SHORT_TOPIC_NAME);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        auto pqLib = TPQLib::WithCerrLogger();

        auto [producer, pcResult] = CreateProducer(pqLib, server.GrpcPort, SHORT_TOPIC_NAME, "123");
        auto f = producer->Write(1,  TString(1_KB, 'a'));
        f.Wait();

        ui32 maxCount = 1;
        bool unpack = false;
        auto [consumer, ccResult] = CreateConsumer(pqLib, server.GrpcPort, "user", {SHORT_TOPIC_NAME, {}}, maxCount, unpack);
        Cerr << ccResult.Response << "\n";

        auto msg = consumer->GetNextMessage();
        msg.Wait();
        UNIT_ASSERT_C(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned, msg.GetValue().Response);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.assigned().partition() == 0);

        server.CleverServer->GetRuntime()->ResetScheduledCount();
        server.AnnoyingClient->RestartPartitionTablets(server.CleverServer->GetRuntime(), DEFAULT_TOPIC_NAME);

        msg.GetValue().StartRead.SetValue({0,0,false});

        msg = consumer->GetNextMessage();
        UNIT_ASSERT(msg.Wait(TDuration::Seconds(10)));

        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kDataBatch);
    }


    Y_UNIT_TEST(TestMaxNewTopicModel) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->AlterUserAttributes("/", "Root", {{"__extra_path_symbols_allowed", "@"}});
        server.AnnoyingClient->CreateTopic("rt3.dc1--aaa@bbb@ccc--topic", 1);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        auto pqLib = TPQLib::WithCerrLogger();

        {
            auto [producer, pcResult] = CreateProducer(pqLib, server.GrpcPort, "aaa/bbb/ccc/topic", "123");
            UNIT_ASSERT_C(pcResult.Response.server_message_case() == StreamingWriteServerMessage::kInitResponse, pcResult.Response);
            for (ui32 i = 1; i <= 11; ++i) {
                auto f = producer->Write(i,  TString(10, 'a'));
                f.Wait();
                UNIT_ASSERT_C(f.GetValue().Response.server_message_case() == StreamingWriteServerMessage::kBatchWriteResponse, f.GetValue().Response);
            }
        }

        ui32 maxCount = 1;
        bool unpack = false;
        auto [consumer, ccResult] = CreateConsumer(pqLib, server.GrpcPort, "user", {"aaa/bbb/ccc/topic", {}}, maxCount, unpack);
        UNIT_ASSERT_C(ccResult.Response.response_case() == MigrationStreamingReadServerMessage::kInitResponse, ccResult.Response);

        auto msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
    }


    Y_UNIT_TEST(TestReleaseWithAssigns) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 3);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        auto pqLib = TPQLib::WithCerrLogger();

        TPQDataWriter writer("source", server);

        for (ui32 i = 1; i <= 3; ++i) {
            TString sourceId = "123" + ToString<int>(i);
            ui32 partitionGroup = i;
            auto [producer, pcResult] = CreateProducer(pqLib, server.GrpcPort, SHORT_TOPIC_NAME, sourceId, partitionGroup);

            UNIT_ASSERT(pcResult.Response.server_message_case() == StreamingWriteServerMessage::kInitResponse);
            auto f = producer->Write(i,  TString(10, 'a'));
            f.Wait();
        }

        TConsumerSettings ss;
        ss.Consumer = "user";
        ss.Server = TServerSetting{"localhost", server.GrpcPort};
        ss.Topics.push_back({SHORT_TOPIC_NAME, {}});
        ss.ReadMirroredPartitions = false;
        ss.MaxCount = 3;
        ss.Unpack = false;

        auto [consumer, ccResult] = CreateConsumer(pqLib, ss);
        Cerr << ccResult.Response << "\n";

        for (ui32 i = 1; i <= 3; ++i) {
            auto msg = consumer->GetNextMessage();
            msg.Wait();
            Cerr << msg.GetValue().Response << "\n";
            UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
            UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
            UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");
        }

        auto [consumer2, ccResult2] = CreateConsumer(pqLib, ss);
        Cerr << ccResult2.Response << "\n";

        auto msg = consumer->GetNextMessage();
        auto msg2 = consumer2->GetNextMessage();

        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kRelease);
        UNIT_ASSERT(msg.GetValue().Response.release().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.release().cluster() == "dc1");

        UNIT_ASSERT(!msg2.Wait(TDuration::Seconds(1)));

        msg.GetValue().Release.SetValue();

        msg2.Wait();
        Cerr << msg2.GetValue().Response << "\n";

        UNIT_ASSERT(msg2.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg2.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg2.GetValue().Response.assigned().cluster() == "dc1");
    }

    Y_UNIT_TEST(TestSilentRelease) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 3);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });
        auto pqLib = TPQLib::WithCerrLogger();

        TPQDataWriter writer("source", server);

        TVector<std::pair<ui64, ui64>> cookies;

        for (ui32 i = 1; i <= 3; ++i) {
            TString sourceId = "123" + ToString<int>(i);
            ui32 partitionGroup = i;

            auto [producer, pcResult] = CreateProducer(pqLib, server.GrpcPort, SHORT_TOPIC_NAME, sourceId, partitionGroup);
            Cerr << "===Response: " << pcResult.Response << Endl;
            UNIT_ASSERT(pcResult.Response.server_message_case() == StreamingWriteServerMessage::kInitResponse);
            auto f = producer->Write(i,  TString(10, 'a'));
            f.Wait();
        }

        TConsumerSettings ss;
        ss.Consumer = "user";
        ss.Server = TServerSetting{"localhost", server.GrpcPort};
        ss.Topics.push_back({SHORT_TOPIC_NAME, {}});
        ss.ReadMirroredPartitions = false;
        ss.MaxCount = 1;
        ss.Unpack = false;

        auto [consumer, ccResult] = CreateConsumer(pqLib, ss);
        Cerr << ccResult.Response << "\n";

        for (ui32 i = 1; i <= 3; ++i) {
            auto msg = GetNextMessageSkipAssignment(consumer);
            Cerr << msg.GetValueSync().Response << "\n";
            UNIT_ASSERT(msg.GetValueSync().Response.response_case() == MigrationStreamingReadServerMessage::kDataBatch);
            for (auto& p : msg.GetValue().Response.data_batch().partition_data()) {
                cookies.emplace_back(p.cookie().assign_id(), p.cookie().partition_cookie());
            }
        }

        auto [consumer2, ccResult2] = CreateConsumer(pqLib, ss);
        Cerr << ccResult2.Response << "\n";

        auto msg = consumer->GetNextMessage();
        auto msg2 = consumer2->GetNextMessage();
        UNIT_ASSERT(!msg2.Wait(TDuration::Seconds(1)));
        consumer->Commit(cookies);

        if (msg.GetValueSync().Release.Initialized()) {
            msg.GetValueSync().Release.SetValue();
        }

        msg2.Wait();
        Cerr << msg2.GetValue().Response << "\n";

        UNIT_ASSERT(msg2.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg2.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg2.GetValue().Response.assigned().cluster() == "dc1");
        UNIT_ASSERT(msg2.GetValue().Response.assigned().read_offset() == 1);
    }

*/

/*
    Y_UNIT_TEST(TestDoubleRelease) {
        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(
                DEFAULT_TOPIC_NAME, 1, 8000000, 86400, 50000000, "", 50000000, {"user1"}, {"user1", "user2"}
        );
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::TABLET_AGGREGATOR });
        auto pqLib = TPQLib::WithCerrLogger();
        TPQDataWriter writer("source", server);

        TConsumerSettings ss;
        ss.Consumer = "user";
        ss.Server = TServerSetting{"localhost", server.GrpcPort};
        ss.Topics.push_back({SHORT_TOPIC_NAME, {}});
        ss.ReadMirroredPartitions = false;
        ss.MaxCount = 3;
        ss.Unpack = false;

        auto [consumer, ccResult] = CreateConsumer(pqLib, ss);
        Cerr << ccResult.Response << "\n";

        auto msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kAssigned);
        UNIT_ASSERT(msg.GetValue().Response.assigned().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.assigned().cluster() == "dc1");

        msg = consumer->GetNextMessage();
        UNIT_ASSERT(!msg.Wait(TDuration::Seconds(1)));

        THolder<IConsumer> consumer2;
        do {
            std::tie(consumer2, ccResult) = CreateConsumer(pqLib, ss);
            Cerr << ccResult.Response << "\n";
        } while(!msg.Wait(TDuration::Seconds(1)));

        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kRelease);
        UNIT_ASSERT(msg.GetValue().Response.release().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.release().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.release().forceful_release() == false);

        msg = consumer->GetNextMessage();
        UNIT_ASSERT(!msg.Wait(TDuration::Seconds(1)));

        server.AnnoyingClient->RestartBalancerTablet(server.CleverServer->GetRuntime(), DEFAULT_TOPIC_NAME);
        UNIT_ASSERT(msg.Wait(TDuration::Seconds(1)));

        Cerr << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Response.response_case() == MigrationStreamingReadServerMessage::kRelease);
        UNIT_ASSERT(msg.GetValue().Response.release().topic().path() == SHORT_TOPIC_NAME);
        UNIT_ASSERT(msg.GetValue().Response.release().cluster() == "dc1");
        UNIT_ASSERT(msg.GetValue().Response.release().forceful_release() == true);

        THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response;
        TActorId edge = server.CleverServer->GetRuntime()->AllocateEdgeActor();

        do {

            auto actorId = NKikimr::CreateClusterLabeledCountersAggregatorActor(edge, TTabletTypes::PersQueue, 3, "rt3.*--*,user*!!/!!*!!/rt3.*--*", 0); // remove !!
            server.CleverServer->GetRuntime()->Register(actorId);
            response = server.CleverServer->GetRuntime()->
                            GrabEdgeEvent<TEvTabletCounters::TEvTabletLabeledCountersResponse>();

           Cerr << "FINAL RESPONSE :\n" << response->Record.DebugString() << Endl;
        } while (response->Record.LabeledCountersByGroupSize() == 0);

        Cerr << "MULITREQUEST\n";

        auto actorId = NKikimr::CreateClusterLabeledCountersAggregatorActor(edge, TTabletTypes::PersQueue, 3, "rt3.*--*,user*!!/!!*!!/rt3.*--*", 3); // remove !!
        server.CleverServer->GetRuntime()->Register(actorId);
        response = server.CleverServer->GetRuntime()->
                        GrabEdgeEvent<TEvTabletCounters::TEvTabletLabeledCountersResponse>();

        Cerr << "FINAL RESPONSE2 :\n" << response->Record.DebugString() << Endl;
        UNIT_ASSERT(response->Record.LabeledCountersByGroupSize());

    }

    Y_UNIT_TEST(TestUncompressedSize) {
        TRateLimiterTestSetup setup;

        setup.CreateTopic("account/topic");

        THolder<IProducer> producer = setup.StartProducer("account/topic", true);

        TString data = TString("12345") * 100;
        for (ui32 i = 0; i < 100; ++i) {
            producer->Write(data);
        }
        auto writeResult = producer->Write(data);
        const auto& writeResponse = writeResult.GetValueSync().Response;
        UNIT_ASSERT_EQUAL_C(Ydb::StatusIds::SUCCESS, writeResponse.status(), "Response: " << writeResponse);

        auto pqLib = TPQLib::WithCerrLogger();
        using namespace NPersQueue;
        auto [consumer, ccResult] = CreateConsumer(pqLib, setup.GetGrpcPort(), "shared/user", {"/account/topic" , {}}, 1000, false);
        Cerr << ccResult.Response << "\n";

        auto msg = consumer->GetNextMessage();
        msg.Wait();
        Cerr << "ASSIGN RESPONSE: " << msg.GetValue().Response << "\n";
        UNIT_ASSERT(msg.GetValue().Type == EMT_ASSIGNED);
        auto pp = msg.GetValue().StartRead;
        pp.SetValue(TAssignInfo());
        Cerr << "START READ\n";
        ui32 count = 0;
        do {
            msg = consumer->GetNextMessage();
            msg.Wait();
            Cerr << "GOT LAST MESSAGE: " << msg.GetValue().Response << "\n";
            for (auto& pd : msg.GetValue().Response.data_batch().partition_data()) {
                for (auto & b : pd.batches()) {
                    for (auto& md : b.message_data()) {
                        UNIT_ASSERT(md.uncompressed_size() == 500);
                        ++count;
                    }
                }
            }
            Cerr << count << "\n";
        } while (count < 100);
    }

    Y_UNIT_TEST(TestReadQuotasSimple) {
        TRateLimiterTestSetup setup(1000, 1000, true);

        const TString topicPath = "acc/topic1";
        const TString consumerPath = "acc2/reader1";
        setup.CreateTopic(topicPath);
        setup.CreateConsumer(consumerPath);

        THolder<IProducer> producer = setup.StartProducer(topicPath, true);

        auto pqLib = TPQLib::WithCerrLogger();

        auto [consumer, ccResult] = CreateConsumer(
                pqLib, setup.GetGrpcPort(), consumerPath, {topicPath , {}}, 1000, false
        );
        Cerr << ccResult.Response << "\n";

        {
            auto msg = consumer->GetNextMessage();
            msg.Wait();
            Cerr << "consumer assign response: " << msg.GetValue().Response << "\n";
            UNIT_ASSERT(msg.GetValue().Type == EMT_ASSIGNED);
            msg.GetValue().StartRead.SetValue(TAssignInfo());
        }

        TVector<NThreading::TFuture<Ydb::PersQueue::TProducerCommitResponse>> writeResults;
        TVector<NThreading::TFuture<Ydb::PersQueue::TConsumerMessage>> readResults;

        for (ui32 readBatches = 0; readBatches < 10; ++readBatches) {
            auto msg = consumer->GetNextMessage();
            while (!msg.HasValue()) {
                producer->Write(TString(std::string(10000, 'A')));
                Sleep(TDuration::MilliSeconds(10));
            }
            const auto& response = msg.GetValue().Response;
            Cerr << "next read response: " << response << "\n";

            for (auto& data : response.data_batch().partition_data()) {
                for (auto& batch : data.batches()) {
                    UNIT_ASSERT(batch.message_data_size() > 0);
                }
            }
        }
    }

    Y_UNIT_TEST(TestReadWithQuoterWithoutResources) {
        if (NSan::ASanIsOn()) {
            return;
        }
        TRateLimiterTestSetup setup(1000, 1000, true);

        const TString topicPath = "acc/topic1";
        const TString consumerPath = "acc2/reader1"; // don't create kesus resources
        setup.CreateTopic(topicPath);

        THolder<IProducer> producer = setup.StartProducer(topicPath, true);

        TPQLibSettings pqLibSettings({ .DefaultLogger = new TCerrLogger(DEBUG_LOG_LEVEL) });
        TPQLib PQLib(pqLibSettings);
        auto [consumer, ccResult] = CreateConsumer(PQLib, setup.GetGrpcPort(), consumerPath, {topicPath , {}}, 1000, false);
        Cerr << ccResult.Response << "\n";

        {
            auto msg = consumer->GetNextMessage();
            msg.Wait();
            Cerr << "consumer assign  response: " << msg.GetValue().Response << "\n";
            UNIT_ASSERT(msg.GetValue().Type == EMT_ASSIGNED);
            msg.GetValue().StartRead.SetValue(TAssignInfo());
        }

        TVector<NThreading::TFuture<Ydb::PersQueue::TProducerCommitResponse>> writeResults;
        TVector<NThreading::TFuture<Ydb::PersQueue::TConsumerMessage>> readResults;

        for (ui32 readBatches = 0; readBatches < 10; ++readBatches) {
            auto msg = consumer->GetNextMessage();
            while (!msg.HasValue()) {
                producer->Write(TString(std::string(10000, 'A')));
                Sleep(TDuration::MilliSeconds(10));
            }
            const auto& response = msg.GetValue().Response;
            Cerr << "next read response: " << response << "\n";

            for (auto& data : response.data_batch().partition_data()) {
                for (auto& batch : data.batches()) {
                    UNIT_ASSERT(batch.message_data_size() > 0);
                }
            }
        }
    }

    Y_UNIT_TEST(TestDeletionOfTopic) {
        if (NSan::ASanIsOn()) {
            return;
        }

        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        server.WaitInit(SHORT_TOPIC_NAME);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY });

        server.AnnoyingClient->DeleteTopic2(DEFAULT_TOPIC_NAME, NPersQueue::NErrorCode::OK, false);
        auto pqLib = TPQLib::WithCerrLogger();

        ui32 maxCount = 1;
        bool unpack = false;
        auto [consumer, ccResult] = CreateConsumer(pqLib, server.GrpcPort, "user", {SHORT_TOPIC_NAME, {}}, maxCount, unpack);
        Cerr << "Consumer create response: " << ccResult.Response << "\n";

        auto isDead = consumer->IsDead();
        isDead.Wait();
        Cerr << "Is dead future value: " << isDead.GetValue() << "\n";
        UNIT_ASSERT_EQUAL(ccResult.Response.Getissues(0).issue_code(), Ydb::PersQueue::ErrorCode::UNKNOWN_TOPIC);
    }
*/
    Y_UNIT_TEST(Codecs_InitWriteSession_DefaultTopicSupportedCodecsInInitResponse) {
        APITestSetup setup{TEST_CASE_NAME};
        grpc::ClientContext context;
        auto session = setup.GetPersQueueService()->StreamingWrite(&context);


        auto serverMessage = setup.InitSession(session);


        auto defaultSupportedCodecs = TVector<Ydb::PersQueue::V1::Codec>{ Ydb::PersQueue::V1::CODEC_RAW, Ydb::PersQueue::V1::CODEC_GZIP, Ydb::PersQueue::V1::CODEC_LZOP };
        auto topicSupportedCodecs = serverMessage.init_response().supported_codecs();
        UNIT_ASSERT_VALUES_EQUAL_C(defaultSupportedCodecs.size(), topicSupportedCodecs.size(), serverMessage.init_response());
        UNIT_ASSERT_C(Equal(defaultSupportedCodecs.begin(), defaultSupportedCodecs.end(), topicSupportedCodecs.begin()), serverMessage.init_response());
    }

    Y_UNIT_TEST(Codecs_WriteMessageWithDefaultCodecs_MessagesAreAcknowledged) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        StreamingWriteClientMessage clientMessage;
        auto* writeRequest = clientMessage.mutable_write_request();
        auto sequenceNumber = 1;
        const auto message = NUnitTest::RandomString(250_KB, std::rand());
        auto compress = [](TString data, i32 codecID) {
            Y_UNUSED(codecID);
            return TString(data);
        };
        TVector<char> defaultCodecs{0, 1, 2};
        for (const auto& codecID : defaultCodecs) {
            auto compressedMessage = compress(message, codecID);

            writeRequest->add_sequence_numbers(sequenceNumber++);
            writeRequest->add_message_sizes(message.size());
            writeRequest->add_created_at_ms(TInstant::Now().MilliSeconds());
            writeRequest->add_sent_at_ms(TInstant::Now().MilliSeconds());
            writeRequest->add_blocks_offsets(0);
            writeRequest->add_blocks_part_numbers(0);
            writeRequest->add_blocks_message_counts(1);
            writeRequest->add_blocks_uncompressed_sizes(message.size());
            writeRequest->add_blocks_headers(TString(1, codecID));
            writeRequest->add_blocks_data(compressedMessage);
        }
        auto session = setup.InitWriteSession();


        AssertSuccessfullStreamingOperation(session.first->Write(clientMessage), session.first, &clientMessage);


        StreamingWriteServerMessage serverMessage;
        log << TLOG_INFO << "Wait for write acknowledgement";
        AssertSuccessfullStreamingOperation(session.first->Read(&serverMessage), session.first);
        UNIT_ASSERT_C(serverMessage.server_message_case() == StreamingWriteServerMessage::kBatchWriteResponse, serverMessage);
        UNIT_ASSERT_VALUES_EQUAL_C(defaultCodecs.size(), serverMessage.batch_write_response().offsets_size(), serverMessage);
    }
    Y_UNIT_TEST(Codecs_WriteMessageWithNonDefaultCodecThatHasToBeConfiguredAdditionally_SessionClosedWithBadRequestError) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        StreamingWriteClientMessage clientMessage;
        auto* writeRequest = clientMessage.mutable_write_request();
        const auto message = NUnitTest::RandomString(250_KB, std::rand());
        const auto codecID = 3;
        writeRequest->add_sequence_numbers(1);
        writeRequest->add_message_sizes(message.size());
        writeRequest->add_created_at_ms(TInstant::Now().MilliSeconds());
        writeRequest->add_sent_at_ms(TInstant::Now().MilliSeconds());
        writeRequest->add_blocks_offsets(0);
        writeRequest->add_blocks_part_numbers(0);
        writeRequest->add_blocks_message_counts(1);
        writeRequest->add_blocks_uncompressed_sizes(message.size());
        writeRequest->add_blocks_headers(TString(1, codecID));
        writeRequest->add_blocks_data(message);
        auto session = setup.InitWriteSession();


        AssertSuccessfullStreamingOperation(session.first->Write(clientMessage), session.first, &clientMessage);

        log << TLOG_INFO << "Wait for session to die";
        AssertStreamingSessionDead(session.first, Ydb::StatusIds::BAD_REQUEST, Ydb::PersQueue::ErrorCode::BAD_REQUEST);
    }

    StreamingWriteClientMessage::InitRequest GenerateSessionSetupWithPreferredCluster(const TString preferredCluster) {
        StreamingWriteClientMessage::InitRequest sessionSetup;
        sessionSetup.set_preferred_cluster(preferredCluster);
        sessionSetup.set_message_group_id("test-message-group-id-" + preferredCluster);
        return sessionSetup;
    };

    Y_UNIT_TEST(PreferredCluster_TwoEnabledClustersAndWriteSessionsWithDifferentPreferredCluster_SessionWithMismatchedClusterDiesAndOthersAlive) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();

        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(0);

        auto sessionWithNoPreferredCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(TString()));
        auto sessionWithLocalPreffedCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetLocalCluster()));
        auto sessionWithRemotePrefferedCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetRemoteCluster()), true);

        grpc::ClientContext context;
        auto sessionWithNoInitialization = setup.GetPersQueueService()->StreamingWrite(&context);

        log << TLOG_INFO << "Wait for session with remote preferred cluster to die";
        AssertStreamingSessionDead(sessionWithRemotePrefferedCluster.Stream, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED, sessionWithRemotePrefferedCluster.FirstMessage);
        AssertStreamingSessionAlive(sessionWithNoPreferredCluster.first);
        AssertStreamingSessionAlive(sessionWithLocalPreffedCluster.first);

        setup.InitSession(sessionWithNoInitialization);
        AssertStreamingSessionAlive(sessionWithNoInitialization);
    }

    Y_UNIT_TEST(PreferredCluster_DisabledRemoteClusterAndWriteSessionsWithDifferentPreferredClusterAndLaterRemoteClusterEnabled_SessionWithMismatchedClusterDiesAfterPreferredClusterEnabledAndOtherSessionsAlive) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        log << TLOG_INFO << "Disable remote cluster " << setup.GetRemoteCluster().Quote();
        setup.GetFlatMsgBusPQClient().UpdateDC(setup.GetRemoteCluster(), false, false);
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(0);
        auto sessionWithNoPreferredCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(TString()));
        auto sessionWithLocalPreffedCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetLocalCluster()));
        auto sessionWithRemotePrefferedCluster = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetRemoteCluster()));
        AssertStreamingSessionAlive(sessionWithNoPreferredCluster.first);
        AssertStreamingSessionAlive(sessionWithLocalPreffedCluster.first);
        AssertStreamingSessionAlive(sessionWithRemotePrefferedCluster.first);

        log << TLOG_INFO << "Enable remote cluster " << setup.GetRemoteCluster().Quote();
        setup.GetFlatMsgBusPQClient().UpdateDC(setup.GetRemoteCluster(), false, true);

        log << TLOG_INFO << "Wait for session with remote preferred cluster to die";
        AssertStreamingSessionDead(sessionWithRemotePrefferedCluster.first, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED);
        AssertStreamingSessionAlive(sessionWithNoPreferredCluster.first);
        AssertStreamingSessionAlive(sessionWithLocalPreffedCluster.first);
    }

    Y_UNIT_TEST(PreferredCluster_EnabledRemotePreferredClusterAndCloseClientSessionWithEnabledRemotePreferredClusterDelaySec_SessionDiesOnlyAfterDelay) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(3);

        const auto edgeActorID = setup.GetServer().GetRuntime()->AllocateEdgeActor();

        setup.GetServer().GetRuntime()->Send(new IEventHandle(NPQ::NClusterTracker::MakeClusterTrackerID(), edgeActorID, new NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe));
        log << TLOG_INFO << "Wait for cluster tracker event";
        auto clustersUpdate = setup.GetServer().GetRuntime()->GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>();

        TInstant now = TInstant::Now();
        auto session = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetRemoteCluster()));

        AssertStreamingSessionDead(session.first, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED);
        UNIT_ASSERT(TInstant::Now() - now > TDuration::Seconds(3));
    }

    Y_UNIT_TEST(PreferredCluster_NonExistentPreferredCluster_SessionDiesOnlyAfterDelay) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(2);

        TInstant now(TInstant::Now());
        auto session = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster("non-existent-cluster"));
        AssertStreamingSessionAlive(session.first);

        AssertStreamingSessionDead(session.first, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED);
        UNIT_ASSERT(TInstant::Now() - now > TDuration::MilliSeconds(1999));
    }

    Y_UNIT_TEST(PreferredCluster_EnabledRemotePreferredClusterAndRemoteClusterEnabledDelaySec_SessionDiesOnlyAfterDelay) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(2);
        const auto edgeActorID = setup.GetServer().GetRuntime()->AllocateEdgeActor();

        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);

        TInstant now(TInstant::Now());
        auto session = setup.InitWriteSession(GenerateSessionSetupWithPreferredCluster(setup.GetRemoteCluster()));

        setup.GetServer().GetRuntime()->Send(new IEventHandle(NPQ::NClusterTracker::MakeClusterTrackerID(), edgeActorID, new NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe));
        log << TLOG_INFO << "Wait for cluster tracker event";
        auto clustersUpdate = setup.GetServer().GetRuntime()->GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>();
        AssertStreamingSessionAlive(session.first);

        AssertStreamingSessionDead(session.first, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED);

        UNIT_ASSERT(TInstant::Now() - now > TDuration::MilliSeconds(1999));
    }

    Y_UNIT_TEST(PreferredCluster_RemotePreferredClusterEnabledWhileSessionInitializing_SessionDiesOnlyAfterInitializationAndDelay) {
        APITestSetup setup{TEST_CASE_NAME};
        auto log = setup.GetLog();
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        setup.GetPQConfig().SetRemoteClusterEnabledDelaySec(0);
        setup.GetPQConfig().SetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec(2);
        const auto edgeActorID = setup.GetServer().GetRuntime()->AllocateEdgeActor();
        setup.GetFlatMsgBusPQClient().UpdateDC(setup.GetRemoteCluster(), false, false);

        grpc::ClientContext context;
        auto session = setup.GetPersQueueService()->StreamingWrite(&context);

        setup.GetFlatMsgBusPQClient().UpdateDC(setup.GetRemoteCluster(), false, true);

        setup.GetServer().GetRuntime()->Send(new IEventHandle(NPQ::NClusterTracker::MakeClusterTrackerID(), edgeActorID, new NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe));
        log << TLOG_INFO << "Wait for cluster tracker event";
        auto clustersUpdate = setup.GetServer().GetRuntime()->GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>();
        TInstant now(TInstant::Now());
        setup.InitSession(session, GenerateSessionSetupWithPreferredCluster(setup.GetRemoteCluster()));

        AssertStreamingSessionAlive(session);

        log << TLOG_INFO << "Set small delay and wait for initialized session with remote preferred cluster to die";
        AssertStreamingSessionDead(session, Ydb::StatusIds::ABORTED, Ydb::PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED);

        UNIT_ASSERT(TInstant::Now() - now > TDuration::MilliSeconds(1999));

    }

    Y_UNIT_TEST(SchemeOperationsTest) {
        NPersQueue::TTestServer server;
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR, NKikimrServices::PQ_SCHEMA});
        TString topic1 = "rt3.dc1--acc--topic1";
        TString topic3 = "rt3.dc1--acc--topic3";
        TString topic5 = "rt3.dc1--acc--topic5";
        TString topicWithMessageLimits = "rt3.dc1--acc--topic-with-message-limits";
        server.AnnoyingClient->CreateTopic(topic1, 1);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        server.AnnoyingClient->CreateConsumer("user");

        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> StubP_;
        std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> TopicStubP_;

        {
            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            StubP_ = Ydb::PersQueue::V1::PersQueueService::NewStub(Channel_);
            TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);
        }

        do {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);

            grpc::ClientContext rcontext;
            rcontext.AddMetadata("x-ydb-database", "/Root");
            rcontext.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_ACL_DOMAIN);

            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            if (response.operation().status() == Ydb::StatusIds::UNAVAILABLE) {
                Sleep(TDuration::Seconds(1));
                continue;
            }
            Cerr << response.operation() << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::UNAUTHORIZED);
            break;
        } while (true);

        {
            // local cluster
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);

            request.mutable_partitioning_settings()->set_min_active_partitions(2);
            request.mutable_retention_period()->set_seconds(TDuration::Days(1).Seconds());
            (*request.mutable_attributes())["_max_partition_storage_size"] = "1000";
            request.set_partition_write_speed_bytes_per_second(1000);
            request.set_partition_write_burst_bytes(1000);
            request.set_partition_write_speed_messages_per_second(100000);
            request.set_partition_write_burst_messages(50000);

            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_RAW);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_ZSTD);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM + 5);

            auto consumer = request.add_consumers();
            consumer->set_name("first-consumer");
            consumer->set_important(false);
            consumer->mutable_read_from()->set_seconds(11223344);
            (*consumer->mutable_attributes())["_version"] = "5000";
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
            server.AnnoyingClient->AddTopic(topic3);

        }

        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topicWithMessageLimits);

            request.mutable_partitioning_settings()->set_min_active_partitions(1);
            request.mutable_retention_period()->set_seconds(TDuration::Days(1).Seconds());
            request.set_partition_write_speed_bytes_per_second(1000);
            request.set_partition_write_burst_bytes(1000);
            request.set_partition_write_speed_messages_per_second(120);

            grpc::ClientContext rcontext;
            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
            server.AnnoyingClient->AddTopic(topicWithMessageLimits);

            Ydb::Topic::DescribeTopicRequest describeRequest;
            Ydb::Topic::DescribeTopicResponse describeResponse;
            describeRequest.set_path(TStringBuilder() << "/Root/PQ/" << topicWithMessageLimits);

            grpc::ClientContext describeContext;
            status = TopicStubP_->DescribeTopic(&describeContext, describeRequest, &describeResponse);
            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult describeResult;
            describeResponse.operation().result().UnpackTo(&describeResult);
            UNIT_ASSERT_VALUES_EQUAL(describeResponse.operation().status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(describeResult.partition_write_speed_messages_per_second(), 120);
            UNIT_ASSERT_VALUES_EQUAL(describeResult.partition_write_burst_messages(), 120);
        }


        auto driver = server.AnnoyingClient->GetDriver();

        auto client = NYdb::NScheme::TSchemeClient(*driver);
        auto lsRes = client.ListDirectory("/Root/PQ").GetValueSync();
        UNIT_ASSERT(lsRes.IsSuccess());
        for (auto& entry : lsRes.GetChildren()) {
            Cerr << "ENTRY: " << entry.Name << " type " << (int)entry.Type << "\n";
        }

        auto alter =[&TopicStubP_](const Ydb::Topic::AlterTopicRequest& request, Ydb::StatusIds::StatusCode statusCode, bool auth)
        {
            Ydb::Topic::AlterTopicResponse response;

            grpc::ClientContext rcontext;
            rcontext.AddMetadata("x-ydb-database", "/Root");
            if (auth)
                rcontext.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_ACL_DOMAIN);

            auto status = TopicStubP_->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::AlterTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), statusCode, response.operation().DebugString());
        };

        Ydb::Topic::AlterTopicRequest request;
        request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);

        request.mutable_set_retention_period()->set_seconds(TDuration::Days(2).Seconds());
        request.mutable_alter_partitioning_settings()->set_set_min_active_partitions(1);
        alter(request, Ydb::StatusIds::SCHEME_ERROR, true);
        alter(request, Ydb::StatusIds::BAD_REQUEST, false);
        request.mutable_alter_partitioning_settings()->set_set_min_active_partitions(3);
        request.set_set_retention_storage_mb(-2);
        alter(request, Ydb::StatusIds::BAD_REQUEST, false);
        request.set_set_retention_storage_mb(0);
        alter(request, Ydb::StatusIds::SUCCESS, false);
        auto rr = request.add_add_consumers();
        alter(request, Ydb::StatusIds::BAD_REQUEST, false);

        request.mutable_set_supported_codecs()->add_codecs(Ydb::Topic::CODEC_LZOP);
        request.mutable_set_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM + 5);

        request.set_set_partition_write_speed_bytes_per_second(123);
        request.set_set_partition_write_speed_messages_per_second(80000);
        request.set_set_partition_write_burst_messages(40000);
        (*request.mutable_alter_attributes())["_max_partition_storage_size"] = "234";
        rr->set_name("consumer");

        rr->mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_LZOP);
        rr->mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM + 5);

        rr->set_important(true);
        rr->mutable_read_from()->set_seconds(111);
        (*rr->mutable_attributes())["_version"] = "567";

        rr = request.add_add_consumers();
        rr->set_name("consumer2");
        rr->set_important(true);

        (*request.mutable_alter_attributes())["_allow_unauthenticated_read"] = "true";

        (*request.mutable_alter_attributes())["_partitions_per_tablet"] = "5";

        rr->mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_LZOP);

        alter(request, Ydb::StatusIds::BAD_REQUEST, false);

        rr->mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_CUSTOM + 5);

        alter(request, Ydb::StatusIds::SUCCESS, false);

        request = Ydb::Topic::AlterTopicRequest{};
        request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);
        alter(request, Ydb::StatusIds::SUCCESS, false);

        request.add_drop_consumers("consumer2");
        auto ac = request.add_alter_consumers();
        ac->set_name("first-consumer");
        ac->set_set_important(false);
        alter(request, Ydb::StatusIds::SUCCESS, false);

        alter(request, Ydb::StatusIds::NOT_FOUND, false);

        request.clear_drop_consumers();
        (*ac->mutable_alter_attributes())["_version"] = "";
        alter(request, Ydb::StatusIds::SUCCESS, false);

        TString topic4 = "rt3.dc1--acc--topic4";
        server.AnnoyingClient->CreateTopic(topic4, 3); //ensure creation
        auto res = server.AnnoyingClient->DescribeTopic({topic3});
        Cerr << res.DebugString();
        TString resultDescribe = R"___(TopicInfo {
  Topic: "rt3.dc1--acc--topic3"
  NumPartitions: 3
  Config {
    PartitionConfig {
      MaxCountInPartition: 2147483647
      MaxSizeInPartition: 234
      LifetimeSeconds: 172800
      SourceIdLifetimeSeconds: 1382400
      WriteSpeedInBytesPerSecond: 123
      BurstSize: 1000
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      ExplicitChannelProfiles {
        PoolKind: "test"
      }
      WriteSpeedInMessagesPerSecond: 80000
      BurstSizeInMessages: 40000
      SourceIdMaxCounts: 100000
    }
    Version: 6
    LocalDC: true
    RequireAuthWrite: true
    RequireAuthRead: false
    Producer: "acc"
    Topic: "topic3"
    DC: "dc1"
    FormatVersion: 0
    Codecs {
      Ids: 2
      Ids: 10004
      Codecs: "lzop"
      Codecs: "CUSTOM"
    }
    TopicPath: "/Root/PQ/rt3.dc1--acc--topic3"
    YdbDatabasePath: "/Root"
    Consumers {
      Name: "first-consumer"
      ReadFromTimestampsMs: 11223344000
      FormatVersion: 0
      Codec {
      }
      ServiceType: "data-streams"
      Version: 0
      Type: CONSUMER_TYPE_STREAMING
    }
    Consumers {
      Name: "consumer"
      ReadFromTimestampsMs: 111000
      FormatVersion: 0
      Codec {
        Ids: 2
        Ids: 10004
        Codecs: "lzop"
        Codecs: "CUSTOM"
      }
      ServiceType: "data-streams"
      Version: 567
      Important: true
      Type: CONSUMER_TYPE_STREAMING
    }
    ContentBasedDeduplication: false
  }
  ErrorCode: OK
}
)___";

        Cerr << ">>>>> " << res.DebugString() << Endl;

        UNIT_ASSERT_VALUES_EQUAL(res.DebugString(), resultDescribe);

        Cerr << "DESCRIBES:\n";
        {
            Ydb::Topic::DescribeTopicRequest request;
            Ydb::Topic::DescribeTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);
            grpc::ClientContext rcontext;
            rcontext.AddMetadata("x-ydb-database", "/Root");
            rcontext.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_ACL_DOMAIN);

            auto status = TopicStubP_->DescribeTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SCHEME_ERROR); // muts be Ydb::StatusIds::UNAUTHORIZED);
        }

        {
            Ydb::Topic::DescribeTopicRequest request;
            Ydb::Topic::DescribeTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--topic123");
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SCHEME_ERROR);
        }

        Ydb::Topic::DescribeTopicResult res1;

        {
            Ydb::Topic::DescribeTopicRequest request;
            Ydb::Topic::DescribeTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);

            Cerr << response.DebugString() << "\n" << res.DebugString() << "\n";

            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
            res1 = res;
        }

        request = Ydb::Topic::AlterTopicRequest{};
        request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);
        alter(request, Ydb::StatusIds::SUCCESS, false);

        {
            Ydb::Topic::DescribeTopicRequest request;
            Ydb::Topic::DescribeTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult descrRes;
            response.operation().result().UnpackTo(&descrRes);
            Cerr << response.DebugString() << "\n" << descrRes.DebugString() << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(descrRes.DebugString(), res1.DebugString());

            {
                NYdb::TDriverConfig driverCfg;
                driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
                std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
                auto topicClient = NYdb::NTopic::TTopicClient(*ydbDriver);

                auto res = topicClient.DescribeTopic("/Root/PQ/" + topic3);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());

                auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
                Cerr << res2 << "\n";

                UNIT_ASSERT_VALUES_EQUAL(descrRes.DebugString(), res2.DebugString());
                {
                    NYdb::NTopic::TCreateTopicSettings settings;
                    settings.PartitioningSettings(1,1)
                        .AppendSupportedCodecs((NYdb::NTopic::ECodec)10010)
                        .PartitionWriteSpeedBytesPerSecond(1024)
                        .AppendSupportedCodecs(NYdb::NTopic::ECodec::GZIP)
                        .AddAttribute("_partitions_per_tablet", "10")
                        .BeginAddConsumer("consumer").ReadFrom(TInstant::Seconds(112233))
                                                     .Important(true)
                                                     .AddAttribute("_version", "5")
                        .EndAddConsumer()
                        .AppendSupportedCodecs((NYdb::NTopic::ECodec)10011);

                    auto res = topicClient.CreateTopic("/Root/PQ/" + topic3 + "2", settings);
                    res.Wait();
                    Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                    UNIT_ASSERT(res.GetValue().IsSuccess());
                }

                {
                    NYdb::NTopic::TAlterTopicSettings settings;
                    settings.AlterPartitioningSettings(2,2)
                        .AppendSetSupportedCodecs((NYdb::NTopic::ECodec)10022)
                        .SetPartitionWriteSpeedBytesPerSecond(102400)
                        .SetRetentionPeriod(TDuration::Days(2))
                        .BeginAlterAttributes().Add("_partitions_per_tablet", "")
                                               .Drop("_abc_id")
                        .EndAlterAttributes()
                        .BeginAlterConsumer("consumer").SetReadFrom(TInstant::Seconds(1122))
                                                       .BeginAlterAttributes().Alter("_version", "5")
                                                       .EndAlterAttributes()
                        .EndAlterConsumer()
                        .AppendSetSupportedCodecs((NYdb::NTopic::ECodec)10020);

                    auto res = topicClient.AlterTopic("/Root/PQ/" + topic3 + "2", settings);
                    res.Wait();
                    Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                    UNIT_ASSERT(res.GetValue().IsSuccess());
                }

                res = topicClient.DescribeTopic("/Root/PQ/" + topic3 + "2");
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
                res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
                Cerr << "ANOTHER TOPIC: " << res2 << "\n";
                auto& description = res.GetValue().GetTopicDescription();
                UNIT_ASSERT_VALUES_EQUAL(description.GetTotalPartitionsCount(), 2);
                UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
                TVector<NYdb::NTopic::ECodec> codecs = {(NYdb::NTopic::ECodec)10022, (NYdb::NTopic::ECodec)10020};
                UNIT_ASSERT_VALUES_EQUAL(description.GetSupportedCodecs(), codecs);
                UNIT_ASSERT_VALUES_EQUAL(description.GetEffectivePermissions().size(), 0);
            }

        }

        {
            Ydb::Topic::DropTopicRequest request;
            Ydb::Topic::DropTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);
            grpc::ClientContext rcontext;
            auto status = TopicStubP_->DropTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DropTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.ShortDebugString());
            server.AnnoyingClient->RemoveTopic(topic3);
        }

        {
            Ydb::Topic::DropTopicRequest request;
            Ydb::Topic::DropTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic3);

            grpc::ClientContext rcontext;
            auto status = TopicStubP_->DropTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DropTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SCHEME_ERROR, response.ShortDebugString());
        }

        server.AnnoyingClient->CreateTopic("rt3.dc1--acc--topic5", 1); //ensure creation
        server.AnnoyingClient->DescribeTopic({topic3}, true);


        {
            NYdb::TDriverConfig driverCfg;
            driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
            std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
            auto pqClient = NYdb::NPersQueue::TPersQueueClient(*ydbDriver);

            auto res = pqClient.CreateTopic("/Root/PQ/rt3.dc1--acc2--topic2");
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
        }

        for (ui32 i = 0; i < 5; ++ i) {
            auto writer = CreateWriter(*driver, "acc/topic4", TStringBuilder() << "abacaba" << i);
            auto ev = writer->GetEvent(true);
            auto ct = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent>(&*ev);
            UNIT_ASSERT(ct);
            writer->Write(std::move(ct->ContinuationToken), "1234567890");
            UNIT_ASSERT(ev.has_value());
            while(true) {
                ev = writer->GetEvent(true);
                auto ack = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TAcksEvent>(&*ev);
                if (ack) {
                    break;
                }
            }
        }

        {
            NYdb::TDriverConfig driverCfg;
            driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
            std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
            auto topicClient = NYdb::NTopic::TTopicClient(*ydbDriver);

            auto res = topicClient.DescribeTopic("/Root/PQ/" + topic4, NYdb::NTopic::TDescribeTopicSettings{}.IncludeStats(true));
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());

            auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
            Cerr << res2 << "\n";
            UNIT_ASSERT(res.GetValue().GetTopicDescription().GetPartitions().size() == 3);
            UNIT_ASSERT(res.GetValue().GetTopicDescription().GetPartitions()[0].GetPartitionStats());
            UNIT_ASSERT(res.GetValue().GetTopicDescription().GetPartitions()[0].GetPartitionStats()->GetEndOffset() > 0);
        }

        {
            Ydb::Topic::DescribeTopicRequest request;
            Ydb::Topic::DescribeTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic4);
            request.set_include_stats(true);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);

            Cerr << response.DebugString() << "\n" << res.DebugString() << "\n";

            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res.topic_stats().store_size_bytes(), 0);
            UNIT_ASSERT_GE(res.partitions(0).partition_stats().partition_offsets().end(), 1);
        }

        auto reader1 = CreateReader(
                *driver,
                NYdb::NPersQueue::TReadSessionSettings()
                    .AppendTopics(
                        NYdb::NPersQueue::TTopicReadSettings("acc/topic4")
                    )
                    .ConsumerName("shared/user")
                    .ReadOnlyOriginal(true)
            );
        int numLocks = 3;
        while (numLocks > 0) {
            auto msg = reader1->GetEvent(true, 1);
            UNIT_ASSERT(msg);

            Cerr << "===Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";

            auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
            UNIT_ASSERT(ev);
            --numLocks;
        }

        auto reader2 = CreateReader(
                *driver,
                NYdb::NPersQueue::TReadSessionSettings()
                    .AppendTopics(
                        NYdb::NPersQueue::TTopicReadSettings("acc/topic4")
                    )
                    .ConsumerName("shared/user")
                    .ReadOnlyOriginal(true)
            );

        numLocks = 1;
        while (numLocks > 0) {
            {
                auto msg = reader1->GetEvent(true, 1);
                UNIT_ASSERT(msg);
                Cerr << "===Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";

                auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDestroyPartitionStreamEvent>(&*msg);
                UNIT_ASSERT(ev);
                ev->Confirm();
            }
            {
                auto msg = reader2->GetEvent(true, 1);
                UNIT_ASSERT(msg);

                Cerr << "===Got message: " << NYdb::NPersQueue::DebugString(*msg) << "\n";

                auto ev = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*msg);
                UNIT_ASSERT(ev);
            }
            --numLocks;
        }

        {
            Ydb::Topic::DescribeConsumerRequest request;
            Ydb::Topic::DescribeConsumerResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic4);
            request.set_consumer("user");
            request.set_include_stats(true);
            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeConsumer(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeConsumerResult res;
            response.operation().result().UnpackTo(&res);

            Cerr << "DESCRIBE CONSUMER RESULT:\n" << response << "\n" << res.DebugString() << "\n";

//            UNIT_ASSERT_GE(res.partitions(0).partition_stats().partition_offsets().end(), 1);
            //TODO: check here some stats from describe consumer
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(res.partitions_size(), 3);
            UNIT_ASSERT(res.partitions(0).partition_consumer_stats().read_session_id().size() > 0);
            UNIT_ASSERT(res.partitions(1).partition_consumer_stats().read_session_id().size() > 0);
            UNIT_ASSERT(res.partitions(2).partition_consumer_stats().read_session_id().size() > 0);

        }

        {
            Ydb::Topic::DescribeConsumerRequest request;
            Ydb::Topic::DescribeConsumerResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/" << topic4);
            request.set_consumer("not-consumer");
            request.set_include_stats(true);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->DescribeConsumer(&rcontext, request, &response);

            Cerr << response << "\n" << res << "\n";

            UNIT_ASSERT(status.ok());
            Ydb::Topic::DescribeConsumerResult res;
            response.operation().result().UnpackTo(&res);

            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SCHEME_ERROR);
        }
        {
            NYdb::TDriverConfig driverCfg;
            driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
            std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
            auto topicClient = NYdb::NTopic::TTopicClient(*ydbDriver);

            auto res = topicClient.DescribeConsumer("/Root/PQ/" + topic4, "user", NYdb::NTopic::TDescribeConsumerSettings{}.IncludeStats(true));
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());

            auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetConsumerDescription());
            Cerr << res2 << "\n";
            UNIT_ASSERT(res.GetValue().GetConsumerDescription().GetPartitions().size() == 3);
            UNIT_ASSERT(res.GetValue().GetConsumerDescription().GetPartitions()[0].GetPartitionStats());
            UNIT_ASSERT(res.GetValue().GetConsumerDescription().GetPartitions()[0].GetPartitionStats()->GetEndOffset() > 0);
            UNIT_ASSERT(res.GetValue().GetConsumerDescription().GetPartitions()[0].GetPartitionConsumerStats());
        }
    }

    Y_UNIT_TEST(SchemeOperationFirstClassCitizen) {
        TServerSettings settings = PQSettings(0);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });

        TString topic1 = "/Root/PQ/topic1";
        server.AnnoyingClient->CreateTopicNoLegacy(topic1, 1);
        {
            NYdb::TDriverConfig driverCfg;
            driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
            std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
            auto topicClient = NYdb::NTopic::TTopicClient(*ydbDriver);

            auto res = topicClient.DescribeTopic(topic1);
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());

            auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
            Cerr << res2 << "\n";
            {
                NYdb::NTopic::TAlterTopicSettings settings;
                settings.SetPartitionWriteSpeedBytesPerSecond(4_MB);
                settings.SetPartitionWriteBurstBytes(4_MB);

                auto res = topicClient.AlterTopic(topic1, settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
            }

            {
                auto res = topicClient.DescribeTopic(topic1);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
                UNIT_ASSERT_VALUES_EQUAL(res.GetValue().GetTopicDescription().GetPartitionWriteSpeedBytesPerSecond(), 4_MB);
                auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
                Cerr << res2 << "\n";
            }

            {
                NYdb::NTopic::TAlterTopicSettings settings;
                settings.SetPartitionWriteSpeedBytesPerSecond(8_MB);
                settings.SetPartitionWriteBurstBytes(8_MB);

                auto res = topicClient.AlterTopic(topic1, settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
            }

            {
                auto res = topicClient.DescribeTopic(topic1);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
                UNIT_ASSERT_VALUES_EQUAL(res.GetValue().GetTopicDescription().GetPartitionWriteSpeedBytesPerSecond(), 8_MB);
                auto res2 = NYdb::TProtoAccessor::GetProto(res.GetValue().GetTopicDescription());
                Cerr << res2 << "\n";
            }
        }
    }


    Y_UNIT_TEST(SchemeOperationsCheckPropValues) {
        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });

        server.AnnoyingClient->CreateTopic("rt3.dc1--acc--topic1", 1);
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);
        server.AnnoyingClient->CreateConsumer("user");

        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> StubP_;

        {
            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            StubP_ = Ydb::PersQueue::V1::PersQueueService::NewStub(Channel_);
        }

        {
            // zero value is forbidden for: partitions_count
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--topic1");
            auto props = request.mutable_settings();
            props->set_partitions_count(0);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());

            grpc::ClientContext rcontext;
            auto status = StubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        {
            // zero value is forbidden for: retention_period_ms
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--topic1");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(0);

            grpc::ClientContext rcontext;
            auto status = StubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        {
            // zero value is allowed for: partition_storage_size, max_partition_write_speed, max_partition_write_burst
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--topic1");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            props->set_max_partition_storage_size(0);
            props->set_max_partition_write_speed(0);
            props->set_max_partition_write_burst(0);

            grpc::ClientContext rcontext;
            auto status = StubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(ReadRuleServiceType) {
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.AddClientServiceType()->SetName("MyGreatType");
            settings.PQConfig.AddClientServiceType()->SetName("AnotherType");
            settings.PQConfig.AddClientServiceType()->SetName("SecondType");
        }
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_SCHEMA, NKikimrServices::BLACKBOX_VALIDATOR });

        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;

        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        struct TReadRuleParameters {
            TString ConsumerName;
            TString ServiceType;
             // "nothing" means "do not check"
            TMaybe<bool> Important = Nothing();
            TMaybe<TDuration> AvailabilityPeriod = Nothing();
        };
        auto checkDescribe = [&](const TConstArrayRef<TReadRuleParameters> readRules, std::source_location source = std::source_location::current()) {
            DescribeTopicRequest request;
            DescribeTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            grpc::ClientContext rcontext;

            auto status = pqStub->DescribeTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(res.settings().read_rules().size(), readRules.size());
            for (ui64 i = 0; i < readRules.size(); ++i) {
                const auto& rr = res.settings().read_rules(i);
                const auto& expected = readRules[i];
                UNIT_ASSERT_VALUES_EQUAL_C(rr.consumer_name(), expected.ConsumerName, LabeledOutput(i, expected.ConsumerName, source.file_name(), source.line()));
                UNIT_ASSERT_VALUES_EQUAL_C(rr.service_type(), expected.ServiceType, LabeledOutput(i, expected.ConsumerName, source.file_name(), source.line()));
                if (expected.AvailabilityPeriod.Defined()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(rr.availability_period().seconds(), expected.AvailabilityPeriod->Seconds(), LabeledOutput(i, expected.ConsumerName, source.file_name(), source.line()));
                }
                if (expected.Important.Defined()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(rr.important(), *expected.Important, LabeledOutput(i, expected.ConsumerName, source.file_name(), source.line()));
                }
            }
        };
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer2");
                rr->set_service_type("MyGreatType");
                rr->mutable_availability_period()->set_seconds(TDuration::Days(1).Seconds());
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        checkDescribe({
            {.ConsumerName = "acc/consumer1", .ServiceType = "data-streams", .Important = false, .AvailabilityPeriod = TDuration::Zero()},
            {.ConsumerName = "acc/consumer2", .ServiceType = "MyGreatType", .Important = false, .AvailabilityPeriod = TDuration::Days(1)},
        });
        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
                rr->set_important(true);
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer2");
                rr->set_service_type("AnotherType");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer3");
                rr->set_service_type("SecondType");
                rr->mutable_availability_period()->set_seconds(TDuration::Days(2).Seconds());
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().ShortDebugString());
        }
        checkDescribe({
            {.ConsumerName = "acc/consumer1", .ServiceType = "data-streams", .Important = true, .AvailabilityPeriod = TDuration::Zero()},
            {.ConsumerName = "acc/consumer2", .ServiceType = "AnotherType", .Important = false, .AvailabilityPeriod = TDuration::Zero()},
            {.ConsumerName = "acc/consumer3", .ServiceType = "SecondType", .Important = false, .AvailabilityPeriod = TDuration::Days(2)}
        });

        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
                rr->set_service_type("BadServiceType");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        checkDescribe({
            {.ConsumerName = "acc/consumer1", .ServiceType = "data-streams"},
            {.ConsumerName = "acc/consumer2", .ServiceType = "AnotherType"},
            {.ConsumerName = "acc/consumer3", .ServiceType = "SecondType"}
        });
    }


    Y_UNIT_TEST(ReadRuleServiceTypeLimit) {
        TServerSettings settings = PQSettings(0);
        {
            auto type = settings.PQConfig.AddClientServiceType();
            type->SetName("MyGreatType");
            type->SetMaxReadRulesCountPerTopic(3);
        }
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });

        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;

        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());

            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        auto checkDescribe = [&](const TVector<std::pair<TString, TString>>& readRules) {
            DescribeTopicRequest request;
            DescribeTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            grpc::ClientContext rcontext;

            auto status = pqStub->DescribeTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(res.settings().read_rules().size(), readRules.size());
            for (ui64 i = 0; i < readRules.size(); ++i) {
                const auto& rr = res.settings().read_rules(i);
                UNIT_ASSERT_EQUAL(rr.consumer_name(), readRules[i].first);
                UNIT_ASSERT_EQUAL(rr.service_type(), readRules[i].second);
            }
        };

        TVector<std::pair<TString, TString>> readRules;
        for (ui32 i = 0; i < 4; ++i) {
            AddReadRuleRequest request;
            AddReadRuleResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto rr = request.mutable_read_rule();
            rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
            rr->set_consumer_name(TStringBuilder() << "acc/new_user" << i);
            rr->set_service_type("MyGreatType");
            readRules.push_back({TStringBuilder() << "acc/new_user" << i, "MyGreatType"});

            grpc::ClientContext rcontext;
            auto status = pqStub->AddReadRule(&rcontext, request, &response);
            Cerr << response << "\n";
            if (i < 3) {
                UNIT_ASSERT(status.ok());
                checkDescribe(readRules);
            }
            if (i == 3) {
                UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
            }
        }
        {
            AddReadRuleRequest request;
            AddReadRuleResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto rr = request.mutable_read_rule();
            rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
            rr->set_consumer_name(TStringBuilder() << "acc/new_user0");
            rr->set_service_type("MyGreatType");

            grpc::ClientContext rcontext;
            auto status = pqStub->AddReadRule(&rcontext, request, &response);
            Cerr << response << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::ALREADY_EXISTS);
        }
        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            for(ui32 i = 0; i < 4; ++i) {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name(TStringBuilder() << "acc/new_user" << i);
                rr->set_service_type("MyGreatType");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
    }


    Y_UNIT_TEST(ReadRuleDisallowDefaultServiceType) {
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.AddClientServiceType()->SetName("MyGreatType");
            settings.PQConfig.AddClientServiceType()->SetName("AnotherType");
            settings.PQConfig.AddClientServiceType()->SetName("SecondType");
            settings.PQConfig.SetDisallowDefaultClientServiceType(true);
        }
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });

        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;

        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        auto checkDescribe = [&](const TVector<std::pair<TString, TString>>& readRules) {
            DescribeTopicRequest request;
            DescribeTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            grpc::ClientContext rcontext;

            auto status = pqStub->DescribeTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(res.settings().read_rules().size(), readRules.size());
            for (ui64 i = 0; i < readRules.size(); ++i) {
                const auto& rr = res.settings().read_rules(i);
                UNIT_ASSERT_EQUAL(rr.consumer_name(), readRules[i].first);
                UNIT_ASSERT_EQUAL(rr.service_type(), readRules[i].second);
            }
        };
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
                rr->set_service_type("MyGreatType");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        checkDescribe({{"acc/consumer1", "MyGreatType"}});
        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        checkDescribe({{"acc/consumer1", "MyGreatType"}});

        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer1");
                rr->set_service_type("AnotherType");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("acc/consumer2");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::BAD_REQUEST);
        }
        checkDescribe({{"acc/consumer1", "MyGreatType"}});
    }

    Y_UNIT_TEST(ReadRuleServiceTypeMigration) {
        // Describe fill for consumers without ServiceType is unit-tested in
        // TResolveConsumerServiceTypeTest. Here: default type + alter/add/remove via PQv1.
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.MutableDefaultClientServiceType()->SetName("default_type");
            settings.PQConfig.AddClientServiceType()->SetName("MyGreatType");
            settings.PQConfig.AddClientServiceType()->SetName("AnotherType");
            settings.PQConfig.AddClientServiceType()->SetName("SecondType");
        }
        NPersQueue::TTestServer server(settings);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });

        const ui32 topicsCount = 4;
        for (ui32 i = 1; i <= topicsCount; ++i) {
            TRequestCreatePQ createTopicRequest(TStringBuilder() << "rt3.dc1--topic_" << i, 1);
            createTopicRequest.ReadRules.clear();
            createTopicRequest.ReadRules.push_back("acc@user1");
            createTopicRequest.ReadRules.push_back("acc@user2");
            createTopicRequest.ReadRules.push_back("acc@user3");
            server.AnnoyingClient->CreateTopic(createTopicRequest);
        }

        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;
        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        auto doAlter = [&](const TString& topic, const TVector<std::pair<TString, TString>>& readRules) {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path(topic);
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            for (auto rrInfo : readRules) {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name(rrInfo.first);
                rr->set_service_type(rrInfo.second);
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        };


        auto checkDescribe = [&](const TString& topic, const TVector<std::pair<TString, TString>>& readRules) {
            Cerr << ">>>>> Check topic: " << topic << Endl;
            DescribeTopicRequest request;
            DescribeTopicResponse response;
            request.set_path(topic);
            grpc::ClientContext rcontext;

            auto status = pqStub->DescribeTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << ">>>>> Response: " << response << Endl;
            Cerr << ">>>>> Result:" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL(res.settings().read_rules().size(), readRules.size());
            for (ui64 i = 0; i < readRules.size(); ++i) {
                const auto& rr = res.settings().read_rules(i);
                UNIT_ASSERT_EQUAL(rr.consumer_name(), readRules[i].first);
                UNIT_ASSERT_EQUAL(rr.service_type(), readRules[i].second);
            }
        };
        checkDescribe(
            "/Root/PQ/rt3.dc1--topic_1",
            {
                {"acc/user1", "default_type"},
                {"acc/user2", "default_type"},
                {"acc/user3", "default_type"}
            }
        );
        {
            doAlter(
                "/Root/PQ/rt3.dc1--topic_2",
                {
                    {"acc/user1", ""},
                    {"acc/new_user", "MyGreatType"},
                    {"acc/user2", "default_type"},
                    {"acc/user3", "default_type"},
                    {"acc/user4", "AnotherType"}
                }
            );
            checkDescribe(
                "/Root/PQ/rt3.dc1--topic_2",
                {
                    {"acc/user1", "default_type"},
                    {"acc/new_user", "MyGreatType"},
                    {"acc/user2", "default_type"},
                    {"acc/user3", "default_type"},
                    {"acc/user4", "AnotherType"}
                }
            );
        }
        {
            AddReadRuleRequest request;
            AddReadRuleResponse response;
            request.set_path("/Root/PQ/rt3.dc1--topic_3");
            auto rr = request.mutable_read_rule();
            rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
            rr->set_consumer_name("acc/new_user");
            rr->set_service_type("MyGreatType");

            grpc::ClientContext rcontext;
            auto status = pqStub->AddReadRule(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            checkDescribe(
                "/Root/PQ/rt3.dc1--topic_3",
                {
                    {"acc/user1", "default_type"},
                    {"acc/user2", "default_type"},
                    {"acc/user3", "default_type"},
                    {"acc/new_user", "MyGreatType"}
                }
            );
        }

        {
            checkDescribe(
                "/Root/PQ/rt3.dc1--topic_4",
                {
                    {"acc/user1", "default_type"},
                    {"acc/user2", "default_type"},
                    {"acc/user3", "default_type"}
                }
            );

            RemoveReadRuleRequest request;
            RemoveReadRuleResponse response;
            request.set_path("/Root/PQ/rt3.dc1--topic_4");
            request.set_consumer_name("acc@user2");

            grpc::ClientContext rcontext;
            auto status = pqStub->RemoveReadRule(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            checkDescribe(
                "/Root/PQ/rt3.dc1--topic_4",
                {
                    {"acc/user1", "default_type"},
                    {"acc/user3", "default_type"}
                }
            );
        }
    }

    // Legacy "empty ServiceType in tablet config + DisallowDefault → describe INTERNAL_ERROR"
    // is covered by TResolveConsumerServiceTypeTest in ydb/core/ydb_convert/ut.
    // Create/alter with explicit types under DisallowDefault: ReadRuleDisallowDefaultServiceType.

    void TestReadRuleServiceTypePasswordImpl(bool forcePassword)
    {
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.SetDisallowDefaultClientServiceType(false);
            settings.PQConfig.SetForceClientServiceTypePasswordCheck(forcePassword);
            settings.PQConfig.MutableDefaultClientServiceType()->SetName("default_type");
            settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
            auto type = settings.PQConfig.AddClientServiceType();
            type->SetName("MyGreatType");
            TString passwordHash = MD5::Data("password");
            passwordHash.to_lower();
            type->AddPasswordHashes(passwordHash);
        }

        NPersQueue::TTestServer server(settings);

        {
            NYdb::TDriverConfig driverCfg;
            driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
            std::shared_ptr<NYdb::TDriver> ydbDriver(new NYdb::TDriver(driverCfg));
            auto topicClient = NYdb::NTopic::TTopicClient(*ydbDriver);

            {
                NYdb::NTopic::TCreateTopicSettings settings;

                NYdb::NTopic::TConsumerSettings<NYdb::NTopic::TCreateTopicSettings> consumerSettings(settings, "consumer");
                consumerSettings.AddAttribute("_service_type", "MyGreatType");
                if (!forcePassword)
                    consumerSettings.AddAttribute("_service_type_password", "aaa");

                settings.PartitioningSettings(1,1).AppendConsumers(consumerSettings);

                auto res = topicClient.CreateTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(!res.GetValue().IsSuccess());
            }
            {
                NYdb::NTopic::TCreateTopicSettings settings;
                settings.PartitioningSettings(1,1)
                    .BeginAddConsumer("consumer").AddAttribute("_service_type", "MyGreatType")
                                                 .AddAttribute("_service_type_password", "password")
                    .EndAddConsumer();
                auto res = topicClient.CreateTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
            }

            {
                NYdb::NTopic::TAlterTopicSettings settings;

                NYdb::NTopic::TAlterConsumerSettings consumerSettings(settings, "consumer");

                if (!forcePassword) {
                    consumerSettings.BeginAlterAttributes().Add("_service_type_password", "aaa");
                }

                settings
                    .BeginAddConsumer("consumer2")
                    .EndAddConsumer()
                    .AppendAlterConsumers(consumerSettings);
                auto res = topicClient.AlterTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(!res.GetValue().IsSuccess());
            }
            {
                NYdb::NTopic::TAlterTopicSettings settings;
                settings
                    .BeginAddConsumer("consumer2")
                    .EndAddConsumer()
                    .BeginAlterConsumer("consumer").BeginAlterAttributes().Alter("_service_type_password", "password")
                                                   .EndAlterAttributes()
                    .EndAlterConsumer();
                auto res = topicClient.AlterTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
            }

            {
                NYdb::NTopic::TAlterTopicSettings settings;
                settings.AppendDropConsumers("consumer");
                auto res = topicClient.AlterTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(res.GetValue().IsSuccess());
            }

            { // check that important consumer is forbidden
                NYdb::NTopic::TAlterTopicSettings settings;
                settings
                    .BeginAddConsumer("consumer2").Important(true)
                    .EndAddConsumer();
                auto res = topicClient.AlterTopic("/Root/PQ/ttt", settings);
                res.Wait();
                Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
                UNIT_ASSERT(!res.GetValue().IsSuccess());
            }
        }
    }
    Y_UNIT_TEST(TestReadRuleServiceTypePassword) {
        TestReadRuleServiceTypePasswordImpl(false);
        TestReadRuleServiceTypePasswordImpl(true);
    }

    Y_UNIT_TEST(MetricsLevel) {
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.AddClientServiceType()->SetName("MyGreatType");
            settings.PQConfig.AddClientServiceType()->SetName("AnotherType");
            settings.PQConfig.AddClientServiceType()->SetName("SecondType");
        }
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });
        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;
        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        auto checkDescribe = [&](const ui32 metricsLevel, std::source_location source = std::source_location::current()) {
            DescribeTopicRequest request;
            DescribeTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            grpc::ClientContext rcontext;

            auto status = pqStub->DescribeTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            DescribeTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            UNIT_ASSERT_VALUES_EQUAL_C(res.settings().metrics_level(), metricsLevel, LabeledOutput(metricsLevel, source.file_name(), source.line()));
        };
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            props->set_metrics_level(4);

            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        checkDescribe(4);
        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            props->set_metrics_level(3);

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            AlterTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        checkDescribe(3);
    }

    void CreateTopicWithMeteringMode(bool meteringEnabled) {
        TServerSettings serverSettings = PQSettings(0);
        serverSettings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        serverSettings.PQConfig.MutableBillingMeteringConfig()->SetEnabled(meteringEnabled);
        NPersQueue::TTestServer server(serverSettings);

        using namespace NYdb::NTopic;
        auto client = TTopicClient(server.GetDriver());

        for (const auto mode : {EMeteringMode::RequestUnits, EMeteringMode::ReservedCapacity}) {
            const TString path = TStringBuilder() << "/Root/PQ/Topic" << mode;

            auto res = client.CreateTopic(path, TCreateTopicSettings()
                .MeteringMode(mode)
            ).ExtractValueSync();

            if (!meteringEnabled) {
                UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
                continue;
            }

            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            auto desc = client.DescribeTopic(path).ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetMeteringMode(), mode);
        }
    }

    Y_UNIT_TEST(CreateTopicWithMeteringMode) {
        CreateTopicWithMeteringMode(false);
        CreateTopicWithMeteringMode(true);
    }

    void SetMeteringMode(bool meteringEnabled) {
        TServerSettings serverSettings = PQSettings(0);
        serverSettings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        serverSettings.PQConfig.MutableBillingMeteringConfig()->SetEnabled(meteringEnabled);
        NPersQueue::TTestServer server(serverSettings);

        using namespace NYdb::NTopic;
        auto client = TTopicClient(server.GetDriver());

        {
            auto res = client.CreateTopic("/Root/PQ/ttt").ExtractValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }

        for (const auto mode : {EMeteringMode::RequestUnits, EMeteringMode::ReservedCapacity}) {
            auto res = client.AlterTopic("/Root/PQ/ttt", TAlterTopicSettings()
                .SetMeteringMode(mode)
            ).ExtractValueSync();

            if (!meteringEnabled) {
                UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED);
                continue;
            }

            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            auto desc = client.DescribeTopic("/Root/PQ/ttt").ExtractValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetMeteringMode(), mode);
        }
    }

    Y_UNIT_TEST(SetMeteringMode) {
        SetMeteringMode(false);
        SetMeteringMode(true);
    }

    void DefaultMeteringMode(bool meteringEnabled) {
        TServerSettings serverSettings = PQSettings(0);
        serverSettings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        serverSettings.PQConfig.MutableBillingMeteringConfig()->SetEnabled(meteringEnabled);
        NPersQueue::TTestServer server(serverSettings);

        using namespace NYdb::NTopic;
        auto client = TTopicClient(server.GetDriver());

        auto res = client.CreateTopic("/Root/PQ/ttt").ExtractValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        auto desc = client.DescribeTopic("/Root/PQ/ttt").ExtractValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(desc.GetTopicDescription().GetMeteringMode(), (meteringEnabled
            ? EMeteringMode::RequestUnits
            : EMeteringMode::Unspecified));
    }

    Y_UNIT_TEST(DefaultMeteringMode) {
        DefaultMeteringMode(false);
        DefaultMeteringMode(true);
    }

    // Complete end-to-end test: write to a topic via the Topics API and observe the
    // resulting billing record (schema "ydb.serverless.requests.v1") produced by the
    // Kesus rate-accounting subsystem.
    //
    // Path exercised:
    //   TopicClient write session (StreamWrite, RLSWITCH(RuTopic))
    //     -> gRPC check actor selects ruRlTopicConfig, reads DB user-attributes
    //        serverless_rt_coordination_node_path + serverless_rt_topic_resource_ru
    //        and calls SetRlPath()
    //     -> write session (TRlHelpers) with MeteringMode == REQUEST_UNITS acquires RU
    //        against the coordination-node resource
    //     -> Kesus TRateAccounting (OnDemand.Enabled) emits a TBillRecord and sends
    //        TEvWriteMeteringJson to MakeMeteringServiceID()
    Y_UNIT_TEST(BillingRequestUnits) {
        // Use a metering file to capture billing records emitted by the Kesus
        // accounting actor. The TMeteringSink sends TEvWriteMeteringJson to the
        // named metering service actor (YDB_METER), which is only registered when
        // SetMeteringFilePath is configured.
        auto meteringFile = MakeHolder<TTempFileHandle>();

        TServerSettings serverSettings = PQSettings(0);
        serverSettings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        serverSettings.PQConfig.SetRoot("/" + serverSettings.DomainName);
        serverSettings.PQConfig.SetDatabase("/" + serverSettings.DomainName);
        serverSettings.PQConfig.MutableBillingMeteringConfig()->SetEnabled(true);
        serverSettings.PQConfig.MutableQuotingConfig()->SetQuotaWaitDurationMs(100);

        serverSettings.SetMeteringFilePath(meteringFile->Name());
        NPersQueue::TTestServer server(serverSettings);

        server.EnableLogs({
            NKikimrServices::PQ_WRITE_PROXY,
            NKikimrServices::QUOTER_SERVICE,
            NKikimrServices::QUOTER_PROXY,
            NKikimrServices::KESUS_PROXY,
            NKikimrServices::KESUS_PROXY_SERVICE,
            NKikimrServices::KESUS_TABLET,
            NKikimrServices::METERING_WRITER
        }, NActors::NLog::PRI_DEBUG);

        const TString coordinationNodePath = "/Root/RtCoordNode";
        const TString resourcePath = "write_quota";
        const TString topicPath = "billed-topic";
        const TString DEFAULT_CLOUD_ID = "somecloud";
        const TString DEFAULT_FOLDER_ID = "somefolder";

        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort)
                 .SetDatabase("/" + serverSettings.DomainName)
                 .SetAuthToken("root@builtin");
        NYdb::TDriver driver(driverCfg);
        // 1. Tell the database which coordination-node resource backs topic RU billing.
        //    The gRPC request-check actor reads these database user attributes and, for
        //    RuTopic-mode requests (StreamWrite), builds the rate-limiter path via
        //    MakeRlPath() using the "serverless_rt_coordination_node_path" and
        //    "serverless_rt_topic_resource_ru" keys. That RlPath propagates into the
        //    write session actor's TRlContext, enabling RU quota acquisition/metering.
        {
            TClient alterClient(server.ServerSettings);
            UNIT_ASSERT_VALUES_EQUAL(NMsgBusProxy::MSTATUS_OK,
                alterClient.AlterUserAttributes("/", "Root",
                    {
                        {"serverless_rt_coordination_node_path", coordinationNodePath},
                        {"serverless_rt_topic_resource_ru", resourcePath},
                        {"cloud_id", DEFAULT_CLOUD_ID},
                        {"database_id", "root"}
                    }));
            Sleep(TDuration::Seconds(5));
        }

        // 2. Create the coordination node and the metered resource with OnDemand billing.
        {
            NYdb::NCoordination::TClient coordinationClient(driver);
            auto res = coordinationClient.CreateNode(coordinationNodePath).ExtractValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }
        {
            using namespace NYdb::NRateLimiter;
            NYdb::NRateLimiter::TRateLimiterClient rateLimiterClient(driver);

            const TString metricFieldsJson = TStringBuilder()
                << R"({"version":"version",)"
                << R"("schema":"ydb.serverless.requests.v1",)"
                << R"("cloud_id":")" << DEFAULT_CLOUD_ID << R"(",)"
                << R"("folder_id":")" << DEFAULT_FOLDER_ID << R"(",)"
                << R"("resource_id":"/Root/)" << topicPath << R"(",)"
                << R"("source_id":"mysource"})";

            auto res = rateLimiterClient.CreateResource(coordinationNodePath, resourcePath,
                TCreateResourceSettings()
                    .MaxUnitsPerSecond(1000.0)
                    // OnDemand accounting bucket capacity is
                    //   OvershootCoefficient(default 1.1) * MaxUnitsPerSecond * PrefetchCoefficient.
                    // For a root resource PrefetchCoefficient is NOT defaulted (only inherited from a
                    // parent), so leaving it unset yields a zero-capacity OnDemand bucket and all the
                    // consumption is classified as "overshoot" (which we don't meter) instead of
                    // "ondemand" - no bill would ever be emitted. Set it explicitly (mirrors the
                    // tablet-level reference test TestQuoterAccountResourcesOnDemand).
                    .PrefetchCoefficient(300.0)
                    // Accounting/billing time grid (mapped into the Kesus TAccountingConfig):
                    //   ReportPeriod -> report_period_ms   (how often the quoter reports consumption)
                    //   MeterPeriod  -> AccountPeriodMs     (accounting granularity)
                    //   CollectPeriod-> collect_period_sec  (how far accounting lags wall clock)
                    //   OnDemand.BillingPeriod -> billing_period_sec (bill cell width)
                    // These MUST be small so that, within the test lifetime, accounting time
                    // advances past whole billing cells and flushes bills while the session is
                    // still reporting. The Kesus billing period is clamped to a minimum of 2s
                    // (TimeGridForPeriod), so BillingPeriod must be >= 2s to avoid a grid reset.
                    // Values mirror the reference tablet test TestQuoterAccountResourcesOnDemand.
                    .MeteringConfig(TMeteringConfig()
                        .Enabled(true)
                        .ReportPeriod(std::chrono::milliseconds(1000))
                        .MeterPeriod(std::chrono::milliseconds(1000))
                        .CollectPeriod(std::chrono::seconds(2))
                        .OnDemand(TMetric()
                            .Enabled(true)
                            .BillingPeriod(std::chrono::seconds(2))
                            .MetricFieldsJson(metricFieldsJson))
                        .Provisioned(TMetric()
                            .Enabled(true)
                            .BillingPeriod(std::chrono::seconds(2))
                            .MetricFieldsJson(metricFieldsJson))
                        .Overshoot(TMetric()
                            .Enabled(true)
                            .BillingPeriod(std::chrono::seconds(2))
                            .MetricFieldsJson(metricFieldsJson)))
            ).ExtractValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            Sleep(TDuration::Seconds(5));
        }

        // 3. Create a topic that meters in request units.
        {
            using namespace NYdb::NTopic;
            auto topicClient = TTopicClient(driver);
            auto res = topicClient.CreateTopic(topicPath, TCreateTopicSettings()
                .MeteringMode(EMeteringMode::RequestUnits)
                .BeginAddConsumer("reader").EndAddConsumer()
            ).ExtractValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }
        server.WaitInit(topicPath);

        // 4. Write data to consume request units (WRITE_BLOCK_SIZE == 4KB per RU).
        //    Spread the writes over many accounting/billing periods (with pauses between
        //    batches) so the Kesus OnDemand accounting history accumulates non-zero
        //    consumption across several complete billing periods.
        //
        //    IMPORTANT timing subtlety: the Kesus accounting lags real time by CollectPeriod
        //    (2s), and TBillingMetric::SendBill (rate_accounting.cpp) only flushes an
        //    accumulated 2s billing cell once accounting time advances into a *strictly
        //    later* cell. The resource stops ticking its accounting as soon as the write
        //    session disconnects, so the tail periods never flush. We therefore keep the
        //    session writing across enough billing periods that earlier cells are flushed
        //    *while the session is still active*.
        const ui32 numBatches = 4;
         using namespace NYdb::NTopic;
        auto topicClient = TTopicClient(driver);
        TWriteSessionSettings wSettings;
        wSettings.Path(topicPath);
        wSettings.ProducerId("srcId");
        wSettings.DirectWriteToPartition(false);
        wSettings.Codec(ECodec::RAW);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
        Sleep(TDuration::MilliSeconds(5000));
        for (ui32 batch = 0; batch < numBatches; ++batch) {
            TString payload = NUnitTest::RandomString(5_KB, std::rand());
            Sleep(TDuration::MilliSeconds(500));

            UNIT_ASSERT(writer->Write(payload));
        }
        Sleep(TDuration::Seconds(2));

        // 5. Read data back.
        //    Billing on the read path is driven by TReadSessionActor via NPQ::TRlHelpers:
        //    it acquires init quota (IsQuotaRequired) and per-response data quota
        //    (CalcRuConsumption + MaybeRequestQuota), which reports RU consumption to the
        //    same Kesus resource used for writes (serverless_rt_topic_resource_ru).
        //
        //    Same timing subtlety as writes: the read-consumption cells only flush once
        //    accounting time advances into a strictly later billing cell *while the resource
        //    is still active/reporting*. A tight read burst followed by an immediate session
        //    close would leave the read cells unaccounted. We therefore keep the read session
        //    open and pace the reads across several billing periods so earlier read cells are
        //    flushed while the session is still alive.

        TReadSessionSettings rSettings;
        rSettings.ConsumerName("reader").AppendTopics({topicPath});
        auto readSession = topicClient.CreateReadSession(rSettings);

        ui32 totalMessages = 0;
        Cerr << "Start reads" << Endl;
        while (totalMessages < numBatches) {
            auto ev = readSession->GetEvent(true);
            UNIT_ASSERT(ev.has_value());

            auto spsEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev);
            if (spsEv) {
                spsEv->Confirm();
                Cerr << "Got start stream event" << Endl;
                continue;
            }
            auto dataEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev);
            UNIT_ASSERT(dataEv);
            const auto& messages = dataEv->GetMessages();
            totalMessages += messages.size();
            Cerr << "Got data event with total " << messages.size() << " messages, current total messages: " << totalMessages << Endl;
        }

        Sleep(TDuration::Seconds(5));

        // 6. Read the metering file and find our billing record.
        //    The metering writer actor (registered via SetMeteringFilePath) writes each
        //    TEvWriteMeteringJson as a single JSON line to the file.
        if (meteringFile->IsOpen()) {
            meteringFile->Flush();
            meteringFile->Close();
        }
        auto input = TFileInput(TFile(meteringFile->Name(), RdOnly | OpenExisting));

        TString line;
        bool found = false;
        while (input.ReadLine(line)) {
            Cerr << "Metering file line: " << line << Endl;
            NJson::TJsonValue lineJson;
            if (!NJson::ReadJsonTree(line, &lineJson)) {
                continue;
            }
            auto& map = lineJson.GetMap();
            if (map.contains("schema") &&
                map.at("schema").GetString() == "ydb.serverless.requests.v1") {

                UNIT_ASSERT_C(!line.empty(), "No billing record with schema 'ydb.serverless.requests.v1' found in the metering file");
                Cerr << "Captured bill record: " << line << Endl;

                NJson::TJsonValue json;
                UNIT_ASSERT(NJson::ReadJsonTree(line, &json));

                UNIT_ASSERT_VALUES_EQUAL(json["schema"].GetString(), "ydb.serverless.requests.v1");
                UNIT_ASSERT_VALUES_EQUAL(json["cloud_id"].GetString(), DEFAULT_CLOUD_ID);
                UNIT_ASSERT_VALUES_EQUAL(json["folder_id"].GetString(), DEFAULT_FOLDER_ID);
                UNIT_ASSERT_VALUES_EQUAL(json["resource_id"].GetString(), TString("/Root/") + topicPath);
                UNIT_ASSERT_VALUES_EQUAL(json["source_id"].GetString(), "mysource");
                UNIT_ASSERT_VALUES_EQUAL(json["usage"]["unit"].GetString(), "request_unit");
                UNIT_ASSERT_C(json["usage"]["quantity"].GetInteger() > 0,
                    "Expected a positive billed quantity, got: " << line);
                found = true;
            }
        }
        UNIT_ASSERT_C(found, "No billing record with schema 'ydb.serverless.requests.v1' found in the metering file");

        writer->Close(TDuration::Seconds(30));
    }

    Y_UNIT_TEST(ConsumerAdvancedMonitoringSettings) {
        TServerSettings settings = PQSettings(0);
        {
            settings.PQConfig.AddClientServiceType()->SetName("MyGreatType");
            settings.PQConfig.AddClientServiceType()->SetName("AnotherType");
            settings.PQConfig.AddClientServiceType()->SetName("SecondType");
        }
        NPersQueue::TTestServer server(settings);
        server.EnableLogs({ NKikimrServices::PERSQUEUE });
        std::unique_ptr<Ydb::PersQueue::V1::PersQueueService::Stub> pqStub;
        {
            std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);
        }
        {
            CreateTopicRequest request;
            CreateTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto& attributes = *props->mutable_attributes();
                NJson::TJsonMap consumers;
                consumers["consumer2"]["metrics_level"] = 2;
                consumers["consumer2"]["monitoring_project_id"] = "project2";
                consumers["consumer3"]["metrics_level"] = 3;
                consumers["consumer3"]["monitoring_project_id"] = "project3";
                attributes["_advanced_monitoring"] = WriteJson(consumers, false, false, true);
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer1");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer2");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer3");
            }
            grpc::ClientContext rcontext;
            auto status = pqStub->CreateTopic(&rcontext, request, &response);
            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        {
            auto res = server.AnnoyingClient->DescribeTopic({"rt3.dc1--acc--some-topic"});
            Cerr << res.DebugString();
            for (const auto& consumer : res.GetTopicInfo().at(0).GetConfig().GetConsumers()) {
                if (consumer.GetName() == "consumer1") {
                    UNIT_ASSERT(!consumer.HasMetricsLevel());
                    UNIT_ASSERT(!consumer.HasMonitoringProjectId());
                } else if (consumer.GetName() == "consumer2") {
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMetricsLevel(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMonitoringProjectId(), "project2");
                } else if (consumer.GetName() == "consumer3") {
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMetricsLevel(), 3);
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMonitoringProjectId(), "project3");
                } else {
                    UNIT_FAIL("Unknown consumer " << consumer.GetName());
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(res.GetTopicInfo().at(0).GetConfig().ConsumersSize(), 3);
        }
        // remove consumer2 from adv settings
        {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto& attributes = *props->mutable_attributes();
                NJson::TJsonMap consumers;
                consumers["consumer3"]["metrics_level"] = 2;
                consumers["consumer3"]["monitoring_project_id"] = "new-project3";
                attributes["_advanced_monitoring"] = WriteJson(consumers, false, false, true);
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer1");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer2");
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer3");
            }
            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);
        }
        {
            auto res = server.AnnoyingClient->DescribeTopic({"rt3.dc1--acc--some-topic"});
            Cerr << res.DebugString();
            for (const auto& consumer : res.GetTopicInfo().at(0).GetConfig().GetConsumers()) {
                if (consumer.GetName() == "consumer1" || consumer.GetName() == "consumer2") {
                    UNIT_ASSERT(!consumer.HasMetricsLevel());
                    UNIT_ASSERT(!consumer.HasMonitoringProjectId());

                } else if (consumer.GetName() == "consumer3") {
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMetricsLevel(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(consumer.GetMonitoringProjectId(), "new-project3");
                } else {
                    UNIT_FAIL("Unknown consumer " << consumer.GetName());
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(res.GetTopicInfo().at(0).GetConfig().ConsumersSize(), 3);
        }

        struct TSubcase {
            TStringBuf Json;
            TStringBuf ErrorMessage;
        };
        const TSubcase invalidSubcases[]{
            {R"-({"consumer4":{}})-", "unknown consumer"},
            {R"-("json")-", "not a map"},
            {R"-()-", "not a valid json"},
            {R"-(json)-", "not a valid json"},
            {R"-({"consumer3":{"metrics_level":"foo","monitoring_project_id":"bar"}})-", "non-integer"},
            {R"-({"consumer3":{"metrics_level":3,"monitoring_project_id":null}})-", "non-string"},
        };
        for (const auto& subcase : invalidSubcases) {
            AlterTopicRequest request;
            AlterTopicResponse response;
            request.set_path("/Root/PQ/rt3.dc1--acc--some-topic");
            auto props = request.mutable_settings();
            props->set_partitions_count(1);
            props->set_supported_format(Ydb::PersQueue::V1::TopicSettings::FORMAT_BASE);
            props->set_retention_period_ms(TDuration::Days(1).MilliSeconds());
            {
                auto& attributes = *props->mutable_attributes();
                attributes["_advanced_monitoring"] = subcase.Json;
            }
            {
                auto rr = props->add_read_rules();
                rr->set_supported_format(Ydb::PersQueue::V1::TopicSettings::Format(1));
                rr->set_consumer_name("consumer1");
            }

            grpc::ClientContext rcontext;
            auto status = pqStub->AlterTopic(&rcontext, request, &response);

            UNIT_ASSERT_C(status.ok(), subcase.Json);
            CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::BAD_REQUEST, subcase.Json);
            UNIT_ASSERT_STRING_CONTAINS_C(response.operation().issues(0).message(), subcase.ErrorMessage, subcase.Json);
        }
    }

    Y_UNIT_TEST(TClusterTrackerTest) {
        APITestSetup setup{TEST_CASE_NAME};
        setup.GetPQConfig().SetClustersUpdateTimeoutSec(0);
        THashMap<TString, TPQTestClusterInfo> clusters = DEFAULT_CLUSTERS_LIST;

        auto runtime = setup.GetServer().GetRuntime();
        setup.GetFlatMsgBusPQClient().CheckClustersList(runtime, false, clusters);

        UNIT_ASSERT_EQUAL(clusters.count("dc1"), 1);
        UNIT_ASSERT_EQUAL(clusters.count("dc2"), 1);
        clusters["dc1"].Weight = 666;
        clusters["dc2"].Balancer = "newbalancer.net";
        setup.GetFlatMsgBusPQClient().InitDCs(clusters);
        setup.GetFlatMsgBusPQClient().CheckClustersList(runtime, true, clusters);
    }

    Y_UNIT_TEST(TestReadPartitionByGroupId) {
        NPersQueue::TTestServer server;

        ui32 partitionsCount = 100;
        TString topic = "topic1";
        TString topicFullName = "rt3.dc1--" + topic;

        server.AnnoyingClient->CreateTopic(topicFullName, partitionsCount);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY});

        auto driver = server.AnnoyingClient->GetDriver();

        for (ui32 partition = 30; partition < partitionsCount; ++partition) {
            auto reader = CreateReader(
                *driver,
                NYdb::NPersQueue::TReadSessionSettings()
                    .AppendTopics(
                        NYdb::NPersQueue::TTopicReadSettings(topic)
                            .AppendPartitionGroupIds(partition + 1)
                    )
                    .ConsumerName("shared/user")
                    .ReadOnlyOriginal(true)
            );

            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader->GetEvent(true, 1);
            auto createStream = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*event);
            UNIT_ASSERT(createStream);
            TString stepDescription = TStringBuilder() << "create stream for partition=" << partition
                << " : " << createStream->DebugString();
            Cerr << stepDescription << Endl;
            UNIT_ASSERT_EQUAL_C(
                partition,
                createStream->GetPartitionStream()->GetPartitionId(),
                stepDescription

            );
        }
    }

    Y_UNIT_TEST(SrcIdCompatibility) {
        NPersQueue::TTestServer server{};
        auto runTest = [&] (
                const TString& topicToAdd, const TString& topicForHash, const TString& topicName,
                const TString& srcId, ui32 partId, ui64 accessTime = 0
        ) {
            TStringBuilder query;
            auto encoded = NPQ::NSourceIdEncoding::EncodeSrcId(
                    topicForHash, srcId,
                    NPQ::ESourceIdTableGeneration::SrcIdMeta2
            );
            Cerr << "===save partition with time: " << accessTime << Endl;

            if (accessTime == 0) {
                accessTime = TInstant::Now().MilliSeconds();
            }
            if (!topicToAdd.empty()) { // Empty means don't add anything
                query <<
                      "--!syntax_v1\n"
                      "UPSERT INTO `/Root/PQ/SourceIdMeta2` (Hash, Topic, SourceId, CreateTime, AccessTime, Partition) VALUES ("
                      << encoded.Hash << ", \"" << topicToAdd << "\", \"" << encoded.EscapedSourceId << "\", "
                      << TInstant::Now().MilliSeconds() << ", " << accessTime << ", " << partId << "); ";
                Cerr << "Run query:\n" << query << Endl;
                auto scResult = server.AnnoyingClient->RunYqlDataQuery(query);
                //UNIT_ASSERT(scResult.Defined());
            }

            auto driver = server.AnnoyingClient->GetDriver();
            auto writer = CreateWriter(*driver, topicName, srcId);
            auto ev = writer->GetEvent(true);
            auto ct = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TReadyToAcceptEvent >(&*ev);
            UNIT_ASSERT(ct);
            writer->Write(std::move(ct->ContinuationToken), "1234567890");
            UNIT_ASSERT(ev.has_value());
            while(true) {
                ev = writer->GetEvent(true);
                auto ack = std::get_if<NYdb::NPersQueue::TWriteSessionEvent::TAcksEvent>(&*ev);
                if (ack) {
                    UNIT_ASSERT_VALUES_EQUAL(ack->Acks[0].Details->PartitionId, partId);
                    break;
                }

            }
        };

        TString legacyName = "rt3.dc1--account--topic100";
        TString shortLegacyName = "account--topic100";
        TString fullPath = "/Root/PQ/rt3.dc1--account--topic100";
        TString topicName = "account/topic100";
        TString srcId1 = "test-src-id-compat", srcId2 = "test-src-id-compat2";
        server.AnnoyingClient->CreateTopic(legacyName, 100);

        runTest(legacyName, shortLegacyName, topicName, srcId1, 5, 100);
        runTest(legacyName, shortLegacyName, topicName, srcId2, 6, 100);
        runTest("", "", topicName, srcId1, 5, 100);
        runTest("", "", topicName, srcId2, 6, 100);

        ui64 time = (TInstant::Now() + TDuration::Hours(4)).MilliSeconds();
        runTest(legacyName, shortLegacyName, topicName, srcId2, 7, time);
    }

    Y_UNIT_TEST(TestReadPartitionStatus) {
        NPersQueue::TTestServer server;

        TString topic = "topic1";
        TString topicFullName = "rt3.dc1--" + topic;

        server.AnnoyingClient->CreateTopic(topicFullName, 1);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY});

        auto driver = server.AnnoyingClient->GetDriver();

        auto reader = CreateReader(
            *driver,
            NYdb::NPersQueue::TReadSessionSettings()
                .AppendTopics(std::string{topic})
                .ConsumerName("shared/user")
                .ReadOnlyOriginal(true)
        );


        {
            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader->GetEvent(true, 1);
            auto createStream = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*event);
            UNIT_ASSERT(createStream);
            Cerr << "Create stream event: " << createStream->DebugString() << Endl;
            createStream->GetPartitionStream()->RequestStatus();
        }
        {
            auto future = reader->WaitEvent();
            UNIT_ASSERT(future.Wait(TDuration::Seconds(10)));
            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader->GetEvent(true, 1);
            auto partitionStatus = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TPartitionStreamStatusEvent>(&*event);
            UNIT_ASSERT(partitionStatus);
            Cerr << "partition status: " << partitionStatus->DebugString() << Endl;
        }
    }

    Y_UNIT_TEST(PartitionsMapping) {
        NPersQueue::TTestServer server;
        TString topic = "topic1";
        TString topicFullName = "rt3.dc1--" + topic;

        auto partsCount = 5u;
        server.AnnoyingClient->CreateTopic(topicFullName, partsCount);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY});

        auto driver = server.AnnoyingClient->GetDriver();

        NYdb::NPersQueue::TTopicReadSettings topicSettings =
            MakeTopicReadSettings(topic, {2, 4});
        NYdb::NPersQueue::TReadSessionSettings readerSettings =
            MakeReadSessionSettings(topicSettings,
                                    "shared/user",
                                    true);
        auto reader = CreateReader(*driver, readerSettings);

        THashSet<ui32> locksGot = {};
        while(locksGot.size() < 2) {
            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader->GetEvent(true, 1);
            auto createStream = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*event);
            UNIT_ASSERT(createStream);
            Cerr << "Create stream event: " << createStream->DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(createStream->GetPartitionStream()->GetTopicPath(), topic);
            auto partId = createStream->GetPartitionStream()->GetPartitionId();
            UNIT_ASSERT(partId == 1 || partId == 3);
            UNIT_ASSERT(!locksGot.contains(partId));
            locksGot.insert(partId);
        }

        topicSettings =
            MakeTopicReadSettings(topic, {});
        readerSettings =
            MakeReadSessionSettings(topicSettings,
                                    "shared/user",
                                    true);
        auto reader2 = CreateReader(*driver, readerSettings);

        locksGot.clear();
        THashSet<ui32> releasesGot = {};
        while (locksGot.size() < 3) {
            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader2->GetEvent(true, 1);
            auto createStream = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TCreatePartitionStreamEvent>(&*event);
            UNIT_ASSERT(createStream);
            Cerr << "Create stream event: " << createStream->DebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(createStream->GetPartitionStream()->GetTopicPath(), topic);
            auto partId = createStream->GetPartitionStream()->GetPartitionId();
            if ((partId == 1) || (partId == 3)) {
                UNIT_ASSERT(!releasesGot.contains(partId));
                releasesGot.insert(partId);
            } else {
                UNIT_ASSERT(!locksGot.contains(partId));
                UNIT_ASSERT((partId == 0) || (partId == 2) || (partId == 4));
                locksGot.insert(partId);
            }
        }

        while (!releasesGot.empty()) {
            std::optional<NYdb::NPersQueue::TReadSessionEvent::TEvent> event = reader->GetEvent(true, 1);
            auto release = std::get_if<NYdb::NPersQueue::TReadSessionEvent::TDestroyPartitionStreamEvent>(&*event);
            UNIT_ASSERT(release);
            UNIT_ASSERT_VALUES_EQUAL(release->GetPartitionStream()->GetTopicPath(), topic);
            auto partId = release->GetPartitionStream()->GetPartitionId();
            UNIT_ASSERT((partId == 1) || (partId == 3));
            releasesGot.erase(partId);
        }
    }

    THolder<NYdb::TDriver> SetupTestAndGetDriver(
            NPersQueue::TTestServer& server, const TString& topicName, ui64 partsCount = 1
    ) {
        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
        auto driver = MakeHolder<NYdb::TDriver>(driverCfg);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_WRITE_PROXY});
        server.EnableLogs({ NKikimrServices::KQP_PROXY}, NActors::NLog::PRI_EMERG);

        server.AnnoyingClient->CreateTopic(topicName, partsCount);
        auto topicClient = NYdb::NTopic::TTopicClient(*driver);
        auto alterSettings = NYdb::NTopic::TAlterTopicSettings();
        alterSettings.BeginAddConsumer("debug");
        auto alterRes = topicClient.AlterTopic(TString("/Root/PQ/") + topicName, alterSettings).GetValueSync();
        UNIT_ASSERT(alterRes.IsSuccess());
        return std::move(driver);
    }

    // Modern (first-class citizen) variant of SetupTestAndGetDriver: the topic is
    // addressed by its absolute path and created without the legacy
    // "rt3.dc1--" naming.
    THolder<NYdb::TDriver> SetupTestAndGetDriverNoLegacy(
            NPersQueue::TTestServer& server, const TString& topicPath, ui64 partsCount = 1
    ) {
        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server.GrpcPort);
        auto driver = MakeHolder<NYdb::TDriver>(driverCfg);

        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_WRITE_PROXY});
        server.EnableLogs({ NKikimrServices::KQP_PROXY}, NActors::NLog::PRI_EMERG);

        server.AnnoyingClient->CreateTopicNoLegacy(topicPath, partsCount);
        auto topicClient = NYdb::NTopic::TTopicClient(*driver);
        auto alterSettings = NYdb::NTopic::TAlterTopicSettings();
        alterSettings.BeginAddConsumer("debug");
        auto alterRes = topicClient.AlterTopic(topicPath, alterSettings).GetValueSync();
        UNIT_ASSERT(alterRes.IsSuccess());
        return std::move(driver);
    }

    Y_UNIT_TEST(MessageMetadata) {
        auto server = SetupLbFederationServerWithTopic("topic1", 1, {"user", "debug"});
        const TString topicPath = "account/topic1";

        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server->GrpcPort).SetDatabase("/Root");
        NYdb::TDriver driver(driverCfg);

        auto topicClient = NYdb::NTopic::TTopicClient(driver);

        NYdb::NTopic::TWriteSessionSettings wSettings {topicPath, "srcId", "srcId"};
        wSettings.DirectWriteToPartition(false);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
        std::vector<std::pair<std::string, std::string>> metadata = {{"key1", "val1"}, {"key2", "val2"}};
        {
            auto message = NYdb::NTopic::TWriteMessage{"Somedata"}.MessageMeta(metadata);
            writer->Write(std::move(message));
        }
        metadata = {{"key3", "val3"}};
        {
            auto message = NYdb::NTopic::TWriteMessage{"Somedata2"}.MessageMeta(metadata);
            writer->Write(std::move(message));
        }
        writer->Write("Somedata3");
        writer->Close();
        NYdb::NTopic::TReadSessionSettings rSettings;
        rSettings.ConsumerName("debug").AppendTopics({topicPath});
        auto readSession = topicClient.CreateReadSession(rSettings);

        auto ev = readSession->GetEvent(true);
        UNIT_ASSERT(ev.has_value());
        auto spsEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev);
        UNIT_ASSERT(spsEv);
        spsEv->Confirm();
        ev = readSession->GetEvent(true);
        auto dataEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev);
        UNIT_ASSERT(dataEv);
        const auto& messages = dataEv->GetMessages();
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 3);
        auto metadataSizeExpected = 2;
        for (const auto& msg : dataEv->GetMessages()) {
            auto meta = msg.GetMessageMeta();
            UNIT_ASSERT_VALUES_EQUAL(meta->Fields.size(), metadataSizeExpected);
            metadataSizeExpected--;
        }
    }

    Y_UNIT_TEST(DisableWrongSettings) {
        NPersQueue::TTestServer server;
        server.EnableLogs({NKikimrServices::PQ_READ_PROXY, NKikimrServices::BLACKBOX_VALIDATOR });
        server.EnableLogs({NKikimrServices::PERSQUEUE}, NActors::NLog::EPriority::PRI_INFO);
        TString topicFullName = "rt3.dc1--acc--topic1";
        auto driver = SetupTestAndGetDriver(server, topicFullName, 3);

        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> TopicStubP_;
        {
            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);
        }

        {
            grpc::ClientContext rcontext1;
            auto writeStream1 = TopicStubP_->StreamWrite(&rcontext1);
            UNIT_ASSERT(writeStream1);
            Ydb::Topic::StreamWriteMessage::FromClient req;
            Ydb::Topic::StreamWriteMessage::FromServer resp;

            req.mutable_init_request()->set_path("acc/topic1");
            req.mutable_init_request()->set_message_group_id("some-group");
            if (!writeStream1->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream1->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.status() == Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamWriteMessage::FromServer::kInitResponse);

        }
        {
            grpc::ClientContext rcontext1;
            auto writeStream1 = TopicStubP_->StreamWrite(&rcontext1);
            UNIT_ASSERT(writeStream1);
            Ydb::Topic::StreamWriteMessage::FromClient req;
            Ydb::Topic::StreamWriteMessage::FromServer resp;

            req.mutable_init_request()->set_path("acc/topic1");
            req.mutable_init_request()->set_message_group_id("some-group");
            req.mutable_init_request()->set_producer_id("producer");
            if (!writeStream1->Write(req)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(writeStream1->Read(&resp));
            Cerr << "===Got response: " << resp.ShortDebugString() << Endl;
            UNIT_ASSERT(resp.status() == Ydb::StatusIds::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(DisableDeduplication) {
        auto server = SetupLbFederationServerWithTopic("topic1", 3, {"user", "debug"});
        const TString topicPath = "account/topic1";

        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << server->GrpcPort).SetDatabase("/Root");
        NYdb::TDriver driver(driverCfg);

        auto topicClient = NYdb::NTopic::TTopicClient(driver);
        NYdb::NTopic::TWriteSessionSettings wSettings;
        wSettings.Path(topicPath).DeduplicationEnabled(false);
        wSettings.DirectWriteToPartition(false);

        TVector<std::shared_ptr<NYdb::NTopic::ISimpleBlockingWriteSession>> writers;
        for (auto i = 0u; i < 9; i++) {
            auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
            writer->Write(TString("MyData") + ToString(i));
            writers.push_back(writer);
        }

        for (auto& w : writers) {
            w->Close();
        }

        NYdb::NTopic::TReadSessionSettings rSettings;
        rSettings.ConsumerName("debug").AppendTopics({topicPath});
        auto readSession = topicClient.CreateReadSession(rSettings);

        THashSet<ui64> partitions;
        ui64 totalMessages = 0;
        Cerr << "Start reads\n";
        while(totalMessages < 9) {
            auto ev = readSession->GetEvent(true);
            UNIT_ASSERT(ev.has_value());

            auto spsEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev);
            if (spsEv) {
                spsEv->Confirm();
                Cerr << "Got start stream event\n";
                continue;
            }
            auto dataEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev);
            UNIT_ASSERT(dataEv);
            const auto& messages = dataEv->GetMessages();
            totalMessages += messages.size();
            Cerr << "Got data event with total " << messages.size() << " messages, current total messages: " << totalMessages << Endl;
            for (const auto& msg: dataEv->GetMessages()) {
                auto session = msg.GetPartitionSession();
                partitions.insert(session->GetPartitionId());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 3);
    }

    Y_UNIT_TEST(LOGBROKER_7820) {
        //
        // 700 messages of 2000 characters are sent in the test
        //
        // the memory limit for the decompression task is ~512Kb. these are 263 messages of 2000 characters each
        //
        // the memory limit for the DataReceivedHandler handler is ~300Kb
        // it is expected to be called several times with blocks of no more than 154 messages
        //

        NPersQueue::TTestServer server;
        server.EnableLogs({ NKikimrServices::PQ_WRITE_PROXY, NKikimrServices::PQ_READ_PROXY});
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1);

        auto driver = server.AnnoyingClient->GetDriver();

        NYdb::NPersQueue::TPersQueueClient persqueueClient(*driver);
        NYdb::NPersQueue::TReadSessionSettings settings;

        settings.ConsumerName("shared/user").AppendTopics(std::string{SHORT_TOPIC_NAME}).ReadOriginal({"dc1"});
        settings.MaxMemoryUsageBytes(1_MB);
        settings.DisableClusterDiscovery(true);

        //
        // the handler updates the total number of messages
        //
        size_t messageCount = 0;

        auto handler = [&](NYdb::NPersQueue::TReadSessionEvent::TDataReceivedEvent& event){
            const size_t batchSize = event.GetMessages().size();

            UNIT_ASSERT_LE(batchSize, 154);

            messageCount += batchSize;
        };
        settings.EventHandlers_.SimpleDataHandlers(std::move(handler), true);

        //
        // controlled decompressor
        //
        auto decompressor = CreateThreadPoolExecutorWrapper(1);
        settings.DecompressionExecutor(decompressor);

        //
        // blocks of ~300Kb will be transmitted for processing
        //
        settings.EventHandlers_.MaxMessagesBytes(300_KB);

        //
        // managed handler executor
        //
        auto executor = CreateThreadPoolExecutorWrapper(1);
        settings.EventHandlers_.HandlersExecutor(executor);

        auto session = persqueueClient.CreateReadSession(settings);
        auto counters = session->GetCounters();

        //
        // 700 messages of 2000 characters are transmitted
        //
        const size_t totalMessageCount = 700;
        {
            auto writer = CreateSimpleWriter(*driver, SHORT_TOPIC_NAME, TStringBuilder() << "source" << 0, {}, TString("raw"));

            for (ui32 i = 1; i <= totalMessageCount; ++i) {
                std::string message(2'000, 'x');

                bool res = writer->Write(message, i);
                UNIT_ASSERT(res);
            }

            auto res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }

        auto RunAllTasks = [&](auto e) {
            size_t planned = e->GetFuncsCount();
            size_t started = e->GetRunningCount() + e->GetExecutedCount();

            if (planned <= started) {
                return;
            }

            std::vector<size_t> tasks;
            for (size_t task = started; task < planned; ++task) {
                tasks.push_back(task);
            }

            e->StartFuncs(tasks);

            while (e->GetExecutedCount() < planned) {
                Sleep(TDuration::MilliSeconds(100));
            }
        };

        //
        // run executors
        //
        while (messageCount < totalMessageCount) {
            RunAllTasks(decompressor);
            RunAllTasks(executor);

            Sleep(TDuration::MilliSeconds(100));
        }


        //
        // all messages received
        //
        UNIT_ASSERT_VALUES_EQUAL(messageCount, totalMessageCount);

        UNIT_ASSERT_VALUES_EQUAL(counters->MessagesInflight->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightUncompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightCompressed->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->BytesInflightTotal->Val(), 0);

        decompressor->RunAllTasks();
        executor->RunAllTasks();

        session->Close(TDuration::Seconds(10));

        driver->Stop();
    }

    Y_UNIT_TEST(ReadWithoutConsumerFederation) {
        const ui32 partititonsCount = 5;
        const TString shortTopicName = "topic2";
        const TString DbRoot = "/Root/LbAccount";
        const TString Account = "account";
        const TString DbPath = DbRoot + "/" + Account;
        const TString fullTopicName = DbPath + "/" + shortTopicName;
        const TString topicName = Account + "/" + shortTopicName;

        auto settings = PQSettings(0).SetDomainName("Root").SetNodeCount(1);
        settings.PQConfig.MutablePQDiscoveryConfig()->SetLbUserDatabaseRoot(DbRoot);
        settings.PQConfig.SetTestDatabaseRoot(DbRoot);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(false);

        NPersQueue::TTestServer server(settings, true);
        server.EnableLogs({ NKikimrServices::PQ_READ_PROXY, NKikimrServices::PQ_WRITE_PROXY });
        server.AnnoyingClient->MkDir("/Root", "LbAccount");
        server.AnnoyingClient->MkDir("/Root/LbAccount", "account");
        server.AnnoyingClient->CreateTopicNoLegacy(fullTopicName, partititonsCount, true, true, "dc1", {"user", "test-consumer"}, "account");
        server.WaitInit(topicName);

        NACLib::TDiffACL acl;
        acl.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericFull, "user@" BUILTIN_ACL_DOMAIN);
        server.AnnoyingClient->ModifyACL(DbPath, shortTopicName, acl.SerializeAsString());

        NYdb::NPersQueue::TPersQueueClient persQueueClient(server.GetDriver());
        auto writeSettings = NYdb::NPersQueue::TWriteSessionSettings()
            .Path(topicName)
            .MessageGroupId("src_id");

        auto writer = persQueueClient.CreateSimpleBlockingWriteSession(writeSettings);

        auto res = writer->Write("some_data");
        UNIT_ASSERT(res);
        writer->Close();

        std::shared_ptr<grpc::Channel> Channel_;
        std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> StubP_;

        Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
        StubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

        grpc::ClientContext rcontext;
        rcontext.AddMetadata("x-ydb-database", "/Root");
        rcontext.AddMetadata("x-ydb-auth-ticket", "user@" BUILTIN_ACL_DOMAIN);
        auto readStream = StubP_->StreamRead(&rcontext);
        UNIT_ASSERT(readStream);

        {
            Ydb::Topic::StreamReadMessage::FromClient  req;
            Ydb::Topic::StreamReadMessage::FromServer resp;
            auto topicReadSettings = req.mutable_init_request()->add_topics_read_settings();
            topicReadSettings->set_path(topicName);
            for (ui32 i = 0; i < partititonsCount; i++) {
                topicReadSettings->add_partition_ids(i);
            }

            req.mutable_init_request()->set_consumer("");

            if (!readStream->Write(req)) {
                ythrow yexception() << "write fail";
            }

            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
        }
        ui32 partitionsSigned = 0;

        while (partitionsSigned != partititonsCount) {

            Ydb::Topic::StreamReadMessage::FromServer resp;
            UNIT_ASSERT(readStream->Read(&resp));
            UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest, resp);
            auto assignId = resp.start_partition_session_request().partition_session().partition_session_id();

            Ydb::Topic::StreamReadMessage::FromClient req;
            req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
            req.mutable_start_partition_session_response()->set_read_offset(0);
            auto res = readStream->Write(req);
            UNIT_ASSERT(res);
            partitionsSigned++;
        }

        Ydb::Topic::StreamReadMessage::FromClient  req;
        req.mutable_read_request()->set_bytes_size(1);
        readStream->Write(req);

        Ydb::Topic::StreamReadMessage::FromServer resp;
        UNIT_ASSERT(readStream->Read(&resp));
        UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
    }

    Y_UNIT_TEST(ReadWithoutConsumerFirstClassCitizen) {
        auto readToEndThenCommit = [] (NPersQueue::TTestServer& server, ui32 partitions, ui32 maxOffset, TString consumer, ui32 readByBytes) {
            std::shared_ptr<grpc::Channel> Channel_;
            std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> StubP_;

            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            StubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

            grpc::ClientContext rcontext;
            auto readStream = StubP_->StreamRead(&rcontext);
            UNIT_ASSERT(readStream);

            {
                Ydb::Topic::StreamReadMessage::FromClient  req;
                Ydb::Topic::StreamReadMessage::FromServer resp;

                auto topicReadSettings = req.mutable_init_request()->add_topics_read_settings();
                topicReadSettings->set_path(SHORT_TOPIC_NAME);
                for (ui32 i = 0; i < partitions; i++) {
                    topicReadSettings->add_partition_ids(i);
                }

                req.mutable_init_request()->set_consumer(consumer);

                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }

                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            }
            ui32 partitionsSigned = 0;

            while (partitionsSigned != partitions) {

                Ydb::Topic::StreamReadMessage::FromServer resp;
                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest, resp);
                auto assignId = resp.start_partition_session_request().partition_session().partition_session_id();

                Ydb::Topic::StreamReadMessage::FromClient req;
                req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
                req.mutable_start_partition_session_response()->set_read_offset(0);
                auto res = readStream->Write(req);
                UNIT_ASSERT(res);
                partitionsSigned++;
            }
            ui32 offset = 0;
            ui32 session = 0;
            while (offset != maxOffset) {
                Ydb::Topic::StreamReadMessage::FromClient  req;
                req.mutable_read_request()->set_bytes_size(readByBytes);
                readStream->Write(req);

                Ydb::Topic::StreamReadMessage::FromServer resp;
                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
                Cerr << "\n" << "Bytes readed: " << resp.read_response().bytes_size() << "\n";
                for (int j = 0; j < resp.read_response().partition_data_size(); j++) {
                    for (int k = 0; k < resp.read_response().partition_data(j).batches_size(); k++) {
                        for (int l = 0; l < resp.read_response().partition_data(j).batches(k).message_data_size(); l++) {
                            offset = resp.read_response().partition_data(j).batches(k).message_data(l).offset();
                            session = resp.read_response().partition_data(j).partition_session_id();
                            Cerr << "\n" << "Offset: " << offset << " from session " << session << "\n";
                        }
                    }
                }
            }

            //check commit failed
            Ydb::Topic::StreamReadMessage::FromClient commitRequest;
            Ydb::Topic::StreamReadMessage::FromServer commitResponse;

            auto commit = commitRequest.mutable_commit_offset_request()->add_commit_offsets();
            commit->set_partition_session_id(session);

            auto offsets = commit->add_offsets();
            offsets->set_start(0);
            offsets->set_end(maxOffset);

            if (!readStream->Write(commitRequest)) {
                ythrow yexception() << "write fail";
            }
            UNIT_ASSERT(readStream->Read(&commitResponse));
            UNIT_ASSERT_VALUES_EQUAL(commitResponse.status(), Ydb::StatusIds::BAD_REQUEST);
        };
        const ui32 partititonsCount = 5;
        const ui32 messagesCount = 10;

        NPersQueue::TTestServer server;
        server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, partititonsCount);
        TPQDataWriter writer("source", server);

        for(ui32 i = 0; i < messagesCount; i++) {
            writer.Write(SHORT_TOPIC_NAME, {"value" + std::to_string(i)}); //every Write call writes 4 messages. So, it messagesCount * 4 messages
        }

        std::thread thread1(readToEndThenCommit, std::ref(server), partititonsCount, 4 * messagesCount - 1, "", 400);
        std::thread thread2(readToEndThenCommit, std::ref(server), partititonsCount, 4 * messagesCount - 1, "", 400);
        thread1.join();
        thread2.join();
    }

    Y_UNIT_TEST(InflightLimit) {
        const auto writeSpeed = 10_KB;
        const auto readSpeed = writeSpeed * 2;
        const auto burst = readSpeed;
        const auto writeKbCount = 80_KB;

        auto readToEnd = [] (NPersQueue::TTestServer& server, ui32 partitions, ui32 maxOffset, TString consumer, ui32 readByBytes) {
            std::shared_ptr<grpc::Channel> Channel_;
            std::unique_ptr<Ydb::Topic::V1::TopicService::Stub> StubP_;

            Channel_ = grpc::CreateChannel("localhost:" + ToString(server.GrpcPort), grpc::InsecureChannelCredentials());
            StubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

            grpc::ClientContext rcontext;
            auto readStream = StubP_->StreamRead(&rcontext);
            UNIT_ASSERT(readStream);

            {
                Ydb::Topic::StreamReadMessage::FromClient  req;
                Ydb::Topic::StreamReadMessage::FromServer resp;

                auto topicReadSettings = req.mutable_init_request()->add_topics_read_settings();
                topicReadSettings->set_path(SHORT_TOPIC_NAME);
                for (ui32 i = 0; i < partitions; i++) {
                    topicReadSettings->add_partition_ids(i);
                }

                req.mutable_init_request()->set_consumer(consumer);

                if (!readStream->Write(req)) {
                    ythrow yexception() << "write fail";
                }

                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kInitResponse);
            }
            ui32 partitionsSigned = 0;

            while (partitionsSigned != partitions) {

                Ydb::Topic::StreamReadMessage::FromServer resp;
                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest, resp);
                auto assignId = resp.start_partition_session_request().partition_session().partition_session_id();

                Ydb::Topic::StreamReadMessage::FromClient req;
                req.mutable_start_partition_session_response()->set_partition_session_id(assignId);
                req.mutable_start_partition_session_response()->set_read_offset(0);
                auto res = readStream->Write(req);
                UNIT_ASSERT(res);
                partitionsSigned++;
            }
            ui32 offset = 0;
            ui32 session = 0;
            while (offset != maxOffset) {
                Ydb::Topic::StreamReadMessage::FromClient  req;
                req.mutable_read_request()->set_bytes_size(readByBytes);
                readStream->Write(req);

                Ydb::Topic::StreamReadMessage::FromServer resp;
                UNIT_ASSERT(readStream->Read(&resp));
                UNIT_ASSERT_C(resp.server_message_case() == Ydb::Topic::StreamReadMessage::FromServer::kReadResponse, resp);
                Cerr << "\n" << "Bytes readed: " << resp.read_response().bytes_size() << "\n";
                for (int j = 0; j < resp.read_response().partition_data_size(); j++) {
                    for (int k = 0; k < resp.read_response().partition_data(j).batches_size(); k++) {
                        for (int l = 0; l < resp.read_response().partition_data(j).batches(k).message_data_size(); l++) {
                            offset = resp.read_response().partition_data(j).batches(k).message_data(l).offset();
                            session = resp.read_response().partition_data(j).partition_session_id();
                            Cerr << "\n" << "Offset: " << offset << " from session " << session << "\n";
                        }
                    }
                }
            }
        };

        auto createServerAndWrite80kb = [] (ui32 inflightLimit) {
            TServerSettings settings = PQSettings(0);
            settings.PQConfig.SetMaxInflightReadRequestsPerPartition(inflightLimit);

            auto quotaSettings = settings.PQConfig.MutableQuotingConfig();
            quotaSettings->SetPartitionReadQuotaIsTwiceWriteQuota(true);
            quotaSettings->SetMaxParallelConsumersPerPartition(1);

            NPersQueue::TTestServer server(settings);

            server.AnnoyingClient->CreateTopic(DEFAULT_TOPIC_NAME, 1, 8 + 1024 * 1024, 86400, writeSpeed);

            TPQDataWriter writer("source", server);
            TString s{writeKbCount/4, 'c'}; // writes 4 times
            writer.Write(SHORT_TOPIC_NAME, {s});
            return std::move(server);
        };

        auto serverWithNoInflightLimit = createServerAndWrite80kb(100);
        auto serverWithInflightLimit = createServerAndWrite80kb(1);


        const auto timeNeededToWaitQuotaAfterReadToEnd= (writeKbCount - burst)/readSpeed;

        readToEnd(serverWithNoInflightLimit, 1, 3, "", 1_MB);
        /*
        Here the reading quota is used. The two threads below will wait for the quota, and when execute in parallel,
        because inflight limit = 100
        */
        auto startTime = TInstant::Now();
        std::thread readParallel1(readToEnd, std::ref(serverWithNoInflightLimit), 1, 3, "", 1_MB);
        std::thread readParallel2(readToEnd, std::ref(serverWithNoInflightLimit), 1, 3, "", 1_MB);
        readParallel1.join();
        readParallel2.join();
        auto diff = (TInstant::Now() - startTime).Seconds();
        UNIT_ASSERT(diff <= (timeNeededToWaitQuotaAfterReadToEnd) + 1);

        readToEnd(serverWithInflightLimit, 1, 3, "", 1_MB);
        /*
        Here the reading quota is used. The two threads below will wait for the quota, and when execute consistently,
        because inflight limit = 1
        */
        startTime = TInstant::Now();
        std::thread readConsistently1(readToEnd, std::ref(serverWithInflightLimit), 1, 3, "", 1_MB);
        std::thread readConsistently2(readToEnd, std::ref(serverWithInflightLimit), 1, 3, "", 1_MB);
        readConsistently1.join();
        readConsistently2.join();
        diff = (TInstant::Now() - startTime).Seconds();
        UNIT_ASSERT(diff >= timeNeededToWaitQuotaAfterReadToEnd * 2);
    }

    Y_UNIT_TEST(TxCounters) {
        TServerSettings settings = PQSettings(0, 1);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        settings.PQConfig.SetRoot("/Root");
        settings.PQConfig.SetDatabase("/Root");
        NPersQueue::TTestServer server{settings, true};

        server.EnableLogs({ NKikimrServices::PERSQUEUE }, NActors::NLog::PRI_INFO);


        NYdb::TDriverConfig config;
        config.SetEndpoint(TStringBuilder() << "localhost:" + ToString(server.GrpcPort));
        config.SetDatabase("/Root");
        config.SetAuthToken("root@builtin");
        auto driver = NYdb::TDriver(config);

        NYdb::NTable::TTableClient client(driver);
        NYdb::NTopic::TTopicClient topicClient(driver);

        auto result = client.CreateSession().ExtractValueSync();
        auto tableSession = result.GetSession();
        auto txResult = tableSession.BeginTransaction().ExtractValueSync();
        auto tx = txResult.GetTransaction();

        TString topic = "topic";
        NYdb::NTopic::TCreateTopicSettings createSettings;
        createSettings.BeginConfigurePartitioningSettings()
              .MinActivePartitions(1)
              .MaxActivePartitions(1);

        auto status = topicClient.CreateTopic(topic, createSettings).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        server.WaitInit(topic);

        NYdb::NTopic::TWriteSessionSettings options;
        options.Path(topic);
        options.ProducerId("123");
        auto writer = topicClient.CreateWriteSession(options);

        auto send = [&](ui64 dataSize, const TDuration& writeLag) {
            while (true) {
                auto msg = writer->GetEvent(true);
                UNIT_ASSERT(msg);
                auto ev = std::get_if<NYdb::NTopic::TWriteSessionEvent::TReadyToAcceptEvent>(&*msg);
                if (!ev)
                    continue;
                TString data(dataSize, 'a');
                NYdb::NTopic::TWriteMessage writeMsg{data};
                writeMsg.CreateTimestamp(TInstant::Now() - writeLag);
                writeMsg.Codec = NYdb::NTopic::ECodec::RAW;
                writeMsg.Tx(tx);
                writer->Write(std::move(ev->ContinuationToken), std::move(writeMsg));
                return;
            }
        };
        send(10, TDuration::MilliSeconds(1001));
        send(5 * 1024 + 1, TDuration::MilliSeconds(1101));
        send(5 * 1024 + 1, TDuration::MilliSeconds(1201));
        send(10241, TDuration::MilliSeconds(2505));
        writer->Close();

        auto commitResult = tx.Commit().ExtractValueSync();
        UNIT_ASSERT(commitResult.GetStatus() == NYdb::EStatus::SUCCESS);

        auto counters = server.GetRuntime()->GetAppData(0).Counters;
        auto serviceCounters = GetServiceCounters(counters, "datastreams", false);
        auto dbGroup = serviceCounters->GetSubgroup("database", "/Root")
                                ->GetSubgroup("cloud_id", "")
                                ->GetSubgroup("folder_id", "")
                                ->GetSubgroup("database_id", "")->GetSubgroup("topic", "topic");
        TStringStream countersStr;
        dbGroup->OutputHtml(countersStr);
        Cerr << "Counters: ================================ \n" << countersStr.Str() << Endl;
        auto checkSingleCounter = [&](const TString& name, ui64 expected) {
            auto counter = dbGroup->GetNamedCounter("name", name);
            UNIT_ASSERT(counter);
            UNIT_ASSERT_VALUES_EQUAL((ui64)counter->Val(), expected);
        };
        checkSingleCounter("api.grpc.topic.stream_write.bytes", 20796);
        checkSingleCounter("api.grpc.topic.stream_write.messages", 4);
        {
            auto group = dbGroup->GetSubgroup("name", "topic.write.lag_milliseconds");
            UNIT_ASSERT_VALUES_EQUAL((ui64)group->GetNamedCounter("bin", "2000")->Val(), 3);
            UNIT_ASSERT_VALUES_EQUAL((ui64)group->GetNamedCounter("bin", "5000")->Val(), 1);
        }
        {
            auto group = dbGroup->GetSubgroup("name", "topic.write.message_size_bytes");
            UNIT_ASSERT_VALUES_EQUAL((ui64)group->GetNamedCounter("bin", "1024")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL((ui64)group->GetNamedCounter("bin", "10240")->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL((ui64)group->GetNamedCounter("bin", "20480")->Val(), 1);
        }
    }

    void TestConsumerAvailabilityPeriod(bool setAvailabilityPeriod) {
        TPersQueueV1TestServer server;
        SET_LOCALS;
        MAKE_INSECURE_STUB(Ydb::Topic::V1::TopicService);
        server.EnablePQLogs({ NKikimrServices::PQ_METACACHE, NKikimrServices::PQ_READ_PROXY });
        server.EnablePQLogs({ NKikimrServices::KQP_PROXY }, NLog::EPriority::PRI_EMERG);
        server.EnablePQLogs({ NKikimrServices::FLAT_TX_SCHEMESHARD }, NLog::EPriority::PRI_ERROR);
        server.EnablePQLogs({ NKikimrServices::PERSQUEUE }, NLog::EPriority::PRI_DEBUG);

        auto TopicStubP_ = Ydb::Topic::V1::TopicService::NewStub(Channel_);

        {
            Ydb::Topic::CreateTopicRequest request;
            Ydb::Topic::CreateTopicResponse response;
            request.set_path(TStringBuilder() << "/Root/PQ/rt3.dc1--acc--topic2");

            request.set_retention_storage_mb(1);

            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_RAW);
            request.mutable_supported_codecs()->add_codecs(Ydb::Topic::CODEC_GZIP);

            grpc::ClientContext rcontext;

            auto status = TopicStubP_->CreateTopic(&rcontext, request, &response);

            UNIT_ASSERT(status.ok());
            Ydb::Topic::CreateTopicResult res;
            response.operation().result().UnpackTo(&res);
            Cerr << response << "\n" << res << "\n";
            UNIT_ASSERT_VALUES_EQUAL(response.operation().status(), Ydb::StatusIds::SUCCESS);

            server.Server->AnnoyingClient->WaitTopicInit("acc/topic2");
            server.Server->AnnoyingClient->AddTopic("acc/topic2");
        }

        {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            auto desc = client.DescribeTopic("/Root/PQ/rt3.dc1--acc--topic2", settings)
                            .ExtractValueSync()
                            .GetTopicDescription();
            Cerr << ">>>Describe result: partitions count is " << desc.GetTotalPartitionsCount() << Endl;
            for (const auto& partInfo: desc.GetPartitions()) {
                Cerr << ">>>Describe result: partition id = " << partInfo.GetPartitionId() << ", ";
                auto stats = partInfo.GetPartitionStats();
                UNIT_ASSERT(stats.has_value());
                Cerr << "offsets: [ " << stats.value().GetStartOffset() << ", " << stats.value().GetEndOffset() << " )" << Endl;
            }

            TAlterTopicSettings alterSettings;

            alterSettings
                .BeginAddConsumer("first-consumer")
                .EndAddConsumer();
            if (setAvailabilityPeriod) {
                alterSettings.BeginAddConsumer("second-consumer").AvailabilityPeriod(TDuration::Hours(2)).EndAddConsumer();
            } else {
                alterSettings.BeginAddConsumer("second-consumer").EndAddConsumer();
            }
            auto res = client.AlterTopic("/Root/PQ/rt3.dc1--acc--topic2", alterSettings);
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());
        }

        const int nMsg = 40;
        auto driver = pqClient->GetDriver();
        {
            auto writer = CreateSimpleWriter(*driver, "acc/topic2", "source", /*partitionGroup=*/{}, /*codec=*/{"raw"});
            TString blob{1_MB, 'x'};
            for (int i = 1; i <= nMsg; ++i) {
                bool res = writer->Write(blob + ToString(i), i);
                UNIT_ASSERT(res);
            }

            bool res = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT(res);
        }
        for (bool pass = false; !pass; ) {
            pass = true;
            Sleep(TDuration::MilliSeconds(100));
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            auto desc = client.DescribeTopic("/Root/PQ/rt3.dc1--acc--topic2", settings)
                            .ExtractValueSync()
                            .GetTopicDescription();

            UNIT_ASSERT_VALUES_EQUAL(desc.GetConsumers().size(), 2);
            for (const auto& consumer: desc.GetConsumers()) {
                TDuration expected = (consumer.GetConsumerName().ends_with("second-consumer") && setAvailabilityPeriod) ? TDuration::Hours(2) : TDuration::Zero();
                UNIT_ASSERT_VALUES_EQUAL_C(consumer.GetAvailabilityPeriod().MicroSeconds(), expected.MicroSeconds(), LabeledOutput(consumer.GetConsumerName(), setAvailabilityPeriod));
            }

            Cerr << ">>>Describe result: partitions count is " << desc.GetTotalPartitionsCount() << Endl;
            for (const auto& partInfo: desc.GetPartitions()) {
                Cerr << ">>>Describe result: partition id = " << partInfo.GetPartitionId() << ", ";
                auto stats = partInfo.GetPartitionStats();
                UNIT_ASSERT(stats.has_value());
                Cerr << "offsets: [ " << stats.value().GetStartOffset() << ", " << stats.value().GetEndOffset() << " )" << Endl;

                if (setAvailabilityPeriod) {
                    UNIT_ASSERT_VALUES_EQUAL(stats.value().GetStartOffset(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(stats.value().GetEndOffset(), nMsg);
                } else {
                    if (stats.value().GetStartOffset() == 0) {
                        pass = false;
                        continue; // wait for compaction & cleanup
                    }
                    UNIT_ASSERT_GT(stats.value().GetStartOffset(),  0);
                    UNIT_ASSERT_VALUES_EQUAL(stats.value().GetEndOffset(), nMsg);
                }
            }
        }
        {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            TAlterTopicSettings alterSettings;

            alterSettings
                .BeginAlterConsumer().ConsumerName("first-consumer").SetAvailabilityPeriod(TDuration::Hours(20)).EndAlterConsumer()
                .BeginAlterConsumer().ConsumerName("second-consumer").SetAvailabilityPeriod(TDuration::Zero()).EndAlterConsumer();

            auto res = client.AlterTopic("/Root/PQ/rt3.dc1--acc--topic2", alterSettings);
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(res.GetValue().IsSuccess());
        }
        {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            auto desc = client.DescribeTopic("/Root/PQ/rt3.dc1--acc--topic2", settings)
                            .ExtractValueSync()
                            .GetTopicDescription();

            UNIT_ASSERT_VALUES_EQUAL(desc.GetConsumers().size(), 2);
            for (const auto& consumer: desc.GetConsumers()) {
                TDuration expected = consumer.GetConsumerName().ends_with("first-consumer") ? TDuration::Hours(20) : TDuration::Zero();
                UNIT_ASSERT_VALUES_EQUAL_C(consumer.GetAvailabilityPeriod().MicroSeconds(), expected.MicroSeconds(), LabeledOutput(consumer.GetConsumerName(), setAvailabilityPeriod));
            }
        }
        {
            using namespace NYdb::NTopic;
            auto settings = TDescribeTopicSettings().IncludeStats(true);
            auto client = TTopicClient(server.Server->GetDriver());
            TAlterTopicSettings alterSettings;

            alterSettings
                .BeginAlterConsumer().ConsumerName("first-consumer").SetAvailabilityPeriod(TDuration::Hours(20)).SetImportant(true).EndAlterConsumer();

            auto res = client.AlterTopic("/Root/PQ/rt3.dc1--acc--topic2", alterSettings);
            res.Wait();
            Cerr << res.GetValue().IsSuccess() << " " << res.GetValue().GetIssues().ToString() << "\n";
            UNIT_ASSERT(!res.GetValue().IsSuccess());
        }
    }

    Y_UNIT_TEST(ConsumerAvailabilityPeriod) {
        TestConsumerAvailabilityPeriod(true);
    }

    Y_UNIT_TEST(ConsumerAvailabilityPeriodCleanup) {
        TestConsumerAvailabilityPeriod(false);
    }

    // Waits for the next read session event with a timeout, so a test failure
    // does not hang indefinitely, and returns it.
    std::optional<NYdb::NTopic::TReadSessionEvent::TEvent> GetEventWithTimeout(
        NYdb::NTopic::IReadSession& readSession,
        TDuration timeout = TDuration::Seconds(5))
    {
        UNIT_ASSERT_C(readSession.WaitEvent().Wait(timeout), "Timed out waiting for a read session event");
        return readSession.GetEvent(false);
    }

    // Result of reading from a session: the collected message payloads and
    // whether the end of the partition session (EOF) was reached.
    struct TReadResult {
        TVector<TString> Messages;
        bool EndOfPartition = false;
    };

    // Reads events from the session until `count` messages are collected
    // (messages may arrive batched in several events) or the end of the
    // partition session (EOF) is reached, whichever comes first. The EOF event
    // may arrive interleaved with the data events and also as a separate event
    // right after the last data event, so a test that expects the read window
    // to be exhausted polls for it with a separate ReadMessages(session, 0)
    // call: it returns zero messages and the EOF flag, or times out (failing
    // the test) if no event arrives. Returns the collected messages and
    // whether EOF was reached; the caller asserts on the result.
    TReadResult ReadMessages(NYdb::NTopic::IReadSession& readSession, size_t count) {
        TReadResult result;
        while (!result.EndOfPartition
               && (count == 0 || result.Messages.size() < count)) {
            auto ev = GetEventWithTimeout(readSession);
            UNIT_ASSERT(ev.has_value());
            if (auto* dataEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev)) {
                for (const auto& msg : dataEv->GetMessages()) {
                    result.Messages.push_back(TString(msg.GetData()));
                }
            } else if (std::get_if<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent>(&*ev)) {
                result.EndOfPartition = true;
            } else {
                UNIT_ASSERT_C(false, "Unexpected read session event");
            }
        }
        return result;
    }

    // Opens a read session for the "debug" consumer and confirms the partition
    // session with the given read/commit/max offsets (max_offset is
    // inclusive). Returns the session; the caller reads from it with
    // ReadMessages and asserts on the results.
    std::shared_ptr<NYdb::NTopic::IReadSession> CreateReadSessionWithMaxOffset(
        NYdb::NTopic::TTopicClient& topicClient,
        const TString& topicFullName,
        std::optional<ui64> readOffset,
        std::optional<ui64> commitOffset,
        std::optional<ui64> maxOffset)
    {
        NYdb::NTopic::TReadSessionSettings rSettings;
        rSettings.ConsumerName("debug").AppendTopics({topicFullName});
        auto readSession = topicClient.CreateReadSession(rSettings);

        auto ev = GetEventWithTimeout(*readSession);
        UNIT_ASSERT(ev.has_value());
        auto spsEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev);
        UNIT_ASSERT(spsEv);
        spsEv->Confirm(readOffset, commitOffset, maxOffset);

        return readSession;
    }

    Y_UNIT_TEST(ReadCommitMaxOffset) {
        TServerSettings settings = PQSettings(0);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        NPersQueue::TTestServer server(settings);
        TString topicPath = "/Root/PQ/topic1";
        auto driver = SetupTestAndGetDriverNoLegacy(server, topicPath);

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        NYdb::NTopic::TWriteSessionSettings wSettings {topicPath, "srcId", "srcId"};
        wSettings.DirectWriteToPartition(false);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
        for (int i = 1; i <= 10; ++i) {
            auto res = writer->Write("Message_" + ToString(i), i);
            UNIT_ASSERT(res);
        }
        auto res = writer->Close();
        UNIT_ASSERT(res);

        auto readSession = CreateReadSessionWithMaxOffset(
            topicClient, topicPath,
            /*readOffset=*/4, /*commitOffset=*/3, /*maxOffset=*/6); //inclusive
        const auto result = ReadMessages(*readSession, 3);
        UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(result.Messages[0], "Message_5");
        UNIT_ASSERT_VALUES_EQUAL(result.Messages[1], "Message_6");
        UNIT_ASSERT_VALUES_EQUAL(result.Messages[2], "Message_7");
        // max_offset reached: the partition session must terminate.
        const auto eof = ReadMessages(*readSession, 0);
        UNIT_ASSERT(eof.EndOfPartition);
    }

    // Writes with explicit offsets (gaps) through the raw msgbus protocol
    // (WriteToPQ), which supports only legacy topic addressing - hence the
    // legacy "rt3.dc1--" topic naming and a non-first-class-citizen server.
    Y_UNIT_TEST(ReadCommitMaxOffsetWithGaps) {
        NPersQueue::TTestServer server;
        TString topicFullName = "rt3.dc1--topic1";
        auto driver = SetupTestAndGetDriver(server, topicFullName);

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        auto write = [&](TRequestWritePQ& writeRequest, const TString& data, const TMaybe<i64>& writeOffset = {}) {
            NKikimrPQClient::TDataChunk dataChunk;
            dataChunk.SetCreateTime(42);
            dataChunk.SetSeqNo(++writeRequest.SeqNo);
            dataChunk.SetData(data);

            TString serialized;
            UNIT_ASSERT(dataChunk.SerializeToString(&serialized));
            server.AnnoyingClient->WriteToPQ(writeRequest, serialized, "", NMsgBusProxy::MSTATUS_OK, NMsgBusProxy::MSTATUS_OK, writeOffset);
        };

        TRequestWritePQ writeRequest = {topicFullName, 0, NPQ::NSourceIdEncoding::Decode("srcId"), 0};
        // write 10 messages
        for (ui64 i = 1; i <= 10; ++i) {
            write(writeRequest, "Message_" + ToString(i));
        }

        // write one message with offset gap - offset = 20
        write(writeRequest, "Message_21", 20);
        //  write the rest
        for (ui64 i = 22; i <= 30; ++i) {
            write(writeRequest, "Message_" + ToString(i));
        }

        // set max offset in the gap - should get back messages 8, 9, 10
        {
            auto readSession = CreateReadSessionWithMaxOffset(
                topicClient, topicFullName,
                /*readOffset=*/7, /*commitOffset=*/3, /*maxOffset=*/12); //inclusive
            const auto result = ReadMessages(*readSession, 3);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[0], "Message_8");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[1], "Message_9");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[2], "Message_10");
            // max_offset reached: the partition session must terminate.
            const auto eof = ReadMessages(*readSession, 0);
            UNIT_ASSERT(eof.EndOfPartition);
        }

        // set read offset before the gap, max offset after the gap - should get back messages 10, 21, 22
        {
            auto readSession = CreateReadSessionWithMaxOffset(
                topicClient, topicFullName,
                /*readOffset=*/9, /*commitOffset=*/3, /*maxOffset=*/21); //inclusive
            const auto result = ReadMessages(*readSession, 3);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[0], "Message_10");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[1], "Message_21");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[2], "Message_22");
            // max_offset reached: the partition session must terminate.
            const auto eof = ReadMessages(*readSession, 0);
            UNIT_ASSERT(eof.EndOfPartition);
        }

    }

    // max_offset reached must terminate the partition session: the client receives
    // TEndPartitionSessionEvent instead of the server staying silent. The read
    // balancer is not notified (the partition is alive), so the partition stays
    // locked to the session until it is closed; a second session of the same
    // consumer can read the partition only after the first session is closed.
    // This test writes with explicit offsets (gaps) through the raw msgbus
    // protocol (WriteToPQ), which supports only legacy topic addressing, so it
    // keeps the legacy "rt3.dc1--" topic naming and a non-first-class-citizen
    // server - like ReadCommitMaxOffsetWithGaps below.
    Y_UNIT_TEST(SendsEndPartitionSessionOnMaxOffsetReached) {
        NPersQueue::TTestServer server;
        TString topicFullName = "rt3.dc1--topic1";
        auto driver = SetupTestAndGetDriver(server, topicFullName);

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        auto write = [&](TRequestWritePQ& writeRequest, const TString& data, const TMaybe<i64>& writeOffset = {}) {
            NKikimrPQClient::TDataChunk dataChunk;
            dataChunk.SetCreateTime(42);
            dataChunk.SetSeqNo(++writeRequest.SeqNo);
            dataChunk.SetData(data);

            TString serialized;
            UNIT_ASSERT(dataChunk.SerializeToString(&serialized));
            server.AnnoyingClient->WriteToPQ(writeRequest, serialized, "", NMsgBusProxy::MSTATUS_OK, NMsgBusProxy::MSTATUS_OK, writeOffset);
        };

        // Write messages at offsets 0..3, then a gap at offsets 4..6, then messages at offsets 7..9.
        TRequestWritePQ writeRequest = {topicFullName, 0, NPQ::NSourceIdEncoding::Decode("srcId"), 0};
        for (ui64 i = 1; i <= 4; ++i) {
            write(writeRequest, "Message_" + ToString(i));
        }
        // Write one message with an offset gap - offset = 7 (offsets 4..6 are missing).
        write(writeRequest, "Message_8", 7);
        for (ui64 i = 9; i <= 10; ++i) {
            write(writeRequest, "Message_" + ToString(i));
        }

        // First session: max_offset = 4 lies inside the gap. Reading from 0 returns
        // messages 1..4 (offsets 0..3), then the partition is exhausted and the
        // server must terminate the partition session.
        {
            auto readSession = CreateReadSessionWithMaxOffset(
                topicClient, topicFullName,
                /*readOffset=*/0, /*commitOffset=*/0, /*maxOffset=*/4); //inclusive
            const auto result = ReadMessages(*readSession, 4);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 4u);
            for (size_t i = 0; i < 4; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(result.Messages[i], "Message_" + ToString(i + 1));
            }
            // max_offset reached: the partition session must terminate.
            const auto eof = ReadMessages(*readSession, 0);
            UNIT_ASSERT(eof.EndOfPartition);
            // Close the session to release the partition: it stays locked to
            // the session until the session is closed.
            readSession.reset();
        }

        // A new session with a different (higher) max_offset must be able to read the
        // messages past the gap.
        {
            auto readSession = CreateReadSessionWithMaxOffset(
                topicClient, topicFullName,
                /*readOffset=*/7, /*commitOffset=*/0, /*maxOffset=*/9); //inclusive
            const auto result = ReadMessages(*readSession, 3);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[0], "Message_8");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[1], "Message_9");
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[2], "Message_10");
            // max_offset reached: the partition session must terminate.
            const auto eof = ReadMessages(*readSession, 0);
            UNIT_ASSERT(eof.EndOfPartition);
        }
    }

    // max_offset greater than the partition end offset: the read window is not
    // exhausted, so the behaviour must match the case without max_offset - all
    // available data is read, no end_partition_session is sent, and the session
    // keeps receiving new data as it is written (the partition stays assigned to
    // the session, see the read balancer README).
    Y_UNIT_TEST(MaxOffsetBeyondEndOffsetBehavesAsWithoutMaxOffset) {
        TServerSettings settings = PQSettings(0);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        NPersQueue::TTestServer server(settings);
        TString topicPath = "/Root/PQ/topic1";
        auto driver = SetupTestAndGetDriverNoLegacy(server, topicPath);

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        NYdb::NTopic::TWriteSessionSettings wSettings {topicPath, "srcId", "srcId"};
        wSettings.DirectWriteToPartition(false);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
        for (int i = 1; i <= 10; ++i) {
            auto res = writer->Write("Message_" + ToString(i), i);
            UNIT_ASSERT(res);
        }

        // max_offset far beyond the end offset (10): the window is not exhausted,
        // so no end_partition_session is sent and the session stays alive.
        auto readSession = CreateReadSessionWithMaxOffset(
            topicClient, topicPath,
            /*readOffset=*/0, /*commitOffset=*/0, /*maxOffset=*/100); //inclusive
        const auto result = ReadMessages(*readSession, 10);
        UNIT_ASSERT_VALUES_EQUAL(result.Messages.size(), 10u);
        for (size_t i = 0; i < 10; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result.Messages[i], "Message_" + ToString(i + 1));
        }
        // The window is not exhausted: no EOF must arrive with the data.
        UNIT_ASSERT(!result.EndOfPartition);

        // New data written to the partition is delivered to the same session.
        for (int i = 11; i <= 12; ++i) {
            auto res = writer->Write("Message_" + ToString(i), i);
            UNIT_ASSERT(res);
        }
        const auto tail = ReadMessages(*readSession, 2);
        UNIT_ASSERT_VALUES_EQUAL(tail.Messages.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(tail.Messages[0], "Message_11");
        UNIT_ASSERT_VALUES_EQUAL(tail.Messages[1], "Message_12");
        UNIT_ASSERT(!tail.EndOfPartition);

        auto res = writer->Close();
        UNIT_ASSERT(res);
    }

    // Regression for the partition-id-only lookup: in a session subscribed to
    // several topics, a max_offset exhaustion on one topic's partition must end
    // that topic's partition session, not another topic's partition that happens
    // to have the same partition id (both topics here have a single partition 0).
    Y_UNIT_TEST(MultiTopicMaxOffsetEndsCorrectPartition) {
        TServerSettings settings = PQSettings(0);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        NPersQueue::TTestServer server(settings);
        TString topic1 = "/Root/PQ/topic1";
        TString topic2 = "/Root/PQ/topic2";
        auto driver = SetupTestAndGetDriverNoLegacy(server, topic1);

        // Create the second topic with the same "debug" consumer.
        server.AnnoyingClient->CreateTopicNoLegacy(topic2, 1);
        {
            auto topicClient = NYdb::NTopic::TTopicClient(*driver);
            auto alterSettings = NYdb::NTopic::TAlterTopicSettings();
            alterSettings.BeginAddConsumer("debug");
            auto alterRes = topicClient.AlterTopic(topic2, alterSettings).GetValueSync();
            UNIT_ASSERT(alterRes.IsSuccess());
        }

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        for (const auto& t : {topic1, topic2}) {
            NYdb::NTopic::TWriteSessionSettings wSettings {t, "srcId", "srcId"};
            wSettings.DirectWriteToPartition(false);
            auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
            for (int i = 1; i <= 10; ++i) {
                UNIT_ASSERT(writer->Write("Message_" + ToString(i), i));
            }
            UNIT_ASSERT(writer->Close());
        }

        NYdb::NTopic::TReadSessionSettings rSettings;
        rSettings.ConsumerName("debug");
        rSettings.AppendTopics(NYdb::NTopic::TTopicReadSettings(topic1));
        rSettings.AppendTopics(NYdb::NTopic::TTopicReadSettings(topic2));
        auto readSession = topicClient.CreateReadSession(rSettings);

        // The SDK may report the topic path in a normalized form; match the
        // short name to tell the two topics apart.
        auto isTopic1 = [&](const std::string& path) { return TString(path).EndsWith("topic1"); };

        // Both partitions have id 0. Collect their start events and confirm;
        // exhaust the read window on topic1 only.
        ui64 assignIdTopic1 = 0;
        ui64 assignIdTopic2 = 0;
        for (int i = 0; i < 20 && (assignIdTopic1 == 0 || assignIdTopic2 == 0); ++i) {
            auto ev = GetEventWithTimeout(*readSession);
            UNIT_ASSERT(ev.has_value());
            auto spsEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*ev);
            if (!spsEv) {
                continue;
            }
            const auto& ps = spsEv->GetPartitionSession();
            if (isTopic1(ps->GetTopicPath())) {
                assignIdTopic1 = ps->GetPartitionSessionId();
                spsEv->Confirm(/*readOffset=*/0, /*commitOffset=*/0, /*maxOffset=*/4);
            } else {
                assignIdTopic2 = ps->GetPartitionSessionId();
                spsEv->Confirm();
            }
        }
        UNIT_ASSERT(assignIdTopic1 != 0);
        UNIT_ASSERT(assignIdTopic2 != 0);
        UNIT_ASSERT(assignIdTopic1 != assignIdTopic2);

        // Read until topic1's partition session ends and topic2 delivered all data.
        bool sawEndTopic1 = false;
        size_t endCount = 0;
        size_t messagesTopic2 = 0;
        for (int i = 0; i < 50 && !(sawEndTopic1 && messagesTopic2 >= 10); ++i) {
            auto ev = GetEventWithTimeout(*readSession);
            UNIT_ASSERT(ev.has_value());
            if (auto* dataEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*ev)) {
                if (!isTopic1(dataEv->GetPartitionSession()->GetTopicPath())) {
                    messagesTopic2 += dataEv->GetMessages().size();
                }
            } else if (auto* endEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent>(&*ev)) {
                ++endCount;
                const auto& ps = endEv->GetPartitionSession();
                // The exhausted partition must be topic1's, not topic2's.
                UNIT_ASSERT_VALUES_EQUAL(ps->GetPartitionSessionId(), assignIdTopic1);
                UNIT_ASSERT(isTopic1(ps->GetTopicPath()));
                sawEndTopic1 = true;
            }
        }

        UNIT_ASSERT(sawEndTopic1);
        UNIT_ASSERT_VALUES_EQUAL(endCount, 1u);
        UNIT_ASSERT_VALUES_EQUAL(messagesTopic2, 10u);
    }

    // The read window may already be exhausted when the partition session starts
    // (readOffset == max_offset + 1 - the inclusive window is already fully read).
    // The server must still send end_partition_session
    // instead of silently starting a read that can never deliver data.
    Y_UNIT_TEST(MaxOffsetExhaustedOnFirstReadSendsEndPartitionSession) {
        TServerSettings settings = PQSettings(0);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
        NPersQueue::TTestServer server(settings);
        TString topicPath = "/Root/PQ/topic1";
        auto driver = SetupTestAndGetDriverNoLegacy(server, topicPath);

        auto topicClient = NYdb::NTopic::TTopicClient(*driver);

        NYdb::NTopic::TWriteSessionSettings wSettings {topicPath, "srcId", "srcId"};
        wSettings.DirectWriteToPartition(false);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(wSettings);
        for (int i = 1; i <= 10; ++i) {
            UNIT_ASSERT(writer->Write("Message_" + ToString(i), i));
        }
        UNIT_ASSERT(writer->Close());

        // readOffset == maxOffset + 1: the window is exhausted before any read.
        auto readSession = CreateReadSessionWithMaxOffset(
            topicClient, topicPath,
            /*readOffset=*/6, /*commitOffset=*/0, /*maxOffset=*/5); //inclusive
        const auto eof = ReadMessages(*readSession, 0);
        UNIT_ASSERT(eof.EndOfPartition);
        UNIT_ASSERT_VALUES_EQUAL(eof.Messages.size(), 0u);
    }
}
}
