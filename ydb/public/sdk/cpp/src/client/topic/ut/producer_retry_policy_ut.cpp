#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>

namespace NYdb::inline Dev::NTopic {

struct TProducerRetryPolicyTestHelper {
    static void ReportOverload(IProducer& writer) {
        auto& producer = static_cast<TProducer&>(writer);
        TProducer::WrappedWriteSessionPtr session;
        {
            std::lock_guard guard(producer.GlobalLock);
            session = producer.SessionsWorker->GetWriteSession(0);
        }
        UNIT_ASSERT(session);

        auto impl = static_cast<TWriteSession&>(*session->Session).TryGetImpl();
        TWriteSessionImpl::THandleResult result;
        {
            std::lock_guard guard(impl->Lock);
            result = impl->OnErrorImpl({EStatus::OVERLOADED, "temporary overload"});
        }
        impl->ProcessHandleResult(result);
    }
};

namespace {

constexpr auto Timeout = TDuration::Seconds(15);

class TOverloadedWriteService final : public Ydb::Topic::V1::TopicService::Service {
    using TClientMessage = Ydb::Topic::StreamWriteMessage::FromClient;
    using TServerMessage = Ydb::Topic::StreamWriteMessage::FromServer;

public:
    grpc::Status DescribeTopic(grpc::ServerContext*, const Ydb::Topic::DescribeTopicRequest*,
                               Ydb::Topic::DescribeTopicResponse* response) override {
        Ydb::Topic::DescribeTopicResult result;
        result.add_partitions()->set_active(true);
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status StreamWrite(grpc::ServerContext*, grpc::ServerReaderWriter<TServerMessage, TClientMessage>* stream) override {
        TClientMessage request;
        if (!stream->Read(&request) || !request.has_init_request()) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Expected InitRequest");
        }

        TServerMessage response;
        response.set_status(Ydb::StatusIds::SUCCESS);
        response.mutable_init_response()->set_session_id("overloaded-writes");
        if (stream->Write(response) && stream->Read(&request) && request.has_write_request()) {
            response.Clear();
            // A third write fails immediately so a regression fails the assertion instead of timing out.
            response.set_status(++WriteAttempts <= 2 ? Ydb::StatusIds::OVERLOADED : Ydb::StatusIds::BAD_REQUEST);
            auto* issue = response.add_issues();
            issue->set_issue_code(Ydb::PersQueue::ErrorCode::OVERLOAD);
            issue->set_message("write quota exceeded");
            stream->Write(response);
        }
        return grpc::Status::OK;
    }

    std::atomic<size_t> WriteAttempts{0};
};

void WriteAndFlush(IProducer& producer) {
    UNIT_ASSERT(producer.Write(TWriteMessage("message")).IsQueued());
    auto flush = producer.Flush();
    UNIT_ASSERT_C(flush.Wait(Timeout), "Producer flush timed out");
    UNIT_ASSERT(flush.GetValue().IsSuccess());
}

std::shared_ptr<IProducer> StartProducer(const NTests::TTopicSdkTestSetup& setup, TProducerSettings settings) {
    settings.Path(setup.GetTopicPath()).Codec(ECodec::RAW);
    settings.ProducerIdPrefix("overload").AsyncExecutionMode(true);
    auto producer = setup.MakeClient().CreateProducer(settings);
    WriteAndFlush(*producer);
    return producer;
}

} // namespace

Y_UNIT_TEST_SUITE(ProducerRetryPolicy) {
    Y_UNIT_TEST(RetriesTemporaryOverload) {
        NTests::TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TProducerSettings settings;
        settings.RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(10)));
        auto producer = StartProducer(setup, settings);

        TProducerRetryPolicyTestHelper::ReportOverload(*producer);

        WriteAndFlush(*producer);
        UNIT_ASSERT_VALUES_EQUAL(producer->GetWriteStats().MessagesWritten, 2);
        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
    }

    Y_UNIT_TEST(OverloadWithoutRetryReturnsOriginalError) {
        NTests::TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto closed = NThreading::NewPromise<TSessionClosedEvent>();
        TProducerSettings settings;
        settings.RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
        settings.EventHandlers_.SessionClosedHandler(
            [closed](const TSessionClosedEvent& event) mutable { closed.TrySetValue(event); });
        auto producer = StartProducer(setup, settings);

        TProducerRetryPolicyTestHelper::ReportOverload(*producer);

        auto event = closed.GetFuture();
        UNIT_ASSERT_C(event.Wait(Timeout), "Producer did not report the session error");
        UNIT_ASSERT_VALUES_EQUAL(event.GetValue().GetStatus(), EStatus::OVERLOADED);
        UNIT_ASSERT_STRING_CONTAINS(event.GetValue().GetIssues().ToString(), "temporary overload");
    }

    Y_UNIT_TEST(WriteOverloadExhaustsRetriesAcrossReconnect) {
        TOverloadedWriteService service;
        const auto port = NTesting::GetFreePort();
        const std::string endpoint = "localhost:" + std::to_string(static_cast<ui16>(port));
        auto server = grpc::ServerBuilder()
                          .AddListeningPort(TString(endpoint), grpc::InsecureServerCredentials())
                          .RegisterService(&service)
                          .BuildAndStart();
        UNIT_ASSERT(server);
        Y_DEFER {
            server->Shutdown(std::chrono::system_clock::now());
            server->Wait();
        };

        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path("topic").Codec(ECodec::RAW);
        settings.ProducerIdPrefix("write-overload");
        settings.RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(10), TDuration::MilliSeconds(10), 1));
        auto producer = client.CreateProducer(settings);

        UNIT_ASSERT(producer->Write(TWriteMessage("message")).IsQueued());
        auto flush = producer->Flush();
        UNIT_ASSERT_C(flush.Wait(Timeout), "Producer flush timed out");
        const auto& result = flush.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(service.WriteAttempts.load(), 2u);
        UNIT_ASSERT(result.IsClosed());
        UNIT_ASSERT(result.ClosedDescription);
        UNIT_ASSERT_VALUES_EQUAL(result.ClosedDescription->GetStatus(), EStatus::OVERLOADED);
        UNIT_ASSERT(NStatusHelpers::StatusContainsIssueWithCode(*result.ClosedDescription, Ydb::PersQueue::ErrorCode::OVERLOAD));
    }
}

} // namespace NYdb::NTopic
