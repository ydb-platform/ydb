#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/system/tempfile.h>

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
enum class ETeardownFailure { DescribeError, MissingLocation, StreamFinish, MissingStreamPayload };

class TOverloadedWriteService : public Ydb::Topic::V1::TopicService::Service {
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
            ++WriteAttempts;
            if (Failure == ETeardownFailure::StreamFinish) {
                return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "stream finished after write");
            }
            response.Clear();
            if (Failure == ETeardownFailure::MissingStreamPayload) {
                response.add_issues()->set_message("missing stream payload");
                stream->Write(response);
                return grpc::Status::OK;
            }
            // A third write fails immediately so a regression fails the assertion instead of timing out.
            response.set_status(WriteAttempts <= 2 ? Ydb::StatusIds::OVERLOADED : Ydb::StatusIds::BAD_REQUEST);
            auto* issue = response.add_issues();
            issue->set_issue_code(Ydb::PersQueue::ErrorCode::OVERLOAD);
            issue->set_message("write quota exceeded");
            stream->Write(response);
        }
        return grpc::Status::OK;
    }

    std::atomic<size_t> WriteAttempts{0};
    ETeardownFailure Failure = ETeardownFailure::DescribeError;
};

class TFailingDescribePartitionService final : public TOverloadedWriteService {
public:
    grpc::Status DescribePartition(grpc::ServerContext*, const Ydb::Topic::DescribePartitionRequest* request,
                                   Ydb::Topic::DescribePartitionResponse* response) override {
        if (!AllowFailure.GetFuture().Wait(Timeout)) {
            return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "Test did not release DescribePartition");
        }
        if (Failure == ETeardownFailure::StreamFinish || Failure == ETeardownFailure::MissingStreamPayload) {
            return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Use indirect write");
        }
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        if (Failure == ETeardownFailure::MissingLocation) {
            Ydb::Topic::DescribePartitionResult result;
            result.mutable_partition()->set_partition_id(request->partition_id());
            operation->set_status(Ydb::StatusIds::SUCCESS);
            operation->mutable_result()->PackFrom(result);
        } else {
            operation->set_status(Ydb::StatusIds::BAD_REQUEST);
        }
        return grpc::Status::OK;
    }

    NThreading::TPromise<void> AllowFailure = NThreading::NewPromise<void>();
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
    static void CheckProducerTeardown(ETeardownFailure failure, EStatus expectedStatus) {
        TFailingDescribePartitionService service;
        service.Failure = failure;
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

        TTempFileHandle log;
        TDriverConfig config;
        config.SetEndpoint(endpoint).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off);
        config.SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend(log.Name(), TLOG_ERR).Release()));
        TDriver driver(config);
        TTopicClient client(driver);
        auto owner = std::make_shared<std::shared_ptr<IProducer>>();
        auto closed = NThreading::NewPromise<TSessionClosedEvent>();
        auto destroyed = NThreading::NewPromise<void>();
        {
            auto lifetime = std::shared_ptr<void>(nullptr, [destroyed](void*) mutable { destroyed.TrySetValue(); });
            TProducerSettings settings;
            settings.Path("topic").Codec(ECodec::RAW);
            settings.ProducerIdPrefix("describe-error");
            // Allow direct-write fallback to establish the stream in the finish case.
            settings.RetryPolicy(failure == ETeardownFailure::StreamFinish || failure == ETeardownFailure::MissingStreamPayload
                ? IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(10), TDuration::MilliSeconds(10), 1)
                : IRetryPolicy::GetNoRetryPolicy());
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
            settings.EventHandlers_.SessionClosedHandler(
                [owner = std::weak_ptr(owner), closed, lifetime](const TSessionClosedEvent& event) mutable {
                    Y_UNUSED(lifetime);
                    if (auto slot = owner.lock()) {
                        slot->reset();
                    }
                    closed.TrySetValue(event);
                });
            *owner = client.CreateProducer(settings);
        }

        UNIT_ASSERT((*owner)->Write(TWriteMessage("message")).IsQueued());
        service.AllowFailure.SetValue();
        auto status = closed.GetFuture();
        UNIT_ASSERT_C(status.Wait(Timeout), "Producer did not report the session error");
        UNIT_ASSERT_VALUES_EQUAL(status.GetValue().GetStatus(), expectedStatus);
        if (failure == ETeardownFailure::StreamFinish || failure == ETeardownFailure::MissingStreamPayload) {
            UNIT_ASSERT_VALUES_EQUAL(service.WriteAttempts.load(), 1u);
            UNIT_ASSERT_STRING_CONTAINS(status.GetValue().GetIssues().ToString(),
                failure == ETeardownFailure::StreamFinish ? "stream finished after write" : "missing stream payload");
        }
        UNIT_ASSERT_C(destroyed.GetFuture().Wait(Timeout), "Producer did not release its handlers");
        if (failure == ETeardownFailure::StreamFinish) {
            UNIT_ASSERT_STRING_CONTAINS(TFileInput(log.Name()).ReadAll(), "stream finished after write");
        }
    }

    Y_UNIT_TEST(ReleasesLastProducerOwnerOnDescribePartitionError) {
        CheckProducerTeardown(ETeardownFailure::DescribeError, EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST(ReleasesLastProducerOwnerOnMissingPartitionLocation) {
        CheckProducerTeardown(ETeardownFailure::MissingLocation, EStatus::INTERNAL_ERROR);
    }

    Y_UNIT_TEST(ReleasesLastProducerOwnerOnStreamWriteFinishError) {
        CheckProducerTeardown(ETeardownFailure::StreamFinish, EStatus::CLIENT_UNAUTHENTICATED);
    }

    Y_UNIT_TEST(ReleasesLastProducerOwnerOnMissingStreamPayload) {
        CheckProducerTeardown(ETeardownFailure::MissingStreamPayload, EStatus::STATUS_UNDEFINED);
    }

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
