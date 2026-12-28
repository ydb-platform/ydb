#pragma once

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/producer.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace NYdb::inline Dev::NTopic::NAckTest {
    constexpr auto Timeout = TDuration::Seconds(15);

    class TAckService final: public Ydb::Topic::V1::TopicService::Service {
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
            TServerMessage response;
            while (stream->Read(&request)) {
                response.set_status(Ydb::StatusIds::SUCCESS);
                if (request.has_init_request()) {
                    response.mutable_init_response()->set_session_id("ack-test");
                } else if (request.has_write_request()) {
                    WriteReceived.TrySetValue();
                    if (!AllowAck.GetFuture().Wait(Timeout)) {
                        return {grpc::StatusCode::DEADLINE_EXCEEDED, "Test did not release the ACK"};
                    }
                    for (const auto& message : request.write_request().messages()) {
                        auto* ack = response.mutable_write_response()->add_acks();
                        ack->set_seq_no(message.seq_no());
                        ack->mutable_written();
                    }
                    if (response.write_response().acks_size() < AcksPerResponse) {
                        continue;
                    }
                }
                if (!stream->Write(response)) {
                    break;
                }
                response.Clear();
            }
            return grpc::Status::OK;
        }

        NThreading::TPromise<void> WriteReceived = NThreading::NewPromise();
        NThreading::TPromise<void> AllowAck = NThreading::NewPromise();
        std::atomic<int> AcksPerResponse = 1;
    };

    struct TAckServer {
        TAckServer() {
            grpc::ServerBuilder builder;
            builder.AddListeningPort("localhost:0", grpc::InsecureServerCredentials(), &Port);
            Server = builder.RegisterService(&Service).BuildAndStart();
            UNIT_ASSERT(Server);
        }

        ~TAckServer() {
            Service.AllowAck.TrySetValue();
            Server->Shutdown(std::chrono::system_clock::now());
        }

        TDriverConfig Config() const {
            return TDriverConfig().SetEndpoint("localhost:" + std::to_string(Port)).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off).SetNetworkThreadsNum(1);
        }

        TAckService Service;
        int Port = 0;
        std::unique_ptr<grpc::Server> Server;
    };

    inline TWriteSessionSettings WriteSettings() {
        return TWriteSessionSettings().Path("topic").MessageGroupId("writer").DirectWriteToPartition(false).Codec(ECodec::RAW);
    }

    inline TProducerSettings ProducerSettings(const std::string& id) {
        TProducerSettings settings;
        settings.Path("topic").Codec(ECodec::RAW);
        return settings.ProducerIdPrefix(id);
    }

    inline TContinuationToken TakeToken(IWriteSession& session) {
        UNIT_ASSERT(session.WaitEvent().Wait(Timeout));
        auto event = session.GetEvent();
        UNIT_ASSERT(event && std::holds_alternative<TWriteSessionEvent::TReadyToAcceptEvent>(*event));
        return std::move(std::get<TWriteSessionEvent::TReadyToAcceptEvent>(*event).ContinuationToken);
    }

    // Keep the callback on the stack while another thread destroys or reenters
    // the session. A timeout breaks the deadlock on a regression.
    struct TCallbackBarrier {
        NThreading::TPromise<void> Entered = NThreading::NewPromise();
        NThreading::TPromise<void> Released = NThreading::NewPromise();
        NThreading::TPromise<bool> Finished = NThreading::NewPromise<bool>();

        void Block() {
            Entered.SetValue();
            Finished.SetValue(Released.GetFuture().Wait(Timeout));
        }

        template <class F>
        void Check(F&& action) {
            UNIT_ASSERT_C(Entered.GetFuture().Wait(Timeout), "Callback did not run");
            std::forward<F>(action)();
            Released.SetValue();
            UNIT_ASSERT_C(Finished.GetFuture().GetValue(Timeout), "Callback blocked session teardown or reentry");
        }
    };

    // Leave the session as the last owner of the driver's connections.
    inline std::shared_ptr<IWriteSession> CreateSession(TAckServer& server, const TWriteSessionSettings& settings, IExecutor::TPtr responses) {
        TDriver driver(server.Config().SetExecutor(std::move(responses)));
        return TTopicClient(driver).CreateWriteSession(settings);
    }

} // namespace NYdb::NTopic::NAckTest
