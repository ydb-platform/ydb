#include "ack_server.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>

#include <future>
#include <optional>

namespace NYdb::inline Dev::NTopic {
    using namespace NAckTest;

    namespace {
        void CheckReadyAfterCompression(IExecutor::TPtr executor, size_t memoryLimit) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto session = client.CreateWriteSession(WriteSettings().Codec(ECodec::GZIP).CompressionExecutor(executor).MaxMemoryUsage(memoryLimit));
            auto token = TakeToken(*session);
            TCallbackBarrier barrier;
            session->WaitEvent().Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            session->Write(std::move(token), std::string(65536, 'x'));
            barrier.Check([&] {
                auto event = session->GetEvent();
                UNIT_ASSERT(event && std::holds_alternative<TWriteSessionEvent::TReadyToAcceptEvent>(*event));
                session.reset();
            });
        }

        struct TDeferredExecutor final: IExecutor {
            void DoStart() override {
            }
            void Stop() override {
            }
            bool IsAsync() const override {
                return true;
            }
            void Post(TFunction&& task) override {
                Pending = std::move(task);
            }
            TFunction Pending;
        };

        class TFailingCredentials final: public ICredentialsProvider {
        public:
            std::string GetAuthInfo() const override {
                return "initial";
            }

            NThreading::TFuture<std::string> GetAuthInfoAsync() const override {
                if (!UsePending) {
                    return NThreading::MakeFuture(GetAuthInfo());
                }
                Requested.TrySetValue();
                return Pending.GetFuture();
            }

            bool IsValid() const override {
                return true;
            }

            std::atomic<bool> UsePending = false;
            mutable NThreading::TPromise<void> Requested = NThreading::NewPromise();
            NThreading::TPromise<std::string> Pending = NThreading::NewPromise<std::string>();
        };

        struct TCredentialsFactory final: ICredentialsProviderFactory {
            TCredentialsProviderPtr CreateProvider() const override {
                return Provider;
            }

            std::shared_ptr<TFailingCredentials> Provider = std::make_shared<TFailingCredentials>();
        };

        enum class ESendTrigger {
            Write,
            Flush,
            ChangeWriteContext,
        };

        void CheckSyncRefreshFailure(ESendTrigger trigger) {
            TAckServer server;
            auto credentials = std::make_shared<TCredentialsFactory>();
            TDriver driver(server.Config().SetCredentialsProviderFactory(credentials));
            TTopicClient client(driver);
            auto settings = WriteSettings().Codec(ECodec::GZIP).CompressionExecutor(CreateSyncExecutor());
            if (trigger != ESendTrigger::Write) {
                settings.Codec(ECodec::KAFKA_BATCH).BatchInnerCodec(ECodec::GZIP).BatchFlushMessageCount(10).BatchFlushInterval(TDuration::Hours(1));
            }
            auto session = client.CreateWriteSession(settings);
            if (trigger != ESendTrigger::Write) {
                session->Write(TakeToken(*session), "buffered");
            }
            auto token = TakeToken(*session);
            TCallbackBarrier barrier;
            session->WaitEvent().Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            credentials->Provider->Pending.SetException("refresh failed");
            credentials->Provider->UsePending = true;
            auto sent = std::async(std::launch::async, [&] {
                if (trigger == ESendTrigger::Flush) {
                    UNIT_ASSERT(!session->Flush().GetValue(Timeout));
                } else if (trigger == ESendTrigger::ChangeWriteContext) {
                    // A change of publication forces the previous batch to be sent first.
                    auto message = TWriteMessage("next").DeferredPublication(TDeferredPublication(42u));
                    session->Write(std::move(token), std::move(message));
                } else {
                    session->Write(std::move(token), "payload");
                }
            });
            barrier.Check([&] {
                auto event = session->GetEvent();
                UNIT_ASSERT(event && std::holds_alternative<TSessionClosedEvent>(*event));
                UNIT_ASSERT_VALUES_EQUAL(std::get<TSessionClosedEvent>(*event).GetStatus(), EStatus::CLIENT_UNAUTHENTICATED);
                UNIT_ASSERT(!session->Flush().GetValue(Timeout));
            });
            sent.get();
        }

        enum class ECredentialFailure {
            Refresh,
            DelayedRefresh,
            Connect,
            ConnectTimeout,
        };

        void CheckCredentialFailure(ECredentialFailure failure) {
            TAckServer server;
            auto credentials = std::make_shared<TCredentialsFactory>();
            auto& provider = *credentials->Provider;
            TDriver driver(server.Config().SetCredentialsProviderFactory(credentials));
            TTopicClient client(driver);
            const bool timeout = failure == ECredentialFailure::ConnectTimeout;
            const bool onConnect = timeout || failure == ECredentialFailure::Connect;
            provider.UsePending = onConnect;
            auto settings = WriteSettings().MaxMemoryUsage(1).RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
            if (timeout) {
                settings.ConnectTimeout(TDuration::Seconds(1));
            }
            auto session = client.CreateWriteSession(settings);
            std::optional<TContinuationToken> token;
            if (!onConnect) {
                token.emplace(TakeToken(*session));
            }
            TCallbackBarrier barrier;
            session->WaitEvent().Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            if (failure == ECredentialFailure::Refresh) {
                provider.Pending.SetException("refresh failed");
            }
            if (token) {
                provider.UsePending = true;
                session->Write(std::move(*token), "payload");
            }
            UNIT_ASSERT(provider.Requested.GetFuture().Wait(Timeout));
            if (failure == ECredentialFailure::DelayedRefresh) {
                // Flush takes the session lock, so the refresh has subscribed to
                // the pending credentials by the time we complete the promise.
                Y_UNUSED(session->Flush());
            }
            if (failure == ECredentialFailure::DelayedRefresh || failure == ECredentialFailure::Connect) {
                provider.Pending.SetException("refresh failed");
            }
            barrier.Check([&] {
                auto event = session->GetEvent();
                UNIT_ASSERT(event && std::holds_alternative<TSessionClosedEvent>(*event));
                UNIT_ASSERT_VALUES_EQUAL(std::get<TSessionClosedEvent>(*event).GetStatus(), timeout ? EStatus::TIMEOUT : EStatus::CLIENT_UNAUTHENTICATED);
                session.reset();
            });
            if (timeout) {
                provider.Pending.SetException("late credentials");
            }
        }
    } // namespace

    Y_UNIT_TEST_SUITE(TopicProducerTeardown) {
        Y_UNIT_TEST(CloseTimeoutFailsPendingFlush) {
            for (bool async : {false, true}) {
                TAckServer server;
                TDriver driver(server.Config());
                TTopicClient client(driver);
                auto settings = ProducerSettings("flush-timeout");
                settings.AsyncExecutionMode(async);
                auto closed = NThreading::NewPromise();
                settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).SessionClosedHandler([closed](const auto&) mutable {
                    closed.TrySetValue();
                });
                auto producer = client.CreateProducer(settings);
                UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
                auto flush = producer->Flush();
                UNIT_ASSERT(server.Service.WriteReceived.GetFuture().Wait(Timeout));
                UNIT_ASSERT(!flush.HasValue());
                UNIT_ASSERT(producer->Close(TDuration::MilliSeconds(100)).IsTimeout());
                UNIT_ASSERT(flush.GetValue(TDuration::Seconds(1)).IsClosed());
                server.Service.AllowAck.SetValue();
                UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(2)));
            }
        }

        Y_UNIT_TEST(FlushSubscriberCanReleaseProducerOnCloseTimeout) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto producer = client.CreateProducer(ProducerSettings("flush-release"));
            UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
            auto flush = producer->Flush();
            UNIT_ASSERT(server.Service.WriteReceived.GetFuture().Wait(Timeout));
            flush.Subscribe([&producer](const auto&) { producer.reset(); });
            UNIT_ASSERT(producer->Close(TDuration::MilliSeconds(100)).IsTimeout());
            UNIT_ASSERT(flush.GetValue(TDuration::Seconds(1)).IsClosed());
        }

        Y_UNIT_TEST(ReleasesLastProducerOwnerOnAck) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("ack-test");

            auto owner = std::make_shared<std::shared_ptr<IProducer>>();
            auto acked = NThreading::NewPromise();
            auto released = NThreading::NewPromise();
            {
                auto lifetime = std::shared_ptr<void>(nullptr, [released](void*) mutable { released.SetValue(); });
                auto first = settings;
                first.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
                first.EventHandlers_.AcksHandler([owner = std::weak_ptr(owner), lifetime, acked](auto&) mutable {
                    // Leave SubscribeToPartition holding the last reference on the gRPC thread.
                    if (auto slot = owner.lock()) {
                        slot->reset();
                        acked.SetValue();
                    }
                });
                *owner = client.CreateProducer(first);
            }
            UNIT_ASSERT((*owner)->Write(TWriteMessage("first")).IsQueued());
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT_C(acked.GetFuture().Wait(Timeout), "Producer did not receive the ACK");
            UNIT_ASSERT_C(released.GetFuture().Wait(Timeout), "Producer did not release its handlers after the ACK");

            auto nextAck = NThreading::NewPromise();
            settings.EventHandlers_.AcksHandler([nextAck](auto&) mutable { nextAck.SetValue(); });
            auto next = client.CreateProducer(settings);
            UNIT_ASSERT(next->Write(TWriteMessage("second")).IsQueued());
            UNIT_ASSERT(next->Flush().GetValue(Timeout).IsSuccess());
            UNIT_ASSERT(nextAck.GetFuture().Wait(Timeout));
            UNIT_ASSERT_VALUES_EQUAL(next->GetWriteStats().MessagesWritten, 1u);
        }

        Y_UNIT_TEST(ReleasesSessionInReadyAfterSyncCompression) {
            CheckReadyAfterCompression(CreateSyncExecutor(), 8192);
        }

        Y_UNIT_TEST(ReleasesSessionInReadyAfterAsyncCompression) {
            CheckReadyAfterCompression(CreateThreadPoolExecutor(1), 8192);
        }

        Y_UNIT_TEST(ReleasesSessionInReadyAfterWriteRequest) {
            // The compressed block fits, but the block plus the gRPC request does
            // not. Only completion of the write can issue a token before the ACK.
            CheckReadyAfterCompression(CreateSyncExecutor(), 128);
        }

        Y_UNIT_TEST(ReleasesSessionInAckHandler) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            TCallbackBarrier barrier;
            auto settings = WriteSettings();
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
            settings.EventHandlers_.AcksHandler([barrier](auto&) mutable { barrier.Block(); });
            auto session = client.CreateWriteSession(settings);
            session->Write(TakeToken(*session), "payload");
            server.Service.AllowAck.SetValue();
            barrier.Check([&] { session.reset(); });
        }

        Y_UNIT_TEST(ReentersSessionFromCloseWaiter) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto session = client.CreateWriteSession(WriteSettings());
            Y_UNUSED(TakeToken(*session));
            TCallbackBarrier barrier;
            session->WaitEvent().Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            auto closed = std::async(std::launch::async, [session] { return session->Close(TDuration::Zero()); });
            barrier.Check([&] { UNIT_ASSERT(!session->Flush().GetValue(Timeout)); });
            UNIT_ASSERT(closed.get());
        }

        Y_UNIT_TEST(SkipsQueuedHandlerAfterSessionDestruction) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto executor = std::make_shared<TDeferredExecutor>();
            bool called = false;
            auto settings = WriteSettings();
            settings.EventHandlers_.HandlersExecutor(executor);
            settings.EventHandlers_.SessionClosedHandler([&](const auto&) { called = true; });
            auto session = client.CreateWriteSession(settings);
            Y_UNUSED(TakeToken(*session));
            UNIT_ASSERT(session->Close(TDuration::Zero()));
            UNIT_ASSERT(executor->Pending);
            session.reset();
            executor->Pending();
            UNIT_ASSERT(!called);
        }

        Y_UNIT_TEST(ReleasesSessionOnCredentialRefreshFailure) {
            CheckCredentialFailure(ECredentialFailure::Refresh);
        }

        Y_UNIT_TEST(RefreshFailureInsideWrite) {
            CheckSyncRefreshFailure(ESendTrigger::Write);
        }

        Y_UNIT_TEST(RefreshFailureInsideFlush) {
            CheckSyncRefreshFailure(ESendTrigger::Flush);
        }

        Y_UNIT_TEST(RefreshFailureOnWriteContextChange) {
            CheckSyncRefreshFailure(ESendTrigger::ChangeWriteContext);
        }

        Y_UNIT_TEST(ReleasesSessionOnDelayedCredentialRefreshFailure) {
            CheckCredentialFailure(ECredentialFailure::DelayedRefresh);
        }

        Y_UNIT_TEST(ReleasesSessionOnConnectFailure) {
            CheckCredentialFailure(ECredentialFailure::Connect);
        }

        Y_UNIT_TEST(ReleasesSessionOnConnectTimeout) {
            CheckCredentialFailure(ECredentialFailure::ConnectTimeout);
        }
    } // Y_UNIT_TEST_SUITE(TopicProducerTeardown)
} // namespace NYdb::NTopic
