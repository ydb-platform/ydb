#include "ack_server.h"

namespace NYdb::inline Dev::NTopic {
    using namespace NAckTest;

    namespace {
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
    } // namespace

    Y_UNIT_TEST_SUITE(TopicProducerClose) {
        Y_UNIT_TEST(CloseTimeoutFinishesPendingFlushAndNotifiesHandler) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("timeout");
            auto closed = NThreading::NewPromise();
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).SessionClosedHandler([closed](const auto&) mutable {
                closed.SetValue();
            });
            auto producer = client.CreateProducer(settings);
            UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
            auto flush = producer->Flush();
            UNIT_ASSERT(producer->Close(TDuration::MilliSeconds(100)).IsTimeout());
            UNIT_ASSERT(closed.GetFuture().HasValue());
            UNIT_ASSERT(flush.HasValue() && flush.GetValue().IsClosed());
        }

        void CheckCloseFromSyncAck(bool writeAgain) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("close-in-ack");
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
            auto closed = NThreading::NewPromise<bool>();
            std::shared_ptr<IProducer> producer;
            NThreading::TFuture<TFlushResult> flush;
            settings.EventHandlers_.CommonHandler([&producer, &flush, closed, writeAgain](auto& event) mutable {
                if (!std::holds_alternative<TWriteSessionEvent::TAcksEvent>(event)) {
                    return;
                }
                if (writeAgain && !producer->Write(TWriteMessage("pending")).IsQueued()) {
                    closed.SetValue(false);
                    return;
                }
                flush = producer->Flush();
                auto result = producer->Close(Timeout * 2);
                closed.SetValue(writeAgain ? result.IsTimeout() : result.IsSuccess());
            });
            producer = client.CreateProducer(settings);
            UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
            UNIT_ASSERT_VALUES_EQUAL(flush.GetValue(Timeout).IsClosed(), writeAgain);
        }

        Y_UNIT_TEST(ClosesProducerFromSyncAck) {
            CheckCloseFromSyncAck(false);
        }

        Y_UNIT_TEST(FlushFailsForPendingWriteOnReentrantClose) {
            CheckCloseFromSyncAck(true);
        }

        Y_UNIT_TEST(BoundedHandlerPoolCanDeliverAcksConcurrently) {
            TAckServer server;
            server.Service.AcksPerResponse = 2;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("parallel-acks");
            settings.EventHandlers_.HandlersExecutor(CreateThreadPoolExecutor(2, 1));
            TCallbackBarrier barrier;
            settings.EventHandlers_.AcksHandler([barrier](auto& event) mutable {
                if (event.Acks.front().SeqNo == 1) {
                    barrier.Block();
                } else {
                    barrier.Released.SetValue();
                }
            });
            auto producer = client.CreateProducer(settings);
            UNIT_ASSERT(producer->Write(TWriteMessage("first")).IsQueued());
            UNIT_ASSERT(producer->Write(TWriteMessage("second")).IsQueued());
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(barrier.Finished.GetFuture().GetValue(Timeout * 2));
        }

        Y_UNIT_TEST(ClosesProducerFromNestedCallback) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("second");
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
            auto closed = NThreading::NewPromise<bool>();
            std::shared_ptr<IProducer> first;
            settings.EventHandlers_.SessionClosedHandler([&first, closed](const auto&) mutable {
                closed.SetValue(first->Close(Timeout * 2).IsSuccess());
            });
            auto second = client.CreateProducer(settings);
            settings.EventHandlers_.SessionClosedHandler({});
            settings.EventHandlers_.AcksHandler([second](auto&) { Y_UNUSED(second->Close()); });
            first = client.CreateProducer(settings.ProducerIdPrefix("first"));
            UNIT_ASSERT(first->Write(TWriteMessage("payload")).IsQueued());
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
        }

        Y_UNIT_TEST(ReleasesProducerOnMainWorker) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto owner = std::make_shared<std::shared_ptr<IProducer>>();
            auto written = NThreading::NewPromise();
            auto released = NThreading::NewPromise();
            {
                auto lifetime = std::shared_ptr<void>(nullptr, [released](void*) mutable { released.SetValue(); });
                auto settings = ProducerSettings("async-teardown").AsyncExecutionMode(true);
                settings.PartitioningKeyHasher([owner = std::weak_ptr(owner), written, lifetime](std::string_view key) {
                    if (auto slot = owner.lock(); slot && written.GetFuture().Wait(Timeout)) {
                        Y_UNUSED((*slot)->Flush());
                        slot->reset();
                    }
                    return std::string(key);
                });
                *owner = client.CreateProducer(settings);
            }
            UNIT_ASSERT((*owner)->Write(TWriteMessage("payload")).IsQueued());
            written.SetValue();
            UNIT_ASSERT_C(released.GetFuture().Wait(Timeout), "Producer blocked its own main worker");
        }

        Y_UNIT_TEST(ReleasesProducerFromAsyncAck) {
            TAckServer server;
            TDriver driver(server.Config());
            auto executor = CreateThreadPoolExecutor(1, 1);
            TTopicClient client(driver, TTopicClientSettings().DefaultHandlersExecutor(executor));
            auto settings = ProducerSettings("destroy-in-ack");
            TCallbackBarrier barrier;
            auto released = NThreading::NewPromise();
            auto drained = NThreading::NewPromise();
            auto closed = NThreading::NewPromise();
            settings.EventHandlers_.SessionClosedHandler([closed](const auto&) mutable { closed.SetValue(); });
            auto owner = std::make_shared<std::shared_ptr<IProducer>>();
            settings.EventHandlers_.AcksHandler([owner = std::weak_ptr(owner), barrier, released](auto&) mutable {
                barrier.Block();
                if (auto slot = owner.lock()) {
                    slot->reset();
                    released.SetValue();
                }
            });
            *owner = client.CreateProducer(settings);
            UNIT_ASSERT((*owner)->Write(TWriteMessage("payload")).IsQueued());
            server.Service.AllowAck.SetValue();
            barrier.Check([&] {
                // The only gRPC thread has left SubscribeToPartition once it serves this session.
                auto next = client.CreateWriteSession(WriteSettings());
                Y_UNUSED(TakeToken(*next));
                executor->Post([drained]() mutable { drained.SetValue(); });
            });
            UNIT_ASSERT_C(released.GetFuture().Wait(Timeout), "Producer stopped its own handler executor");
            UNIT_ASSERT(drained.GetFuture().Wait(Timeout));
            UNIT_ASSERT(closed.GetFuture().Wait(Timeout));
        }

        Y_UNIT_TEST(QueuedCloseDoesNotOwnExecutor) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            std::weak_ptr<IExecutor> pending;
            {
                auto executor = std::make_shared<TDeferredExecutor>();
                pending = executor;
                auto settings = ProducerSettings("queued-close");
                settings.EventHandlers_.HandlersExecutor(executor).SessionClosedHandler([](const auto&) {});
                UNIT_ASSERT(client.CreateProducer(settings)->Close(Timeout).IsSuccess());
                UNIT_ASSERT(executor->Pending);
            }
            UNIT_ASSERT(pending.expired());
        }
    } // Y_UNIT_TEST_SUITE(TopicProducerClose)
} // namespace NYdb::NTopic
