#include "ack_server.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>

#include <thread>

namespace NYdb::inline Dev::NTopic {
    using namespace NAckTest;

    Y_UNIT_TEST_SUITE(TopicProducerSharedPool) {
        Y_UNIT_TEST(CompressionUsesSharedBoundedPool) {
            struct TProbeCodec final: ICodec {
                mutable NThreading::TPromise<std::thread::id> Thread = NThreading::NewPromise<std::thread::id>();
                std::string Decompress(const std::string& data) const override {
                    return Gzip->Decompress(data);
                }
                std::unique_ptr<IOutputStream> CreateCoder(TBuffer& data, int quality) const override {
                    Thread.TrySetValue(std::this_thread::get_id());
                    return Gzip->CreateCoder(data, quality);
                }
                const ICodec* Gzip = TCodecMap::GetTheCodecMap().GetOrThrow(static_cast<ui32>(ECodec::GZIP));
            };
            auto codec = std::make_unique<TProbeCodec>();
            auto compressed = codec->Thread.GetFuture();
            TCodecMap::GetTheCodecMap().Set(static_cast<ui32>(ECodec::CUSTOM), std::move(codec));
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto executor = CreateThreadPoolExecutor(1, 1);
            auto settings = ProducerSettings("compression-thread");
            settings.Codec(ECodec::CUSTOM).CompressionExecutor(executor);
            settings.EventHandlers_.HandlersExecutor(executor);
            auto producer = client.CreateProducer(settings);
            auto worker = NThreading::NewPromise<std::thread::id>();
            executor->Post([worker]() mutable { worker.SetValue(std::this_thread::get_id()); });
            UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(producer->Flush().GetValue(Timeout).IsSuccess());
            UNIT_ASSERT(compressed.GetValue(Timeout) == worker.GetFuture().GetValue(Timeout));
        }

        enum class EAckPool { Separate, Shared, Adaptive, SharedTwoWorkers, BoundedTwoWorkers, SharedFull, BusyTwoWorkers };

        void CheckCloseFromAsyncAck(ECodec codec, EAckPool pool, bool background = false) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("async-close");
            const bool full = pool == EAckPool::SharedFull || pool == EAckPool::BusyTwoWorkers;
            const bool twoWorkers = pool == EAckPool::SharedTwoWorkers || pool == EAckPool::BusyTwoWorkers || pool == EAckPool::BoundedTwoWorkers;
            const bool expectTimeout = codec == ECodec::GZIP && (pool == EAckPool::Shared || full);
            auto executor = CreateThreadPoolExecutor(pool == EAckPool::Adaptive ? 0 : (twoWorkers ? 2 : 1), full || pool == EAckPool::BoundedTwoWorkers ? 1 : 0);
            settings.EventHandlers_.HandlersExecutor(executor);
            settings.Codec(codec);
            settings.AsyncExecutionMode(background);
            if (pool != EAckPool::Separate) {
                settings.CompressionExecutor(executor);
            }
            auto secondStarted = NThreading::NewPromise();
            auto secondAck = NThreading::NewPromise();
            auto closedAfterAck = NThreading::NewPromise<bool>();
            if (full) {
                settings.EventHandlers_.SessionClosedHandler([secondAck, closedAfterAck](const auto&) mutable {
                    closedAfterAck.SetValue(secondAck.GetFuture().HasValue());
                });
            }
            auto closed = NThreading::NewPromise<bool>();
            auto owner = std::make_shared<std::shared_ptr<IProducer>>();
            TCallbackBarrier barrier;
            settings.PartitioningKeyHasher([owner = std::weak_ptr(owner), secondStarted](std::string_view key) mutable {
                if (key == "second") {
                    secondStarted.TrySetValue();
                }
                if (auto slot = owner.lock()) {
                    Y_UNUSED((*slot)->Flush());
                }
                return std::string(key);
            });
            settings.EventHandlers_.AcksHandler([owner = std::weak_ptr(owner), closed, barrier, pool, expectTimeout, secondStarted, secondAck](auto& event) mutable {
                if (event.Acks.front().SeqNo == 1) {
                    barrier.Block();
                    if (auto slot = owner.lock()) {
                        auto& producer = *slot;
                        if (!producer->Write(TWriteMessage("second", "payload")).IsQueued() || !secondStarted.GetFuture().Wait(Timeout)) {
                            closed.SetValue(false);
                            return;
                        }
                        if (!expectTimeout && pool == EAckPool::BusyTwoWorkers && !producer->Flush().GetValue(Timeout * 2).IsSuccess()) {
                            closed.SetValue(false);
                            return;
                        }
                        auto result = producer->Close(Timeout * 2);
                        closed.SetValue(expectTimeout ? result.IsTimeout() : result.IsSuccess());
                    }
                } else {
                    secondAck.TrySetValue();
                }
            });
            *owner = client.CreateProducer(settings);
            UNIT_ASSERT((*owner)->Write(TWriteMessage("first")).IsQueued());
            server.Service.AllowAck.SetValue();
            barrier.Check([&] {
                Y_UNUSED(TakeToken(*client.CreateWriteSession(WriteSettings())));
                if (pool == EAckPool::BusyTwoWorkers) {
                    auto busy = NThreading::NewPromise();
                    executor->Post([busy, closed]() mutable {
                        busy.SetValue();
                        closed.GetFuture().Wait(Timeout * 2);
                    });
                    UNIT_ASSERT(busy.GetFuture().Wait(Timeout));
                }
                if (full) {
                    executor->Post([] {});
                }
            });
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
            if (expectTimeout) {
                UNIT_ASSERT(!secondAck.GetFuture().HasValue());
            } else if (full) {
                UNIT_ASSERT(closedAfterAck.GetFuture().GetValue(Timeout));
            }
        }

        Y_UNIT_TEST(AsyncAckCanWriteAndDrainBeforeClose) {
            CheckCloseFromAsyncAck(ECodec::RAW, EAckPool::Separate);
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::Separate);
        }

        Y_UNIT_TEST(CloseFromAckOnCompressionPool) {
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::Shared);
        }

        Y_UNIT_TEST(SharedCompressionPoolCanDrainWithFreeWorker) {
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::SharedTwoWorkers);
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::BoundedTwoWorkers);
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::Adaptive);
        }

        Y_UNIT_TEST(FlushFromAckOnBusyCompressionPool) {
            CheckCloseFromAsyncAck(ECodec::RAW, EAckPool::BusyTwoWorkers);
        }

        Y_UNIT_TEST(RawAckCanDrainOnCompressionPool) {
            CheckCloseFromAsyncAck(ECodec::RAW, EAckPool::Shared);
        }

        Y_UNIT_TEST(WriteFromAckOnFullCompressionPool) {
            CheckCloseFromAsyncAck(ECodec::RAW, EAckPool::SharedFull);
        }

        Y_UNIT_TEST(CompressFromAckOnFullCompressionPool) {
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::SharedFull);
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::SharedFull, /*background=*/true);
        }

        Y_UNIT_TEST(CloseFromAckWithBothWorkersBusy) {
            CheckCloseFromAsyncAck(ECodec::GZIP, EAckPool::BusyTwoWorkers);
        }

        Y_UNIT_TEST(ClosesProducerFromFullHandlerQueue) {
            TAckServer server;
            server.Service.AcksPerResponse = 3;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("full-queue");
            settings.EventHandlers_.HandlersExecutor(CreateThreadPoolExecutor(1, 1));
            auto closed = NThreading::NewPromise<bool>();
            std::shared_ptr<IProducer> producer;
            settings.EventHandlers_.AcksHandler([&producer, closed](auto& event) mutable {
                if (event.Acks.front().SeqNo == 1) {
                    closed.SetValue(producer->Close(Timeout * 2).IsSuccess());
                }
            });
            producer = client.CreateProducer(settings);
            for (int i = 0; i < 3; ++i) {
                UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
            }
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
        }

        Y_UNIT_TEST(FullHandlerQueueSurvivesDriverStop) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("stop");
            auto executor = CreateThreadPoolExecutor(1, 1);
            auto acked = NThreading::NewPromise();
            auto closed = NThreading::NewPromise<bool>();
            settings.EventHandlers_.HandlersExecutor(executor)
                .AcksHandler([acked](auto&) mutable { acked.SetValue(); })
                .SessionClosedHandler([closed, acked](const auto&) mutable { closed.SetValue(acked.GetFuture().HasValue()); });
            auto producer = client.CreateProducer(settings);
            TCallbackBarrier barrier;
            executor->Post([barrier]() mutable { barrier.Block(); });
            barrier.Check([&] {
                executor->Post([] {});
                UNIT_ASSERT(producer->Write(TWriteMessage("payload")).IsQueued());
                server.Service.AllowAck.SetValue();
                UNIT_ASSERT(producer->Flush().GetValue(Timeout).IsSuccess());
                UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
                driver.Stop(true);
                producer.reset();
            });
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
        }

        Y_UNIT_TEST(CloseWithNoPendingHandlerOnFullQueue) {
            TAckServer server;
            TDriver driver(server.Config());
            TTopicClient client(driver);
            auto settings = ProducerSettings("nested-close");
            auto executor = CreateThreadPoolExecutor(1, 1);
            auto returned = NThreading::NewPromise();
            auto notified = NThreading::NewPromise<bool>();
            settings.EventHandlers_.HandlersExecutor(executor).SessionClosedHandler([notified, returned](const auto&) mutable {
                notified.SetValue(returned.GetFuture().HasValue());
            });
            auto producer = client.CreateProducer(settings);
            executor->Post([executor, producer, returned]() mutable {
                executor->Post([] {});
                Y_UNUSED(producer->Close());
                returned.SetValue();
            });
            UNIT_ASSERT(notified.GetFuture().GetValue(Timeout));
        }
    } // Y_UNIT_TEST_SUITE(TopicProducerSharedPool)
} // namespace NYdb::NTopic
