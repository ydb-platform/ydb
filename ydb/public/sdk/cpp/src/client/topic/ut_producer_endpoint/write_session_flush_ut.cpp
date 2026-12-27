#include "ack_server.h"

#include <ydb/public/sdk/cpp/src/client/topic/impl/deferred_publication_ack_tracker.h>

#include <future>

namespace NYdb::inline Dev::NTopic {
    using namespace NAckTest;

    Y_UNIT_TEST_SUITE(TopicWriteSessionFlush) {
        Y_UNIT_TEST(ReentersFlushOnDriverStop) {
            TAckServer server;
            TDriver driver(server.Config().SetExecutor(CreateSyncExecutor()));
            TTopicClient client(driver);
            auto session = client.CreateWriteSession(WriteSettings().RetryPolicy(
                IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(10), TDuration::MilliSeconds(10))));
            session->Write(TakeToken(*session), "payload");
            auto flush = session->Flush();
            TCallbackBarrier barrier;
            flush.Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            auto stopped = std::async(std::launch::async, [&] { driver.Stop(true); });
            barrier.Check([&] { UNIT_ASSERT(!session->Flush().GetValue(Timeout)); });
            stopped.get();
            UNIT_ASSERT(!flush.GetValue(Timeout));
        }

        void CheckAckWaiter(TAckServer& server, IWriteSession& session, TAsyncStatus status) {
            TCallbackBarrier barrier;
            status.Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            server.Service.AllowAck.SetValue();
            barrier.Check([&] { UNIT_ASSERT(session.Flush().GetValue(Timeout)); });
            UNIT_ASSERT(status.GetValue(Timeout).IsSuccess());
        }

        Y_UNIT_TEST(ReentersFlushFromDeferredPublication) {
            TAckServer server;
            auto session = CreateSession(server, WriteSettings(), nullptr);
            TDeferredPublication publication(42u);
            auto message = TWriteMessage("payload").DeferredPublication(publication);
            session->Write(TakeToken(*session), std::move(message));
            CheckAckWaiter(server, *session, TDeferredPublication::TAccess::AckState(publication)->WaitAllAcks());
        }

        Y_UNIT_TEST(ReentersFlushFromTransactionCommit) {
            struct TTransaction final: TTransactionBase {
                TTransaction() {
                    SessionId_ = &SessionId;
                    TxId_ = &TxId;
                }
                void AddPrecommitCallback(TPrecommitTransactionCallback cb) override {
                    Commit = std::move(cb);
                }
                void AddOnFailureCallback(TOnFailureTransactionCallback) override {
                }
                std::string SessionId = "session";
                std::string TxId = "tx";
                TPrecommitTransactionCallback Commit;
            } tx;
            TAckServer server;
            server.Service.AcksPerResponse = 2;
            auto session = CreateSession(server, WriteSettings(), CreateSyncExecutor());
            session->Write(TakeToken(*session), TWriteMessage("first"), &tx);
            auto first = session->Flush();
            session->Write(TakeToken(*session), TWriteMessage("payload"), &tx);
            auto commit = tx.Commit();
            auto ordered = commit.Apply([first](const auto&) { return first.HasValue(); });
            CheckAckWaiter(server, *session, commit);
            UNIT_ASSERT(ordered.GetValue(Timeout));
        }

        Y_UNIT_TEST(ReentersFlushFromInlineResponse) {
            TAckServer server;
            auto session = CreateSession(server, WriteSettings(), CreateSyncExecutor());
            session->Write(TakeToken(*session), "payload");
            auto flush = session->Flush();
            TCallbackBarrier barrier;
            flush.Subscribe([barrier](const auto&) mutable { barrier.Block(); });
            server.Service.AllowAck.SetValue();
            barrier.Check([&] { UNIT_ASSERT(session->Flush().GetValue(Timeout)); });
            UNIT_ASSERT(flush.GetValue(Timeout));
        }

        Y_UNIT_TEST(InlineAckCanWaitForEarlierFlush) {
            TAckServer server;
            auto settings = WriteSettings();
            NThreading::TFuture<bool> flush;
            auto ready = NThreading::NewPromise<bool>();
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([&flush, ready](auto&) mutable {
                ready.SetValue(flush.HasValue() && flush.GetValue());
            });
            auto session = CreateSession(server, settings, CreateSyncExecutor());
            session->Write(TakeToken(*session), "payload");
            flush = session->Flush();
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(ready.GetFuture().GetValue(Timeout));
        }

        Y_UNIT_TEST(FlushSubscriberCanCloseWithoutLosingAck) {
            TAckServer server;
            server.Service.AcksPerResponse = 2;
            auto settings = WriteSettings();
            NThreading::TFuture<bool> second;
            auto acked = NThreading::NewPromise<bool>();
            settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([acked, &second](auto& event) mutable {
                acked.SetValue(event.Acks.size() == 2 && second.HasValue());
            });
            auto session = CreateSession(server, settings, CreateSyncExecutor());
            session->Write(TakeToken(*session), "first");
            auto first = session->Flush();
            session->Write(TakeToken(*session), "second");
            second = session->Flush();
            auto closed = NThreading::NewPromise<bool>();
            first.Subscribe([session, closed](const auto& result) mutable {
                closed.SetValue(result.GetValue() && session->Close());
            });
            server.Service.AllowAck.SetValue();
            UNIT_ASSERT(closed.GetFuture().GetValue(Timeout));
            UNIT_ASSERT(acked.GetFuture().GetValue(Timeout));
        }
    } // Y_UNIT_TEST_SUITE(TopicWriteSessionFlush)
} // namespace NYdb::NTopic
