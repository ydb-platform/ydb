#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/adapters/executor/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/thread/pool.h>

#include <thread>

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

constexpr auto Timeout = TDuration::Seconds(30);

TContinuationToken WaitForWriteToken(IWriteSession& session) {
    while (true) {
        UNIT_ASSERT_C(session.WaitEvent().Wait(Timeout), "timeout waiting for write token");
        for (auto& event : session.GetEvents()) {
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&event)) {
                return std::move(ready->ContinuationToken);
            }
            if (auto* closed = std::get_if<TSessionClosedEvent>(&event)) {
                UNIT_FAIL("write session closed unexpectedly: " << closed->GetIssues().ToString());
            }
        }
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(WriteSessionFlush) {
    Y_UNIT_TEST(RawWritesWithExternalInlineExecutor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto pool = ::CreateThreadPool(1, 0);
        auto executor = NAdapters::CreateExternalThreadPoolExecutorAdapter(
            std::shared_ptr<IThreadPool>(pool.Release()));

        auto session = client.CreateSimpleBlockingWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .Codec(ECodec::RAW)
                .CompressionExecutor(executor));
        UNIT_ASSERT(session->Write("message", std::nullopt, std::nullopt, TDuration::Seconds(30)));
        UNIT_ASSERT(session->Close(TDuration::Seconds(30)));
    }

    Y_UNIT_TEST(RawWritesUseCompressionExecutor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        for (const bool runExecutor : {false, true}) {
            auto executor = CreateThreadPoolManagedExecutor(1);
            auto session = client.CreateSimpleBlockingWriteSession(
                TWriteSessionSettings()
                    .Path(setup.GetTopicPath())
                    .MessageGroupId(runExecutor ? "running-executor" : "held-executor")
                    .Codec(ECodec::RAW)
                    .CompressionExecutor(executor));

            for (const uint64_t seqNo : {2, 2, 1, 3}) {
                UNIT_ASSERT(session->Write("message", seqNo, std::nullopt, TDuration::Seconds(30)));
            }
            UNIT_ASSERT_VALUES_EQUAL(executor->GetPlannedCount(), 1);
            if (runExecutor) {
                executor->RunAllTasks();
            }
            UNIT_ASSERT(session->Close(TDuration::Seconds(30)));
            session.reset();
            executor->RunAllTasks();
            executor->Stop();
        }
    }

    Y_UNIT_TEST(FirstReadyHandlerSeesInitialSeqNo) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto entered = NThreading::NewPromise<void>();
        auto release = NThreading::NewPromise<void>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID);
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).ReadyToAcceptHandler(
            [entered, released = release.GetFuture()](TWriteSessionEvent::TReadyToAcceptEvent&) mutable {
                entered.TrySetValue();
                released.Wait(Timeout);
            });
        auto session = setup.MakeClient().CreateWriteSession(settings);
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        const bool seqNoReady = session->GetInitSeqNo().HasValue();
        release.SetValue();
        UNIT_ASSERT_C(seqNoReady, "initial sequence number was not ready when the first token was delivered");
    }

    Y_UNIT_TEST(AckHandlerCanReleaseLastWriteSessionOwner) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto owner = std::make_shared<std::shared_ptr<IWriteSession>>();
        auto allowRelease = NThreading::NewPromise<void>();
        auto handlerFinished = NThreading::NewPromise<bool>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID).Codec(ECodec::RAW);
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler(
            [slot = std::weak_ptr(owner), release = allowRelease.GetFuture(), handlerFinished](TWriteSessionEvent::TAcksEvent& event) mutable {
                if (auto owner = slot.lock(); owner && release.Wait(Timeout)) {
                    owner->reset();
                    handlerFinished.TrySetValue(event.Acks.size() == 1
                        && event.Acks.front().State == TWriteSessionEvent::TWriteAck::EES_WRITTEN);
                }
            });
        *owner = client.CreateWriteSession(settings);
        (*owner)->Write(WaitForWriteToken(**owner), "message");
        auto flush = (*owner)->Flush();
        allowRelease.SetValue();

        auto finished = handlerFinished.GetFuture();
        UNIT_ASSERT_C(finished.Wait(Timeout), "last owner could not be released inside the ack handler");
        UNIT_ASSERT(finished.GetValue());
        UNIT_ASSERT_C(flush.Wait(Timeout), "acknowledged write did not flush");
        UNIT_ASSERT(flush.GetValue());
    }

    Y_UNIT_TEST(SuccessfulCloseHandlerCanReenterFlush) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto handlerEntered = NThreading::NewPromise<EStatus>();
        auto reentryFinished = NThreading::NewPromise<void>();
        auto handlerFinished = NThreading::NewPromise<bool>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID);
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).SessionClosedHandler(
            [handlerEntered, reentered = reentryFinished.GetFuture(), handlerFinished](const TSessionClosedEvent& event) mutable {
                handlerEntered.TrySetValue(event.GetStatus());
                handlerFinished.TrySetValue(reentered.Wait(Timeout));
            });
        auto session = client.CreateWriteSession(settings);
        WaitForWriteToken(*session);
        auto closePromise = NThreading::NewPromise<bool>();
        auto closeResult = closePromise.GetFuture();
        std::jthread closing([session, closePromise]() mutable {
            closePromise.SetValue(session->Close(TDuration::Zero()));
        });

        auto entered = handlerEntered.GetFuture();
        UNIT_ASSERT_C(entered.Wait(Timeout), "close handler did not run");
        // The handler waits for this call; on regression its timeout releases Close.
        auto flush = session->Flush();
        reentryFinished.SetValue();

        auto finished = handlerFinished.GetFuture();
        UNIT_ASSERT_C(finished.Wait(Timeout), "close handler did not finish");
        UNIT_ASSERT_C(finished.GetValue(), "Flush could not reenter while the close handler was running");
        UNIT_ASSERT_VALUES_EQUAL(entered.GetValue(), EStatus::SUCCESS);
        UNIT_ASSERT_C(flush.Wait(Timeout), "Flush after close did not complete");
        UNIT_ASSERT(!flush.GetValue());
        UNIT_ASSERT_C(closeResult.Wait(Timeout), "Close did not return");
        UNIT_ASSERT(closeResult.GetValue());
    }

    Y_UNIT_TEST(CloseImmediatelyAfterFlush) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto client = setup.MakeClient();
        auto executor = CreateThreadPoolManagedExecutor(1);
        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .Codec(ECodec::GZIP)
                .CompressionExecutor(executor)
                .BatchFlushMessageCount(10)
                .BatchFlushInterval(TDuration::Hours(1)));

        session->Write(WaitForWriteToken(*session), "message");

        auto firstFlush = session->Flush();
        auto secondFlush = session->Flush();
        UNIT_ASSERT(!firstFlush.HasValue());
        auto subscriberEntered = NThreading::NewPromise<void>();
        auto reentryFinished = NThreading::NewPromise<void>();
        auto subscriberFinished = NThreading::NewPromise<bool>();
        firstFlush.Subscribe(
            [subscriberEntered, reentered = reentryFinished.GetFuture(), subscriberFinished](const NThreading::TFuture<bool>&) mutable {
                subscriberEntered.TrySetValue();
                subscriberFinished.TrySetValue(reentered.Wait(Timeout));
            });
        // Hold compression (not just the send task, which a session wakeup can bypass)
        // until the subscriber is installed.
        executor->RunAllTasks();

        UNIT_ASSERT_C(subscriberEntered.GetFuture().Wait(Timeout), "flush subscriber did not run");
        auto reentrantFlush = session->Flush();
        reentryFinished.SetValue();

        auto finished = subscriberFinished.GetFuture();
        UNIT_ASSERT_C(finished.Wait(Timeout), "flush subscriber did not finish");
        UNIT_ASSERT_C(finished.GetValue(), "Flush could not reenter while the subscriber was running");
        UNIT_ASSERT_C(firstFlush.Wait(Timeout), "first flush timed out");
        UNIT_ASSERT_C(secondFlush.Wait(Timeout), "second flush timed out");
        UNIT_ASSERT_C(reentrantFlush.Wait(Timeout), "reentrant flush timed out");
        UNIT_ASSERT(firstFlush.GetValue());
        UNIT_ASSERT(secondFlush.GetValue());
        UNIT_ASSERT(reentrantFlush.GetValue());
        UNIT_ASSERT(session->Close(TDuration::Zero()));
    }
}

} // namespace NYdb::NTopic::NTests
