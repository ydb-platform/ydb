#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/write_session.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <atomic>
#include <cstdlib>
#include <memory>
#include <thread>

namespace NYdb::inline Dev::NTopic {

struct TWriteSessionConnectTestHelper {
    static auto GetProcessor(IWriteSession& writer) {
        auto impl = static_cast<TWriteSession&>(writer).TryGetImpl();
        std::lock_guard guard(impl->Lock);
        return impl->Processor;
    }
};

} // namespace NYdb::NTopic

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

void StopDriverOrFail(TDriver& driver, TDuration timeout = TDuration::Seconds(15)) {
    auto done = NThreading::NewPromise();
    std::thread stopper([&driver, done]() mutable {
        driver.Stop(true);
        done.SetValue();
    });
    if (!done.GetFuture().Wait(timeout)) {
        stopper.detach();
        UNIT_FAIL("TDriver::Stop(true) did not return in " << timeout);
    }
    stopper.join();
}

// Blocks inside CompressWriteBlock so the test can destroy the client while the
// compression task is still running on the default executor.
class TBlockingGzipCodec final : public ICodec {
public:
    TBlockingGzipCodec(std::atomic<bool>* entered, std::atomic<bool>* release)
        : Entered(entered)
        , Release(release)
    {
    }

    std::string Decompress(const std::string& data) const override {
        return AsCodec().Decompress(data);
    }

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& result, int quality) const override {
        return AsCodec().CreateCoder(result, quality);
    }

    void CompressWriteBlock(TWriteBlockCompression& ctx) const override {
        Entered->store(true);
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (!Release->load()) {
            if (TInstant::Now() > deadline) {
                break;
            }
            Sleep(TDuration::MilliSeconds(10));
        }
        AsCodec().CompressWriteBlock(ctx);
    }

private:
    const ICodec& AsCodec() const {
        return Inner;
    }

    std::atomic<bool>* Entered;
    std::atomic<bool>* Release;
    TGzipCodec Inner;
};

TContinuationToken WaitForWriteToken(IWriteSession& session) {
    while (true) {
        UNIT_ASSERT_C(session.WaitEvent().Wait(TDuration::Seconds(30)), "timeout waiting for write token");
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

Y_UNIT_TEST_SUITE(WriteSessionConnect) {
    Y_UNIT_TEST(DirectWriteRefreshesEndpointsWithDiscoveryOff) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig().SetDiscoveryMode(EDiscoveryMode::Off));
        TTopicClient client(driver);
        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .PartitionId(0)
                .DirectWriteToPartition(true));

        UNIT_ASSERT_VALUES_EQUAL(session->GetInitSeqNo().GetValue(TDuration::Seconds(15)), 0u);
    }

    Y_UNIT_TEST(FlushCompletesInInitSeqNoSubscriber) {
        constexpr auto timeout = TDuration::Seconds(15);
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig().SetNetworkThreadsNum(2));
        TTopicClient client(driver);
        auto ready = NThreading::NewPromise<TContinuationToken>();
        auto subscribed = NThreading::NewPromise<void>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID).DirectWriteToPartition(false)
            .Codec(ECodec::RAW);
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
        settings.EventHandlers_.ReadyToAcceptHandler([=](auto& event) mutable {
            if (ready.TrySetValue(std::move(event.ContinuationToken))) {
                subscribed.GetFuture().Wait(timeout);
            }
        });
        auto session = client.CreateWriteSession(settings);
        auto token = ready.GetFuture();
        UNIT_ASSERT(token.Wait(timeout));
        auto initSeqNo = session->GetInitSeqNo();
        UNIT_ASSERT(!initSeqNo.IsReady());
        auto flushed = initSeqNo.Apply([session, token, timeout](const auto& init) mutable {
            session->Write(token.ExtractValue(), "payload", init.GetValue() + 1);
            auto flush = session->Flush();
            return flush.Wait(timeout) && flush.GetValue();
        });
        subscribed.SetValue();
        UNIT_ASSERT_C(flushed.GetValue(timeout * 2), "Flush did not receive an ACK in the init sequence number subscriber");
    }

    Y_UNIT_TEST(ReleasesSessionDuringInlineReadCompletion) {
        constexpr auto timeout = TDuration::Seconds(15);
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig().SetNetworkThreadsNum(2));
        TTopicClient client(driver);
        auto ready = NThreading::NewPromise<TContinuationToken>();
        auto finished = NThreading::NewPromise<void>();
        auto finishedBeforeRead = NThreading::NewPromise<bool>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID).DirectWriteToPartition(false)
            .Codec(ECodec::RAW)
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
        settings.EventHandlers_.ReadyToAcceptHandler([=](auto& event) mutable {
            if (ready.TrySetValue(std::move(event.ContinuationToken))) {
                finishedBeforeRead.SetValue(finished.GetFuture().Wait(timeout));
            }
        });
        auto session = client.CreateWriteSession(settings);
        auto initSeqNo = session->GetInitSeqNo();
        session->Write(ready.GetFuture().ExtractValue(timeout), "payload", 1);
        auto flush = session->Flush();
        UNIT_ASSERT(!flush.IsReady());
        auto cancelled = initSeqNo.Apply([flush, timeout](const auto&) {
            return flush.Wait(timeout) && !flush.GetValue();
        });

        auto closing = NThreading::NewPromise<void>();
        auto released = NThreading::NewPromise<void>();
        auto teardown = session->WaitEvent().Apply([=](const auto&) mutable {
            closing.SetValue();
            return released.GetFuture().Wait(timeout);
        });
        auto processor = TWriteSessionConnectTestHelper::GetProcessor(*session);
        processor->AddFinishedCallback([finished](NYdbGrpc::TGrpcStatus&&) mutable { finished.SetValue(); });
        processor->Cancel();
        UNIT_ASSERT(closing.GetFuture().Wait(timeout * 2));
        session.reset();
        released.SetValue();
        UNIT_ASSERT_C(finishedBeforeRead.GetFuture().GetValueSync(), "Stream did not finish before the next Read");
        UNIT_ASSERT_C(teardown.GetValueSync(), "Inline close notification held the session borrow");
        UNIT_ASSERT_C(cancelled.GetValue(timeout), "Inline read failure did not cancel Flush before the init subscriber returned");
    }

    Y_UNIT_TEST(CallsSessionClosedHandlerBeforeWaitEventOnStreamError) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig());
        TTopicClient client(driver);
        auto closed = NThreading::NewPromise<void>();
        TWriteSessionSettings settings;
        settings.Path(setup.GetTopicPath()).MessageGroupId(TEST_MESSAGE_GROUP_ID).DirectWriteToPartition(false)
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor());
        settings.EventHandlers_.SessionClosedHandler([closed](const TSessionClosedEvent&) mutable { closed.SetValue(); });
        auto session = client.CreateWriteSession(settings);
        Y_UNUSED(WaitForWriteToken(*session));

        auto handlerRan = session->WaitEvent().Apply([closed = closed.GetFuture()](const auto&) {
            return closed.HasValue();
        });
        TWriteSessionConnectTestHelper::GetProcessor(*session)->Cancel();
        UNIT_ASSERT(handlerRan.Wait(TDuration::Seconds(15)));
        UNIT_ASSERT_C(handlerRan.GetValue(), "WaitEvent ran before SessionClosedHandler");
    }

    // After TDriver::Stop the driver scope is cancelled. DirectWriteToPartition
    // (false) makes reconnect call Connect() with a still-live ClientContext.
    // Connect must AbortImpl instead of creating children of that context.
    // Stop(true) waits for ClientContext to be destroyed; keeping it deadlocks.
    Y_UNIT_TEST(ReconnectAfterDriverStopDoesNotAbortOnNullConnectContext) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig());
        TTopicClient client(driver);

        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .DirectWriteToPartition(false)
                .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(
                    TDuration::MilliSeconds(10),
                    TDuration::MilliSeconds(10))));

        Y_UNUSED(WaitForWriteToken(*session));

        StopDriverOrFail(driver);
        session.reset();
    }

    // CreateProcessor delay is cancelled with ok=false and used to return
    // without OnConnect, so ClientContext stayed in the session and Stop(true)
    // waited for CQ forever. DirectWriteToPartition(false) keeps reconnect on
    // Connect() rather than DescribePartition.
    Y_UNIT_TEST(StopDuringReconnectDelayDoesNotDeadlock) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig());
        TTopicClient client(driver);

        auto session = client.CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId(TEST_MESSAGE_GROUP_ID)
                .DirectWriteToPartition(false)
                .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(
                    TDuration::Seconds(10),
                    TDuration::Seconds(10))));

        Y_UNUSED(WaitForWriteToken(*session));

        setup.GetServer().ShutdownGRpc();
        Sleep(TDuration::MilliSeconds(500));

        StopDriverOrFail(driver);
        session.reset();
    }

    // Compression used to capture the topic client. The client owns the default
    // compression executor, so the task kept that pool alive until it finished
    // on a pool thread, and the pool was destroyed from inside itself (YDBBUGS-957).
    // Shutdown must block in executor Stop while compression is still in flight,
    // then finish once compression is released.
    Y_UNIT_TEST(CompressionDoesNotLeakClientExecutorThreads) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        TDriver driver(setup.MakeDriverConfig());

        std::atomic<bool> entered{false};
        std::atomic<bool> release{false};
        struct TRestoreGzipCodec {
            ~TRestoreGzipCodec() {
                TCodecMap::GetTheCodecMap().Set(
                    static_cast<ui32>(ECodec::GZIP),
                    std::make_unique<TGzipCodec>());
            }
        } restoreGzipCodec;
        Y_UNUSED(restoreGzipCodec);
        TCodecMap::GetTheCodecMap().Set(
            static_cast<ui32>(ECodec::GZIP),
            std::make_unique<TBlockingGzipCodec>(&entered, &release));

        auto client = std::make_shared<TTopicClient>(driver);
        auto session = client->CreateWriteSession(
            TWriteSessionSettings()
                .Path(setup.GetTopicPath())
                .MessageGroupId("compress-leak")
                .Codec(ECodec::GZIP)
                .BatchFlushInterval(TDuration::Zero())
                .BatchFlushMessageCount(1));
        auto token = WaitForWriteToken(*session);
        session->Write(std::move(token), "payload");

        const auto enteredDeadline = TInstant::Now() + TDuration::Seconds(15);
        while (!entered.load() && TInstant::Now() < enteredDeadline) {
            Sleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_C(entered.load(), "compression did not start on the default executor");

        auto destroyDone = NThreading::NewPromise<void>();
        std::thread destroyer([&] {
            session.reset();
            client.reset();
            destroyDone.SetValue();
        });

        // The pool is stopped on this teardown thread and must wait for the
        // in-flight compression task. Finishing while the codec is still blocked
        // means the task kept the client alive and Stop did not run here.
        const bool finishedWhileBlocked = destroyDone.GetFuture().Wait(TDuration::Seconds(3));
        if (finishedWhileBlocked) {
            release.store(true);
            destroyer.join();
            UNIT_FAIL("write session shutdown finished while compression was still blocked");
        }

        release.store(true);
        const bool destroyed = destroyDone.GetFuture().Wait(TDuration::Seconds(20));
        if (!destroyed) {
            // Forked subtest. Joining a thread stuck in executor Stop never reaches the assertion.
            Cerr << "write session destroy did not finish after compression was released" << Endl;
            std::abort();
        }
        destroyer.join();

        StopDriverOrFail(driver);
    }
}

} // namespace NYdb::NTopic::NTests
