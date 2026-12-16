#include <ydb/public/sdk/cpp/src/client/federated_topic/impl/federated_read_session.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/subscription/wait_any.h>

#include <util/system/event.h>

#include <thread>

namespace NYdb::NFederatedTopic::NTests {

Y_UNIT_TEST_SUITE(FederatedReadSessionWait) {
    Y_UNIT_TEST(DataSignalCanReturnWhileWakeupSubscriberClosesSession) {
        auto wakeup = NThreading::NewPromise();
        auto data = NThreading::NewPromise();
        TManualEvent extracted;
        TManualEvent closing;
        TManualEvent dataReturned;

        // Pause the data callback after extraction, when unsubscribe can no longer cancel it.
        auto executor = [&, run = TReadSessionWaitExecutor{}](const auto& future, auto& callback) noexcept {
            if (future.StateId() == data.GetFuture().StateId()) {
                extracted.Signal();
                closing.Wait();
            }
            run(future, callback);
        };
        auto wait = NThreading::NWait::WaitAny(
            wakeup.GetFuture(), data.GetFuture(), NThreading::TSubscriptionManager::NewInstance(), executor);

        bool completed = false;
        wait.Subscribe([&](const auto&) {
            // Close needs the partition lock held until the data signal returns.
            closing.Signal();
            completed = dataReturned.WaitT(TDuration::Seconds(5));
        });

        std::thread producer([&] {
            data.SetValue();
            dataReturned.Signal();
        });
        const bool detached = extracted.WaitT(TDuration::Seconds(5));
        wakeup.SetValue();
        producer.join();
        UNIT_ASSERT(detached);
        UNIT_ASSERT_C(completed, "The data signal waited for the wakeup subscriber");
    }
}

} // namespace NYdb::NFederatedTopic::NTests
