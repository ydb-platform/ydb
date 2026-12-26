#include <ydb/public/lib/ydb_cli/commands/topic_workload/topic_workload_writer_worker_common.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NConsoleClient::NTopicWorkloadWriterInternal {
namespace {

class TWriterDeadlinesFixture : public NUnitTest::TBaseFixture {
protected:
    TInstant NowTime = TInstant::Seconds(10);
    std::atomic_bool Error = false;
    std::optional<TTransactionSupport> TxSupport;
    bool WaitForCommitTx = false;
    TWriterDeadlines Deadlines{TInstant::Seconds(15), TInstant::Seconds(12), TxSupport, WaitForCommitTx};
};

Y_UNIT_TEST_SUITE_F(WriterDeadlines, TWriterDeadlinesFixture) {
    Y_UNIT_TEST(StopsAtDeadlineBeforeOrDuringTokenWait) {
        const auto nextMessage = NowTime + TDuration::Seconds(100);
        const auto result = Deadlines.WaitForToken(nextMessage, false, Error, [&](TDuration timeout) {
            UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Seconds(5));
            NowTime += timeout;
        }, [&] { return NowTime; });
        UNIT_ASSERT(!result);
        UNIT_ASSERT_VALUES_EQUAL(NowTime, Deadlines.EndTime);

        UNIT_ASSERT(!Deadlines.WaitForToken(nextMessage, false, Error,
            [](TDuration) { UNIT_FAIL("Waited after the writer deadline"); }, [&] { return NowTime; }));
    }

    Y_UNIT_TEST(EarlyTokenUsesElapsedTimeForRateLimit) {
        const auto nextMessage = NowTime + TDuration::Seconds(3);
        const auto result = Deadlines.WaitForToken(nextMessage, true, Error, [&](TDuration timeout) {
            UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Seconds(3));
            NowTime += TDuration::MilliSeconds(700);
        }, [&] { return NowTime; });
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(nextMessage - *result, TDuration::MilliSeconds(2300));
    }

    Y_UNIT_TEST(OverdueMessageOnlyPollsForMissingToken) {
        const auto overdue = NowTime - TDuration::Seconds(1);
        const auto ready = Deadlines.WaitForToken(overdue, true, Error,
            [](TDuration) { UNIT_FAIL("Already have a token"); }, [&] { return NowTime; });
        UNIT_ASSERT(ready && *ready == NowTime);

        const auto failed = Deadlines.WaitForToken(overdue, false, Error, [&](TDuration timeout) {
            UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Zero());
            Error = true;
        }, [&] { return NowTime; });
        UNIT_ASSERT(!failed);
    }

    Y_UNIT_TEST(CommitInterruptsWaitOnlyForPendingWrites) {
        TDriver driver(TDriverConfig{});
        TxSupport.emplace(driver, "", "");
        UNIT_ASSERT_VALUES_EQUAL(Deadlines.NextWakeup(NowTime), Deadlines.EndTime);
        TxSupport->AppendRow("");
        const auto result = Deadlines.WaitForToken(TInstant::Seconds(110), false, Error, [&](TDuration timeout) {
            UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Seconds(2));
            NowTime += timeout;
        }, [&] { return NowTime; });
        UNIT_ASSERT(result && *result == Deadlines.CommitTime);

        WaitForCommitTx = true;
        UNIT_ASSERT_VALUES_EQUAL(Deadlines.NextWakeup(NowTime), NowTime + TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(Deadlines.NextWakeup(Deadlines.EndTime - TDuration::MicroSeconds(100)), Deadlines.EndTime);
        WaitForCommitTx = false;
        Deadlines.CommitTime = Deadlines.EndTime + TDuration::Seconds(1);
        UNIT_ASSERT_VALUES_EQUAL(Deadlines.NextWakeup(NowTime), Deadlines.EndTime);
    }
}

} // namespace
} // namespace NYdb::NConsoleClient::NTopicWorkloadWriterInternal
