#include <yql/essentials/parser/pg_wrapper/arena_ctx.h>
#include <yql/essentials/parser/pg_wrapper/interface/raw_parser.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>
#include <util/generic/scope.h>
#include <util/system/event.h>
#include <util/system/sigset.h>
#include <util/system/types.h>
#include <util/thread/factory.h>

#include <cerrno>
#include <csignal>

#if defined(_unix_)
namespace {

// Signal-set APIs accept positive signal numbers; zero is not a signal.
constexpr i32 MinSignalNumber = 1;

TMap<i32, struct sigaction> ReadSignalActions() {
    TMap<i32, struct sigaction> actions;
    for (i32 signalNumber = MinSignalNumber; signalNumber < NSIG; ++signalNumber) {
        struct sigaction action = {};
        if (sigaction(signalNumber, nullptr, &action) == 0) {
            actions.emplace(signalNumber, action);
        } else {
            // libc reserves some signal numbers and rejects querying them with EINVAL.
            UNIT_ASSERT_VALUES_EQUAL_C(errno, EINVAL, "sigaction for signal " << signalNumber);
        }
    }
    return actions;
}

void AssertSignalActionsEqual(const TMap<i32, struct sigaction>& before, const TMap<i32, struct sigaction>& after) {
    UNIT_ASSERT_VALUES_EQUAL(after.size(), before.size());
    for (const auto& [signalNumber, beforeAction] : before) {
        const auto afterIt = after.find(signalNumber);
        UNIT_ASSERT_C(afterIt != after.end(), "Missing signal " << signalNumber);
        const auto& afterAction = afterIt->second;
        UNIT_ASSERT_VALUES_EQUAL_C(afterAction.sa_flags, beforeAction.sa_flags, "Flags for signal " << signalNumber);
        if (beforeAction.sa_flags & SA_SIGINFO) {
            UNIT_ASSERT_C(afterAction.sa_sigaction == beforeAction.sa_sigaction, "Handler for signal " << signalNumber);
        } else {
            UNIT_ASSERT_C(afterAction.sa_handler == beforeAction.sa_handler, "Handler for signal " << signalNumber);
        }
        for (i32 maskedSignalNumber = MinSignalNumber; maskedSignalNumber < NSIG; ++maskedSignalNumber) {
            UNIT_ASSERT_VALUES_EQUAL_C(SigIsMember(&afterAction.sa_mask, maskedSignalNumber), SigIsMember(&beforeAction.sa_mask, maskedSignalNumber),
                                       "Mask for signal " << signalNumber << ", member " << maskedSignalNumber);
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TPgSignalTests) {
SIMPLE_UNIT_FORKED_TEST(PreservesSignalActions) {
    struct sigaction action = {};
    action.sa_handler = [](int) {};
    action.sa_flags = SA_ONSTACK | SA_RESTART;
    UNIT_ASSERT_VALUES_EQUAL(SigEmptySet(&action.sa_mask), 0);
    UNIT_ASSERT_VALUES_EQUAL(SigAddSet(&action.sa_mask, SIGUSR1), 0);
    struct sigaction originalAction = {};
    UNIT_ASSERT_VALUES_EQUAL(sigaction(SIGURG, &action, &originalAction), 0);
    Y_DEFER {
        sigaction(SIGURG, &originalAction, nullptr);
    };
    TManualEvent pgParsed;
    TManualEvent allowThreadExit;
    const auto before = ReadSignalActions();
    // Keep the fresh PG context alive until signal actions have been checked.
    const auto thread = SystemThreadFactory()->Run([&pgParsed, &allowThreadExit] {
        NYql::TPGParseResult result;
        NYql::PGParse("SELECT 1", result);
        pgParsed.Signal();
        allowThreadExit.WaitI();
    });
    Y_DEFER {
        allowThreadExit.Signal();
        thread->Join();
    };
    pgParsed.WaitI();
    AssertSignalActionsEqual(before, ReadSignalActions());
}
} // Y_UNIT_TEST_SUITE(TPgSignalTests)
#endif
