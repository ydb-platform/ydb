#include <yql/essentials/utils/debug_info.h>

#include <library/cpp/testing/unittest/registar.h>

#include <thread>

Y_UNIT_TEST_SUITE(TDebugInfoTests) {
Y_UNIT_TEST(CountsLiveThreads) {
    const auto initial = NYql::GetRunningThreadsCount();
    long count = 0;
    auto thread = std::thread([&] { count = NYql::GetRunningThreadsCount(); });
    thread.join();
    UNIT_ASSERT_GE(initial, 1);
    UNIT_ASSERT_GE(count, initial + 1);
}
} // Y_UNIT_TEST_SUITE(TDebugInfoTests)
