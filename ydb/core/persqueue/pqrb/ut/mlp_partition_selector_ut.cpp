#include <ydb/core/persqueue/pqrb/read_balancer__mlp_partition_selector.h>

#include <library/cpp/testing/unittest/registar.h>

#include <map>

namespace NKikimr::NPQ::NBalancing {

namespace {

std::map<ui32, size_t> SelectMany(TMLPPartitionSelector& selector, size_t count, ui64 maxNumberOfMessages = 1) {
    std::map<ui32, size_t> result;
    for (size_t i = 0; i < count; ++i) {
        const auto partitionId = selector.Select(maxNumberOfMessages);
        UNIT_ASSERT(partitionId.has_value());
        ++result[*partitionId];
    }
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(TMLPPartitionSelectorTests) {

Y_UNIT_TEST(NoPartitions) {
    TMLPPartitionSelector selector;
    UNIT_ASSERT(!selector.Select(1).has_value());

    selector.UpdateLoad(0, {.ReadyMessages = 10});
    UNIT_ASSERT_C(!selector.Select(1).has_value(), "Only the partitions from SetPartitions may be chosen");
}

Y_UNIT_TEST(EvenWithoutMessages) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({3, 1, 7, 5});

    const std::map<ui32, size_t> expected = {{1, 5}, {3, 5}, {5, 5}, {7, 5}};
    UNIT_ASSERT(SelectMany(selector, 20) == expected);
}

Y_UNIT_TEST(ProportionalToReadyMessages) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 1000});
    selector.UpdateLoad(1, {.ReadyMessages = 3000});

    const auto counts = SelectMany(selector, 400);
    UNIT_ASSERT_DOUBLES_EQUAL(static_cast<double>(counts.at(0)), 100, 10);
    UNIT_ASSERT_DOUBLES_EQUAL(static_cast<double>(counts.at(1)), 300, 10);
}

Y_UNIT_TEST(LaggingPartitionsAmongMany) {
    TMLPPartitionSelector selector;
    std::vector<ui32> partitions;
    for (ui32 i = 0; i < 40; ++i) {
        partitions.push_back(i);
    }
    selector.SetPartitions(partitions);
    for (ui32 i = 0; i < 40; ++i) {
        selector.UpdateLoad(i, i < 10 ? TMLPReadLoad{.ReadyMessages = 1000} : TMLPReadLoad{.WaitingRequests = 90});
    }

    const auto counts = SelectMany(selector, 1000);
    UNIT_ASSERT_VALUES_EQUAL_C(counts.size(), 10, "Partitions that already have waiting requests need no more of them");
    for (const auto& [partitionId, count] : counts) {
        UNIT_ASSERT_LT(partitionId, 10);
        UNIT_ASSERT_DOUBLES_EQUAL(static_cast<double>(count), 100, 10);
    }
}

Y_UNIT_TEST(BurstBetweenReportsIsSpread) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1, 2});
    selector.UpdateLoad(0, {.ReadyMessages = 5});

    // Five requests cover the messages, the rest are spread evenly.
    const std::map<ui32, size_t> expected = {{0, 6}, {1, 1}, {2, 1}};
    UNIT_ASSERT(SelectMany(selector, 8) == expected);
}

Y_UNIT_TEST(MaxNumberOfMessagesIsAccounted) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 20});

    // Two requests cover all the messages.
    const std::map<ui32, size_t> covering = {{0, 2}};
    UNIT_ASSERT(SelectMany(selector, 2, 10) == covering);
    UNIT_ASSERT_VALUES_EQUAL(*selector.Select(10), 1);
}

Y_UNIT_TEST(FewestWaitingRequests) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.WaitingRequests = 5});
    selector.UpdateLoad(1, {.WaitingRequests = 2});

    const std::map<ui32, size_t> levelled = {{1, 3}};
    UNIT_ASSERT(SelectMany(selector, 3) == levelled);
    const std::map<ui32, size_t> even = {{0, 2}, {1, 2}};
    UNIT_ASSERT(SelectMany(selector, 4) == even);
}

Y_UNIT_TEST(WaitingRequestsCoverReadyMessages) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 10, .WaitingRequests = 10});
    selector.UpdateLoad(1, {.ReadyMessages = 5});

    const std::map<ui32, size_t> expected = {{1, 5}};
    UNIT_ASSERT(SelectMany(selector, 5) == expected);
}

Y_UNIT_TEST(ReportReplacesEstimate) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    SelectMany(selector, 10);

    selector.UpdateLoad(0, {.WaitingRequests = 0});
    // Partition 1 still has five requests by the estimate.
    const std::map<ui32, size_t> expected = {{0, 5}};
    UNIT_ASSERT(SelectMany(selector, 5) == expected);
}

Y_UNIT_TEST(IdlePartitionIsNotLeftWithoutReaders) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 1000000});

    const auto period = TMLPPartitionSelector::IdlePartitionPeriod;
    // The only request is enough until the partition reports that it is not waiting anymore.
    UNIT_ASSERT_VALUES_EQUAL(SelectMany(selector, period * 3)[1], 1);
    selector.UpdateLoad(1, {});
    UNIT_ASSERT_VALUES_EQUAL(SelectMany(selector, period)[1], 1);
}

Y_UNIT_TEST(DelayedMessagesAreNotReady) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 100});
    selector.UpdateLoad(1, {.WaitingRequests = 1, .DelayedMessages = 100000});

    const std::map<ui32, size_t> expected = {{0, 50}};
    UNIT_ASSERT(SelectMany(selector, 50) == expected);
}

Y_UNIT_TEST(DelayedMessagesBreakTie) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1, 2});
    selector.UpdateLoad(1, {.DelayedMessages = 1});
    selector.UpdateLoad(2, {.DelayedMessages = 10});

    UNIT_ASSERT_VALUES_EQUAL(*selector.Select(1), 2);
    UNIT_ASSERT_VALUES_EQUAL(*selector.Select(1), 1);
    UNIT_ASSERT_VALUES_EQUAL(*selector.Select(1), 0);
}

Y_UNIT_TEST(SetPartitionsKeepsLoad) {
    TMLPPartitionSelector selector;
    selector.SetPartitions({0, 1});
    selector.UpdateLoad(0, {.ReadyMessages = 5});
    selector.UpdateLoad(1, {.ReadyMessages = 1000});

    // Partition 1 is excluded, partition 2 is added.
    selector.SetPartitions({2, 0});
    const std::map<ui32, size_t> withoutExcluded = {{0, 5}, {2, 1}};
    UNIT_ASSERT(SelectMany(selector, 6) == withoutExcluded);

    selector.SetPartitions({0, 1, 2});
    UNIT_ASSERT_VALUES_EQUAL(*selector.Select(1), 1);
}

} // Y_UNIT_TEST_SUITE(TMLPPartitionSelectorTests)

} // namespace NKikimr::NPQ::NBalancing
