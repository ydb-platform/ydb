#include "balancer.h"
#include "hive_impl.h"
#include "monitoring.h"
#include "ut_common.h"

#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/actors/helpers/selfping_actor.h>
#include <ydb/library/actors/protos/actors.pb.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/datetime/cputimer.h>
#include <util/stream/null.h>
#include <util/system/compiler.h>

#ifdef NDEBUG
#define Ctest Cnull
#else
#define Ctest Cerr
#endif

using namespace NKikimr;
using namespace NHive;

using duration_nano_t = std::chrono::duration<ui64, std::nano>;
using duration_t = std::chrono::duration<double>;

duration_t GetBasePerformance() {
    static const duration_t basePerformance = [] {
        duration_nano_t accm{};
        for (int i = 0; i < 1000000; ++i) {
            accm += duration_nano_t(NActors::MeasureTaskDurationNs());
        }
        return std::chrono::duration_cast<duration_t>(accm);
    }();
    return basePerformance;
}

Y_UNIT_TEST_SUITE(THiveImplTest) {
    Y_UNIT_TEST(ForcedGroupReplayAfterGroupRemoval) {
        struct THiveWithBridge : TTestHive {
            using TTestHive::TTestHive;
            using THive::BridgeInfo;
        };
        TActorSystemStub actorSystem;
        auto storage = MakeIntrusive<TTabletStorageInfo>();
        storage->TabletType = TTabletTypes::Hive;
        THiveWithBridge hive(storage.Get(), TActorId{});
        auto bridge = std::make_shared<TBridgeInfo>();
        bridge->Piles.emplace_back().Type = NKikimrBridge::BACKUP;
        hive.BridgeInfo = bridge;

        TLeaderTabletInfo tablet(1, hive);
        tablet.BoundChannels.emplace_back().SetStoragePoolName("pool");
        tablet.TabletStorageInfo = MakeIntrusive<TTabletStorageInfo>();
        tablet.TabletStorageInfo->Channels.emplace_back(0, "pool").History.emplace_back(0, 1);
        tablet.ForcedGroupTargets[0].SetGroupID(2);

        auto& pool = tablet.GetStoragePool(0);
        for (ui32 id : {1u, 2u, 3u}) {
            NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
            group.SetGroupID(id);
            group.SetStoragePoolName("pool");
            pool.UpdateStorageGroup(id, group);
        }
        UNIT_ASSERT(tablet.FindFreeAllocationUnit(0) == &pool.Groups.at(2).GroupParameters);
        pool.RemoveUnreportedGroup(2);
        UNIT_ASSERT(tablet.FindFreeAllocationUnit(0) == &pool.Groups.at(1).GroupParameters);
        pool.RemoveUnreportedGroup(1);
        UNIT_ASSERT(tablet.FindFreeAllocationUnit(0) == &pool.Groups.at(3).GroupParameters);
        pool.RemoveUnreportedGroup(3);
        UNIT_ASSERT(!tablet.FindFreeAllocationUnit(0));
    }

    Y_UNIT_TEST(BootQueueSpeed) {
        [[maybe_unused]] const double basePerf = GetBasePerformance().count();

        TBootQueue bootQueue;
        static constexpr ui64 NUM_TABLETS = 1000000;

        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        THive hive(hiveStorage.Get(), TActorId());
        std::unordered_map<ui64, TLeaderTabletInfo> tablets;
        TProfileTimer timer;

        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            TLeaderTabletInfo& tablet = tablets.emplace(std::piecewise_construct, std::tuple<TTabletId>(i), std::tuple<TTabletId, THive&>(i, hive)).first->second;
            tablet.Weight = RandomNumber<double>();
            bootQueue.AddToBootQueue(tablet, 0UL);
        }

        double passed = timer.Get().SecondsFloat();
        Ctest << "Create = " << passed << Endl;
#ifndef _san_enabled_
#ifndef NDEBUG
        UNIT_ASSERT(passed < 3 * basePerf);
#else
        UNIT_ASSERT(passed < 1 * basePerf);
#endif
#endif
        timer.Reset();

        double maxP = 100;
        std::vector<TBootQueue::TBootQueueRecord> records;
        records.reserve(NUM_TABLETS);
        unsigned i = 0;

        while (!bootQueue.Empty()) {
            auto record = bootQueue.PopFromBootQueue();
            UNIT_ASSERT(record.Priority <= maxP);
            maxP = record.Priority;
            UNIT_ASSERT(tablets.contains(record.TabletId));
            records.push_back(record);
            if (++i == NUM_TABLETS / 2) {
                // to test both modes
                bootQueue.IncludeWaitQueue();
            }
        }
        bootQueue.ExcludeWaitQueue();

        i = 0;
        for (auto& record : records) {
            if (++i % 3 == 0) {
                bootQueue.AddToBootQueue(record);
            } else {
                bootQueue.AddToWaitQueue(record);
            }
        }

        passed = timer.Get().SecondsFloat();
        Ctest << "Process = " << passed << Endl;
#ifndef _san_enabled_
#ifndef NDEBUG
        UNIT_ASSERT(passed < 10 * basePerf);
#else
        UNIT_ASSERT(passed < 2 * basePerf);
#endif
#endif

        timer.Reset();

        bootQueue.IncludeWaitQueue();
        while (!bootQueue.Empty()) {
            bootQueue.PopFromBootQueue();
        }
        bootQueue.ExcludeWaitQueue();

        passed = timer.Get().SecondsFloat();
        Ctest << "Move = " << passed << Endl;
#ifndef _san_enabled_
#ifndef NDEBUG
        UNIT_ASSERT(passed < 2 * basePerf);
#else
        UNIT_ASSERT(passed < 0.1 * basePerf);
#endif
#endif
    }

    Y_UNIT_TEST(BalancerSpeedAndDistribution) {
        [[maybe_unused]] const double basePerf = GetBasePerformance().count();

        static constexpr ui64 NUM_TABLETS = 1000000;
        static constexpr ui64 NUM_BUCKETS = 16;

        auto CheckSpeedAndDistribution = [=](
            std::unordered_map<ui64, TLeaderTabletInfo>& allTablets,
            std::function<void(std::vector<TTabletInfo*>::iterator, std::vector<TTabletInfo*>::iterator, EResourceToBalance)> func,
            EResourceToBalance resource) -> void {

            std::vector<TTabletInfo*> tablets;
            for (auto& [id, tab] : allTablets) {
                tablets.emplace_back(&tab);
            }

            TProfileTimer timer;

            func(tablets.begin(), tablets.end(), resource);

            double passed = timer.Get().SecondsFloat();

            Ctest << "Time=" << passed << Endl;
#ifndef _san_enabled_
#ifndef NDEBUG
            UNIT_ASSERT(passed < 1 * basePerf);
#else
            UNIT_ASSERT(passed < 1 * basePerf);
#endif
#endif
            std::vector<double> buckets(NUM_BUCKETS, 0);
            size_t revs = 0;
            double prev = 0;
            for (size_t n = 0; n < tablets.size(); ++n) {
                double weight = tablets[n]->GetWeight(resource);
                buckets[n / (NUM_TABLETS / NUM_BUCKETS)] += weight;
                if (n != 0 && weight >= prev) {
                    ++revs;
                }
                prev = weight;
            }

            Ctest << "Indirection=" << revs * 100 / NUM_TABLETS << "%" << Endl;

            Ctest << "Distribution=";
            for (double v : buckets) {
                Ctest << Sprintf("%.2f", v) << " ";
            }
            Ctest << Endl;

            /*char bars[] = " ▁▂▃▄▅▆▇█";
            double mx = *std::max_element(buckets.begin(), buckets.end());
            for (double v : buckets) {
                Ctest << bars[int(ceil(v / mx)) * 8];
            }
            Ctest << Endl;*/

            /*prev = NUM_TABLETS;
            for (double v : buckets) {
                UNIT_ASSERT(v < prev);
                prev = v;
            }*/

            std::sort(tablets.begin(), tablets.end());
            auto unique_end = std::unique(tablets.begin(), tablets.end());
            Ctest << "Duplicates=" << tablets.end() - unique_end << Endl;

            UNIT_ASSERT(tablets.end() - unique_end == 0);
        };

        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        THive hive(hiveStorage.Get(), TActorId());
        std::unordered_map<ui64, TLeaderTabletInfo> allTablets;

        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            TLeaderTabletInfo& tablet = allTablets.emplace(std::piecewise_construct, std::tuple<TTabletId>(i), std::tuple<TTabletId, THive&>(i, hive)).first->second;
            tablet.GetMutableResourceValues().Memory = RandomNumber<double>();
        }

        Ctest << "HIVE_TABLET_BALANCE_STRATEGY_HEAVIEST" << Endl;
        CheckSpeedAndDistribution(allTablets, BalanceTablets<NKikimrConfig::THiveConfig::HIVE_TABLET_BALANCE_STRATEGY_HEAVIEST>, EResourceToBalance::Memory);

        //Ctest << "HIVE_TABLET_BALANCE_STRATEGY_OLD_WEIGHTED_RANDOM" << Endl;
        //CheckSpeedAndDistribution(allTablets, BalanceTablets<NKikimrConfig::THiveConfig::HIVE_TABLET_BALANCE_STRATEGY_OLD_WEIGHTED_RANDOM>);

        Ctest << "HIVE_TABLET_BALANCE_STRATEGY_WEIGHTED_RANDOM" << Endl;
        CheckSpeedAndDistribution(allTablets, BalanceTablets<NKikimrConfig::THiveConfig::HIVE_TABLET_BALANCE_STRATEGY_WEIGHTED_RANDOM>, EResourceToBalance::Memory);

        Ctest << "HIVE_TABLET_BALANCE_STRATEGY_RANDOM" << Endl;
        CheckSpeedAndDistribution(allTablets, BalanceTablets<NKikimrConfig::THiveConfig::HIVE_TABLET_BALANCE_STRATEGY_RANDOM>, EResourceToBalance::Memory);
    }

    Y_UNIT_TEST(TestShortTabletTypes) {
        // This asserts we don't have different tablet types with same short name
        // In a world with constexpr maps this could have been a static_assert...
        UNIT_ASSERT_VALUES_EQUAL(TABLET_TYPE_SHORT_NAMES.size(), TABLET_TYPE_BY_SHORT_NAME.size());
    }

    Y_UNIT_TEST(DataCenterBalanceStats) {
        auto makeStats = [](std::vector<std::tuple<TDataCenterId, i64, i64>> dataCenters) {
            TDataCenterBalanceStats stats;
            for (const auto& [dataCenterId, tablets, nodes] : dataCenters) {
                auto& stat = stats.DataCenters[dataCenterId];
                stat.Tablets = tablets;
                stat.Nodes = nodes;
            }
            return stats;
        };

        {
            // a single data center is never imbalanced
            auto stats = makeStats({{"1", 10, 2}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance(), 0, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 0);
        }
        {
            auto stats = makeStats({{"1", 6, 2}, {"2", 6, 2}, {"3", 6, 2}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance(), 0, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 0);
        }
        {
            // counts are compared per node
            auto stats = makeStats({{"1", 9, 3}, {"2", 3, 1}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance(), 0, 1e-9);
        }
        {
            // the third data center is empty
            auto stats = makeStats({{"1", 12, 2}, {"2", 12, 2}, {"3", 0, 2}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance(), 1, 1e-9);
            auto [heaviest, lightest] = stats.GetHeaviestAndLightest();
            UNIT_ASSERT_VALUES_EQUAL(heaviest, "1");
            UNIT_ASSERT_VALUES_EQUAL(lightest, "3");
            // after 6 moves per node counts are 3, 6, 3 - the first and the third data centers are even
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance("1", "3", 6), 0.5, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 6);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(4), 4);
        }
        {
            // Moving to one empty data center still leaves the other empty.
            auto stats = makeStats({{"1", 12, 2}, {"2", 0, 2}, {"3", 0, 2}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance("1", "2", 6), 1, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 6);
        }
        {
            // data centers of different sizes: 9 tablets on 3 nodes and 1 tablet on 1 node,
            // one move gives 8/3 and 2 per node, the second one would give 7/3 and 3
            auto stats = makeStats({{"1", 9, 3}, {"2", 1, 1}});
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(1), 1);
        }
        {
            // The equalizing count is below one, but one move improves the imbalance.
            auto stats = makeStats({{"1", 3, 2}, {"2", 3, 3}});
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 1);
        }
        {
            // Moving one tablet swaps the loads without improving the imbalance.
            auto stats = makeStats({{"1", 2, 1}, {"2", 1, 1}});
            UNIT_ASSERT_DOUBLES_EQUAL(stats.GetImbalance(), 0.5, 1e-9);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMovementsToBalance(0), 0);
        }
    }

    Y_UNIT_TEST(TestStDev) {
        using TSingleResource = std::tuple<double>;

        TVector<TSingleResource> values(100, 50.0 / 1'000'000);
        values.front() = 51.0 / 1'000'000;

        double stDev1 = std::get<0>(GetStDev(values));

        std::swap(values.front(), values.back());

        double stDev2 = std::get<0>(GetStDev(values));

        double expectedStDev = sqrt(0.9703) / 1'000'000;

        UNIT_ASSERT_DOUBLES_EQUAL(expectedStDev, stDev1, 1e-6);
        UNIT_ASSERT_VALUES_EQUAL(stDev1, stDev2);
    }

    Y_UNIT_TEST(BootQueueConfigurePriorities) {
        auto hiveStorage = MakeIntrusive<TTabletStorageInfo>();
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());

        // Emulate initial BuildCurrentConfig call
        hive.UpdateConfig([](NKikimrConfig::THiveConfig&){});

        TFollowerGroup followerGroup(hive);

        // Part 1: Test default priorities with empty configuration
        {
            TLeaderTabletInfo ssTablet(1UL, hive);
            ssTablet.SetType(TTabletTypes::SchemeShard);
            hive.AddToBootQueue(&ssTablet);

            TLeaderTabletInfo dummyTablet(2UL, hive);
            dummyTablet.SetType(TTabletTypes::Dummy);
            hive.AddToBootQueue(&dummyTablet);

            TFollowerTabletInfo dummyFollowerTablet(dummyTablet, 3UL, followerGroup);
            hive.AddToBootQueue(&dummyFollowerTablet);

            auto& bootQueue = hive.GetBootQueue();
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 3);

            // Priorities should follow defaults
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 3.0); // SchemeShard default
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 1.0); // Leader default
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 0.0); // Follower default

            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 0);
        }

        // Part 2: Configure custom priorities for known and unknown types
        {
            constexpr double SS_BOOT_PRIORITY = 2.5;
            constexpr double DUMMY_BOOT_PRIORITY = 0.5;

            hive.UpdateConfig([&](NKikimrConfig::THiveConfig& config) {
                auto* ssItem = config.AddTabletTypeToBootPriority();
                ssItem->SetTabletType(TTabletTypes::SchemeShard);
                ssItem->SetPriority(SS_BOOT_PRIORITY);

                auto* dummyItem = config.AddTabletTypeToBootPriority();
                dummyItem->SetTabletType(TTabletTypes::Dummy);
                dummyItem->SetPriority(DUMMY_BOOT_PRIORITY);
            });

            TLeaderTabletInfo configuredSsTablet(4UL, hive);
            configuredSsTablet.SetType(TTabletTypes::SchemeShard);
            hive.AddToBootQueue(&configuredSsTablet);

            TLeaderTabletInfo configuredDummyTablet(5UL, hive);
            configuredDummyTablet.SetType(TTabletTypes::Dummy);
            hive.AddToBootQueue(&configuredDummyTablet);

            TFollowerTabletInfo configuredDummyFollowerTablet(configuredDummyTablet, 6UL, followerGroup);
            hive.AddToBootQueue(&configuredDummyFollowerTablet);

            auto& bootQueue = hive.GetBootQueue();
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 3);

            // Priorities should use configured values
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, SS_BOOT_PRIORITY); // Configured SchemeShard
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, DUMMY_BOOT_PRIORITY); // Configured Dummy
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 0.0); // Follower default (should not change)

            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 0);
        }

        // Part 3: Clear configuration and verify defaults again
        {
            hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
                config.ClearTabletTypeToBootPriority();
            });

            TLeaderTabletInfo ssTabletAfterClear(7UL, hive);
            ssTabletAfterClear.SetType(TTabletTypes::SchemeShard);
            hive.AddToBootQueue(&ssTabletAfterClear);

            TLeaderTabletInfo dummyTabletAfterClear(8UL, hive);
            dummyTabletAfterClear.SetType(TTabletTypes::Dummy);
            hive.AddToBootQueue(&dummyTabletAfterClear);

            TFollowerTabletInfo dummyFollowerTabletAfterClear(dummyTabletAfterClear, 9UL, followerGroup);
            hive.AddToBootQueue(&dummyFollowerTabletAfterClear);

            auto& bootQueue = hive.GetBootQueue();
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 3);

            // Priorities should revert to defaults
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 3.0); // SchemeShard default
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 1.0); // Leader default
            UNIT_ASSERT_VALUES_EQUAL(bootQueue.PopFromBootQueue().Priority, 0.0); // Follower default

            UNIT_ASSERT_VALUES_EQUAL(bootQueue.Size(), 0);
        }
    }

    struct TTabletStateTest {
        TActorSystemStub ActorSystem;
        TIntrusivePtr<TTabletStorageInfo> Storage = [] {
            auto storage = MakeIntrusive<TTabletStorageInfo>();
            storage->TabletType = TTabletTypes::Hive;
            return storage;
        }();
        TTestHive Hive{Storage.Get(), TActorId()};

        explicit TTabletStateTest(ui32 nodeCount, bool metricsEnabled = false) {
            Hive.UpdateConfig([&](NKikimrConfig::THiveConfig& config) {
                config.SetLockedTabletsSendMetrics(metricsEnabled);
                // Exercise accounting without scheduling background balancing in the actor stub.
                config.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
            });
            Hive.MakeNodes(nodeCount);
        }

        TLeaderTabletInfo& CreateStoppedTablet(TTabletId tabletId) {
            auto& tablet = Hive.GetTablet(tabletId);
            tablet.SetType(TTabletTypes::Dummy);
            tablet.State = NHive::ETabletState::ReadyToWork;
            tablet.AssignDomains({1, 2}, {});
            tablet.BecomeStopped(EHiveEventReason::StopRequest);
            return tablet;
        }
    };

    Y_UNIT_TEST(NodeRestartPenaltyCooldown) {
        TTabletStateTest test(1);
        auto& node = test.Hive.Node(1);
        auto& tablet = test.CreateStoppedTablet(1);
        TDataCenterPriority dcPriority;
        const auto start = TInstant::Hours(2);
        auto restart = [&](ui32 seconds) {
            node.Statistics.AddRestartTimestamp((start + TDuration::Seconds(seconds)).MilliSeconds());
        };
        auto priority = [&](ui32 seconds) {
            return node.GetPriorityForTablet(tablet, dcPriority, start + TDuration::Seconds(seconds));
        };
        const i32 normal = priority(0);
        restart(0);
        restart(1);
        UNIT_ASSERT_VALUES_EQUAL(priority(1), normal);
        restart(2);
        UNIT_ASSERT_VALUES_EQUAL(priority(601), normal - 1);
        UNIT_ASSERT_VALUES_EQUAL(priority(602), normal);
        restart(603);
        UNIT_ASSERT_VALUES_EQUAL(priority(603), normal - 1);
        restart(4204);
        UNIT_ASSERT_VALUES_EQUAL(priority(4204), normal);
    }

    struct TProtoMetricsCheckpointTest {
        class THiveWithRecreation : public TTestHive {
        public:
            using TTestHive::TTestHive;
            void Remove(ui64 id) {
                Tablets.erase(id);
            }
        };
        static TIntrusivePtr<TTabletStorageInfo> MakeStorage() {
            auto info = MakeIntrusive<TTabletStorageInfo>();
            info->TabletType = TTabletTypes::Hive;
            return info;
        }
        TActorSystemStub ActorSystem;
        TIntrusivePtr<TTabletStorageInfo> Storage = MakeStorage();
        THiveWithRecreation Hive{Storage.Get(), TActorId()};

        TLeaderTabletInfo& Tablet(ui64 id = 1) {
            auto& tablet = Hive.GetTablet(id);
            tablet.SetType(TTabletTypes::Dummy);
            tablet.State = NHive::ETabletState::ReadyToWork;
            tablet.AssignDomains({1, 2}, {});
            tablet.BecomeStopped(EHiveEventReason::StopRequest);
            return tablet;
        }

        static NKikimrTabletBase::TMetrics Sample() {
            NKikimrTabletBase::TMetrics sample;
            sample.SetCPU(100);
            sample.SetMemory(1000);
            sample.SetNetwork(10);
            sample.SetStorage(100);
            sample.SetReadThroughput(200);
            sample.SetWriteThroughput(300);
            auto* group = sample.AddGroupReadThroughput();
            group->SetGroupID(1);
            group->SetChannel(0);
            group->SetThroughput(111);
            sample.AddGroupWriteThroughput()->CopyFrom(*group);
            return sample;
        }
    };

    Y_UNIT_TEST(WindowChangesMatchPersistedProtobuf) {
        TMetricsMaximum window;
        window.SetWindowSize(TDuration::MilliSeconds(24), 3);
        auto check = [&](ui64 ms, std::optional<ui64> sample) {
            const auto before = window.SerializeAsString();
            const auto now = TInstant::MilliSeconds(ms);
            const bool changed = sample ? window.SetValue(*sample, now) : window.AdvanceTime(now);
            UNIT_ASSERT_VALUES_EQUAL(before != window.SerializeAsString(), changed);
        };
        check(100, 10); // First report is excluded from AllTimeMaximum.
        check(101, 0);  // Presence of a zero AllTimeMaximum is persisted.
        check(102, 10);
        check(103, std::nullopt);
        check(108, 4);  // New bucket, same window maximum.
        check(109, 6);  // Only the last bucket value changes.
        check(116, std::nullopt);
        check(124, 2);  // Rotate without dropping every bucket.
        check(160, 0);  // Expire the entire window.
        check(161, std::nullopt);
    }

    Y_UNIT_TEST(AggregateCheckpointRejectsStaleCommits) {
        TProtoMetricsCheckpointTest test;
        auto& tablet = test.Tablet();
        auto sample = test.Sample();
        tablet.UpdateResourceUsage(sample);
        const auto first = tablet.GetAggregatesRevision();
        UNIT_ASSERT(first);
        sample.SetCPU(110);
        tablet.UpdateResourceUsage(sample);
        const auto latest = tablet.GetAggregatesRevision();
        UNIT_ASSERT(latest > first);
        tablet.ConfirmAggregatesPersistence(first);
        UNIT_ASSERT_VALUES_EQUAL(latest, tablet.GetAggregatesRevision());
        tablet.ConfirmAggregatesPersistence(latest);
        UNIT_ASSERT_VALUES_EQUAL(0, tablet.GetAggregatesRevision());
        test.Hive.Remove(1);
        auto& recreated = test.Tablet();
        const auto initial = recreated.GetAggregatesRevision();
        UNIT_ASSERT(initial > latest);
        recreated.ConfirmAggregatesPersistence(latest);
        UNIT_ASSERT_VALUES_EQUAL(initial, recreated.GetAggregatesRevision());
    }

    Y_UNIT_TEST(NodeMaximumHandlesPartialReportsAndDuplicateNames) {
        TProtoMetricsCheckpointTest test;
        test.Hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            // The actor stub has no scheduler for background balancing.
            config.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
        });
        test.Hive.MakeNodes(1);
        auto& node = test.Hive.Node(1);
        NKikimrTabletBase::TMetrics limits;
        limits.SetCPU(42);
        auto add = [&](const char* name, ui64 value) {
            auto* r = limits.AddNamedResources();
            r->SetName(name);
            r->SetValue(value);
        };
        add("a", 3);
        add("b", 7);
        node.UpdateResourceMaximum(limits);
        node.UpdateResourceMaximum(limits);
        UNIT_ASSERT_VALUES_EQUAL(7, node.NamedResourceMaximum.at("b"));
        limits.MutableNamedResources(1)->SetValue(8);
        node.UpdateResourceMaximum(limits);
        UNIT_ASSERT_VALUES_EQUAL(8, node.NamedResourceMaximum.at("b"));
        limits.Clear();
        add("a", 3);
        add("a", 3); // Same count and a matching value still remove b.
        node.UpdateResourceMaximum(limits);
        UNIT_ASSERT_VALUES_EQUAL(1, node.NamedResourceMaximum.size());
        UNIT_ASSERT_VALUES_EQUAL(42, std::get<NMetrics::EResource::CPU>(node.ResourceMaximumValues));
        add("a", 0);
        node.UpdateResourceMaximum(limits);
        UNIT_ASSERT_VALUES_EQUAL(0, node.NamedResourceMaximum.at("a"));
        limits.Clear();
        limits.SetCPU(0);
        node.UpdateResourceMaximum(limits);
        UNIT_ASSERT(node.NamedResourceMaximum.empty());
        UNIT_ASSERT_VALUES_EQUAL(0, std::get<NMetrics::EResource::CPU>(node.ResourceMaximumValues));
    }

    Y_UNIT_TEST(ProtoMetricsRevisionPreservesPendingUpdates) {
        TProtoMetricsCheckpointTest test;
        auto& tablet = test.Tablet();
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
        auto sample = test.Sample();
        tablet.UpdateResourceUsage(sample);
        const auto sent = tablet.GetProtoMetricsRevision();
        UNIT_ASSERT(tablet.IsProtoMetricsDirty()); // Execute without Complete remains dirty.
        auto unchangedScalars = sample;
        unchangedScalars.ClearGroupReadThroughput();
        unchangedScalars.ClearGroupWriteThroughput();
        tablet.UpdateResourceUsage(unchangedScalars);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetProtoMetricsRevision(), sent);
        tablet.ConfirmProtoMetricsPersistence(sent);
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
        tablet.UpdateResourceUsage(sample);
        tablet.UpdateResourceUsage(NKikimrTabletBase::TMetrics{});
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
        sample.SetStorage(150);
        tablet.UpdateResourceUsage(sample);
        const auto newer = tablet.GetProtoMetricsRevision();
        UNIT_ASSERT(newer > sent);
        tablet.ConfirmProtoMetricsPersistence(sent);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        tablet.ConfirmProtoMetricsPersistence(newer);
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
        sample.SetReadThroughput(250);
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        tablet.GetMutableResourceValues().Counter = 1;
        const auto counterRevision = tablet.GetProtoMetricsRevision();
        tablet.ConfirmProtoMetricsPersistence(counterRevision);
        tablet.ActualizeCounter();
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetResourceValues().Counter, 0);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetProtoMetricsRevision(), counterRevision);
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
    }

    Y_UNIT_TEST(StorageUserSurvivesCheckpointAndPartialUpdates) {
        TProtoMetricsCheckpointTest test;
        TLeaderTabletInfo& tablet = test.Tablet();
        NKikimrTabletBase::TMetrics report;
        report.SetStorageUser(75);
        tablet.UpdateResourceUsage(report);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        NKikimrTabletBase::TMetrics checkpoint;
        tablet.GetResourceValues().ToProto(&checkpoint);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint.GetStorageUser(), 75);

        TLeaderTabletInfo& restored = test.Tablet(2);
        restored.UpdateResourceUsage(checkpoint);
        NKikimrTabletBase::TMetrics partial;
        partial.SetStorage(100);
        restored.UpdateResourceUsage(partial);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetResourceValues().StorageUser, 75);
        restored.ConfirmProtoMetricsPersistence(restored.GetProtoMetricsRevision());

        report.SetStorageUser(0);
        restored.UpdateResourceUsage(report);
        UNIT_ASSERT(restored.IsProtoMetricsDirty());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetResourceValues().StorageUser, 0);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetResourceValues().Storage, 100);
    }

    Y_UNIT_TEST(ProtoMetricsThroughputComparatorMatchesSchema) {
        using TField = google::protobuf::FieldDescriptor;
        const auto* descriptor = NKikimrTabletBase::TThroughputRecord::descriptor();
        UNIT_ASSERT_VALUES_EQUAL(descriptor->field_count(), 3);
        UNIT_ASSERT_VALUES_EQUAL(descriptor->extension_range_count(), 0);
        const auto checkField = [&](int number, const char* name, TField::Type type) {
            const auto* field = descriptor->FindFieldByNumber(number);
            UNIT_ASSERT(field);
            UNIT_ASSERT_VALUES_EQUAL(field->name(), name);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(field->type()), static_cast<int>(type));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(field->label()), static_cast<int>(TField::LABEL_OPTIONAL));
        };
        checkField(1, "GroupID", TField::TYPE_UINT32);
        checkField(2, "Channel", TField::TYPE_UINT32);
        checkField(3, "Throughput", TField::TYPE_UINT64);
    }

    Y_UNIT_TEST(ProtoMetricsRevisionTracksGroupMetadata) {
        TProtoMetricsCheckpointTest test;
        auto& tablet = test.Tablet();
        auto sample = test.Sample();
        tablet.UpdateResourceUsage(sample);
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        sample.MutableGroupReadThroughput(0)->ClearChannel(); // GetChannel remains zero.
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        UNIT_ASSERT(!tablet.GetResourceValues().GroupReadThroughput[0].HasChannel());
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        auto* record = sample.MutableGroupReadThroughput(0);
        record->GetReflection()->MutableUnknownFields(record)->AddVarint(123, 1);
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
        record->GetReflection()->MutableUnknownFields(record)->Clear();
        record->GetReflection()->MutableUnknownFields(record)->AddVarint(123, 2);
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetResourceValues().GroupReadThroughput[0].SerializeAsString(), record->SerializeAsString());
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        sample.AddGroupReadThroughput()->CopyFrom(*sample.MutableGroupWriteThroughput(0));
        sample.MutableGroupReadThroughput(1)->SetGroupID(2);
        tablet.UpdateResourceUsage(sample);
        tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
        sample.MutableGroupReadThroughput()->SwapElements(0, 1);
        tablet.UpdateResourceUsage(sample);
        UNIT_ASSERT(tablet.IsProtoMetricsDirty());
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetResourceValues().GroupReadThroughput[0].GetGroupID(), 2);
    }

    Y_UNIT_TEST(ProtoMetricsRevisionTracksCPUWindowExpiration) {
        TTestBasicRuntime runtime(1, false);
        TAppPrepare app;
        SetupTabletServices(runtime, &app, true);
        auto storage = TProtoMetricsCheckpointTest::MakeStorage();
        THolder<TTestHive> hive;
        runtime.RunCall([&] {
            hive = MakeHolder<TTestHive>(storage.Get(), TActorId());
            hive->UpdateConfig([](NKikimrConfig::THiveConfig& config) {
                config.SetMetricsWindowSize(24);
            });
            auto& tablet = hive->GetTablet(1);
            tablet.SetType(TTabletTypes::Dummy);
            tablet.State = NHive::ETabletState::ReadyToWork;
            tablet.BecomeStopped(EHiveEventReason::StopRequest);
            tablet.MutableResourceMetricsAggregates().MaximumCPU.SetWindowSize(TDuration::MilliSeconds(24));
            auto high = TProtoMetricsCheckpointTest::Sample();
            high.SetCPU(200);
            tablet.UpdateResourceUsage(high);
            UNIT_ASSERT_VALUES_EQUAL(tablet.GetResourceValues().CPU, 200);
            tablet.ConfirmProtoMetricsPersistence(tablet.GetProtoMetricsRevision());
            return 0;
        });
        runtime.AdvanceCurrentTime(TDuration::MilliSeconds(120));
        runtime.RunCall([&] {
            auto& tablet = hive->GetTablet(1);
            UNIT_ASSERT(!tablet.IsProtoMetricsDirty());
            tablet.UpdateResourceUsage(TProtoMetricsCheckpointTest::Sample());
            UNIT_ASSERT_VALUES_EQUAL(tablet.GetResourceValues().CPU, 100);
            UNIT_ASSERT(tablet.IsProtoMetricsDirty());
            hive.Reset();
            return 0;
        });
    }

    Y_UNIT_TEST(ProtoMetricsRevisionRejectsPreviousIncarnation) {
        TProtoMetricsCheckpointTest test;
        auto& original = test.Tablet();
        original.UpdateResourceUsage(test.Sample());
        const auto saved = original.GetProtoMetricsRevision();
        test.Hive.Remove(1);
        auto& recreated = test.Tablet();
        UNIT_ASSERT(!recreated.IsProtoMetricsDirty());
        recreated.ConfirmProtoMetricsPersistence(saved);
        UNIT_ASSERT(!recreated.IsProtoMetricsDirty());

        auto sample = test.Sample();
        sample.SetStorage(200);
        recreated.UpdateResourceUsage(sample);
        UNIT_ASSERT(recreated.GetProtoMetricsRevision() > saved);
        recreated.ConfirmProtoMetricsPersistence(saved);
        UNIT_ASSERT(recreated.IsProtoMetricsDirty());
        recreated.ConfirmProtoMetricsPersistence(recreated.GetProtoMetricsRevision());
        UNIT_ASSERT(!recreated.IsProtoMetricsDirty());
    }

    Y_UNIT_TEST(PartialResourceUpdatesPreserveScalarTotalsAndGroups) {
        class TScalarAccountingHive : public TTestHive {
        public:
            using TTestHive::TTestHive;

            const TMetrics& ObjectMetrics(TFullObjectId objectId) const {
                return ObjectToTabletMetrics.at(objectId).Metrics;
            }

            const TMetrics& TypeMetrics(TTabletTypes::EType type) const {
                return TabletTypeToTabletMetrics.at(type).Metrics;
            }
        };

        TActorSystemStub actorSystem;
        auto storage = MakeIntrusive<TTabletStorageInfo>();
        storage->TabletType = TTabletTypes::Hive;
        TScalarAccountingHive hive(storage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
        });
        hive.MakeNodes(1);
        auto& node = hive.Node(1);
        auto& tablet = hive.GetTablet(1);
        tablet.SetType(TTabletTypes::Dummy);
        tablet.State = NHive::ETabletState::ReadyToWork;
        tablet.ObjectId = {1, 7};
        tablet.AssignDomains({1, 2}, {});
        tablet.GetMutableResourceValues().Counter = 1;
        UNIT_ASSERT(tablet.BecomeRunning(node.Id, EHiveEventReason::StatusOk));

        const auto check = [&](ui64 storageValue, ui64 read, ui64 write, ui64 groupRead) {
            for (const auto* values : {&hive.ObjectMetrics(tablet.GetObjectId()),
                                      &hive.TypeMetrics(tablet.GetTabletType())}) {
                UNIT_ASSERT_VALUES_EQUAL(values->CPU, 100);
                UNIT_ASSERT_VALUES_EQUAL(values->Memory, 1000);
                UNIT_ASSERT_VALUES_EQUAL(values->Network, 10);
                UNIT_ASSERT_VALUES_EQUAL(values->Counter, 0);
                UNIT_ASSERT_VALUES_EQUAL(values->Storage, storageValue);
                UNIT_ASSERT_VALUES_EQUAL(values->ReadThroughput, read);
                UNIT_ASSERT_VALUES_EQUAL(values->WriteThroughput, write);
                UNIT_ASSERT_VALUES_EQUAL(values->ReadIops, 0);
                UNIT_ASSERT_VALUES_EQUAL(values->WriteIops, 0);
            }
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node.ResourceValues), 100);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::Memory>(node.ResourceValues), 1000);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::Network>(node.ResourceValues), 10);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::Counter>(node.ResourceValues), 0);
            const auto& values = tablet.GetResourceValues();
            UNIT_ASSERT_VALUES_EQUAL(values.GroupReadThroughput.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(values.GroupReadThroughput.front().GetThroughput(), groupRead);
            UNIT_ASSERT_VALUES_EQUAL(values.GroupWriteThroughput.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(values.GroupWriteThroughput.front().GetThroughput(), 222);
        };

        NKikimrTabletBase::TMetrics full;
        full.SetCPU(100);
        full.SetMemory(1000);
        full.SetNetwork(10);
        full.SetStorage(100);
        full.SetReadThroughput(200);
        full.SetWriteThroughput(300);
        auto* readGroup = full.AddGroupReadThroughput();
        readGroup->SetGroupID(1);
        readGroup->SetChannel(0);
        readGroup->SetThroughput(111);
        auto* writeGroup = full.AddGroupWriteThroughput();
        writeGroup->SetGroupID(2);
        writeGroup->SetChannel(1);
        writeGroup->SetThroughput(222);
        tablet.UpdateResourceUsage(full);
        check(100, 200, 300, 111);

        NKikimrTabletBase::TMetrics partial;
        partial.SetStorage(150);
        partial.SetReadThroughput(250);
        partial.SetWriteThroughput(0);
        tablet.UpdateResourceUsage(partial);
        check(150, 250, 0, 111);
        tablet.UpdateResourceUsage(NKikimrTabletBase::TMetrics{});
        check(150, 250, 0, 111);

        NKikimrTabletBase::TMetrics groupsOnly;
        groupsOnly.AddGroupReadThroughput()->CopyFrom(*readGroup);
        groupsOnly.MutableGroupReadThroughput(0)->SetThroughput(333);
        tablet.UpdateResourceUsage(groupsOnly);
        check(150, 250, 0, 333);

        NKikimrTabletBase::TMetrics zero;
        zero.SetStorage(0);
        zero.SetReadThroughput(0);
        tablet.UpdateResourceUsage(zero);
        check(0, 0, 0, 333);
        UNIT_ASSERT(tablet.BecomeStopped(EHiveEventReason::StopRequest));
    }

    Y_UNIT_TEST(BecomeStartingRemovesLockedTabletFromPreviousNode) {
        TTabletStateTest test(2, true);
        auto& hive = test.Hive;
        auto& ownerNode = hive.Node(1);
        auto& reportingNode = hive.Node(2);

        TLeaderTabletInfo tablet(1, hive);
        tablet.SetType(TTabletTypes::Dummy);
        tablet.AssignDomains({1, 2}, {});
        tablet.SetLockedToActor(TActorId(ownerNode.Id, "owner"), TDuration::Seconds(60));
        tablet.GetMutableResourceValues().CPU = 100;
        tablet.BecomeUnknown(&ownerNode);
        UNIT_ASSERT_VALUES_EQUAL(ownerNode.GetTabletsTotal(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(ownerNode.ResourceValues), 100);

        // A late InbootTablets report must detach the old node before registering the new one.
        UNIT_ASSERT(tablet.BecomeStarting(reportingNode.Id, EHiveEventReason::BootQueue));
        UNIT_ASSERT_EQUAL(tablet.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STARTING);
        UNIT_ASSERT(tablet.Node == &reportingNode);
        UNIT_ASSERT_VALUES_EQUAL(ownerNode.GetTabletsTotal(), 0);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(ownerNode.ResourceValues), 0);
        UNIT_ASSERT_VALUES_EQUAL(reportingNode.GetTabletsTotal(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reportingNode.GetTabletsScheduled(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(reportingNode.ResourceValues), 100);

        UNIT_ASSERT(tablet.BecomeStopped(EHiveEventReason::StopRequest));
        UNIT_ASSERT_VALUES_EQUAL(ownerNode.GetTabletsTotal(), 0);
        UNIT_ASSERT_VALUES_EQUAL(reportingNode.GetTabletsTotal(), 0);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(reportingNode.ResourceValues), 0);
        // There must be no stale tablet left to trip BecomeDisconnected's empty-node assertion.
        UNIT_ASSERT(ownerNode.BecomeDisconnected());
        UNIT_ASSERT(ownerNode.IsDisconnected());
    }

    Y_UNIT_TEST(ConfigChangePreservesDeletingLockedTabletsAndPendingUnlock) {
        TTabletStateTest test(1);
        auto& hive = test.Hive;
        auto& node = hive.Node(1);
        const TActorId owner(node.Id, "owner");

        TLeaderTabletInfo deletingTablet(1, hive);
        deletingTablet.SetType(TTabletTypes::Dummy);
        deletingTablet.State = NHive::ETabletState::Deleting;
        deletingTablet.SetLockedToActor(owner, TDuration::Seconds(60));
        deletingTablet.GetMutableResourceValues().CPU = 100;
        deletingTablet.BecomeStopped(EHiveEventReason::StopRequest);

        TLeaderTabletInfo lockedTablet(2, hive);
        lockedTablet.SetType(TTabletTypes::Dummy);
        lockedTablet.State = NHive::ETabletState::ReadyToWork;
        lockedTablet.SetLockedToActor(owner, TDuration::Seconds(60));
        lockedTablet.PendingUnlockSeqNo = 42;
        lockedTablet.GetMutableResourceValues().CPU = 200;
        lockedTablet.BecomeStopped(EHiveEventReason::StopRequest);

        for (bool enabled : {true, false, true}) {
            hive.UpdateConfig([&](NKikimrConfig::THiveConfig& config) {
                config.SetLockedTabletsSendMetrics(enabled);
            });
            UNIT_ASSERT(deletingTablet.IsDeleting());
            UNIT_ASSERT_EQUAL(deletingTablet.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT(deletingTablet.Node == nullptr);
            UNIT_ASSERT_VALUES_EQUAL(deletingTablet.LockedToActor, owner);
            UNIT_ASSERT_EQUAL(lockedTablet.GetVolatileState(), enabled
                ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT_VALUES_EQUAL(lockedTablet.LockedToActor, owner);
            UNIT_ASSERT_VALUES_EQUAL(lockedTablet.LockedReconnectTimeout, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(lockedTablet.PendingUnlockSeqNo, 42);
            UNIT_ASSERT_VALUES_EQUAL(node.LockedTablets.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(node.GetTabletsTotal(), enabled ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node.ResourceValues), enabled ? 200 : 0);
        }
    }

    Y_UNIT_TEST(FreezePreservesLocalTabletPlacement) {
        for (auto state : {NKikimrHive::TABLET_VOLATILE_STATE_STARTING,
                           NKikimrHive::TABLET_VOLATILE_STATE_RUNNING,
                           NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN}) {
            TTabletStateTest test(1);
            auto& hive = test.Hive;
            auto& node = hive.Node(1);
            auto& tablet = test.CreateStoppedTablet(1);
            node.SetFreeze(true, EHiveEventReason::MonitoringRequest);
            if (state == NKikimrHive::TABLET_VOLATILE_STATE_STARTING) {
                tablet.BecomeStarting(node.Id, EHiveEventReason::BootQueue);
            } else if (state == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING) {
                tablet.BecomeRunning(node.Id, EHiveEventReason::StatusOk);
            } else {
                // UNKNOWN with a persisted NodeId is real placement recovered from storage.
                tablet.NodeId = node.Id;
                tablet.BecomeUnknown(&node);
            }
            UNIT_ASSERT_VALUES_EQUAL(tablet.PreferredNodeId, node.Id);
            UNIT_ASSERT(!node.FrozenTablets.empty());
            tablet.BecomeStopped(EHiveEventReason::StopRequest);
            UNIT_ASSERT_VALUES_EQUAL(tablet.PreferredNodeId, node.Id);
            node.SetFreeze(false, EHiveEventReason::MonitoringRequest);
            UNIT_ASSERT_VALUES_EQUAL(tablet.PreferredNodeId, 0);
        }
    }

    Y_UNIT_TEST(BecomeStartingMovesAlreadyStartingTabletToAnotherNode) {
        TTabletStateTest test(2);
        auto& hive = test.Hive;
        auto& tablet = test.CreateStoppedTablet(1);
        tablet.GetMutableResourceValues().CPU = 100;

        const auto checkStartingNode = [&](TNodeId nodeId) {
            UNIT_ASSERT_EQUAL(tablet.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STARTING);
            UNIT_ASSERT_VALUES_EQUAL(tablet.NodeId, 0);
            UNIT_ASSERT(tablet.Node == &hive.Node(nodeId));
            for (TNodeId id : {1, 2}) {
                const auto& node = hive.Node(id);
                UNIT_ASSERT_VALUES_EQUAL(node.GetTabletsTotal(), id == nodeId ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(node.GetTabletsScheduled(), id == nodeId ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node.ResourceValues), id == nodeId ? 100 : 0);
                // Boot failure handling must recognize the new Local and reject the old one.
                UNIT_ASSERT_VALUES_EQUAL(tablet.IsPresentOnLocal(node.Local), id == nodeId);
            }
        };

        UNIT_ASSERT(tablet.BecomeStarting(1, EHiveEventReason::BootQueue));
        checkStartingNode(1);
        UNIT_ASSERT(!tablet.BecomeStarting(1, EHiveEventReason::BootQueue));
        checkStartingNode(1);
        UNIT_ASSERT(tablet.BecomeStarting(2, EHiveEventReason::BootQueue));
        checkStartingNode(2);
        UNIT_ASSERT(!tablet.BecomeStarting(2, EHiveEventReason::BootQueue));
        checkStartingNode(2);

        UNIT_ASSERT(tablet.BecomeStopped(EHiveEventReason::StopRequest));
        for (TNodeId id : {1, 2}) {
            UNIT_ASSERT_VALUES_EQUAL(hive.Node(id).GetTabletsTotal(), 0);
            UNIT_ASSERT_VALUES_EQUAL(hive.Node(id).GetTabletsScheduled(), 0);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(hive.Node(id).ResourceValues), 0);
        }
    }

    Y_UNIT_TEST(LocalTabletStateChangesUpdateUsageMeasurement) {
        for (auto state : {NKikimrHive::TABLET_VOLATILE_STATE_STARTING,
                           NKikimrHive::TABLET_VOLATILE_STATE_RUNNING,
                           NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN}) {
            TTabletStateTest test(1);
            auto& hive = test.Hive;
            auto& node = hive.Node(1);
            auto& firstTablet = test.CreateStoppedTablet(1);
            if (state == NKikimrHive::TABLET_VOLATILE_STATE_STARTING) {
                UNIT_ASSERT(firstTablet.BecomeStarting(node.Id, EHiveEventReason::BootQueue));
            } else if (state == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING) {
                UNIT_ASSERT(firstTablet.BecomeRunning(node.Id, EHiveEventReason::StatusOk));
            } else {
                // UNKNOWN with a persisted NodeId is recovered local placement.
                firstTablet.NodeId = node.Id;
                firstTablet.BecomeUnknown(&node);
            }
            UNIT_ASSERT(node.LastScheduledTablet);
            UNIT_ASSERT(node.LastScheduledTablet->TabletId == firstTablet.GetFullTabletId());

            auto& secondTablet = test.CreateStoppedTablet(2);
            UNIT_ASSERT(secondTablet.BecomeStarting(node.Id, EHiveEventReason::BootQueue));
            UNIT_ASSERT(node.LastScheduledTablet);
            UNIT_ASSERT(node.LastScheduledTablet->TabletId == secondTablet.GetFullTabletId());

            // Stopping another local tablet changes the load being measured.
            UNIT_ASSERT(firstTablet.BecomeStopped(EHiveEventReason::StopRequest));
            UNIT_ASSERT(!node.LastScheduledTablet);
            UNIT_ASSERT(secondTablet.BecomeStopped(EHiveEventReason::StopRequest));

            UNIT_ASSERT(secondTablet.BecomeStarting(node.Id, EHiveEventReason::BootQueue));
            UNIT_ASSERT(node.LastScheduledTablet);
            UNIT_ASSERT(node.LastScheduledTablet->TabletId == secondTablet.GetFullTabletId());
            UNIT_ASSERT(secondTablet.BecomeStopped(EHiveEventReason::StopRequest));
            UNIT_ASSERT(!node.LastScheduledTablet);
            UNIT_ASSERT_VALUES_EQUAL(node.GetTabletsTotal(), 0);
        }
    }
}

Y_UNIT_TEST_SUITE(TCutHistoryRestrictions) {

    Y_UNIT_TEST(BasicTest) {
        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetCutHistoryAllowList("DataShard,Coordinator");
            config.SetCutHistoryDenyList("GraphShard");
        });
        UNIT_ASSERT(hive.IsCutHistoryAllowed(TTabletTypes::DataShard));
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::GraphShard));
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::Hive));
    }

    Y_UNIT_TEST(EmptyAllowList) {
        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetCutHistoryAllowList("");
            config.SetCutHistoryDenyList("GraphShard");
        });
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::GraphShard));
        UNIT_ASSERT(hive.IsCutHistoryAllowed(TTabletTypes::Hive));
    }

    Y_UNIT_TEST(EmptyDenyList) {
        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetCutHistoryAllowList("DataShard,Coordinator");
            config.SetCutHistoryDenyList("");
        });
        UNIT_ASSERT(hive.IsCutHistoryAllowed(TTabletTypes::DataShard));
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::GraphShard));
    }

    Y_UNIT_TEST(SameTabletInBothLists) {
        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetCutHistoryAllowList("DataShard,Coordinator");
            config.SetCutHistoryDenyList("SchemeShard,DataShard");
        });
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::DataShard));
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::SchemeShard));
        UNIT_ASSERT(!hive.IsCutHistoryAllowed(TTabletTypes::Hive));
        UNIT_ASSERT(hive.IsCutHistoryAllowed(TTabletTypes::Coordinator));
    }

    Y_UNIT_TEST(BothListsEmpty) {
        TIntrusivePtr<TTabletStorageInfo> hiveStorage = new TTabletStorageInfo;
        hiveStorage->TabletType = TTabletTypes::Hive;
        TTestHive hive(hiveStorage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetCutHistoryAllowList("");
            config.SetCutHistoryDenyList("");
        });
        UNIT_ASSERT(hive.IsCutHistoryAllowed(TTabletTypes::DataShard));
    }
}

Y_UNIT_TEST_SUITE(THiveScatterThresholdStatsTest) {
    Y_UNIT_TEST(ScatterThresholdResourceMinimumUsesPerResourceFloor) {
        TActorSystemStub actorSystem;
        auto storage = MakeIntrusive<TTabletStorageInfo>();
        storage->TabletType = TTabletTypes::Hive;
        TTestHive hive(storage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetMinNodeUsageToBalance(0.1);
            config.SetMaxResourceCounter(100);
        });
        hive.MakeNodes(2);
        hive.Node(1).ResourceMaximumValues = {100, 100, 100, 100};
        hive.Node(2).ResourceMaximumValues = {100, 100, 100, 100};
        auto& first = hive.Node(1).ResourceValues;
        auto& second = hive.Node(2).ResourceValues;
        std::get<NMetrics::EResource::Counter>(first) = 1;
        std::get<NMetrics::EResource::Counter>(second) = 9;
        std::get<NMetrics::EResource::CPU>(first) = 5;
        std::get<NMetrics::EResource::CPU>(second) = 20;
        std::get<NMetrics::EResource::Memory>(first) = 40;
        std::get<NMetrics::EResource::Memory>(second) = 50;
        std::get<NMetrics::EResource::Network>(first) = 2;
        std::get<NMetrics::EResource::Network>(second) = 3;

        const auto stats = hive.GetStats();
        // No tablet eligibility is involved in computing these statistics.
        UNIT_ASSERT_VALUES_EQUAL(stats.Values.size(), 2);
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Counter>(stats.MinResourceNormValues), 0.01, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::CPU>(stats.MinResourceNormValues), 0.1, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Memory>(stats.MinResourceNormValues), 0.4, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Network>(stats.MinResourceNormValues), 0.1, 1e-12);
    }

    Y_UNIT_TEST(ScatterThresholdResourceMinimumExcludesDownAndDeadNodes) {
        TActorSystemStub actorSystem;
        auto storage = MakeIntrusive<TTabletStorageInfo>();
        storage->TabletType = TTabletTypes::Hive;
        TTestHive hive(storage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig& config) {
            config.SetMinNodeUsageToBalance(0.1);
        });
        hive.MakeNodes(4);
        for (TNodeId nodeId = 1; nodeId <= 4; ++nodeId) {
            auto& node = hive.Node(nodeId);
            node.ResourceMaximumValues = {100, 100, 100, 100};
            std::get<NMetrics::EResource::CPU>(node.ResourceValues) = nodeId * 10;
        }
        hive.Node(1).Down = true;
        hive.Node(2).Local = TActorId();

        const auto stats = hive.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.Values.size(), 2);
        for (const auto& node : stats.Values) {
            UNIT_ASSERT_C(node.NodeId == 3 || node.NodeId == 4, node.NodeId);
        }
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::CPU>(stats.MinResourceNormValues), 0.3, 1e-12);
    }

    Y_UNIT_TEST(ScatterThresholdResourceMinimumForEmptyStats) {
        TActorSystemStub actorSystem;
        auto storage = MakeIntrusive<TTabletStorageInfo>();
        storage->TabletType = TTabletTypes::Hive;
        TTestHive hive(storage.Get(), TActorId());
        hive.UpdateConfig([](NKikimrConfig::THiveConfig&) {});
        const auto stats = hive.GetStats();
        UNIT_ASSERT(stats.Values.empty());
        UNIT_ASSERT_VALUES_EQUAL(max(stats.MinResourceNormValues), 0);
    }
}

// These tests only parse requests. No reset or delete operation is dispatched.
Y_UNIT_TEST_SUITE(THiveMonDestroyRequestTest) {
    static NActorsProto::TRemoteHttpInfo MakeRequest(const TString& page, const TString& target,
            const TString& keyData, bool form, bool queryPage = false)
    {
        NActorsProto::TRemoteHttpInfo request;
        request.SetMethod(HTTP_METHOD_POST);
        request.SetPath("/app");
        TCgiParameters params(target);
        params.emplace("key", MD5::Data(keyData));
        if (queryPage) {
            auto* param = request.AddQueryParams();
            param->SetKey("page");
            param->SetValue(page);
        } else {
            params.emplace("page", page);
        }
        for (const auto& [key, value] : params) {
            auto* param = form ? request.AddPostParams() : request.AddQueryParams();
            param->SetKey(key);
            param->SetValue(value);
        }
        return request;
    }

    static TMaybe<TMonDestroyTarget> Validate(NActorsProto::TRemoteHttpInfo request,
            TString& error, bool enabled = true)
    {
        NMon::TEvRemoteHttpInfo event(std::move(request));
        return ValidateMonDestroyRequest(event.GetMethod(), enabled, GetParams(&event), error);
    }

    Y_UNIT_TEST(TabletFormAndQueryCompatibility) {
        for (const TString page : {"ResetTablet", "DeleteTablet"}) {
            for (const bool form : {false, true}) {
                for (const bool queryPage : {false, true}) {
                    TString error;
                    const auto target = Validate(MakeRequest(page, "tablet=42", "42", form, queryPage), error);
                    UNIT_ASSERT_C(target, error);
                    UNIT_ASSERT_VALUES_EQUAL(target->TabletId, 42);
                    UNIT_ASSERT_VALUES_EQUAL(target->Owner, 0);
                }
            }
        }
    }

    Y_UNIT_TEST(OwnerFormAndQueryCompatibility) {
        for (const bool form : {false, true}) {
            for (const ui64 owner : {0, 7}) {
                const TString params = TStringBuilder() << "tablet=&owner=" << owner << "&owner_idx=0";
                const TString keyData = TStringBuilder() << owner << "0";
                TString error;
                const auto target = Validate(MakeRequest("DeleteTablet", params, keyData, form), error);
                UNIT_ASSERT_C(target, error);
                UNIT_ASSERT_VALUES_EQUAL(target->TabletId, 0);
                UNIT_ASSERT_VALUES_EQUAL(target->Owner, owner);
                UNIT_ASSERT_VALUES_EQUAL(target->OwnerIdx, 0);
            }
        }
    }

    Y_UNIT_TEST(SafetyChecks) {
        for (const TString page : {"ResetTablet", "DeleteTablet"}) {
            auto request = MakeRequest(page, "tablet=42", "42", true);
            TString error;
            UNIT_ASSERT(!Validate(request, error, false));
            UNIT_ASSERT_VALUES_EQUAL(error, "destroy operations are disabled");
            request.SetMethod(HTTP_METHOD_GET);
            UNIT_ASSERT(!Validate(request, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "Must use POST request");
            request = MakeRequest(page, "tablet=42", "incorrect", true);
            UNIT_ASSERT(!Validate(request, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "key parameter is incorrect");
            request = MakeRequest(page, "tablet=42", "42", true);
            // Explicitly remove the confirmation, independent of parameter order.
            for (auto& param : *request.MutablePostParams()) {
                if (param.GetKey() == "key") {
                    param.SetValue("");
                }
            }
            UNIT_ASSERT(!Validate(request, error));
        }
    }

    Y_UNIT_TEST(RejectInvalidTargets) {
        for (const TString target : {
                "",
                "tablet=",
                "tablet=0",
                "tablet=-1",
                "tablet=abc",
                "tablet=18446744073709551616",
                "owner=7",
                "owner_idx=0",
                "owner=7&owner_idx=-1",
                "tablet=42&owner=7&owner_idx=0",
                "tablet=42&tablet=42",
        }) {
            TString error;
            UNIT_ASSERT(!Validate(MakeRequest("DeleteTablet", target, "unused", true), error));
            UNIT_ASSERT_C(!error.empty(), target);
            UNIT_ASSERT_C(error != "key parameter is incorrect", target);
        }
        for (const TString name : {"tablet", "key", "page"}) {
            auto request = MakeRequest("DeleteTablet", "tablet=42", "42", true);
            for (const auto& param : request.GetPostParams()) {
                if (param.GetKey() == name) {
                    *request.AddQueryParams() = param;
                    break;
                }
            }
            TString error;
            UNIT_ASSERT(!Validate(request, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "duplicate operation parameters");
        }
        TString error;
        UNIT_ASSERT(!Validate(MakeRequest("ResetTablet", "owner=7&owner_idx=0", "70", true), error));
    }
}
