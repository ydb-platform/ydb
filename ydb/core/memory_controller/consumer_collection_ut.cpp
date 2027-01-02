#include <library/cpp/testing/unittest/registar.h>
#include "consumer_collection.h"

#include <atomic>
#include <thread>

namespace NKikimr::NMemory {

namespace {

TActorId Registrant(ui64 localId) {
    return TActorId(1, 0, localId, 0);
}

THashMap<TActorId, ui64> AsMap(const TConsumerLimitPlan& plan) {
    THashMap<TActorId, ui64> result;
    for (const auto& share : plan.Shares) {
        UNIT_ASSERT_C(result.emplace(share.Registrant, share.Bytes).second, "duplicate registrant in shares");
    }
    return result;
}

void AssertReport(const TConsumerReport& report, ui64 used, ui64 demand, ui64 reclaimable) {
    UNIT_ASSERT_VALUES_EQUAL(report.Used, used);
    UNIT_ASSERT_VALUES_EQUAL(report.Demand, demand);
    UNIT_ASSERT_VALUES_EQUAL(report.Reclaimable, reclaimable);
}

}

Y_UNIT_TEST_SUITE(TConsumerCollectionTest) {

Y_UNIT_TEST(SumsRegistrants) {
    TConsumerCollection collection;

    auto c1 = collection.Register(Registrant(1));
    auto c2 = collection.Register(Registrant(2));
    auto c3 = collection.Register(Registrant(3));
    UNIT_ASSERT_VALUES_EQUAL(collection.GetReport().PlanLimits(0).Shares.size(), 3);
    UNIT_ASSERT(c1.Get() != c2.Get() && c2.Get() != c3.Get() && c1.Get() != c3.Get());
    AssertReport(collection.GetReport().GetTotal(), 0, 0, 0);

    c1->SetReport({.Used = 100, .Demand = 150, .Reclaimable = 40});
    c2->SetReport({.Used = 200, .Demand = 200, .Reclaimable = 0});
    c3->SetReport({.Used = 300, .Demand = 350, .Reclaimable = 300});
    AssertReport(collection.GetReport().GetTotal(), 600, 700, 340);

    c1->SetReport({.Used = 50, .Demand = 60, .Reclaimable = 10});
    AssertReport(collection.GetReport().GetTotal(), 550, 610, 310);

    UNIT_ASSERT(collection.Unregister(Registrant(2)));
    UNIT_ASSERT_VALUES_EQUAL(collection.GetReport().PlanLimits(0).Shares.size(), 2);
    AssertReport(collection.GetReport().GetTotal(), 350, 410, 310);

    UNIT_ASSERT(!collection.Unregister(Registrant(2)));
    AssertReport(collection.GetReport().GetTotal(), 350, 410, 310);

    // A detached registrant's later reports change nothing
    c2->SetReport({.Used = 999, .Demand = 999, .Reclaimable = 999});
    AssertReport(collection.GetReport().GetTotal(), 350, 410, 310);
}

Y_UNIT_TEST(ReRegisterHandsOutFreshObject) {
    TConsumerCollection collection;

    auto stale = collection.Register(Registrant(7));
    stale->SetConsumption(1000);
    AssertReport(collection.GetReport().GetTotal(), 1000, 1000, 0);

    // The comeback gets a new object, so the old pointer no longer reaches the sum
    auto fresh = collection.Register(Registrant(7));
    UNIT_ASSERT(stale.Get() != fresh.Get());
    UNIT_ASSERT_VALUES_EQUAL(collection.GetReport().PlanLimits(0).Shares.size(), 1);
    AssertReport(collection.GetReport().GetTotal(), 0, 0, 0);

    fresh->SetConsumption(500);
    stale->SetConsumption(2000);
    AssertReport(collection.GetReport().GetTotal(), 500, 500, 0);
}

Y_UNIT_TEST(DesiredBelongsToTheRegistration) {
    TConsumerCollection collection;
    collection.Register(Registrant(1));
    collection.Register(Registrant(2));
    UNIT_ASSERT(collection.SetDesired(Registrant(1), 40, 1));
    auto report = collection.GetReport();
    report.Entries.front().PlannedLimit = 17;
    const auto shares = AsMap(report.PlanLimits(100));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 17);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 100);
    collection.Register(Registrant(1));
    UNIT_ASSERT(!collection.GetReport().Entries.front().Desired);
}

Y_UNIT_TEST(ClampsEachEntry) {
    TConsumerCollection collection;

    auto degraded = collection.Register(Registrant(1));
    auto invalid = collection.Register(Registrant(2));

    degraded->SetConsumption(500);
    AssertReport(degraded->GetReport(), 500, 500, 0);

    invalid->SetReport({ .Used = 100, .Demand = 50, .Reclaimable = 200, .IntentBytes = 150 });
    UNIT_ASSERT_VALUES_EQUAL(invalid->GetReport().IntentBytes, 100);
    AssertReport(invalid->GetReport(), 100, 100, 100);
    AssertReport(collection.GetReport().GetTotal(), 600, 600, 100);
}

Y_UNIT_TEST(LimitShareSingleRegistrantGetsWholeLimit) {
    TConsumerCollection collection;
    auto only = collection.Register(Registrant(1));

    // A cold single registrant with zero demand still gets the whole limit
    auto shares = AsMap(collection.GetReport().PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 1000);

    only->SetReport({.Used = 300, .Demand = 700, .Reclaimable = 0});
    shares = AsMap(collection.GetReport().PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 1000);

    // Demand above the limit still yields exactly the limit
    only->SetReport({.Used = 300, .Demand = 5000, .Reclaimable = 0});
    shares = AsMap(collection.GetReport().PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 1000);
}

Y_UNIT_TEST(LimitShareSplitsByDemandPlusSurplus) {
    TConsumerCollection collection;
    auto c1 = collection.Register(Registrant(1));
    auto c2 = collection.Register(Registrant(2));

    c1->SetReport({.Used = 100, .Demand = 300, .Reclaimable = 0});
    c2->SetReport({.Used = 200, .Demand = 200, .Reclaimable = 0});

    // Demands 300 + 200 fit into 600: proportional cut plus half of the 100 surplus each
    auto shares = AsMap(collection.GetReport().PlanLimits(600));
    UNIT_ASSERT_VALUES_EQUAL(shares.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 350);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 250);

    // Demands exceed 400: the 25-byte bootstrap slices plus the proportional cut of the remaining 350
    shares = AsMap(collection.GetReport().PlanLimits(400));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 235);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 165);

    // An idle registrant still receives its surplus split so it can start growing
    c1->SetReport({});
    shares = AsMap(collection.GetReport().PlanLimits(600));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 200);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 400);

    // With no demand at all the whole limit splits equally
    c2->SetReport({});
    shares = AsMap(collection.GetReport().PlanLimits(600));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 300);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 300);
}

Y_UNIT_TEST(LimitShareColdRegistrantGrowsOutOfZero) {
    constexpr ui64 Limit = 1'000'000;
    TConsumerCollection collection;
    auto warm = collection.Register(Registrant(1));
    auto cold = collection.Register(Registrant(2));
    warm->SetConsumption(Limit);

    // Both obey their limits and report only Used, the way the existing caches do
    ui64 previous = 0;
    for (int tick = 0; tick < 60; ++tick) {
        auto shares = AsMap(collection.GetReport().PlanLimits(Limit));
        UNIT_ASSERT_LE(shares.at(Registrant(1)) + shares.at(Registrant(2)), Limit);
        if (tick < 10) {
            UNIT_ASSERT_GT(shares.at(Registrant(2)), previous);
        }
        previous = shares.at(Registrant(2));
        warm->SetConsumption(shares.at(Registrant(1)));
        cold->SetConsumption(shares.at(Registrant(2)));
    }

    // Two saturated caches converge to an equal split instead of freezing the first comer's advantage
    UNIT_ASSERT_GE(previous, Limit * 45 / 100);
    UNIT_ASSERT_LE(previous, Limit * 55 / 100);
}

Y_UNIT_TEST(IdleDemandOnlyRegistrantsDoNotShrinkPageCache) {
    TConsumerCollection collection;
    auto pageCache = collection.Register(Registrant(1));
    pageCache->SetConsumption(1000);
    for (ui64 i = 2; i <= 100; ++i) { collection.Register(Registrant(i), true); }
    const auto shares = AsMap(collection.GetReport().PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 1000);
    for (ui64 i = 2; i <= 100; ++i) { UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(i)), 0); }
}

Y_UNIT_TEST(ReclaimReservationIncludesMetadata) {
    TConsumerCollection collection;
    auto cache = collection.Register(Registrant(1));
    cache->SetReport(
        {
            .Used = 1000,
            .Demand = 1000,
            .Reclaimable = 400,
            .MetadataBytes = 600,
            .ActivePagesReservationPercent = 50,
        });
    const auto report = collection.GetReport();
    UNIT_ASSERT_VALUES_EQUAL(report.GetTotal().MetadataBytes, 600);
    UNIT_ASSERT_VALUES_EQUAL(report.GetUsageAfterReclaim(600), 600);
}

Y_UNIT_TEST(ReclaimForecastExcludesNewGrowth) {
    constexpr ui64 MiB = 1024 * 1024;
    constexpr ui64 KiB = 1024;
    TConsumerCollection collection;
    auto active = collection.Register(Registrant(1));
    auto idle = collection.Register(Registrant(2), true);
    active->SetConsumption(409 * MiB);
    idle->SetReport({ .Demand = 409 * MiB });
    const auto report = collection.GetReport();

    const auto plan = report.PlanLimits(410 * MiB);
    const auto shares = AsMap(plan);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 230 * MiB + 640 * KiB);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 179 * MiB + 384 * KiB);
    UNIT_ASSERT_VALUES_EQUAL(plan.ReservationBytes, shares.at(Registrant(2)));
    UNIT_ASSERT_VALUES_EQUAL(report.GetUsageAfterReclaim(410 * MiB), 409 * MiB);
}

Y_UNIT_TEST(DemandOnlySharesAreBoundedByDemandAndRetireAfterLastRelease) {
    TConsumerCollection collection;
    auto pageCache = collection.Register(Registrant(1));
    auto graph = collection.Register(Registrant(2), true);
    graph->SetReport({.Used = 100, .Demand = 200});
    auto shares = AsMap(collection.GetReport().PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 800);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 200);
    // A dead actor can still have reservations owned by a background build.
    UNIT_ASSERT(collection.Unregister(Registrant(2)));
    collection.CollectRetired();
    const auto retiring = collection.GetReport();
    AssertReport(retiring.GetTotal(), 100, 100, 0);
    shares = AsMap(retiring.PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.size(), 1);
    UNIT_ASSERT(!shares.contains(Registrant(2)));

    graph->SetReport({});
    collection.CollectRetired();
    AssertReport(collection.GetReport().GetTotal(), 0, 0, 0);
    graph->SetConsumption(100);
    const auto collected = collection.GetReport();
    AssertReport(collected.GetTotal(), 0, 0, 0);
    shares = AsMap(collected.PlanLimits(1000));
    UNIT_ASSERT_VALUES_EQUAL(shares.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 1000);
}

Y_UNIT_TEST(ReclaimLeavesUnreclaimableUsage) {
    TConsumerCollection collection;
    auto c1 = collection.Register(Registrant(1));
    auto c2 = collection.Register(Registrant(2));
    auto c3 = collection.Register(Registrant(3));
    c1->SetReport({.Used = 500, .Demand = 500, .Reclaimable = 300});
    c2->SetReport({.Used = 300, .Demand = 300, .Reclaimable = 100});
    c3->SetReport({.Used = 200, .Demand = 200, .Reclaimable = 0});

    const auto report = collection.GetReport();
    UNIT_ASSERT_VALUES_EQUAL(report.GetUsageAfterReclaim(0), 600);
    UNIT_ASSERT_VALUES_EQUAL(report.GetUsageAfterReclaim(200), 600);

    c1->SetConsumption(500);
    c2->SetConsumption(300);
    UNIT_ASSERT_VALUES_EQUAL(collection.GetReport().GetUsageAfterReclaim(0), 1000);
}

Y_UNIT_TEST(LimitSharesUseFullRegistrantDemand) {
    TConsumerCollection collection;
    collection.Register(Registrant(1), true)->SetReport({ .Demand = 2048 });
    collection.Register(Registrant(2), true)->SetReport({ .Demand = 6144 });

    auto shares = AsMap(collection.GetReport().PlanLimits(1024));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 256);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 768);

    collection.Register(Registrant(3))->SetReport({ .LimitCap = 0 });
    shares = AsMap(collection.GetReport().PlanLimits(1024));
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 256);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(2)), 768);
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(3)), 0);
}

Y_UNIT_TEST(LimitShareRedistributionPreservesRoundingWithLargeDemand) {
    constexpr ui64 Limit = ui64{ 64 } << 30;
    constexpr ui64 RecipientCount = 6;
    TConsumerCollection collection;
    collection.Register(Registrant(1))->SetReport({ .Demand = Limit, .LimitCap = 0 });
    for (ui64 i = 0; i < RecipientCount; ++i) {
        collection.Register(Registrant(i + 2), true)->SetReport({ .Demand = Limit });
    }

    const auto report = collection.GetReport();
    UNIT_ASSERT_VALUES_EQUAL(report.GetTotal().Demand, (RecipientCount + 1) * Limit);
    const auto plan = report.PlanLimits(Limit);
    const auto shares = AsMap(plan);
    const ui64 bootstrap = Limit / 8;
    const ui64 baseShare = (Limit - bootstrap) / (RecipientCount + 1);
    const ui64 forfeited = bootstrap + baseShare;
    ui64 redistributed = 0;
    ui64 total = 0;
    UNIT_ASSERT_VALUES_EQUAL(shares.at(Registrant(1)), 0);
    for (ui64 i = 0; i < RecipientCount; ++i) {
        const ui64 cumulative = forfeited * (i + 1) / RecipientCount;
        const auto share = shares.at(Registrant(i + 2));
        UNIT_ASSERT_VALUES_EQUAL(share, baseShare + cumulative - redistributed);
        redistributed = cumulative;
        total += share;
    }
    UNIT_ASSERT_VALUES_EQUAL(total, Limit);
    UNIT_ASSERT_VALUES_EQUAL(plan.LimitBytes, Limit);
}

Y_UNIT_TEST(ConcurrentReports) {
    TConsumerCollection collection;

    constexpr size_t ReporterCount = 4;
    constexpr size_t Rounds = 200;
    constexpr ui64 FinalUsed = 3000;

    TVector<TIntrusivePtr<TRegistrantConsumer>> stable;
    for (size_t i = 0; i < ReporterCount; ++i) {
        stable.push_back(collection.Register(Registrant(i + 1)));
    }
    // Replaced victim objects stay alive: the victim writer may still hold one it loaded before a replacement
    TVector<TIntrusivePtr<TRegistrantConsumer>> victims{collection.Register(Registrant(100))};
    std::atomic<TRegistrantConsumer*> victim = victims.back().Get();
    std::atomic<ui64> victimWrites = 0;
    std::atomic<size_t> started = 0;
    std::atomic<bool> stop = false;

    TVector<std::thread> threads;
    for (size_t i = 0; i < ReporterCount; ++i) {
        threads.emplace_back([&, consumer = stable[i]] {
            started.fetch_add(1);
            for (ui64 iteration = 0; !stop.load(); ++iteration) {
                const ui64 used = iteration % FinalUsed;
                consumer->SetReport(
                    { .Used = used,
                      .Demand = used + 2,
                      .Reclaimable = used / 3,
                      .IntentBytes = used });
            }
            consumer->SetReport(
                { .Used = FinalUsed, .Demand = FinalUsed + 2, .IntentBytes = FinalUsed });
        });
    }
    threads.emplace_back([&] {
        started.fetch_add(1);
        for (ui64 iteration = 0; !stop.load(); ++iteration) {
            victim.load()->SetConsumption(iteration % FinalUsed);
            victimWrites.fetch_add(1);
        }
        victim.load()->SetConsumption(FinalUsed);
    });

    while (started.load() < threads.size()) {
        std::this_thread::yield();
    }
    // The writers run for the whole loop; each replacement is written to before the next round
    bool mixedReport = false;
    for (size_t round = 0; round < Rounds; ++round) {
        for (const auto& consumer : stable) {
            const auto snapshot = consumer->GetReport();
            mixedReport |= snapshot.IntentBytes != snapshot.Used;
        }
        const auto report = collection.GetReport();
        const auto& total = report.GetTotal();
        UNIT_ASSERT_C(total.Used <= (ReporterCount + 1) * FinalUsed, "sum overflow, total.Used = " << total.Used);
        UNIT_ASSERT_C(total.Reclaimable <= total.Used, "clamp broken, total.Reclaimable = " << total.Reclaimable);
        UNIT_ASSERT_C(total.Demand >= total.Used, "clamp broken, total.Demand = " << total.Demand);
        const auto plan = report.PlanLimits(total.Used / 2);
        UNIT_ASSERT_VALUES_EQUAL(plan.Shares.size(), ReporterCount + 1);
        UNIT_ASSERT_GE(report.GetUsageAfterReclaim(total.Used / 2), total.Used - total.Reclaimable);
        UNIT_ASSERT(collection.Unregister(Registrant(100)));
        victims.push_back(collection.Register(Registrant(100)));
        const ui64 writesBefore = victimWrites.load();
        victim.store(victims.back().Get());
        while (victimWrites.load() < writesBefore + 2) {
            std::this_thread::yield();
        }
    }
    stop.store(true);
    for (auto& thread : threads) {
        thread.join();
    }

    UNIT_ASSERT(!mixedReport);

    // Every writer ends on a known report into its current object, so the sum is exact
    AssertReport(
        collection.GetReport().GetTotal(), (ReporterCount + 1) * FinalUsed,
        ReporterCount * (FinalUsed + 2) + FinalUsed, 0);
}

}

}
