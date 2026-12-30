#include "skeleton_disk_resource_publisher.h"
#include "skeleton_disk_resource_window.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TDiskResourcePublisherTest) {
    Y_UNIT_TEST(PublishesCappedDebtAndStopsOnPoison) {
        TTestActorRuntimeBase runtime;
        runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&, TDuration, TInstant&) {
            return false;
        });
        runtime.Initialize();
        TCostMetricsParameters parameters;
        parameters.TimeProvider = runtime.GetTimeProvider();
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TIntrusivePtr<TBlobStorageGroupInfo> group = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone);
        const TIntrusivePtr<TVDiskContext> vctx = MakeIntrusive<TVDiskContext>(TActorId(), group->PickTopology(),
            counters, TVDiskID(0, 1, 0, 0, 0), nullptr, NPDisk::DEVICE_TYPE_ROT);
        vctx->CostTracker = std::make_unique<TBsCostTracker>(group->Type, NPDisk::DEVICE_TYPE_ROT, counters, parameters);
        const TIntrusivePtr<NMonitoring::TDynamicCounters> cost = counters->FindSubgroup("subsystem", "advancedCost");
        const NMonitoring::TDynamicCounters::TCounterPtr red = cost->FindCounter("BurstDetector_redMs");
        const NMonitoring::TDynamicCounters::TCounterPtr green = cost->FindCounter("BurstDetector_greenMs");
        UNIT_ASSERT(green && green->ForDerivative());
        UNIT_ASSERT(red && red->ForDerivative());
        UNIT_ASSERT(!cost->FindCounter("BurstDetector_state"));
        UNIT_ASSERT(!cost->FindCounter("BurstDetector_count"));

        vctx->CostTracker->UpdatePDiskParameters(1, 4);
        vctx->CostTracker->CountUserCost<TEvBlobStorage::TEvVPut>(10'000'000'000);
        runtime.AdvanceCurrentTime(TDuration::MicroSeconds(250'500));
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 0);
        const TActorId publisher = runtime.Register(CreateDiskResourcePublisher(vctx, TDuration::MicroSeconds(1'000'500), true));
        TDispatchOptions bootstrap;
        bootstrap.OnlyMailboxes.emplace_back(publisher.NodeId(), publisher.Hint());
        bootstrap.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap);
        runtime.DispatchEvents(bootstrap);
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 200);
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 50);
        UNIT_ASSERT(!vctx->CostTracker->GetPublishedDiskResourceValues());

        vctx->CostTracker->CountUserCost<TEvBlobStorage::TEvVPut>(1'000);
        vctx->CostTracker->CountInternalCost<TEvBlobStorage::TEvVGet>(1'001);
        runtime.SimulateSleep(TDuration::MilliSeconds(1100));
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 200);
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 1051);
        const std::optional<TVDiskResourceValues> values = vctx->CostTracker->GetPublishedDiskResourceValues();
        UNIT_ASSERT(values);
        UNIT_ASSERT_GT(values->ObservedAtUs, 0);
        UNIT_ASSERT(values->ObservedAtUs <= runtime.GetCurrentTime().MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(values->DiskResourceAvailable, 250'000'000);
        UNIT_ASSERT_VALUES_EQUAL(values->DiskResourceConsumed, 2000);
        UNIT_ASSERT_VALUES_EQUAL(values->BurstDurationRatio, 0);
        UNIT_ASSERT_VALUES_EQUAL(cost->FindSubgroup("operation", "write")->FindCounter("UserDiskCost")->Val(), 10'000'001'000);

        parameters.BurstThresholdNs = 25'000'000;
        vctx->CostTracker->CountUserCost<TEvBlobStorage::TEvVPut>(10'000'000'000);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(vctx->CostTracker->GetPublishedDiskResourceValues().value().ObservedAtUs, values->ObservedAtUs);
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 250);
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 2001);

        runtime.Send(publisher, runtime.AllocateEdgeActor(), new TEvents::TEvPoison);
        runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT(!runtime.FindActor(publisher));
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 2001);
    }

    Y_UNIT_TEST(WindowUsesRateExtremaAndDurationWeightedBurstRatio) {
        TVDiskResourceWindow window(TDuration::Seconds(3));
        UNIT_ASSERT(!window.Observe({TMonotonic::Zero(), TDuration::Zero(), 200, 50, 0, 0}));
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(1), TDuration::Seconds(1), 150, 50, 700'000'000, 300'000'000}));
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(3), TDuration::Seconds(2), 300, 401, 1'500'000'000, 500'000'000}));

        const std::optional<TVDiskResourceValues> metrics = window.Summarize();
        UNIT_ASSERT(metrics);
        UNIT_ASSERT_VALUES_EQUAL(metrics->DiskResourceAvailable, 150);
        UNIT_ASSERT_VALUES_EQUAL(metrics->DiskResourceConsumed, 200);
        UNIT_ASSERT_VALUES_EQUAL(metrics->BurstDurationRatio, 266);

        UNIT_ASSERT(!window.Observe({TMonotonic::Seconds(304), TDuration::Seconds(301), 300, 99, 301'000'000'000, 0}));
        UNIT_ASSERT(!window.Summarize());
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(305), TDuration::Seconds(1), 300, 25, 1'000'000'000, 0}));

        const std::optional<TVDiskResourceValues> resumed = window.Summarize();
        UNIT_ASSERT(resumed);
        UNIT_ASSERT_VALUES_EQUAL(resumed->DiskResourceAvailable, 300);
        UNIT_ASSERT_VALUES_EQUAL(resumed->DiskResourceConsumed, 25);
        UNIT_ASSERT_VALUES_EQUAL(resumed->BurstDurationRatio, 0);
    }

    Y_UNIT_TEST(WindowExpiresMinimumAtFiveMinutes) {
        constexpr TDuration interval = TDuration::Seconds(150);
        TVDiskResourceWindow window(interval);
        UNIT_ASSERT(!window.Observe({TMonotonic::Zero(), TDuration::Zero(), 200, 0, 0, 0}));
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(150), interval, 100, 0, interval.NanoSeconds(), 0}));
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(300), interval, 200, 0, interval.NanoSeconds(), 0}));
        UNIT_ASSERT_VALUES_EQUAL(window.Summarize().value().DiskResourceAvailable, 100);

        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(450), interval, 300, 0, interval.NanoSeconds(), 0}));
        UNIT_ASSERT_VALUES_EQUAL(window.Summarize().value().DiskResourceAvailable, 200);
    }

    Y_UNIT_TEST(WindowResumesAsSoonAsAvailabilityIsKnown) {
        TVDiskResourceWindow window(TDuration::Seconds(3));
        UNIT_ASSERT(!window.Observe({TMonotonic::Seconds(1), TDuration::Zero(), 50, 900, 0, 0}));
        UNIT_ASSERT(!window.Observe({TMonotonic::Seconds(2), TDuration::Seconds(1), std::nullopt, 1000, 1'000'000'000, 0}));
        UNIT_ASSERT(!window.Summarize());
        UNIT_ASSERT(window.Observe({TMonotonic::Seconds(3), TDuration::Seconds(1), 60, 100, 1'000'000'000, 0}));
        const std::optional<TVDiskResourceValues> metrics = window.Summarize();
        UNIT_ASSERT(metrics);
        UNIT_ASSERT_VALUES_EQUAL(metrics->DiskResourceAvailable, 60);
        UNIT_ASSERT_VALUES_EQUAL(metrics->DiskResourceConsumed, 100);
    }

    Y_UNIT_TEST(WindowHandlesOverflowWhenScalingRates) {
        TVDiskResourceWindow window(TDuration::Seconds(3));
        constexpr ui64 max = std::numeric_limits<ui64>::max();
        UNIT_ASSERT(!window.Observe({TMonotonic::Zero(), TDuration::Zero(), 50, 0, 0, 0}));
        UNIT_ASSERT(window.Observe({TMonotonic::MicroSeconds(1), TDuration::MicroSeconds(1), 50, max, 500, 500}));

        const std::optional<TVDiskResourceValues> metrics = window.Summarize();
        UNIT_ASSERT(metrics);
        UNIT_ASSERT_VALUES_EQUAL(metrics->DiskResourceConsumed, max);
        UNIT_ASSERT_VALUES_EQUAL(metrics->BurstDurationRatio, 500);
    }
}

} // namespace NKikimr
