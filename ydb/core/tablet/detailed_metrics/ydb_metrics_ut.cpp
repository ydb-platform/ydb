#include "ut_helpers.h"
#include "ydb_metrics_mapper.h"

#include <ydb/core/protos/counters_datashard.pb.h>
#include <ydb/core/protos/counters_detailed_datashard.pb.h>
#include <ydb/core/protos/counters_keyvalue.pb.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/sys_view/common/db_counters.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/tablet/tablet_counters_app.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <library/cpp/testing/unittest/registar.h>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NDetailedMetricsTests;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

/**
 * Create and initialize the Tablet Counters Aggregator actor.
 *
 * @param[in] runtime The test runtime
 * @param[in] follower Whether to create the aggregator of the followers
 *
 * @return The ID of the Tablet Counters Aggregator actor
 */
TActorId InitializeTabletCountersAggregator(TTestBasicRuntime& runtime, bool follower = false) {
    // Register the Tablet Counters Aggregator actor
    TActorId aggregatorId = runtime.Register(CreateTabletCountersAggregator(follower));
    runtime.EnableScheduleForActor(aggregatorId);

    // Wait for the TEvBootstrap event to be processed, after this the actor is ready
    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);

    runtime.DispatchEvents(options);
    return aggregatorId;
}

/**
 * Force the Tablet Counters Aggregator actor to recalculate and update all YDB metrics.
 *
 * @param[in] runtime The test runtime
 * @param[in] aggregatorId The ID of the Tablet Counters Aggregator actor
 * @param[in] edgeActorId The ID of the edge actor used for sending all messages
 */
void ForceCounterRecalculation(
    TTestBasicRuntime& runtime,
    const TActorId& aggregatorId,
    const TActorId& edgeActorId
) {
    // The aggregator uses TEvWakeup for recalculating all metrics,
    // but it only happens every 4 seconds. Sending this event explicitly
    // will force an immediate recalculation
    runtime.Send(
        IEventHandle::Create(
            aggregatorId,
            edgeActorId,
            NActors::NewEvent<NActors::TEvents::TEvWakeup>()
        )
    );
}

/**
 * Send low level metrics to the Tablet Counters Aggregator for the given DataShard tablet.
 *
 * @param[in] runtime The test runtime
 * @param[in] aggregatorId The ID of the Tablet Counters Aggregator actor
 * @param[in] edgeActorId The ID of the edge actor used for sending all messages
 * @param[in] tabletId The ID of the DataShard tablet
 * @param[in] cpuLoadPercentage The CPU load percentage to report for this tablet
 * @param[in] followerId The follower ID of the tablet (0 = leader)
 */
void SendDataShardMetrics(
    TTestBasicRuntime& runtime,
    const TActorId& aggregatorId,
    const TActorId& edgeActorId,
    ui64 tabletId,
    ui32 cpuLoadPercentage,
    ui32 followerId = 0
) {
    // Populate executor counters with some fake values
    auto executorCounters = MakeHolder<TExecutorCounters>();
    auto executorCountersBaseline = MakeHolder<TExecutorCounters>();

    executorCounters->RememberCurrentStateAsBaseline(*executorCountersBaseline);

    executorCounters->Simple()[TExecutorCounters::DB_UNIQUE_ROWS_TOTAL] = 1000 + tabletId;
    executorCounters->Simple()[TExecutorCounters::DB_UNIQUE_DATA_BYTES] = 2000 + tabletId;

    executorCounters->Cumulative()[TExecutorCounters::TX_BYTES_CACHED].Increment(3000 + tabletId);
    executorCounters->Cumulative()[TExecutorCounters::TX_BYTES_READ].Increment(4000 + tabletId);

    // Populate DataShard counters with some fake values
    auto tabletCounters = CreateAppCountersByTabletType(TTabletTypes::DataShard);
    auto tabletCountersBaseline = CreateAppCountersByTabletType(TTabletTypes::DataShard);

    tabletCounters->RememberCurrentStateAsBaseline(*tabletCountersBaseline);

    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_UPDATE_ROW].Increment(5000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_UPDATE_ROW_BYTES].Increment(6000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_SELECT_ROW].Increment(10007000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_SELECT_RANGE_ROWS].Increment(20008000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_SELECT_ROW_BYTES].Increment(30009000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_SELECT_RANGE_BYTES].Increment(40010000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_ERASE_ROW].Increment(11000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_ENGINE_HOST_ERASE_ROW_BYTES].Increment(12000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_UPLOAD_ROWS].Increment(13000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_UPLOAD_ROWS_BYTES].Increment(14000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_SCANNED_ROWS].Increment(15000 + tabletId);
    tabletCounters->Cumulative()[NDataShard::COUNTER_SCANNED_BYTES].Increment(16000 + tabletId);

    // Send these counters to the Tablet Counters Aggregator
    runtime.Send(
        IEventHandle::Create(
            aggregatorId,
            edgeActorId,
            NActors::NewEvent<TEvTabletCounters::TEvTabletAddCounters>(
                MakeIntrusive<TEvTabletCounters::TInFlightCookie>(),
                tabletId,
                TTabletTypes::DataShard,
                TPathId(1113, 1001),
                executorCounters->MakeDiffForAggr(*executorCountersBaseline),
                tabletCounters->MakeDiffForAggr(*tabletCountersBaseline),
                followerId
            )
        )
    );

    // NOTE: Tablet Counters Aggregator automatically differentiates cumulative
    //       counters and uses the differential to update the associated histograms
    //       (if present). It uses the time between consecutive TEvTabletAddCounters
    //       messages (per tablet ID and follower ID) to calculate the differential.
    //
    //       The code here sends the main update with all counters as needed,
    //       but the CPU consumption value is set to zero. Then the time is moved
    //       forward by exactly 1 second and a new update is sent with only
    //       the CPU consumption value.
    executorCounters->RememberCurrentStateAsBaseline(*executorCountersBaseline);
    tabletCounters->RememberCurrentStateAsBaseline(*tabletCountersBaseline);

    executorCounters->Cumulative()[TExecutorCounters::CONSUMED_CPU].Increment(
        cpuLoadPercentage * 10000 + tabletId
    );

    runtime.AdvanceCurrentTime(TDuration::Seconds(1));
    runtime.Send(
        IEventHandle::Create(
            aggregatorId,
            edgeActorId,
            NActors::NewEvent<TEvTabletCounters::TEvTabletAddCounters>(
                MakeIntrusive<TEvTabletCounters::TInFlightCookie>(),
                tabletId,
                TTabletTypes::DataShard,
                TPathId(1113, 1001),
                executorCounters->MakeDiffForAggr(*executorCountersBaseline),
                tabletCounters->MakeDiffForAggr(*tabletCountersBaseline),
                followerId
            )
        )
    );
}

} // namespace <anonymous>

/**
 * Unit tests for the public YDB metrics logic in the Tablet Counters Aggregator.
 */
Y_UNIT_TEST_SUITE(TTabletCountersAggregatorYdbMetricsTest) {
    /**
     * Verify that the Tablet Counters Aggregator handles YDB metrics correctly,
     * if there are no metrics from any tablets yet.
     */
    Y_UNIT_TEST(NoTabletMetrics) {
        TTestBasicRuntime runtime(1);
        runtime.Initialize(TAppPrepare().Unwrap());

        TActorId aggregatorId = InitializeTabletCountersAggregator(runtime);
        TActorId edgeActorId = runtime.AllocateEdgeActor();

        // Do not send any tablet metrics, just force the YDB metrics to be recalculated
        ForceCounterRecalculation(runtime, aggregatorId, edgeActorId);

        // The "ydb" counter group should contain all zero values
        auto ydbCounters = runtime.GetAppData(0).Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(ydbCounters);

        TString countersJson = NormalizeJson(NMonitoring::ToJson(*ydbCounters));
        Cerr << "TEST Current counters:" << Endl << countersJson << Endl;

        TString expectedJson = NormalizeJson(
R"json(
{
  "sensors": [
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.topic.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.limit_shards"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.storage.limit_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.storage.reserved_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.throughput.limit_bytes_per_second"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.used_shards"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.bulk_upsert.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.bulk_upsert.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.erase.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.erase.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.scan.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.scan.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.write.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.write.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.bulk_upsert.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.bulk_upsert.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.cache_hit.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.cache_miss.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.consumed_cpu_us"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.erase.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.erase.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.read.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.read.rows"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "table.datashard.row_count"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.scan.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.scan.rows"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "table.datashard.size_bytes"
      },
      "value": 0
    },
    {
      "hist": {
        "bounds": [
          0,
          10,
          20,
          30,
          40,
          50,
          60,
          70,
          80,
          90,
          100
        ],
        "buckets": [
          0,
          0,
          0,
          0,
          0,
          0,
          0,
          0,
          0,
          0,
          0
        ],
        "inf": 0
      },
      "kind": "HIST",
      "labels": {
        "name": "table.datashard.used_core_percents"
      }
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.write.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.write.rows"
      },
      "value": 0
    }
  ]
}
)json"
        );

        UNIT_ASSERT_EQUAL_C(
            countersJson,
            expectedJson,
            "Expected JSON:" << Endl << expectedJson
        );
    }

    /**
     * Verify that the Tablet Counters Aggregator handles YDB metrics,
     * mapped from DataShard low level metrics.
     */
    Y_UNIT_TEST(DataShardMetrics) {
        TTestBasicRuntime runtime(1);
        runtime.Initialize(TAppPrepare().Unwrap());

        TActorId aggregatorId = InitializeTabletCountersAggregator(runtime);
        TActorId edgeActorId = runtime.AllocateEdgeActor();

        // Send some fake DataShard metrics and force the YDB metrics to be recalculated
        SendDataShardMetrics(runtime, aggregatorId, edgeActorId, 1, 20);
        SendDataShardMetrics(runtime, aggregatorId, edgeActorId, 20, 40);
        SendDataShardMetrics(runtime, aggregatorId, edgeActorId, 300, 60);

        ForceCounterRecalculation(runtime, aggregatorId, edgeActorId);

        // The "ydb" counter group should contain the correct non-zero values for all metrics
        auto ydbCounters = runtime.GetAppData(0).Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(ydbCounters);

        TString countersJson = NormalizeJson(NMonitoring::ToJson(*ydbCounters));
        Cerr << "TEST Current counters:" << Endl << countersJson << Endl;

        TString expectedJson = NormalizeJson(
R"json(
{
  "sensors": [
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.limit_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.table.used_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.topic.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes.hdd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.storage.used_bytes.ssd"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.limit_shards"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.storage.limit_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.storage.reserved_bytes"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.throughput.limit_bytes_per_second"
      },
      "value": 0
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "resources.stream.used_shards"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.bulk_upsert.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.bulk_upsert.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.erase.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.erase.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.scan.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.scan.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.write.bytes"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.columnshard.write.rows"
      },
      "value": 0
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.bulk_upsert.bytes"
      },
      "value": 42321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.bulk_upsert.rows"
      },
      "value": 39321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.cache_hit.bytes"
      },
      "value": 9321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.cache_miss.bytes"
      },
      "value": 12321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.consumed_cpu_us"
      },
      "value": 1200321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.erase.bytes"
      },
      "value": 36321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.erase.rows"
      },
      "value": 33321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.read.bytes"
      },
      "value": 210057642
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.read.rows"
      },
      "value": 90045642
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "table.datashard.row_count"
      },
      "value": 3321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.scan.bytes"
      },
      "value": 48321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.scan.rows"
      },
      "value": 45321
    },
    {
      "kind": "GAUGE",
      "labels": {
        "name": "table.datashard.size_bytes"
      },
      "value": 6321
    },
    {
      "hist": {
        "bounds": [
          0,
          10,
          20,
          30,
          40,
          50,
          60,
          70,
          80,
          90,
          100
        ],
        "buckets": [
          0,
          0,
          0,
          1,
          0,
          1,
          0,
          1,
          0,
          0,
          0
        ],
        "inf": 0
      },
      "kind": "HIST",
      "labels": {
        "name": "table.datashard.used_core_percents"
      }
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.write.bytes"
      },
      "value": 18321
    },
    {
      "kind": "RATE",
      "labels": {
        "name": "table.datashard.write.rows"
      },
      "value": 15321
    }
  ]
}
)json"
        );

        UNIT_ASSERT_EQUAL_C(
            countersJson,
            expectedJson,
            "Expected JSON:" << Endl << expectedJson
        );
    }

    Y_UNIT_TEST(KeyValueStorageUsage) {
        TTestBasicRuntime runtime(1);
        TAppPrepare app;
        app.SetEnableDbCounters(true);
        app.SetEnableTopicDiskSubDomainQuota(false);
        runtime.Initialize(app.Unwrap());
        runtime.RegisterService(NSysView::MakeSysViewServiceID(runtime.GetNodeId(0)), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeSchemeCacheID(), runtime.AllocateEdgeActor());

        const TActorId leader = InitializeTabletCountersAggregator(runtime);
        const TActorId follower = InitializeTabletCountersAggregator(runtime, true);
        const TActorId sender = runtime.AllocateEdgeActor();
        const TPathId tenant(1113, 1001);
        const NMonitoring::TDynamicCounterPtr metrics = runtime.GetAppData(0).Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(metrics);
        const auto value = [](const NMonitoring::TDynamicCounterPtr& group, const TString& name) {
            const NMonitoring::TDynamicCounters::TCounterPtr counter = group->FindNamedCounter("name", name);
            UNIT_ASSERT_C(counter, name);
            return counter->Val();
        };
        const auto report = [&](const TActorId& aggregator, ui64 tabletId, TTabletTypes::EType type, ui64 bytes, ui32 followerId = 0) {
            TAutoPtr<TTabletCountersBase> counters = new TProtobufTabletCounters<
                NKeyValue::ESimpleCounters_descriptor, NKeyValue::ECumulativeCounters_descriptor,
                NKeyValue::EPercentileCounters_descriptor, NKeyValue::ETxTypes_descriptor>();
            counters->Simple()[NKeyValue::COUNTER_RECORD_BYTES] = bytes;
            runtime.Send(new IEventHandle(aggregator, sender, new TEvTabletCounters::TEvTabletAddCounters(
                new TEvTabletCounters::TInFlightCookie, tabletId, type, tenant, new TExecutorCounters, counters, followerId)));
        };

        report(leader, 1, TTabletTypes::KeyValue, 100);
        report(leader, 2, TTabletTypes::KeyValue, 40);
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 140);

        // The processor reconstructs application counters from the tablet type alone.
        TAutoPtr<IEventHandle> handle;
        const NSysView::TEvSysView::TEvRegisterDbCounters* registration =
            runtime.GrabEdgeEvent<NSysView::TEvSysView::TEvRegisterDbCounters>(handle, TDuration::Seconds(1));
        UNIT_ASSERT(registration);
        UNIT_ASSERT(registration->Service == NKikimrSysView::TABLETS);
        const NMonitoring::TDynamicCounterPtr external = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TIntrusivePtr<NSysView::IDbCounters> processor = CreateTabletDbCounters(
            external, MakeIntrusive<NMonitoring::TDynamicCounters>(), MakeHolder<TExecutorCounters>());
        NSysView::TDbServiceCounters snapshot;
        registration->Counters->ToProto(snapshot);
        processor->FromProto(snapshot);
        UNIT_ASSERT_VALUES_EQUAL(value(external, "resources.storage.used_bytes"), 140);

        report(follower, 1, TTabletTypes::KeyValue, 100, 1);
        ForceCounterRecalculation(runtime, follower, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 140);

        report(leader, 1, TTabletTypes::KeyValue, 0);
        report(leader, 2, TTabletTypes::KeyValue, 0);
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 0);

        report(leader, 3, TTabletTypes::PersQueue, 500);
        report(leader, 2, TTabletTypes::KeyValue, 40);
        report(leader, 1, TTabletTypes::KeyValue, 10);
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 50);

        THolder<TTabletCountersBase> scheme = CreateAppCountersByTabletType(TTabletTypes::SchemeShard);
        scheme->Simple()[NSchemeShard::COUNTER_DISK_SPACE_TABLES_TOTAL_BYTES] = 200;
        scheme->Simple()[NSchemeShard::COUNTER_DISK_SPACE_TOPICS_TOTAL_BYTES] = 30;
        scheme->Simple()[NSchemeShard::COUNTER_DISK_SPACE_SOFT_QUOTA_BYTES] = 1000;
        runtime.Send(new IEventHandle(leader, sender, new TEvTabletCounters::TEvTabletAddCounters(
            new TEvTabletCounters::TInFlightCookie, 4, TTabletTypes::SchemeShard, tenant, new TExecutorCounters, scheme.Release())));
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 250);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.table.used_bytes"), 200);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.topic.used_bytes"), 30);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.limit_bytes"), 1000);

        runtime.GetAppData(0).FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 280);

        runtime.Send(new IEventHandle(leader, sender,
            new TEvTabletCounters::TEvTabletCountersForgetTablet(2, TTabletTypes::KeyValue, tenant)));
        ForceCounterRecalculation(runtime, leader, sender);
        UNIT_ASSERT_VALUES_EQUAL(value(metrics, "resources.storage.used_bytes"), 240);
    }

    /**
     * Verify that the "ydb" group and the per-database counters sum the leader and every
     * follower of a tablet, while the LeaderOnly metrics come from the leader alone.
     */
    Y_UNIT_TEST(DataShardMetricsWithFollowers) {
        TTestBasicRuntime runtime(1);
        TAppPrepare app;
        app.SetEnableDbCounters(true);
        runtime.Initialize(app.Unwrap());

        // Sinks for the per-database counters and the database watches
        runtime.RegisterService(NSysView::MakeSysViewServiceID(runtime.GetNodeId(0)), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeSchemeCacheID(), runtime.AllocateEdgeActor());

        TActorId leaderAggregatorId = InitializeTabletCountersAggregator(runtime);
        TActorId followerAggregatorId = InitializeTabletCountersAggregator(runtime, true /* follower */);
        TActorId edgeActorId = runtime.AllocateEdgeActor();

        // The leader and two followers of the same tablet
        SendDataShardMetrics(runtime, leaderAggregatorId, edgeActorId, 1, 20);
        SendDataShardMetrics(runtime, followerAggregatorId, edgeActorId, 1, 40, 1);
        SendDataShardMetrics(runtime, followerAggregatorId, edgeActorId, 1, 60, 2);

        // The leader aggregator reads the follower one, so it goes last
        ForceCounterRecalculation(runtime, followerAggregatorId, edgeActorId);
        ForceCounterRecalculation(runtime, leaderAggregatorId, edgeActorId);

        auto ydbCounters = runtime.GetAppData(0).Counters->FindSubgroup("counters", "ydb");
        UNIT_ASSERT(ydbCounters);
        auto value = [](const NMonitoring::TDynamicCounterPtr& group, const TString& name, const TString& label = "name") {
            auto counter = group->FindNamedCounter(label, name);
            UNIT_ASSERT_C(counter, name);
            return counter->Val();
        };

        // 3 * ((10007000 + 1) + (20008000 + 1))
        UNIT_ASSERT_VALUES_EQUAL(value(ydbCounters, "table.datashard.read.rows"), 90045006);
        // LeaderOnly
        UNIT_ASSERT_VALUES_EQUAL(value(ydbCounters, "table.datashard.row_count"), 1001);
        UNIT_ASSERT_VALUES_EQUAL(value(ydbCounters, "table.datashard.write.rows"), 5001);

        // One CPU sample per (tabletId, followerId)
        auto cpu = ydbCounters->FindNamedHistogram("name", "table.datashard.used_core_percents");
        UNIT_ASSERT(cpu);
        auto snapshot = cpu->Snapshot();
        ui64 samples = 0;
        for (ui32 i = 0; i < snapshot->Count(); ++i) {
            samples += snapshot->Value(i);
        }
        UNIT_ASSERT_VALUES_EQUAL(samples, 3);

        // Per-database counters: one registration per role
        THashMap<NKikimrSysView::EDbCountersService, TIntrusivePtr<NSysView::IDbCounters>> registered;
        for (int i = 0; i < 2; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto* ev = runtime.GrabEdgeEvent<NSysView::TEvSysView::TEvRegisterDbCounters>(handle, TDuration::Seconds(1));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->PathId, TPathId(1113, 1001));
            registered[ev->Service] = ev->Counters;
        }
        UNIT_ASSERT(registered.contains(NKikimrSysView::TABLETS));
        UNIT_ASSERT(registered.contains(NKikimrSysView::TABLETS_FOLLOWERS));

        // The processor side: the followers first, then the leaders, which map both roles
        auto external = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto followers = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto transfer = [&](NKikimrSysView::EDbCountersService service, TIntrusivePtr<NSysView::IDbCounters> target) {
            NSysView::TDbServiceCounters counters;
            registered[service]->ToProto(counters);
            target->FromProto(counters);
        };
        transfer(NKikimrSysView::TABLETS_FOLLOWERS,
            CreateTabletDbCounters(nullptr, followers, MakeHolder<TExecutorCounters>()));
        transfer(NKikimrSysView::TABLETS,
            CreateTabletDbCounters(external, MakeIntrusive<NMonitoring::TDynamicCounters>(),
                MakeHolder<TExecutorCounters>(), followers));

        UNIT_ASSERT_VALUES_EQUAL(value(external, "table.datashard.read.rows"), 90045006);
        UNIT_ASSERT_VALUES_EQUAL(value(external, "table.datashard.row_count"), 1001);

        // Both followers of the tablet count: 2 * 1001
        auto followerDataShard = followers->FindSubgroup("type", "DataShard");
        UNIT_ASSERT(followerDataShard);
        auto followerExecutor = followerDataShard->FindSubgroup("category", "executor");
        UNIT_ASSERT(followerExecutor);
        UNIT_ASSERT_VALUES_EQUAL(value(followerExecutor, "SUM(DbUniqueRowsTotal)", "sensor"), 2002);
    }

    /**
     * Verify that MakeYdbMetricName correctly transforms metric names for Aggregate scope.
     */
    Y_UNIT_TEST(MakeYdbMetricNameAggregate) {
        // Aggregate scope should return the name unchanged
        UNIT_ASSERT_EQUAL(
            MakeYdbMetricName("table.datashard.row_count", EYdbMetricNameScope::Aggregate),
            "table.datashard.row_count");
        UNIT_ASSERT_EQUAL(
            MakeYdbMetricName("table.datashard.read.rows", EYdbMetricNameScope::Aggregate),
            "table.datashard.read.rows");
    }

    /**
     * Verify that MakeYdbMetricName correctly transforms metric names for Partition scope.
     */
    Y_UNIT_TEST(MakeYdbMetricNamePartition) {
        // Partition scope should insert "partition." after the second dot
        UNIT_ASSERT_EQUAL(
            MakeYdbMetricName("table.datashard.row_count", EYdbMetricNameScope::Partition),
            "table.datashard.partition.row_count");
        UNIT_ASSERT_EQUAL(
            MakeYdbMetricName("table.datashard.read.rows", EYdbMetricNameScope::Partition),
            "table.datashard.partition.read.rows");
        UNIT_ASSERT_EQUAL(
            MakeYdbMetricName("table.datashard.consumed_cpu_us", EYdbMetricNameScope::Partition),
            "table.datashard.partition.consumed_cpu_us");
    }

    /**
     * Verify that MakeYdbMetricName produces the correct Partition scope names
     * for all metrics in the three detailed counters descriptors.
     */
    Y_UNIT_TEST(MakeYdbMetricNameForAllDetailedCounters) {
        // Check simple counters
        const auto* simpleOpts = NAux::GetAppOpts<NDataShard::ESimpleDetailedCounters_descriptor, false>();
        for (size_t i = 0; i < simpleOpts->Size; ++i) {
            const TString name = simpleOpts->GetNames()[i];
            UNIT_ASSERT(name.StartsWith("table.datashard."));

            // Aggregate scope returns unchanged
            UNIT_ASSERT_EQUAL(MakeYdbMetricName(name, EYdbMetricNameScope::Aggregate), name);

            // Partition scope inserts "partition."
            const TString partitionName = MakeYdbMetricName(name, EYdbMetricNameScope::Partition);
            UNIT_ASSERT(partitionName.StartsWith("table.datashard.partition."));
            UNIT_ASSERT_EQUAL(partitionName, "table.datashard.partition." + name.substr(16)); // 16 = strlen("table.datashard.")
        }

        // Check cumulative counters
        const auto* cumulativeOpts = NAux::GetAppOpts<NDataShard::ECumulativeDetailedCounters_descriptor, false>();
        for (size_t i = 0; i < cumulativeOpts->Size; ++i) {
            const TString name = cumulativeOpts->GetNames()[i];
            UNIT_ASSERT(name.StartsWith("table.datashard."));

            // Aggregate scope returns unchanged
            UNIT_ASSERT_EQUAL(MakeYdbMetricName(name, EYdbMetricNameScope::Aggregate), name);

            // Partition scope inserts "partition."
            const TString partitionName = MakeYdbMetricName(name, EYdbMetricNameScope::Partition);
            UNIT_ASSERT(partitionName.StartsWith("table.datashard.partition."));
            UNIT_ASSERT_EQUAL(partitionName, "table.datashard.partition." + name.substr(16));
        }

        // Check percentile counters
        const auto* percentileOpts = NAux::GetAppOpts<NDataShard::EPercentileDetailedCounters_descriptor, false>();
        for (size_t i = 0; i < percentileOpts->Size; ++i) {
            const TString name = percentileOpts->GetNames()[i];
            UNIT_ASSERT(name.StartsWith("table.datashard."));

            // Aggregate scope returns unchanged
            UNIT_ASSERT_EQUAL(MakeYdbMetricName(name, EYdbMetricNameScope::Aggregate), name);

            // Partition scope inserts "partition."
            const TString partitionName = MakeYdbMetricName(name, EYdbMetricNameScope::Partition);
            UNIT_ASSERT(partitionName.StartsWith("table.datashard.partition."));
            UNIT_ASSERT_EQUAL(partitionName, "table.datashard.partition." + name.substr(16));
        }
    }

    /**
     * Verify that the mapper correctly uses Partition-scope names and skips LeaderOnly metrics for followers.
     */
    Y_UNIT_TEST(PartitionMapperWithFollowerSkipsLeaderOnly) {
        // Create source counters using low-level layout: type=DataShard -> category -> sensor
        auto sourceRoot = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto typeGroup = sourceRoot->GetSubgroup("type", "DataShard");
        auto executorGroup = typeGroup->GetSubgroup("category", "executor");
        auto appGroup = typeGroup->GetSubgroup("category", "app");

        // Populate with a few key low-level counters (SUM of row_count is LeaderOnly, ConsumedCPU is not)
        executorGroup->GetNamedCounter("sensor", "SUM(DbUniqueRowsTotal)", false)->Set(1000);
        executorGroup->GetNamedCounter("sensor", "ConsumedCPU", true)->Set(500);

        // Create target group for Partition scope with follower source
        auto targetCountersGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();

        auto mapper = CreateYdbMetricsMapperByTabletType(
            TTabletTypes::DataShard,
            targetCountersGroup,
            sourceRoot,
            EYdbMetricNameScope::Partition,
            /*isFollowerSource=*/true);

        mapper->TransferCounterValues();

        // Verify that LeaderOnly metric (row_count) is NOT created in the target
        UNIT_ASSERT(!targetCountersGroup->FindNamedCounter("name", "table.datashard.partition.row_count"));

        // Verify that non-LeaderOnly metric (consumed_cpu_us) IS created with Partition name and correct value
        auto cpuCounter = targetCountersGroup->FindNamedCounter("name", "table.datashard.partition.consumed_cpu_us");
        UNIT_ASSERT(cpuCounter);
        UNIT_ASSERT_EQUAL(cpuCounter->Val(), 500);

        // Verify that NO targets exist under Aggregate names (only Partition)
        UNIT_ASSERT(!targetCountersGroup->FindNamedCounter("name", "table.datashard.row_count"));
        UNIT_ASSERT(!targetCountersGroup->FindNamedCounter("name", "table.datashard.consumed_cpu_us"));

        // An app counter reported late is still mapped
        appGroup->GetNamedCounter("sensor", "DataShard/EngineHostRowReads", true)->Set(7);
        mapper->TransferCounterValues();
        UNIT_ASSERT_VALUES_EQUAL(
            targetCountersGroup->FindNamedCounter("name", "table.datashard.partition.read.rows")->Val(), 7);
    }

    /**
     * Verify that the mapper creates all Partition-scope names for leader source.
     */
    Y_UNIT_TEST(PartitionMapperWithLeaderCreatesAllMetrics) {
        // Create source counters using low-level layout
        auto sourceRoot = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto typeGroup = sourceRoot->GetSubgroup("type", "DataShard");
        auto executorGroup = typeGroup->GetSubgroup("category", "executor");
        auto appGroup = typeGroup->GetSubgroup("category", "app");

        // Populate with low-level counters
        executorGroup->GetNamedCounter("sensor", "SUM(DbUniqueRowsTotal)", false)->Set(1000);
        executorGroup->GetNamedCounter("sensor", "ConsumedCPU", true)->Set(500);

        // Create target group for Partition scope with leader source (isFollowerSource=false)
        auto targetCountersGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();

        auto mapper = CreateYdbMetricsMapperByTabletType(
            TTabletTypes::DataShard,
            targetCountersGroup,
            sourceRoot,
            EYdbMetricNameScope::Partition,
            /*isFollowerSource=*/false);

        mapper->TransferCounterValues();

        // Verify that LeaderOnly metric (row_count) IS created with Partition name
        auto rowCountCounter = targetCountersGroup->FindNamedCounter("name", "table.datashard.partition.row_count");
        UNIT_ASSERT(rowCountCounter);
        UNIT_ASSERT_EQUAL(rowCountCounter->Val(), 1000);

        // Verify that non-LeaderOnly metric (consumed_cpu_us) IS created with Partition name
        auto cpuCounter = targetCountersGroup->FindNamedCounter("name", "table.datashard.partition.consumed_cpu_us");
        UNIT_ASSERT(cpuCounter);
        UNIT_ASSERT_EQUAL(cpuCounter->Val(), 500);

        // Verify that NO targets exist under Aggregate names (only Partition)
        UNIT_ASSERT(!targetCountersGroup->FindNamedCounter("name", "table.datashard.row_count"));
        UNIT_ASSERT(!targetCountersGroup->FindNamedCounter("name", "table.datashard.consumed_cpu_us"));
    }
}
