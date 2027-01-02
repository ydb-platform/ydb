#include "tablet_counters_aggregator.h"
#include "detailed_metrics/detailed_metrics_binding.h"
#include "detailed_metrics/ut_helpers.h"
#include "private/labeled_db_counters.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <library/cpp/monlib/service/monservice.h>
#include <library/cpp/monlib/service/pages/mon_page.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/mon.h>

#include <util/generic/array_size.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

namespace NKikimr {

using namespace NActors;

void TestHeavy(const ui32 v, ui32 numWorkers) {

    TInstant t(Now());

    TVector<TActorId> cc;
    TActorId aggregatorId;
    TTestBasicRuntime runtime(1);
    constexpr int NODES = 10;
    constexpr int GROUPS = 1000;
    constexpr int VALUES = 20;

    runtime.Initialize(TAppPrepare().Unwrap());
    TActorId edge = runtime.AllocateEdgeActor();

    runtime.SetLogPriority(NKikimrServices::TABLET_AGGREGATOR, NActors::NLog::PRI_DEBUG);

    runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev){
        if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo && ev->Sender != edge) {
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    IActor* aggregator = CreateClusterLabeledCountersAggregatorActor(edge, TTabletTypes::PersQueue, v, TString(), numWorkers);
    aggregatorId = runtime.Register(aggregator);

    if (numWorkers == 0) {
        cc.push_back(aggregatorId);
        ++numWorkers;
    }

    runtime.SetRegistrationObserverFunc([&cc, &aggregatorId](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntime::DefaultRegistrationObserver(runtime, parentId, actorId);
                if (parentId == aggregatorId) {
                    cc.push_back(actorId);
                }
            });

    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, numWorkers);
    runtime.DispatchEvents(options);
    for (const auto& a : cc) {
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        for (auto i = 1; i <= NODES; ++i) {
            nodes->emplace_back(TEvInterconnect::TNodeInfo(i, "::", "localhost", "localhost", 1234, TNodeLocation()));
        }
        THolder<TEvInterconnect::TEvNodesInfo> nodesInfo = THolder(NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes));
        runtime.Send(NActors::IEventHandle::Create(a, edge, nodesInfo.Release()), 0, true);
    }

    for (auto i = 1; i <= NODES; ++i) {
        THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
        for (auto k = 0; k < GROUPS; ++k) {
            char delim = (k % 2 == 0) ? '/' : '|';
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup(Sprintf("group%d%c%d", i, delim, k));
            group1.SetGroupNames(Sprintf("A%cB", delim));
            if (k % 4 != 0)
                group1.SetDelimiter(TStringBuilder() << delim);
            for (auto j = 0; j < VALUES; ++j) {
                auto& counter1 = *group1.AddLabeledCounter();
                counter1.SetName(Sprintf("value%d", j));
                counter1.SetValue(13);
                counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
                counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            }
        }
        Cerr << "Sending message to " << cc[i % numWorkers] << " from " << aggregatorId <<  " id " << i << "\n";
        runtime.Send(new NActors::IEventHandle(cc[i % numWorkers], aggregatorId, response.Release(), 0, i), 0, true);
    }
    {
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvInterconnect::EvNodesInfo, numWorkers);
        runtime.DispatchEvents(options, TDuration::Seconds(1));
    }

    THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = runtime.GrabEdgeEvent<TEvTabletCounters::TEvTabletLabeledCountersResponse>();

    UNIT_ASSERT(response != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(response->Record.LabeledCountersByGroupSize(), NODES * GROUPS);

    Cerr << "TEST " << v << " " << numWorkers << " duration " << TInstant::Now() - t << "\n";
}

Y_UNIT_TEST_SUITE(TTabletCountersAggregator) {

    struct TTabletWithHist {
        TTabletWithHist(ui64 tabletId, const TTabletTypes::EType tabletType, ui32 followerId = 0)
            : TabletId(tabletId)
            , FollowerId(followerId)
            , TenantPathId(1113, 1001)
            , CounterEventsInFlight(new TEvTabletCounters::TInFlightCookie)
            , TabletType(tabletType)
            , ExecutorCounters(new TTabletCountersBase)
        {
            auto simpleCount = sizeof(SimpleCountersMetaInfo) / sizeof(SimpleCountersMetaInfo[0]);
            auto percentileCount = sizeof(PercentileCountersMetaInfo) / sizeof(PercentileCountersMetaInfo[0]);
            AppCounters.reset(new TTabletCountersBase(
                simpleCount,
                0, // cumulativeCnt
                percentileCount,
                SimpleCountersMetaInfo,
                nullptr, // cumulative meta
                PercentileCountersMetaInfo));

            for (auto i: xrange(percentileCount))
                AppCounters->Percentile()[i].Initialize(RangeDefs[i].first, RangeDefs[i].second, true);

            AppCountersBaseline.reset(new TTabletCountersBase());
            AppCounters->RememberCurrentStateAsBaseline(*AppCountersBaseline);

            ExecutorCountersBaseline.reset(new TTabletCountersBase());
            ExecutorCounters->RememberCurrentStateAsBaseline(*ExecutorCountersBaseline);
        }

        void SendUpdate(TTestBasicRuntime& runtime, const TActorId& aggregatorId, const TActorId& sender) {
            auto executorCounters = ExecutorCounters->MakeDiffForAggr(*ExecutorCountersBaseline);
            ExecutorCounters->RememberCurrentStateAsBaseline(*ExecutorCountersBaseline);

            auto appCounters = AppCounters->MakeDiffForAggr(*AppCountersBaseline);
            AppCounters->RememberCurrentStateAsBaseline(*AppCountersBaseline);

            runtime.Send(IEventHandle::Create(aggregatorId, sender, NActors::NewEvent<TEvTabletCounters::TEvTabletAddCounters>(
                CounterEventsInFlight, TabletId, TabletType, TenantPathId, executorCounters, appCounters, FollowerId)));

            // force recalc
            runtime.Send(IEventHandle::Create(aggregatorId, sender, NActors::NewEvent<NActors::TEvents::TEvWakeup>()));
        }

        void ForgetTablet(TTestBasicRuntime& runtime, const TActorId& aggregatorId, const TActorId& sender) {
            runtime.Send(IEventHandle::Create(
                aggregatorId,
                sender,
                NActors::NewEvent<TEvTabletCounters::TEvTabletCountersForgetTablet>(TabletId, TabletType, TenantPathId, FollowerId)));

            // force recalc
            runtime.Send(IEventHandle::Create(aggregatorId, sender, NActors::NewEvent<NActors::TEvents::TEvWakeup>()));
        }

        void SetSimpleCount(const char* name, ui64 count) {
            size_t index = SimpleNameToIndex(name);
            AppCounters->Simple()[index].Set(count);
        }

        void UpdatePercentile(const char* name, ui64 what) {
            size_t index = PercentileNameToIndex(name);
            AppCounters->Percentile()[index].IncrementFor(what);
        }

        void UpdatePercentile(const char* name, ui64 what, ui64 value) {
            size_t index = PercentileNameToIndex(name);
            AppCounters->Percentile()[index].AddFor(what, value);
        }

    public:
        static ::NMonitoring::TDynamicCounterPtr GetAppCounters(TTestBasicRuntime& runtime, const TTabletTypes::EType tabletType,
            const char* service = "tablets")
        {
            ::NMonitoring::TDynamicCounterPtr counters = runtime.GetAppData(0).Counters;
            UNIT_ASSERT(counters);

            TString tabletTypeStr = TTabletTypes::TypeToStr(tabletType);
            auto dsCounters = counters->GetSubgroup("counters", service)->GetSubgroup("type", tabletTypeStr);
            return dsCounters->GetSubgroup("category", "app");
        }

        template <typename TArray>
        static size_t StringToIndex(const char* name, const TArray& array) {
            size_t i = 0;
            for (const auto& s: array) {
                if (TStringBuf(name) == TStringBuf(s))
                    return i;
                ++i;
            }
            return i;
        }

        static size_t SimpleNameToIndex(const char* name) {
            return StringToIndex(name, SimpleCountersMetaInfo);
        }

        static size_t PercentileNameToIndex(const char* name) {
            return StringToIndex(name, PercentileCountersMetaInfo);
        }

        static NMonitoring::THistogramPtr GetHistogram(TTestBasicRuntime& runtime, const char* name, const TTabletTypes::EType tabletType,
            const char* service = "tablets")
        {
            size_t index = PercentileNameToIndex(name);
           return GetAppCounters(runtime, tabletType, service)->FindHistogram(PercentileCountersMetaInfo[index]);
        }

        static void CheckHistogram(
            TTestBasicRuntime& runtime,
            const char* name,
            const std::vector<ui64>& goldValues,
            const TTabletTypes::EType tabletType,
            const char* service = "tablets"
        )
        {
            auto histogram = TTabletWithHist::GetHistogram(runtime, name, tabletType, service);
            UNIT_ASSERT(histogram);
            auto snapshot = histogram->Snapshot();
            UNIT_ASSERT(snapshot);

            UNIT_ASSERT_VALUES_EQUAL(snapshot->Count(), goldValues.size());
            {
                // for pretty printing the diff
                std::vector<ui64> values;
                values.reserve(goldValues.size());
                for (auto i: xrange(goldValues.size()))
                    values.push_back(snapshot->Value(i));
                UNIT_ASSERT_VALUES_EQUAL(values, goldValues);
            }
        }

    public:
        ui64 TabletId;
        ui32 FollowerId;
        TPathId TenantPathId;
        TIntrusivePtr<TEvTabletCounters::TInFlightCookie> CounterEventsInFlight;
        const TTabletTypes::EType TabletType;

        std::unique_ptr<TTabletCountersBase> ExecutorCounters;
        std::unique_ptr<TTabletCountersBase> ExecutorCountersBaseline;

        std::unique_ptr<TTabletCountersBase> AppCounters;
        std::unique_ptr<TTabletCountersBase> AppCountersBaseline;

    public:
        static constexpr TTabletPercentileCounter::TRangeDef RangeDefs1[] = {
            {0,   "0"}
        };

        static constexpr TTabletPercentileCounter::TRangeDef RangeDefs4[] = {
            {0,   "0"},
            {1,   "1"},
            {13,  "13"},
            {29,  "29"}
        };

        static constexpr std::pair<const TTabletPercentileCounter::TRangeDef*, size_t> RangeDefs[] = {
            {RangeDefs1, 1},
            {RangeDefs4, 4},
            {RangeDefs1, 1},
            {RangeDefs4, 4},
        };

        static constexpr const char* PercentileCountersMetaInfo[] = {
            "MyHistSingleBucket",
            "HIST(Count)",
            "HIST(CountSingleBucket)",
            "MyHist",
        };

        static constexpr const char* SimpleCountersMetaInfo[] = {
            "JustCount1",
            "Count",
            "CountSingleBucket",
            "JustCount2",
        };
    };

    Y_UNIT_TEST(IntegralPercentileAggregationHistNamedSingleBucket) {
        // test case when only 1 range in hist
        // histogram with name "HIST(CountSingleBucket)" and
        // associated corresponding simple counter "CountSingleBucket"
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);

        tablet1.SetSimpleCount("CountSingleBucket", 1);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist tablet2(2, TTabletTypes::Dummy);
        tablet2.SetSimpleCount("CountSingleBucket", 13);
        tablet2.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(CountSingleBucket)",
            {0, 2},
            TTabletTypes::Dummy
        );

        // sanity check we didn't mess other histograms

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 0, 0, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {2, 0, 0, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHistSingleBucket",
            {0, 0},
            TTabletTypes::Dummy
        );
    }

    Y_UNIT_TEST(IntegralPercentileAggregationHistNamed) {
        // test special histogram with name "HIST(Count)" and
        // associated corresponding simple counter "Count"
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);

        tablet1.SetSimpleCount("Count", 1);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 1, 0, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist tablet2(2, TTabletTypes::Dummy);
        tablet2.SetSimpleCount("Count", 13);
        tablet2.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 1, 1, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist tablet3(3, TTabletTypes::Dummy);
        tablet3.SetSimpleCount("Count", 1);
        tablet3.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 2, 1, 0, 0},
            TTabletTypes::Dummy
        );

        tablet3.SetSimpleCount("Count", 13);
        tablet3.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 1, 2, 0, 0},
            TTabletTypes::Dummy
        );

        tablet3.ForgetTablet(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 1, 1, 0, 0},
            TTabletTypes::Dummy
        );

        // sanity check we didn't mess other histograms

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 0, 0, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(CountSingleBucket)",
            {2, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHistSingleBucket",
            {0, 0},
            TTabletTypes::Dummy
        );
    }

    Y_UNIT_TEST(IntegralPercentileAggregationHistNamedNoOverflowCheck) {
        // test special histogram with name "HIST(Count)" and
        // associated corresponding simple counter "Count"
        //
        // test just for extra sanity, because for Max<ui32> in bucket we
        // will need Max<ui32> tablets. So just check simple count behaviour
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);

        tablet1.SetSimpleCount("Count", Max<i64>() - 100UL);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 0, 0, 0, 1},
            TTabletTypes::Dummy
        );

        TTabletWithHist tablet2(2, TTabletTypes::Dummy);
        tablet2.SetSimpleCount("Count", 100);
        tablet2.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 0, 0, 0, 2},
            TTabletTypes::Dummy
        );
    }

    Y_UNIT_TEST(IntegralPercentileAggregationRegularCheckSingleTablet) {
        // test regular histogram, i.e. not named "HIST"
        // check that when single tablet sends multiple count updates,
        // the aggregated value is correct
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);
        tablet1.UpdatePercentile("MyHist", 1);
        tablet1.SendUpdate(runtime, aggregatorId, edge);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 1, 0, 0, 0},
            TTabletTypes::Dummy
        );

        tablet1.UpdatePercentile("MyHist", 13);
        tablet1.SendUpdate(runtime, aggregatorId, edge);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 1, 1, 0, 0},
            TTabletTypes::Dummy
        );

        tablet1.UpdatePercentile("MyHist", 1);
        tablet1.UpdatePercentile("MyHist", 1);
        tablet1.UpdatePercentile("MyHist", 100);
        tablet1.SendUpdate(runtime, aggregatorId, edge);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 3, 1, 0, 1},
            TTabletTypes::Dummy
        );
    }

    // Regression test for KIKIMR-13457
    Y_UNIT_TEST(IntegralPercentileAggregationRegular) {
        // test regular histogram, i.e. not named "HIST"
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);
        tablet1.UpdatePercentile("MyHist", 1);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist tablet2(2, TTabletTypes::Dummy);
        tablet2.UpdatePercentile("MyHist", 1);
        tablet2.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist tablet3(3, TTabletTypes::Dummy);
        tablet3.UpdatePercentile("MyHist", 1);
        tablet3.UpdatePercentile("MyHist", 13);
        tablet3.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 3, 1, 0, 0},
            TTabletTypes::Dummy
        );

        tablet3.ForgetTablet(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 2, 0, 0, 0},
            TTabletTypes::Dummy
        );

        // sanity check we didn't mess other histograms

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {2, 0, 0, 0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHistSingleBucket",
            {0, 0},
            TTabletTypes::Dummy
        );

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(CountSingleBucket)",
            {2, 0},
            TTabletTypes::Dummy
        );
    }

    Y_UNIT_TEST(FollowersOfOneTabletKeepIndependentCounters) {
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregatorId = runtime.Register(CreateTabletCountersAggregator(true /* follower */));
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        // Two followers of one tablet on one node (#35417)
        TTabletWithHist follower1(1, TTabletTypes::Dummy, 1);
        follower1.SetSimpleCount("Count", 1);
        follower1.UpdatePercentile("MyHist", 1);
        follower1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist follower2(1, TTabletTypes::Dummy, 2);
        follower2.SetSimpleCount("Count", 13);
        follower2.UpdatePercentile("MyHist", 13);
        follower2.SendUpdate(runtime, aggregatorId, edge);

        auto appCounters = TTabletWithHist::GetAppCounters(runtime, TTabletTypes::Dummy, "followers");
        UNIT_ASSERT_VALUES_EQUAL(appCounters->GetCounter("SUM(Count)")->Val(), 14);
        UNIT_ASSERT_VALUES_EQUAL(appCounters->GetCounter("MAX(Count)")->Val(), 13);
        TTabletWithHist::CheckHistogram(runtime, "MyHist", {0, 1, 1, 0, 0}, TTabletTypes::Dummy, "followers");

        // Forgetting one follower, even twice, keeps the other
        follower1.ForgetTablet(runtime, aggregatorId, edge);
        follower1.ForgetTablet(runtime, aggregatorId, edge);

        UNIT_ASSERT_VALUES_EQUAL(appCounters->GetCounter("SUM(Count)")->Val(), 13);
        UNIT_ASSERT_VALUES_EQUAL(appCounters->GetCounter("MAX(Count)")->Val(), 13);
        TTabletWithHist::CheckHistogram(runtime, "MyHist", {0, 0, 1, 0, 0}, TTabletTypes::Dummy, "followers");
    }

    Y_UNIT_TEST(IntegralPercentileAggregationRegularNoOverflowCheck) {
        // test regular histogram, i.e. not named "HIST"
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::Dummy);
        tablet1.UpdatePercentile("MyHist", 10, Max<i64>() - 100);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist tablet2(2, TTabletTypes::Dummy);
        tablet2.UpdatePercentile("MyHist", 10, 25);
        tablet2.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist tablet3(3, TTabletTypes::Dummy);
        tablet3.UpdatePercentile("MyHist", 10, 5);
        tablet3.SendUpdate(runtime, aggregatorId, edge);

        ui64 v = Max<i64>() - 70;
        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 0, v, 0, 0},
            TTabletTypes::Dummy
        );

        tablet1.ForgetTablet(runtime, aggregatorId, edge);
        TTabletWithHist::CheckHistogram(
            runtime,
            "MyHist",
            {0, 0, 30, 0, 0},
            TTabletTypes::Dummy
        );
    }

    Y_UNIT_TEST(ColumnShardCounters) {
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet1(1, TTabletTypes::ColumnShard);

        tablet1.SetSimpleCount("Count", 1);
        tablet1.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist::CheckHistogram(
            runtime,
            "HIST(Count)",
            {0, 1, 0, 0, 0},
            tablet1.TabletType
        );
    }

    Y_UNIT_TEST(ColumnShardLazyCounters) {
        TTestBasicRuntime runtime(1);
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto edge = runtime.AllocateEdgeActor();
        const auto aggregator = runtime.Register(CreateTabletCountersAggregator(false));
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist tablet(1, TTabletTypes::ColumnShard);
        static constexpr const char* names[] = {"ColumnShard/ScannedBytes", "ColumnShard/ScannedRows"};
        static constexpr ui8 lazy[] = {1, 0};
        tablet.AppCounters = std::make_unique<TTabletCountersBase>(0, 2, 0, nullptr, names, nullptr, lazy);
        tablet.AppCountersBaseline = std::make_unique<TTabletCountersBase>();
        tablet.SendUpdate(runtime, aggregator, edge);
        const auto app = tablet.GetAppCounters(runtime, tablet.TabletType);
        const auto bytes = app->FindCounter(names[0]);
        UNIT_ASSERT(bytes && bytes->IsIdleLazy());
        UNIT_ASSERT(!app->FindCounter("ColumnShard/BytesErased"));

        tablet.AppCounters->Cumulative()[0].Increment(7);
        tablet.AppCounters->Cumulative()[1].Increment(3);
        tablet.SendUpdate(runtime, aggregator, edge);
        const auto ydb = GetServiceCounters(runtime.GetAppData(0).Counters, "ydb");
        UNIT_ASSERT_VALUES_EQUAL(ydb->FindNamedCounter("name", "table.columnshard.scan.bytes")->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(ydb->FindNamedCounter("name", "table.columnshard.scan.rows")->Val(), 3);
    }

    Y_UNIT_TEST(ColumnShardDbCounters) {
        auto external = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto internal = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto processor = CreateTabletDbCounters(external, internal, MakeHolder<NTabletFlatExecutor::TExecutorCounters>());
        NSysView::TDbServiceCounters counters;
        counters.FindOrAddTabletCounters(TTabletTypes::ColumnShard);
        processor->FromProto(counters);

        const auto columnShard = internal->FindSubgroup("type", "ColumnShard");
        UNIT_ASSERT(columnShard);
        const auto app = columnShard->FindSubgroup("category", "app");
        UNIT_ASSERT(app);
        const auto bytes = app->FindCounter("ColumnShard/ScannedBytes");
        UNIT_ASSERT(bytes && !bytes->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), 0);
    }

    Y_UNIT_TEST(TypeAllExportsMemOnly) {
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        for (const bool follower : {false, true}) {
            auto aggregatorId = runtime.Register(CreateTabletCountersAggregator(follower));
            runtime.EnableScheduleForActor(aggregatorId);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
            runtime.DispatchEvents(options, TDuration::Seconds(10));

            // type=all aggregates only the executor counters, and the helper's are empty.
            TTabletWithHist tablet(1, TTabletTypes::Dummy, follower ? 1 : 0);
            tablet.ExecutorCounters = std::make_unique<NTabletFlatExecutor::TExecutorCounters>();
            tablet.ExecutorCounters->RememberCurrentStateAsBaseline(*tablet.ExecutorCountersBaseline);
            tablet.SendUpdate(runtime, aggregatorId, edge);

            const TString service = follower ? "followers" : "tablets";
            TStringStream out;
            GetServiceCounters(runtime.GetAppData(0).Counters, service)->Accept(TString(), TString(),
                *NMonitoring::CreateEncoder(&out, NMonitoring::EFormat::JSON));
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(out.Str(), &json));
            bool sawAll = false, sawOther = false;
            for (const auto& sensor : json["sensors"].GetArray()) {
                const bool isAll = sensor["labels"]["type"].GetString() == "all";
                UNIT_ASSERT_VALUES_EQUAL_C(sensor["memOnly"].GetBooleanSafe(false), isAll,
                    service << ": " << sensor["labels"]["sensor"].GetString());
                (isAll ? sawAll : sawOther) = true;
            }
            UNIT_ASSERT_C(sawAll && sawOther, service);
        }
    }

    Y_UNIT_TEST(SearchCounters) {
        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        auto aggregator = CreateTabletCountersAggregator(false);
        auto aggregatorId = runtime.Register(aggregator);
        runtime.EnableScheduleForActor(aggregatorId);

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);

        TTabletWithHist dummyTablet(1, TTabletTypes::Dummy);
        dummyTablet.SetSimpleCount("JustCount1", 11);
        dummyTablet.SendUpdate(runtime, aggregatorId, edge);

        TTabletWithHist columnShardTablet(2, TTabletTypes::ColumnShard);
        columnShardTablet.SetSimpleCount("JustCount1", 22);
        columnShardTablet.SendUpdate(runtime, aggregatorId, edge);

        struct TTestHttpRequest : NMonitoring::IHttpRequest {
            HTTP_METHOD Method;
            TCgiParameters CgiParameters;
            THttpHeaders HttpHeaders;
            TString Path;

            TTestHttpRequest(HTTP_METHOD method, TString path)
                : Method(method)
                , Path(std::move(path))
            {
            }

            const char* GetURI() const override {
                return "";
            }

            const char* GetPath() const override {
                return Path.c_str();
            }

            const TCgiParameters& GetParams() const override {
                return CgiParameters;
            }

            const TCgiParameters& GetPostParams() const override {
                return CgiParameters;
            }

            TStringBuf GetPostContent() const override {
                return {};
            }

            HTTP_METHOD GetMethod() const override {
                return Method;
            }

            const THttpHeaders& GetHeaders() const override {
                return HttpHeaders;
            }

            TString GetRemoteAddr() const override {
                return {};
            }
        };

        TTestHttpRequest httpReq(HTTP_METHOD_GET, "/actors/tablet_counters_aggregator/search");
        httpReq.CgiParameters.emplace("name", "JustCount1");
        NMonitoring::TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, nullptr, "/search", nullptr);
        runtime.Send(IEventHandle::Create(aggregatorId, edge, NActors::NewEvent<NMon::TEvHttpInfo>(monReq)));

        TAutoPtr<IEventHandle> handle;
        auto* resp = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);
        UNIT_ASSERT(resp);

        const TString& answer = resp->Answer;
        UNIT_ASSERT_STRING_CONTAINS(answer, "JustCount1");
        UNIT_ASSERT_STRING_CONTAINS(answer, "TabletID=1");
        UNIT_ASSERT_STRING_CONTAINS(answer, "TabletID=2");
        UNIT_ASSERT_STRING_CONTAINS(answer, "<td>11</td>");
        UNIT_ASSERT_STRING_CONTAINS(answer, "<td>22</td>");
    }
}

Y_UNIT_TEST_SUITE(TTabletLabeledCountersAggregator) {
    Y_UNIT_TEST(SimpleAggregation) {
        TVector<TActorId> cc;
        TActorId aggregatorId;

        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        TActorId edge = runtime.AllocateEdgeActor();

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev){
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo && ev->Sender != edge) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        IActor* aggregator = CreateClusterLabeledCountersAggregatorActor(edge, TTabletTypes::PersQueue, 2, TString(), 3);
        aggregatorId = runtime.Register(aggregator);

        runtime.SetRegistrationObserverFunc([&cc, &aggregatorId](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntime::DefaultRegistrationObserver(runtime, parentId, actorId);
                    if (parentId == aggregatorId) {
                        cc.push_back(actorId);
                    }
                });

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);
        for (const auto& a : cc) {
            auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
            nodes->emplace_back(TEvInterconnect::TNodeInfo(1, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(2, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(3, "::", "localhost", "localhost", 1234, TNodeLocation()));
            THolder<TEvInterconnect::TEvNodesInfo> nodesInfo = THolder(NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes));
            runtime.Send(NActors::IEventHandle::Create(a, edge, nodesInfo.Release()), 0, true);
        }

        {
            THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup("group1|group2");
            group1.SetGroupNames("AAA|BBB");
            group1.SetDelimiter("|");
            auto& counter1 = *group1.AddLabeledCounter();
            counter1.SetName("value1");
            counter1.SetValue(13);
            counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
            counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            runtime.Send(new NActors::IEventHandle(cc[0], edge, response.Release(), 0, 1), 0, true);
        }

        {
            THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
            response->Record.AddCounterNames("value1");
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup("group1|group2");
            group1.SetGroupNames("AAA|BBB");
            group1.SetDelimiter("|");
            auto& counter1 = *group1.AddLabeledCounter();
            counter1.SetNameId(0);
            counter1.SetValue(13);
            counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
            counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            runtime.Send(new NActors::IEventHandle(cc[1], edge, response.Release(), 0, 2), 0, true);
        }

        {
            THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
            response->Record.AddCounterNames("value1");
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup("group1|group2");
            group1.SetGroupNames("AAA|BBB");
            group1.SetDelimiter("|");
            auto& counter1 = *group1.AddLabeledCounter();
            counter1.SetNameId(0);
            counter1.SetValue(13);
            counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
            counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            runtime.Send(new NActors::IEventHandle(cc[2], edge, response.Release(), 0, 3), 0, true);
        }

        runtime.DispatchEvents();
        THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = runtime.GrabEdgeEvent<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
#ifndef NDEBUG
        Cerr << response->Record.DebugString() << Endl;
#endif
        UNIT_ASSERT(response != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.LabeledCountersByGroupSize(), 1);
        const auto& group1 = response->Record.GetLabeledCountersByGroup(0);
        UNIT_ASSERT_VALUES_EQUAL(group1.GetGroup(), "group1/group2");
        UNIT_ASSERT_VALUES_EQUAL(group1.LabeledCounterSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(group1.LabeledCounterSize(), 1);
        const auto& counter1 = group1.GetLabeledCounter(0);
        UNIT_ASSERT_VALUES_EQUAL(counter1.GetNameId(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counter1.GetValue(), 39);
    }

    Y_UNIT_TEST(HeavyAggregation) {
        TestHeavy(2, 10);
        TestHeavy(2, 20);
        TestHeavy(2, 1);
        TestHeavy(2, 0);
    }

    Y_UNIT_TEST(Version3Aggregation) {
        TVector<TActorId> cc;
        TActorId aggregatorId;

        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        // NOTE(shmel1k@): KIKIMR-14221
        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(false);

        TActorId edge = runtime.AllocateEdgeActor();

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev){
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo && ev->Sender != edge) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        IActor* aggregator = CreateClusterLabeledCountersAggregatorActor(edge, TTabletTypes::PersQueue, 3, "rt3.*--*,cons*/*/rt.*--*", 3);
        aggregatorId = runtime.Register(aggregator);

        runtime.SetRegistrationObserverFunc([&cc, &aggregatorId](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntime::DefaultRegistrationObserver(runtime, parentId, actorId);
                    if (parentId == aggregatorId) {
                        cc.push_back(actorId);
                    }
                });

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);
        for (const auto& a : cc) {
            auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
            nodes->emplace_back(TEvInterconnect::TNodeInfo(1, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(2, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(3, "::", "localhost", "localhost", 1234, TNodeLocation()));
            THolder<TEvInterconnect::TEvNodesInfo> nodesInfo = THolder(NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes));
            runtime.Send(NActors::IEventHandle::Create(a, edge, nodesInfo.Release()), 0, true);
        }

        {
            THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup("rt3.man--aba@caba--daba");
            group1.SetGroupNames("topic");
            group1.SetDelimiter("/");
            auto& counter1 = *group1.AddLabeledCounter();
            counter1.SetName("value1");
            counter1.SetValue(13);
            counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
            counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            runtime.Send(new NActors::IEventHandle(cc[0], edge, response.Release(), 0, 1), 0, true);
        }

        {
            THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = MakeHolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
            response->Record.AddCounterNames("value1");
            auto& group1 = *response->Record.AddLabeledCountersByGroup();
            group1.SetGroup("cons@aaa/1/rt3.man--aba@caba--daba");
            group1.SetGroupNames("consumer/important/topic");
            group1.SetDelimiter("/");
            auto& counter1 = *group1.AddLabeledCounter();
            counter1.SetNameId(0);
            counter1.SetValue(13);
            counter1.SetType(TLabeledCounterOptions::CT_SIMPLE);
            counter1.SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);
            runtime.Send(new NActors::IEventHandle(cc[1], edge, response.Release(), 0, 2), 0, true);
        }

        runtime.DispatchEvents();
        THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> response = runtime.GrabEdgeEvent<TEvTabletCounters::TEvTabletLabeledCountersResponse>();
#ifndef NDEBUG
        Cerr << response->Record.DebugString() << Endl;
#endif
        UNIT_ASSERT(response != nullptr);
        Cerr << response->Record;
        UNIT_ASSERT_VALUES_EQUAL(response->Record.LabeledCountersByGroupSize(), 2);
        const auto& group1 = response->Record.GetLabeledCountersByGroup(1);
        const auto& group2 = response->Record.GetLabeledCountersByGroup(0);
        TVector<TString> res = {group1.GetGroup(), group2.GetGroup()};
        std::sort(res.begin(), res.end());

        UNIT_ASSERT_VALUES_EQUAL(res[0], "aba/caba/daba|man");
        UNIT_ASSERT_VALUES_EQUAL(res[1], "cons/aaa|1|aba/caba/daba|man");
    }

    Y_UNIT_TEST(DbAggregation) {
        TVector<TActorId> cc;
        TActorId aggregatorId;

        TTestBasicRuntime runtime(1);

        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(true);

        TActorId edge = runtime.AllocateEdgeActor();

        runtime.SetRegistrationObserverFunc([&cc, &aggregatorId]
            (TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntime::DefaultRegistrationObserver(runtime, parentId, actorId);
                    if (parentId == aggregatorId) {
                        cc.push_back(actorId);
                    }
                });

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        runtime.DispatchEvents(options);
        for (const auto& a : cc) {
            auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
            nodes->emplace_back(TEvInterconnect::TNodeInfo(1, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(2, "::", "localhost", "localhost", 1234, TNodeLocation()));
            nodes->emplace_back(TEvInterconnect::TNodeInfo(3, "::", "localhost", "localhost", 1234, TNodeLocation()));
            THolder<TEvInterconnect::TEvNodesInfo> nodesInfo = THolder(NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes));
            runtime.Send(NActors::IEventHandle::Create(a, edge, nodesInfo.Release()), 0, true);
        }

        NPrivate::TDbLabeledCounters PQCounters;

        const size_t namesN{5};
        std::array<const char *, namesN> names;
        names.fill("");
        names[0] = "whatever";
        names[1] = "whenever";
        std::array<const char *, namesN> groupNames;
        groupNames.fill("topic");
        groupNames[1] = "user||topic";
        std::array<ui8, namesN> types;
        types.fill(static_cast<ui8>(TLabeledCounterOptions::CT_SIMPLE));

        std::array<ui8, namesN> functions;
        functions.fill(static_cast<ui8>(TLabeledCounterOptions::EAF_SUM));
        functions[1] = static_cast<ui8>(TLabeledCounterOptions::EAF_MAX);

        {
            NKikimr::TTabletLabeledCountersBase labeledCounters(namesN, &names[0], &types[0], &functions[0],
                                                                "some_stream", &groupNames[0], 1, "/Root/PQ1");
            labeledCounters.GetCounters()[0].Set(10);
            labeledCounters.GetCounters()[1].Set(10);
            PQCounters.Apply(0, &labeledCounters);
            labeledCounters.GetCounters()[0].Set(11);
            labeledCounters.GetCounters()[1].Set(100);
            PQCounters.Apply(1, &labeledCounters);
            labeledCounters.GetCounters()[0].Set(12);
            labeledCounters.GetCounters()[1].Set(10);
            PQCounters.Apply(2, &labeledCounters);
            // SUM 33
            // MAX 100
        }

        {
            NKikimr::TTabletLabeledCountersBase labeledCounters(namesN, &names[0], &types[0], &functions[0],
                                                                "some_stream", &groupNames[0], 1, "/Root/PQ2");
            labeledCounters.GetCounters()[0].Set(20);
            labeledCounters.GetCounters()[1].Set(1);
            PQCounters.Apply(0, &labeledCounters);
            labeledCounters.GetCounters()[0].Set(21);
            labeledCounters.GetCounters()[1].Set(11);
            PQCounters.Apply(1, &labeledCounters);
            labeledCounters.GetCounters()[0].Set(22);
            labeledCounters.GetCounters()[1].Set(10);
            PQCounters.Apply(2, &labeledCounters);
            // SUM 63
            // MAX 11
        }

        NKikimr::NSysView::TDbServiceCounters counters;

        // Here we check that consequent calls do not interfere
        for (int i = 10; i >= 0; --i) {
            PQCounters.ToProto(counters);

            auto pqCounters = counters.FindOrAddLabeledCounters("some_stream");
            UNIT_ASSERT_VALUES_EQUAL(pqCounters->GetAggregatedPerTablets().group(), "some_stream");
            UNIT_ASSERT_VALUES_EQUAL(pqCounters->GetAggregatedPerTablets().delimiter(), "|");
            UNIT_ASSERT_VALUES_EQUAL(pqCounters->GetAggregatedPerTablets().GetLabeledCounter().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(pqCounters->GetAggregatedPerTablets().GetLabeledCounter(0).value(), 63);
            UNIT_ASSERT_VALUES_EQUAL(pqCounters->GetAggregatedPerTablets().GetLabeledCounter(1).value(), 11);

            auto additional = pqCounters->MutableAggregatedPerTablets()->AddLabeledCounter();
            additional->SetNameId(1000);
            additional->SetValue(13);
            additional->SetType(TLabeledCounterOptions::CT_SIMPLE);
            additional->SetAggregateFunc(TLabeledCounterOptions::EAF_SUM);

            PQCounters.FromProto(counters);
        }
    }
}

Y_UNIT_TEST_SUITE(TEvTabletAddCountersDetailedMetricsFields) {
    Y_UNIT_TEST(DefaultsToLeader) {
        TEvTabletCounters::TEvTabletAddCounters ev(
            new TEvTabletCounters::TInFlightCookie, 1, TTabletTypes::DataShard, TPathId(1113, 1001),
            new TTabletCountersBase, new TTabletCountersBase);

        UNIT_ASSERT_VALUES_EQUAL(ev.FollowerId, 0u);
    }

    Y_UNIT_TEST(StampsFollowerIdWhenProvided) {
        TEvTabletCounters::TEvTabletAddCounters ev(
            new TEvTabletCounters::TInFlightCookie, 1, TTabletTypes::DataShard, TPathId(1113, 1001),
            new TTabletCountersBase, new TTabletCountersBase,
            7);

        UNIT_ASSERT_VALUES_EQUAL(ev.FollowerId, 7u);
    }
}

/**
 * Tests for the detailed metrics, which the two aggregator actors of a node build
 * within the private "ydb_detailed_raw" counter group and report to the SysView Service;
 * the PARTITION leaves are checked in these reports.
 */
Y_UNIT_TEST_SUITE(TTabletCountersAggregatorDetailedMetrics) {

    using NDetailedMetricsTests::TPackedBucketId;
    using NDetailedMetricsTests::TPackedReceiver;
    using NDetailedMetricsTests::ROW_COUNT;
    using NDetailedMetricsTests::SIZE_BYTES;

    const TString DETAILED_RAW_GROUP = "ydb_detailed_raw";

    const TString DATABASE_PATH = "/Root/db";

    const TString TABLE_PATH = "/Root/db/dir/table";
    const TString RELATIVE_TABLE_PATH = "dir/table";

    const TPathId TENANT_PATH_ID(1113, 1001);
    const TPathId TABLE_ID(1113, 42);

    // A newer PathId at the very same TABLE_PATH: models a table dropped and recreated
    // at the same path, reporting under a fresh identity while the old table's tablet
    // may still be alive and reporting too
    const TPathId RECREATED_TABLE_ID(1113, 44);

    constexpr TTabletTypes::EType TABLET_TYPE = TTabletTypes::DataShard;

    constexpr ui32 LEVEL_TABLE = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable;
    constexpr ui32 LEVEL_PARTITION = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition;
    constexpr ui32 LEVEL_DISABLED = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled;

    // The only tablet type with a detailed metrics counter set is DataShard, and its
    // descriptor's ExecutorCounterNames allow-list this Executor counter name (it is
    // the source of the public table.datashard.row_count metric, see
    // counters_detailed_datashard.proto)
    const TString ALLOWED_EXECUTOR_COUNTER = "DbUniqueRowsTotal";

    constexpr const char* EXECUTOR_SIMPLE_COUNTER_NAMES[] = {
        "DbUniqueRowsTotal",
        // NOT in that allow-list (see flat_executor_counters.h)
        "LogRedoItems",
    };

    enum EExecutorSimpleCounter : ui32 {
        DB_UNIQUE_ROWS_TOTAL = 0,
        LOG_REDO_ITEMS = 1,
    };

    ////////////////////////////////////////////

    /**
     * A stand-in for the scheme cache: it resolves the path id of the database to
     * its path and nothing else.
     */
    class TFakeSchemeCache : public TActor<TFakeSchemeCache> {
    public:
        TFakeSchemeCache(ui32* requestCounter, THashSet<TPathId>* watchedPathIds)
            : TActor(&TThis::StateWork)
            , RequestCounter(requestCounter)
            , WatchedPathIds(watchedPathIds)
        {}

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
                hFunc(TEvTxProxySchemeCache::TEvWatchPathId, Handle);
                default:
                    break;
            }
        }

    private:
        void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
            ++*RequestCounter;

            TAutoPtr<NSchemeCache::TSchemeCacheNavigate> navigate = ev->Get()->Request.Release();

            for (auto& entry : navigate->ResultSet) {
                entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
                entry.Path = SplitPath(DATABASE_PATH);
            }

            Send(ev->Sender, NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(navigate));
        }

        void Handle(TEvTxProxySchemeCache::TEvWatchPathId::TPtr& ev) {
            WatchedPathIds->insert(ev->Get()->PathId);
        }

    private:
        ui32* const RequestCounter;
        THashSet<TPathId>* const WatchedPathIds;
    };

    ////////////////////////////////////////////

    using TDetailedCountersRegistrations = THashMap<
        std::pair<TString, NKikimrSysView::EDbCountersService>,
        TIntrusivePtr<NSysView::IDbDetailedCounters>>;

    /**
     * A stand-in for the SysView Service of the node: it keeps the detailed metrics
     * registrations and nothing else.
     */
    class TFakeSysViewService : public TActor<TFakeSysViewService> {
    public:
        explicit TFakeSysViewService(TDetailedCountersRegistrations* registrations)
            : TActor(&TThis::StateWork)
            , Registrations(registrations)
        {}

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(NSysView::TEvSysView::TEvRegisterDbDetailedCounters, Handle);
                hFunc(NSysView::TEvSysView::TEvUnregisterDbDetailedCounters, Handle);
                default:
                    break;
            }
        }

    private:
        void Handle(NSysView::TEvSysView::TEvRegisterDbDetailedCounters::TPtr& ev) {
            // A registration is repeated by every heartbeat: the latest one wins, as in the service
            (*Registrations)[std::make_pair(ev->Get()->Database, ev->Get()->Service)] = ev->Get()->Counters;
        }

        void Handle(NSysView::TEvSysView::TEvUnregisterDbDetailedCounters::TPtr& ev) {
            Registrations->erase(std::make_pair(ev->Get()->Database, ev->Get()->Service));
        }

    private:
        TDetailedCountersRegistrations* const Registrations;
    };

    ////////////////////////////////////////////

    /**
     * The two aggregator actors of a single node with a fake scheme cache and SysView Service.
     */
    struct TEnv {
        explicit TEnv(bool detailedMetricsEnabled)
            : Runtime(1)
        {
            TAppPrepare app;
            app.SetEnableDataShardDetailedMetrics(detailedMetricsEnabled);
            Runtime.Initialize(app.Unwrap());

            Edge = Runtime.AllocateEdgeActor();

            Runtime.RegisterService(
                MakeSchemeCacheID(),
                Runtime.Register(new TFakeSchemeCache(&NavigateRequests, &WatchedPathIds))
            );

            Runtime.RegisterService(
                NSysView::MakeSysViewServiceID(Runtime.GetNodeId(0)),
                Runtime.Register(new TFakeSysViewService(&DetailedCounters))
            );

            LeaderAggregatorId = Runtime.Register(CreateTabletCountersAggregator(false));
            FollowerAggregatorId = Runtime.Register(CreateTabletCountersAggregator(true));

            Runtime.EnableScheduleForActor(LeaderAggregatorId);
            Runtime.EnableScheduleForActor(FollowerAggregatorId);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 2);
            Runtime.DispatchEvents(options);
        }

        TActorId GetAggregatorId(ui32 followerId) const {
            return followerId == 0 ? LeaderAggregatorId : FollowerAggregatorId;
        }

        ::NMonitoring::TDynamicCounterPtr GetCountersRoot() {
            ::NMonitoring::TDynamicCounterPtr counters = Runtime.GetAppData(0).Counters;
            UNIT_ASSERT(counters);
            return counters;
        }

        TTestBasicRuntime Runtime;
        TActorId Edge;
        TActorId LeaderAggregatorId;
        TActorId FollowerAggregatorId;

        ui32 NavigateRequests = 0;
        THashSet<TPathId> WatchedPathIds;

        TDetailedCountersRegistrations DetailedCounters;

        TPackedReceiver LeaderReports;
        TPackedReceiver FollowerReports;
    };

    ////////////////////////////////////////////

    /**
     * A single tablet of the table, which reports its low level counters to
     * the aggregator actor of its role. The table identity (TEvTabletSetTableInfo)
     * and the counters (TEvTabletAddCounters) are two separate events.
     */
    struct TFakeTablet {
        TFakeTablet(
            ui64 tabletId,
            ui32 followerId,
            ui32 metricsLevel,
            TPathId tableId = TABLE_ID,
            ui64 schemaVersion = 1
        )
            : TabletId(tabletId)
            , FollowerId(followerId)
            , MetricsLevel(metricsLevel)
            , TableId(tableId)
            , SchemaVersion(schemaVersion)
            , CounterEventsInFlight(new TEvTabletCounters::TInFlightCookie)
            , ExecutorCounters(new TTabletCountersBase(
                Y_ARRAY_SIZE(EXECUTOR_SIMPLE_COUNTER_NAMES),
                0, // cumulativeCnt
                0, // percentileCnt
                EXECUTOR_SIMPLE_COUNTER_NAMES,
                nullptr,
                nullptr))
            , ExecutorCountersBaseline(new TTabletCountersBase)
            , AppCounters(new TTabletCountersBase)
            , AppCountersBaseline(new TTabletCountersBase)
        {
            ExecutorCounters->RememberCurrentStateAsBaseline(*ExecutorCountersBaseline);
            AppCounters->RememberCurrentStateAsBaseline(*AppCountersBaseline);
        }

        TFakeTablet& SetSimple(EExecutorSimpleCounter counter, ui64 value) {
            ExecutorCounters->Simple()[counter].Set(value);
            return *this;
        }

        void SetMetricsLevel(ui32 metricsLevel) {
            MetricsLevel = metricsLevel;
        }

        void SendTableInfo(TEnv& env) {
            const TActorId aggregatorId = env.GetAggregatorId(FollowerId);

            env.Runtime.Send(IEventHandle::Create(aggregatorId, env.Edge,
                NActors::NewEvent<TEvTabletCounters::TEvTabletSetTableInfo>(
                    TabletId, TENANT_PATH_ID, FollowerId, TableId, TABLE_PATH,
                    SchemaVersion, MetricsLevel)));
        }

        void SendCounters(TEnv& env) {
            auto executorCounters = ExecutorCounters->MakeDiffForAggr(*ExecutorCountersBaseline);
            ExecutorCounters->RememberCurrentStateAsBaseline(*ExecutorCountersBaseline);

            auto appCounters = AppCounters->MakeDiffForAggr(*AppCountersBaseline);
            AppCounters->RememberCurrentStateAsBaseline(*AppCountersBaseline);

            const TActorId aggregatorId = env.GetAggregatorId(FollowerId);

            env.Runtime.Send(IEventHandle::Create(aggregatorId, env.Edge,
                NActors::NewEvent<TEvTabletCounters::TEvTabletAddCounters>(
                    CounterEventsInFlight, TabletId, TABLET_TYPE, TENANT_PATH_ID,
                    executorCounters, appCounters, FollowerId)));

            // force recalc
            env.Runtime.Send(IEventHandle::Create(aggregatorId, env.Edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        }

        /**
         * Send the table identity and one round of the counters, the way a real
         * tablet does it after boot.
         */
        void SendUpdate(TEnv& env) {
            SendTableInfo(env);
            SendCounters(env);
        }

        void SendForget(TEnv& env) {
            const TActorId aggregatorId = env.GetAggregatorId(FollowerId);

            env.Runtime.Send(IEventHandle::Create(aggregatorId, env.Edge,
                NActors::NewEvent<TEvTabletCounters::TEvTabletCountersForgetTablet>(
                    TabletId, TABLET_TYPE, TENANT_PATH_ID, FollowerId)));

            // force recalc
            env.Runtime.Send(IEventHandle::Create(aggregatorId, env.Edge, NActors::NewEvent<TEvents::TEvWakeup>()));
        }

        const ui64 TabletId;
        const ui32 FollowerId;
        ui32 MetricsLevel;
        const TPathId TableId;
        const ui64 SchemaVersion;

        TIntrusivePtr<TEvTabletCounters::TInFlightCookie> CounterEventsInFlight;

        std::unique_ptr<TTabletCountersBase> ExecutorCounters;
        std::unique_ptr<TTabletCountersBase> ExecutorCountersBaseline;

        std::unique_ptr<TTabletCountersBase> AppCounters;
        std::unique_ptr<TTabletCountersBase> AppCountersBaseline;
    };

    /**
     * Report the counters of the tablets, giving the aggregator actors the round, which
     * they spend on resolving the path of the database.
     */
    void ReportCounters(TEnv& env, const TVector<TFakeTablet*>& tablets) {
        for (ui32 round = 0; round < 2; ++round) {
            for (auto* tablet : tablets) {
                tablet->SendCounters(env);
            }
            env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }
    }

    ////////////////////////////////////////////

    ::NMonitoring::TDynamicCounterPtr FindRawGroup(TEnv& env) {
        return env.GetCountersRoot()->FindSubgroup("counters", DETAILED_RAW_GROUP);
    }

    /**
     * @note There is no role= node: both actors share ONE tree.
     */
    ::NMonitoring::TDynamicCounterPtr FindTableGroup(TEnv& env) {
        auto rawGroup = FindRawGroup(env);
        if (!rawGroup) {
            return nullptr;
        }

        auto databaseGroup = rawGroup->FindSubgroup("database", DATABASE_PATH);
        if (!databaseGroup) {
            return nullptr;
        }

        return databaseGroup->FindSubgroup("table", RELATIVE_TABLE_PATH);
    }

    ::NMonitoring::TDynamicCounterPtr FindExecutorCounters(::NMonitoring::TDynamicCounterPtr bucketGroup) {
        if (!bucketGroup) {
            return nullptr;
        }

        auto typeGroup = bucketGroup->FindSubgroup("type", TString(TTabletTypes::TypeToStr(TABLET_TYPE)));
        if (!typeGroup) {
            return nullptr;
        }

        return typeGroup->FindSubgroup("category", "executor");
    }

    /**
     * @return The bucket, which collapses ALL the partitions of a TABLE level table
     *         (this bucket lives directly on the table= node)
     */
    ::NMonitoring::TDynamicCounterPtr FindTableBucketCounters(TEnv& env) {
        return FindExecutorCounters(FindTableGroup(env));
    }

    ui64 GetCounterValue(::NMonitoring::TDynamicCounterPtr countersGroup, const TString& aggregate, const TString& name) {
        UNIT_ASSERT_C(countersGroup, "no counter group for " << aggregate << "(" << name << ")");

        auto counter = countersGroup->FindNamedCounter("sensor", aggregate + "(" + name + ")");
        UNIT_ASSERT_C(counter, "no counter " << aggregate << "(" << name << ")");

        return counter->Val();
    }

    NKikimrSysView::EDbCountersService GetDetailedCountersService(bool follower) {
        return follower ? NKikimrSysView::TABLETS_FOLLOWERS : NKikimrSysView::TABLETS;
    }

    /**
     * @return Whether the actor of the role registered the detailed metrics of the database
     */
    bool IsRegistered(TEnv& env, bool follower) {
        return env.DetailedCounters.contains(std::make_pair(DATABASE_PATH, GetDetailedCountersService(follower)));
    }

    /**
     * Pack the registered detailed metrics of the role the way the SysView Service does, settling
     * its receiver (see TPackedReceiver::Settle()); no bucket is live if nothing is registered.
     */
    const TPackedReceiver& PackRole(TEnv& env, bool follower) {
        auto& receiver = follower ? env.FollowerReports : env.LeaderReports;

        auto it = env.DetailedCounters.find(std::make_pair(DATABASE_PATH, GetDetailedCountersService(follower)));
        if (it == env.DetailedCounters.end()) {
            receiver.Fold(TPackedReceiver::TTables());
            return receiver;
        }

        receiver.Settle(*it->second);
        return receiver;
    }

    TPackedBucketId Leaf(ui64 tabletId, ui32 followerId) {
        return TPackedBucketId::Leaf(TABLE_PATH, tabletId, followerId);
    }

    ////////////////////////////////////////////

    /**
     * Verify that nothing at all is created while the feature flag is off.
     */
    Y_UNIT_TEST(NoCountersWhenDisabled) {
        TEnv env(false /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        UNIT_ASSERT(!FindRawGroup(env));
    }

    /**
     * Verify that at the partition level both aggregator actors of the node report their own
     * leaves and create no group in the private tree.
     */
    Y_UNIT_TEST(PartitionLevelLeavesOfBothRoles) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT_VALUES_EQUAL(leaders.LiveCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(1000, 0), ROW_COUNT), 1u);

        const auto& followers = PackRole(env, true /* follower */);
        UNIT_ASSERT_VALUES_EQUAL(followers.LiveCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(followers.Gauge(Leaf(1000, 1), ROW_COUNT), 0u);

        UNIT_ASSERT(!FindTableGroup(env));
        UNIT_ASSERT(!FindRawGroup(env)->FindSubgroup("database", DATABASE_PATH));
        UNIT_ASSERT(!FindRawGroup(env)->FindSubgroup("role", "leader"));
        UNIT_ASSERT(!FindRawGroup(env)->FindSubgroup("role", "follower"));
    }

    /**
     * Verify that at the table level the leader partitions of the table are collapsed
     * into a single bucket and no per-partition group is created.
     */
    Y_UNIT_TEST(TableLevelCollapsesPartitions) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader1(1000, 0, LEVEL_TABLE);
        TFakeTablet leader2(2000, 0, LEVEL_TABLE);

        leader1.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        leader2.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader1.SendUpdate(env);
        leader2.SendUpdate(env);
        ReportCounters(env, {&leader1, &leader2});

        UNIT_ASSERT_VALUES_EQUAL(
            GetCounterValue(FindTableBucketCounters(env), "SUM", ALLOWED_EXECUTOR_COUNTER), 1u + 2u);
        UNIT_ASSERT_VALUES_EQUAL(
            GetCounterValue(FindTableBucketCounters(env), "MAX", ALLOWED_EXECUTOR_COUNTER), 2u);

        auto tableGroup = FindTableGroup(env);
        UNIT_ASSERT(tableGroup);
        UNIT_ASSERT(!tableGroup->FindSubgroup("detailed_metrics", "per_partition"));
    }

    /**
     * Verify the ordering guarantee of the identity join: counters, which arrive
     * before the identity of their table is known, are skipped, not queued.
     */
    Y_UNIT_TEST(CountersBeforeTableInfoAreSkipped) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);

        // Counters arrive first: nothing is published yet
        ReportCounters(env, {&leader});
        UNIT_ASSERT(!FindTableGroup(env));
        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, false /* follower */).LiveCount(), 0);

        // The identity arrives, followed by another round of counters
        leader.SendTableInfo(env);
        ReportCounters(env, {&leader});

        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(leaders.Exists(Leaf(1000, 0)));
        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(1000, 0), ROW_COUNT), 1u);
    }

    /**
     * Verify that forgetting a tablet drops its own leaf and ONLY its own leaf while the
     * other role of the very same tablet is still on the node, and that nothing is left once
     * that role goes too.
     *
     * The leader and its follower share the tablet ID but not the actor, so a cleanup reaching
     * beyond the leaf would drop the other actor's live leaf for good.
     */
    Y_UNIT_TEST(ForgetTabletKeepsTheOtherRole) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        leader.SendForget(env);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        // The leader's own leaf is gone ...
        UNIT_ASSERT(!PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));

        UNIT_ASSERT(!FindTableGroup(env));

        // ... and the follower's leaf is still reported
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        // A rebalanced away tablet must leave nothing behind
        follower.SendForget(env);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(!PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, false /* follower */).LiveCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, true /* follower */).LiveCount(), 0);
        UNIT_ASSERT(!FindTableGroup(env));

        // The private root of the node itself stays: it is created once at boot, not
        // per database
        auto rawGroup = FindRawGroup(env);
        UNIT_ASSERT(rawGroup);
        UNIT_ASSERT(!rawGroup->FindSubgroup("database", DATABASE_PATH));
    }

    /**
     * Verify the same for two followers of one tablet, which a node holds while it is
     * drained or rolled: unlike the leader and its follower, the two are remembered by
     * ONE actor under one and the same tablet id, so forgetting one of them must not
     * take the counters of the other with it.
     */
    Y_UNIT_TEST(ForgetFollowerKeepsTheOtherFollower) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet follower1(1000, 1, LEVEL_PARTITION);
        TFakeTablet follower2(1000, 2, LEVEL_PARTITION);

        follower1.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower2.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        follower1.SendUpdate(env);
        follower2.SendUpdate(env);
        ReportCounters(env, {&follower1, &follower2});

        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 2)));

        // Classic aggregates keep both followers apart too (#35417)
        auto classic = [&] { return FindExecutorCounters(GetServiceCounters(env.GetCountersRoot(), "followers")); };
        UNIT_ASSERT_VALUES_EQUAL(GetCounterValue(classic(), "SUM", ALLOWED_EXECUTOR_COUNTER), 1u + 2u);

        follower1.SendForget(env);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(GetCounterValue(classic(), "SUM", ALLOWED_EXECUTOR_COUNTER), 2u);

        const auto& followers = PackRole(env, true /* follower */);
        UNIT_ASSERT(!followers.Exists(Leaf(1000, 1)));
        UNIT_ASSERT(followers.Exists(Leaf(1000, 2)));

        follower2.SendForget(env);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, true /* follower */).LiveCount(), 0);
        UNIT_ASSERT(!FindTableGroup(env));
    }

    /**
     * Verify that a leaf reports one slot per public metric of the tablet type, and that an
     * Executor counter, which is the source of none, has no effect on any slot.
     */
    Y_UNIT_TEST(PublishesOnlyTheDetailedMetricsCounterSet) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        leader.SetSimple(LOG_REDO_ITEMS, 5);

        leader.SendUpdate(env);
        ReportCounters(env, {&leader});

        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(leaders.Exists(Leaf(1000, 0)));

        const auto* descriptor = GetDetailedMetricsDescriptor(TABLET_TYPE);
        UNIT_ASSERT(descriptor);
        const auto& values = leaders.Get(Leaf(1000, 0));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<size_t>(values.SimpleSize()), descriptor->Gauges.size());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<size_t>(values.CumulativeSize()), descriptor->Rates.size());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<size_t>(values.HistogramSize()), descriptor->Histograms.size());

        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(1000, 0), ROW_COUNT), 1u);
        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(1000, 0), SIZE_BYTES), 0u);
        for (ui64 rate : values.GetCumulative()) {
            UNIT_ASSERT_VALUES_EQUAL(rate, 0u);
        }
    }

    /**
     * Verify that when a Table level table's level drops to Disabled, the bucket it
     * published is withdrawn, not just frozen in place.
     */
    Y_UNIT_TEST(TableLevelDisabledDropsTheBucket) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader1(1000, 0, LEVEL_TABLE);
        TFakeTablet leader2(2000, 0, LEVEL_TABLE);

        leader1.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        leader2.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader1.SendUpdate(env);
        leader2.SendUpdate(env);
        ReportCounters(env, {&leader1, &leader2});

        UNIT_ASSERT(FindTableBucketCounters(env));

        leader1.SetMetricsLevel(LEVEL_DISABLED);
        leader1.SendTableInfo(env);
        leader2.SetMetricsLevel(LEVEL_DISABLED);
        leader2.SendTableInfo(env);
        ReportCounters(env, {&leader1, &leader2});

        UNIT_ASSERT(!FindTableBucketCounters(env));
        UNIT_ASSERT(!FindRawGroup(env)->FindSubgroup("database", DATABASE_PATH));
    }

    /**
     * Same as above for a Partition level table: both leaves must be withdrawn.
     */
    Y_UNIT_TEST(PartitionLevelDisabledDropsTheLeaves) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        leader.SetMetricsLevel(LEVEL_DISABLED);
        leader.SendTableInfo(env);
        follower.SetMetricsLevel(LEVEL_DISABLED);
        follower.SendTableInfo(env);
        ReportCounters(env, {&leader, &follower});

        UNIT_ASSERT(!PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));
        UNIT_ASSERT(!PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
        UNIT_ASSERT_VALUES_EQUAL(env.LeaderReports.LiveCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.FollowerReports.LiveCount(), 0);
    }

    /**
     * Verify that disabling one follower's level withdraws only its own leaf, not the
     * sibling follower's -- the withdraw is per tablet+follower, not per table.
     */
    Y_UNIT_TEST(PartitionLevelDisabledDropsOnlyTheDisabledFollower) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet follower1(1000, 1, LEVEL_PARTITION);
        TFakeTablet follower2(1000, 2, LEVEL_PARTITION);

        follower1.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower2.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        follower1.SendUpdate(env);
        follower2.SendUpdate(env);
        ReportCounters(env, {&follower1, &follower2});

        follower1.SetMetricsLevel(LEVEL_DISABLED);
        follower1.SendTableInfo(env);
        ReportCounters(env, {&follower1, &follower2});

        const auto& followers = PackRole(env, true /* follower */);
        UNIT_ASSERT(!followers.Exists(Leaf(1000, 1)));
        UNIT_ASSERT(followers.Exists(Leaf(1000, 2)));
    }

    /**
     * Verify that the follower actor gets its OWN db watcher and registers its own
     * watch, even though EnableDbCounters (the per-database db counters feature) is off
     * in TEnv -- detailed metrics alone must be enough to create the watcher.
     */
    Y_UNIT_TEST(FollowerActorWatchesItsDetailedMetricsDatabase) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet follower(1000, 1, LEVEL_PARTITION);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SendUpdate(env);
        ReportCounters(env, {&follower});

        UNIT_ASSERT(env.WatchedPathIds.contains(TENANT_PATH_ID));
    }

    /**
     * Verify that the follower actor's own TEvRemoveDatabase drops its own leaves (and
     * the leader's TEvRemoveDatabase drops the leader's).
     */
    Y_UNIT_TEST(RemoveDatabaseDropsFollowerLeaves) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        env.Runtime.Send(IEventHandle::Create(env.LeaderAggregatorId, env.Edge,
            NActors::NewEvent<TEvTabletCounters::TEvRemoveDatabase>(DATABASE_PATH, TENANT_PATH_ID)));
        env.Runtime.Send(IEventHandle::Create(env.FollowerAggregatorId, env.Edge,
            NActors::NewEvent<TEvTabletCounters::TEvRemoveDatabase>(DATABASE_PATH, TENANT_PATH_ID)));
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(!IsRegistered(env, false /* follower */));
        UNIT_ASSERT(!IsRegistered(env, true /* follower */));
        UNIT_ASSERT(!PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));
        UNIT_ASSERT(!PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        auto rawGroup = FindRawGroup(env);
        UNIT_ASSERT(rawGroup);
        UNIT_ASSERT(!rawGroup->FindSubgroup("database", DATABASE_PATH));
    }

    /**
     * Pin that the two actors are independently notified rather than accidentally
     * coupled: TEvRemoveDatabase sent to the leader alone must not touch the follower.
     */
    Y_UNIT_TEST(RemoveDatabaseOnlyReachesItsOwnRole) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet leader(1000, 0, LEVEL_PARTITION);
        TFakeTablet follower(1000, 1, LEVEL_PARTITION);

        leader.SetSimple(DB_UNIQUE_ROWS_TOTAL, 1);
        follower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 2);

        leader.SendUpdate(env);
        follower.SendUpdate(env);
        ReportCounters(env, {&leader, &follower});

        env.Runtime.Send(IEventHandle::Create(env.LeaderAggregatorId, env.Edge,
            NActors::NewEvent<TEvTabletCounters::TEvRemoveDatabase>(DATABASE_PATH, TENANT_PATH_ID)));
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(!IsRegistered(env, false /* follower */));
        UNIT_ASSERT(!PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));

        UNIT_ASSERT(IsRegistered(env, true /* follower */));
        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
    }

    /**
     * Verify that a tablet whose OWN (TableId, SchemaVersion) is older than the newest
     * one seen at its table's path is a straggler: its report is withdrawn rather than
     * applied, and the live table's counters are untouched.
     *
     * @note The scenario the node aggregator can no longer defend against on its own: a
     *       table is dropped and recreated at the same path with a newer PathId. The new
     *       table's own tablet reports and builds the correct state. The OLD table's
     *       tablet is still alive and keeps sending its own 5s round, still carrying its
     *       own (by now stale) identity — LatestByPath is what tells the two apart.
     */
    Y_UNIT_TEST(StaleTabletReportIsWithdrawnNotApplied) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet oldTablet(1000, 0, LEVEL_PARTITION, TABLE_ID, 1 /* schemaVersion */);
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        oldTablet.SendUpdate(env);
        ReportCounters(env, {&oldTablet});

        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));

        // The table is dropped and recreated at the same path with a newer PathId: its
        // own (different) tablet reports and builds the correct state
        TFakeTablet newTablet(2000, 0, LEVEL_PARTITION, RECREATED_TABLE_ID, 1 /* schemaVersion */);
        newTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 7);
        newTablet.SendUpdate(env);
        ReportCounters(env, {&newTablet});

        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, false /* follower */).Gauge(Leaf(2000, 0), ROW_COUNT), 7u);

        // The OLD table's tablet is still alive and reports again, without ever having
        // learned of the recreation — its own idea of the identity is still the old one
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 999);
        ReportCounters(env, {&oldTablet});

        // The straggler's report is withdrawn rather than applied: its own leaf is gone ...
        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(!leaders.Exists(Leaf(1000, 0)));

        // ... and the live table's counters are exactly as they were
        UNIT_ASSERT(leaders.Exists(Leaf(2000, 0)));
        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(2000, 0), ROW_COUNT), 7u);
    }

    /**
     * Verify that LatestByPath is reclaimed once the last tablet reporting a path is
     * forgotten, rather than leaking and wedging that path forever.
     *
     * @note Proven by an identity that would have been rejected as stale had the old
     *       entry survived (an OLDER SchemaVersion than the forgotten tablet's) —
     *       publishing normally means nothing was left behind to compare it against.
     */
    Y_UNIT_TEST(LatestByPathIsReclaimedOnceTheLastTabletIsForgotten) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet oldTablet(1000, 0, LEVEL_PARTITION, TABLE_ID, 2 /* schemaVersion */);
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        oldTablet.SendUpdate(env);
        ReportCounters(env, {&oldTablet});

        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));

        oldTablet.SendForget(env);
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(!FindTableGroup(env));
        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, false /* follower */).LiveCount(), 0);

        TFakeTablet newTablet(2000, 0, LEVEL_PARTITION, TABLE_ID, 1 /* schemaVersion, OLDER than the forgotten tablet's */);
        newTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 7);
        newTablet.SendUpdate(env);
        ReportCounters(env, {&newTablet});

        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(leaders.Exists(Leaf(2000, 0)));
        UNIT_ASSERT_VALUES_EQUAL(leaders.Gauge(Leaf(2000, 0), ROW_COUNT), 7u);
    }

    /**
     * Verify the Hole-A scenario from the PR review: a table recreated at a level that
     * collects NOTHING at all (Disabled). Two different guards cooperate to reach the
     * same end state: the recreated table's own tablet is stopped by the
     * `IsCollectedMetricsLevel` gate on ITS OWN Disabled level (the level is a
     * per-tablet input — see `ApplyDetailedMetrics`), and only ever withdraws its OWN
     * (never-published) contribution; the OLD table's straggler is rejected earlier
     * still, by the identity comparison (`IsOlderThan`), before the level gate is ever
     * consulted — and it is THAT rejection which finally withdraws the old leaf, since
     * the recreated table's own report never touches it.
     */
    Y_UNIT_TEST(StaleReportAfterRecreationAsDisabledPublishesNothing) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet oldTablet(1000, 0, LEVEL_PARTITION, TABLE_ID, 1 /* schemaVersion */);
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        oldTablet.SendUpdate(env);
        ReportCounters(env, {&oldTablet});

        UNIT_ASSERT_VALUES_EQUAL(PackRole(env, false /* follower */).Gauge(Leaf(1000, 0), ROW_COUNT), 5u);

        // The table is dropped and recreated at the same path with a newer PathId, and
        // this time it collects nothing at all: its own (different) tablet reports Disabled
        TFakeTablet newTablet(2000, 0, LEVEL_DISABLED, RECREATED_TABLE_ID, 1 /* schemaVersion */);
        newTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 7);
        newTablet.SendUpdate(env);
        ReportCounters(env, {&newTablet});

        // Nothing of the recreated table is published — the IsCollectedMetricsLevel
        // gate stops it on its own (Disabled) level
        UNIT_ASSERT(!PackRole(env, false /* follower */).Exists(Leaf(2000, 0)));

        // The OLD table's tablet is still alive and reports again, without ever having
        // learned of the recreation — its own idea of the identity is still the old one
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 999);
        ReportCounters(env, {&oldTablet});

        // Nothing came back: no leaf for either tablet, no table= group at all
        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(!leaders.Exists(Leaf(1000, 0)));
        UNIT_ASSERT(!leaders.Exists(Leaf(2000, 0)));
        UNIT_ASSERT_VALUES_EQUAL(leaders.LiveCount(), 0);
        UNIT_ASSERT(!FindTableGroup(env));
    }

    /**
     * Verify the Hole-B scenario from the PR review: a table recreated at Table level,
     * observed on the FOLLOWER instance. The follower never builds anything for Table
     * level (`IsFollowerRole && IsTableLevel(...)` returns before `GetOrCreateTable()`),
     * so the recreated table's own report only ever tears the old PARTITION leaf down —
     * nothing replaces it. The straggler's later report, rejected by `IsOlderThan`
     * before the level gate is ever consulted, then has nothing left to resurrect either.
     */
    Y_UNIT_TEST(StaleFollowerReportAfterRecreationAsTableLevelPublishesNothing) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet oldFollower(1000, 1, LEVEL_PARTITION, TABLE_ID, 1 /* schemaVersion */);
        oldFollower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        oldFollower.SendUpdate(env);
        ReportCounters(env, {&oldFollower});

        UNIT_ASSERT(PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));

        // The table is recreated at Table level: its own (different) follower tablet
        // reports it. The follower instance skips building anything for Table level, but
        // the old leaf is still torn down as part of the level reconcile.
        TFakeTablet newFollower(2000, 1, LEVEL_TABLE, RECREATED_TABLE_ID, 1 /* schemaVersion */);
        newFollower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 7);
        newFollower.SendUpdate(env);
        ReportCounters(env, {&newFollower});

        UNIT_ASSERT(!PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
        UNIT_ASSERT_VALUES_EQUAL(env.FollowerReports.LiveCount(), 0);
        UNIT_ASSERT(!FindTableBucketCounters(env));
        UNIT_ASSERT(!FindTableGroup(env));

        // The OLD follower tablet is still alive and reports again, still carrying its
        // own (by now stale) PARTITION identity — the straggler
        oldFollower.SetSimple(DB_UNIQUE_ROWS_TOTAL, 999);
        ReportCounters(env, {&oldFollower});

        UNIT_ASSERT(!PackRole(env, true /* follower */).Exists(Leaf(1000, 1)));
        UNIT_ASSERT_VALUES_EQUAL(env.FollowerReports.LiveCount(), 0);
        UNIT_ASSERT(!FindTableBucketCounters(env));
        UNIT_ASSERT(!FindTableGroup(env));
    }

    /**
     * Verify the eager eviction of the older generation (PR review Part 2): a table
     * recreated at the SAME path and the SAME level must not have to wait for the old
     * tablet to report again (and get rejected by `IsOlderThan`) before the bucket
     * reflects the new generation alone. Without this, the bucket would sum BOTH
     * generations' tablets — 5 + 7, not 7 — for as long as the old one stays quiet.
     */
    Y_UNIT_TEST(RecreatedTableAtTheSameLevelDropsOldContributions) {
        TEnv env(true /* detailedMetricsEnabled */);

        TFakeTablet oldTablet(1000, 0, LEVEL_TABLE, TABLE_ID, 1 /* schemaVersion */);
        oldTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        oldTablet.SendUpdate(env);
        ReportCounters(env, {&oldTablet});

        UNIT_ASSERT_VALUES_EQUAL(
            GetCounterValue(FindTableBucketCounters(env), "SUM", ALLOWED_EXECUTOR_COUNTER), 5u);
        UNIT_ASSERT_VALUES_EQUAL(
            PackRole(env, false /* follower */).Gauge(TPackedBucketId::Table(TABLE_PATH), ROW_COUNT), 5u);

        // The table is dropped and recreated at the SAME path and the SAME level: its
        // own (different) tablet reports and sends its own round of counters, without
        // the old one ever reporting again
        TFakeTablet newTablet(2000, 0, LEVEL_TABLE, RECREATED_TABLE_ID, 1 /* schemaVersion */);
        newTablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 7);
        newTablet.SendUpdate(env);
        ReportCounters(env, {&newTablet});

        // The bucket holds the NEW generation alone
        UNIT_ASSERT_VALUES_EQUAL(
            GetCounterValue(FindTableBucketCounters(env), "SUM", ALLOWED_EXECUTOR_COUNTER), 7u);
        UNIT_ASSERT_VALUES_EQUAL(
            PackRole(env, false /* follower */).Gauge(TPackedBucketId::Table(TABLE_PATH), ROW_COUNT), 7u);
    }

    /**
     * Verify the rename cleanup (PR review Part 3): once a tablet's identity event
     * moves it to a new path, the OLD path's leaf is retired right away, driven by
     * the identity event alone — not left to leak until the database is torn down,
     * and not waiting on a counters tick that will never come again at the old path.
     */
    Y_UNIT_TEST(RenameDropsTheStaleGroupOfTheOldPath) {
        TEnv env(true /* detailedMetricsEnabled */);

        const TString RENAMED_TABLE_PATH = "/Root/db/dir/renamed_table";
        const TString RENAMED_RELATIVE_TABLE_PATH = "dir/renamed_table";

        TFakeTablet tablet(1000, 0, LEVEL_PARTITION);
        tablet.SetSimple(DB_UNIQUE_ROWS_TOTAL, 5);
        tablet.SendUpdate(env);
        ReportCounters(env, {&tablet});

        UNIT_ASSERT(!FindTableGroup(env));
        UNIT_ASSERT(PackRole(env, false /* follower */).Exists(Leaf(1000, 0)));

        // The tablet reports a new identity at another path — an ESchemeOpMoveTable
        // rename, seen from here as the very same tablet now reporting a different
        // TablePath — and sends no counters at all afterwards
        env.Runtime.Send(IEventHandle::Create(env.GetAggregatorId(tablet.FollowerId), env.Edge,
            NActors::NewEvent<TEvTabletCounters::TEvTabletSetTableInfo>(
                tablet.TabletId, TENANT_PATH_ID, tablet.FollowerId, tablet.TableId,
                RENAMED_TABLE_PATH, tablet.SchemaVersion, tablet.MetricsLevel)));
        env.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

        UNIT_ASSERT(!FindTableGroup(env));

        auto rawGroup = FindRawGroup(env);
        auto databaseGroup = rawGroup ? rawGroup->FindSubgroup("database", DATABASE_PATH) : nullptr;
        UNIT_ASSERT(!databaseGroup || !databaseGroup->FindSubgroup("table", RENAMED_RELATIVE_TABLE_PATH));

        // The new path has no leaf yet: an identity event alone builds nothing, only a report does
        const auto& leaders = PackRole(env, false /* follower */);
        UNIT_ASSERT(!leaders.Exists(Leaf(1000, 0)));
        UNIT_ASSERT(!leaders.Exists(TPackedBucketId::Leaf(RENAMED_TABLE_PATH, 1000, 0)));
        UNIT_ASSERT_VALUES_EQUAL(leaders.LiveCount(), 0);
    }
}

}
