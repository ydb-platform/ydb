#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/kqp/compute_actor/kqp_scan_fetcher_actor.h>

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/accessor/positive_integer.h>
#include <ydb/library/testlib/helpers.h>

Y_UNIT_TEST_SUITE(TKqpScanFetcher) {

    Y_UNIT_TEST_TWIN(SuspendedScanWaitsForSpace, ResumeBeforeRegistration) {
        using namespace NKikimr;
        using namespace NKikimr::NKqp;
        using NScanPrivate::TEvScanExchange;
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);
        const auto compute = runtime.AllocateEdgeActor();
        const auto other = runtime.AllocateEdgeActor();
        NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta meta;
        auto& read = *meta.AddReads();
        read.SetShardId(1001001);
        read.AddKeyRanges();
        const auto fetcher = runtime.Register(CreateKqpScanFetcher({}, 0, {}, {compute, other}, meta, {},
            "/Root", {}, 42, {}, 0, {}, TShardsScanningPolicy(),
            MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), {}, TCPULimits(),
            /* useBatchPool */ false, /* createSuspended */ true));
        runtime.EnableScheduleForActor(fetcher, true);
        runtime.GrabEdgeEvent<TEvScanExchange::TEvRegisterFetcher>(compute);
        runtime.GrabEdgeEvent<TEvScanExchange::TEvRegisterFetcher>(other);
        if (!ResumeBeforeRegistration) {
            runtime.Send(fetcher, compute, new TEvScanExchange::TEvAckData(0));
            // Suspension may outlast the fetcher's registration timeout.
            UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(120)));
            UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvScanExchange::TEvTerminateFromFetcher>(compute, TDuration::Seconds(1)));
        }
        runtime.Send(fetcher, compute, new TEvScanExchange::TEvAckData(1024));
        const auto scan = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(1));
        UNIT_ASSERT(scan && dynamic_cast<TEvDataShard::TEvKqpScan*>(scan->Get()->Ev.get()));
        runtime.Send(fetcher, other, new TEvScanExchange::TEvAckData(0));
        runtime.Send(fetcher, other, new TEvScanExchange::TEvAckData(1024));
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(1)));
    }


    Y_UNIT_TEST_TWIN(SortedReadPolicySurvivesRetry, Reverse) {
        using namespace NKikimr;
        using namespace NKikimr::NKqp;
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);
        const auto compute = runtime.AllocateEdgeActor();
        NKikimrKqp::TKqpSnapshot snapshot;
        NYql::NDq::TComputeRuntimeSettings settings;
        settings.StatsMode = NYql::NDqProto::DQ_STATS_MODE_PROFILE;
        NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta meta;
        meta.MutableTable()->SetTableKind(static_cast<ui32>(ETableKind::Datashard));
        meta.SetRequireSortedRead(true);
        meta.SetOptionalSorting(static_cast<ui32>(Reverse ? NYql::ERequestSorting::DESC : NYql::ERequestSorting::ASC));
        auto& read = *meta.AddReads();
        read.SetShardId(1001001);
        read.AddKeyRanges();
        const auto fetcher = runtime.Register(CreateKqpScanFetcher({}, 0, snapshot, {compute}, meta, settings,
            "/Root", {}, 42, {}, 0, {}, TShardsScanningPolicy(),
            MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), {}, TCPULimits()));
        runtime.EnableScheduleForActor(fetcher, true);

        TString scanPolicy;
        for (ui32 attempt = 0; attempt < 3; ++attempt) {
            if (attempt) {
                runtime.Send(fetcher, pipeCache, new TEvPipeCache::TEvDeliveryProblem(1001001, false));
            }
            const auto event = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            const auto* scan = dynamic_cast<TEvDataShard::TEvKqpScan*>(event->Get()->Ev.get());
            UNIT_ASSERT(scan);
            UNIT_ASSERT(scan->Record.GetStatsMode() == NYql::NDqProto::DQ_STATS_MODE_NONE);
            UNIT_ASSERT(scan->Record.HasReverse());
            UNIT_ASSERT_VALUES_EQUAL(scan->Record.GetReverse(), Reverse);
            UNIT_ASSERT(!scan->Record.GetCSScanPolicy().empty());
            if (!attempt) {
                scanPolicy = scan->Record.GetCSScanPolicy();
            } else {
                UNIT_ASSERT_VALUES_EQUAL(scan->Record.GetCSScanPolicy(), scanPolicy);
            }
        }
    }

    Y_UNIT_TEST(SchemeCacheUsesDatabasePathNotSchedulerDatabaseId) {
        using namespace NKikimr;
        using namespace NKikimr::NKqp;
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);
        const auto schemeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        const auto compute = runtime.AllocateEdgeActor();
        NKikimrKqp::TKqpSnapshot snapshot;
        NYql::NDq::TComputeRuntimeSettings settings;
        NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta meta;
        auto& read = *meta.AddReads();
        read.SetShardId(1001001);
        read.AddKeyRanges();
        TShardsScanningPolicy policy(256, 1024, 3, false, 5, 20, 0);
        const auto fetcher = runtime.Register(CreateKqpScanFetcher({}, 0, snapshot, {compute}, meta, settings,
            "/Root/database-path", NScheduler::NHdrf::TFullPoolId{"scheduler-id", "pool"},
            42, {}, 0, {}, policy, MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), {}, TCPULimits()));
        runtime.EnableScheduleForActor(fetcher, true);
        runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        runtime.Send(fetcher, pipeCache, new TEvPipeCache::TEvDeliveryProblem(1001001, false));
        const auto resolve = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(schemeCache);
        UNIT_ASSERT_VALUES_EQUAL(resolve->Get()->Request->DatabaseName, "/Root/database-path");
    }

    Y_UNIT_TEST_TWIN(ColumnShardScanStatsAreBatchedForExecuter, Profile) {
        constexpr ui32 columnId = 7;
        constexpr ui32 stageId = 3;
        constexpr auto period = TDuration::Seconds(3);
        using namespace NKikimr;
        using namespace NKikimr::NKqp;
        using NScanPrivate::TEvScanExchange;

        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);
        const auto firstCompute = runtime.AllocateEdgeActor();
        const auto secondCompute = runtime.AllocateEdgeActor();
        const auto executer = runtime.AllocateEdgeActor();

        constexpr ui64 firstTablet = 1001001;
        constexpr ui64 secondTablet = 1001002;
        NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta meta;
        meta.MutableTable()->SetTableKind(static_cast<ui32>(ETableKind::Olap));
        for (const auto tabletId : {firstTablet, secondTablet}) {
            auto* read = meta.AddReads();
            read->SetShardId(tabletId);
            read->AddKeyRanges();
        }

        NYql::NDq::TComputeRuntimeSettings settings;
        settings.StatsMode = Profile ? NYql::NDqProto::DQ_STATS_MODE_PROFILE : NYql::NDqProto::DQ_STATS_MODE_BASIC;
        settings.ReportStatsSettings = NYql::NDq::TReportStatsSettings{TDuration::MilliSeconds(200), period};
        auto* actor = CreateKqpScanFetcher(executer, stageId, NKikimrKqp::TKqpSnapshot(), {firstCompute, secondCompute}, meta,
                                           settings, "/Root", {}, 42, {}, 0, {}, TShardsScanningPolicy(),
                                           MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), {}, TCPULimits());
        const auto fetcher = runtime.Register(actor);
        runtime.EnableScheduleForActor(fetcher, true);
        runtime.GrabEdgeEvent<TEvScanExchange::TEvRegisterFetcher>(firstCompute);
        runtime.GrabEdgeEvent<TEvScanExchange::TEvRegisterFetcher>(secondCompute);
        runtime.Send(fetcher, firstCompute, new TEvScanExchange::TEvAckData(1024));
        runtime.Send(fetcher, secondCompute, new TEvScanExchange::TEvAckData(1024));

        const TSet<NActors::TActorId> computes{firstCompute, secondCompute};
        const auto checkDelta = [&](ui64 expectedBytes, ui64 expectedCount, TDuration timeout) {
            const auto report = runtime.GrabEdgeEvent<TEvKqp::TEvSendCsScanStats>(executer, timeout);
            UNIT_ASSERT(report);
            UNIT_ASSERT_VALUES_EQUAL(report->Sender, fetcher);
            UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetStageId(), stageId);
            const auto& stats = report->Get()->Record.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.MetastepsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetMetasteps(0).StepsSize(), 1);
            const auto& step = stats.GetMetasteps(0).GetSteps(0);
            UNIT_ASSERT_VALUES_EQUAL(step.GetName(), "FETCHING_COLUMNS");
            UNIT_ASSERT_VALUES_EQUAL(step.GetFetchColumns().ReadBytesPerColumnSize(), 1);
            const auto& column = step.GetFetchColumns().GetReadBytesPerColumn(0);
            UNIT_ASSERT_VALUES_EQUAL(column.GetColumnId(), columnId);
            UNIT_ASSERT_VALUES_EQUAL(column.GetReadBytes().GetSum(), expectedBytes);
            UNIT_ASSERT_VALUES_EQUAL(column.GetReadBytes().GetCount(), expectedCount);
        };
        TSet<ui64> tablets;
        for (size_t i = 0; i < 2; ++i) {
            const auto request = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
            const auto* scan = dynamic_cast<TEvDataShard::TEvKqpScan*>(request->Get()->Ev.get());
            UNIT_ASSERT(scan);
            UNIT_ASSERT(scan->Record.GetStatsMode() == settings.StatsMode);
            auto scanActor = runtime.AllocateEdgeActor();
            const auto tabletId = request->Get()->TabletId;
            auto scanId = scan->Record.GetScanId();
            auto generation = scan->Record.GetGeneration();
            const auto startScan = [&] {
                runtime.Send(fetcher, scanActor, new TEvKqpCompute::TEvScanInitActor(scanId, scanActor, generation, tabletId, true));
                UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanDataAck>(scanActor, TDuration::Seconds(5)));
            };
            const auto makeDelta = [&](ui64 readBytes) {
                auto data = std::make_unique<TEvKqpCompute::TEvScanData>(scanId, generation);
                auto* metastep = data->CsScanStats.emplace().AddMetasteps();
                metastep->SetKind(NColumnShard::FETCH_PROJECTION_COLUMNS);
                auto* step = metastep->AddSteps();
                step->SetName("FETCHING_COLUMNS");
                auto* column = step->MutableFetchColumns()->AddReadBytesPerColumn();
                column->SetColumnId(columnId);
                SetSingleMeasurement(*column->MutableReadBytes(), readBytes);
                return data;
            };
            startScan();
            ui32 row = 0;
            const auto started = runtime.GetCurrentTime();
            for (const ui64 readBytes : {tabletId, ui64{1}}) {
                auto data = makeDelta(readBytes);
                data->Rows.emplace_back();
                data->LastCursorProto.SetTabletId(tabletId);
                auto* cursor = data->LastCursorProto.MutableColumnShardSimple();
                cursor->SetSourceIdx(1);
                cursor->SetStartRecordIndex(++row);
                runtime.Send(fetcher, scanActor, data.release());

                const auto pack = runtime.GrabEdgeEvent<TEvScanExchange::TEvSendData>(computes, TDuration::Seconds(5));
                UNIT_ASSERT(pack);
                runtime.Send(fetcher, pack->Recipient, new TEvScanExchange::TEvAckData(1024));
                UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanDataAck>(scanActor, TDuration::Seconds(5)));
                if (Profile && i == 0 && row == 2) {
                    checkDelta(tabletId + 1, 2, period + TDuration::Seconds(1));
                    UNIT_ASSERT_VALUES_EQUAL(runtime.GetCurrentTime() - started, period);
                    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanPing>(scanActor, TDuration::Seconds(31)));
                    UNIT_ASSERT_VALUES_EQUAL(runtime.GetCurrentTime() - started, TDuration::Seconds(30));
                }
                if (Profile && i == 1 && row == 1) {
                    // This interval includes the first tablet's last delta.
                    checkDelta(5 + tabletId, 2, period + TDuration::Seconds(1));
                }
                if (i == 1) {
                    runtime.Send(fetcher, pipeCache, new TEvPipeCache::TEvDeliveryProblem(tabletId, false));
                    const auto retry = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache, TDuration::Seconds(5));
                    UNIT_ASSERT(retry);
                    const auto* restarted = dynamic_cast<TEvDataShard::TEvKqpScan*>(retry->Get()->Ev.get());
                    UNIT_ASSERT(restarted);
                    UNIT_ASSERT_VALUES_EQUAL(retry->Get()->TabletId, tabletId);
                    UNIT_ASSERT_VALUES_EQUAL(restarted->Record.GetScanCursor().GetColumnShardSimple().GetStartRecordIndex(), row);
                    UNIT_ASSERT(restarted->Record.GetGeneration() > generation);
                    auto late = makeDelta(100);
                    late->Finished = true;
                    runtime.Send(fetcher, scanActor, late.release());
                    scanActor = runtime.AllocateEdgeActor();
                    scanId = restarted->Record.GetScanId();
                    generation = restarted->Record.GetGeneration();
                    startScan();
                }
            }
            auto finished = i == 0 ? makeDelta(5) : std::make_unique<TEvKqpCompute::TEvScanData>(scanId, generation);
            finished->Finished = true;
            runtime.Send(fetcher, scanActor, finished.release());

            const auto finalPack = runtime.GrabEdgeEvent<TEvScanExchange::TEvSendData>(computes, TDuration::Seconds(5));
            UNIT_ASSERT(finalPack);
            runtime.Send(fetcher, finalPack->Recipient, new TEvScanExchange::TEvAckData(1024));
            tablets.insert(tabletId);
        }

        if (Profile) {
            // Finish flushes the remaining delta before the next timer.
            checkDelta(1, 1, TDuration::Seconds(1));
        }
        runtime.GrabEdgeEvent<TEvScanExchange::TEvFetcherFinished>(firstCompute);
        runtime.GrabEdgeEvent<TEvScanExchange::TEvFetcherFinished>(secondCompute);
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvKqp::TEvSendCsScanStats>(executer, period));
        UNIT_ASSERT_VALUES_EQUAL(tablets, (TSet<ui64>{firstTablet, secondTablet}));
    }

    Y_UNIT_TEST_TWIN(ScanDelayedRetry, Managed) {

        constexpr ui64 TABLET_ID = 1001001;

        NActors::TTestActorRuntime runtime;
        runtime.Initialize(NKikimr::TAppPrepare().Unwrap());

        auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(NKikimr::MakePipePerNodeCacheID(false), pipeCache);
        auto scan = runtime.AllocateEdgeActor();
        auto compute = runtime.AllocateEdgeActor();

        NKikimrKqp::TKqpSnapshot snapshot;
        NYql::NDq::TComputeRuntimeSettings settings;
        NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta meta;
        auto& read = *meta.AddReads();
        read.SetShardId(TABLET_ID);
        read.AddKeyRanges();
        NKikimr::NKqp::TShardsScanningPolicy shardsScanningPolicy;
        NWilson::TTraceId traceId(0);
        NKikimr::NKqp::TCPULimits cpuLimits;
        NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        using namespace NKikimr::NKqp;
        std::optional<NScheduler::NHdrf::TFullPoolId> schedulerPool;
        if (Managed) {
            schedulerPool = NScheduler::NHdrf::TFullPoolId{"actual-database-id", "actual-pool"};
        }
        const auto checkCredentials = [&](const auto& record) {
            UNIT_ASSERT(record.HasTxId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), 0);
            UNIT_ASSERT_VALUES_EQUAL(record.HasDatabaseId(), Managed);
            UNIT_ASSERT_VALUES_EQUAL(record.HasPoolId(), Managed);
            if (Managed) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetDatabaseId(), "actual-database-id");
                UNIT_ASSERT_VALUES_EQUAL(record.GetPoolId(), "actual-pool");
            }
        };
        auto scanFetcher = runtime.Register(CreateKqpScanFetcher({}, 0, snapshot, {compute}, meta, settings, "/Root", schedulerPool,
                                                                 0, TMaybe<ui64>(), 0, TMaybe<NKikimrDataEvents::ELockMode>(), shardsScanningPolicy,
                                                                 MakeIntrusive<NKikimr::NKqp::TKqpCounters>(counters), 0, cpuLimits));
        runtime.EnableScheduleForActor(scanFetcher, true);

        NKikimr::TPositiveIncreasingControlInteger controlGeneration;
        // 1. Simulate fail
        {
            auto event = runtime.GrabEdgeEvent<NKikimr::TEvPipeCache::TEvForward>(TSet<NActors::TActorId>{pipeCache});
            NKikimr::TEvDataShard::TEvKqpScan* evScan = dynamic_cast<NKikimr::TEvDataShard::TEvKqpScan*>(event->Get()->Ev.get());
            controlGeneration = NKikimr::TPositiveIncreasingControlInteger(evScan->Record.GetGeneration());
            checkCredentials(evScan->Record);
        }
        runtime.Send(scanFetcher, pipeCache, new NKikimr::TEvPipeCache::TEvDeliveryProblem(TABLET_ID, false));

        // 2. First fail is retried instantly, so fail again
        {
            auto event = runtime.GrabEdgeEvent<NKikimr::TEvPipeCache::TEvForward>(TSet<NActors::TActorId>{pipeCache});
            NKikimr::TEvDataShard::TEvKqpScan* evScan = dynamic_cast<NKikimr::TEvDataShard::TEvKqpScan*>(event->Get()->Ev.get());
            controlGeneration = NKikimr::TPositiveIncreasingControlInteger(evScan->Record.GetGeneration());
            checkCredentials(evScan->Record);
        }
        runtime.Send(scanFetcher, pipeCache, new NKikimr::TEvPipeCache::TEvDeliveryProblem(TABLET_ID, false));

        // 3. Now we have 250ms until next retry, send late reply
        runtime.Send(scanFetcher, scan, new NKikimr::NKqp::TEvKqpCompute::TEvScanInitActor(0, scan, 2, TABLET_ID, true));

        // 4. Check for Fetcher failure
        {
            auto event = runtime.GrabEdgeEvent<NKikimr::NKqp::NScanPrivate::TEvScanExchange::TEvTerminateFromFetcher>(TSet<NActors::TActorId>{compute}, TDuration::Seconds(1));
            UNIT_ASSERT_C(!event, "Unexpected TEvTerminateFromFetcher");
        }

        // 5. Yet another retry
        {
            auto event = runtime.GrabEdgeEvent<NKikimr::TEvPipeCache::TEvForward>(TSet<NActors::TActorId>{pipeCache});
            NKikimr::TEvDataShard::TEvKqpScan* evScan = dynamic_cast<NKikimr::TEvDataShard::TEvKqpScan*>(event->Get()->Ev.get());
            controlGeneration = NKikimr::TPositiveIncreasingControlInteger(evScan->Record.GetGeneration());
            checkCredentials(evScan->Record);
        }
        runtime.Send(scanFetcher, scan, new NKikimr::NKqp::TEvKqpCompute::TEvScanInitActor(0, scan, 3, TABLET_ID, true));
        {
            auto event = runtime.GrabEdgeEvent<NKikimr::NKqp::TEvKqpCompute::TEvScanDataAck>(TSet<NActors::TActorId>{scan});
            Y_UNUSED(event);
        }
    }
}
