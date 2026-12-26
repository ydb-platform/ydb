#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/common/portion.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/tiling_pp/tiling.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

#include <random>

namespace NKikimr::NOlap::NStorageOptimizer::NTiling {

namespace {

struct TTestPortion {
    using TPtr = std::shared_ptr<TTestPortion>;
    using TConstPtr = std::shared_ptr<const TTestPortion>;
    using TKey = ui64;
    using TKeyRef = ui64;

    ui64 PortionId;
    ui64 Start;
    ui64 Finish;
    ui64 BlobBytes;
    ui64 RawBytes;
    ui32 RecordsCount;
    NPortion::EProduced Produced;
    ui32 CompactionLevel;

    TTestPortion(const ui64 portionId, const ui64 start, const ui64 finish, const ui64 blobBytes, const ui32 recordsCount = 1,
        const NPortion::EProduced produced = NPortion::INSERTED, const ui32 compactionLevel = 0)
        : PortionId(portionId)
        , Start(start)
        , Finish(finish)
        , BlobBytes(blobBytes)
        , RawBytes(blobBytes)
        , RecordsCount(recordsCount)
        , Produced(produced)
        , CompactionLevel(compactionLevel)
    {
    }

    ui64 IndexKeyStart() const {
        return Start;
    }

    ui64 IndexKeyEnd() const {
        return Finish;
    }

    ui64 IndexKeyStartRef() const {
        return Start;
    }

    ui64 IndexKeyEndRef() const {
        return Finish;
    }

    ui64 GetPortionId() const {
        return PortionId;
    }

    ui32 GetRecordsCount() const {
        return RecordsCount;
    }

    ui64 GetTotalBlobBytes() const {
        return BlobBytes;
    }

    ui64 GetTotalRawBytes() const {
        return RawBytes;
    }

    NPortion::EProduced GetProduced() const {
        return Produced;
    }

    ui32 GetCompactionLevel() const {
        return CompactionLevel;
    }

    void AddRuntimeFeature(const TPortionInfo::ERuntimeFeature /*feature*/) {};
};

using TTestAccumulator = Accumulator<TTestPortion>;
using TTestLastLevel = LastLevel<TTestPortion>;
using TTestMiddleLevel = MiddleLevel<TTestPortion>;
using TTestTiling = Tiling<TTestPortion>;

TTestPortion::TPtr MakePortion(const ui64 id, const ui64 start, const ui64 finish, const ui64 blobBytes) {
    return std::make_shared<TTestPortion>(id, start, finish, blobBytes);
}

const auto& NeverLocked() {
    static const auto fn = [](TTestPortion::TConstPtr) {
        return false;
    };
    return fn;
}

std::shared_ptr<IOptimizerPlannerConstructor> MakeTilingPlusPlusConstructor() {
    auto ctor = IOptimizerPlannerConstructor::BuildDefault("tiling++");
    UNIT_ASSERT(ctor);
    return ctor;
}

// Building a planner touches AppDataVerified() (via the base ctor's GetBadPortionsLimit()), so it must
// run inside an initialized actor context. Mirrors ut_lcbuckets_skip_level.cpp.
enum EEvTilingTest {
    EvExecuteTilingTest = 1,
    EvTilingTestExecuted,
};

struct TEvExecuteTilingTest: NActors::TEventLocal<TEvExecuteTilingTest, EvExecuteTilingTest> {
    std::function<void()> Action;
};

struct TEvTilingTestExecuted: NActors::TEventLocal<TEvTilingTestExecuted, EvTilingTestExecuted> {};

class TTilingTestExecutor: public NActors::TActor<TTilingTestExecutor> {
private:
    const NActors::TActorId ReplyTo;

    void Handle(TEvExecuteTilingTest::TPtr ev) {
        ev->Get()->Action();
        Send(ReplyTo, NActors::NewEvent<TEvTilingTestExecuted>());
        PassAway();
    }

public:
    explicit TTilingTestExecutor(const NActors::TActorId replyTo)
        : TActor(&TThis::StateWork)
        , ReplyTo(replyTo)
    {
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExecuteTilingTest, Handle);
            cFunc(NActors::TEvents::TSystem::Poison, PassAway);
        }
    }
};

void RunInActorContext(const std::function<void()>& action) {
    NActors::TTestActorRuntime runtime;
    runtime.Initialize(TAppPrepare().Unwrap());

    const NActors::TActorId edge = runtime.AllocateEdgeActor();
    const NActors::TActorId executor = runtime.Register(new TTilingTestExecutor(edge));

    auto* request = NActors::NewEvent<TEvExecuteTilingTest>();
    request->Action = action;
    runtime.Send(IEventHandle::Create(executor, edge, request));

    TAutoPtr<IEventHandle> handle;
    runtime.GrabEdgeEventRethrow<TEvTilingTestExecuted>(handle);
}

std::shared_ptr<IOptimizerPlanner> BuildPlannerFromJson(const TString& className, const NJson::TJsonValue& json) {
    auto ctor = IOptimizerPlannerConstructor::BuildDefault(className);
    UNIT_ASSERT(ctor);
    const auto deserialize = ctor->DeserializeFromJson(json);
    UNIT_ASSERT_C(deserialize.IsSuccess(), deserialize.GetErrorMessage());

    const TInternalPathId pathId = TInternalPathId::FromRawValue(1);
    const auto pkSchema = arrow::schema({ arrow::field("pk", arrow::uint64()) });
    IOptimizerPlannerConstructor::TBuildContext ctx(pathId, TTestStoragesManager::GetInstance(), pkSchema);

    const auto plannerConclusion = ctor->BuildPlanner(ctx);
    UNIT_ASSERT_C(plannerConclusion.IsSuccess(), plannerConclusion.GetErrorMessage());
    return plannerConclusion.GetResult();
}

ui64 BuildPlannerAndGetNodePortionsCountLimit(const TString& className, const NJson::TJsonValue& json) {
    ui64 limit = 0;
    RunInActorContext([&] {
        limit = BuildPlannerFromJson(className, json)->GetNodePortionsCountLimit();
    });
    return limit;
}

}   // namespace

Y_UNIT_TEST_SUITE(TilingCounterUnits) {
    Y_UNIT_TEST(CurrentMaxOverloadTracksLiveClients) {
        auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NColumnShard::TCommonCountersOwner owner("TilingCounterUnits", root);
        TPortionCategoryCounterAgents agents(owner, "test");
        const auto group = root->GetSubgroup("module_id", "TilingCounterUnits")->GetSubgroup("category", "test");

        auto low = std::make_shared<TPortionCategoryCounters>(agents);
        const auto assertMaxOverload = [&](const ui64 expected) {
            UNIT_ASSERT_VALUES_EQUAL(low->GetMaxOverloadLevel(), expected);
            const auto maxOverload = group->FindCounter("Value/Overload/Max");
            UNIT_ASSERT(maxOverload);
            UNIT_ASSERT_VALUES_EQUAL(maxOverload->Val(), expected);
        };
        low->SetOverload(3);
        // Registered by the first GetMaxOverloadLevel
        UNIT_ASSERT(!group->FindCounter("Value/Overload/Max"));
        assertMaxOverload(3);

        {
            auto high = std::make_shared<TPortionCategoryCounters>(agents);
            high->SetOverload(7);
            assertMaxOverload(7);

            low->SetOverload(17);
            assertMaxOverload(10);

            low->SetOverload(4);
            assertMaxOverload(7);
        }

        assertMaxOverload(4);

        low->SetOverload(0);
        assertMaxOverload(0);
    }
}

Y_UNIT_TEST_SUITE(TilingCoreUnits) {
    Y_UNIT_TEST(AccumulatorReturnsSimpleCompactionTask) {
        TAccumulatorSettings settings;
        settings.Trigger.Bytes = 100;
        settings.Trigger.Portions = 100;
        settings.Compaction.Bytes = 150;
        settings.Compaction.Portions = 10;
        settings.OverloadPortions = 1000;

        TCounters counters;
        TTestAccumulator accumulator(settings, counters);
        const auto p1 = MakePortion(1, 10, 20, 60);
        const auto p2 = MakePortion(2, 30, 40, 60);
        const auto p3 = MakePortion(3, 50, 60, 60);

        accumulator.AddPortion(p1);
        accumulator.AddPortion(p2);
        accumulator.AddPortion(p3);

        const auto nextTask = accumulator.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(nextTask);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions[0]->GetPortionId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions[1]->GetPortionId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions[2]->GetPortionId(), 3);
    }

    Y_UNIT_TEST(MiddleLevelReturnsMaxIntersectionRange) {
        TMiddleLevelSettings settings;
        settings.TriggerHeight = 2;
        settings.OverloadHeight = 4;

        TCounters counters;
        TTestMiddleLevel middle(settings, 2, counters);
        middle.RegisterRoutingWidth(1, 1);
        middle.AddPortion(MakePortion(1, 0, 10, 1000));
        middle.RegisterRoutingWidth(2, 1);
        middle.AddPortion(MakePortion(2, 5, 15, 1000));
        middle.RegisterRoutingWidth(3, 1);
        middle.AddPortion(MakePortion(3, 7, 12, 1000));
        middle.RegisterRoutingWidth(4, 1);
        middle.AddPortion(MakePortion(4, 20, 30, 1000));

        const auto task = middle.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);

        TVector<ui64> ids;
        for (const auto& p : task->Portions) {
            ids.push_back(p->GetPortionId());
        }
        Sort(ids.begin(), ids.end());
        UNIT_ASSERT_VALUES_EQUAL(ids.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ids[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(ids[1], 2);
        UNIT_ASSERT_VALUES_EQUAL(ids[2], 3);
    }

    Y_UNIT_TEST(LastLevelReturnsCandidateWithIntersectedStablePortions) {
        TLastLevelSettings settings;
        settings.Compaction.Bytes = 1000;
        settings.Compaction.Portions = 10;
        settings.CandidatePortionsOverload = 3;

        TCounters counters;
        TTestLastLevel lastLevel(settings, counters);
        lastLevel.AddPortion(MakePortion(1, 0, 10, 100));
        lastLevel.AddPortion(MakePortion(2, 20, 30, 100));
        lastLevel.AddPortion(MakePortion(3, 5, 25, 100));

        const auto task = lastLevel.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions[0]->GetPortionId(), 3);

        TVector<ui64> ids;
        for (const auto& p : task->Portions) {
            ids.push_back(p->GetPortionId());
        }
        Sort(ids.begin(), ids.end());
        UNIT_ASSERT_VALUES_EQUAL(ids.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ids[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(ids[1], 2);
        UNIT_ASSERT_VALUES_EQUAL(ids[2], 3);
    }

    Y_UNIT_TEST(LastLevelMeasuresOverlaps) {
        TCounters counters;
        TTestLastLevel lastLevel(TLastLevelSettings{}, counters);
        lastLevel.AddPortion(MakePortion(1, 0, 10, 100));
        lastLevel.AddPortion(MakePortion(2, 20, 30, 100));

        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(3, 31, 40, 100)), 0);
        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(4, 30, 40, 100)), 1);
        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(5, 25, 40, 100)), 1);
        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(6, 5, 25, 100)), 2);
    }

    Y_UNIT_TEST(LastLevelSettlesPortionInGap) {
        TCounters counters;
        TTestLastLevel lastLevel(TLastLevelSettings{}, counters);
        lastLevel.AddPortion(MakePortion(1, 0, 10, 100));
        lastLevel.AddPortion(MakePortion(2, 20, 30, 100));
        lastLevel.AddPortion(MakePortion(3, 12, 15, 100));

        TVector<ui64> ids;
        for (const auto& p : lastLevel.Portions) {
            ids.push_back(p->GetPortionId());
        }
        UNIT_ASSERT_VALUES_EQUAL(ids, TVector<ui64>({ 1, 3, 2 }));
        UNIT_ASSERT(lastLevel.Candidates.empty());
    }

    Y_UNIT_TEST(LastLevelMeasuresPortionBelowAll) {
        TCounters counters;
        TTestLastLevel lastLevel(TLastLevelSettings{}, counters);
        lastLevel.AddPortion(MakePortion(1, 20, 30, 100));
        lastLevel.AddPortion(MakePortion(2, 40, 50, 100));

        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(3, 0, 19, 100)), 0);
        UNIT_ASSERT_VALUES_EQUAL(lastLevel.Measure(MakePortion(4, 0, 20, 100)), 1);
    }

    Y_UNIT_TEST(TilingReturnsAccumulatorTask) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorSettings.Trigger.Bytes = 100;
        settings.AccumulatorSettings.Trigger.Portions = 100;
        settings.AccumulatorSettings.Compaction.Bytes = 150;
        settings.AccumulatorSettings.Compaction.Portions = 10;

        TCounters counters;
        TTestTiling tiling(settings, counters);
        tiling.AddPortion(MakePortion(1, 0, 1, 60));
        tiling.AddPortion(MakePortion(2, 2, 3, 60));
        tiling.AddPortion(MakePortion(3, 4, 5, 60));

        const auto nextTask = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(nextTask);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->TargetLevel, 0);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions.size(), 3);
    }

    Y_UNIT_TEST(TilingChoosesAccumulatorMiddleAndLastLevelsIndependently) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.K = 10;
        settings.MiddleLevelCount = TILING_LAYERS_COUNT;
        settings.AccumulatorSettings.Trigger.Bytes = 100;
        settings.AccumulatorSettings.Trigger.Portions = 100;
        settings.AccumulatorSettings.Compaction.Bytes = 150;
        settings.AccumulatorSettings.Compaction.Portions = 10;
        settings.AccumulatorSettings.OverloadPortions = 1000;
        settings.LastLevelSettings.Compaction.Bytes = 10000;
        settings.LastLevelSettings.Compaction.Portions = 10;
        settings.LastLevelSettings.CandidatePortionsOverload = 100;
        settings.MiddleLevelSettings.TriggerHeight = 2;
        settings.MiddleLevelSettings.OverloadHeight = 4;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        tiling.AddPortion(MakePortion(1, 0, 1, 60));
        tiling.AddPortion(MakePortion(2, 2, 3, 60));
        tiling.AddPortion(MakePortion(3, 4, 5, 60));

        auto task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);
        {
            TVector<ui64> ids;
            for (const auto& p : task->Portions) {
                ids.push_back(p->GetPortionId());
            }
            Sort(ids.begin(), ids.end());
            UNIT_ASSERT_VALUES_EQUAL(ids[0], 1);
            UNIT_ASSERT_VALUES_EQUAL(ids[1], 2);
            UNIT_ASSERT_VALUES_EQUAL(ids[2], 3);
        }

        tiling.RemovePortion(MakePortion(1, 0, 1, 60));
        tiling.RemovePortion(MakePortion(2, 2, 3, 60));
        tiling.RemovePortion(MakePortion(3, 4, 5, 60));

        tiling.AddPortion(MakePortion(10, 0, 1000, 1000));
        tiling.AddPortion(MakePortion(11, 100, 1100, 1000));
        tiling.AddPortion(MakePortion(12, 200, 1200, 1000));

        task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 2);
        {
            TVector<ui64> ids;
            for (const auto& p : task->Portions) {
                ids.push_back(p->GetPortionId());
            }
            Sort(ids.begin(), ids.end());
            UNIT_ASSERT_VALUES_EQUAL(ids.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(ids[0], 10);
            UNIT_ASSERT_VALUES_EQUAL(ids[1], 11);
        }

        tiling.RemovePortion(MakePortion(10, 0, 1000, 1000));
        tiling.RemovePortion(MakePortion(11, 100, 1100, 1000));
        tiling.RemovePortion(MakePortion(12, 200, 1200, 1000));

        tiling.AddPortion(MakePortion(20, 0, 9, 1000));
        tiling.AddPortion(MakePortion(21, 20, 29, 1000));
        tiling.AddPortion(MakePortion(22, 5, 25, 1000));

        task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);
        {
            TVector<ui64> ids;
            for (const auto& p : task->Portions) {
                ids.push_back(p->GetPortionId());
            }
            Sort(ids.begin(), ids.end());
            UNIT_ASSERT_VALUES_EQUAL(ids[0], 20);
            UNIT_ASSERT_VALUES_EQUAL(ids[1], 21);
            UNIT_ASSERT_VALUES_EQUAL(ids[2], 22);
        }
    }

    Y_UNIT_TEST(TilingInitialLoadKeepsThinPortionsOnLastLevelAfterShuffle) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.K = 2;
        settings.MiddleLevelCount = TILING_LAYERS_COUNT;
        settings.AccumulatorSettings.Trigger.Bytes = 1'000'000;
        settings.AccumulatorSettings.Trigger.Portions = 1'000'000;
        settings.AccumulatorSettings.Compaction.Bytes = 1'000'000;
        settings.AccumulatorSettings.Compaction.Portions = 1'000'000;
        settings.AccumulatorSettings.OverloadPortions = 1'000'000;
        settings.LastLevelSettings.Compaction.Bytes = 1'000'000;
        settings.LastLevelSettings.Compaction.Portions = 1'000'000;
        settings.LastLevelSettings.CandidatePortionsOverload = 1'000'000;
        settings.MiddleLevelSettings.TriggerHeight = 1'000'000;
        settings.MiddleLevelSettings.OverloadHeight = 1'000'000;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        TVector<TTestPortion::TPtr> portions;
        portions.reserve(122);

        ui64 nextId = 1000;
        for (ui64 i = 0; i < 100; ++i) {
            const ui64 start = i * 20;
            portions.emplace_back(MakePortion(nextId++, start, start + 9, 1000));
        }

        for (ui64 i = 0; i < 20; ++i) {
            const ui64 startThinIndex = i * 5;
            const ui64 start = startThinIndex * 20;
            const ui64 finish = start + 5 * 20 + 9;
            portions.emplace_back(MakePortion(nextId++, start, finish, 1000));
        }

        portions.emplace_back(MakePortion(nextId++, 10'000, 10'009, 50));
        portions.emplace_back(MakePortion(nextId++, 10'020, 10'029, 70));

        std::mt19937_64 rng(42);
        std::shuffle(portions.begin(), portions.end(), rng);

        tiling.AddLoadedPortions(portions);

        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 100);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.WidthByPortionId.size(), 100);
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 2);

        ui64 widePortionsOutsideLastLevel = 0;
        ui64 accumulatorPortions = 0;
        for (const auto& [portionId, placement] : tiling.InternalLevel) {
            if (placement.Level == 0) {
                ++accumulatorPortions;
            } else if (placement.Level != 1) {
                ++widePortionsOutsideLastLevel;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(accumulatorPortions, 2);
        UNIT_ASSERT_VALUES_EQUAL(widePortionsOutsideLastLevel, 20);
    }

    Y_UNIT_TEST(LoadedBatchSettlesNarrowPortionsFirst) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.K = 2;
        settings.MiddleLevelCount = TILING_LAYERS_COUNT;
        TCounters counters;
        TTestTiling tiling(settings, counters);

        tiling.AddLoadedPortions({ MakePortion(1, 0, 100, 1000), MakePortion(2, 60, 69, 1000), MakePortion(3, 40, 49, 1000),
            MakePortion(4, 20, 29, 1000), MakePortion(5, 0, 9, 1000) });

        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 3);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 4);
    }

    Y_UNIT_TEST(LoadedBatchIsMeasuredAgainstEarlierOnes) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.K = 2;
        settings.MiddleLevelCount = TILING_LAYERS_COUNT;
        TCounters counters;
        TTestTiling tiling(settings, counters);
        tiling.AddLoadedPortions(
            { MakePortion(1, 0, 9, 1000), MakePortion(2, 20, 29, 1000), MakePortion(3, 40, 49, 1000), MakePortion(4, 60, 69, 1000) });

        tiling.AddLoadedPortions({ MakePortion(5, 0, 100, 1000) });

        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(5).Level, 3);
    }

    Y_UNIT_TEST(LoadedBatchIgnoresEvictedPortions) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        TCounters counters;
        TTestTiling tiling(settings, counters);

        tiling.AddLoadedPortions(
            { std::make_shared<TTestPortion>(1, 0, 10, 1000, 1, NPortion::EVICTED), MakePortion(2, 5, 20, 1000), MakePortion(3, 15, 30, 1000) });

        UNIT_ASSERT(tiling.LastLevel.PortionIds.contains(2));
    }

    Y_UNIT_TEST(ModifyPortionsAddsOneByOne) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.K = 2;
        settings.MiddleLevelCount = TILING_LAYERS_COUNT;
        TCounters counters;
        TTestTiling tiling(settings, counters);

        tiling.ModifyPortions({ MakePortion(1, 0, 100, 1000), MakePortion(2, 0, 9, 1000), MakePortion(3, 20, 29, 1000),
                                  MakePortion(4, 40, 49, 1000), MakePortion(5, 60, 69, 1000) },
            {});

        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 1);
    }

    Y_UNIT_TEST(TilingAgingPromotesPortionDownLevelByLevel) {
        TTestTiling::TilingSettings settings;
        // Disable accumulator routing entirely (no portion has < 0 bytes).
        settings.AccumulatorPortionSizeLimit = 0;
        settings.K = 2;
        settings.MiddleLevelCount = 5;   // allowed middle levels: 2, 3, 4
        settings.AccumulatorSettings.Trigger.Bytes = 1'000'000;
        settings.AccumulatorSettings.Trigger.Portions = 1'000'000;
        settings.AccumulatorSettings.Compaction.Bytes = 1'000'000;
        settings.AccumulatorSettings.Compaction.Portions = 1'000'000;
        settings.AccumulatorSettings.OverloadPortions = 1'000'000;
        settings.LastLevelSettings.Compaction.Bytes = 1'000'000;
        settings.LastLevelSettings.Compaction.Portions = 1'000'000;
        settings.LastLevelSettings.CandidatePortionsOverload = 1'000'000;
        settings.MiddleLevelSettings.TriggerHeight = 1'000'000;
        settings.MiddleLevelSettings.OverloadHeight = 1'000'000;
        settings.AgingSettings.Enabled = true;
        settings.AgingSettings.PromoteTime = TDuration::Seconds(60);
        settings.AgingSettings.MaxPortionPromotion = 100;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // 4 non-overlapping baseline portions land on LastLevel.Portions (measure=0).
        tiling.AddPortion(MakePortion(1, 0, 9, 1000));
        tiling.AddPortion(MakePortion(2, 100, 109, 1000));
        tiling.AddPortion(MakePortion(3, 200, 209, 1000));
        tiling.AddPortion(MakePortion(4, 300, 309, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Candidates.size(), 0);

        // Keep one last-level compaction candidate pending so the useful metric stays non-zero-level and
        // the planner remains REGULAR. Without it the planner goes BORED (no work to do) and promotes
        // portions ignoring their timers, which would break the "no movement before timer" checks below.
        // It overlaps a single baseline (measure 1) and is removed before the removal-cleanup section.
        tiling.AddPortion(MakePortion(200, 0, 9, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(200).Level, 1);
        UNIT_ASSERT(tiling.LastLevel.CandidateIds.contains(200));

        // Wide portion overlaps all 4 baselines → measure=4.
        // With K=2: 1*2<=4 → L2, 2*2<=4 → L3, 4*2<=4? no. So measuredLevel=3.
        tiling.AddPortion(MakePortion(100, 0, 309, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(3).PortionById.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(3).WidthByPortionId.at(100), 4);
        UNIT_ASSERT(!tiling.MiddleLevels.at(2).PortionById.contains(100));
        UNIT_ASSERT(!tiling.MiddleLevels.at(4).PortionById.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 3);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Width, 4);
        UNIT_ASSERT(tiling.InsertTimeByPortionId.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.PortionsByTime.size(), 1);

        const TInstant insertTime = tiling.InsertTimeByPortionId.at(100);

        // Tick before expiry: nothing happens.
        tiling.PromoteExpiredPortions(insertTime + TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(3).PortionById.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 3);

        // Tick after expiry: demote L3 → L2 with fresh timer.
        const TInstant tick1 = insertTime + TDuration::Seconds(120);
        tiling.PromoteExpiredPortions(tick1);
        UNIT_ASSERT(!tiling.MiddleLevels.at(3).PortionById.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(3).WidthByPortionId.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(2).PortionById.size(), 1);
        // Forced aging placement does not recalculate the natural-routing width.
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(2).WidthByPortionId.at(100), 0);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 2);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Width, 0);
        UNIT_ASSERT(tiling.InsertTimeByPortionId.contains(100));
        UNIT_ASSERT(tiling.InsertTimeByPortionId.at(100) >= tick1);
        UNIT_ASSERT_VALUES_EQUAL(tiling.PortionsByTime.size(), 1);

        // Tick again, before the L2 timer expires — no movement.
        tiling.PromoteExpiredPortions(tick1 + TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 2);

        // Tick after L2 timer expires: demote to L1 (LastLevel). L1 has no aging timer.
        const TInstant tick2 = tiling.InsertTimeByPortionId.at(100) + TDuration::Seconds(120);
        tiling.PromoteExpiredPortions(tick2);
        UNIT_ASSERT(!tiling.MiddleLevels.at(2).PortionById.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.MiddleLevels.at(2).WidthByPortionId.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 1);
        UNIT_ASSERT(tiling.LastLevel.CandidateIds.contains(100));
        // Width on LastLevel must equal current measure of the portion (overlaps 4 baselines).
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.WidthByPortionId.at(100), 4);
        // Wide portion has measure=4 → enters Candidates, not Portions; candidate 200 (kept to keep the
        // planner busy) is the second candidate.
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Candidates.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 4);
        // No timer entry left for L1.
        UNIT_ASSERT(!tiling.InsertTimeByPortionId.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.PortionsByTime.size(), 0);

        // Drop the busy-keeping candidate; the remaining checks exercise removal bookkeeping for 100.
        tiling.RemovePortion(MakePortion(200, 0, 9, 1000));
        UNIT_ASSERT(!tiling.LastLevel.CandidateIds.contains(200));

        // Further ticks are no-ops.
        tiling.PromoteExpiredPortions(tick2 + TDuration::Seconds(600));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 1);

        // Removing the portion cleans up its own bookkeeping (baselines remain).
        tiling.RemovePortion(MakePortion(100, 0, 309, 1000));
        UNIT_ASSERT(!tiling.InternalLevel.contains(100));
        UNIT_ASSERT(!tiling.PortionRegistry.contains(100));
        UNIT_ASSERT(!tiling.LastLevel.WidthByPortionId.contains(100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.WidthByPortionId.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Candidates.size(), 0);
    }

    // HasNoIntersections() drives forced (ALTER TABLE ... COMPACT) completion: it is true only when
    // every portion has settled into the regular last level (no accumulator, no candidates, no middle).
    Y_UNIT_TEST(TilingHasNoIntersections) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;   // portions with >=100 bytes bypass the accumulator
        settings.K = 2;
        settings.MiddleLevelCount = 5;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // Empty optimizer: nothing intersects.
        UNIT_ASSERT(tiling.HasNoIntersections());

        // Non-overlapping wide portions settle into LastLevel.Portions → still no intersections.
        tiling.AddPortion(MakePortion(1, 0, 9, 1000));
        tiling.AddPortion(MakePortion(2, 100, 109, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.LastLevel.Portions.size(), 2);
        UNIT_ASSERT(tiling.HasNoIntersections());

        // An overlapping wide portion becomes a last-level candidate → intersections present.
        tiling.AddPortion(MakePortion(3, 0, 9, 1000));
        UNIT_ASSERT(tiling.LastLevel.CandidateIds.contains(3));
        UNIT_ASSERT(!tiling.HasNoIntersections());
        tiling.RemovePortion(MakePortion(3, 0, 9, 1000));
        UNIT_ASSERT(tiling.HasNoIntersections());

        // A small portion parked in the accumulator also counts as an intersection until compacted out.
        tiling.AddPortion(MakePortion(4, 500, 509, 10));
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 1);
        UNIT_ASSERT(!tiling.HasNoIntersections());
        tiling.RemovePortion(MakePortion(4, 500, 509, 10));
        UNIT_ASSERT(tiling.HasNoIntersections());

        // A portion placed on a middle level (overlaps both baselines) is an intersection too.
        tiling.AddPortion(MakePortion(5, 0, 109, 1000));
        UNIT_ASSERT(!tiling.HasNoIntersections());
        tiling.RemovePortion(MakePortion(5, 0, 109, 1000));
        UNIT_ASSERT(tiling.HasNoIntersections());
    }

    Y_UNIT_TEST(TilingAccumulatorTaskTargetsLevelZero) {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 100;
        settings.AccumulatorSettings.Trigger.Bytes = 1;
        settings.AccumulatorSettings.Trigger.Portions = 1;
        settings.AccumulatorSettings.Compaction.Bytes = 1000;
        settings.AccumulatorSettings.Compaction.Portions = 100;

        TCounters counters;
        TTestTiling tiling(settings, counters);
        tiling.AddPortion(MakePortion(1, 0, 1, 50));
        tiling.AddPortion(MakePortion(2, 2, 3, 50));
        tiling.AddPortion(MakePortion(3, 4, 5, 50));

        const auto nextTask = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(nextTask);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->TargetLevel, 0);
        UNIT_ASSERT_VALUES_EQUAL(nextTask->Portions.size(), 3);
    }
}

Y_UNIT_TEST_SUITE(TilingCompactionState) {
    // Accumulator-only settings where the useful-metric level maps 1:1 to the accumulator portion
    // count: Normalize(1, 10, count) gives level == count for count in [1, 10], and level 10
    // (critical) once count >= 10.
    static TTestTiling::TilingSettings MakeCountPrioritySettings(const bool compatibilityMode) {
        TTestTiling::TilingSettings settings;
        settings.EnableCompatibilityMode = compatibilityMode;
        settings.AccumulatorPortionSizeLimit = 1'000'000;   // small portions land in the accumulator
        settings.K = 10;
        settings.AccumulatorSettings.Trigger.Portions = 1;
        settings.AccumulatorSettings.OverloadPortions = 10;
        settings.AccumulatorSettings.Trigger.Bytes = 1'000'000'000;
        settings.AccumulatorSettings.Compaction.Portions = 1'000'000;
        settings.AccumulatorSettings.Compaction.Bytes = 1'000'000'000;
        settings.LastLevelSettings.CandidatePortionsOverload = 1'000'000;
        settings.MiddleLevelSettings.TriggerHeight = 1'000'000;
        settings.MiddleLevelSettings.OverloadHeight = 2'000'000;
        settings.AgingSettings.Enabled = false;
        return settings;
    }

    // Accumulator-only settings with a wide overload band, so a large backlog maps to a high
    // useful-level and IncPercent(10) yields a non-truncated, proportional headroom.
    // Normalize(1, 901, count): range = 900, level = 1 + (count - 1) * 9 / 900.
    static TTestTiling::TilingSettings MakeWideBandSettings() {
        auto settings = MakeCountPrioritySettings(/*compatibilityMode=*/true);
        settings.AccumulatorSettings.Trigger.Portions = 1;
        settings.AccumulatorSettings.OverloadPortions = 901;
        return settings;
    }

    static TVector<TTestPortion::TPtr> MakeAccumulatorPortions(const ui64 count) {
        TVector<TTestPortion::TPtr> portions;
        for (ui64 i = 0; i < count; ++i) {
            portions.push_back(MakePortion(i + 1, i * 10, i * 10 + 1, 10));
        }
        return portions;
    }

    // 1) Compatibility state entry conditions.
    Y_UNIT_TEST(CompatibilityEntryRequiresFlagAndOverload) {
        // Flag on + overloaded from start -> compatibility, overload suppressed.
        {
            TCounters counters;
            TTestTiling tiling(MakeCountPrioritySettings(/*compatibilityMode=*/true), counters);
            tiling.AddLoadedPortions(MakeAccumulatorPortions(10));
            UNIT_ASSERT(tiling.DoGetUsefulMetric().IsCritical());
            UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
            UNIT_ASSERT(!tiling.IsOverloaded());
        }
        // Flag off + overloaded from start -> stays regular and reports overloaded.
        {
            TCounters counters;
            TTestTiling tiling(MakeCountPrioritySettings(/*compatibilityMode=*/false), counters);
            tiling.AddLoadedPortions(MakeAccumulatorPortions(10));
            UNIT_ASSERT(tiling.DoGetUsefulMetric().IsCritical());
            UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
            UNIT_ASSERT(tiling.IsOverloaded());
        }
        // Flag on + not overloaded from start -> regular, not overloaded.
        {
            TCounters counters;
            TTestTiling tiling(MakeCountPrioritySettings(/*compatibilityMode=*/true), counters);
            tiling.AddLoadedPortions(MakeAccumulatorPortions(2));
            UNIT_ASSERT(!tiling.DoGetUsefulMetric().IsCritical());
            UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
            UNIT_ASSERT(!tiling.IsOverloaded());
        }
    }

    Y_UNIT_TEST(LaterLoadedBatchEntersCompatibility) {
        TCounters counters;
        TTestTiling tiling(MakeCountPrioritySettings(/*compatibilityMode=*/true), counters);
        tiling.AddLoadedPortions({ MakePortion(1, 0, 1, 10), MakePortion(2, 10, 11, 10) });
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);

        TVector<TTestPortion::TPtr> secondBatch;
        for (ui64 i = 2; i < 10; ++i) {
            secondBatch.push_back(MakePortion(i + 1, i * 10, i * 10 + 1, 10));
        }
        tiling.AddLoadedPortions(secondBatch);

        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
        UNIT_ASSERT(!tiling.IsOverloaded());
    }

    Y_UNIT_TEST(NonCriticalLoadedBatchKeepsCompatibility) {
        TCounters counters;
        TTestTiling tiling(MakeCountPrioritySettings(/*compatibilityMode=*/true), counters);
        const auto firstBatch = MakeAccumulatorPortions(10);
        tiling.AddLoadedPortions(firstBatch);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
        for (ui64 i = 0; i < 9; ++i) {
            tiling.RemovePortion(firstBatch[i]);
        }

        tiling.AddLoadedPortions({ MakePortion(100, 1000, 1001, 10) });

        UNIT_ASSERT(!tiling.DoGetUsefulMetric().IsCritical());
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
    }

    // 2) Compatibility recovery: the overload ceiling ratchets down with the load (IncPercent(10)
    //    headroom above current useful, lowered only); a spike back above the ratcheted ceiling
    //    re-reports overload; once the load drops far enough that the ceiling falls below critical
    //    we return to regular. Uses the wide overload band so the ceiling stays critical across the
    //    ratchet/spike cycle (the tiny-band scale truncates IncPercent to a no-op).
    Y_UNIT_TEST(CompatibilityRecoveryRatchetsAndDetectsSpike) {
        TCounters counters;
        TTestTiling tiling(MakeWideBandSettings(), counters);

        // 9000 portions -> useful level 90, ceiling IncPercent(10) = (99, 9900).
        auto portions = MakeAccumulatorPortions(9000);
        tiling.AddLoadedPortions(portions);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
        UNIT_ASSERT(!tiling.IsOverloaded());

        const TInstant now = TInstant::Now();

        // Load drops to ~5000 (level 50): ceiling ratchets down to (55, 5500), still critical ->
        // stays compatibility, not overloaded.
        for (ui64 i = 5000; i < 9000; ++i) {
            tiling.RemovePortion(portions[i]);
        }
        tiling.DoActualize(now);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
        UNIT_ASSERT(!tiling.IsOverloaded());

        // Spike back to 9000 (level 90, above the ratcheted ceiling level 55) -> overloaded again.
        for (ui64 i = 5000; i < 9000; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(tiling.DoGetUsefulMetric().IsCritical());
        UNIT_ASSERT(tiling.IsOverloaded());
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);

        // Recover well below the overload band (to 500, level 5): ceiling drops below critical ->
        // back to regular.
        for (ui64 i = 500; i < 9000; ++i) {
            tiling.RemovePortion(portions[i]);
        }
        tiling.DoActualize(now);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
        UNIT_ASSERT(!tiling.IsOverloaded());
    }

    // 3) Compatibility ceiling gives ~10% headroom (IncPercent(10)), not the near-zero margin that
    //    Inc() produced once the level stopped tracking single-portion deltas. Reproduces the cluster
    //    case where a 65k-portion backlog re-reported overload after only a handful of extra writes.
    Y_UNIT_TEST(CompatibilityCeilingToleratesProportionalGrowth) {
        TCounters counters;
        TTestTiling tiling(MakeWideBandSettings(), counters);

        // Enter compatibility with a large backlog: level 90 -> ceiling IncPercent(10) = (99, 9900).
        auto portions = MakeAccumulatorPortions(9990);
        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin(), portions.begin() + 9000));
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
        UNIT_ASSERT(tiling.DoGetUsefulMetric().IsCritical());
        UNIT_ASSERT(!tiling.IsOverloaded());

        // Grow +5% (to 9450): still under the ceiling level -> not overloaded. With the old Inc(),
        // the stale-weight ceiling would already have tripped here.
        for (ui64 i = 9000; i < 9450; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(!tiling.IsOverloaded());
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);

        // Grow past +10% (to 9990, level 100 > ceiling level 99) -> overload re-reported.
        for (ui64 i = 9450; i < 9990; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(tiling.IsOverloaded());
        UNIT_ASSERT(tiling.State == TTestTiling::EState::COMPATIBILITY);
    }

    Y_UNIT_TEST(EmptyLoadedBatchKeepsRegular) {
        TCounters counters;
        TTestTiling tiling(MakeWideBandSettings(), counters);
        auto portions = MakeAccumulatorPortions(2000);
        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin(), portions.begin() + 500));
        for (ui64 i = 500; i < 2000; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(tiling.DoGetUsefulMetric().IsCritical());

        tiling.AddLoadedPortions({});

        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
    }

    Y_UNIT_TEST(LoadedBatchKeepsWriteOverloadInCompatibility) {
        TCounters counters;
        TTestTiling tiling(MakeWideBandSettings(), counters);
        auto portions = MakeAccumulatorPortions(10090);
        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin(), portions.begin() + 9000));
        for (ui64 i = 9000; i < 9990; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(tiling.IsOverloaded());

        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin() + 9990, portions.end()));

        UNIT_ASSERT(tiling.IsOverloaded());
    }

    Y_UNIT_TEST(LoadedBatchKeepsWriteOverloadInRegular) {
        TCounters counters;
        TTestTiling tiling(MakeWideBandSettings(), counters);
        auto portions = MakeAccumulatorPortions(2100);
        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin(), portions.begin() + 500));
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
        for (ui64 i = 500; i < 2000; ++i) {
            tiling.AddPortion(portions[i]);
        }
        UNIT_ASSERT(tiling.IsOverloaded());

        tiling.AddLoadedPortions(TVector<TTestPortion::TPtr>(portions.begin() + 2000, portions.end()));

        UNIT_ASSERT(tiling.IsOverloaded());
    }

    // Settings for the aging/promotion tests: accumulator disabled, routing purely by measure.
    static TTestTiling::TilingSettings MakeAgingSettings() {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 0;
        settings.K = 2;
        settings.MiddleLevelCount = 5;
        settings.AccumulatorSettings.Trigger.Portions = 1'000'000;
        settings.AccumulatorSettings.OverloadPortions = 2'000'000;
        settings.AccumulatorSettings.Compaction.Portions = 1'000'000;
        settings.AccumulatorSettings.Compaction.Bytes = 1'000'000'000;
        settings.LastLevelSettings.Compaction.Portions = 1'000'000;
        settings.LastLevelSettings.Compaction.Bytes = 1'000'000'000;
        settings.LastLevelSettings.CandidatePortionsOverload = 1'000'000;
        settings.MiddleLevelSettings.TriggerHeight = 1'000'000;
        settings.MiddleLevelSettings.OverloadHeight = 2'000'000;
        settings.AgingSettings.Enabled = true;
        settings.AgingSettings.PromoteTime = TDuration::Seconds(60);
        settings.AgingSettings.MaxPortionPromotion = 100;
        return settings;
    }

    // 3) Bored mode: with no optimization task the planner goes bored and pushes portions down even
    //    before their promote timer expires; a returning task switches it back to regular.
    Y_UNIT_TEST(BoredModePromotesPortionsIgnoringTimer) {
        TCounters counters;
        TTestTiling tiling(MakeAgingSettings(), counters);

        // 4 non-overlapping baselines on the last level (no timer).
        tiling.AddPortion(MakePortion(1, 0, 9, 1000));
        tiling.AddPortion(MakePortion(2, 100, 109, 1000));
        tiling.AddPortion(MakePortion(3, 200, 209, 1000));
        tiling.AddPortion(MakePortion(4, 300, 309, 1000));
        // Wide portion overlaps all 4 -> measure 4 -> middle level 3 (K=2), with a timer.
        tiling.AddPortion(MakePortion(100, 0, 309, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 3);
        const TInstant insertTime = tiling.InsertTimeByPortionId.at(100);

        // Nothing to compact -> bored.
        UNIT_ASSERT(!tiling.GetNextOptimizationTask(NeverLocked()));
        tiling.DoActualize(insertTime);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::BORED);

        // Bored actualize promotes the wide portion despite the timer not being expired.
        tiling.DoActualize(insertTime + TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 2);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::BORED);

        // A last-level candidate (overlaps exactly one baseline) gives the planner work again.
        tiling.AddPortion(MakePortion(200, 0, 9, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(200).Level, 1);
        UNIT_ASSERT(tiling.GetNextOptimizationTask(NeverLocked()));
        tiling.DoActualize(insertTime);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
    }

    // 4) Regular mode promotes portions down only after the promote timer expires.
    Y_UNIT_TEST(RegularModePromotesOnlyAfterPromoteTime) {
        TCounters counters;
        TTestTiling tiling(MakeAgingSettings(), counters);

        tiling.AddPortion(MakePortion(1, 0, 9, 1000));
        tiling.AddPortion(MakePortion(2, 100, 109, 1000));
        tiling.AddPortion(MakePortion(3, 200, 209, 1000));
        tiling.AddPortion(MakePortion(4, 300, 309, 1000));
        tiling.AddPortion(MakePortion(100, 0, 309, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 3);
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
        const TInstant insertTime = tiling.InsertTimeByPortionId.at(100);

        // Keep a pending last-level compaction so the planner never goes bored (which would promote the
        // wide portion immediately, ignoring its timer).
        tiling.AddPortion(MakePortion(200, 0, 9, 1000));
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(200).Level, 1);
        UNIT_ASSERT(tiling.GetNextOptimizationTask(NeverLocked()));

        // Before the promote time elapses: no movement.
        tiling.DoActualize(insertTime + TDuration::Seconds(30));
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 3);

        // After the promote time: demote one level.
        tiling.DoActualize(insertTime + TDuration::Seconds(90));
        UNIT_ASSERT(tiling.State == TTestTiling::EState::REGULAR);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(100).Level, 2);
    }
}

Y_UNIT_TEST_SUITE(TilingPlusPlusParallelCompaction) {
    Y_UNIT_TEST(CompactionThreadsRejectsZero) {
        auto ctor = MakeTilingPlusPlusConstructor();
        NJson::TJsonValue json;
        json["compaction_threads"] = 0;
        const auto status = ctor->DeserializeFromJson(json);
        UNIT_ASSERT(status.IsFail());
    }

    Y_UNIT_TEST(CompactionThreadsRoundTripInProtoJson) {
        auto ctor = MakeTilingPlusPlusConstructor();
        NJson::TJsonValue json;
        json["compaction_threads"] = 3;
        json["k"] = 10;
        UNIT_ASSERT_C(ctor->DeserializeFromJson(json).IsSuccess(), "deserialize");

        NKikimrSchemeOp::TCompactionPlannerConstructorContainer proto;
        ctor->SerializeToProto(proto);
        UNIT_ASSERT(proto.HasTiling());

        NJson::TJsonValue restoredJson;
        UNIT_ASSERT(NJson::ReadJsonFastTree(proto.GetTiling().GetJson(), &restoredJson));
        UNIT_ASSERT(restoredJson.Has("compaction_threads"));
        UNIT_ASSERT_VALUES_EQUAL(restoredJson["compaction_threads"].GetUInteger(), 3);
    }

    Y_UNIT_TEST(CompactionThreadsDefaultOmittedInProtoJson) {
        auto ctor = MakeTilingPlusPlusConstructor();
        UNIT_ASSERT_C(ctor->DeserializeFromJson(NJson::TJsonValue(NJson::JSON_MAP)).IsSuccess(), "deserialize");

        NKikimrSchemeOp::TCompactionPlannerConstructorContainer proto;
        ctor->SerializeToProto(proto);
        UNIT_ASSERT(proto.HasTiling());

        NJson::TJsonValue restoredJson;
        UNIT_ASSERT(NJson::ReadJsonFastTree(proto.GetTiling().GetJson(), &restoredJson));
        UNIT_ASSERT(restoredJson.Has("compaction_threads"));
        UNIT_ASSERT_VALUES_EQUAL(restoredJson["compaction_threads"].GetUInteger(), 2);
    }
}

Y_UNIT_TEST_SUITE(TilingNodePortionsCountLimit) {
    // node_portions_count_limit is consumed by the base IOptimizerPlannerConstructor and must reach the
    // built planner's node-portions overload guard. Regression for both tiling optimizers:
    //  - "tiling++" used to hardcode std::nullopt when constructing its planner, silently dropping it.
    //  - "tiling" used to reject the base-owned key as an "unknown tiling compaction setting".
    constexpr ui64 ConfiguredLimit = 777;

    Y_UNIT_TEST(TilingPlusPlusForwardsLimitToPlanner) {
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["node_portions_count_limit"] = ConfiguredLimit;
        UNIT_ASSERT_VALUES_EQUAL(BuildPlannerAndGetNodePortionsCountLimit("tiling++", json), ConfiguredLimit);
    }

    Y_UNIT_TEST(TilingForwardsLimitToPlanner) {
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["node_portions_count_limit"] = ConfiguredLimit;
        UNIT_ASSERT_VALUES_EQUAL(BuildPlannerAndGetNodePortionsCountLimit("tiling", json), ConfiguredLimit);
    }

    // The base-owned keys must not trip "tiling"'s strict unknown-setting check when mixed with real settings.
    Y_UNIT_TEST(TilingAcceptsBaseOwnedKeysAlongsideSettings) {
        auto ctor = IOptimizerPlannerConstructor::BuildDefault("tiling");
        UNIT_ASSERT(ctor);
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["node_portions_count_limit"] = ConfiguredLimit;
        json["weight_kff"] = 2.0;
        json["max_levels"] = 5;
        const auto status = ctor->DeserializeFromJson(json);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        UNIT_ASSERT(ctor->GetNodePortionsCountLimit().has_value());
        UNIT_ASSERT_VALUES_EQUAL(*ctor->GetNodePortionsCountLimit(), ConfiguredLimit);
    }

    // Loosening the parser for base-owned keys must not let genuinely unknown settings through.
    Y_UNIT_TEST(TilingStillRejectsUnknownSetting) {
        auto ctor = IOptimizerPlannerConstructor::BuildDefault("tiling");
        UNIT_ASSERT(ctor);
        NJson::TJsonValue json(NJson::JSON_MAP);
        json["definitely_not_a_setting"] = 1;
        UNIT_ASSERT(ctor->DeserializeFromJson(json).IsFail());
    }
}

Y_UNIT_TEST_SUITE(TilingAccumulatorCompactionGating) {
    // Helper: accumulator-centric settings with a controllable threshold.
    // Portions below AccumulatorPortionSizeLimit go to accumulator.
    // AccumulatorSettings.Trigger.Portions is the compaction threshold.
    static TTestTiling::TilingSettings MakeGatingSettings() {
        TTestTiling::TilingSettings settings;
        settings.AccumulatorPortionSizeLimit = 500;   // portions with BlobBytes < 500 → accumulator
        settings.K = 10;
        settings.MiddleLevelCount = 5;
        settings.AccumulatorSettings.Trigger.Portions = 5;   // threshold = 5 portions
        settings.AccumulatorSettings.OverloadPortions = 100;
        settings.AccumulatorSettings.Trigger.Bytes = 1'000'000;
        settings.AccumulatorSettings.Compaction.Portions = 100;
        settings.AccumulatorSettings.Compaction.Bytes = 1'000'000;
        settings.LastLevelSettings.Compaction.Portions = 100;
        settings.LastLevelSettings.Compaction.Bytes = 1'000'000;
        settings.LastLevelSettings.CandidatePortionsOverload = 100;
        settings.MiddleLevelSettings.TriggerHeight = 1'000'000;
        settings.MiddleLevelSettings.OverloadHeight = 2'000'000;
        settings.AgingSettings.Enabled = true;
        settings.AgingSettings.PromoteTime = TDuration::Seconds(60);
        settings.AgingSettings.MaxPortionPromotion = 100;
        return settings;
    }

    // 1) Accumulator portions do NOT get aging timers.
    Y_UNIT_TEST(AccumulatorPortionsHaveNoAgingTimer) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // Small portions land in the accumulator (BlobBytes < 500).
        tiling.AddPortion(MakePortion(1, 0, 10, 100));
        tiling.AddPortion(MakePortion(2, 20, 30, 100));

        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 2);
        // No aging timers for level-0 portions.
        UNIT_ASSERT(!tiling.InsertTimeByPortionId.contains(1));
        UNIT_ASSERT(!tiling.InsertTimeByPortionId.contains(2));
        UNIT_ASSERT_VALUES_EQUAL(tiling.PortionsByTime.size(), 0);
    }

    // 2) Below-threshold accumulator: no compaction task when middle/last levels
    //    have work (candidates or portions).
    Y_UNIT_TEST(BelowThresholdAccumulatorSuppressedWhenOtherLevelsHaveWork) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // 3 accumulator portions (below threshold=5).
        tiling.AddPortion(MakePortion(1, 0, 1, 100));
        tiling.AddPortion(MakePortion(2, 2, 3, 100));
        tiling.AddPortion(MakePortion(3, 4, 5, 100));
        UNIT_ASSERT(tiling.Accumulator.IsBelowThreshold());

        // A large non-overlapping portion on the last level.
        tiling.AddPortion(MakePortion(10, 0, 100, 1000));
        // A large overlapping portion → last-level candidate.
        tiling.AddPortion(MakePortion(11, 50, 150, 1000));
        UNIT_ASSERT(!tiling.LastLevel.CandidateIds.empty());
        UNIT_ASSERT(!tiling.AreOtherLevelsEmpty());

        // The task should come from the last level, not the accumulator.
        const auto task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, 1);   // last-level task
    }

    // 3) Below-threshold accumulator: compaction allowed when all other levels empty.
    Y_UNIT_TEST(BelowThresholdAccumulatorCompactsWhenOtherLevelsEmpty) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // 3 accumulator portions (below threshold=5), no other portions.
        tiling.AddPortion(MakePortion(1, 0, 1, 100));
        tiling.AddPortion(MakePortion(2, 2, 3, 100));
        tiling.AddPortion(MakePortion(3, 4, 5, 100));
        UNIT_ASSERT(tiling.Accumulator.IsBelowThreshold());
        UNIT_ASSERT(tiling.AreOtherLevelsEmpty());

        // Accumulator compaction should be allowed since other levels are empty.
        const auto task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->TargetLevel, 0);   // accumulator task
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 3);
    }

    // 4) Above-threshold accumulator always compacts regardless of other levels.
    Y_UNIT_TEST(AboveThresholdAccumulatorAlwaysCompacts) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // 6 accumulator portions (above threshold=5).
        for (ui64 i = 1; i <= 6; ++i) {
            tiling.AddPortion(MakePortion(i, i * 10, i * 10 + 1, 100));
        }
        UNIT_ASSERT(!tiling.Accumulator.IsBelowThreshold());

        // Add last-level work to make other levels non-empty.
        tiling.AddPortion(MakePortion(10, 0, 100, 1000));
        tiling.AddPortion(MakePortion(11, 50, 150, 1000));
        UNIT_ASSERT(!tiling.AreOtherLevelsEmpty());

        // Accumulator compaction should still be considered (above threshold).
        const auto task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        // The highest-priority task wins — either accumulator or last-level;
        // the point is that the accumulator IS considered (not gated).
        // Verify accumulator task is available independently.
        const auto accTask = tiling.Accumulator.DoGetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(accTask);
        UNIT_ASSERT_VALUES_EQUAL(accTask->TargetLevel, 0);
    }

    // 5) Middle levels having portions also prevents below-threshold accumulator compaction.
    Y_UNIT_TEST(BelowThresholdAccumulatorSuppressedByMiddleLevels) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // 3 accumulator portions (below threshold).
        tiling.AddPortion(MakePortion(1, 0, 1, 100));
        tiling.AddPortion(MakePortion(2, 2, 3, 100));
        tiling.AddPortion(MakePortion(3, 4, 5, 100));
        UNIT_ASSERT(tiling.Accumulator.IsBelowThreshold());

        // 10 non-overlapping baselines on last level (no candidates). K == 10, so a portion must
        // overlap >= K baselines to route to a middle level rather than staying at level 1.
        for (ui64 i = 0; i < 10; ++i) {
            tiling.AddPortion(MakePortion(10 + i, i * 100, i * 100 + 9, 1000));
        }
        UNIT_ASSERT(tiling.LastLevel.CandidateIds.empty());

        // A wide portion overlapping all baselines → middle level.
        tiling.AddPortion(MakePortion(100, 0, 909, 1000));
        UNIT_ASSERT(tiling.InternalLevel.at(100).Level >= 2);   // in a middle level
        UNIT_ASSERT(!tiling.AreOtherLevelsEmpty());

        // No accumulator task should be produced (below threshold + middle levels busy).
        const auto task = tiling.GetNextOptimizationTask(NeverLocked());
        // Either no task or the task is not from the accumulator.
        if (task) {
            UNIT_ASSERT(task->TargetLevel != 0);
        }
    }

    // 6) AreOtherLevelsEmpty reports true when last level has only stable portions
    //    (zero candidates) and all middle levels are empty.
    Y_UNIT_TEST(AreOtherLevelsEmptyWithStableLastLevel) {
        TCounters counters;
        TTestTiling tiling(MakeGatingSettings(), counters);

        // Non-overlapping portions on the last level → stable (no candidates).
        tiling.AddPortion(MakePortion(10, 0, 9, 1000));
        tiling.AddPortion(MakePortion(11, 100, 109, 1000));
        UNIT_ASSERT(tiling.LastLevel.CandidateIds.empty());
        UNIT_ASSERT(tiling.AreOtherLevelsEmpty());   // candidates=0, middle levels=0
    }

    // 7) A single accumulator portion settles on the last level when all other levels are empty.
    Y_UNIT_TEST(SingleAccumulatorPortionSettlesOnLastLevel) {
        auto settings = MakeGatingSettings();
        settings.AgingSettings.Enabled = true;
        settings.AgingSettings.PromoteTime = TDuration::Seconds(60);

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // One small portion in the accumulator, nothing else.
        tiling.AddPortion(MakePortion(1, 0, 10, 100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 0);
        UNIT_ASSERT(tiling.AreOtherLevelsEmpty());

        // PromoteExpiredPortions should move the single accumulator portion to last level.
        const TInstant now = TInstant::Now();
        tiling.PromoteExpiredPortions(now);

        // With no existing last-level portion to merge with, it settles as the stable base portion.
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 1);
        UNIT_ASSERT(!tiling.LastLevel.CandidateIds.contains(1));
        UNIT_ASSERT(tiling.LastLevel.PortionIds.contains(1));
    }

    // 8) Single accumulator portion NOT promoted when other levels have work.
    Y_UNIT_TEST(SingleAccumulatorPortionNotPromotedWhenOtherLevelsBusy) {
        auto settings = MakeGatingSettings();
        settings.AgingSettings.Enabled = true;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // One small accumulator portion.
        tiling.AddPortion(MakePortion(1, 0, 10, 100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 1);

        // Add overlapping last-level portions → creates a candidate.
        tiling.AddPortion(MakePortion(10, 0, 100, 1000));
        tiling.AddPortion(MakePortion(11, 50, 150, 1000));
        UNIT_ASSERT(!tiling.AreOtherLevelsEmpty());

        // PromoteExpiredPortions should NOT move the accumulator portion.
        const TInstant now = TInstant::Now();
        tiling.PromoteExpiredPortions(now);

        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 0);
    }

    // 9) Multiple accumulator portions are NOT promoted even when other levels empty
    //    (only single portion triggers the exception).
    Y_UNIT_TEST(MultipleAccumulatorPortionsNotPromoted) {
        auto settings = MakeGatingSettings();
        settings.AgingSettings.Enabled = true;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // Two small accumulator portions, nothing else.
        tiling.AddPortion(MakePortion(1, 0, 10, 100));
        tiling.AddPortion(MakePortion(2, 20, 30, 100));
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 2);
        UNIT_ASSERT(tiling.AreOtherLevelsEmpty());

        const TInstant now = TInstant::Now();
        tiling.PromoteExpiredPortions(now);

        // Both portions should stay in the accumulator.
        UNIT_ASSERT_VALUES_EQUAL(tiling.Accumulator.Portions.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(1).Level, 0);
        UNIT_ASSERT_VALUES_EQUAL(tiling.InternalLevel.at(2).Level, 0);
    }

    // 10) A lone accumulator portion promoted to the last level settles without a solo compaction.
    Y_UNIT_TEST(PromotedLonePortionDoesNotCompactSolo) {
        auto settings = MakeGatingSettings();
        settings.AgingSettings.Enabled = true;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        tiling.AddPortion(MakePortion(1, 0, 10, 100));
        tiling.PromoteExpiredPortions(TInstant::Now());
        UNIT_ASSERT(tiling.LastLevel.PortionIds.contains(1));
        UNIT_ASSERT(!tiling.LastLevel.CandidateIds.contains(1));

        // Compaction tasks always contain at least two portions.
        const auto task = tiling.GetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(!task);
    }

    // 11) A non-intersecting candidate is compacted with its stable last-level neighbour.
    Y_UNIT_TEST(NonIntersectingCandidateMergesWithStableNeighbour) {
        TLastLevelSettings settings;
        settings.Compaction.Bytes = 1'000'000;
        settings.Compaction.Portions = 100;
        settings.CandidatePortionsOverload = 100;

        TCounters counters;
        TTestLastLevel lastLevel(settings, counters);

        // The first forced portion becomes the stable base when the last level is empty. The second
        // remains a candidate and uses that base as its nearest merge partner.
        lastLevel.AddCandidatePortion(MakePortion(1, 0, 10, 100));
        lastLevel.AddCandidatePortion(MakePortion(2, 20, 30, 100));
        UNIT_ASSERT(lastLevel.PortionIds.contains(1));
        UNIT_ASSERT(!lastLevel.CandidateIds.contains(1));
        UNIT_ASSERT(lastLevel.CandidateIds.contains(2));

        const auto task = lastLevel.DoGetNextOptimizationTask(NeverLocked());
        UNIT_ASSERT(task);
        UNIT_ASSERT_VALUES_EQUAL(task->Portions.size(), 2);

        TVector<ui64> ids;
        for (const auto& p : task->Portions) {
            ids.push_back(p->GetPortionId());
        }
        Sort(ids.begin(), ids.end());
        UNIT_ASSERT_VALUES_EQUAL(ids[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(ids[1], 2);
    }

    // 12) A promoted lone portion converges immediately instead of producing repeated solo tasks.
    Y_UNIT_TEST(PromotedLonePortionConvergesWithoutSoloCompaction) {
        auto settings = MakeGatingSettings();
        settings.AgingSettings.Enabled = true;

        TCounters counters;
        TTestTiling tiling(settings, counters);

        // One small INSERTED portion, nothing else -> accumulator.
        tiling.AddPortion(MakePortion(1, 0, 10, 100));

        ui64 nextId = 100;
        ui32 compactions = 0;
        constexpr ui32 maxIterations = 25;
        ui32 iter = 0;
        for (; iter < maxIterations; ++iter) {
            tiling.PromoteExpiredPortions(TInstant::Now());
            const auto task = tiling.GetNextOptimizationTask(NeverLocked());
            if (!task) {
                break;
            }
            ++compactions;

            // Apply the task as the real engine does: drop the inputs, add one compacted result
            // spanning them, tagged with the task's target compaction level.
            ui64 minStart = Max<ui64>();
            ui64 maxFinish = 0;
            ui64 bytes = 0;
            for (const auto& p : task->Portions) {
                minStart = std::min(minStart, p->IndexKeyStart());
                maxFinish = std::max(maxFinish, p->IndexKeyEnd());
                bytes += p->GetTotalBlobBytes();
            }
            std::vector<TTestPortion::TConstPtr> inputs(task->Portions.begin(), task->Portions.end());
            for (const auto& p : inputs) {
                tiling.RemovePortion(p);
            }
            tiling.AddPortion(
                std::make_shared<TTestPortion>(nextId++, minStart, maxFinish, bytes, 1, NPortion::SPLIT_COMPACTED, task->TargetLevel));
        }

        UNIT_ASSERT_C(iter < maxIterations, "compaction never converged (looped " << compactions << " times)");
        UNIT_ASSERT_VALUES_EQUAL(compactions, 0);
    }
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NTiling
