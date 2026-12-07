#include <ydb/core/tx/columnshard/counters/scan.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <library/cpp/testing/unittest/registar.h>
#include <reader/common_reader/iterator/fetch_steps.h>
#include <reader/common_reader/iterator/fetching.h>
#include <reader/simple_reader/iterator/fetching.h>
#include <scheme/versions/snapshot_scheme.h>

#include <barrier>
#include <initializer_list>
#include <thread>

using namespace NKikimr;
using namespace NKikimr::NOlap;
using namespace NKikimr::NOlap::NReader;

namespace {
NColumnShard::TStep MakeStep(const char* name) {
    NColumnShard::TStep step;
    step.SetName(name);
    return step;
}

NColumnShard::TStep MakeReserveStep() {
    auto step = MakeStep("reserve");
    step.MutableReserveMemory();
    return step;
}

NColumnShard::TStep MakeAssembleStep(std::initializer_list<std::pair<ui32, const char*>> columns) {
    auto step = MakeStep("step");
    auto* details = step.MutableAssemble();
    for (const auto& [id, name] : columns) {
        auto* column = details->AddColumns();
        column->SetId(id);
        column->SetName(name);
    }
    return step;
}

NColumnShard::TStep MakeBuildResultStep(std::optional<ui64> startIndex = {}, ui64 recordsCount = 0) {
    auto step = MakeStep("result");
    auto* details = step.MutableBuildResult();
    if (startIndex) {
        auto* bounds = details->MutablePageBounds();
        bounds->SetMinStartIndex(*startIndex);
        bounds->SetMaxStartIndex(*startIndex);
        bounds->SetMinRecordsCount(recordsCount);
        bounds->SetMaxRecordsCount(recordsCount);
    }
    return step;
}
}   // namespace

Y_UNIT_TEST_SUITE(TestScriptStats) {
    std::shared_ptr<ISnapshotSchema> MakeTestSchema(THashMap<ui32, NTable::TColumn> columns, const std::vector<ui32> pkIds = { 0 }) {
        for (ui64 i = 0; i < pkIds.size(); ++i) {
            TValidator::CheckNotNull(columns.FindPtr(pkIds[i]))->KeyOrder = i;
        }

        auto cache = std::make_shared<TSchemaObjectsCache>();
        TIndexInfo info = TIndexInfo::BuildDefault(1, TTestStoragesManager::GetInstance(), columns, pkIds);
        return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(info)), TSnapshot(1, 1));
    }

    Y_UNIT_TEST(StepStatisticsUseMergedScript) {
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("c0", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 1, NTable::TColumn("c1", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 2, NTable::TColumn("c2", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        builder.AddFetchingStep(std::vector<ui32>{ 1 }, EStage::Fetching);
        builder.AddFetchingStep(std::vector<ui32>{ 1, 2 }, EStage::Fetching);
        builder.AddAssembleStep(std::vector<ui32>{ 1, 2 }, "", EStage::Fetching, false);
        builder.AddStep(std::make_shared<NSimple::TDeletionFilter>());
        builder.AddStep(std::make_shared<NSimple::TDeletionFilter>());

        const NKikimr::NColumnShard::TConcreteScanCounters counters(NKikimr::NColumnShard::TScanCounters("TestScript"), nullptr);
        auto script = std::move(builder).Build(&counters);
        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 5);
        for (ui32 i = 0; i < stats.size(); ++i) {
            const auto step = script->GetStep(i);
            UNIT_ASSERT_VALUES_EQUAL(stats[i].GetName(), step->GetName());
            UNIT_ASSERT(step->GetStepStatsHandle());
        }
        const auto& fetched = stats[1].GetFetchColumns();
        UNIT_ASSERT_VALUES_EQUAL(fetched.ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetched.GetColumns(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fetched.GetColumns(1).GetId(), 2);

        const auto& assembled = stats[2].GetAssemble();
        UNIT_ASSERT_VALUES_EQUAL(assembled.ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(1).GetId(), 2);
        UNIT_ASSERT(assembled.GetColumns(0).GetName().empty());
        UNIT_ASSERT(assembled.GetColumns(1).GetName().empty());

        const auto handle = script->GetStep(4)->GetStepStatsHandle();
        counters.RecordStepExecution(*handle, TDuration::MicroSeconds(1), 10, 5, std::nullopt, std::nullopt);
        const auto updated = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(updated[3].GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(updated[4].GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updated[4].GetOutputRows().GetSum(), 5);
    }

    Y_UNIT_TEST(StepDetailsMergeAcrossScripts) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        counters.RegisterSteps({ MakeAssembleStep({ { 1, "c1" }, { 2, "c2" } }) });
        const auto before = counters.GetStepStats();
        counters.RegisterSteps({ MakeAssembleStep({ { 2, "c2" }, { 3, "c3" } }) });

        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(before.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(before.front().GetAssemble().ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.front().GetName(), "step");
        const auto& assembled = stats.front().GetAssemble();
        UNIT_ASSERT_VALUES_EQUAL(assembled.ColumnsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(0).GetName(), "c1");
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(1).GetId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(1).GetName(), "c2");
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(2).GetId(), 3);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(2).GetName(), "c3");
    }

    Y_UNIT_TEST(StepDetailsMergeResultBounds) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        counters.RegisterSteps({ MakeBuildResultStep() });
        counters.RegisterSteps({ MakeBuildResultStep(1, 5) });
        counters.RegisterSteps({ MakeBuildResultStep(3, 2) });
        counters.RegisterSteps({ MakeBuildResultStep() });

        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        const auto& details = stats.front().GetBuildResult();
        UNIT_ASSERT(details.HasPageBounds());
        const auto& bounds = details.GetPageBounds();
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMinStartIndex(), 1);
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMaxStartIndex(), 3);
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMinRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMaxRecordsCount(), 5);
    }

    Y_UNIT_TEST(StepDetailsReserveMemory) {
        using namespace NKikimr::NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("c0", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        const NCommon::TColumnsSetIds columns(std::vector<ui32>{ 0 });
        auto reserve = std::make_shared<NCommon::TAllocateMemoryStep>(columns, NCommon::EMemType::Blob, EStage::Filter);
        reserve->AddAllocation(columns, NCommon::EMemType::Raw);
        reserve->AddAllocation(columns, NCommon::EMemType::RawSequential);
        builder.AddStep(reserve);

        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        const auto script = std::move(builder).Build(&counters);
        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        const std::vector<TString> expectedTypes = { "Blob", "Raw", "RawSequential" };
        const auto checkTypes = [&](const TReserveMemoryDetails& details) {
            UNIT_ASSERT_VALUES_EQUAL(details.StagesSize(), 1);
            const auto& types = details.GetStages(0).GetMemoryTypes();
            UNIT_ASSERT_VALUES_EQUAL((std::vector<TString>{ types.begin(), types.end() }), expectedTypes);
        };
        checkTypes(stats.front().GetReserveMemory());
        UNIT_ASSERT(!stats.front().GetReserveMemory().HasRequestedBytes());

        auto measured = MakeStep(stats.front().GetName().c_str());
        measured.MutableReserveMemory()->SetRequestedBytes(0);
        counters.RegisterSteps({ measured });
        const auto measuredZero = counters.GetStepStats();
        UNIT_ASSERT(measuredZero.front().GetReserveMemory().HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(measuredZero.front().GetReserveMemory().GetRequestedBytes(), 0);
        measured.MutableReserveMemory()->SetRequestedBytes(7);
        counters.RegisterSteps({ measured });
        measured.MutableReserveMemory()->SetRequestedBytes(3);
        counters.RegisterSteps({ measured });
        measured.MutableReserveMemory()->ClearRequestedBytes();
        counters.RegisterSteps({ measured });
        const auto updated = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(updated.front().GetReserveMemory().GetRequestedBytes(), 10);
        checkTypes(updated.front().GetReserveMemory());
    }

    Y_UNIT_TEST(StepDetailsConcurrentUpdates) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        const auto handles = counters.RegisterSteps({ MakeReserveStep() });
        const auto unmeasured = counters.GetStepStats();
        const auto recordBytes = [&](ui64 bytes) {
            counters.AddStepRequestedBytes(handles.front(), bytes);
        };
        recordBytes(0);
        const auto measuredZero = counters.GetStepStats();

        constexpr ui64 Iterations = 100;
        const auto recordRequests = [&](ui64 bytes) {
            for (ui64 i = 0; i < Iterations; ++i) {
                recordBytes(bytes);
            }
        };
        std::thread worker(recordRequests, 3);
        recordRequests(2);
        worker.join();

        const auto stats = counters.GetStepStats();
        UNIT_ASSERT(!unmeasured.front().GetReserveMemory().HasRequestedBytes());
        UNIT_ASSERT(measuredZero.front().GetReserveMemory().HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(measuredZero.front().GetReserveMemory().GetRequestedBytes(), 0);
        UNIT_ASSERT(stats.front().GetReserveMemory().HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(stats.front().GetReserveMemory().GetRequestedBytes(), 5 * Iterations);
    }

    Y_UNIT_TEST(StepStatisticsAggregateAcrossCopies) {
        const NKikimr::NColumnShard::TConcreteScanCounters counters(NKikimr::NColumnShard::TScanCounters("TestScript"), nullptr);
        const auto copy = counters;
        const auto first = counters.RegisterSteps({ MakeStep("DELETION"), MakeStep("DELETION") });
        const auto second = copy.RegisterSteps({ MakeStep("DELETION"), MakeStep("DELETION") });
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.size(), 2);

        counters.RecordStepExecution(first[0], TDuration::MicroSeconds(2), 0, std::nullopt, 30, 10);
        counters.RecordStepExecution(first[1], TDuration::MicroSeconds(3), std::nullopt, 0, std::nullopt, std::nullopt);
        const auto before = counters.GetStepStats();
        copy.RecordStepExecution(second[0], TDuration::MicroSeconds(4), std::nullopt, std::nullopt, 5, 0);
        copy.AddStepWait(second[0], TDuration::MicroSeconds(11));
        copy.AddStepReadBytes(second[1], 13);

        counters.CountersForStep("DELETION").RawBytesRead->Add(17);
        UNIT_ASSERT_VALUES_EQUAL(counters.ReadStepsCounters().at("DELETION").RawBytesRead, 17);

        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 2);
        const auto& firstStats = stats[0];
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetName(), "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetActiveTimeUs(), 6);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetWaitTimeUs(), 11);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetInputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetInputRows().GetSum(), 0);
        UNIT_ASSERT(!firstStats.HasOutputRows());
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetInputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetInputBytes().GetSum(), 35);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetOutputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetOutputBytes().GetSum(), 10);
        UNIT_ASSERT(!firstStats.HasReadBytes());
        const auto& secondStats = stats[1];
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetName(), "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetOutputRows().GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetReadBytes().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetReadBytes().GetSum(), 13);

        UNIT_ASSERT_VALUES_EQUAL(before.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(before[0].GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(before[0].GetWaitTimeUs(), 0);
        UNIT_ASSERT(!before[1].HasReadBytes());
    }

    Y_UNIT_TEST(StepStatisticsPreserveOrderAndOldHandles) {
        const NKikimr::NColumnShard::TConcreteScanCounters counters(NKikimr::NColumnShard::TScanCounters("TestScript"), nullptr);
        UNIT_ASSERT(counters.RegisterSteps({}).empty());
        const auto first = counters.RegisterSteps({ MakeStep("DELETION"), MakeStep("SNAPSHOT") });
        UNIT_ASSERT_VALUES_EQUAL(first.size(), 2);
        const auto reverse = counters.RegisterSteps({ MakeStep("SNAPSHOT"), MakeStep("DELETION") });
        UNIT_ASSERT_VALUES_EQUAL(reverse.size(), 2);
        counters.AddStepReadBytes(first[0], 1);
        counters.AddStepReadBytes(first[1], 2);
        counters.AddStepReadBytes(reverse[0], 4);
        counters.AddStepReadBytes(reverse[1], 8);

        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 3);
        std::vector<TString> firstOrder;
        std::vector<TString> reverseOrder;
        for (const auto& step : stats) {
            const ui64 bytes = step.GetReadBytes().GetSum();
            if (bytes & 3) {
                firstOrder.push_back(step.GetName());
            }
            if (bytes & 12) {
                reverseOrder.push_back(step.GetName());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(firstOrder, (std::vector<TString>{ "DELETION", "SNAPSHOT" }));
        UNIT_ASSERT_VALUES_EQUAL(reverseOrder, (std::vector<TString>{ "SNAPSHOT", "DELETION" }));

        const auto subsequence = counters.RegisterSteps({ MakeStep("SNAPSHOT"), MakeStep("DELETION") });
        UNIT_ASSERT_VALUES_EQUAL(subsequence.size(), 2);
        counters.AddStepReadBytes(subsequence[1], 16);
        const auto after = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(after.size(), 3);
        for (size_t i = 0; i < stats.size(); ++i) {
            const ui64 bytes = stats[i].GetReadBytes().GetSum();
            UNIT_ASSERT_VALUES_EQUAL(after[i].GetReadBytes().GetSum(), bytes + ((bytes & 8) ? 16 : 0));
        }
    }

    Y_UNIT_TEST(StepStatisticsConcurrentRegistrationAndUpdates) {
        constexpr size_t iterations = 100;
        const NKikimr::NColumnShard::TConcreteScanCounters counters(NKikimr::NColumnShard::TScanCounters("TestScript"), nullptr);
        const auto copy = counters;
        std::barrier start(2);
        const auto record = [&](const auto& scanCounters, bool& consistent) {
            start.arrive_and_wait();
            for (size_t i = 0; i < iterations; ++i) {
                const auto handles = scanCounters.RegisterSteps({ MakeStep("DELETION") });
                if (handles.size() != 1) {
                    consistent = false;
                    return;
                }
                scanCounters.RecordStepExecution(handles.front(), TDuration::MicroSeconds(1), 1, std::nullopt, std::nullopt, std::nullopt);
                const auto stats = scanCounters.GetStepStats();
                if (stats.size() != 1 || stats.front().GetCalls() != stats.front().GetInputRows().GetCount()) {
                    consistent = false;
                    return;
                }
            }
        };
        bool firstConsistent = true;
        bool secondConsistent = true;
        std::thread worker([&] {
            record(copy, secondConsistent);
        });
        record(counters, firstConsistent);
        worker.join();
        UNIT_ASSERT(firstConsistent);
        UNIT_ASSERT(secondConsistent);
        const auto stats = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.front().GetCalls(), 2 * iterations);
        UNIT_ASSERT_VALUES_EQUAL(stats.front().GetActiveTimeUs(), 2 * iterations);
        UNIT_ASSERT_VALUES_EQUAL(stats.front().GetInputRows().GetSum(), 2 * iterations);
    }
}

Y_UNIT_TEST_SUITE(TestScanStatsSnapshot) {
    Y_UNIT_TEST(SnapshotIncludesUpdatesFromCopies) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        const auto copy = counters;
        UNIT_ASSERT(counters.GetStepStats().empty());

        const auto handles = copy.RegisterSteps({ MakeReserveStep(), MakeStep("PREDICATE") });
        const auto registered = counters.GetStepStats();
        UNIT_ASSERT_VALUES_EQUAL(registered.size(), 2);
        UNIT_ASSERT(!registered[0].GetReserveMemory().HasRequestedBytes());

        copy.AddStepRequestedBytes(handles[0], 0);
        copy.RecordStepExecution(handles[0], TDuration::MicroSeconds(7), 0, std::nullopt, 13, 17);
        copy.AddStepWait(handles[0], TDuration::MicroSeconds(11));
        copy.AddStepReadBytes(handles[0], 19);
        copy.RecordStepExecution(handles[1], TDuration::MicroSeconds(1), 2, 1, std::nullopt, std::nullopt);
        const auto snapshot = counters.GetStepStats();
        const auto& step = snapshot[0];
        UNIT_ASSERT_VALUES_EQUAL(step.GetName(), "reserve");
        UNIT_ASSERT(step.GetReserveMemory().HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(step.GetReserveMemory().GetRequestedBytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 7);
        UNIT_ASSERT_VALUES_EQUAL(step.GetWaitTimeUs(), 11);
        UNIT_ASSERT_VALUES_EQUAL(step.GetInputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(step.GetInputRows().GetSum(), 0);
        UNIT_ASSERT(!step.HasOutputRows());
        UNIT_ASSERT_VALUES_EQUAL(step.GetInputBytes().GetSum(), 13);
        UNIT_ASSERT_VALUES_EQUAL(step.GetOutputBytes().GetSum(), 17);
        UNIT_ASSERT_VALUES_EQUAL(step.GetReadBytes().GetSum(), 19);
        UNIT_ASSERT_VALUES_EQUAL(snapshot[1].GetName(), "PREDICATE");
        UNIT_ASSERT_VALUES_EQUAL(snapshot[1].GetDetailsCase(), TStep::DETAILS_NOT_SET);
        UNIT_ASSERT_VALUES_EQUAL(snapshot[1].GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(registered[0].GetCalls(), 0);
    }

    Y_UNIT_TEST(ConcurrentWritesAppearInCumulativeSnapshots) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        const auto copy = counters;
        const auto handle = counters.RegisterSteps({ MakeStep("step") }).front();

        constexpr ui64 Iterations = 100;
        std::barrier start(2);
        std::thread worker([&] {
            start.arrive_and_wait();
            for (ui64 i = 0; i < Iterations; ++i) {
                copy.RecordStepExecution(handle, TDuration::MicroSeconds(1), 1, std::nullopt, std::nullopt, std::nullopt);
            }
        });

        start.arrive_and_wait();
        ui64 observedCalls = 0;
        bool consistent = true;
        const auto take = [&] {
            const auto snapshot = counters.GetStepStats();
            const auto& stats = snapshot[0];
            const auto calls = stats.GetCalls();
            consistent &= calls >= observedCalls && calls == stats.GetInputRows().GetCount();
            observedCalls = calls;
        };
        for (ui64 i = 0; i < Iterations; ++i) {
            take();
        }
        worker.join();
        take();
        UNIT_ASSERT(consistent);
        UNIT_ASSERT_VALUES_EQUAL(observedCalls, Iterations);
    }
}
