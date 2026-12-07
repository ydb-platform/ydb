#include <ydb/core/tx/columnshard/counters/scan.h>
#include <ydb/core/tx/columnshard/engines/metadata_accessor.h>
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
NColumnShard::TScanStats RequireStepStats(const NColumnShard::TConcreteScanCounters& counters) {
    return counters.GetStepStats().value();
}

const NColumnShard::TMetastep& FindMetastep(const NColumnShard::TScanStats& snapshot, NColumnShard::EMetastepKind kind) {
    for (const auto& metastep : snapshot.GetMetasteps()) {
        if (metastep.GetKind() == kind) {
            return metastep;
        }
    }
    ythrow yexception() << "Missing metastep " << static_cast<int>(kind);
}

const NColumnShard::TStep& FindStep(const NColumnShard::TScanStats& snapshot, NColumnShard::EMetastepKind kind, TStringBuf name) {
    for (const auto& step : FindMetastep(snapshot, kind).GetSteps()) {
        if (step.GetName() == name) {
            return step;
        }
    }
    ythrow yexception() << "Missing step " << name;
}

NColumnShard::TStep MakeStep(const char* name) {
    NColumnShard::TStep step;
    step.SetName(name);
    return step;
}

NColumnShard::TStep MakeReserveStep() {
    auto step = MakeStep("ALLOCATE_MEMORY::FILTER");
    step.MutableReserveMemory();
    return step;
}

void RecordExecution(const NColumnShard::TConcreteScanCounters& counters, const NCommon::IFetchingStep& step, std::optional<ui64> inputRows = {},
    std::optional<ui64> outputRows = {}) {
    auto description = MakeStep(step.GetName().c_str());
    step.BuildStatisticsDetails(description, nullptr);
    counters.AddStepExecution(step.GetMetastepKind(), description, TDuration::MicroSeconds(1), inputRows, outputRows);
}

NColumnShard::TStep MakeAssembleStep(std::initializer_list<std::pair<ui32, const char*>> columns) {
    auto step = MakeStep("ASSEMBLER::LAST");
    auto* details = step.MutableAssemble();
    for (const auto& [id, name] : columns) {
        auto* column = details->AddColumns();
        column->SetId(id);
        column->SetName(name);
    }
    return step;
}

NColumnShard::TStep MakeBuildResultStep(std::optional<ui64> startIndex = {}, ui64 recordsCount = 0) {
    auto step = MakeStep("BUILD_RESULT");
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
        using namespace NKikimr::NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("c0", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 1, NTable::TColumn("c1", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 2, NTable::TColumn("c2", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        builder.AddFetchingStep(std::vector<ui32>{ 1 }, EStage::Fetching, FETCH_COLUMNS);
        builder.AddFetchingStep(std::vector<ui32>{ 1, 2 }, EStage::Fetching, FETCH_COLUMNS);
        builder.AddAssembleStep(std::vector<ui32>{ 1, 2 }, "LAST", EStage::Fetching, false, FETCH_COLUMNS);

        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto script = std::move(builder).Build();
        for (ui32 i = 0; i < 2; ++i) {
            RecordExecution(counters, *script->GetStep(i));
        }
        const auto stats = RequireStepStats(counters);
        const auto& metastep = FindMetastep(stats, FETCH_COLUMNS);
        UNIT_ASSERT_VALUES_EQUAL(metastep.StepsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(2).GetCalls(), 0);
        UNIT_ASSERT(!metastep.GetSteps(2).HasOutputRows());
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(0).GetName(), script->GetStep(0)->GetName());
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(1).GetName(), script->GetStep(1)->GetName());
        const auto& fetched = metastep.GetSteps(1).GetFetchColumns();
        UNIT_ASSERT_VALUES_EQUAL(fetched.ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetched.GetColumns(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fetched.GetColumns(1).GetId(), 2);

        RecordExecution(counters, *script->GetStep(2), 10, 5);
        const auto updated = RequireStepStats(counters);
        const auto& assembleStep = FindStep(updated, FETCH_COLUMNS, "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetName(), script->GetStep(2)->GetName());
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetOutputRows().GetSum(), 5);
        const auto& assembled = assembleStep.GetAssemble();
        UNIT_ASSERT_VALUES_EQUAL(assembled.ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(0).GetId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assembled.GetColumns(1).GetId(), 2);
        UNIT_ASSERT(assembled.GetColumns(0).GetName().empty());
        UNIT_ASSERT(assembled.GetColumns(1).GetName().empty());
    }

    Y_UNIT_TEST(UnprofiledScriptHasUnspecifiedMetasteps) {
        using namespace NKikimr::NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("c0", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        builder.AddFetchingStep(std::vector<ui32>{ 0 }, EStage::Fetching);

        const auto script = std::move(builder).Build();
        UNIT_ASSERT(script->GetStep(0)->GetMetastepKind() == UNSPECIFIED);
        UNIT_ASSERT(script->GetStep(1)->GetMetastepKind() == UNSPECIFIED);
    }

    Y_UNIT_TEST(DeletionAndPkShareFetchInputCounters) {
        using namespace NKikimr::NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("pk", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 1, NTable::TColumn("deleted", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        const NCommon::TColumnsSetIds deletion(std::vector<ui32>{ 1 });
        const NCommon::TColumnsSetIds predicate(std::vector<ui32>{ 0 });
        builder.AddFetchingStep(deletion, EStage::Filter, FETCH_FILTER_INPUTS);
        builder.AddFetchingStep(predicate, EStage::Filter, FETCH_FILTER_INPUTS);
        builder.AddAssembleStep(deletion, "SPEC_DELETION", EStage::Filter, false, DELETION_FILTER);
        builder.AddStep(std::make_shared<NSimple::TDeletionFilter>(DELETION_FILTER));
        builder.AddAssembleStep(predicate, "PREDICATE", EStage::Filter, false, PK_FILTER);
        builder.AddStep(std::make_shared<NSimple::TPredicateFilter>(PK_FILTER));

        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto script = std::move(builder).Build();
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(3)->GetName(), "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(0)->GetName(), "ALLOCATE_MEMORY::FILTER");
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(4)->GetName(), "ALLOCATE_MEMORY::FILTER");
        for (ui32 i = 0; i < 7; ++i) {
            RecordExecution(counters, *script->GetStep(i));
        }

        const auto stats = RequireStepStats(counters);
        const auto& inputs = FindMetastep(stats, FETCH_FILTER_INPUTS);
        UNIT_ASSERT_VALUES_EQUAL(inputs.StepsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(0).GetName(), "ALLOCATE_MEMORY::FILTER");
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(0).GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(1).GetName(), "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(1).GetFetchColumns().ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(stats, DELETION_FILTER, "ALLOCATE_MEMORY::FILTER").GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(stats, DELETION_FILTER, "ASSEMBLER::SPEC_DELETION").GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(stats, PK_FILTER, "ALLOCATE_MEMORY::FILTER").GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(stats, PK_FILTER, "ASSEMBLER::PREDICATE").GetCalls(), 1);
    }

    Y_UNIT_TEST(StepDetailsMergeAcrossScripts) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        counters.AddStepExecution(FETCH_COLUMNS, MakeAssembleStep({ { 1, "c1" }, { 2, "c2" } }), TDuration::MicroSeconds(1));
        const auto before = RequireStepStats(counters);
        counters.AddStepExecution(FETCH_COLUMNS, MakeAssembleStep({ { 2, "c2" }, { 3, "c3" } }), TDuration::MicroSeconds(2));

        const auto stats = RequireStepStats(counters);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(before, FETCH_COLUMNS, "ASSEMBLER::LAST").GetAssemble().ColumnsSize(), 2);
        const auto& step = FindStep(stats, FETCH_COLUMNS, "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(step.GetName(), "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
        const auto& assembled = step.GetAssemble();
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
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        counters.AddStepWait(BUILD_RESULT, "BUILD_RESULT", TDuration::MicroSeconds(1));
        counters.AddStepExecution(BUILD_RESULT, MakeBuildResultStep(1, 5), TDuration::MicroSeconds(1), {}, 5);
        counters.AddStepExecution(BUILD_RESULT, MakeBuildResultStep(3, 2), TDuration::MicroSeconds(1), {}, 2);

        const auto stats = RequireStepStats(counters);
        const auto& step = FindStep(stats, BUILD_RESULT, "BUILD_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(step.GetOutputRows().GetSum(), 7);
        const auto& details = step.GetBuildResult();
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
        auto reserve = std::make_shared<NCommon::TAllocateMemoryStep>(columns, NCommon::EMemType::Blob, EStage::Filter, FETCH_FILTER_INPUTS);
        reserve->AddAllocation(columns, NCommon::EMemType::Raw);
        reserve->AddAllocation(columns, NCommon::EMemType::RawSequential);
        builder.AddStep(reserve);

        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto script = std::move(builder).Build();
        const auto allocation = script->GetStep(0);
        RecordExecution(counters, *allocation);
        const auto stats = RequireStepStats(counters);
        const auto& step = FindStep(stats, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER");
        const std::vector<TString> expectedTypes = { "Blob", "Raw", "RawSequential" };
        const auto checkTypes = [&](const TReserveMemoryDetails& details) {
            UNIT_ASSERT_VALUES_EQUAL(details.StagesSize(), 1);
            const auto& types = details.GetStages(0).GetMemoryTypes();
            UNIT_ASSERT_VALUES_EQUAL((std::vector<TString>{ types.begin(), types.end() }), expectedTypes);
        };
        checkTypes(step.GetReserveMemory());
        UNIT_ASSERT(!step.GetReserveMemory().HasRequestedBytes());

        counters.AddStepRequestedBytes(allocation->GetMetastepKind(), allocation->GetName(), 0);
        const auto measuredZero = RequireStepStats(counters);
        const auto& zero = FindStep(measuredZero, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory();
        UNIT_ASSERT(zero.HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(zero.GetRequestedBytes(), 0);
        counters.AddStepRequestedBytes(allocation->GetMetastepKind(), allocation->GetName(), 7);
        counters.AddStepRequestedBytes(allocation->GetMetastepKind(), allocation->GetName(), 3);
        RecordExecution(counters, *allocation);
        const auto updated = RequireStepStats(counters);
        const auto& details = FindStep(updated, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory();
        UNIT_ASSERT_VALUES_EQUAL(details.GetRequestedBytes(), 10);
        checkTypes(details);
    }

    Y_UNIT_TEST(StepDetailsConcurrentUpdates) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto unmeasured = RequireStepStats(counters);
        const auto recordBytes = [&](ui64 bytes) {
            counters.AddStepRequestedBytes(FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER", bytes);
        };
        recordBytes(0);
        const auto measuredZero = RequireStepStats(counters);

        constexpr ui64 Iterations = 100;
        const auto recordRequests = [&](ui64 bytes) {
            for (ui64 i = 0; i < Iterations; ++i) {
                recordBytes(bytes);
            }
        };
        std::thread worker(recordRequests, 3);
        recordRequests(2);
        worker.join();

        const auto stats = RequireStepStats(counters);
        UNIT_ASSERT(!FindStep(unmeasured, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory().HasRequestedBytes());
        const auto& zero = FindStep(measuredZero, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory();
        UNIT_ASSERT(zero.HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(zero.GetRequestedBytes(), 0);
        const auto& updated = FindStep(stats, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory();
        UNIT_ASSERT(updated.HasRequestedBytes());
        UNIT_ASSERT_VALUES_EQUAL(updated.GetRequestedBytes(), 5 * Iterations);
    }

    Y_UNIT_TEST(StepStatisticsAggregateAcrossCopies) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto copy = counters;
        const auto fetch = MakeStep("FETCHING_COLUMNS");

        counters.AddStepExecution(SHARDING_FILTER, fetch, TDuration::MicroSeconds(2), 0, std::nullopt, 30, 10);
        counters.AddStepExecution(FETCH_FILTER_INPUTS, fetch, TDuration::MicroSeconds(3), std::nullopt, 0);
        const auto before = RequireStepStats(counters);
        copy.AddStepExecution(SHARDING_FILTER, fetch, TDuration::MicroSeconds(4), std::nullopt, std::nullopt, 5, 0);
        copy.AddStepWait(SHARDING_FILTER, fetch.GetName(), TDuration::MicroSeconds(11));
        copy.AddStepReadBytes(FETCH_FILTER_INPUTS, fetch.GetName(), 13);

        counters.CountersForStep("DELETION").RawBytesRead->Add(17);
        UNIT_ASSERT_VALUES_EQUAL(counters.ReadStepsCounters().at("DELETION").RawBytesRead, 17);

        const auto stats = RequireStepStats(counters);
        const auto& firstStats = FindStep(stats, SHARDING_FILTER, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetName(), "FETCHING_COLUMNS");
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
        const auto& secondStats = FindStep(stats, FETCH_FILTER_INPUTS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetName(), "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetOutputRows().GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetReadBytes().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetReadBytes().GetSum(), 13);

        const auto& beforeSharding = FindStep(before, SHARDING_FILTER, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(beforeSharding.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(beforeSharding.GetWaitTimeUs(), 0);
        UNIT_ASSERT(!FindStep(before, FETCH_FILTER_INPUTS, "FETCHING_COLUMNS").HasReadBytes());
    }

    Y_UNIT_TEST(StepStatisticsPreserveCanonicalOrder) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        counters.AddStepWait(BUILD_RESULT, "BUILD_RESULT", TDuration::MicroSeconds(1));
        const auto before = RequireStepStats(counters);
        counters.AddStepWait(BUILD_RESULT, "PREPARE_RESULT", TDuration::MicroSeconds(1));
        counters.AddStepWait(BUILD_RESULT, "BUILD_STAGE_RESULT", TDuration::MicroSeconds(1));
        counters.AddStepWait(PREPARE_SOURCE, "DETECT_IN_MEM_FLAG", TDuration::MicroSeconds(1));
        counters.AddStepWait(PREPARE_SOURCE, "INITIALIZE_SOURCE", TDuration::MicroSeconds(1));
        counters.AddStepExecution(BUILD_RESULT, MakeBuildResultStep(), TDuration::MicroSeconds(1));

        const auto stats = RequireStepStats(counters);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(before, BUILD_RESULT, "BUILD_RESULT").GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(before, BUILD_RESULT, "BUILD_STAGE_RESULT").GetWaitTimeUs(), 0);
        const auto& source = FindMetastep(stats, PREPARE_SOURCE);
        UNIT_ASSERT_VALUES_EQUAL(source.StepsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(source.GetSteps(0).GetName(), "INITIALIZE_SOURCE");
        UNIT_ASSERT_VALUES_EQUAL(source.GetSteps(1).GetName(), "DETECT_IN_MEM_FLAG");
        const auto& result = FindMetastep(stats, BUILD_RESULT);
        UNIT_ASSERT_VALUES_EQUAL(result.StepsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(0).GetName(), "BUILD_STAGE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(1).GetName(), "PREPARE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(2).GetName(), "BUILD_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(0).GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(1).GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(2).GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSteps(2).GetWaitTimeUs(), 1);
    }

    Y_UNIT_TEST(StepStatisticsConcurrentFirstUpdates) {
        using namespace NKikimr::NColumnShard;
        constexpr size_t iterations = 100;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto copy = counters;
        std::barrier start(2);
        const auto record = [&](const auto& scanCounters, bool& consistent) {
            start.arrive_and_wait();
            for (size_t i = 0; i < iterations; ++i) {
                scanCounters.AddStepExecution(DELETION_FILTER, MakeStep("DELETION"), TDuration::MicroSeconds(1), 1);
                const auto stats = RequireStepStats(scanCounters);
                const auto& step = FindStep(stats, DELETION_FILTER, "DELETION");
                if (step.GetCalls() != step.GetInputRows().GetCount()) {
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
        const auto stats = RequireStepStats(counters);
        const auto& step = FindStep(stats, DELETION_FILTER, "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2 * iterations);
        UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 2 * iterations);
        UNIT_ASSERT_VALUES_EQUAL(step.GetInputRows().GetSum(), 2 * iterations);
    }
}

Y_UNIT_TEST_SUITE(TestScanStatsSnapshot) {
    Y_UNIT_TEST(DisabledReadersDoNotExposeReports) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters disabled(TScanCounters("TestScript"), nullptr, std::nullopt);
        const TConcreteScanCounters plain(TScanCounters("TestScript"), nullptr, EReaderClass::Plain);
        UNIT_ASSERT(!disabled.HasStepStats());
        UNIT_ASSERT(!disabled.GetStepStats());
        UNIT_ASSERT(!plain.HasStepStats());
        UNIT_ASSERT(!plain.GetStepStats());
    }

    Y_UNIT_TEST(FreshSnapshotContainsCanonicalReport) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);

        const struct {
            EMetastepKind Kind;
            std::initializer_list<std::pair<const char*, TStep::DetailsCase>> Steps;
        } metasteps[] = {
            { PREPARE_SOURCE, { { "INITIALIZE_SOURCE", TStep::DETAILS_NOT_SET }, { "DETECT_IN_MEM_FLAG", TStep::DETAILS_NOT_SET } } },
            { SHARDING_FILTER, { { "ALLOCATE_MEMORY::FILTER", TStep::kReserveMemory }, { "FETCHING_COLUMNS", TStep::kFetchColumns },
                                   { "ASSEMBLER::SPEC_SHARDING", TStep::kAssemble }, { "SHARDING", TStep::kShardingFilter } } },
            { FETCH_FILTER_INPUTS, { { "ALLOCATE_MEMORY::FILTER", TStep::kReserveMemory }, { "FETCHING_COLUMNS", TStep::kFetchColumns } } },
            { DELETION_FILTER, { { "ALLOCATE_MEMORY::FILTER", TStep::kReserveMemory }, { "ASSEMBLER::SPEC_DELETION", TStep::kAssemble },
                                   { "DELETION", TStep::kDeletionFilter } } },
            { PK_FILTER, { { "ALLOCATE_MEMORY::FILTER", TStep::kReserveMemory }, { "ASSEMBLER::PREDICATE", TStep::kAssemble },
                             { "PREDICATE", TStep::kPKFilter } } },
            { CONFLICT_CHECK, { { "CONFLICT_DETECTOR", TStep::DETAILS_NOT_SET } } },
            { DUPLICATE_FILTER, { { "DUPLICATE", TStep::DETAILS_NOT_SET } } },
            { PROGRAM, { { "PROGRAM_EXECUTION", TStep::DETAILS_NOT_SET } } },
            { FETCH_COLUMNS, { { "ALLOCATE_MEMORY::FETCHING", TStep::kReserveMemory }, { "FETCHING_COLUMNS", TStep::kFetchColumns },
                                 { "ASSEMBLER::LAST", TStep::kAssemble } } },
            { BUILD_RESULT, { { "BUILD_STAGE_RESULT", TStep::DETAILS_NOT_SET }, { "PREPARE_RESULT", TStep::kPrepareResult },
                                { "BUILD_RESULT", TStep::kBuildResult } } },
        };

        const TConcreteScanCounters trivial(TScanCounters("TestScript"), nullptr, EReaderClass::Trivial);
        UNIT_ASSERT(counters.HasStepStats());
        UNIT_ASSERT(trivial.HasStepStats());
        const auto snapshot = RequireStepStats(counters);
        UNIT_ASSERT_VALUES_EQUAL(RequireStepStats(trivial).SerializeAsString(), snapshot.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(snapshot.MetastepsSize(), std::size(metasteps));
        for (size_t i = 0; i < std::size(metasteps); ++i) {
            const auto& expected = metasteps[i];
            const auto& metastep = snapshot.GetMetasteps(i);
            UNIT_ASSERT(metastep.GetKind() == expected.Kind);
            UNIT_ASSERT_VALUES_EQUAL(metastep.StepsSize(), expected.Steps.size());
            size_t index = 0;
            for (const auto& [name, details] : expected.Steps) {
                const auto& step = metastep.GetSteps(index++);
                UNIT_ASSERT_VALUES_EQUAL(step.GetName(), name);
                UNIT_ASSERT(step.GetDetailsCase() == details);
                UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 0);
                UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 0);
                UNIT_ASSERT_VALUES_EQUAL(step.GetWaitTimeUs(), 0);
                UNIT_ASSERT(!step.HasInputRows());
                UNIT_ASSERT(!step.HasOutputRows());
                UNIT_ASSERT(!step.HasInputBytes());
                UNIT_ASSERT(!step.HasOutputBytes());
                UNIT_ASSERT(!step.HasReadBytes());
            }
        }

        counters.AddStepWait(SHARDING_FILTER, "SHARDING", TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(RequireStepStats(counters).SerializeAsString(), snapshot.SerializeAsString());
    }

    Y_UNIT_TEST(SnapshotIncludesUpdatesFromCopies) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto copy = counters;
        const auto before = RequireStepStats(counters);
        UNIT_ASSERT(!FindStep(before, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").HasReadBytes());

        const auto reserve = MakeReserveStep();
        copy.AddStepReadBytes(FETCH_FILTER_INPUTS, reserve.GetName(), 19);
        const auto async = RequireStepStats(counters);
        const auto& pending = FindStep(async, FETCH_FILTER_INPUTS, reserve.GetName());
        UNIT_ASSERT_VALUES_EQUAL(pending.GetName(), reserve.GetName());
        UNIT_ASSERT_VALUES_EQUAL(pending.GetReadBytes().GetSum(), 19);
        UNIT_ASSERT(pending.HasReserveMemory());
        UNIT_ASSERT(!pending.GetReserveMemory().HasRequestedBytes());

        copy.AddStepRequestedBytes(FETCH_FILTER_INPUTS, reserve.GetName(), 0);
        copy.AddStepWait(FETCH_FILTER_INPUTS, reserve.GetName(), TDuration::MicroSeconds(11));
        copy.AddStepExecution(FETCH_FILTER_INPUTS, reserve, TDuration::MicroSeconds(7), 0, std::nullopt, 13, 17);
        copy.AddStepExecution(PK_FILTER, MakeStep("PREDICATE"), TDuration::MicroSeconds(1), 2, 1);
        const auto snapshot = RequireStepStats(counters);
        const auto& step = FindStep(snapshot, FETCH_FILTER_INPUTS, reserve.GetName());
        UNIT_ASSERT_VALUES_EQUAL(step.GetName(), "ALLOCATE_MEMORY::FILTER");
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
        const auto& predicateStep = FindStep(snapshot, PK_FILTER, "PREDICATE");
        UNIT_ASSERT_VALUES_EQUAL(predicateStep.GetName(), "PREDICATE");
        UNIT_ASSERT(predicateStep.HasPKFilter());
        UNIT_ASSERT_VALUES_EQUAL(predicateStep.GetPKFilter().ColumnsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(predicateStep.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetCalls(), 0);
    }

    Y_UNIT_TEST(ConcurrentWritesAppearInCumulativeSnapshots) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        const auto copy = counters;
        const auto deletion = MakeStep("DELETION");

        constexpr ui64 Iterations = 100;
        std::barrier start(2);
        std::thread worker([&] {
            start.arrive_and_wait();
            for (ui64 i = 0; i < Iterations; ++i) {
                copy.AddStepExecution(DELETION_FILTER, deletion, TDuration::MicroSeconds(1), 1);
            }
        });

        start.arrive_and_wait();
        ui64 observedCalls = 0;
        bool consistent = true;
        const auto take = [&] {
            const auto snapshot = RequireStepStats(counters);
            const auto& stats = FindStep(snapshot, DELETION_FILTER, "DELETION");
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
