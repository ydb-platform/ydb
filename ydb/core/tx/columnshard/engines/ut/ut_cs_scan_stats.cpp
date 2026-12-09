#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/counters/storage.h>
#include <ydb/core/tx/columnshard/column_fetching/manager.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/counters/scan.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>
#include <ydb/core/tx/columnshard/engines/metadata_accessor.h>
#include <ydb/core/tx/columnshard/engines/reader/common/description.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/constructor/read_metadata.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/iterator/context.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/iterator/source.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <reader/common_reader/iterator/constructor.h>
#include <reader/common_reader/iterator/fetch_steps.h>
#include <reader/common_reader/iterator/fetching.h>
#include <reader/simple_reader/iterator/fetching.h>
#include <reader/trivial_reader/iterator/fetching.h>
#include <scheme/versions/snapshot_scheme.h>
#include <scheme/versions/versioned_index.h>
#include <util/datetime/base.h>

#include <initializer_list>

using namespace NKikimr;
using namespace NKikimr::NOlap;
using namespace NKikimr::NOlap::NReader;

namespace {
std::shared_ptr<TReadContext> MakeReadContext(
    NActors::TTestActorRuntimeBase& runtime, NActors::TActorId edge, const std::shared_ptr<const TVersionedIndex>& index) {
    TReadDescription description(0, TSnapshot(1, 1), ERequestSorting::NONE, false, EReaderClass::Trivial,
        std::make_shared<TUserTableAccessor>("test", NColumnShard::TUnifiedPathId::BuildValid(TInternalPathId::FromRawValue(1),
                                                         NColumnShard::TSchemeShardLocalPathId::FromRawValue(1))), std::nullopt);
    description.SetScanCursor(nullptr);
    auto metadata = std::make_shared<NTrivial::TReadMetadata>(index, description);
    metadata->SetPKRangesFilter(description.PKRangesFilter);
    metadata->SetRequestedLimit(1);

    runtime.GetLogSettings(0)->Append(
        NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX, [](NActors::NLog::EComponent component) -> const TString& {
            return NKikimrServices::EServiceKikimr_Name(component);
        });
    return std::make_shared<TReadContext>(TTestStoragesManager::GetInstance(),
        std::make_shared<NDataAccessorControl::TActorAccessorsManager>(edge), std::make_shared<NColumnFetching::TColumnDataManager>(edge),
        NColumnShard::TConcreteScanCounters(NColumnShard::TScanCounters(), nullptr, EReaderClass::Trivial), metadata, edge, edge,
        TComputeShardingPolicy(), 0, NConveyorComposite::TCPULimitsConfig(), nullptr);
}

constexpr ui32 ProbeColumnId = 1;
constexpr ui32 ProbeRows = 10;

void WaitForMonotonicTick() {
    const auto start = TMonotonic::Now();
    while (TMonotonic::Now() == start) {
        Sleep(TDuration::MicroSeconds(1));
    }
}

std::shared_ptr<TVersionedIndex> MakeProbeIndex() {
    NTable::TColumn column("pk", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), "");
    column.KeyOrder = 0;
    auto indexCache = std::make_shared<TObjectCache<TSchemaVersionId, TIndexInfo>>();
    auto info = TIndexInfo::BuildDefault(1, TTestStoragesManager::GetInstance(), { { ProbeColumnId, column } }, { ProbeColumnId });
    auto index = std::make_shared<TVersionedIndex>();
    index->AddIndex(TSnapshot(1, 1), indexCache->GetOrInsert(TSchemaVersionId(1, 1), std::move(info)));
    return index;
}

class TResumeProbeStep: public NCommon::IFetchingStep {
    TConclusion<NCommon::TExecutionResult> DoExecuteInplace(NCommon::IDataSource&, const NCommon::TFetchingScriptCursor&) const override {
        return NCommon::TExecutionResult::Done();
    }

public:
    TResumeProbeStep()
        : IFetchingStep("BUILD_STAGE_RESULT", NColumnShard::BUILD_RESULT)
    {
    }
};

class TInMemoryReadAction: public IBlobsReadingAction {
    void DoStartReading(THashSet<TBlobRange>&& ranges) override {
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 1);
        const auto& range = *ranges.begin();
        WaitForMonotonicTick();
        const auto& context = NActors::TActivationContext::AsActorContext();
        context.Send(context.SelfID,
            new NBlobCache::TEvBlobCache::TEvReadBlobRangeResult(range, NKikimrProto::OK, TString(range.Size, 'x'), "", false, GetStorageId()));
    }

    THashMap<TBlobRange, std::vector<TBlobRange>> GroupBlobsForOptimization(std::vector<TBlobRange>&& ranges) const override {
        return TBlobsGlueing::GroupRanges(std::move(ranges), TBlobsGlueing::TSequentialGluePolicy());
    }

public:
    TInMemoryReadAction(const TString& storageId, const TBlobRange& range)
        : IBlobsReadingAction(storageId)
    {
        NBlobOperations::TStorageCounters storageCounters("TestScanStats");
        SetCounters(storageCounters.GetConsumerCounter(NBlobOperations::EConsumer::SCAN)->GetReadCounters());
        AddRange(range);
    }
};

class TInMemoryScanSource: public NTrivial::TPortionDataSource {
    NCommon::TExecutionResult DoStartFetchingColumns(const NCommon::TFetchingScriptCursor& cursor, const NCommon::TColumnsSetIds&) override {
        WaitForMonotonicTick();
        const auto& record = GetPortionAccessor().GetRecordsVerified().front();
        const auto range = RestoreBlobRange(record.GetBlobRange());
        std::vector<std::shared_ptr<IBlobsReadingAction>> actions{ std::make_shared<TInMemoryReadAction>(
            GetColumnStorageId(record.GetColumnId()), range) };
        return NCommon::TExecutionResult::Pending(std::make_shared<NCommon::TBlobsFetcherTask::TStartJob>(actions, cursor, "TestScanStats"));
    }

public:
    using NTrivial::TPortionDataSource::TPortionDataSource;
};

template <class TSource = NTrivial::TPortionDataSource>
std::shared_ptr<TSource> MakeProbeSource(const std::shared_ptr<TReadContext>& readContext, ui32 sourceId, ui32 blobBytes) {
    auto portion = NTest::MakeTestCompactedPortion(TInternalPathId::FromRawValue(1), sourceId, 1, 2, ProbeRows, TSnapshot(1, 1), std::nullopt);
    auto column = TColumnRecord::TTestInstanceBuilder::Build(ProbeColumnId, 0, 0, blobBytes, ProbeRows, ProbeRows * sizeof(ui64));
    column.RegisterBlobIdx(0);
    const TUnifiedBlobId blobId(1, TLogoBlobID(100500, 1, sourceId, 1, blobBytes, 0));
    auto accessor = std::make_shared<TPortionDataAccessor>(
        portion, std::vector<TUnifiedBlobId>{ blobId }, std::vector<TColumnRecord>{ column }, std::vector<TIndexChunk>{}, false);
    auto special = std::make_shared<NTrivial::TSpecialReadContext>(readContext);
    auto source = std::make_shared<TSource>(sourceId, portion, special, false);
    source->InitStageData(std::make_unique<NCommon::TFetchedData>(false, source->GetRecordsCountOptional()));
    source->SetPortionAccessor(std::move(accessor));
    return source;
}

std::shared_ptr<NCommon::IAsyncJob> RunUntilPending(NCommon::IDataSource& source, NCommon::TFetchingScriptBuilder&& builder) {
    NCommon::TFetchingScriptCursor cursor(std::move(builder).Build(), 0);
    source.StartAsyncSection();
    auto result = cursor.Execute(source);
    UNIT_ASSERT(result.IsSuccess());
    UNIT_ASSERT(result->IsPending());
    auto job = std::dynamic_pointer_cast<NCommon::IAsyncJob>(result->ExtractPendingJob());
    UNIT_ASSERT(job);
    return job;
}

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

std::shared_ptr<ISnapshotSchema> MakeTestSchema(THashMap<ui32, NTable::TColumn> columns, const std::vector<ui32> pkIds = { 0 }) {
    for (ui64 i = 0; i < pkIds.size(); ++i) {
        TValidator::CheckNotNull(columns.FindPtr(pkIds[i]))->KeyOrder = i;
    }

    auto cache = std::make_shared<TSchemaObjectsCache>();
    TIndexInfo info = TIndexInfo::BuildDefault(1, TTestStoragesManager::GetInstance(), columns, pkIds);
    return std::make_shared<TSnapshotSchema>(cache->GetOrInsertIndexInfo(std::move(info)), TSnapshot(1, 1));
}
}   // namespace

Y_UNIT_TEST_SUITE(TestStatsBuilding) {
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
}

Y_UNIT_TEST_SUITE(TestStepStatsCollecting) {
    Y_UNIT_TEST(BlobReadCompletionsAggregateAcrossSources) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        const auto readContext = MakeReadContext(runtime, edge, index);
        const auto& counters = readContext->GetCounters();
        constexpr ui32 firstBlobSize = 8;
        constexpr ui32 secondBlobSize = 13;

        const auto runScript = [&](ui32 sourceId, ui32 blobBytes, bool withPredicate) {
            runtime.RunCall([&]() {
                auto source = MakeProbeSource<TInMemoryScanSource>(readContext, sourceId, blobBytes);
                auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
                const NCommon::TColumnsSetIds columns(std::vector<ui32>{ ProbeColumnId });
                builder.AddStep(std::make_shared<NCommon::TColumnBlobsFetchingStep>(columns, FETCH_COLUMNS));
                if (withPredicate) {
                    builder.AddStep(std::make_shared<NTrivial::TPredicateFilter>(PK_FILTER));
                }
                builder.AddStep(std::make_shared<TResumeProbeStep>());
                auto job = RunUntilPending(*source, std::move(builder));
                job->Start(std::make_unique<NCommon::TDataSourceLease>(std::move(source)));
                return true;
            });
            const auto finish = runtime.GrabEdgeEvent<TEvPrivate::TEvTaskProcessedResult>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(finish);
            UNIT_ASSERT(finish->Get()->MutableResult().IsSuccess());
        };
        runScript(1, firstBlobSize, true);
        const auto first = RequireStepStats(counters);
        runScript(2, secondBlobSize, false);
        const auto both = RequireStepStats(counters);

        const auto& firstFetch = FindStep(first, FETCH_COLUMNS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(firstFetch.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(firstFetch.GetReadBytes().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(firstFetch.GetReadBytes().GetSum(), firstBlobSize);
        UNIT_ASSERT(firstFetch.GetActiveTimeUs() > 0);
        UNIT_ASSERT(firstFetch.GetWaitTimeUs() > 0);
        const auto& fetch = FindStep(both, FETCH_COLUMNS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetReadBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetReadBytes().GetSum(), firstBlobSize + secondBlobSize);
        UNIT_ASSERT(fetch.GetActiveTimeUs() > firstFetch.GetActiveTimeUs());
        UNIT_ASSERT(fetch.GetWaitTimeUs() > firstFetch.GetWaitTimeUs());
        const auto legacy = counters.ReadStepsCounters().at(fetch.GetName());
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetActiveTimeUs(), legacy.ExecutionDuration.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetWaitTimeUs(), legacy.WaitDuration.MicroSeconds());
        const auto& predicate = FindStep(both, PK_FILTER, "PREDICATE");
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetCalls(), 1);
        UNIT_ASSERT(!predicate.HasReadBytes());
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetWaitTimeUs(), 0);
        const auto& next = FindStep(both, BUILD_RESULT, "BUILD_STAGE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(next.GetCalls(), 2);
        UNIT_ASSERT(!next.HasReadBytes());
        UNIT_ASSERT_VALUES_EQUAL(next.GetWaitTimeUs(), 0);
    }

    Y_UNIT_TEST(ReserveRequestIsRecordedByCursor) {
        using namespace NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        const auto readContext = MakeReadContext(runtime, edge, index);
        constexpr ui32 blobBytes = 8;
        const auto report = runtime.RunCall([&]() {
            auto source = MakeProbeSource(readContext, 1, blobBytes);
            const auto& counters = readContext->GetCounters();
            const NCommon::TColumnsSetIds columns(std::vector<ui32>{ ProbeColumnId });
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<NCommon::TAllocateMemoryStep>(columns, NCommon::EMemType::Blob, EStage::Fetching, FETCH_COLUMNS));
            builder.AddStep(std::make_shared<TResumeProbeStep>());
            source->SetMemoryGroupId(1);
            auto job = RunUntilPending(*source, std::move(builder));

            const auto beforeResume = RequireStepStats(counters);
            const auto& pending = FindStep(beforeResume, FETCH_COLUMNS, "ALLOCATE_MEMORY::FETCHING");
            UNIT_ASSERT_VALUES_EQUAL(pending.GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pending.GetInputRows().GetCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pending.GetInputRows().GetSum(), ProbeRows);
            UNIT_ASSERT(!pending.HasOutputRows());
            UNIT_ASSERT_VALUES_EQUAL(pending.GetWaitTimeUs(), 0);
            UNIT_ASSERT(pending.GetReserveMemory().HasRequestedBytes());
            UNIT_ASSERT_VALUES_EQUAL(pending.GetReserveMemory().GetRequestedBytes(), blobBytes);

            job->Start(std::make_unique<NCommon::TDataSourceLease>(std::move(source)));

            return RequireStepStats(counters);
        });
        const auto& reserve = FindStep(report, FETCH_COLUMNS, "ALLOCATE_MEMORY::FETCHING");
        UNIT_ASSERT_VALUES_EQUAL(reserve.GetCalls(), 1);
        const auto& next = FindStep(report, BUILD_RESULT, "BUILD_STAGE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(next.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(next.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(next.GetOutputRows().GetSum(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(next.GetWaitTimeUs(), 0);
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

    Y_UNIT_TEST(PrepareAndBuildResultCollectSeparateCounters) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr, EReaderClass::Simple);
        RecordExecution(counters, NSimple::TPrepareResultStep(true, BUILD_RESULT));
        RecordExecution(counters, NSimple::TBuildResultStep(0, 5, BUILD_RESULT), 5, 5);
        RecordExecution(counters, NSimple::TBuildResultStep(5, 2, BUILD_RESULT), 2, 2);

        const auto stats = RequireStepStats(counters);
        UNIT_ASSERT_VALUES_EQUAL(FindStep(stats, BUILD_RESULT, "PREPARE_RESULT").GetCalls(), 1);
        const auto& step = FindStep(stats, BUILD_RESULT, "BUILD_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(step.GetOutputRows().GetSum(), 7);
        const auto& details = step.GetBuildResult();
        UNIT_ASSERT(details.HasPageBounds());
        const auto& bounds = details.GetPageBounds();
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMinStartIndex(), 0);
        UNIT_ASSERT_VALUES_EQUAL(bounds.GetMaxStartIndex(), 5);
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

    Y_UNIT_TEST(StepUpdatesCanPrecedeExecution) {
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
}
