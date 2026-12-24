#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/counters/storage.h>
#include <ydb/core/tx/columnshard/column_fetching/manager.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/counters/scan.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>
#include <ydb/core/tx/columnshard/engines/metadata_accessor.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/reader/common/description.h>
#include <ydb/core/tx/columnshard/engines/reader/common/result.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/constructor/read_metadata.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/iterator/context.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/iterator/source.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <reader/common_reader/iterator/constructor.h>
#include <reader/common_reader/iterator/fetch_steps.h>
#include <reader/common_reader/iterator/fetching.h>
#include <reader/simple_reader/iterator/fetching.h>
#include <reader/trivial_reader/iterator/fetching.h>
#include <scheme/versions/snapshot_scheme.h>
#include <scheme/versions/versioned_index.h>
#include <util/datetime/base.h>

#include <algorithm>
#include <initializer_list>

using namespace NKikimr;
using namespace NKikimr::NOlap;
using namespace NKikimr::NOlap::NReader;

namespace {
class TProbeReadMetadata: public NTrivial::TReadMetadata {
public:
    using NTrivial::TReadMetadata::InitStats;
    using NTrivial::TReadMetadata::TReadMetadata;
};

std::shared_ptr<TProbeReadMetadata> MakeReadMetadata(
    const std::shared_ptr<const TVersionedIndex>& index, EReaderClass reader, NYql::NDqProto::EDqStatsMode mode, bool enabled) {
    TReadDescription description(0, TSnapshot(1, 1), ERequestSorting::NONE, false, reader,
        std::make_shared<TUserTableAccessor>("test", NColumnShard::TUnifiedPathId::BuildValid(TInternalPathId::FromRawValue(1),
                                                         NColumnShard::TSchemeShardLocalPathId::FromRawValue(1))), std::nullopt);
    description.SetScanCursor(nullptr);
    auto metadata = std::make_shared<TProbeReadMetadata>(index, description);
    metadata->InitStats(mode, reader, enabled);
    metadata->SetPKRangesFilter(description.PKRangesFilter);
    metadata->SetRequestedLimit(1);
    return metadata;
}

std::shared_ptr<TReadContext> MakeReadContext(NActors::TTestActorRuntimeBase& runtime, NActors::TActorId edge,
    const std::shared_ptr<const TVersionedIndex>& index, NYql::NDqProto::EDqStatsMode mode = NYql::NDqProto::DQ_STATS_MODE_PROFILE) {
    auto metadata = MakeReadMetadata(index, EReaderClass::Trivial, mode, true);
    runtime.GetLogSettings(0)->Append(
        NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX, [](NActors::NLog::EComponent component) -> const TString& {
            return NKikimrServices::EServiceKikimr_Name(component);
        });
    return std::make_shared<TReadContext>(TTestStoragesManager::GetInstance(),
        std::make_shared<NDataAccessorControl::TActorAccessorsManager>(edge), std::make_shared<NColumnFetching::TColumnDataManager>(edge),
        NColumnShard::TConcreteScanCounters(NColumnShard::TScanCounters(), nullptr), metadata, edge, edge, TComputeShardingPolicy(), 0,
        NConveyorComposite::TCPULimitsConfig(), nullptr);
}

constexpr ui32 ProbeColumnId = 1;
constexpr ui32 ProbeValueColumnId = 2;
constexpr ui32 ProbeChunkRows = 5;
constexpr ui64 ProbeChunkBytes = ProbeChunkRows * sizeof(ui64);
constexpr ui32 ProbeRows = 2 * ProbeChunkRows;

void WaitForMonotonicTick() {
    const auto start = TMonotonic::Now();
    while (TMonotonic::Now() == start) {
        Sleep(TDuration::MicroSeconds(1));
    }
}

std::shared_ptr<TVersionedIndex> MakeProbeIndex() {
    NTable::TColumn column("pk", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), "");
    column.KeyOrder = 0;
    NTable::TColumn value("value", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), "");
    auto indexCache = std::make_shared<TObjectCache<TSchemaVersionId, TIndexInfo>>();
    auto info = TIndexInfo::BuildDefault(
        1, TTestStoragesManager::GetInstance(), { { ProbeColumnId, column }, { ProbeValueColumnId, value } }, { ProbeColumnId });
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
    explicit TInMemoryReadAction(const TString& storageId)
        : IBlobsReadingAction(storageId)
    {
        NBlobOperations::TStorageCounters storageCounters("TestScanStats");
        SetCounters(storageCounters.GetConsumerCounter(NBlobOperations::EConsumer::SCAN)->GetReadCounters());
    }
};

class TInMemoryScanSource: public NTrivial::TPortionDataSource {
    NCommon::TExecutionResult DoStartFetchingColumns(
        const NCommon::TFetchingScriptCursor& cursor, const NCommon::TColumnsSetIds& columns) override {
        WaitForMonotonicTick();
        const auto& records = GetPortionAccessor().GetRecordsVerified();
        const auto columnId = records.front().GetColumnId();
        if (!columns.GetColumnIds().contains(columnId)) {
            return NCommon::TExecutionResult::Done();
        }
        auto action = std::make_shared<TInMemoryReadAction>(GetColumnStorageId(columnId));
        for (const auto& record : records) {
            action->AddRange(RestoreBlobRange(record.GetBlobRange()));
        }
        std::vector<std::shared_ptr<IBlobsReadingAction>> actions{ action };
        return NCommon::TExecutionResult::Pending(std::make_shared<NCommon::TBlobsFetcherTask::TStartJob>(actions, cursor, "TestScanStats"));
    }

public:
    using NTrivial::TPortionDataSource::TPortionDataSource;
};

template <class TSource = NTrivial::TPortionDataSource>
std::shared_ptr<TSource> MakeProbeSource(
    const std::shared_ptr<TReadContext>& readContext, ui32 sourceId, ui32 blobBytes, ui32 columnId = ProbeColumnId, bool isConflicting = false) {
    auto portion = NTest::MakeTestCompactedPortion(TInternalPathId::FromRawValue(1), sourceId, 1, 2, ProbeRows, TSnapshot(1, 1), std::nullopt);
    // Both chunks contribute to a single column measurement.
    const ui32 split = blobBytes / 2;
    using TBuilder = TColumnRecord::TTestInstanceBuilder;
    std::vector<TColumnRecord> records;
    records.push_back(TBuilder::Build(columnId, 0, 0, split, ProbeChunkRows, ProbeChunkBytes));
    records.push_back(TBuilder::Build(columnId, 1, split, blobBytes - split, ProbeChunkRows, ProbeChunkBytes));
    for (auto& record : records) {
        record.RegisterBlobIdx(0);
    }
    const TUnifiedBlobId blobId(1, TLogoBlobID(100500, 1, sourceId, 1, blobBytes, 0));
    auto accessor = std::make_shared<TPortionDataAccessor>(
        portion, std::vector<TUnifiedBlobId>{ blobId }, std::move(records), std::vector<TIndexChunk>{}, false);
    auto special = std::make_shared<NTrivial::TSpecialReadContext>(readContext);
    auto source = std::make_shared<TSource>(sourceId, portion, special, isConflicting);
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

const NColumnShard::TMetastep& FindMetastep(const NColumnShard::TScanStats& snapshot, NColumnShard::EMetastepKind kind) {
    const auto& metasteps = snapshot.GetMetasteps();
    const auto it = std::ranges::find(metasteps, kind, &NColumnShard::TMetastep::GetKind);
    if (it != metasteps.end()) {
        return *it;
    }
    ythrow yexception() << "Missing metastep " << static_cast<int>(kind);
}

const NColumnShard::TStep& FindStep(const NColumnShard::TScanStats& snapshot, NColumnShard::EMetastepKind kind, TStringBuf name) {
    const auto& steps = FindMetastep(snapshot, kind).GetSteps();
    const auto it = std::ranges::find_if(steps, [name](const auto& step) {
        return step.GetName() == name;
    });
    if (it != steps.end()) {
        return *it;
    }
    ythrow yexception() << "Missing step " << name;
}

const NColumnShard::TMeasurement& ReadBytesForColumn(const NColumnShard::TFetchColumnsDetails& details, ui32 columnId) {
    const auto& columns = details.GetReadBytesPerColumn();
    const auto it = std::ranges::find(columns, columnId, &NColumnShard::TFetchColumnsDetails::TColumnReadBytes::GetColumnId);
    UNIT_ASSERT(it != columns.end());
    return it->GetReadBytes();
}

const auto& FindAssembledColumn(const NColumnShard::TAssembleDetails& details, ui32 columnId, TStringBuf codec, TStringBuf encoding) {
    const auto& columns = details.GetColumns();
    const auto it = std::ranges::find_if(columns, [&](const auto& column) {
        return column.GetColumnId() == columnId && column.GetCodec() == codec && column.GetEncoding() == encoding;
    });
    UNIT_ASSERT(it != columns.end());
    return *it;
}

NColumnShard::TStep MakeStep(const char* name) {
    NColumnShard::TStep step;
    step.SetName(name);
    return step;
}

NColumnShard::TStep MakeReserveStep(NColumnShard::TReserveMemoryDetails::EMemType type, ui64 bytes) {
    auto step = MakeStep("ALLOCATE_MEMORY::FILTER");
    auto& requested = *step.MutableReserveMemory()->MutableRequestedBytesByMemType();
    requested.Resize(NColumnShard::TReserveMemoryDetails::EMemType_ARRAYSIZE, 0);
    requested[type] = bytes;
    return step;
}

void RecordExecution(NColumnShard::TMetastepCounters& counters, const NCommon::IFetchingStep& step) {
    auto description = MakeStep(step.GetName().c_str());
    step.BuildStatisticsDetails(description, nullptr);
    counters.AddStepExecution(step.GetMetastepKind(), description, TDuration::MicroSeconds(1));
}

NColumnShard::TStep MakeAssembleStep(std::initializer_list<ui32> columns, const char* encoding, ui64 bytes) {
    auto step = MakeStep("ASSEMBLER::LAST");
    auto* details = step.MutableAssemble();
    for (const ui32 id : columns) {
        auto& info = *details->AddColumns();
        info.SetColumnId(id);
        info.SetCodec("zstd");
        info.SetEncoding(encoding);
        NKqp::SetSingleMeasurement(*info.MutableInputBytes(), bytes);
        NKqp::SetSingleMeasurement(*info.MutableOutputBytes(), bytes * 2);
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
    Y_UNIT_TEST(CollectStepStatsDependsOnReaderModeAndFeatureFlag) {
        using namespace NYql::NDqProto;
        const auto index = MakeProbeIndex();
        for (const auto reader : { EReaderClass::Simple, EReaderClass::Trivial }) {
            UNIT_ASSERT(MakeReadMetadata(index, reader, DQ_STATS_MODE_PROFILE, true)->GetCollectStepStats());
            UNIT_ASSERT(!MakeReadMetadata(index, reader, DQ_STATS_MODE_PROFILE, false)->GetCollectStepStats());
            UNIT_ASSERT(!MakeReadMetadata(index, reader, DQ_STATS_MODE_FULL, true)->GetCollectStepStats());
        }
        UNIT_ASSERT(!MakeReadMetadata(index, EReaderClass::Plain, DQ_STATS_MODE_PROFILE, true)->GetCollectStepStats());
    }

    Y_UNIT_TEST(TouchedMetastepsContainCanonicalSteps) {
        using namespace NKikimr::NColumnShard;
        TMetastepCounters counters;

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
            { DUPLICATE_FILTER, { { "DUPLICATE", TStep::kDuplicateFilter } } },
            { PROGRAM, { { "PROGRAM_EXECUTION", TStep::kProgram } } },
            { FETCH_PROJECTION_COLUMNS, { { "ALLOCATE_MEMORY::FETCHING", TStep::kReserveMemory }, { "FETCHING_COLUMNS", TStep::kFetchColumns },
                                            { "ASSEMBLER::LAST", TStep::kAssemble } } },
            { BUILD_RESULT, { { "BUILD_STAGE_RESULT", TStep::DETAILS_NOT_SET }, { "PREPARE_RESULT", TStep::DETAILS_NOT_SET },
                                { "BUILD_RESULT", TStep::DETAILS_NOT_SET } } },
        };

        UNIT_ASSERT(!counters.TakeStepStats());
        for (const auto& expected : metasteps) {
            counters.AddStepDetails(expected.Kind, MakeStep(expected.Steps.begin()->first));
            const auto snapshot = counters.TakeStepStats().value();
            UNIT_ASSERT_VALUES_EQUAL(snapshot.MetastepsSize(), 1);
            const auto& metastep = snapshot.GetMetasteps(0);
            UNIT_ASSERT(metastep.GetKind() == expected.Kind);
            UNIT_ASSERT_VALUES_EQUAL(metastep.GetCalls(), 0);
            UNIT_ASSERT_VALUES_EQUAL(metastep.StepsSize(), expected.Steps.size());
            size_t index = 0;
            for (const auto& [name, details] : expected.Steps) {
                const auto& step = metastep.GetSteps(index++);
                UNIT_ASSERT_VALUES_EQUAL(step.GetName(), name);
                UNIT_ASSERT(step.GetDetailsCase() == details);
                if (step.HasReserveMemory()) {
                    const auto& requested = step.GetReserveMemory().GetRequestedBytesByMemType();
                    UNIT_ASSERT_VALUES_EQUAL(requested.size(), TReserveMemoryDetails::EMemType_ARRAYSIZE);
                    UNIT_ASSERT(std::ranges::all_of(requested, [](ui64 bytes) {
                        return bytes == 0;
                    }));
                }
                UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 0);
                UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 0);
                UNIT_ASSERT_VALUES_EQUAL(step.GetWaitTimeUs(), 0);
            }
        }

        UNIT_ASSERT(!counters.TakeStepStats());
    }

    Y_UNIT_TEST(MetastepsFollowEnumOrderAcrossWritesAndDrains) {
        using namespace NColumnShard;
        TMetastepCounters counters;
        counters.AddStepExecution(BUILD_RESULT, MakeStep("BUILD_RESULT"), TDuration::Zero());
        counters.AddStepExecution(PREPARE_SOURCE, MakeStep("INITIALIZE_SOURCE"), TDuration::Zero());
        counters.AddStepExecution(PK_FILTER, MakeStep("PREDICATE"), TDuration::Zero());
        counters.AddStepWait(PK_FILTER, "PREDICATE", TDuration::MicroSeconds(7));
        const auto stats = counters.TakeStepStats().value();
        UNIT_ASSERT_VALUES_EQUAL(stats.MetastepsSize(), 3);
        UNIT_ASSERT(stats.GetMetasteps(0).GetKind() == PREPARE_SOURCE);
        UNIT_ASSERT(stats.GetMetasteps(1).GetKind() == PK_FILTER);
        UNIT_ASSERT(stats.GetMetasteps(2).GetKind() == BUILD_RESULT);
        const auto& predicate = FindStep(stats, PK_FILTER, "PREDICATE");
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetWaitTimeUs(), 7);
        UNIT_ASSERT(!counters.TakeStepStats());
    }

    Y_UNIT_TEST(StepStatisticsUseMergedScript) {
        using namespace NKikimr::NColumnShard;
        using EStage = NArrow::NSSA::IMemoryCalculationPolicy::EStage;
        auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(
            MakeTestSchema({ { 0, NTable::TColumn("c0", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 1, NTable::TColumn("c1", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") },
                { 2, NTable::TColumn("c2", 0, NScheme::TTypeInfo(NScheme::NTypeIds::Int32), "") } }));
        builder.AddFetchingStep(std::vector<ui32>{ 1 }, EStage::Fetching, FETCH_PROJECTION_COLUMNS);
        builder.AddFetchingStep(std::vector<ui32>{ 1, 2 }, EStage::Fetching, FETCH_PROJECTION_COLUMNS);
        builder.AddAssembleStep(std::vector<ui32>{ 1, 2 }, "LAST", EStage::Fetching, false, FETCH_PROJECTION_COLUMNS);

        TMetastepCounters counters;
        const auto script = std::move(builder).Build();
        for (ui32 i = 0; i < 2; ++i) {
            RecordExecution(counters, *script->GetStep(i));
        }
        const auto stats = counters.TakeStepStats().value();
        const auto& metastep = FindMetastep(stats, FETCH_PROJECTION_COLUMNS);
        UNIT_ASSERT_VALUES_EQUAL(metastep.StepsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(2).GetCalls(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(0).GetName(), script->GetStep(0)->GetName());
        UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(1).GetName(), script->GetStep(1)->GetName());
        const auto& fetched = metastep.GetSteps(1).GetFetchColumns();
        UNIT_ASSERT_VALUES_EQUAL(fetched.ReadBytesPerColumnSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ReadBytesForColumn(fetched, 1).GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(ReadBytesForColumn(fetched, 2).GetSum(), 0);

        RecordExecution(counters, *script->GetStep(2));
        const auto updated = counters.TakeStepStats().value();
        UNIT_ASSERT_VALUES_EQUAL(FindStep(updated, FETCH_PROJECTION_COLUMNS, "FETCHING_COLUMNS").GetCalls(), 0);
        const auto& assembleStep = FindStep(updated, FETCH_PROJECTION_COLUMNS, "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetName(), script->GetStep(2)->GetName());
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assembleStep.GetAssemble().ColumnsSize(), 0);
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

        TMetastepCounters counters;
        const auto script = std::move(builder).Build();
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(3)->GetName(), "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(0)->GetName(), "ALLOCATE_MEMORY::FILTER");
        UNIT_ASSERT_VALUES_EQUAL(script->GetStep(4)->GetName(), "ALLOCATE_MEMORY::FILTER");
        for (ui32 i = 0; i < 7; ++i) {
            const auto& step = script->GetStep(i);
            counters.AddStepExecution(step->GetMetastepKind(), MakeStep(step->GetName().c_str()), TDuration::MicroSeconds(1));
        }

        const auto stats = counters.TakeStepStats().value();
        const auto& inputs = FindMetastep(stats, FETCH_FILTER_INPUTS);
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(inputs.StepsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(0).GetName(), "ALLOCATE_MEMORY::FILTER");
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(0).GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(1).GetName(), "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(inputs.GetSteps(1).GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindMetastep(stats, DELETION_FILTER).GetCalls(), 1);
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

        const auto runScript = [&](ui32 sourceId, ui32 columnId, ui32 blobBytes, bool withPredicate) {
            std::shared_ptr<TInMemoryScanSource> source;
            runtime.RunCall([&]() {
                source = MakeProbeSource<TInMemoryScanSource>(readContext, sourceId, blobBytes, columnId);
                auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
                // Each source reads two chunks for one column and zero bytes for the other.
                const NCommon::TColumnsSetIds columns(std::vector<ui32>{ ProbeColumnId, ProbeValueColumnId });
                builder.AddStep(std::make_shared<NCommon::TColumnBlobsFetchingStep>(columns, FETCH_PROJECTION_COLUMNS));
                if (withPredicate) {
                    builder.AddStep(std::make_shared<NTrivial::TPredicateFilter>(PK_FILTER));
                }
                builder.AddStep(std::make_shared<TResumeProbeStep>());
                auto job = RunUntilPending(*source, std::move(builder));
                job->Start(std::make_unique<NCommon::TDataSourceLease>(source));
                return true;
            });
            const auto finish = runtime.GrabEdgeEvent<TEvPrivate::TEvTaskProcessedResult>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(finish);
            UNIT_ASSERT(finish->Get()->MutableResult().IsSuccess());
            source->StartSyncSection();
            source->FlushStepStats();
        };
        runScript(1, ProbeColumnId, firstBlobSize, true);
        runScript(2, ProbeValueColumnId, secondBlobSize, false);
        const auto both = readContext->ExtractPendingStats().value();

        UNIT_ASSERT_VALUES_EQUAL(FindMetastep(both, FETCH_PROJECTION_COLUMNS).GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindMetastep(both, PK_FILTER).GetCalls(), 1);
        const auto& fetch = FindStep(both, FETCH_PROJECTION_COLUMNS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetFetchColumns().ReadBytesPerColumnSize(), 2);
        const auto& first = ReadBytesForColumn(fetch.GetFetchColumns(), ProbeColumnId);
        UNIT_ASSERT_VALUES_EQUAL(first.GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(first.GetSum(), firstBlobSize);
        UNIT_ASSERT_VALUES_EQUAL(first.GetMin(), firstBlobSize);
        UNIT_ASSERT_VALUES_EQUAL(first.GetMax(), firstBlobSize);
        const auto& second = ReadBytesForColumn(fetch.GetFetchColumns(), ProbeValueColumnId);
        UNIT_ASSERT_VALUES_EQUAL(second.GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.GetSum(), secondBlobSize);
        UNIT_ASSERT_VALUES_EQUAL(second.GetMin(), secondBlobSize);
        UNIT_ASSERT_VALUES_EQUAL(second.GetMax(), secondBlobSize);
        UNIT_ASSERT(fetch.GetActiveTimeUs() > 0);
        UNIT_ASSERT(fetch.GetWaitTimeUs() > 0);
        const auto legacy = counters.ReadStepsCounters().at(fetch.GetName());
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetActiveTimeUs(), legacy.ExecutionDuration.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetWaitTimeUs(), legacy.WaitDuration.MicroSeconds());
        const auto& predicate = FindStep(both, PK_FILTER, "PREDICATE");
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetPKFilter().GetInputRows().GetSum(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetPKFilter().GetInputRows().GetMin(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetPKFilter().GetInputRows().GetMax(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetPKFilter().GetOutputRows().GetSum(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(predicate.GetWaitTimeUs(), 0);
        const auto& next = FindStep(both, BUILD_RESULT, "BUILD_STAGE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(next.GetCalls(), 2);
        UNIT_ASSERT(next.GetDetailsCase() == TStep::DETAILS_NOT_SET);
        UNIT_ASSERT_VALUES_EQUAL(next.GetWaitTimeUs(), 0);
    }

    Y_UNIT_TEST(FetchWithoutBlobReadRecordsZero) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        const auto readContext = MakeReadContext(runtime, edge, index);
        runtime.RunCall([&]() {
            auto source = MakeProbeSource<TInMemoryScanSource>(readContext, 1, 8);
            const NCommon::TColumnsSetIds columns(std::vector<ui32>{ ProbeValueColumnId });
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<NCommon::TColumnBlobsFetchingStep>(columns, FETCH_PROJECTION_COLUMNS));
            NCommon::TFetchingScriptCursor cursor(std::move(builder).Build(), 0);
            source->StartAsyncSection();
            auto result = cursor.Execute(*source);
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT(!result->IsPending());
            source->StartSyncSection();
            source->FlushStepStats();
            return true;
        });
        const auto report = readContext->ExtractPendingStats().value();
        const auto& fetch = FindStep(report, FETCH_PROJECTION_COLUMNS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetWaitTimeUs(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fetch.GetFetchColumns().ReadBytesPerColumnSize(), 1);
        const auto& read = ReadBytesForColumn(fetch.GetFetchColumns(), ProbeValueColumnId);
        UNIT_ASSERT_VALUES_EQUAL(read.GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(read.GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(read.GetMin(), 0);
        UNIT_ASSERT_VALUES_EQUAL(read.GetMax(), 0);
    }

    Y_UNIT_TEST(DeletionWithoutFlagPreservesFilteredRows) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto edge = runtime.AllocateEdgeActor();
        const auto readContext = MakeReadContext(runtime, edge, index);
        runtime.RunCall([&]() {
            auto source = MakeProbeSource(readContext, 1, 8);
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<NTrivial::TDeletionFilter>(DELETION_FILTER));
            NCommon::TFetchingScriptCursor cursor(std::move(builder).Build(), 0);
            source->StartAsyncSection();
            NArrow::TColumnFilter priorFilter = NArrow::TColumnFilter::BuildAllowFilter();
            priorFilter.Add(false, 1);
            priorFilter.Add(true, ProbeRows - 1);
            UNIT_ASSERT(source->MutableStageData().AddFilter(priorFilter).IsSuccess());
            auto result = cursor.Execute(*source);
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT(!result->IsPending());
            source->StartSyncSection();
            source->FlushStepStats();
            return true;
        });
        const auto report = readContext->ExtractPendingStats().value();
        const auto& step = FindStep(report, DELETION_FILTER, "DELETION");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 1);
        const auto& deletion = step.GetDeletionFilter();
        UNIT_ASSERT_VALUES_EQUAL(deletion.GetSkipped(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deletion.GetInputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deletion.GetInputRows().GetSum(), ProbeRows - 1);
        UNIT_ASSERT_VALUES_EQUAL(deletion.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deletion.GetOutputRows().GetSum(), ProbeRows - 1);
    }

    Y_UNIT_TEST_TWIN(ReserveRequestIsRecordedByCursor, Sequential) {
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
            const NCommon::TColumnsSetIds columns(std::vector<ui32>{ ProbeColumnId });
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            auto allocation =
                std::make_shared<NCommon::TAllocateMemoryStep>(columns, NCommon::EMemType::Blob, EStage::Fetching, FETCH_PROJECTION_COLUMNS);
            allocation->AddAllocation(columns, Sequential ? NCommon::EMemType::RawSequential : NCommon::EMemType::Raw);
            builder.AddStep(allocation);
            builder.AddStep(std::make_shared<TResumeProbeStep>());
            source->SetMemoryGroupId(1);
            auto job = RunUntilPending(*source, std::move(builder));

            auto beforeResume = source->GetStepCounters()->TakeStepStats().value();
            const auto& pending = FindStep(beforeResume, FETCH_PROJECTION_COLUMNS, "ALLOCATE_MEMORY::FETCHING");
            UNIT_ASSERT_VALUES_EQUAL(pending.GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pending.GetWaitTimeUs(), 0);
            const auto& requested = pending.GetReserveMemory().GetRequestedBytesByMemType();
            UNIT_ASSERT_VALUES_EQUAL(requested.size(), TReserveMemoryDetails::EMemType_ARRAYSIZE);
            constexpr ui64 rawBytes = ProbeRows * sizeof(ui64);
            UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::SERIALIZED_DATA], blobBytes);
            UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::MATERIALIZED_DATA], Sequential ? 0 : rawBytes);
            UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::SEQUENTIAL_MATERIALIZED_DATA], Sequential ? ProbeChunkBytes : 0);

            readContext->AddPendingStats(std::move(beforeResume));
            job->Start(std::make_unique<NCommon::TDataSourceLease>(source));
            source->StartSyncSection();
            source->FlushStepStats();

            return readContext->ExtractPendingStats().value();
        });
        const auto& reserve = FindStep(report, FETCH_PROJECTION_COLUMNS, "ALLOCATE_MEMORY::FETCHING");
        UNIT_ASSERT_VALUES_EQUAL(reserve.GetCalls(), 1);
        const auto& next = FindStep(report, BUILD_RESULT, "BUILD_STAGE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(next.GetCalls(), 1);
        UNIT_ASSERT(next.GetDetailsCase() == TStep::DETAILS_NOT_SET);
        UNIT_ASSERT_VALUES_EQUAL(next.GetWaitTimeUs(), 0);
    }

    Y_UNIT_TEST(StepDetailsMergeAcrossScripts) {
        using namespace NKikimr::NColumnShard;
        TMetastepCounters source;
        source.AddStepExecution(FETCH_PROJECTION_COLUMNS, MakeAssembleStep({ 1, 2 }, "Dictionary", 10), TDuration::MicroSeconds(1));
        auto before = source.TakeStepStats().value();
        UNIT_ASSERT_VALUES_EQUAL(FindStep(before, FETCH_PROJECTION_COLUMNS, "ASSEMBLER::LAST").GetAssemble().ColumnsSize(), 2);
        auto second = MakeAssembleStep({ 1, 2, 3 }, "Dictionary", 30);
        NKqp::SetSingleMeasurement(*second.MutableAssemble()->MutableColumns(0)->MutableInputBytes(), 0);
        auto& plain = *second.MutableAssemble()->AddColumns();
        plain.SetColumnId(2);
        plain.SetCodec("zstd");
        plain.SetEncoding("Plain");
        NKqp::SetSingleMeasurement(*plain.MutableInputBytes(), 17);
        auto* lz4 = second.MutableAssemble()->AddColumns();
        lz4->SetColumnId(2);
        lz4->SetCodec("lz4");
        lz4->SetEncoding("Dictionary");
        NKqp::SetSingleMeasurement(*lz4->MutableInputBytes(), 7);
        source.AddStepExecution(FETCH_PROJECTION_COLUMNS, second, TDuration::MicroSeconds(2));
        const auto stats = source.TakeStepStats(std::move(before)).value();
        const auto& step = FindStep(stats, FETCH_PROJECTION_COLUMNS, "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(step.GetName(), "ASSEMBLER::LAST");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
        const auto& assembled = step.GetAssemble();
        UNIT_ASSERT_VALUES_EQUAL(assembled.ColumnsSize(), 5);
        const auto& input = FindAssembledColumn(assembled, 1, "zstd", "Dictionary").GetInputBytes();
        UNIT_ASSERT_VALUES_EQUAL(input.GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(input.GetSum(), 10);
        UNIT_ASSERT_VALUES_EQUAL(input.GetMin(), 10);
        UNIT_ASSERT_VALUES_EQUAL(FindAssembledColumn(assembled, 2, "zstd", "Plain").GetInputBytes().GetSum(), 17);
        const auto& column = FindAssembledColumn(assembled, 2, "zstd", "Dictionary");
        UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetSum(), 40);
        UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetMin(), 10);
        UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetMax(), 30);
        UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetSum(), 80);
        UNIT_ASSERT_VALUES_EQUAL(FindAssembledColumn(assembled, 3, "zstd", "Dictionary").GetInputBytes().GetSum(), 30);
        const auto& lz4Stats = FindAssembledColumn(assembled, 2, "lz4", "Dictionary");
        UNIT_ASSERT_VALUES_EQUAL(lz4Stats.GetInputBytes().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lz4Stats.GetInputBytes().GetSum(), 7);
        UNIT_ASSERT(!lz4Stats.HasOutputBytes());
    }

    Y_UNIT_TEST(LegacyWaitSurvivesScriptChangeWithoutProfiling) {
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto context = MakeReadContext(runtime, runtime.AllocateEdgeActor(), index, NYql::NDqProto::DQ_STATS_MODE_NONE);
        runtime.RunCall([&]() {
            auto source = MakeProbeSource(context, 1, 8);
            UNIT_ASSERT(!source->GetStepCounters());
            source->StartStepWait(NTrivial::TBuildResultStep(0, ProbeRows, NColumnShard::BUILD_RESULT));
            WaitForMonotonicTick();
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<TResumeProbeStep>());
            NCommon::TFetchingScriptCursor cursor(std::move(builder).Build(), 0);
            source->StartAsyncSection();
            UNIT_ASSERT(cursor.Execute(*source).IsSuccess());
            source->StartSyncSection();
            const auto stats = context->GetCounters().ReadStepsCounters();
            UNIT_ASSERT(stats.at("BUILD_RESULT").WaitDuration > TDuration::Zero());
            UNIT_ASSERT_VALUES_EQUAL(stats.at("BUILD_STAGE_RESULT").WaitDuration.MicroSeconds(), 0);
            UNIT_ASSERT(!context->ExtractPendingStats());
            return true;
        });
    }

    Y_UNIT_TEST(FinalResultWaitIsRecordedOnceWithoutCursorResume) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto readContext = MakeReadContext(runtime, runtime.AllocateEdgeActor(), index);
        const auto& counters = readContext->GetCounters();
        runtime.RunCall([&]() {
            auto source = MakeProbeSource(readContext, 1, 8);
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<NTrivial::TBuildResultStep>(0, ProbeRows, BUILD_RESULT));
            NCommon::TFetchingScriptCursor cursor(std::move(builder).Build(), 0);
            source->StartStepWait(cursor.GetCurrentStep());
            source->SetCursor(std::move(cursor));
            WaitForMonotonicTick();
            source->ClearResult();
            source->FlushStepStats();
            const auto wait = FindStep(readContext->ExtractPendingStats().value(), BUILD_RESULT, "BUILD_RESULT").GetWaitTimeUs();
            UNIT_ASSERT(wait > 0);
            source->ClearResult();
            source->FlushStepStats();
            UNIT_ASSERT(!readContext->ExtractPendingStats());
            UNIT_ASSERT_VALUES_EQUAL(counters.ReadStepsCounters().at("BUILD_RESULT").WaitDuration.MicroSeconds(), wait);
            return true;
        });
    }

    Y_UNIT_TEST(InplaceBuildTimeIsExcludedFromPrepareResult) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto context = MakeReadContext(runtime, runtime.AllocateEdgeActor(), index);
        runtime.RunCall([&]() {
            auto source = MakeProbeSource(context, 1, 8);
            source->SetSourceInMemory(true);
            source->SetUsedRawBytes(ProbeRows * sizeof(ui64));
            NArrow::NAccessor::TTrivialArray::TPlainBuilder<arrow::UInt64Type> values;
            for (ui32 i = 0; i < ProbeRows; ++i) {
                values.AddValue(i, i);
            }
            source->MutableStageData().MutableTable().AddVerified(ProbeColumnId, values.Finish(ProbeRows), true);
            auto builder = NCommon::TFetchingScriptBuilder::MakeForTests(index->GetLastSchema());
            builder.AddStep(std::make_shared<NCommon::TBuildStageResultStep>(BUILD_RESULT));
            builder.AddStep(std::make_shared<NTrivial::TPrepareResultStep>(true, BUILD_RESULT));
            RunUntilPending(*source, std::move(builder));
            source->StartSyncSection();
            source->FlushStepStats();
            return true;
        });

        const auto stats = context->ExtractPendingStats().value();
        const auto& prepare = FindStep(stats, BUILD_RESULT, "PREPARE_RESULT");
        const auto& build = FindStep(stats, BUILD_RESULT, "BUILD_RESULT");
        const auto legacy = context->GetCounters().ReadStepsCounters();
        UNIT_ASSERT_VALUES_EQUAL(prepare.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(build.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(build.GetActiveTimeUs(), legacy.at("BUILD_RESULT").ExecutionDuration.MicroSeconds());
        UNIT_ASSERT_VALUES_EQUAL(
            prepare.GetActiveTimeUs() + build.GetActiveTimeUs(), legacy.at("PREPARE_RESULT").ExecutionDuration.MicroSeconds());
    }

    Y_UNIT_TEST(PrepareAndBuildResultCollectSeparateCounters) {
        using namespace NKikimr::NColumnShard;
        TMetastepCounters counters;
        RecordExecution(counters, NSimple::TBuildResultStep(0, 5, BUILD_RESULT));
        counters.ReduceActiveTime(TDuration::MicroSeconds(1));
        RecordExecution(counters, NSimple::TPrepareResultStep(true, BUILD_RESULT));
        RecordExecution(counters, NSimple::TBuildResultStep(5, 2, BUILD_RESULT));

        const auto stats = counters.TakeStepStats().value();
        const auto& prepare = FindStep(stats, BUILD_RESULT, "PREPARE_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(prepare.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prepare.GetActiveTimeUs(), 0);
        UNIT_ASSERT(prepare.GetDetailsCase() == TStep::DETAILS_NOT_SET);
        const auto& step = FindStep(stats, BUILD_RESULT, "BUILD_RESULT");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 2);
        UNIT_ASSERT(step.GetDetailsCase() == TStep::DETAILS_NOT_SET);
    }

    Y_UNIT_TEST(StepDetailsReserveMemory) {
        using namespace NKikimr::NColumnShard;

        TMetastepCounters counters;
        counters.AddStepDetails(FETCH_FILTER_INPUTS, MakeReserveStep(TReserveMemoryDetails::MATERIALIZED_DATA, 5));
        counters.AddStepDetails(FETCH_FILTER_INPUTS, MakeReserveStep(TReserveMemoryDetails::SERIALIZED_DATA, 7));
        auto first = counters.TakeStepStats();
        counters.AddStepDetails(FETCH_FILTER_INPUTS, MakeReserveStep(TReserveMemoryDetails::SERIALIZED_DATA, 3));
        counters.AddStepDetails(FETCH_FILTER_INPUTS, MakeReserveStep(TReserveMemoryDetails::SEQUENTIAL_MATERIALIZED_DATA, 2));
        const auto stats = counters.TakeStepStats(std::move(first)).value();
        const auto& details = FindStep(stats, FETCH_FILTER_INPUTS, "ALLOCATE_MEMORY::FILTER").GetReserveMemory();
        const auto& requested = details.GetRequestedBytesByMemType();
        UNIT_ASSERT_VALUES_EQUAL(requested.size(), TReserveMemoryDetails::EMemType_ARRAYSIZE);
        UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::MATERIALIZED_DATA], 5);
        UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::SERIALIZED_DATA], 10);
        UNIT_ASSERT_VALUES_EQUAL(requested[TReserveMemoryDetails::SEQUENTIAL_MATERIALIZED_DATA], 2);
    }

    Y_UNIT_TEST(StepStatisticsAggregateAcrossDrains) {
        using namespace NKikimr::NColumnShard;
        const TConcreteScanCounters counters(TScanCounters("TestScript"), nullptr);
        TMetastepCounters source;
        auto fetch = MakeStep("FETCHING_COLUMNS");
        source.AddStepExecution(SHARDING_FILTER, fetch, TDuration::MicroSeconds(2));
        source.AddStepExecution(FETCH_FILTER_INPUTS, fetch, TDuration::MicroSeconds(3));
        auto before = source.TakeStepStats().value();
        const auto& beforeSharding = FindStep(before, SHARDING_FILTER, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(beforeSharding.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(beforeSharding.GetWaitTimeUs(), 0);
        UNIT_ASSERT(FindStep(before, FETCH_FILTER_INPUTS, "FETCHING_COLUMNS").GetFetchColumns().GetReadBytesPerColumn().empty());

        source.AddStepExecution(SHARDING_FILTER, fetch, TDuration::MicroSeconds(4));
        source.AddStepWait(SHARDING_FILTER, fetch.GetName(), TDuration::MicroSeconds(11));
        auto* column = fetch.MutableFetchColumns()->AddReadBytesPerColumn();
        column->SetColumnId(ProbeColumnId);
        NKqp::SetSingleMeasurement(*column->MutableReadBytes(), 13);
        source.AddStepDetails(FETCH_FILTER_INPUTS, fetch);
        const auto stats = source.TakeStepStats(std::move(before)).value();
        UNIT_ASSERT(!source.TakeStepStats());

        counters.CountersForStep("DELETION").RawBytesRead->Add(17);
        UNIT_ASSERT_VALUES_EQUAL(counters.ReadStepsCounters().at("DELETION").RawBytesRead, 17);

        const auto& firstStats = FindStep(stats, SHARDING_FILTER, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetName(), "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetCalls(), 2);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetActiveTimeUs(), 6);
        UNIT_ASSERT_VALUES_EQUAL(firstStats.GetWaitTimeUs(), 11);
        UNIT_ASSERT(firstStats.GetFetchColumns().GetReadBytesPerColumn().empty());
        const auto& secondStats = FindStep(stats, FETCH_FILTER_INPUTS, "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetName(), "FETCHING_COLUMNS");
        UNIT_ASSERT_VALUES_EQUAL(secondStats.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadBytesForColumn(secondStats.GetFetchColumns(), ProbeColumnId).GetSum(), 13);
    }

    Y_UNIT_TEST(QueuedPagesKeepTheirOwnDeltasAcrossResume) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto context = MakeReadContext(runtime, runtime.AllocateEdgeActor(), index);
        runtime.RunCall([&]() {
            const auto page = [&](auto& source, ui32 end) {
                auto cursor = std::make_shared<TSourceIndexScanCursor>(NKikimrKqp::TEvKqpScanCursor::SOURCE_ID_ASC, nullptr, 1, end, 1);
                auto batch = arrow::Table::Make(arrow::schema(arrow::FieldVector{}), std::vector<std::shared_ptr<arrow::Array>>{}, 1);
                return TPartialReadResult({}, nullptr, NArrow::TShardedRecordBatch(batch), std::move(cursor), context, std::nullopt,
                    source.GetSourceId(), source.TakeResultStats());
            };
            const auto prepare = [](auto& source) {
                RecordExecution(*source.GetStepCounters(), NTrivial::TPrepareResultStep(true, BUILD_RESULT));
            };
            const auto build = [](auto& source, ui32 offset) {
                RecordExecution(*source.GetStepCounters(), NTrivial::TBuildResultStep(offset, 2, BUILD_RESULT));
            };
            auto empty = MakeProbeSource(context, 2, 8);
            empty->GetStepCounters()->AddStepExecution(PK_FILTER, MakeStep("PREDICATE"), TDuration::Zero());
            empty->FlushStepStats();
            auto source = MakeProbeSource(context, 1, 8);
            prepare(*source);
            build(*source, 0);
            auto first = page(*source, 2);
            build(*source, 2);
            auto second = page(*source, 4);
            const auto firstStats = first.ExtractStepStatsDelta().value();
            UNIT_ASSERT_VALUES_EQUAL(FindMetastep(firstStats, BUILD_RESULT).GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(firstStats, PK_FILTER, "PREDICATE").GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(firstStats, BUILD_RESULT, "PREPARE_RESULT").GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(firstStats, BUILD_RESULT, "BUILD_RESULT").GetCalls(), 1);
            UNIT_ASSERT(!first.ExtractStepStatsDelta());
            const auto secondStats = second.ExtractStepStatsDelta().value();
            UNIT_ASSERT_VALUES_EQUAL(FindMetastep(secondStats, BUILD_RESULT).GetCalls(), 0);
            UNIT_ASSERT_VALUES_EQUAL(secondStats.MetastepsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(secondStats, BUILD_RESULT, "PREPARE_RESULT").GetCalls(), 0);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(secondStats, BUILD_RESULT, "BUILD_RESULT").GetCalls(), 1);
            UNIT_ASSERT(!second.ExtractStepStatsDelta());

            auto resumed = MakeProbeSource(context, 1, 8);
            resumed->SetIsStartedByCursor();
            resumed->GetStepCounters()->AddStepExecution(PREPARE_SOURCE, MakeStep("INITIALIZE_SOURCE"), TDuration::MicroSeconds(3));
            resumed->GetStepCounters()->AddStepWait(PREPARE_SOURCE, "INITIALIZE_SOURCE", TDuration::MicroSeconds(5));
            prepare(*resumed);
            build(*resumed, 4);
            auto third = page(*resumed, 6);
            // The final two pages have no output batch.
            build(*resumed, 6);
            build(*resumed, 8);
            resumed->FlushStepStats();
            const auto thirdStats = third.ExtractStepStatsDelta().value();
            UNIT_ASSERT_VALUES_EQUAL(FindMetastep(thirdStats, BUILD_RESULT).GetCalls(), 1);
            const auto& initialized = FindStep(thirdStats, PREPARE_SOURCE, "INITIALIZE_SOURCE");
            UNIT_ASSERT_VALUES_EQUAL(initialized.GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(initialized.GetActiveTimeUs(), 3);
            UNIT_ASSERT_VALUES_EQUAL(initialized.GetWaitTimeUs(), 5);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(thirdStats, BUILD_RESULT, "PREPARE_RESULT").GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(thirdStats, BUILD_RESULT, "BUILD_RESULT").GetCalls(), 1);
            UNIT_ASSERT(!third.ExtractStepStatsDelta());
            const auto tail = context->ExtractPendingStats().value();
            UNIT_ASSERT_VALUES_EQUAL(tail.MetastepsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindMetastep(tail, BUILD_RESULT).GetCalls(), 0);
            UNIT_ASSERT_VALUES_EQUAL(FindStep(tail, BUILD_RESULT, "BUILD_RESULT").GetCalls(), 2);
            resumed->FlushStepStats();
            UNIT_ASSERT(!context->ExtractPendingStats());
            return true;
        });
    }

    Y_UNIT_TEST(ConflictingSourceDeltasReachTheNextResultOrTail) {
        using namespace NColumnShard;
        const auto index = MakeProbeIndex();
        NActors::TTestActorRuntimeBase runtime(1, false);
        runtime.Initialize();
        const auto context = MakeReadContext(runtime, runtime.AllocateEdgeActor(), index);
        runtime.RunCall([&]() {
            auto conflict = MakeProbeSource(context, 1, 8, ProbeColumnId, true);
            auto regular = MakeProbeSource(context, 2, 8);
            const auto record = [](auto& source, ui64 active) {
                source.GetStepCounters()->AddStepExecution(PREPARE_SOURCE, MakeStep("INITIALIZE_SOURCE"), TDuration::MicroSeconds(active));
            };
            record(*conflict, 2);
            conflict->FlushStepStats();
            record(*regular, 3);
            const auto page = regular->TakeResultStats().value();
            const auto& step = FindStep(page, PREPARE_SOURCE, "INITIALIZE_SOURCE");
            UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 2);
            UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 5);
            UNIT_ASSERT(!regular->TakeResultStats());

            record(*conflict, 7);
            conflict->FlushStepStats();
            const auto tail = context->ExtractPendingStats().value();
            const auto& tailStep = FindStep(tail, PREPARE_SOURCE, "INITIALIZE_SOURCE");
            UNIT_ASSERT_VALUES_EQUAL(tailStep.GetCalls(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tailStep.GetActiveTimeUs(), 7);
            UNIT_ASSERT(!context->ExtractPendingStats());
            return true;
        });
    }

    Y_UNIT_TEST(FilterDetailsMergeSeparateInputAndOutputSamples) {
        using namespace NKikimr::NColumnShard;
        TMetastepCounters source;
        auto start = MakeStep("SHARDING");
        NKqp::SetSingleMeasurement(*start.MutableShardingFilter()->MutableInputRows(), ProbeRows);
        source.AddStepExecution(SHARDING_FILTER, start, TDuration::MicroSeconds(7));
        auto before = source.TakeStepStats().value();
        const auto& pending = FindStep(before, SHARDING_FILTER, "SHARDING").GetShardingFilter();
        UNIT_ASSERT(pending.HasInputRows());
        UNIT_ASSERT(!pending.HasOutputRows());
        UNIT_ASSERT_VALUES_EQUAL(pending.ColumnIdsSize(), 0);

        auto finish = MakeStep("SHARDING");
        NKqp::SetSingleMeasurement(*finish.MutableShardingFilter()->MutableOutputRows(), 0);
        finish.MutableShardingFilter()->AddColumnIds(ProbeColumnId + 1);
        source.AddStepDetails(SHARDING_FILTER, finish);
        auto later = MakeStep("SHARDING");
        later.MutableShardingFilter()->AddColumnIds(ProbeColumnId);
        later.MutableShardingFilter()->AddColumnIds(ProbeColumnId + 1);
        source.AddStepDetails(SHARDING_FILTER, later);
        const auto after = source.TakeStepStats(std::move(before)).value();
        const auto& step = FindStep(after, SHARDING_FILTER, "SHARDING");
        UNIT_ASSERT_VALUES_EQUAL(step.GetCalls(), 1);
        UNIT_ASSERT_VALUES_EQUAL(step.GetActiveTimeUs(), 7);
        const auto& filter = step.GetShardingFilter();
        UNIT_ASSERT_VALUES_EQUAL(filter.GetInputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetInputRows().GetSum(), ProbeRows);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetOutputRows().GetCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetOutputRows().GetSum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(filter.ColumnIdsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetColumnIds(0), ProbeColumnId);
        UNIT_ASSERT_VALUES_EQUAL(filter.GetColumnIds(1), ProbeColumnId + 1);
    }
}

Y_UNIT_TEST_SUITE(TAssemblerChunkStatsTest) {
    Y_UNIT_TEST_TWIN(ObservesSerializedChunksWithoutChangingAssembly, CompressedSchema) {
        using namespace NArrow::NAccessor;
        using namespace NArrow::NSerialization;

        constexpr ui32 columnId = 7;
        const auto field = arrow::field("value", arrow::uint64());
        const auto constructor = TConstructorContainer::GetDefaultConstructor();
        const auto serializer = CompressedSchema ? TNativeSerializer::GetFast() : TNativeSerializer::GetUncompressed();
        const auto loader = std::make_shared<TColumnLoader>(serializer, constructor, field, nullptr, columnId);
        // The report describes the schema even when the writer used a different codec.
        const TColumnLoader writer(TNativeSerializer::GetUncompressed(), constructor, field, nullptr, columnId);
        ui64 inputBytes = 0;
        ui64 outputBytes = 0;

        std::vector<NAssembling::TAssembleBlobInfo> blobs;
        std::vector<std::shared_ptr<IChunkedArray>> original;
        ui32 totalRows = 0;
        for (const ui32 rows : { 32u, 48u, 64u }) {
            TTrivialArray::TPlainBuilder<arrow::UInt64Type> builder;
            for (ui32 i = 0; i < rows; ++i) {
                builder.AddValue(i, static_cast<ui64>(rows + i % 2));
            }
            original.emplace_back(builder.Finish(rows));
            auto chunk = constructor.SerializeToBlobAndMeta(original.back(), writer.BuildAccessorContext(rows));
            inputBytes += chunk.Blob.size();
            outputBytes += original.back()->GetRawSizeVerified();
            blobs.emplace_back(chunk.Blob);
            blobs.back().SetExpectedRecordsCount(rows);
            blobs.back().SetAdditionalAccessorData(std::move(chunk.Meta));
            totalRows += rows;
        }
        std::vector<NAssembling::TPreparedColumn> columns;
        columns.emplace_back(std::move(blobs), loader);
        const NAssembling::TPreparedBatchData prepared(std::move(columns), totalRows);

        for (const bool deferred : { false, true }) {
            const std::set<ui32> sequential = deferred ? std::set<ui32>{ columnId } : std::set<ui32>{};
            const auto baseline = prepared.AssembleToGeneralContainer(sequential);
            UNIT_ASSERT_C(baseline.IsSuccess(), baseline.GetErrorMessage());
            NColumnShard::TAssembleDetails assemblerStats;
            const auto observed = prepared.AssembleToGeneralContainer(sequential, &assemblerStats);
            UNIT_ASSERT_C(observed.IsSuccess(), observed.GetErrorMessage());
            UNIT_ASSERT_VALUES_EQUAL(assemblerStats.ColumnsSize(), 1);
            const auto& column = FindAssembledColumn(assemblerStats, columnId, CompressedSchema ? "LZ4" : "UNCOMPRESSED", "PLAIN");
            UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetSum(), inputBytes);
            UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetMin(), inputBytes);
            UNIT_ASSERT_VALUES_EQUAL(column.GetInputBytes().GetMax(), inputBytes);
            UNIT_ASSERT_VALUES_EQUAL(column.HasOutputBytes(), !deferred);
            if (!deferred) {
                UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetSum(), outputBytes);
                UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetMin(), outputBytes);
                UNIT_ASSERT_VALUES_EQUAL(column.GetOutputBytes().GetMax(), outputBytes);
            }
            const auto reported = assemblerStats.SerializeAsString();
            const auto& actual = observed.GetResult()->GetColumnVerified(0);
            const auto& expected = baseline.GetResult()->GetColumnVerified(0);
            UNIT_ASSERT_VALUES_EQUAL(actual->GetRecordsCount(), totalRows);
            ui32 offset = 0;
            for (const auto& chunk : original) {
                const auto actualChunk = actual->GetChunkSlow(offset);
                UNIT_ASSERT(actualChunk.GetArray()->Equals(expected->GetChunkSlow(offset).GetArray()));
                UNIT_ASSERT(actualChunk.GetArray()->Equals(chunk->GetChunkSlow(0).GetArray()));
                offset += chunk->GetRecordsCount();
            }
            UNIT_ASSERT_VALUES_EQUAL(assemblerStats.SerializeAsString(), reported);
        }
    }
}
