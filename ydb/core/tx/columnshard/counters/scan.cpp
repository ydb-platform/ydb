#include "scan.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/formats/arrow/program/graph_execute.h>
#include <ydb/core/tx/columnshard/engines/metadata_accessor.h>

#include <algorithm>
#include <functional>

namespace NKikimr::NColumnShard {

TScanCounters::TScanCounters(const TString& module)
    : TBase(module)
    , HasResultsAckRequest(TBase::GetDeriviative("HasResultsAckRequest"))
    , NoResultsAckRequest(TBase::GetDeriviative("NoResultsAckRequest"))
    , AckWaitingDuration(TBase::GetDeriviative("AckWaitingDuration"))

    , NoScanRecords(TBase::GetDeriviative("NoScanRecords"))
    , NoScanIntervals(TBase::GetDeriviative("NoScanIntervals"))
    , LinearScanRecords(TBase::GetDeriviative("LinearScanRecords"))
    , LinearScanIntervals(TBase::GetDeriviative("LinearScanIntervals"))
    , LogScanRecords(TBase::GetDeriviative("LogScanRecords"))
    , LogScanIntervals(TBase::GetDeriviative("LogScanIntervals"))
    , NoIndexBlobs(TBase::GetDeriviative("Indexes/NoData/Blobs/Count"))
    , NoIndex(TBase::GetDeriviative("Indexes/NoData/Index/Count"))
    , RecordsAcceptedByIndex(TBase::GetDeriviative("Indexes/Accepted/Records"))
    , RecordsDeniedByIndex(TBase::GetDeriviative("Indexes/Denied/Records"))
    , RecordsAcceptedByHeader(TBase::GetDeriviative("Headers/Accepted/Records"))
    , RecordsDeniedByHeader(TBase::GetDeriviative("Headers/Denied/Records"))
    , DictionaryOnlyOptimizationCount(TBase::GetDeriviative("Dictionary/OnlyOptimization/Count"))
    , DistinctLimitSyncPointInvocations(TBase::GetDeriviative("DistinctLimit/SyncPoint/Invocations"))
    , PredicateFilterInvocations(TBase::GetDeriviative("PredicateFilter/Invocations"))
    , EarlyInFlightReleaseCount(TBase::GetDeriviative("EarlyInFlightRelease/Count"))
    , HangingRequests(TBase::GetDeriviative("HangingRequests"))

    , HistogramReadMetadataDurationMs(TBase::GetHistogram("Portions/ReadMetadataDurationMs", NMonitoring::ExponentialHistogram(15, 2, 8)))

    , ProcessedSourceCount(TBase::GetDeriviative("ProcessedSource/Count"))
    , ProcessedSourceRawBytes(TBase::GetDeriviative("ProcessedSource/RawBytes"))
    , ProcessedSourceRecords(TBase::GetDeriviative("ProcessedSource/Records"))
    , ProcessedSourceEmptyCount(TBase::GetDeriviative("ProcessedSource/Empty/Count"))
    , StartedSourceConflictingCount(TBase::GetDeriviative("StartedSource/Conflicting/Count"))
    , StartedSourceNonconflictingCount(TBase::GetDeriviative("StartedSource/Nonconflicting/Count"))
    , HistogramFilteredResultCount(TBase::GetHistogram("ProcessedSource/Filtered/Count", NMonitoring::ExponentialHistogram(20, 2)))
{
    SubColumnCounters = std::make_shared<TSubColumnCounters>(CreateSubGroup("Speciality", "SubColumns"));
    DuplicateFilteringCounters = std::make_shared<TDuplicateFilteringCounters>();
    SimpleDuplicateFilteringCounters = std::make_shared<TSimpleDuplicateFilteringCounters>();

    ScanIntervalState = std::make_shared<TScanIntervalState>(*this);
    ResourcesSubscriberCounters = std::make_shared<NOlap::NResourceBroker::NSubscribe::TSubscriberCounters>();
    ScanDurationByStatus.resize((ui32)EStatusFinish::COUNT);
    ScansFinishedByStatus.resize((ui32)EStatusFinish::COUNT);
    ui32 idx = 0;
    for (auto&& i : GetEnumAllValues<EStatusFinish>()) {
        if (i == EStatusFinish::COUNT) {
            continue;
        }
        ScanDurationByStatus[(ui32)i] =
            TBase::GetHistogram("ScanDuration/" + ::ToString(i) + "/Milliseconds", NMonitoring::ExponentialHistogram(18, 2, 1));
        ScansFinishedByStatus[(ui32)i] = TBase::GetDeriviative("ScansFinished/" + ::ToString(i));
        YDB_LOG_VERIFY(idx == (ui32)i);
        ++idx;
    }
}

void TScanCounters::FillStats(::NKikimrTableStats::TTableStats& output) const {
    output.SetRangeReads(ScansFinishedByStatus[(ui32)EStatusFinish::Success]->Val());
}

TConcreteScanCounters::TConcreteScanCounters(const TScanCounters& counters,
    const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph>& program, std::optional<NOlap::NReader::EReaderClass> statsReader)
    : TBase(counters)
    , FetchingStepCounters(statsReader ? TMetastepCounters::ForReader(*statsReader) : std::nullopt)
{
    if (program) {
        for (auto&& i : program->GetNodes()) {
            SkipNodesCount.emplace(i.first, std::make_shared<TAtomicCounter>());
            ExecuteNodesCount.emplace(i.first, std::make_shared<TAtomicCounter>());
        }
    }
}

TString TConcreteScanCounters::TPerStepCounters::DebugString() const {
    return TStringBuilder() << "ExecutionDuration:" << NKqp::FormatDurationAsMilliseconds(ExecutionDuration) << ";"
                            << "WaitDuration:" << NKqp::FormatDurationAsMilliseconds(WaitDuration) << ";"
                            << "RawBytesRead:" << RawBytesRead;
}

THashMap<TString, TConcreteScanCounters::TPerStepCounters> TConcreteScanCounters::ReadStepsCounters() const {
    THashMap<TString, TPerStepCounters> counters;
    auto lock = AtomicStepCounters.ReadGuard();
    for (auto& [k, v] : lock.Value) {
        TPerStepCounters thisCounters;
        thisCounters.ExecutionDuration = TDuration::MicroSeconds(v.ExecutionDurationMicroSeconds->Val());
        thisCounters.WaitDuration = TDuration::MicroSeconds(v.WaitDurationMicroSeconds->Val());
        thisCounters.RawBytesRead = v.RawBytesRead->Val();
        counters[k] = thisCounters;
    }
    return counters;
}

TString TConcreteScanCounters::StepsCountersDebugString() const {
    auto counters = ReadStepsCounters();
    TPerStepCounters sum;
    TStringBuilder bld;
    bld << "per_step_counters:(";
    for (auto& [k, v] : counters) {
        sum.ExecutionDuration += v.ExecutionDuration;
        sum.WaitDuration += v.WaitDuration;
        sum.RawBytesRead += v.RawBytesRead;
        bld << "[StepName: " << k << "; " << v.DebugString() << "],\n";
    }
    if (!counters.empty()) {
        bld.pop_back();   // \n
        bld.pop_back();   // ,
    }
    bld << ");";
    bld << "counters_summ_across_all_steps:(";
    bld << "[StepName: AllSteps; " << sum.DebugString() << "])\n";
    return bld;
}

namespace {

TStep& AddStep(TMetastep& metastep, const char* name) {
    auto& step = *metastep.AddSteps();
    step.SetName(name);
    return step;
}

void MergeColumnIds(google::protobuf::RepeatedField<ui32>& target, const google::protobuf::RepeatedField<ui32>& source) {
    if (source.empty() || std::equal(target.begin(), target.end(), source.begin(), source.end())) {
        return;
    }
    target.Add(source.begin(), source.end());
    std::sort(target.begin(), target.end());
    target.Truncate(std::unique(target.begin(), target.end()) - target.begin());
}

void MergeMeasurement(TMeasurement& target, const TMeasurement& source) {
    target.SetSum(target.GetSum() + source.GetSum());
    target.SetCount(target.GetCount() + source.GetCount());
}

void MergeAssemble(TAssembleDetails& target, const TAssembleDetails& source) {
    auto& columns = *target.MutableColumns();
    for (const auto& column : source.GetColumns()) {
        const auto it = std::find_if(columns.begin(), columns.end(), [&column](const auto& current) {
            return current.GetColumnId() == column.GetColumnId() && current.HasCodec() == column.HasCodec() &&
                   current.GetCodec() == column.GetCodec();
        });
        if (it == columns.end()) {
            *columns.Add() = column;
            continue;
        }
        auto& current = *it;
        auto& encodings = *current.MutableEncodings();
        for (const auto& encoding : column.GetEncodings()) {
            if (std::find(encodings.begin(), encodings.end(), encoding) == encodings.end()) {
                *encodings.Add() = encoding;
            }
        }
        if (column.HasInputBytes()) {
            MergeMeasurement(*current.MutableInputBytes(), column.GetInputBytes());
        }
        if (column.HasOutputBytes()) {
            MergeMeasurement(*current.MutableOutputBytes(), column.GetOutputBytes());
        }
    }
}

template <class T>
void MergeFilterRows(T& target, const T& source) {
    if (source.HasInputRows()) {
        MergeMeasurement(*target.MutableInputRows(), source.GetInputRows());
    }
    if (source.HasOutputRows()) {
        MergeMeasurement(*target.MutableOutputRows(), source.GetOutputRows());
    }
}

void MergeReserveMemory(TReserveMemoryDetails& target, const TReserveMemoryDetails& source) {
    auto& stages = *target.MutableRequestedBytes();
    for (const auto& stage : source.GetRequestedBytes()) {
        const auto it = std::find_if(stages.begin(), stages.end(), [&stage](const auto& current) {
            return stage.GetStage() == current.GetStage();
        });
        auto& current = it == stages.end() ? *stages.Add() : *it;
        current.SetStage(stage.GetStage());
        auto& bytesByType = *current.MutableRequestedBytesByMemType();
        for (const auto& [type, bytes] : stage.GetRequestedBytesByMemType()) {
            bytesByType[type] += bytes;
        }
    }
}

void MergeStepDetails(TStep& target, const TStep& source) {
    Y_ABORT_UNLESS(source.GetDetailsCase() == TStep::DETAILS_NOT_SET || target.GetDetailsCase() == source.GetDetailsCase(),
        "Inconsistent details type for step %s", target.GetName().c_str());
    switch (source.GetDetailsCase()) {
        case TStep::kReserveMemory:
            MergeReserveMemory(*target.MutableReserveMemory(), source.GetReserveMemory());
            break;
        case TStep::kFetchColumns: {
            auto& bytesByColumn = *target.MutableFetchColumns()->MutableReadBytesPerColumn();
            for (const auto& [columnId, bytes] : source.GetFetchColumns().GetReadBytesPerColumn()) {
                bytesByColumn[columnId] += bytes;
            }
            break;
        }
        case TStep::kAssemble:
            MergeAssemble(*target.MutableAssemble(), source.GetAssemble());
            break;
        case TStep::kPKFilter: {
            auto& filter = *target.MutablePKFilter();
            MergeColumnIds(*filter.MutableColumnIds(), source.GetPKFilter().GetColumnIds());
            MergeFilterRows(filter, source.GetPKFilter());
            break;
        }
        case TStep::kShardingFilter: {
            auto& filter = *target.MutableShardingFilter();
            MergeColumnIds(*filter.MutableColumnIds(), source.GetShardingFilter().GetColumnIds());
            MergeFilterRows(filter, source.GetShardingFilter());
            break;
        }
        case TStep::kDeletionFilter: {
            auto& filter = *target.MutableDeletionFilter();
            filter.SetSkipped(filter.GetSkipped() + source.GetDeletionFilter().GetSkipped());
            MergeFilterRows(filter, source.GetDeletionFilter());
            break;
        }
        case TStep::kDuplicateFilter:
            MergeFilterRows(*target.MutableDuplicateFilter(), source.GetDuplicateFilter());
            break;
        case TStep::kProgram:
            break;
        case TStep::DETAILS_NOT_SET:
            break;
    }
}

}   // namespace

std::optional<TThreadSafeValue<TConcreteScanCounters::TMetastepCounters>> TConcreteScanCounters::TMetastepCounters::ForReader(
    NOlap::NReader::EReaderClass readerClass) {
    using NOlap::NReader::EReaderClass;
    if (readerClass == EReaderClass::Simple || readerClass == EReaderClass::Trivial) {
        return std::optional<TThreadSafeValue<TMetastepCounters>>(std::in_place);
    }
    return std::nullopt;
}

TConcreteScanCounters::TMetastepCounters::TMetastepCounters() {
    const auto addMetastep = [this](EMetastepKind kind) -> TMetastep& {
        auto& metastep = Metasteps[kind];
        metastep.SetKind(kind);
        return metastep;
    };

    // Depend from TSpecialReadContext::BuildColumnsFetchingPlan

    auto& prepareSource = addMetastep(PREPARE_SOURCE);
    AddStep(prepareSource, "INITIALIZE_SOURCE");
    AddStep(prepareSource, "DETECT_IN_MEM_FLAG");

    auto& shardingFilter = addMetastep(SHARDING_FILTER);
    AddStep(shardingFilter, "ALLOCATE_MEMORY::FILTER").MutableReserveMemory();
    AddStep(shardingFilter, "FETCHING_COLUMNS").MutableFetchColumns();
    AddStep(shardingFilter, "ASSEMBLER::SPEC_SHARDING").MutableAssemble();
    AddStep(shardingFilter, "SHARDING").MutableShardingFilter();

    auto& filterInputs = addMetastep(FETCH_FILTER_INPUTS);
    AddStep(filterInputs, "ALLOCATE_MEMORY::FILTER").MutableReserveMemory();
    AddStep(filterInputs, "FETCHING_COLUMNS").MutableFetchColumns();

    auto& deletionFilter = addMetastep(DELETION_FILTER);
    AddStep(deletionFilter, "ALLOCATE_MEMORY::FILTER").MutableReserveMemory();
    AddStep(deletionFilter, "ASSEMBLER::SPEC_DELETION").MutableAssemble();
    AddStep(deletionFilter, "DELETION").MutableDeletionFilter();

    auto& pkFilter = addMetastep(PK_FILTER);
    AddStep(pkFilter, "ALLOCATE_MEMORY::FILTER").MutableReserveMemory();
    AddStep(pkFilter, "ASSEMBLER::PREDICATE").MutableAssemble();
    AddStep(pkFilter, "PREDICATE").MutablePKFilter();

    AddStep(addMetastep(CONFLICT_CHECK), "CONFLICT_DETECTOR");
    AddStep(addMetastep(DUPLICATE_FILTER), "DUPLICATE").MutableDuplicateFilter();
    AddStep(addMetastep(PROGRAM), "PROGRAM_EXECUTION").MutableProgram();

    auto& fetchProjectionColumns = addMetastep(FETCH_PROJECTION_COLUMNS);
    AddStep(fetchProjectionColumns, "ALLOCATE_MEMORY::FETCHING").MutableReserveMemory();
    AddStep(fetchProjectionColumns, "FETCHING_COLUMNS").MutableFetchColumns();
    AddStep(fetchProjectionColumns, "ASSEMBLER::LAST").MutableAssemble();

    auto& buildResult = addMetastep(BUILD_RESULT);
    AddStep(buildResult, "BUILD_STAGE_RESULT");
    AddStep(buildResult, "PREPARE_RESULT");
    AddStep(buildResult, "BUILD_RESULT");
}

TStep& TConcreteScanCounters::TMetastepCounters::GetStep(EMetastepKind kind, TStringBuf name) {
    Y_ABORT_UNLESS(kind > UNSPECIFIED && kind < EMetastepKind_ARRAYSIZE);
    Y_ABORT_UNLESS(!name.empty());
    auto& metastep = Metasteps[kind];
    const auto& steps = metastep.GetSteps();
    const auto position = std::find_if(steps.begin(), steps.end(), [name](const TStep& step) {
        return TStringBuf(step.GetName()) == name;
    });
    Y_ABORT_UNLESS(position != steps.end(), "Unexpected step %.*s for metastep %d", static_cast<int>(name.size()), name.data(), kind);
    const size_t index = position - steps.begin();
    return *metastep.MutableSteps(index);
}

void TConcreteScanCounters::AddStepExecution(EMetastepKind kind, const TStep& description, TDuration activeTime) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, description.GetName());
    MergeStepDetails(step, description);
    step.SetCalls(step.GetCalls() + 1);
    step.SetActiveTimeUs((TDuration::MicroSeconds(step.GetActiveTimeUs()) + activeTime).MicroSeconds());
}

void TConcreteScanCounters::AddStepWait(EMetastepKind kind, TStringBuf name, TDuration waitTime) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, name);
    step.SetWaitTimeUs((TDuration::MicroSeconds(step.GetWaitTimeUs()) + waitTime).MicroSeconds());
}

void TConcreteScanCounters::AddStepDetails(EMetastepKind kind, const TStep& description) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, description.GetName());
    MergeStepDetails(step, description);
}

std::optional<TScanStats> TConcreteScanCounters::GetStepStats() const {
    if (!FetchingStepCounters) {
        return std::nullopt;
    }
    auto lock = FetchingStepCounters->ReadGuard();
    TScanStats stats;
    for (const auto& metastep : lock.Value.Metasteps) {
        if (metastep.GetKind() != UNSPECIFIED) {
            *stats.AddMetasteps() = metastep;
        }
    }
    return stats;
}

TConcreteScanCounters::TPerStepAtomicCounters TConcreteScanCounters::CountersForStep(TStringBuf stepName) const {
    {
        auto lock = AtomicStepCounters.ReadGuard();
        auto* counterIfExists = lock.Value.FindPtr(stepName);
        if (counterIfExists) [[likely]] {
            return *counterIfExists;   // Copy made while lock is held
        }
    }
    auto lock = AtomicStepCounters.WriteGuard();
    auto [it, ok] = lock.Value.emplace(stepName, TPerStepAtomicCounters{});
    return it->second;
}

}   // namespace NKikimr::NColumnShard
