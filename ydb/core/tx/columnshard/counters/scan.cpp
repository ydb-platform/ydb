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

template <class T, class TEqual = std::equal_to<>>
void AppendUnique(google::protobuf::RepeatedPtrField<T>& target, const google::protobuf::RepeatedPtrField<T>& source, TEqual equal = {}) {
    for (const auto& item : source) {
        if (std::none_of(target.begin(), target.end(), [&](const T& current) {
                return equal(current, item);
            })) {
            *target.Add() = item;
        }
    }
}

void MergeColumns(google::protobuf::RepeatedPtrField<TColumn>& target, const google::protobuf::RepeatedPtrField<TColumn>& source) {
    AppendUnique(target, source, [](const TColumn& lhs, const TColumn& rhs) {
        return lhs.GetId() == rhs.GetId() && lhs.GetName() == rhs.GetName();
    });
}

void MergeReserveMemory(TReserveMemoryDetails& target, const TReserveMemoryDetails& source) {
    auto& stages = *target.MutableStages();
    for (const auto& stage : source.GetStages()) {
        const auto it = std::find_if(stages.begin(), stages.end(), [&stage](const auto& current) {
            return stage.GetStage() == current.GetStage();
        });
        auto& current = it == stages.end() ? *stages.Add() : *it;
        current.SetStage(stage.GetStage());
        AppendUnique(*current.MutableMemoryTypes(), stage.GetMemoryTypes());
    }
    if (source.HasRequestedBytes()) {
        target.SetRequestedBytes(target.GetRequestedBytes() + source.GetRequestedBytes());
    }
}

void MergeBuildResult(TBuildResultDetails& target, const TBuildResultDetails& source) {
    if (source.HasPageBounds()) {
        const auto& bounds = source.GetPageBounds();
        if (target.HasPageBounds()) {
            auto& current = *target.MutablePageBounds();
            current.SetMinStartIndex(std::min(current.GetMinStartIndex(), bounds.GetMinStartIndex()));
            current.SetMaxStartIndex(std::max(current.GetMaxStartIndex(), bounds.GetMaxStartIndex()));
            current.SetMinRecordsCount(std::min(current.GetMinRecordsCount(), bounds.GetMinRecordsCount()));
            current.SetMaxRecordsCount(std::max(current.GetMaxRecordsCount(), bounds.GetMaxRecordsCount()));
        } else {
            *target.MutablePageBounds() = bounds;
        }
    }
}

void MergeStepDetails(TStep& target, const TStep& source) {
    switch (source.GetDetailsCase()) {
        case TStep::kReserveMemory:
            MergeReserveMemory(*target.MutableReserveMemory(), source.GetReserveMemory());
            break;
        case TStep::kFetchColumns:
            MergeColumns(*target.MutableFetchColumns()->MutableColumns(), source.GetFetchColumns().GetColumns());
            break;
        case TStep::kAssemble:
            MergeColumns(*target.MutableAssemble()->MutableColumns(), source.GetAssemble().GetColumns());
            break;
        case TStep::kPKFilter:
            MergeColumns(*target.MutablePKFilter()->MutableColumns(), source.GetPKFilter().GetColumns());
            AppendUnique(*target.MutablePKFilter()->MutablePredicates(), source.GetPKFilter().GetPredicates());
            break;
        case TStep::kShardingFilter:
            MergeColumns(*target.MutableShardingFilter()->MutableColumns(), source.GetShardingFilter().GetColumns());
            break;
        case TStep::kDeletionFilter:
            MergeColumns(*target.MutableDeletionFilter()->MutableColumns(), source.GetDeletionFilter().GetColumns());
            break;
        case TStep::kPrepareResult: {
            auto& flags = *target.MutablePrepareResult()->MutableStartResultBuildingInplace();
            for (const bool flag : source.GetPrepareResult().GetStartResultBuildingInplace()) {
                if (std::find(flags.begin(), flags.end(), flag) == flags.end()) {
                    flags.Add(flag);
                }
            }
            break;
        }
        case TStep::kBuildResult:
            MergeBuildResult(*target.MutableBuildResult(), source.GetBuildResult());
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
    AddStep(addMetastep(DUPLICATE_FILTER), "DUPLICATE");
    AddStep(addMetastep(PROGRAM), "PROGRAM_EXECUTION");

    auto& fetchColumns = addMetastep(FETCH_COLUMNS);
    AddStep(fetchColumns, "ALLOCATE_MEMORY::FETCHING").MutableReserveMemory();
    AddStep(fetchColumns, "FETCHING_COLUMNS").MutableFetchColumns();
    AddStep(fetchColumns, "ASSEMBLER::LAST").MutableAssemble();

    auto& buildResult = addMetastep(BUILD_RESULT);
    AddStep(buildResult, "BUILD_STAGE_RESULT");
    AddStep(buildResult, "PREPARE_RESULT").MutablePrepareResult();
    AddStep(buildResult, "BUILD_RESULT").MutableBuildResult();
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

namespace {

void RecordStepMeasurement(TMeasurement& counter, ui64 value) {
    counter.SetSum(counter.GetSum() + value);
    counter.SetCount(counter.GetCount() + 1);
}

}   // namespace

void TConcreteScanCounters::AddStepExecution(EMetastepKind kind, const TStep& description, TDuration activeTime, std::optional<ui64> inputRows,
    std::optional<ui64> outputRows, std::optional<ui64> inputBytes, std::optional<ui64> outputBytes) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, description.GetName());
    Y_ABORT_UNLESS(description.GetDetailsCase() == TStep::DETAILS_NOT_SET || step.GetDetailsCase() == description.GetDetailsCase(),
        "Inconsistent details type for step %s", step.GetName().c_str());
    MergeStepDetails(step, description);
    step.SetCalls(step.GetCalls() + 1);
    step.SetActiveTimeUs((TDuration::MicroSeconds(step.GetActiveTimeUs()) + activeTime).MicroSeconds());
    if (inputRows) {
        RecordStepMeasurement(*step.MutableInputRows(), *inputRows);
    }
    if (outputRows) {
        RecordStepMeasurement(*step.MutableOutputRows(), *outputRows);
    }
    if (inputBytes) {
        RecordStepMeasurement(*step.MutableInputBytes(), *inputBytes);
    }
    if (outputBytes) {
        RecordStepMeasurement(*step.MutableOutputBytes(), *outputBytes);
    }
}

void TConcreteScanCounters::AddStepWait(EMetastepKind kind, TStringBuf name, TDuration waitTime) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, name);
    step.SetWaitTimeUs((TDuration::MicroSeconds(step.GetWaitTimeUs()) + waitTime).MicroSeconds());
}

void TConcreteScanCounters::AddStepReadBytes(EMetastepKind kind, TStringBuf name, ui64 readBytes) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    RecordStepMeasurement(*lock.Value.GetStep(kind, name).MutableReadBytes(), readBytes);
}

void TConcreteScanCounters::AddStepRequestedBytes(EMetastepKind kind, TStringBuf name, ui64 requestedBytes) const {
    if (!FetchingStepCounters) {
        return;
    }
    auto lock = FetchingStepCounters->WriteGuard();
    auto& step = lock.Value.GetStep(kind, name);
    Y_ABORT_UNLESS(step.HasReserveMemory());
    auto& reserve = *step.MutableReserveMemory();
    reserve.SetRequestedBytes(reserve.GetRequestedBytes() + requestedBytes);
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
