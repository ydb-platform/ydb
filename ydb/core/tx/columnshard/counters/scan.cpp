#include "scan.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/formats/arrow/program/graph_execute.h>
#include <ydb/core/kqp/common/stats/cs_scan_stats.h>

#include <algorithm>
#include <functional>
#include <utility>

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

TConcreteScanCounters::TConcreteScanCounters(
    const TScanCounters& counters, const std::shared_ptr<NArrow::NSSA::NGraph::NExecution::TCompiledGraph>& program)
    : TBase(counters)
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

void AddReserveMemoryStep(TMetastep& metastep, const char* name) {
    auto* details = AddStep(metastep, name).MutableReserveMemory();
    details->MutableRequestedBytesByMemType()->Resize(TReserveMemoryDetails::EMemType_ARRAYSIZE, 0);
}

void InitMetastep(TMetastep& metastep, EMetastepKind kind) {
    metastep.SetKind(kind);
    // Keep this order aligned with TSpecialReadContext::BuildColumnsFetchingPlan.
    switch (kind) {
        case PREPARE_SOURCE:
            AddStep(metastep, "INITIALIZE_SOURCE");
            AddStep(metastep, "DETECT_IN_MEM_FLAG");
            break;
        case SHARDING_FILTER:
            AddReserveMemoryStep(metastep, "ALLOCATE_MEMORY::FILTER");
            AddStep(metastep, "FETCHING_COLUMNS").MutableFetchColumns();
            AddStep(metastep, "ASSEMBLER::SPEC_SHARDING").MutableAssemble();
            AddStep(metastep, "SHARDING").MutableShardingFilter();
            break;
        case FETCH_FILTER_INPUTS:
            AddReserveMemoryStep(metastep, "ALLOCATE_MEMORY::FILTER");
            AddStep(metastep, "FETCHING_COLUMNS").MutableFetchColumns();
            break;
        case DELETION_FILTER:
            AddReserveMemoryStep(metastep, "ALLOCATE_MEMORY::FILTER");
            AddStep(metastep, "ASSEMBLER::SPEC_DELETION").MutableAssemble();
            AddStep(metastep, "DELETION").MutableDeletionFilter();
            break;
        case PK_FILTER:
            AddReserveMemoryStep(metastep, "ALLOCATE_MEMORY::FILTER");
            AddStep(metastep, "ASSEMBLER::PREDICATE").MutableAssemble();
            AddStep(metastep, "PREDICATE").MutablePKFilter();
            break;
        case CONFLICT_CHECK:
            AddStep(metastep, "CONFLICT_DETECTOR");
            break;
        case DUPLICATE_FILTER:
            AddStep(metastep, "DUPLICATE").MutableDuplicateFilter();
            break;
        case PROGRAM:
            AddStep(metastep, "PROGRAM_EXECUTION").MutableProgram();
            break;
        case FETCH_PROJECTION_COLUMNS:
            AddReserveMemoryStep(metastep, "ALLOCATE_MEMORY::FETCHING");
            AddStep(metastep, "FETCHING_COLUMNS").MutableFetchColumns();
            AddStep(metastep, "ASSEMBLER::LAST").MutableAssemble();
            break;
        case BUILD_RESULT:
            AddStep(metastep, "BUILD_STAGE_RESULT");
            AddStep(metastep, "PREPARE_RESULT");
            AddStep(metastep, "BUILD_RESULT");
            break;
        default:
            Y_ABORT("Unexpected metastep %d", kind);
    }
}

void MergeSourceStepDetails(TStep& target, const TStep& source) {
    Y_ABORT_UNLESS(source.GetDetailsCase() == TStep::DETAILS_NOT_SET || target.GetDetailsCase() == source.GetDetailsCase(),
        "Inconsistent details type for step %s", target.GetName().c_str());
    NKqp::MergeStepDetails(target, source);
}

TStep& GetStep(TMetastep& metastep, TStringBuf name) {
    Y_ABORT_UNLESS(!name.empty());
    auto& steps = *metastep.MutableSteps();
    const auto position = std::ranges::find_if(steps, [name](const TStep& step) {
        return TStringBuf(step.GetName()) == name;
    });
    Y_ABORT_UNLESS(
        position != steps.end(), "Unexpected step %.*s for metastep %d", static_cast<int>(name.size()), name.data(), metastep.GetKind());
    return *position;
}

}   // namespace

TMetastep& TMetastepCounters::GetMetastep(EMetastepKind kind) {
    Y_ABORT_UNLESS(kind > UNSPECIFIED && kind < EMetastepKind_ARRAYSIZE);
    auto& metasteps = *Stats.MutableMetasteps();
    const auto it = std::ranges::lower_bound(metasteps, kind, {}, &TMetastep::GetKind);
    const int index = it - metasteps.begin();
    if (it == metasteps.end() || it->GetKind() != kind) {
        InitMetastep(*metasteps.Add(), kind);
        for (int i = metasteps.size() - 1; i > index; --i) {
            metasteps.SwapElements(i, i - 1);
        }
    }
    return *metasteps.Mutable(index);
}

void TMetastepCounters::AddStepExecution(EMetastepKind kind, const TStep& description, TDuration activeTime) {
    activeTime -= std::exchange(ActiveTimeReduction, TDuration::Zero());
    auto& metastep = GetMetastep(kind);
    if (!EnteredMetasteps[kind]) {
        metastep.SetCalls(1);
        EnteredMetasteps.set(kind);
    }
    auto& step = GetStep(metastep, description.GetName());
    MergeSourceStepDetails(step, description);
    step.SetCalls(step.GetCalls() + 1);
    step.SetActiveTimeUs((TDuration::MicroSeconds(step.GetActiveTimeUs()) + activeTime).MicroSeconds());
}

void TMetastepCounters::AddStepWait(EMetastepKind kind, TStringBuf name, TDuration waitTime) {
    auto& step = GetStep(GetMetastep(kind), name);
    step.SetWaitTimeUs((TDuration::MicroSeconds(step.GetWaitTimeUs()) + waitTime).MicroSeconds());
}

void TMetastepCounters::AddStepDetails(EMetastepKind kind, const TStep& description) {
    MergeSourceStepDetails(GetStep(GetMetastep(kind), description.GetName()), description);
}

std::optional<TScanStats> TMetastepCounters::TakeStepStats(std::optional<TScanStats> pending) {
    if (Stats.GetMetasteps().empty()) {
        return pending;
    }
    if (!pending) {
        return std::exchange(Stats, {});
    }
    NKqp::MergeScanStats(*pending, Stats);
    Stats.Clear();
    return pending;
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
