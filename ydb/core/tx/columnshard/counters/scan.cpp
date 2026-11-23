#include "scan.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/formats/arrow/program/graph_execute.h>

#include <algorithm>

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

std::vector<TConcreteScanCounters::TStepHandle> TConcreteScanCounters::RegisterSteps(const std::vector<TString>& names) const {
    auto lock = FetchingStepCounters->WriteGuard();
    auto& steps = lock.Value;
    std::vector<TStepList::iterator> existing;
    existing.reserve(steps.size());
    for (auto it = steps.begin(); it != steps.end(); ++it) {
        existing.push_back(it);
    }

    // Compute the longest common subsequence of each pair of suffixes.
    std::vector<std::vector<size_t>> matches(names.size() + 1, std::vector<size_t>(existing.size() + 1));
    for (size_t i = names.size(); i != 0; --i) {
        for (size_t j = existing.size(); j != 0; --j) {
            if (names[i - 1] == existing[j - 1]->Name) {
                matches[i - 1][j - 1] = 1 + matches[i][j];
            } else {
                matches[i - 1][j - 1] = std::max(matches[i][j - 1], matches[i - 1][j]);
            }
        }
    }

    std::vector<TStepHandle> handles;
    handles.reserve(names.size());
    size_t i = 0;
    size_t j = 0;
    while (i < names.size()) {
        if (j < existing.size() && names[i] == existing[j]->Name) {
            handles.push_back(TStepHandle(existing[j]));
            ++i;
            ++j;
        } else if (j < existing.size() && matches[i][j + 1] > matches[i + 1][j]) {
            ++j;
        } else {
            // On a tie, keep the earlier existing position available for a later match.
            const auto next = j < existing.size() ? existing[j] : steps.end();
        handles.push_back(TStepHandle(steps.insert(next, TStepCounters{names[i], {}, {}})));
            ++i;
        }
    }
    return handles;
}

namespace {

void RecordStepMeasurement(TStepMeasurementCounters& counter, std::optional<ui64> value) {
    if (value) {
        counter.Sum += *value;
        ++counter.Count;
    }
}

}   // namespace

void TConcreteScanCounters::RecordStepExecution(TStepHandle handle, TDuration activeTime, std::optional<ui64> inputRows,
    std::optional<ui64> outputRows, std::optional<ui64> inputBytes, std::optional<ui64> outputBytes) const {
    auto lock = FetchingStepCounters->WriteGuard();
    auto& statistics = handle.Position->Statistics;
    ++statistics.Calls;
    statistics.ActiveTime += activeTime;
    RecordStepMeasurement(statistics.InputRows, inputRows);
    RecordStepMeasurement(statistics.OutputRows, outputRows);
    RecordStepMeasurement(statistics.InputBytes, inputBytes);
    RecordStepMeasurement(statistics.OutputBytes, outputBytes);
}

void TConcreteScanCounters::AddStepWait(TStepHandle handle, TDuration waitTime) const {
    auto lock = FetchingStepCounters->WriteGuard();
    handle.Position->Statistics.WaitTime += waitTime;
}

void TConcreteScanCounters::AddStepReadBytes(TStepHandle handle, ui64 readBytes) const {
    auto lock = FetchingStepCounters->WriteGuard();
    RecordStepMeasurement(handle.Position->Statistics.ReadBytes, readBytes);
}

std::vector<TStepCounters> TConcreteScanCounters::GetStepStats() const {
    auto lock = FetchingStepCounters->ReadGuard();
    return std::vector<TStepCounters>(lock.Value.begin(), lock.Value.end());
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
