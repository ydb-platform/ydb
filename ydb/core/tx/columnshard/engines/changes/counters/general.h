#pragma once
#include <ydb/core/tx/columnshard/counters/histogram_borders.h>
#include <ydb/core/tx/columnshard/counters/portions.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/signals/owner.h>

#include <library/cpp/containers/concurrent_hash/concurrent_hash.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NOlap::NChanges {

/// The counters of one compaction task reason, under the subgroup reason=<name> of GeneralCompaction: accumulator, level,
/// snapshot_merge, snapshot_prefix and snapshot_move for tiling-s, generic for planners that give none.
class TCompactionTaskReasonCounters: public NColumnShard::TCommonCountersOwner {
private:
    using TBase = NColumnShard::TCommonCountersOwner;
    const NMonitoring::TDynamicCounters::TCounterPtr TasksStarted;
    const NMonitoring::TDynamicCounters::TCounterPtr TasksFinished;
    const NMonitoring::TDynamicCounters::TCounterPtr TasksFailed;
    const NMonitoring::TDynamicCounters::TCounterPtr PortionsIn;
    const NMonitoring::TDynamicCounters::TCounterPtr BytesIn;
    const NMonitoring::TDynamicCounters::TCounterPtr PortionsOut;
    const NMonitoring::TDynamicCounters::TCounterPtr BytesOut;
    /// Raw (uncompressed) bytes: the size compaction holds in memory.
    const NMonitoring::TDynamicCounters::TCounterPtr RawBytesIn;
    const NMonitoring::TDynamicCounters::TCounterPtr RawBytesOut;
    /// Rows: write amplification measured in rows is independent of compression.
    const NMonitoring::TDynamicCounters::TCounterPtr RowsIn;
    const NMonitoring::TDynamicCounters::TCounterPtr RowsOut;
    const NMonitoring::THistogramPtr HistogramRawBytesIn;
    const NMonitoring::THistogramPtr HistogramPortionsIn;
    const NMonitoring::THistogramPtr HistogramBytesIn;
    const NMonitoring::THistogramPtr HistogramPortionsOut;
    const NMonitoring::THistogramPtr HistogramBytesOut;
    const NMonitoring::THistogramPtr HistogramDurationMs;
    const NMonitoring::THistogramPtr HistogramWaitMs;

public:
    TCompactionTaskReasonCounters(const NColumnShard::TCommonCountersOwner& owner)
        : TBase(owner)
        , TasksStarted(TBase::GetDeriviative("Tasks/Started/Count"))
        , TasksFinished(TBase::GetDeriviative("Tasks/Finished/Count"))
        , TasksFailed(TBase::GetDeriviative("Tasks/Failed/Count"))
        , PortionsIn(TBase::GetDeriviative("Tasks/PortionsIn/Count"))
        , BytesIn(TBase::GetDeriviative("Tasks/BytesIn/Bytes"))
        , PortionsOut(TBase::GetDeriviative("Tasks/PortionsOut/Count"))
        , BytesOut(TBase::GetDeriviative("Tasks/BytesOut/Bytes"))
        , RawBytesIn(TBase::GetDeriviative("Tasks/RawBytesIn/Bytes"))
        , RawBytesOut(TBase::GetDeriviative("Tasks/RawBytesOut/Bytes"))
        , RowsIn(TBase::GetDeriviative("Tasks/RowsIn/Count"))
        , RowsOut(TBase::GetDeriviative("Tasks/RowsOut/Count"))
        , HistogramRawBytesIn(TBase::GetHistogram("Tasks/RawBytesIn", NColumnShard::THistorgamBorders::TaskBytesHistogram()))
        , HistogramPortionsIn(TBase::GetHistogram("Tasks/PortionsIn", NColumnShard::THistorgamBorders::TaskCountHistogram()))
        , HistogramBytesIn(TBase::GetHistogram("Tasks/BytesIn", NColumnShard::THistorgamBorders::TaskBytesHistogram()))
        , HistogramPortionsOut(TBase::GetHistogram("Tasks/PortionsOut", NColumnShard::THistorgamBorders::TaskCountHistogram()))
        , HistogramBytesOut(TBase::GetHistogram("Tasks/BytesOut", NColumnShard::THistorgamBorders::TaskBytesHistogram()))
        , HistogramDurationMs(TBase::GetHistogram("Tasks/DurationMs", NMonitoring::ExponentialHistogram(25, 2)))
        , HistogramWaitMs(TBase::GetHistogram("Tasks/WaitMs", NMonitoring::ExponentialHistogram(25, 2)))
    {
    }

    /// `wait` is the time between the task's generation by the planner and its start.
    void OnStart(const ui64 portionsIn, const ui64 bytesIn, const ui64 rawBytesIn, const ui64 rowsIn, const TDuration wait) const {
        TasksStarted->Inc();
        PortionsIn->Add(portionsIn);
        BytesIn->Add(bytesIn);
        RawBytesIn->Add(rawBytesIn);
        RowsIn->Add(rowsIn);
        HistogramPortionsIn->Collect(portionsIn);
        HistogramBytesIn->Collect(bytesIn);
        HistogramRawBytesIn->Collect(rawBytesIn);
        HistogramWaitMs->Collect(wait.MilliSeconds());
    }

    void OnWritten(const ui64 portionsOut, const ui64 bytesOut, const ui64 rawBytesOut, const ui64 rowsOut) const {
        RowsOut->Add(rowsOut);
        PortionsOut->Add(portionsOut);
        BytesOut->Add(bytesOut);
        HistogramPortionsOut->Collect(portionsOut);
        HistogramBytesOut->Collect(bytesOut);
        RawBytesOut->Add(rawBytesOut);
    }

    /// `duration` is counted from the task's start.
    void OnFinish(const bool success, const TDuration duration) const {
        (success ? TasksFinished : TasksFailed)->Inc();
        HistogramDurationMs->Collect(duration.MilliSeconds());
    }
};

class TGeneralCompactionCounters: public NColumnShard::TCommonCountersOwner {
public:
    /// The compaction levels that the per-level counters exist for; a portion with a level beyond them is a verify, so a
    /// planner must not persist one.
    static constexpr ui32 CompactionLevelsLimit = 10;

private:
    using TBase = NColumnShard::TCommonCountersOwner;
    TPortionGroupCounters RepackPortions;
    TPortionGroupCounters RepackInsertedPortions;
    TPortionGroupCounters RepackCompactedPortions;
    THashMap<ui32, TPortionGroupCounters> RepackPortionsFromLevel;
    THashMap<ui32, TPortionGroupCounters> RepackPortionsToLevel;
    THashMap<ui32, TPortionGroupCounters> MovePortionsFromLevel;
    THashMap<ui32, TPortionGroupCounters> MovePortionsToLevel;
    NMonitoring::THistogramPtr HistogramRepackPortionsRawBytes;
    NMonitoring::THistogramPtr HistogramRepackPortionsBlobBytes;
    NMonitoring::THistogramPtr HistogramRepackPortionsCount;
    NMonitoring::THistogramPtr HistogramRepackPortionsRows;
    NMonitoring::THistogramPtr HistogramBlobsWrittenCount;
    NMonitoring::THistogramPtr HistogramBlobsWrittenBytes;
    NMonitoring::THistogramPtr HistogramCompactionDuration;
    NMonitoring::THistogramPtr HistogramTaskGenerationDuration;
    NMonitoring::THistogramPtr HistogramTaskGenerationCount;
    /// An entry is added once per reason and never removed, so a reference to the counters it holds stays valid.
    TConcurrentHashMap<TString, std::shared_ptr<TCompactionTaskReasonCounters>> ByReason;

public:
    TGeneralCompactionCounters()
        : TBase("GeneralCompaction")
        , RepackPortions("ALL", CreateSubGroup("action", "repack"))
        , RepackInsertedPortions("INSERTED", CreateSubGroup("action", "repack"))
        , RepackCompactedPortions("COMPACTED", CreateSubGroup("action", "repack"))
    {
        for (ui32 i = 0; i < CompactionLevelsLimit; ++i) {
            RepackPortionsFromLevel.emplace(
                i, TPortionGroupCounters("level=" + ::ToString(i), CreateSubGroup("action", "repack").CreateSubGroup("direction", "from")));
            RepackPortionsToLevel.emplace(
                i, TPortionGroupCounters("level=" + ::ToString(i), CreateSubGroup("action", "repack").CreateSubGroup("direction", "to")));
            MovePortionsFromLevel.emplace(
                i, TPortionGroupCounters("level=" + ::ToString(i), CreateSubGroup("action", "move").CreateSubGroup("direction", "from")));
            MovePortionsToLevel.emplace(
                i, TPortionGroupCounters("level=" + ::ToString(i), CreateSubGroup("action", "move").CreateSubGroup("direction", "to")));
        }
        HistogramRepackPortionsRawBytes = TBase::GetHistogram("RepackPortions/Raw/Bytes", NMonitoring::ExponentialHistogram(25, 2, 1_KB));
        HistogramRepackPortionsBlobBytes = TBase::GetHistogram("RepackPortions/Blob/Bytes", NMonitoring::ExponentialHistogram(25, 2, 1_KB));
        HistogramRepackPortionsCount = TBase::GetHistogram("RepackPortions/Count", NMonitoring::ExponentialHistogram(15, 2));
        HistogramRepackPortionsRows = TBase::GetHistogram("RepackPortions/Rows", NMonitoring::ExponentialHistogram(25, 2));
        HistogramBlobsWrittenCount = TBase::GetHistogram("BlobsWritten/Count", NMonitoring::ExponentialHistogram(15, 2));
        HistogramBlobsWrittenBytes = TBase::GetHistogram("BlobsWritten/Bytes", NMonitoring::ExponentialHistogram(25, 2, 1_KB));
        HistogramCompactionDuration = TBase::GetHistogram("Compaction/DurationMs", NMonitoring::ExponentialHistogram(25, 2));
        HistogramTaskGenerationDuration = TBase::GetHistogram("TaskGeneration/DurationUs", NMonitoring::ExponentialHistogram(25, 2));
        HistogramTaskGenerationCount = TBase::GetHistogram("TaskGeneration/Count", NMonitoring::LinearHistogram(20, 0, 1));
        // Every known reason exists from the start, so that a graph over a reason that has not run yet shows zero
        // instead of no data.
        for (const char* reason : { "accumulator", "level", "snapshot_merge", "snapshot_prefix", "snapshot_move", "generic" }) {
            ByReason.Insert(reason, std::make_shared<TCompactionTaskReasonCounters>(CreateSubGroup("reason", reason)));
        }
    }

    static const TCompactionTaskReasonCounters& ForReason(const TString& reason) {
        auto* self = Singleton<TGeneralCompactionCounters>();
        return *self->ByReason.InsertIfAbsentWithInit(reason, [self, &reason]() {
            return std::make_shared<TCompactionTaskReasonCounters>(self->CreateSubGroup("reason", reason));
        });
    }

    static void OnRepackPortions(const TSimplePortionsGroupInfo& portions) {
        Singleton<TGeneralCompactionCounters>()->RepackPortions.OnData(portions);
        Singleton<TGeneralCompactionCounters>()->HistogramRepackPortionsCount->Collect(portions.GetCount());
        Singleton<TGeneralCompactionCounters>()->HistogramRepackPortionsBlobBytes->Collect(portions.GetBlobBytes());
        Singleton<TGeneralCompactionCounters>()->HistogramRepackPortionsRawBytes->Collect(portions.GetRawBytes());
        Singleton<TGeneralCompactionCounters>()->HistogramRepackPortionsRows->Collect(portions.GetRecordsCount());
    }

    static void OnRepackPortionsByLevel(const THashMap<ui32, TSimplePortionsGroupInfo>& portions, const ui32 targetLevelIdx) {
        for (auto&& i : portions) {
            auto& counters = (i.first == targetLevelIdx) ? Singleton<TGeneralCompactionCounters>()->RepackPortionsToLevel
                                                         : Singleton<TGeneralCompactionCounters>()->RepackPortionsFromLevel;
            auto it = counters.find(i.first);
            YDB_LOG_VERIFY(it != counters.end());
            it->second.OnData(i.second);
        }
    }

    static void OnMovePortionsByLevel(const THashMap<ui32, TSimplePortionsGroupInfo>& portions, const ui32 targetLevelIdx) {
        for (auto&& i : portions) {
            auto& counters = (i.first == targetLevelIdx) ? Singleton<TGeneralCompactionCounters>()->MovePortionsToLevel
                                                         : Singleton<TGeneralCompactionCounters>()->MovePortionsFromLevel;
            auto it = counters.find(i.first);
            YDB_LOG_VERIFY(it != counters.end());
            it->second.OnData(i.second);
        }
    }

    static void OnRepackInsertedPortions(const TSimplePortionsGroupInfo& portions) {
        Singleton<TGeneralCompactionCounters>()->RepackInsertedPortions.OnData(portions);
    }

    static void OnRepackCompactedPortions(const TSimplePortionsGroupInfo& portions) {
        Singleton<TGeneralCompactionCounters>()->RepackCompactedPortions.OnData(portions);
    }

    static void OnCompactionWriteIndexCompleted(const ui64 blobsWritten, const ui64 bytesWritten) {
        Singleton<TGeneralCompactionCounters>()->HistogramBlobsWrittenCount->Collect(blobsWritten);
        Singleton<TGeneralCompactionCounters>()->HistogramBlobsWrittenBytes->Collect(bytesWritten);
    }

    static void OnCompactionFinished(const ui64 durationMicroSeconds) {
        Singleton<TGeneralCompactionCounters>()->HistogramCompactionDuration->Collect(durationMicroSeconds / 1000);
    }

    static void OnTasksGeneratred(const ui64 durationMicroSeconds, const ui64 count) {
        Singleton<TGeneralCompactionCounters>()->HistogramTaskGenerationDuration->Collect(durationMicroSeconds);
        Singleton<TGeneralCompactionCounters>()->HistogramTaskGenerationCount->Collect(count);
    }
};

}   // namespace NKikimr::NOlap::NChanges
