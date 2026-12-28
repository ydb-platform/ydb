#include "general_compaction.h"
#include "merge_subset.h"

#include "compaction/merger.h"
#include "counters/general.h"

#include <ydb/core/protos/counters_columnshard.pb.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/priorities/usage/service.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NCompaction {

std::vector<TWritePortionInfoWithBlobsResult> TGeneralCompactColumnEngineChanges::BuildAppendedPortionsByChunks(TConstructionContext& context,
    std::vector<TPortionToMerge>&& portions, const std::shared_ptr<TFilteredSnapshotSchema>& resultFiltered,
    const std::shared_ptr<NArrow::NSplitter::TSerializationStats>& stats) noexcept {
    auto shardingActual = context.SchemaVersions.GetShardingInfoActual(GranuleMeta->GetPathId());
    if (portions.empty()) {
        return {};
    }

    NCompaction::TMerger merger(context, SaverContext);
    merger.SetPortionExpectedSize(PortionExpectedSize);
    for (auto&& i : portions) {
        merger.AddBatch(i.GetBatch(), i.GetFilter(), i.GetSchema());
    }

    std::optional<ui64> shardingActualVersion;
    if (shardingActual) {
        shardingActualVersion = shardingActual->GetSnapshotVersion();
    }
    return merger.Execute(stats, CheckPoints, resultFiltered, GranuleMeta->GetPathId(), shardingActualVersion);
}

TConclusionStatus TGeneralCompactColumnEngineChanges::DoConstructBlobs(TConstructionContext& context) noexcept {
    TSimplePortionsGroupInfo insertedPortions;
    TSimplePortionsGroupInfo compactedPortions;
    THashMap<ui32, TSimplePortionsGroupInfo> portionGroups;
    for (auto&& i : SwitchedPortions) {
        portionGroups[i->GetMeta().GetCompactionLevel()].AddPortion(i);
        if (i->GetProduced() == NPortion::EProduced::INSERTED) {
            insertedPortions.AddPortion(i);
        } else if (i->GetProduced() == NPortion::EProduced::SPLIT_COMPACTED) {
            compactedPortions.AddPortion(i);
        } else {
            YDB_LOG_VERIFY(false,
                {"portionProd", i->GetProduced()},
                {"portionType", i->GetPortionType()});
        }
    }
    NChanges::TGeneralCompactionCounters::OnRepackPortions(insertedPortions + compactedPortions);
    NChanges::TGeneralCompactionCounters::OnRepackInsertedPortions(insertedPortions);
    NChanges::TGeneralCompactionCounters::OnRepackCompactedPortions(compactedPortions);
    if (GetPortionsToMove().GetTargetCompactionLevel()) {
        NChanges::TGeneralCompactionCounters::OnRepackPortionsByLevel(portionGroups, *GetPortionsToMove().GetTargetCompactionLevel());
    }

    {
        auto accessors = GetPortionDataAccessors(SwitchedPortions);
        std::set<ui32> seqDataColumnIds;
        std::shared_ptr<TFilteredSnapshotSchema> resultFiltered = context.BuildResultFiltered(accessors, seqDataColumnIds);
        std::shared_ptr<NArrow::NSplitter::TSerializationStats> stats = std::make_shared<NArrow::NSplitter::TSerializationStats>();
        for (auto&& accessor : accessors) {
            stats->Merge(accessor.GetSerializationStat(*resultFiltered, true));
        }

        std::vector<TReadPortionInfoWithBlobs> portions = TReadPortionInfoWithBlobs::RestorePortions(accessors, Blobs, context.SchemaVersions);
        THashSet<ui64> usedPortionIds;
        std::vector<std::shared_ptr<ISubsetToMerge>> currentToMerge;
        for (auto&& i : portions) {
            YDB_LOG_VERIFY(usedPortionIds.emplace(i.GetPortionInfo().GetPortionId()).second);
            currentToMerge.emplace_back(std::make_shared<TReadPortionToMerge>(std::move(i), GranuleMeta, HasDeletions, PortionsIndexSnapshot));
        }

        const auto buildPortionsToMerge = [&](const std::vector<std::shared_ptr<ISubsetToMerge>>& toMerge,
                                              const bool useDeletion) -> TConclusion<std::vector<TPortionToMerge>> {
            std::vector<TPortionToMerge> result;
            for (auto&& i : toMerge) {
                auto mergePortions = i->BuildPortionsToMerge(context, seqDataColumnIds, resultFiltered, usedPortionIds, useDeletion);
                if (mergePortions.IsFail()) {
                    return mergePortions.GetError();
                }
                result.insert(result.end(), mergePortions->begin(), mergePortions->end());
            }
            return result;
        };

        auto shardingActual = context.SchemaVersions.GetShardingInfoActual(GranuleMeta->GetPathId());
        while (true) {
            std::vector<std::shared_ptr<ISubsetToMerge>> toMerge;
            ui64 sumMemory = 0;
            ui64 totalSumMemory = 0;
            std::vector<std::shared_ptr<ISubsetToMerge>> appendedToMerge;
            ui32 subsetsCount = 0;
            for (auto&& i : currentToMerge) {
                if (NYDBTest::TControllers::GetColumnShardController()->CheckPortionsToMergeOnCompaction(
                        sumMemory + i->GetColumnMaxChunkMemory(), subsetsCount) &&
                    subsetsCount > 1) {
                    auto mergePortions = buildPortionsToMerge(toMerge, false);
                    if (mergePortions.IsFail()) {
                        return mergePortions.GetError();
                    }
                    auto merged = BuildAppendedPortionsByChunks(context, mergePortions.DetachResult(), resultFiltered, stats);
                    if (merged.size()) {
                        appendedToMerge.emplace_back(
                            std::make_shared<TWritePortionsToMerge>(std::move(merged), GranuleMeta, HasDeletions, PortionsIndexSnapshot));
                    }
                    toMerge.clear();
                    sumMemory = 0;
                    subsetsCount = 0;
                }
                sumMemory += i->GetColumnMaxChunkMemory();
                totalSumMemory += i->GetColumnMaxChunkMemory();
                toMerge.emplace_back(i);
                ++subsetsCount;
            }
            if (toMerge.size()) {
                auto mergePortions = buildPortionsToMerge(toMerge, appendedToMerge.empty());
                if (mergePortions.IsFail()) {
                    return mergePortions.GetError();
                }
                auto merged = BuildAppendedPortionsByChunks(context, mergePortions.DetachResult(), resultFiltered, stats);
                if (appendedToMerge.size()) {
                    if (merged.size()) {
                        appendedToMerge.emplace_back(
                            std::make_shared<TWritePortionsToMerge>(std::move(merged), GranuleMeta, HasDeletions, PortionsIndexSnapshot));
                    }
                } else {
                    context.Counters.OnCompactionCorrectMemory(totalSumMemory);
                    AppendedPortions = std::move(merged);
                    break;
                }
            }
            if (!appendedToMerge.size()) {
                break;
            }
            context.Counters.OnCompactionHugeMemory(totalSumMemory, appendedToMerge.size());
            currentToMerge = std::move(appendedToMerge);
        }
    }

    if (IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD)) {
        TStringBuilder sbSwitched;
        sbSwitched << "";
        for (auto&& p : SwitchedPortions) {
            sbSwitched << p->DebugString() << ";";
        }
        sbSwitched << "";

        TStringBuilder sbAppended;
        for (auto&& p : AppendedPortions) {
            sbAppended << p.GetPortionConstructor().DebugString() << ";";
        }
        YDB_LOG_DEBUG("",
            {"event", "blobs_created_diff"},
            {"appended", sbAppended},
            {"switched", sbSwitched});
    }
    YDB_LOG_INFO("",
        {"event", "blobs_created"},
        {"appended", AppendedPortions.size()},
        {"switched", SwitchedPortions.size()});

    return TConclusionStatus::Success();
}

void TGeneralCompactColumnEngineChanges::DoWriteIndexOnComplete(NColumnShard::TColumnShard* self, TWriteIndexCompleteContext& context) {
    TBase::DoWriteIndexOnComplete(self, context);
    if (self) {
        self->Counters.GetTabletCounters()->OnCompactionWriteIndexCompleted(
            context.FinishedSuccessfully, context.BlobsWritten, context.BytesWritten);
    }
    NChanges::TGeneralCompactionCounters::OnCompactionWriteIndexCompleted(context.BlobsWritten, context.BytesWritten);
    ui64 rawBytesOut = 0;
    ui64 rowsOut = 0;
    for (const auto& portion : AppendedPortions) {
        const auto& info = portion.GetPortionResult().GetPortionInfo();
        rawBytesOut += info.GetTotalRawBytes();
        rowsOut += info.GetRecordsCount();
    }
    NChanges::TGeneralCompactionCounters::ForReason(GetTaskReason()).OnWritten(AppendedPortions.size(), context.BytesWritten, rawBytesOut,
        rowsOut);
}

void TGeneralCompactColumnEngineChanges::DoStart(NColumnShard::TColumnShard& self) {
    YDB_LOG_VERIFY(PrioritiesAllocationGuard);
    TBase::DoStart(self);
    const TSimplePortionsGroupInfo compacted = GranuleMeta->GetDataStats().GetCompacted();
    self.Counters.GetCSCounters().OnSplitCompactionInfo(compacted.GetBlobBytes(), compacted.GetCount());
    StartMonotonic = TMonotonic::Now();
    ui64 bytesIn = 0;
    ui64 rawBytesIn = 0;
    ui64 rowsIn = 0;
    for (const auto& p : SwitchedPortions) {
        bytesIn += p->GetTotalBlobBytes();
        rawBytesIn += p->GetTotalRawBytes();
        rowsIn += p->GetRecordsCount();
    }
    // A metadata move reads nothing: its moved portions count as inputs with zero bytes.
    NChanges::TGeneralCompactionCounters::ForReason(GetTaskReason()).OnStart(SwitchedPortions.size() + GetPortionsToMove().GetSize(), bytesIn,
        rawBytesIn, rowsIn, *StartMonotonic - CreationMonotonic);
}

void TGeneralCompactColumnEngineChanges::DoOnFinish(NColumnShard::TColumnShard& self, TChangesFinishContext& context) {
    TBase::DoOnFinish(self, context);
    // A change aborted before its start is not a task of the per-reason counters.
    if (StartMonotonic) {
        NChanges::TGeneralCompactionCounters::ForReason(GetTaskReason()).OnFinish(context.FinishedSuccessfully,
            TMonotonic::Now() - *StartMonotonic);
    }
}

NColumnShard::ECumulativeCounters TGeneralCompactColumnEngineChanges::GetCounterIndex(const bool isSuccess) const {
    return isSuccess ? NColumnShard::COUNTER_COMPACTION_SUCCESS : NColumnShard::COUNTER_COMPACTION_FAIL;
}

void TGeneralCompactColumnEngineChanges::AddCheckPoint(const NArrow::NMerger::TSortableBatchPosition& position, const bool include) {
    CheckPoints.InsertPosition(position, include);
}

std::shared_ptr<TGeneralCompactColumnEngineChanges::IMemoryPredictor> TGeneralCompactColumnEngineChanges::BuildMemoryPredictor() {
    return std::make_shared<TMemoryPredictorChunkedPolicy>();
}

ui64 TGeneralCompactColumnEngineChanges::TMemoryPredictorChunkedPolicy::AddPortion(const TPortionInfo::TConstPtr& portionInfo) {
    SumMemoryFix += portionInfo->GetRecordsCount() * (2 * sizeof(ui64) + sizeof(ui32) + sizeof(ui16)) + portionInfo->GetTotalBlobBytes();
    SumMemoryRaw += portionInfo->GetTotalRawBytes();
    return SumMemoryFix + std::min<ui64>(SumMemoryRaw,
                              NYDBTest::TControllers::GetColumnShardController()->GetConfig().GetMemoryLimitMergeOnCompactionRawData());
}

}   // namespace NKikimr::NOlap::NCompaction
