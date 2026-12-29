#pragma once

#include "loaded_key_ranges.h"
#include "portion_interval_tree.h"
#include "portions_index.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/counters/engine_logs.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/manager.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/portions/written.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/index/index.h>
#include <ydb/core/tx/columnshard/engines/storage/data_stats/shard_data_stats.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <set>

namespace NKikimr::NOlap {

namespace NLoading {
class TPortionsLoadContext;
}

class TGranulesStorage;
class TColumnChunkLoadContext;
class TVersionedIndex;
class TColumnEngineForLogs;

class TGranuleMeta: TNonCopyable {
private:
    THashMap<ui64, std::shared_ptr<TPortionInfo>> Portions;
    std::set<TSnapshot> Truncates;
    bool Dropped = false;
    // LocalDB metadata is erased, but the portion stays in memory until Complete.
    THashSet<ui64> ErasingPortions;
    THashMap<TInsertWriteId, std::shared_ptr<TWrittenPortionInfo>> InsertedPortions;
    THashMap<ui64, std::shared_ptr<TWrittenPortionInfo>> InsertedPortionsById;
    std::unique_ptr<PortionIntervalTree::TPortionIntervalTree> IntervalTree;

    mutable bool AllowInsertionFlag = false;
    const TInternalPathId PathId;
    const ui32 FirstPKColumnId;
    std::shared_ptr<NDataAccessorControl::IDataAccessorsManager> DataAccessorsManager;
    const NColumnShard::TGranuleDataCounters Counters;
    std::shared_ptr<NColumnShard::TShardDataStats> DataStats;
    std::shared_ptr<IStoragesManager> StoragesManager;
    std::shared_ptr<NStorageOptimizer::IOptimizerPlanner> OptimizerPlanner;
    std::shared_ptr<NDataAccessorControl::IMetadataMemoryManager> MetadataMemoryManager;
    std::unique_ptr<NActualizer::TGranuleActualizationIndex> ActualizationIndex;
    mutable TInstant NextActualizations = TInstant::Zero();

    NGranule::NPortionsIndex::TPortionsIndex PortionsIndex;
    TLoadedKeyRanges LoadedKeyRanges = TLoadedKeyRanges::BuildNothing();

    void OnAddCommittedPortion(const std::shared_ptr<TPortionInfo>& portion, const bool onLoad);
    void OnRemoveCommittedPortion(const std::shared_ptr<TPortionInfo>& portion, const bool publishCounters = true);
    void AddInsertedPortion(const std::shared_ptr<TWrittenPortionInfo>& portion, const bool onLoad);
    std::shared_ptr<TWrittenPortionInfo> ExtractInsertedPortion(const TInsertWriteId insertWriteId);

    TConclusion<std::shared_ptr<TPortionInfo>> GetInnerPortion(const TPortionInfo::TConstPtr& portion) const {
        if (!portion) {
            return TConclusionStatus::Fail("empty input portion pointer");
        }
        auto it = Portions.find(portion->GetPortionId());
        if (it == Portions.end()) {
            return TConclusionStatus::Fail("portion id is incorrect: " + ::ToString(portion->GetPortionId()));
        }
        if (portion->GetPathId() != GetPathId()) {
            return TConclusionStatus::Fail(
                "portion path_id is incorrect: " + ::ToString(portion->GetPathId()) + " != " + ::ToString(GetPathId()));
        }
        return it->second;
    }

public:
    std::vector<TCSMetadataRequest> CollectMetadataRequests() {
        return ActualizationIndex->CollectMetadataRequests(Portions);
    }

    const NStorageOptimizer::IOptimizerPlanner& GetOptimizerPlanner() const {
        return *OptimizerPlanner;
    }

    void StartForcedCompaction(const ui64 operationId, const TSnapshot& requestSnapshot) {
        OptimizerPlanner->StartForcedCompaction(operationId, requestSnapshot);
    }

    void FinishForcedCompaction() {
        OptimizerPlanner->FinishForcedCompaction();
    }

    std::shared_ptr<ITxReader> BuildLoader(const std::shared_ptr<IBlobGroupSelector>& dsGroupSelector, TColumnEngineForLogs& engine);

    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& GetDataAccessorsManager() const {
        return DataAccessorsManager;
    }

    void RefreshTiering(const std::optional<TTiering>& tiering) {
        NActualizer::TAddExternalContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now(), Portions);
        ActualizationIndex->RefreshTiering(tiering, context);
    }

    template <class TModifier>
    void ModifyPortionOnExecute(IDbWrapper& wrapper, const TPortionDataAccessor& portion, const TModifier& modifier) const {
        const auto innerPortion = GetInnerPortion(portion.GetPortionInfoPtr()).DetachResult();
        YDB_LOG_VERIFY((ui64)innerPortion.get() == (ui64)&portion.GetPortionInfo());
        auto copy = innerPortion->MakeCopy();
        modifier(*copy);
        DataStats->RemovePortionOnExecute(*innerPortion);
        DataStats->AddPortionOnExecute(*copy);
        if (!HasAppData() || AppDataVerified().ColumnShardConfig.GetColumnChunksV0Usage()) {
            auto accessorCopy = portion.SwitchPortionInfo(std::move(copy));
            accessorCopy.SaveToDatabase(wrapper, FirstPKColumnId, false);
        } else {
            wrapper.WritePortion(portion.GetBlobIds(), *copy);
        }
    }

    template <class TModifier>
    void ModifyPortionOnComplete(const TPortionInfo::TConstPtr& portion, const TModifier& modifier) {
        const auto innerPortion = GetInnerPortion(portion).DetachResult();
        YDB_LOG_VERIFY((ui64)innerPortion.get() == (ui64)portion.get());
        OnRemoveCommittedPortion(innerPortion, /*publishCounters=*/false);
        modifier(innerPortion);
        OnAddCommittedPortion(innerPortion, /*onLoad=*/false);
    }

    void InsertPortionOnExecute(NTabletFlatExecutor::TTransactionContext& txc, const std::shared_ptr<TPortionDataAccessor>& portion) const;
    void InsertPortionOnComplete(const std::shared_ptr<TPortionDataAccessor>& portion, IColumnEngine& engine);

    void CommitPortionOnExecute(
        NTabletFlatExecutor::TTransactionContext& txc, const TInsertWriteId insertWriteId, const TSnapshot& snapshot) const;
    void CommitPortionOnComplete(const TInsertWriteId insertWriteId, IColumnEngine& engine);

    void AbortPortionOnExecute(
        NTabletFlatExecutor::TTransactionContext& txc, const TInsertWriteId insertWriteId, const TSnapshot ssRemove) const {
        auto it = InsertedPortions.find(insertWriteId);
        YDB_LOG_VERIFY(it != InsertedPortions.end());
        YDB_LOG_VERIFY(InsertedPortionsById.contains(it->second->GetPortionId()));
        it->second->Abort(ssRemove);
        TDbWrapper wrapper(txc.DB, nullptr);
        it->second->CommitToDatabase(wrapper);
        DataStats->CommitInsertedPortionOnExecute(*it->second);
    }

    void AbortPortionOnComplete(const TInsertWriteId insertWriteId, IColumnEngine& engine) {
        CommitPortionOnComplete(insertWriteId, engine);
    }

    void CommitImmediateOnExecute(
        NTabletFlatExecutor::TTransactionContext& txc, const TSnapshot& snapshot, const TPortionDataAccessor& portion) const;

    // a committed portion: the output of compaction, TTL or eviction, or one received by data sharing
    void AppendPortionOnExecute(IDbWrapper& db, const TPortionDataAccessor& portion) const;
    void ErasePortionOnExecute(IDbWrapper& db, const TPortionDataAccessor& portion);

    std::vector<NStorageOptimizer::TTaskDescription> GetOptimizerTasksDescription() const {
        return OptimizerPlanner->GetTasksDescription();
    }

    void ResetOptimizer(const std::shared_ptr<NStorageOptimizer::IOptimizerPlannerConstructor>& constructor,
        std::shared_ptr<IStoragesManager>& storages, const std::shared_ptr<arrow::Schema>& pkSchema);
    void ResetAccessorsManager(const std::shared_ptr<NDataAccessorControl::IManagerConstructor>& constructor,
        const NDataAccessorControl::TManagerConstructionContext& context);

    void RefreshScheme() {
        NActualizer::TAddExternalContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now(), Portions);
        ActualizationIndex->RefreshScheme(context);
    }

    bool IsSchemeActualizationFinished() const {
        return ActualizationIndex->IsSchemeActualizationFinished();
    }

    void ReturnToIndexes(const THashSet<ui64>& portionIds) {
        NActualizer::TAddExternalContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now(), Portions);
        context.SetPortionExclusiveGuarantee(false);
        for (auto&& p : portionIds) {
            auto it = Portions.find(p);
            YDB_LOG_VERIFY(it != Portions.end());
            ActualizationIndex->AddPortion(it->second, context);
        }
    }

    void StartActualizationIndex() {
        ActualizationIndex->Start();
    }

    NJson::TJsonValue OptimizerSerializeToJson() const {
        return OptimizerPlanner->SerializeToJsonVisual();
    }

    NArrow::NMerger::TIntervalPositions GetBucketPositions() const {
        return OptimizerPlanner->GetBucketPositions();
    }

    void BuildActualizationTasks(NActualizer::TTieringProcessContext& context, const TDuration actualizationLag) const;

    std::vector<std::shared_ptr<TColumnEngineChanges>> GetOptimizationTasks(
        std::shared_ptr<TGranuleMeta> self, const std::shared_ptr<NDataLocks::TManager>& locksManager) const {
        return OptimizerPlanner->GetOptimizationTasks(self, locksManager);
    }

    std::shared_ptr<TColumnEngineChanges> GetNextOptimizationTask(
        std::shared_ptr<TGranuleMeta> self, const std::shared_ptr<NDataLocks::TManager>& locksManager) const {
        return OptimizerPlanner->GetNextOptimizationTask(self, locksManager);
    }

    ui32 GetMaxCompactionInflight() const {
        return OptimizerPlanner->GetMaxCompactionInflight();
    }

    bool UsesPullCompactionScheduling() const {
        return OptimizerPlanner->UsesPullCompactionScheduling();
    }

    const NGranule::NPortionsIndex::TPortionsIndex& GetPortionsIndex() const {
        return PortionsIndex;
    }

    std::map<ui32, std::shared_ptr<TPortionInfo>> GetPortionsOlderThenSnapshot(const TSnapshot& border) const {
        std::map<ui32, std::shared_ptr<TPortionInfo>> result;
        for (auto&& i : Portions) {
            if (i.second->RecordSnapshotMin() <= border) {
                result.emplace(i.first, i.second);
            }
        }
        return result;
    }

    void PrefetchPortionsMetadata() {
        if (!MetadataMemoryManager->NeedPrefetch() || Portions.empty()) {
            return;
        }
        auto request = std::make_shared<TDataAccessorsRequest>(NGeneralCache::TPortionsMetadataCachePolicy::EConsumer::FETCH_ON_LOAD);
        for (auto&& p : Portions) {
            request->AddPortion(p.second);
        }
        request->RegisterSubscriber(std::make_shared<TFakeDataAccessorsSubscriber>());
        DataAccessorsManager->AskData(request);
    }

    const NColumnShard::TDataStatsByStorage& GetDataStats() const;
    void PublishTableCounters() const;

    NStorageOptimizer::TOptimizationPriority GetCompactionPriority() const {
        return OptimizerPlanner->GetUsefulMetric();
    }

    void ActualizeOptimizer(const TInstant currentInstant, const TDuration recalcLag) const {
        if (OptimizerPlanner->GetActualizationInstant() + recalcLag < currentInstant) {
            OptimizerPlanner->Actualize(currentInstant);
        }
    }

    void MarkDropped() {
        Dropped = true;
    }

    bool IsDropped() const {
        return Dropped;
    }

    bool IsErasable() const {
        return Portions.empty() && InsertedPortions.empty() && Truncates.empty() && LoadedKeyRanges.CoversAll();
    }

    void OnCompactionStarted();

    void OnCompactionFailed(const TString& reason);
    void OnCompactionFinished();

    void AppendPortion(const std::shared_ptr<TPortionDataAccessor>& info);
    void AppendPortion(const std::shared_ptr<TPortionInfo>& info);

    TString DebugString() const {
        return TStringBuilder() << "(granule:" << GetPathId() << ";"
                                << "path_id:" << GetPathId() << ";"
                                << "size:" << (GetDataStats().GetWritten() + GetDataStats().GetCompacted()).GetBlobBytes() << ";"
                                << "portions_count:" << Portions.size() << ";"
                                << ")";
    }

    bool LoadsChunksAtStart() const {
        return MetadataMemoryManager->LoadsChunksAtStart();
    }

    void AddTruncate(const TSnapshot& snapshot) {
        YDB_LOG_ENSURE(snapshot.Valid());
        YDB_LOG_ENSURE(Truncates.emplace(snapshot).second);
    }

    void EraseTruncate(const TSnapshot& snapshot) {
        YDB_LOG_ENSURE(Truncates.erase(snapshot));
    }

    const std::set<TSnapshot>& GetTruncates() const {
        return Truncates;
    }

    std::optional<TSnapshot> GetLastTruncate() const {
        if (Truncates.empty()) {
            return std::nullopt;
        }
        return *Truncates.rbegin();
    }

    void UpsertPortionOnLoad(const std::shared_ptr<TPortionInfo>& portion);
    void RegisterActivePortions(const std::vector<TPortionInfo::TPtr>& activePortions, bool onLoad);
    // One batch of deferred loading, in the order of the index; returns the committed portions it added
    std::vector<std::shared_ptr<TPortionInfo>> AddPortionsLoadedInBatch(
        const std::vector<std::shared_ptr<TPortionInfo>>& portions, TLoadedKeyRanges&& loadedKeyRanges);
    // the portions without a remove snapshot
    std::vector<std::shared_ptr<TPortionInfo>> GetActivePortions() const;

    const THashMap<ui64, std::shared_ptr<TPortionInfo>>& GetPortions() const {
        return Portions;
    }

    bool HasPortionIntervalTree() const {
        return IntervalTree != nullptr;
    }

    const PortionIntervalTree::TPortionIntervalTree& GetPortionIntervalTreeVerified() const {
        YDB_LOG_VERIFY(HasPortionIntervalTree());
        return *IntervalTree;
    }

    const THashMap<TInsertWriteId, std::shared_ptr<TWrittenPortionInfo>>& GetInsertedPortions() const {
        return InsertedPortions;
    }

    bool HasInsertedPortion(const ui64 portionId) const {
        return InsertedPortionsById.contains(portionId);
    }

    const std::shared_ptr<TWrittenPortionInfo>& GetInsertedPortionVerifiedPtr(const TInsertWriteId portionId) const {
        auto it = InsertedPortions.find(portionId);
        YDB_LOG_VERIFY(it != InsertedPortions.end());
        return it->second;
    }

    std::vector<std::shared_ptr<TPortionInfo>> GetPortionsVector() const {
        std::vector<std::shared_ptr<TPortionInfo>> result;
        for (auto&& i : Portions) {
            result.emplace_back(i.second);
        }
        return result;
    }

    TInternalPathId GetPathId() const {
        return PathId;
    }

    const TLoadedKeyRanges& GetLoadedKeyRanges() const {
        return LoadedKeyRanges;
    }

    void SetLoadedKeyRanges(TLoadedKeyRanges&& loadedKeyRanges) {
        LoadedKeyRanges = std::move(loadedKeyRanges);
        if (LoadedKeyRanges.CoversAll()) {
            PublishTableCounters();
        }
    }

    const TPortionInfo& GetPortionVerified(const ui64 portion) const {
        auto it = Portions.find(portion);
        YDB_LOG_VERIFY(it != Portions.end(),
            {"portionId", portion},
            {"count", Portions.size()});
        return *it->second;
    }

    TPortionInfo::TPtr GetPortionVerifiedPtr(const ui64 portion, const bool committedOnly = true) const {
        {
            auto it = Portions.find(portion);
            if (it != Portions.end()) {
                return it->second;
            }
        }
        YDB_LOG_VERIFY(!committedOnly);
        {
            auto it = InsertedPortionsById.find(portion);
            YDB_LOG_VERIFY(it != InsertedPortionsById.end());
            return it->second;
        }
    }

    std::shared_ptr<TPortionInfo> GetPortionOptional(const ui64 portion, const bool committedOnly = true) const {
        if (auto it = Portions.find(portion); it != Portions.end()) {
            return it->second;
        }

        if (committedOnly) {
            return nullptr;
        }

        auto it = InsertedPortionsById.find(portion);
        return it != InsertedPortionsById.end() ? it->second : nullptr;
    }

    TPortionInfo::TConstPtr GetPortionForAccessorLoad(const ui64 portion) const {
        if (ErasingPortions.contains(portion)) {
            return nullptr;
        }
        return GetPortionOptional(portion, false);
    }

    bool ErasePortionOnComplete(const ui64 portion);

    explicit TGranuleMeta(const TInternalPathId pathId, const TGranulesStorage& owner, const NColumnShard::TGranuleDataCounters& counters,
        const TVersionedIndex& versionedIndex);

    bool Empty() const noexcept {
        return Portions.empty();
    }
};

}   // namespace NKikimr::NOlap
