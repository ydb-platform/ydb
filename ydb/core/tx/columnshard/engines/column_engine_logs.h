#pragma once

#include "column_engine.h"
#include "defs.h"

#include "changes/actualization/controller/controller.h"
#include "scheme/tier_info.h"
#include "scheme/versions/preset_schemas.h"
#include "storage/granule/granule.h"
#include "storage/granule/storage.h"

#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/common/scalars.h>
#include <ydb/core/tx/columnshard/counters/common_data.h>
#include <ydb/core/tx/columnshard/counters/engine_logs.h>
#include <ydb/core/tx/columnshard/data_accessor/manager.h>

#include <functional>

namespace NKikimr::NArrow {
struct TSortDescription;
}

namespace NKikimr::NOlap {

class TCompactColumnEngineChanges;
class TTTLColumnEngineChanges;
class TChangesWithAppend;
class TCompactColumnEngineChanges;
class TCleanupPortionsColumnEngineChanges;
class TCleanupTablesColumnEngineChanges;
class TRemovePortionsChange;

namespace NDataSharing {
class TDestinationSession;
}

namespace NEngineLoading {
class TEngineShardingInfoReader;
class TEngineCountersReader;
}   // namespace NEngineLoading

struct TReadMetadata;

class TColumnEngineForLogs: public IColumnEngine {
    friend class TCompactColumnEngineChanges;
    friend class TTTLColumnEngineChanges;
    friend class TChangesWithAppend;
    friend class TCompactColumnEngineChanges;
    friend class TCleanupPortionsColumnEngineChanges;
    friend class TCleanupTablesColumnEngineChanges;
    friend class NDataSharing::TDestinationSession;
    friend class NEngineLoading::TEngineShardingInfoReader;
    friend class NEngineLoading::TEngineCountersReader;
    friend class TRemovePortionsChange;

private:
    bool ActualizationStarted = false;
    bool AllPortionsLoaded = true;
    const NColumnShard::TEngineLogsCounters SignalCounters;
    std::shared_ptr<TGranulesStorage> GranulesStorage;
    std::shared_ptr<NDataAccessorControl::IDataAccessorsManager> DataAccessorsManager;
    std::shared_ptr<IStoragesManager> StoragesManager;

    std::shared_ptr<NActualizer::TController> ActualizationController;
    std::shared_ptr<TSchemaObjectsCache> SchemaObjectsCache;
    TVersionedPresetSchemas VersionedSchemas;

    void InitDerivedState();
    void RegisterSchemaVersion(const TSnapshot& snapshot, TObjectCache<TSchemaVersionId, TIndexInfo>::TEntryGuard&& indexInfo);

public:
    NMonitoring::TDynamicCounters::TCounterPtr GetBadPortionsCounter() const {
        return SignalCounters.BadPortionsCount;
    }

    const TVersionedPresetSchemas& GetVersionedSchemas() const {
        return VersionedSchemas;
    }

    TVersionedPresetSchemas& MutableVersionedSchemas() {
        return VersionedSchemas;
    }

    virtual const std::shared_ptr<const TVersionedIndex>& GetVersionedIndexReadonlyCopy() override {
        return VersionedSchemas.GetDefaultVersionedIndexCopy();
    }

    TVersionedIndex& MutableVersionedIndex() {
        return VersionedSchemas.MutableDefaultVersionedIndex();
    }

    const std::shared_ptr<NActualizer::TController>& GetActualizationController() const {
        return ActualizationController;
    }

    ui64* GetLastPortionPointer() {
        return &LastPortion;
    }

    ui64 BuildNextPortionId(IDbWrapper& db) {
        db.WriteCounter(LAST_PORTION, ++LastPortion);
        return LastPortion;
    }

    TInsertWriteId BuildNextInsertWriteId(IDbWrapper& db) {
        db.WriteCounter(LAST_INSERT_WRITE_ID, ++LastInsertWriteId);
        return TInsertWriteId(LastInsertWriteId);
    }

    enum ETableIdx {
        GRANULES = 0,
    };

    enum ECounterIds {
        LAST_PORTION = 1,
        LAST_GRANULE,
        LAST_PLAN_STEP,
        LAST_TX_ID,
        LAST_INSERT_WRITE_ID,
    };

    enum class EStatsUpdateType {
        SUB = 0,
        ADD,
    };

    TColumnEngineForLogs(const ui64 tabletId, const std::shared_ptr<TSchemaObjectsCache>& schemaCache,
        const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
        const std::shared_ptr<IStoragesManager>& storagesManager, const TSnapshot& snapshot, const ui64 presetId,
        const TSchemaVersionView& schema, const std::shared_ptr<NColumnShard::TShardDataStats>& dataStats);
    TColumnEngineForLogs(const ui64 tabletId, const std::shared_ptr<TSchemaObjectsCache>& schemaCache,
        const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
        const std::shared_ptr<IStoragesManager>& storagesManager, const TSnapshot& snapshot, TIndexInfo&& schema,
        const std::shared_ptr<NColumnShard::TShardDataStats>& dataStats);

    void OnTieringModified(const std::optional<NOlap::TTiering>& ttl, const TInternalPathId pathId) override;
    void OnTieringModified(const THashMap<TInternalPathId, NOlap::TTiering>& ttl) override;

    virtual const TVersionedIndex& GetVersionedIndex() const override {
        return VersionedSchemas.GetDefaultVersionedIndex();
    }

    TSnapshot LastUpdate() const override {
        return LastSnapshot;
    }

    virtual void DoRegisterTable(const TInternalPathId pathId, TLoadedKeyRanges&& loadedKeyRanges) override;

    void DoFetchDataAccessors(const std::shared_ptr<TDataAccessorsRequest>& request) const override {
        GranulesStorage->FetchDataAccessors(request);
    }

    bool LoadCounters(IDbWrapper& db);

public:
    // loadPortions false: the portions stay on disk for TDeferredPortionLoader, the tables stay at Nothing
    virtual std::shared_ptr<ITxReader> BuildLoader(const std::shared_ptr<IBlobGroupSelector>& dsGroupSelector,
        std::vector<TPortionAddress>&& uncommittedPortions, const bool loadPortions) override;
    bool FinishLoading(const bool portionsLoaded = true);

    void OnAllPortionsLoaded() {
        AllPortionsLoaded = true;
    }

    void AddPortionLoadedOnStart(TGranuleMeta& granule, const TPortionInfo::TPtr& portion);
    // a batch of TDeferredPortionLoader: skips the portions already in memory
    void AddPortionsLoadedInBatch(
        const TInternalPathId pathId, const std::vector<TPortionInfo::TPtr>& portions, TLoadedKeyRanges&& loadedKeyRanges);

    void PrefetchPortionsMetadata();
    bool StartActualization(const THashMap<TInternalPathId, TTiering>& specialPathEviction);
    // ALTER TABLE ... COMPACT WITH (CASCADE = true): true rewrites every portion to the current schema, false stops that
    void SetSchemeNeedActualization(const bool value);

    virtual bool IsOverloadedByMetadata(const ui64 limit) const override {
        return limit < NColumnShard::TShardDataStats::GetAllShardsPortionsMetadataRamBytes();
    }

    virtual std::vector<TCSMetadataRequest> CollectMetadataRequests() const override {
        return GranulesStorage->CollectMetadataRequests();
    }

    ui64 GetCompactionPriority(const std::set<TInternalPathId>& pathIds, const std::optional<ui64> waitingPriority) const noexcept override;
    std::vector<std::shared_ptr<TColumnEngineChanges>> StartCompaction(
        const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept override;
    std::shared_ptr<NCompaction::TGeneralCompactColumnEngineChanges> GetNextCompactionTask(
        const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept override;
    bool UsesPullCompactionScheduling() const noexcept override;
    std::shared_ptr<TCleanupPortionsColumnEngineChanges> StartCleanupPortions(const ISnapshotHolders& snapshotHolders,
        const TSnapshot& lastCompletedTx, const std::map<TSnapshot, THashSet<TInternalPathId>>& pathsToDrop,
        const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept override;
    std::shared_ptr<TCleanupTablesColumnEngineChanges> StartCleanupTables(
        const THashSet<TInternalPathId>& pathsToDrop, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept override;

    NActualizer::TTieringProcessContext CreateActualizationContext(const std::shared_ptr<NDataLocks::TManager>& locks, ui64 memoryLimit) const;
    std::vector<std::shared_ptr<TTTLColumnEngineChanges>> StartTtl(const THashMap<TInternalPathId, TTiering>& pathEviction,
        const std::shared_ptr<NDataLocks::TManager>& locksManager, const ui64 memoryUsageLimit) noexcept override;

    void ReturnToIndexes(const THashMap<TInternalPathId, THashSet<ui64>>& portions) const {
        return GranulesStorage->ReturnToIndexes(portions);
    }

    virtual bool ApplyChangesOnExecute(IDbWrapper& db, std::shared_ptr<TColumnEngineChanges> indexChanges, const TSnapshot& commitSnapshot,
        const TSnapshot& lastPlannedSnapshot) noexcept override;

    void RegisterSchemaVersion(const TSnapshot& snapshot, const ui64 presetId, const TSchemaVersionView& schema) override;
    void RegisterOldSchemaVersion(const TSnapshot& snapshot, const ui64 presetId, const TSchemaVersionView& schema) override;

    std::vector<TSelectedPortionInfo> Select(TInternalPathId pathId, const NReader::TReadDescription& readDescription,
        const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) const override;
    bool ArePortionsLoaded(const TInternalPathId pathId, const TPKRangesFilter& ranges) const override;
    bool ArePortionsLoadedFrom(const TInternalPathId pathId, const NArrow::TSimpleRow& key) const override;
    bool AreAllPortionsLoaded(const std::optional<TInternalPathId> pathId) const override;

    bool IsPortionExists(const TInternalPathId pathId, const ui64 portionId) const {
        return !!GranulesStorage->GetPortionOptional(pathId, portionId);
    }

    virtual bool ErasePathId(const TInternalPathId pathId) override {
        if (HasDataInPathId(pathId)) {
            return false;
        }
        return GranulesStorage->EraseTable(pathId);
    }

    virtual bool HasDataInPathId(const TInternalPathId pathId) const override {
        auto g = GetGranuleOptional(pathId);
        return g && !g->IsErasable();
    }

    bool IsGranuleExists(const TInternalPathId pathId) const {
        return !!GetGranuleOptional(pathId);
    }

    const TGranuleMeta& GetGranuleVerified(const TInternalPathId pathId) const {
        return *GetGranulePtrVerified(pathId);
    }

    TGranuleMeta& MutableGranuleVerified(const TInternalPathId pathId) const {
        return *GetGranulePtrVerified(pathId);
    }

    bool HasDataWithSchemaVersion(const ui64 fromVersion, const ui64 version) const {
        return DataStats->HasSchemaVersion(fromVersion, version);
    }

    const std::shared_ptr<NColumnShard::TShardDataStats>& GetDataStats() const {
        return DataStats;
    }

    std::shared_ptr<TGranuleMeta> GetGranulePtrVerified(const TInternalPathId pathId) const {
        auto result = GetGranuleOptional(pathId);
        YDB_LOG_VERIFY(result,
            {"pathId", pathId});
        return result;
    }

    std::shared_ptr<TGranuleMeta> GetGranuleOptional(const TInternalPathId pathId) const {
        return GranulesStorage->GetGranuleOptional(pathId);
    }

    const THashMap<NColumnShard::TInternalPathId, std::shared_ptr<TGranuleMeta>>& GetTables() const {
        return GranulesStorage->GetTables();
    }

    const std::shared_ptr<NStorageOptimizer::TOptimizerRuntimeSettings>& GetOptimizerRuntimeSettings() const {
        return GranulesStorage->GetOptimizerRuntimeSettings();
    }

    ui64 GetTabletId() const {
        return TabletId;
    }

    void AddCleanupPortion(const TPortionInfo::TConstPtr& info) {
        YDB_LOG_VERIFY(info->HasRemoveSnapshot());
        CleanupPortions[info->GetRemoveSnapshotVerified().GetPlanInstant()].emplace_back(info);
    }

    void AddShardingInfo(const TGranuleShardingInfo& shardingInfo) {
        VersionedSchemas.MutableDefaultVersionedIndex().AddShardingInfo(shardingInfo);
    }

    void DeactivatePortionOnComplete(
        const TPortionInfo::TConstPtr& portion, const TSnapshot& snapshot, const NColumnShard::TTabletCountersHandle* counters);

    template <class TModifier>
    void ModifyPortionOnComplete(const TPortionInfo::TConstPtr& portion, const TModifier& modifier) {
        YDB_LOG_VERIFY(portion);
        GetGranulePtrVerified(portion->GetPathId())->ModifyPortionOnComplete(portion, modifier);
    }

    using TChangesFinishedCallback = std::function<void(const TColumnEngineChanges&, const TActorContext&)>;

    void SetOnChangesFinished(TChangesFinishedCallback callback) {
        OnChangesFinishedCallback = std::move(callback);
    }

    void OnChangesFinished(const TColumnEngineChanges& changes, const TActorContext& ctx) const {
        // The subscriber can unsubscribe while handling the last cleanup.
        if (auto callback = OnChangesFinishedCallback) {
            callback(changes, ctx);
        }
    }

    using TPortionAddedCallback = std::function<void(ui64)>;

    void SetOnPortionAdded(TPortionAddedCallback callback) {
        OnPortionAddedCallback = std::move(callback);
    }

    void OnPortionAdded(ui64 portionId) const {
        if (auto callback = OnPortionAddedCallback) {
            callback(portionId);
        }
    }

    void AppendPortion(const std::shared_ptr<TPortionDataAccessor>& portionInfo);
    void AppendPortion(const std::shared_ptr<TPortionInfo>& portionInfo);

private:
    TChangesFinishedCallback OnChangesFinishedCallback;
    TPortionAddedCallback OnPortionAddedCallback;
    ui64 TabletId;
    std::map<TInstant, std::vector<TPortionInfo::TConstPtr>> CleanupPortions;
    std::shared_ptr<NColumnShard::TShardDataStats> DataStats;
    ui64 LastPortion;
    ui64 LastGranule;
    ui64 LastInsertWriteId = 0;
    TSnapshot LastSnapshot = TSnapshot::Zero();
    bool Loaded = false;

private:
    std::vector<std::pair<TInternalPathId, TSnapshot>> CollectTruncateMarkersForCleanup(
        const ISnapshotHolders& snapshotHolders, const TSnapshot& lastCompletedTx) const;
    bool ErasePortion(const TPortionInfo& portionInfo);

    template <class TPortionPtr>
    void RegisterPortion(const TPortionPtr& portion) {
        if (portion->HasRemoveSnapshot()) {
            AddCleanupPortion(portion);
        }
    }
};

}   // namespace NKikimr::NOlap
