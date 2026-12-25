#include "column_engine_logs.h"

#include "changes/actualization/construction/context.h"
#include "changes/cleanup_portions.h"
#include "changes/cleanup_tables.h"
#include "changes/counters/general.h"
#include "changes/general_compaction.h"
#include "changes/ttl.h"
#include "loading/stages.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/counters/tablet_counters.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/reader/common/description.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/probes.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/tracing/probes.h>
#include <ydb/core/tx/columnshard/tx_reader/composite.h>
#include <ydb/core/tx/tiering/manager.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/monotonic_provider.h>
#include <ydb/library/conclusion/status.h>

#include <library/cpp/time_provider/time_provider.h>

#define YDB_LOG_THIS_FILE_COMPONENT TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS);

}

namespace NKikimr::NOlap {

namespace {

// Windows build workaround
#ifndef LWTRACE_DISABLE
using namespace NKikimr::NOlap::NReader::LWTRACE_GET_NAMESPACE(YDB_CS_SCAN);
#endif

class TPortionsSelector {
    const std::shared_ptr<TGranuleMeta> GranuleMeta;
    const std::shared_ptr<NDataLocks::TManager> DataLocksManager;
    const TInternalPathId PathId;
    const TSnapshot Snapshot;
    const TPKRangesFilter& PkRangesFilter;
    const bool WithNonconflicting;
    const bool WithConflicting;
    const std::optional<THashSet<TInsertWriteId>>& OwnPortions;
    const bool CalculateProbe;
    std::shared_ptr<NLWTrace::TOrbit> Orbit;
    const ui64 TabletId;
    const ui64 TxId;
    const ui64 ScanId;

    std::vector<TColumnEngineForLogs::TSelectedPortionInfo> Result;
    ui64 TotalPortionsCount = 0;
    ui64 TotalFilteredPortionsCount = 0;

public:
    TPortionsSelector(std::shared_ptr<TGranuleMeta> granuleMeta, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager,
        TInternalPathId pathId, const NReader::TReadDescription& read)
        : GranuleMeta(std::move(granuleMeta))
        , DataLocksManager(dataLocksManager)
        , PathId(pathId)
        , Snapshot(read.GetSnapshot())
        , PkRangesFilter(*read.PKRangesFilter)
        , WithNonconflicting(read.readNonconflictingPortions)
        , WithConflicting(read.readConflictingPortions)
        , OwnPortions(read.ownPortions)
        , CalculateProbe(LWPROBE_ENABLED(ColumnEngineForLogsSelect) || (read.Orbit && read.Orbit->HasShuttles()))
        , Orbit(read.Orbit)
        , TabletId(read.GetTabletId())
        , TxId(read.TxId)
        , ScanId(read.ScanId)
    {
    }

    std::vector<TColumnEngineForLogs::TSelectedPortionInfo> Select() {
        Result.clear();
        TotalPortionsCount = 0;
        TotalFilteredPortionsCount = 0;

        TInstant start = TAppData::TimeProvider->Now();
        AppendInsertedPortions();
        TDuration timeOfInserted = TAppData::TimeProvider->Now() - start;

        start = TAppData::TimeProvider->Now();
        if (GranuleMeta->HasPortionIntervalTree()) {
            AppendCommittedPortionsFromIntervalTree();
        } else {
            AppendCommittedPortions();
        }
        TDuration timeOfCommitted = TAppData::TimeProvider->Now() - start;

        if (CalculateProbe) {
            YDB_LOG_VERIFY(Orbit);
            LWTRACK(ColumnEngineForLogsSelect, *Orbit, PathId.GetRawValue(), TabletId, TxId, ScanId, timeOfInserted.MilliSeconds(),
                timeOfCommitted.MilliSeconds(), TotalPortionsCount, TotalFilteredPortionsCount, Result.size());
        }

        return std::move(Result);
    }

private:
    void AppendInsertedPortions() {
        for (const auto& [writeId, portion] : GranuleMeta->GetInsertedPortions()) {
            ++TotalPortionsCount;
            if (!portion->MayGetForScanAt(Snapshot)) {
                continue;
            }

            // nonconflicting: visible in the snapshot or own portions
            auto nonconflicting = portion->IsVisible(Snapshot) || (OwnPortions.has_value() && OwnPortions->contains(writeId));
            auto conflicting = !nonconflicting;

            if (nonconflicting && !WithNonconflicting || conflicting && !WithConflicting) {
                continue;
            }

            bool takePortion = PkRangesFilter.IsUsed(*portion);
            if (takePortion) {
                takePortion = !DataLocksManager->IsLocked(*portion, NDataLocks::ELockCategory::Scan);
            }

            YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                {"event", takePortion ? "portion_selected" : "portion_skipped"},
                {"pathId", PathId},
                {"portion", portion->DebugString()});
            if (takePortion) {
                Result.emplace_back(portion, conflicting);
            } else {
                ++TotalFilteredPortionsCount;
            }
        }
    }

    void AppendCommittedPortions() {
        for (const auto& [_, portion] : GranuleMeta->GetPortions()) {
            ++TotalPortionsCount;
            if (!portion->MayGetForScanAt(Snapshot)) {
                continue;
            }

            auto nonconflicting = portion->IsVisible(Snapshot);
            auto conflicting = !nonconflicting;

            // take compacted portions only if all the records are visible in the snapshot
            if (conflicting && portion->GetPortionType() == EPortionType::Compacted) {
                continue;
            }

            if (nonconflicting && !WithNonconflicting || conflicting && !WithConflicting) {
                continue;
            }

            bool takePortion = PkRangesFilter.IsUsed(*portion);
            if (takePortion) {
                takePortion = !DataLocksManager->IsLocked(*portion, NDataLocks::ELockCategory::Scan);
            }

            YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                {"event", takePortion ? "portion_selected" : "portion_skipped"},
                {"pathId", PathId},
                {"portion", portion->DebugString()});
            if (takePortion) {
                Result.emplace_back(portion, conflicting);
            } else {
                ++TotalFilteredPortionsCount;
            }
        }
    }

    void AppendCommittedPortionsFromIntervalTree() {
        using TPositionView = PortionIntervalTree::TPositionView;
        using TBorder = NRangeTreap::TBorder<TPositionView>;

        std::unordered_map<ui64, TColumnEngineForLogs::TSelectedPortionInfo> selectedPortionsMap;

        const auto collector = [&](const PortionIntervalTree::TPortionIntervalTree::TRange& /*interval*/,
                                   const std::shared_ptr<TPortionInfo>& portion) -> bool {
            if (!portion->MayGetForScanAt(Snapshot)) {
                return true;
            }

            auto nonconflicting = portion->IsVisible(Snapshot);
            auto conflicting = !nonconflicting;

            // take compacted portions only if all the records are visible in the snapshot
            if (conflicting && portion->GetPortionType() == EPortionType::Compacted) {
                return true;
            }

            if (nonconflicting && !WithNonconflicting || conflicting && !WithConflicting) {
                return true;
            }

            if (DataLocksManager->IsLocked(*portion, NDataLocks::ELockCategory::Scan)) {
                return true;
            }

            selectedPortionsMap.emplace(portion->GetPortionId(), TColumnEngineForLogs::TSelectedPortionInfo(portion, conflicting));

            return true;
        };

        const auto& intervals = GranuleMeta->GetPortionIntervalTreeVerified();
        if (PkRangesFilter.IsEmpty()) {
            intervals.EachRange(collector);
        }

        if (PkRangesFilter.HasPoints()) {
            const auto& points = PkRangesFilter.GetPointsVerified();
            for (i64 i = 0; i < points->num_rows(); ++i) {
                const auto& leftBorder = TBorder::MakeLeft(TPositionView(NArrow::TSimpleRow(points, i)), true);
                const auto& rightBorder = TBorder::MakeRight(TPositionView(NArrow::TSimpleRow(points, i)), true);
                intervals.EachIntersection(leftBorder, rightBorder, collector);
            }
        } else {
            PkRangesFilter.ForEachRange([&](const TPKRangeFilter& filter) {
                const auto& from = filter.GetPredicateFrom();
                const auto& to = filter.GetPredicateTo();

                const auto& leftBorder =
                    from.IsAll() ? TBorder::MakeLeft(TPositionView::MakeLeftInf(), false)
                                 : TBorder::MakeLeft(TPositionView(NArrow::TSimpleRow(from.GetSortableBatchPosition().MakeRecordBatch(), 0)),
                                       from.IsInclude());
                const auto& rightBorder =
                    to.IsAll() ? TBorder::MakeRight(TPositionView::MakeRightInf(), false)
                               : TBorder::MakeRight(
                                     TPositionView(NArrow::TSimpleRow(to.GetSortableBatchPosition().MakeRecordBatch(), 0)), to.IsInclude());

                intervals.EachIntersection(leftBorder, rightBorder, collector);
                return true;
            });
        }

        TotalPortionsCount += selectedPortionsMap.size();
        TotalFilteredPortionsCount += intervals.Size() - selectedPortionsMap.size();

        Result.reserve(Result.size() + selectedPortionsMap.size());
        for (auto&& [_, pi] : selectedPortionsMap) {
            Result.emplace_back(std::move(pi));
        }
    }
};

}   // namespace

TColumnEngineForLogs::TColumnEngineForLogs(const ui64 tabletId, const std::shared_ptr<TSchemaObjectsCache>& schemaCache,
    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
    const std::shared_ptr<IStoragesManager>& storagesManager, const TSnapshot& snapshot, const ui64 presetId, const TSchemaVersionView& schema,
    const std::shared_ptr<NColumnShard::TShardDataStats>& dataStats)
    : GranulesStorage(std::make_shared<TGranulesStorage>(SignalCounters, dataAccessorsManager, storagesManager, dataStats))
    , DataAccessorsManager(dataAccessorsManager)
    , StoragesManager(storagesManager)
    , SchemaObjectsCache(schemaCache)
    , VersionedSchemas(presetId, StoragesManager, schemaCache)
    , TabletId(tabletId)
    , DataStats(dataStats)
    , LastPortion(0)
    , LastGranule(0)
{
    InitDerivedState();
    RegisterSchemaVersion(snapshot, presetId, schema);
}

TColumnEngineForLogs::TColumnEngineForLogs(const ui64 tabletId, const std::shared_ptr<TSchemaObjectsCache>& schemaCache,
    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
    const std::shared_ptr<IStoragesManager>& storagesManager, const TSnapshot& snapshot, TIndexInfo&& schema,
    const std::shared_ptr<NColumnShard::TShardDataStats>& dataStats)
    : GranulesStorage(std::make_shared<TGranulesStorage>(SignalCounters, dataAccessorsManager, storagesManager, dataStats))
    , DataAccessorsManager(dataAccessorsManager)
    , StoragesManager(storagesManager)
    , SchemaObjectsCache(schemaCache)
    , VersionedSchemas(schema.GetPresetId(), StoragesManager, schemaCache)
    , TabletId(tabletId)
    , DataStats(dataStats)
    , LastPortion(0)
    , LastGranule(0)
{
    InitDerivedState();
    RegisterSchemaVersion(snapshot, SchemaObjectsCache->GetOrInsertIndexInfo(std::move(schema)));
}

void TColumnEngineForLogs::InitDerivedState() {
    YDB_LOG_VERIFY(SchemaObjectsCache);
    ActualizationController = std::make_shared<NActualizer::TController>();
}

void TColumnEngineForLogs::RegisterSchemaVersion(
    const TSnapshot& snapshot, TObjectCache<TSchemaVersionId, TIndexInfo>::TEntryGuard&& indexInfo) {
    YDB_LOG_VERIFY(DataAccessorsManager);
    bool switchOptimizer = false;
    bool switchAccessorsManager = false;
    bool switchTieringActualization = indexInfo->GetTieringNeedActualization();
    TVersionedIndex& vIndex = VersionedSchemas.MutableVersionedIndex(indexInfo->GetPresetId());
    if (!vIndex.IsEmpty()) {
        const NOlap::TIndexInfo& lastIndexInfo = vIndex.GetLastSchema()->GetIndexInfo();
        lastIndexInfo.CheckCompatible(*indexInfo).Validate();
        switchOptimizer = !indexInfo->GetCompactionPlannerConstructor()->IsEqualTo(lastIndexInfo.GetCompactionPlannerConstructor());
        switchAccessorsManager = !indexInfo->GetMetadataManagerConstructor()->IsEqualTo(*lastIndexInfo.GetMetadataManagerConstructor());
        switchTieringActualization = indexInfo->GetTieringNeedActualization() != lastIndexInfo.GetTieringNeedActualization();
    }

    YDB_LOG_NOTICE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "new_schema"},
        {"snapshot", snapshot.DebugString()},
        {"switchOptimizer", switchOptimizer},
        {"switchAccessors", switchAccessorsManager});

    const auto thresholdBefore = vIndex.GetSchemeActualizationThreshold();
    const bool isCriticalScheme = indexInfo->GetSchemeNeedActualization();
    auto* indexInfoActual = vIndex.AddIndex(snapshot, std::move(indexInfo));
    if (isCriticalScheme || switchTieringActualization) {
        StartActualization({});
    }
    // re-targets (or stops) the scheme actualizer and makes the tiering actualizer pick up its option; a schema change
    // without either keeps the target of ALTER TABLE ... COMPACT WITH (CASCADE = true) and its queue
    if (isCriticalScheme || switchTieringActualization ||
        (ActualizationStarted && vIndex.GetSchemeActualizationThreshold() != thresholdBefore)) {
        for (auto&& i : GranulesStorage->GetTables()) {
            i.second->RefreshScheme();
        }
    }
    if (switchAccessorsManager) {
        NDataAccessorControl::TManagerConstructionContext context(DataAccessorsManager->GetTabletActorId(), true);
        for (auto&& i : GranulesStorage->GetTables()) {
            i.second->ResetAccessorsManager(indexInfoActual->GetMetadataManagerConstructor(), context);
        }
    }
    if (switchOptimizer) {
        for (auto&& i : GranulesStorage->GetTables()) {
            i.second->ResetOptimizer(indexInfoActual->GetCompactionPlannerConstructor(), StoragesManager, indexInfoActual->GetPrimaryKey());
        }
    }
}

void TColumnEngineForLogs::RegisterSchemaVersion(const TSnapshot& snapshot, const ui64 presetId, const TSchemaVersionView& schema) {
    TVersionedIndex& vIndex = VersionedSchemas.MutableVersionedIndex(presetId);
    YDB_LOG_VERIFY(vIndex.IsEmpty() || schema.GetVersion() >= vIndex.GetLastSchema()->GetVersion(),
        {"empty", vIndex.IsEmpty()},
        {"current", schema.GetVersion()},
        {"last", vIndex.GetLastSchema()->GetVersion()});

    if (!vIndex.IsEmpty() && schema.GetVersion() == vIndex.GetLastSchema()->GetVersion()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "double_schema_version"},
            {"v", schema.GetVersion()});
        return;
    }

    // a sibling shard on this node may have built this version already
    auto indexInfo = SchemaObjectsCache->FindIndexInfo(presetId, schema.GetVersion());
    if (schema.HasDiff() && !vIndex.IsEmpty()) {
        const auto& lastIndexInfo = vIndex.GetLastSchema()->GetIndexInfo();
        YDB_LOG_VERIFY(presetId == lastIndexInfo.GetPresetId());
        TSchemaDiffView diffView;
        diffView.DeserializeFromProto(schema.GetDiffVerified()).Validate();
        if (!indexInfo) {
            auto built = NOlap::TIndexInfo::BuildFromProto(diffView, lastIndexInfo, StoragesManager, SchemaObjectsCache);
            YDB_LOG_VERIFY(built);
            indexInfo.emplace(SchemaObjectsCache->GetOrInsertIndexInfo(std::move(*built)));
        }
        if (diffView.IsCorrectToIgnorePreviouse(lastIndexInfo)) {
            MutableVersionedIndex().AddIgnoreSchemaVersionTo(lastIndexInfo.GetVersion(), schema.GetVersion());
            YDB_LOG_VERIFY(schema.GetVersion() != lastIndexInfo.GetVersion());
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "schema_will_be_ignored"},
                {"lastVersion", lastIndexInfo.GetVersion()},
                {"toVersion", schema.GetVersion()},
                {"diff", schema.GetDiffVerified().DebugString()});
        } else {
            YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "schema_will_not_be_ignored"},
                {"lastVersion", lastIndexInfo.GetVersion()},
                {"toVersion", schema.GetVersion()},
                {"diff", schema.GetDiffVerified().DebugString()});
        }
    } else {
        YDB_LOG_VERIFY(schema.HasSchema(),
            {"hasDiff", schema.HasDiff()},
            {"isEmpty", vIndex.IsEmpty()});
        if (!indexInfo) {
            auto built = NOlap::TIndexInfo::BuildFromProto(presetId, schema.GetSchemaVerified(), StoragesManager, SchemaObjectsCache);
            YDB_LOG_VERIFY(built);
            indexInfo.emplace(SchemaObjectsCache->GetOrInsertIndexInfo(std::move(*built)));
        }
    }
    RegisterSchemaVersion(snapshot, std::move(*indexInfo));
}

void TColumnEngineForLogs::RegisterOldSchemaVersion(const TSnapshot& snapshot, const ui64 presetId, const TSchemaVersionView& schema) {
    TVersionedIndex& vIndex = VersionedSchemas.MutableVersionedIndex(presetId);
    YDB_LOG_VERIFY(!vIndex.IsEmpty());

    ui64 version = schema.GetVersion();

    ISnapshotSchema::TPtr prevSchema = vIndex.GetLastSchemaBeforeOrEqualSnapshotOptional(version);

    if (prevSchema && version == prevSchema->GetVersion()) {
        // skip already registered version
        return;
    }

    ISnapshotSchema::TPtr secondLast = vIndex.GetLastSchemaBeforeOrEqualSnapshotOptional(vIndex.GetLastSchema()->GetVersion() - 1);

    YDB_LOG_VERIFY(!secondLast || secondLast->GetVersion() <= version,
        {"reason", "incorrect schema registration order"});

    std::optional<NOlap::TIndexInfo> indexInfoOptional;
    if (schema.HasDiff()) {
        YDB_LOG_VERIFY(prevSchema,
            {"reason", "no base schema to apply diff for"});
        YDB_LOG_VERIFY(presetId == prevSchema->GetIndexInfo().GetPresetId());
        indexInfoOptional =
            NOlap::TIndexInfo::BuildFromProto(schema.GetDiffVerified(), prevSchema->GetIndexInfo(), StoragesManager, SchemaObjectsCache);
    } else {
        indexInfoOptional = NOlap::TIndexInfo::BuildFromProto(presetId, schema.GetSchemaVerified(), StoragesManager, SchemaObjectsCache);
    }

    YDB_LOG_VERIFY(indexInfoOptional);
    vIndex.AddIndex(snapshot, SchemaObjectsCache->GetOrInsertIndexInfo(std::move(*indexInfoOptional)));
}

std::shared_ptr<ITxReader> TColumnEngineForLogs::BuildLoader(
    const std::shared_ptr<IBlobGroupSelector>& dsGroupSelector, std::vector<TPortionAddress>&& uncommittedPortions, const bool loadPortions) {
    auto result = std::make_shared<TTxCompositeReader>("column_engines");
    result->AddChildren(std::make_shared<NEngineLoading::TEngineCountersReader>("counters", this, dsGroupSelector));
    result->AddChildren(std::make_shared<NEngineLoading::TEngineShardingInfoReader>("sharding_info", this, dsGroupSelector));
    result->AddChildren(std::make_shared<NEngineLoading::TEngineUncommittedPortionsReader>(
        "uncommitted_portions", this, dsGroupSelector, std::move(uncommittedPortions)));
    if (loadPortions && GranulesStorage->GetTables().size()) {
        auto granules = std::make_shared<TTxCompositeReader>("granules");
        for (auto&& i : GranulesStorage->GetTables()) {
            granules->AddChildren(i.second->BuildLoader(dsGroupSelector, *this));
        }
        result->AddChildren(granules);
    }
    result->AddChildren(std::make_shared<NEngineLoading::TEngineLoadingFinish>("finish", this, loadPortions));
    return result;
}

bool TColumnEngineForLogs::FinishLoading(const bool portionsLoaded) {
    if (portionsLoaded) {
        for (const auto& [_, granule] : GranulesStorage->GetTables()) {
            granule->SetLoadedKeyRanges(TLoadedKeyRanges::BuildEverything());
        }
    }
    AllPortionsLoaded = portionsLoaded || GranulesStorage->GetTables().empty();

    Y_ABORT_UNLESS(!(LastPortion >> 63), "near to int overflow");
    Y_ABORT_UNLESS(!(LastGranule >> 63), "near to int overflow");
    Y_ABORT_UNLESS(!(LastInsertWriteId >> 63), "near to int overflow");
    return true;
}

void TColumnEngineForLogs::AddPortionLoadedOnStart(TGranuleMeta& granule, const TPortionInfo::TPtr& portion) {
    granule.UpsertPortionOnLoad(portion);
    if (portion->IsCommitted()) {
        RegisterPortion(portion);
    }
}

void TColumnEngineForLogs::AddPortionsLoadedInBatch(
    const TInternalPathId pathId, const std::vector<TPortionInfo::TPtr>& portions, TLoadedKeyRanges&& loadedKeyRanges) {
    for (const auto& portion : GetGranulePtrVerified(pathId)->AddPortionsLoadedInBatch(portions, std::move(loadedKeyRanges))) {
        RegisterPortion(portion);
    }
}

void TColumnEngineForLogs::PrefetchPortionsMetadata() {
    for (auto&& [_, granule] : GranulesStorage->GetTables()) {
        granule->PrefetchPortionsMetadata();
    }
}

ui64 TColumnEngineForLogs::GetCompactionPriority(
    const std::set<TInternalPathId>& pathIds, const std::optional<ui64> waitingPriority) const noexcept {
    auto granules = GranulesStorage->GetGranulesForCompaction(pathIds, waitingPriority);
    if (granules.empty()) {
        return 0;
    } else {
        return granules.front().GetPriority().GetGeneralPriority();
    }
}

std::vector<std::shared_ptr<TColumnEngineChanges>> TColumnEngineForLogs::StartCompaction(
    const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept {
    YDB_LOG_VERIFY(dataLocksManager);
    auto granulesSortedDesc = GranulesStorage->GetGranulesForCompaction();

    std::shared_ptr<TGranuleMeta> granuleToCompact = nullptr;
    std::vector<std::shared_ptr<TColumnEngineChanges>> changes;
    for (auto& orderedG : granulesSortedDesc) {
        auto granule = orderedG.GetGranule();
        TMonotonic startTime = TMonotonic::Now();
        changes = granule->GetOptimizationTasks(granule, dataLocksManager);
        NChanges::TGeneralCompactionCounters::OnTasksGeneratred((TMonotonic::Now() - startTime).MicroSeconds(), changes.size());
        if (changes.empty()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "cannot build optimization task for granule that need compaction"},
                {"weight", orderedG.GetPriority().DebugString()},
                {"pathId", granule->GetPathId()});
        } else {
            granuleToCompact = granule;
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "found granule for compaction"},
                {"weight", orderedG.GetPriority().DebugString()},
                {"pathId", granule->GetPathId()});
            break;
        }
    }
    if (!granuleToCompact) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "no granules to start compaction"});
        return {};
    }
    return changes;
}

bool TColumnEngineForLogs::UsesPullCompactionScheduling() const noexcept {
    const auto granules = GranulesStorage->GetGranulesForCompaction();
    if (granules.empty()) {
        return false;
    }
    return granules.front().GetGranule()->UsesPullCompactionScheduling();
}

std::shared_ptr<NCompaction::TGeneralCompactColumnEngineChanges> TColumnEngineForLogs::GetNextCompactionTask(
    const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept {
    YDB_LOG_VERIFY(dataLocksManager);
    auto granulesSortedDesc = GranulesStorage->GetGranulesForCompaction();
    for (auto& orderedG : granulesSortedDesc) {
        auto granule = orderedG.GetGranule();
        TMonotonic startTime = TMonotonic::Now();
        auto change = granule->GetNextOptimizationTask(granule, dataLocksManager);
        NChanges::TGeneralCompactionCounters::OnTasksGeneratred((TMonotonic::Now() - startTime).MicroSeconds(), change ? 1 : 0);
        if (change) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "found next compaction task"},
                {"weight", orderedG.GetPriority().DebugString()},
                {"pathId", granule->GetPathId()});
            return std::static_pointer_cast<NCompaction::TGeneralCompactColumnEngineChanges>(change);
        }
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"event", "cannot build next optimization task for granule"},
            {"weight", orderedG.GetPriority().DebugString()},
            {"pathId", granule->GetPathId()});
    }
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "no next compaction task"});
    return nullptr;
}

std::shared_ptr<TCleanupTablesColumnEngineChanges> TColumnEngineForLogs::StartCleanupTables(
    const THashSet<TInternalPathId>& pathsToDrop, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept {
    YDB_LOG_VERIFY(dataLocksManager);
    if (pathsToDrop.empty()) {
        return nullptr;
    }
    auto changes = std::make_shared<TCleanupTablesColumnEngineChanges>(StoragesManager);

    ui64 txSize = 0;
    const ui64 txSizeLimit = TGlobalLimits::TxWriteLimitBytes / 4;
    auto onPathProcessed = [&]() {
        txSize += 256;
        return txSize > txSizeLimit;
    };
    for (TInternalPathId pathId : pathsToDrop) {
        if (auto g = GranulesStorage->GetGranuleOptional(pathId)) {
            if (dataLocksManager->IsLocked(*g, NDataLocks::ELockCategory::Tables)) {
                if (onPathProcessed()) {
                    break;
                }
                continue;
            }
        }
        if (!HasDataInPathId(pathId)) {
            changes->TablesToDrop.emplace(pathId);
        }
        if (onPathProcessed()) {
            break;
        }
    }
    if (changes->TablesToDrop.empty()) {
        return nullptr;
    }
    return changes;
}

std::vector<std::pair<TInternalPathId, TSnapshot>> TColumnEngineForLogs::CollectTruncateMarkersForCleanup(
    const ISnapshotHolders& snapshotHolders, const TSnapshot& lastCompletedTx) const {
    constexpr ui32 maxTruncatesCount = 1000;
    std::vector<std::pair<TInternalPathId, TSnapshot>> result;
    for (const auto& [pathId, granule] : GetTables()) {
        if (granule->GetTruncates().empty() || !granule->GetLoadedKeyRanges().CoversAll()) {
            continue;
        }
        for (const auto& truncate : granule->GetTruncates()) {
            if (truncate > lastCompletedTx || snapshotHolders.CouldUseTruncate(pathId, truncate)) {
                break;
            }
            if (CleanupPortions.contains(truncate.GetPlanInstant())) {
                continue;
            }
            result.emplace_back(pathId, truncate);
            if (result.size() == maxTruncatesCount) {
                return result;
            }
        }
    }
    return result;
}

std::shared_ptr<TCleanupPortionsColumnEngineChanges> TColumnEngineForLogs::StartCleanupPortions(const ISnapshotHolders& snapshotHolders,
    const TSnapshot& lastCompletedTx, const std::map<TSnapshot, THashSet<TInternalPathId>>& pathsToDrop,
    const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) noexcept {
    YDB_LOG_VERIFY(dataLocksManager);
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "StartCleanup"},
        {"portionsCount", CleanupPortions.size()});
    std::shared_ptr<TCleanupPortionsColumnEngineChanges> changes = std::make_shared<TCleanupPortionsColumnEngineChanges>(StoragesManager);
    ui64 portionsCount = 0;
    ui64 chunksCount = 0;
    ui32 skipLocked = 0;
    ui32 portionsFromDrop = 0;
    bool limitExceeded = false;
    const ui32 maxChunksCount = 500000;
    const ui32 maxPortionsCount = 1000;
    const auto minSnapshotForNewReads = snapshotHolders.GetMinSnapshotForNewReads();
    const TInstant minPlanStepForNewReads = minSnapshotForNewReads.GetPlanInstant();
    changes->SetMinSnapshotForNewReads(minSnapshotForNewReads);
    changes->SetTruncateMarkersToDrop(CollectTruncateMarkersForCleanup(snapshotHolders, lastCompletedTx));
    for (auto it = CleanupPortions.begin(); !limitExceeded && it != CleanupPortions.end();) {
        auto& [removePlanStep, portions] = *it;
        if (minPlanStepForNewReads < removePlanStep) {
            // no point to proceed, we do not delete portions that are younger than minReadSnapshot
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "StartCleanupStop"},
                {"minSnapshotForNewReads", minSnapshotForNewReads.DebugString()},
                {"removePlanstep", removePlanStep.MilliSeconds()});
            break;
        }
        for (ui32 i = 0; i < portions.size();) {
            auto portion = portions[i];
            if (dataLocksManager->IsLocked(portion, NDataLocks::ELockCategory::Cleanup)) {
                ++skipLocked;
                ++i;
                continue;
            }
            if (snapshotHolders.CouldUsePortion(portion)) {
                ++i;
                continue;
            }
            ++portionsCount;
            chunksCount += portion->GetApproxChunksCount(portion->GetSchema(GetVersionedIndex())->GetColumnsCount());
            if ((portionsCount >= maxPortionsCount || chunksCount >= maxChunksCount) && changes->GetPortionsToDrop().size() > 0) {
                limitExceeded = true;
                break;
            }
            changes->AddPortionToDrop(portion);
            if (i + 1 < portions.size()) {
                portions[i] = std::move(portions.back());
            }
            portions.pop_back();
        }
        if (limitExceeded) {
            break;
        }
        if (portions.empty()) {
            it = CleanupPortions.erase(it);
        } else {
            ++it;
        }
    }

    for (auto& [_, pathIds] : pathsToDrop) {
        for (TInternalPathId pathId : pathIds) {
            auto g = GranulesStorage->GetGranuleOptional(pathId);
            if (!g) {
                continue;
            }
            if (dataLocksManager->IsLocked(*g, NDataLocks::ELockCategory::Tables)) {
                continue;
            }
            for (auto& [portion, info] : g->GetPortions()) {
                if (info->HasRemoveSnapshot()) {
                    continue;
                }
                if (dataLocksManager->IsLocked(*info, NDataLocks::ELockCategory::Cleanup)) {
                    ++skipLocked;
                    continue;
                }
                ++portionsCount;
                chunksCount += info->GetApproxChunksCount(info->GetSchema(GetVersionedIndex())->GetColumnsCount());
                if ((portionsCount < maxPortionsCount && chunksCount < maxChunksCount) || changes->GetPortionsToAccess().empty()) {
                } else {
                    limitExceeded = true;
                    break;
                }
                changes->AddPortionToRemove(info);
                ++portionsFromDrop;
            }
            changes->AddTableToDrop(pathId);
        }
    }

    SignalCounters.OnCleanupPortionSkippedByLock(skipLocked);
    if (limitExceeded) {
        SignalCounters.OnCleanupPortionsLimitExceed();
    }

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "StartCleanup"},
        {"portionsCount", CleanupPortions.size()},
        {"portionsPrepared", changes->GetPortionsToAccess().size()},
        {"drop", portionsFromDrop},
        {"skip", skipLocked},
        {"portionsCounter", portionsCount},
        {"chunks", chunksCount},
        {"limit", limitExceeded},
        {"maxPortions", maxPortionsCount},
        {"maxChunks", maxChunksCount});

    using namespace NKikimr::NColumnShard;
    if (LWPROBE_ENABLED(StartCleanup)) {
        ui64 totalPortions = 0;
        for (const auto& [_, portions] : CleanupPortions) {
            totalPortions += portions.size();
        }
        LWPROBE(StartCleanup, TabletId, CleanupPortions.size(), totalPortions, changes->GetPortionsToAccess().size(), portionsFromDrop,
            skipLocked, portionsCount, chunksCount, limitExceeded, maxPortionsCount, maxChunksCount);
    }

    if (changes->GetPortionsToAccess().empty() && changes->GetTruncateMarkersToDrop().empty()) {
        return nullptr;
    }

    return changes;
}

NActualizer::TTieringProcessContext TColumnEngineForLogs::CreateActualizationContext(
    const std::shared_ptr<NDataLocks::TManager>& locks, ui64 memoryLimit) const {
    return NActualizer::TTieringProcessContext(
        memoryLimit, TSaverContext(StoragesManager), locks, GetVersionedIndex(), SignalCounters, ActualizationController);
}

std::vector<std::shared_ptr<TTTLColumnEngineChanges>> TColumnEngineForLogs::StartTtl(const THashMap<TInternalPathId, TTiering>& pathEviction,
    const std::shared_ptr<NDataLocks::TManager>& dataLocksManager, const ui64 memoryUsageLimit) noexcept {
    YDB_LOG_VERIFY(dataLocksManager);
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "StartTtl"},
        {"external", pathEviction.size()});

    TSaverContext saverContext(StoragesManager);
    NActualizer::TTieringProcessContext context(
        memoryUsageLimit, saverContext, dataLocksManager, GetVersionedIndex(), SignalCounters, ActualizationController);
    const TDuration actualizationLag = NYDBTest::TControllers::GetColumnShardController()->GetActualizationTasksLag();
    for (auto&& i : pathEviction) {
        auto g = GetGranuleOptional(i.first);
        if (g) {
            if (!ActualizationStarted) {
                g->StartActualizationIndex();
            }
            g->RefreshTiering(i.second);
            context.ResetActualInstantForTest();
            g->BuildActualizationTasks(context, actualizationLag);
        }
    }

    if (ActualizationStarted) {
        YDB_LOG_CREATE_CONTEXT(
            {"queue", "ttl"},
            {"externalCount", pathEviction.size()});
        for (auto&& i : GranulesStorage->GetTables()) {
            if (pathEviction.contains(i.first)) {
                continue;
            }
            i.second->BuildActualizationTasks(context, actualizationLag);
        }
    } else {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
            {"event", "StartTtl"},
            {"skip", "not_ready_tiers"});
    }
    std::vector<std::shared_ptr<TTTLColumnEngineChanges>> result;
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "StartTtl"},
        {"rwTasksCount", context.GetTasks().size()});
    for (auto&& i : context.GetTasks()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
            {"event", "StartTtl"},
            {"rw", i.first.DebugString()},
            {"count", i.second.size()});
        for (auto&& t : i.second) {
            SignalCounters.OnActualizationTask(t.GetTask()->GetPortionsToEvictCount(), t.GetTask()->GetPortionsToRemove().GetSize());
            result.emplace_back(t.GetTask());
        }
    }
    return result;
}

bool TColumnEngineForLogs::ApplyChangesOnExecute(IDbWrapper& db, std::shared_ptr<TColumnEngineChanges> indexChanges,
    const TSnapshot& commitSnapshot, const TSnapshot& lastPlannedSnapshot) noexcept {
    TFinalizationContext context(LastGranule, LastPortion, commitSnapshot);
    indexChanges->Compile(context);
    db.WriteCounter(LAST_PORTION, LastPortion);
    db.WriteCounter(LAST_GRANULE, LastGranule);

    if (LastSnapshot < lastPlannedSnapshot) {
        LastSnapshot = lastPlannedSnapshot;
        db.WriteCounter(LAST_PLAN_STEP, LastSnapshot.GetPlanStep());
        db.WriteCounter(LAST_TX_ID, LastSnapshot.GetTxId());
    }
    return true;
}

void TColumnEngineForLogs::AppendPortion(const std::shared_ptr<TPortionInfo>& portionInfo) {
    TInstant appendPortionStart = TAppData::TimeProvider->Now();
    YDB_LOG_VERIFY(portionInfo);
    auto granule = GetGranulePtrVerified(portionInfo->GetPathId());
    YDB_LOG_VERIFY(!granule->GetPortionOptional(portionInfo->GetPortionId()));
    granule->AppendPortion(portionInfo);
    RegisterPortion(portionInfo);
    SignalCounters.OnPortionAdded((TAppData::TimeProvider->Now() - appendPortionStart));
    OnPortionAdded(portionInfo->GetPortionId());
}

void TColumnEngineForLogs::AppendPortion(const std::shared_ptr<TPortionDataAccessor>& portionInfo) {
    TInstant appendPortionStart = TAppData::TimeProvider->Now();
    auto granule = GetGranulePtrVerified(portionInfo->GetPortionInfo().GetPathId());
    YDB_LOG_VERIFY(!granule->GetPortionOptional(portionInfo->GetPortionInfo().GetPortionId()));
    granule->AppendPortion(portionInfo);
    RegisterPortion(portionInfo->GetPortionInfoPtr());
    SignalCounters.OnPortionAdded((TAppData::TimeProvider->Now() - appendPortionStart));
}

void TColumnEngineForLogs::DeactivatePortionOnComplete(
    const TPortionInfo::TConstPtr& portion, const TSnapshot& snapshot, const NColumnShard::TTabletCountersHandle* counters) {
    if (counters) {
        counters->IncCounter(NColumnShard::COUNTER_PORTIONS_DEACTIVATED);
        counters->IncCounter(NColumnShard::COUNTER_BYTES_DEACTIVATED, portion->GetTotalBlobBytes());
        counters->IncCounter(NColumnShard::COUNTER_RAW_BYTES_DEACTIVATED, portion->GetTotalRawBytes());
    }
    ModifyPortionOnComplete(portion, [&](const TPortionInfo::TPtr& info) {
        info->SetRemoveSnapshot(snapshot);
    });
    AddCleanupPortion(portion);
}

bool TColumnEngineForLogs::ErasePortion(const TPortionInfo& portionInfo) {
    const ui64 portion = portionInfo.GetPortionId();
    auto& spg = MutableGranuleVerified(portionInfo.GetPathId());
    auto p = spg.GetPortionOptional(portion);

    if (!p) {
        YDB_LOG_WARN("Portion erased already at tablet",
            {"portionInfo", portionInfo},
            {"tabletId", TabletId});
        return false;
    } else {
        Y_ABORT_UNLESS(spg.ErasePortionOnComplete(portion));
        return true;
    }
}

std::vector<TColumnEngineForLogs::TSelectedPortionInfo> TColumnEngineForLogs::Select(TInternalPathId pathId,
    const NReader::TReadDescription& readDescription, const std::shared_ptr<NDataLocks::TManager>& dataLocksManager) const {
    YDB_LOG_VERIFY(dataLocksManager);

    auto granuleMeta = GranulesStorage->GetGranuleOptional(pathId);
    if (!granuleMeta) {
        return {};
    }

    return TPortionsSelector(granuleMeta, dataLocksManager, pathId, readDescription).Select();
}

bool TColumnEngineForLogs::ArePortionsLoaded(const TInternalPathId pathId, const TPKRangesFilter& ranges) const {
    const auto granule = GetGranuleOptional(pathId);
    return !granule || granule->GetLoadedKeyRanges().Covers(ranges);
}

bool TColumnEngineForLogs::ArePortionsLoadedFrom(const TInternalPathId pathId, const NArrow::TSimpleRow& key) const {
    const auto granule = GetGranuleOptional(pathId);
    return !granule || granule->GetLoadedKeyRanges().CoversFrom(key);
}

bool TColumnEngineForLogs::AreAllPortionsLoaded(const std::optional<TInternalPathId> pathId) const {
    if (pathId) {
        const auto granule = GetGranuleOptional(*pathId);
        return !granule || granule->GetLoadedKeyRanges().CoversAll();
    }
    return AllPortionsLoaded;
}

bool TColumnEngineForLogs::StartActualization(const THashMap<TInternalPathId, TTiering>& specialPathEviction) {
    if (ActualizationStarted) {
        return false;
    }
    for (auto&& i : GranulesStorage->GetTables()) {
        i.second->StartActualizationIndex();
    }
    for (auto&& i : specialPathEviction) {
        auto g = GetGranuleOptional(i.first);
        if (g) {
            g->RefreshTiering(i.second);
        }
    }
    ActualizationStarted = true;
    return true;
}

void TColumnEngineForLogs::SetSchemeNeedActualization(const bool value) {
    // off is off, whatever the SchemeNeedActualization option of the current schema says
    MutableVersionedIndex().SetSchemeNeedActualization(value);
    StartActualization({});
    for (auto&& i : GranulesStorage->GetTables()) {
        i.second->RefreshScheme();
    }
}

void TColumnEngineForLogs::OnTieringModified(const std::optional<NOlap::TTiering>& ttl, const TInternalPathId pathId) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "OnTieringModified"},
        {"pathId", pathId});
    StartActualization({});

    auto g = GetGranulePtrVerified(pathId);
    g->RefreshTiering(ttl);
}

void TColumnEngineForLogs::OnTieringModified(const THashMap<TInternalPathId, NOlap::TTiering>& ttl) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        {"event", "OnTieringModified"},
        {"newCountTierings", ttl.size()});
    StartActualization({});

    for (auto&& [gPathId, g] : GranulesStorage->GetTables()) {
        auto it = ttl.find(gPathId);
        if (it == ttl.end()) {
            g->RefreshTiering({});
        } else {
            g->RefreshTiering(it->second);
        }
    }
}

void TColumnEngineForLogs::DoRegisterTable(const TInternalPathId pathId, TLoadedKeyRanges&& loadedKeyRanges) {
    std::shared_ptr<TGranuleMeta> g = GranulesStorage->RegisterTable(pathId, SignalCounters.RegisterGranuleDataCounters(), GetVersionedIndex());
    g->SetLoadedKeyRanges(std::move(loadedKeyRanges));
    if (ActualizationStarted) {
        g->StartActualizationIndex();
        g->RefreshScheme();
    }
}

bool TColumnEngineForLogs::LoadCounters(IDbWrapper& db) {
    auto callback = [&](ui32 id, ui64 value) {
        switch (id) {
            case LAST_PORTION:
                LastPortion = value;
                break;
            case LAST_GRANULE:
                LastGranule = value;
                break;
            case LAST_PLAN_STEP:
                LastSnapshot = TSnapshot(value, LastSnapshot.GetTxId());
                break;
            case LAST_TX_ID:
                LastSnapshot = TSnapshot(LastSnapshot.GetPlanStep(), value);
                break;
            case LAST_INSERT_WRITE_ID:
                LastInsertWriteId = value;
                break;
        }
    };

    return db.LoadCounters(callback);
}

}   // namespace NKikimr::NOlap
