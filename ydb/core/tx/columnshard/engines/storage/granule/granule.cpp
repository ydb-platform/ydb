#include "granule.h"
#include "stages.h"
#include "storage.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/data_accessor/in_mem/manager.h>
#include <ydb/core/tx/columnshard/data_accessor/local_db/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/tx_reader/composite.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap {

void TGranuleMeta::AppendPortion(const std::shared_ptr<TPortionInfo>& info) {
    YDB_LOG_TRACE("",
        {"event", "upsert_portion"},
        {"portion", info->DebugString()},
        {"pathId", GetPathId()});
    AFL_VERIFY(!Portions.contains(info->GetPortionId()));
    AFL_VERIFY(info->GetPathId() == GetPathId())("event", "incompatible_granule")("portion", info->DebugString())("path_id", GetPathId());

    AFL_VERIFY(info->ValidSnapshotInfo())("event", "incorrect_portion_snapshots")("portion", info->DebugString());

    Portions.emplace(info->GetPortionId(), info);
    OnAddCommittedPortion(info, /*onLoad=*/false);

    if (IntervalTree) {
        IntervalTree->AddRange(
            PortionIntervalTree::TPortionIntervalTree::TOwnedRange(PortionIntervalTree::TPositionView::FromPortionInfoIndexStart(info), true,
                PortionIntervalTree::TPositionView::FromPortionInfoIndexEnd(info), true), info);
    }
}

void TGranuleMeta::AppendPortion(const std::shared_ptr<TPortionDataAccessor>& info) {
    AppendPortion(info->MutablePortionInfoPtr());
    DataAccessorsManager->AddPortion(info);
}

bool TGranuleMeta::ErasePortion(const ui64 portion) {
    auto it = Portions.find(portion);
    if (it == Portions.end()) {
        YDB_LOG_WARN("",
            {"event", "portion_erased_already"},
            {"portionId", portion},
            {"pathId", PathId});
        return false;
    } else {
        YDB_LOG_TRACE("",
            {"event", "portion_erased"},
            {"portionInfo", it->second->DebugString()},
            {"pathId", PathId});
    }
    if (IntervalTree) {
        IntervalTree->RemoveRanges(it->second);
    }
    DataAccessorsManager->RemovePortion(it->second);
    OnRemoveCommittedPortion(it->second);
    Portions.erase(it);
    return true;
}

void TGranuleMeta::OnAddCommittedPortion(const std::shared_ptr<TPortionInfo>& portion, const bool onLoad) {
    if (onLoad) {
        DataStats->AddPortionOnLoad(portion);
    } else {
        DataStats->AddPortionOnComplete(portion);
    }
    if (!portion->HasRemoveSnapshot()) {
        PortionsIndex.AddPortion(portion);
        // The loader registers the whole batch later, so registering a loaded portion here would add it twice.
        if (!onLoad) {
            RegisterActivePortions({ portion }, /*onLoad=*/false);
        }
    }
    if (!onLoad && LoadedKeyRanges.CoversAll()) {
        PublishTableCounters();
    }
}

void TGranuleMeta::OnRemoveCommittedPortion(const std::shared_ptr<TPortionInfo>& portion, const bool publishCounters) {
    DataStats->RemoveCommittedPortionOnComplete(portion);
    if (!portion->HasRemoveSnapshot()) {
        PortionsIndex.RemovePortion(portion);
        OptimizerPlanner->StartModificationGuard().RemovePortion(portion);
        ActualizationIndex->RemovePortion(portion);
    }
    if (publishCounters && LoadedKeyRanges.CoversAll()) {
        PublishTableCounters();
    }
}

void TGranuleMeta::PublishTableCounters() const {
    const NColumnShard::TDataStatsByStorage& stats = GetDataStats();
    Counters.OnPortionsDataRefresh(stats.GetWritten(), stats.GetCompacted());
}

void TGranuleMeta::AddInsertedPortion(const std::shared_ptr<TWrittenPortionInfo>& portion, const bool onLoad) {
    YDB_LOG_VERIFY(!portion->IsCommitted(),
        {"portion", portion->DebugString()});
    YDB_LOG_VERIFY(InsertedPortions.emplace(portion->GetInsertWriteId(), portion).second);
    YDB_LOG_VERIFY(InsertedPortionsById.emplace(portion->GetPortionId(), portion).second);
    if (onLoad) {
        DataStats->AddPortionOnLoad(portion);
    } else {
        DataStats->AddPortionOnComplete(portion);
    }
}

std::shared_ptr<TWrittenPortionInfo> TGranuleMeta::ExtractInsertedPortion(const TInsertWriteId insertWriteId) {
    auto it = InsertedPortions.find(insertWriteId);
    YDB_LOG_VERIFY(it != InsertedPortions.end());
    std::shared_ptr<TWrittenPortionInfo> portion = it->second;
    InsertedPortions.erase(it);
    YDB_LOG_VERIFY(InsertedPortionsById.erase(portion->GetPortionId()));
    DataStats->RemoveUncommittedPortionOnComplete(portion);
    return portion;
}

const NColumnShard::TDataStatsByStorage& TGranuleMeta::GetDataStats() const {
    return DataStats->GetGranuleStats(PathId);
}

void TGranuleMeta::OnCompactionFinished() {
    AllowInsertionFlag = false;
    YDB_LOG_DEBUG("",
        {"event", "OnCompactionFinished"},
        {"info", DebugString()});
}

void TGranuleMeta::OnCompactionFailed(const TString& reason) {
    AllowInsertionFlag = false;
    YDB_LOG_WARN("",
        {"event", "OnCompactionFailed"},
        {"reason", reason},
        {"info", DebugString()});
}

void TGranuleMeta::OnCompactionStarted() {
    AllowInsertionFlag = false;
}

TGranuleMeta::TGranuleMeta(const TInternalPathId pathId, const TGranulesStorage& owner, const NColumnShard::TGranuleDataCounters& counters,
    const TVersionedIndex& versionedIndex)
    : PathId(pathId)
    , FirstPKColumnId(versionedIndex.GetLastSchema()->GetIndexInfo().GetPKFirstColumnId())
    , DataAccessorsManager(owner.GetDataAccessorsManager())
    , Counters(counters)
    , DataStats(owner.GetDataStats())
    , StoragesManager(owner.GetStoragesManager())
    , PortionsIndex(*this, Counters.GetPortionsIndexCounters())
{
    NStorageOptimizer::IOptimizerPlannerConstructor::TBuildContext context(
        PathId, owner.GetStoragesManager(), versionedIndex.GetLastSchema()->GetIndexInfo().GetPrimaryKey(), owner.GetOptimizerRuntimeSettings());
    OptimizerPlanner = versionedIndex.GetLastSchema()->GetIndexInfo().GetCompactionPlannerConstructor()->BuildPlanner(context).DetachResult();
    NDataAccessorControl::TManagerConstructionContext mmContext(DataAccessorsManager->GetTabletActorId(), false);
    ResetAccessorsManager(versionedIndex.GetLastSchema()->GetIndexInfo().GetMetadataManagerConstructor(), mmContext);
    AFL_VERIFY(!!OptimizerPlanner);
    ActualizationIndex = std::make_unique<NActualizer::TGranuleActualizationIndex>(PathId, versionedIndex, StoragesManager);
    if (HasAppData() && AppData()->ColumnShardConfig.GetEnableIntervalTreeForMetadataSelect()) {
        IntervalTree = std::make_unique<PortionIntervalTree::TPortionIntervalTree>();
    }
}

void TGranuleMeta::UpsertPortionOnLoad(const std::shared_ptr<TPortionInfo>& portion) {
    if (!portion->IsCommitted()) {
<<<<<<< HEAD
        const std::shared_ptr<TWrittenPortionInfo> portionImpl = std::static_pointer_cast<TWrittenPortionInfo>(portion);
        const TInsertWriteId insertWriteId = portionImpl->GetInsertWriteId();
        AFL_VERIFY(InsertedPortions.emplace(insertWriteId, portionImpl).second);
        AFL_VERIFY(InsertedPortionsById.emplace(portionImpl->GetPortionId(), portionImpl).second);
        AFL_VERIFY(!Portions.contains(portionImpl->GetPortionId()));
=======
        YDB_LOG_VERIFY(!Portions.contains(portion->GetPortionId()));
<<<<<<< HEAD
        AddInsertedPortion(std::static_pointer_cast<TWrittenPortionInfo>(portion));
>>>>>>> dc2dcbaff2e (CS fast start: C9: count uncommitted portions in the shard statistics (#60987))
=======
        AddInsertedPortion(std::static_pointer_cast<TWrittenPortionInfo>(portion), /*onLoad=*/true);
>>>>>>> 3d2d1068ae6 (CS fast start: C10: persist the essential statistics of the shard (#61318))
    } else {
        auto portionId = portion->GetPortionId();
        AFL_VERIFY(Portions.emplace(portionId, portion).second);
        if (IntervalTree) {
            IntervalTree->AddRange(
                PortionIntervalTree::TPortionIntervalTree::TOwnedRange(PortionIntervalTree::TPositionView::FromPortionInfoIndexStart(portion),
                    true, PortionIntervalTree::TPositionView::FromPortionInfoIndexEnd(portion), true), portion);
        }
        OnAddCommittedPortion(portion, /*onLoad=*/true);
    }
}

void TGranuleMeta::RegisterActivePortions(const std::vector<TPortionInfo::TPtr>& activePortions, const bool onLoad) {
    // The optimizer must set the Optimized flag before the actualizer checks eviction eligibility.
    if (onLoad) {
        OptimizerPlanner->AddLoadedPortions(activePortions);
    } else {
        OptimizerPlanner->ModifyPortions(activePortions, {});
    }

    if (ActualizationIndex->IsStarted()) {
        NActualizer::TAddExternalContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now(), Portions);
        for (const auto& portion : activePortions) {
            ActualizationIndex->AddPortion(portion, context);
        }
    }
}

std::vector<std::shared_ptr<TPortionInfo>> TGranuleMeta::AddPortionsLoadedInBatch(
    const std::vector<std::shared_ptr<TPortionInfo>>& portions, TLoadedKeyRanges&& loadedKeyRanges) {
    const bool firstBatch = LoadedKeyRanges.CoversNothing();
    std::vector<std::shared_ptr<TPortionInfo>> loadedPortions;
    std::vector<std::shared_ptr<TPortionInfo>> activePortions;
    for (const auto& portion : portions) {
        if (!portion->IsCommitted()) {
            // uncommitted portions are all in memory: loaded by TTxInit or added by their write
            YDB_LOG_VERIFY(InsertedPortionsById.contains(portion->GetPortionId()),
                {"portionId", portion->GetPortionId()});
            continue;
        }
        // compaction output below the loaded keys is already in memory.
        // if a portion gets deleted concurrently with the loading, its transaction Complete will be executed
        // after this one and delete the portion just fine.
        if (Portions.contains(portion->GetPortionId())) {
            continue;
        }
        UpsertPortionOnLoad(portion);
        loadedPortions.emplace_back(portion);
        if (!portion->HasRemoveSnapshot()) {
            activePortions.emplace_back(portion);
        }
    }
    RegisterActivePortions(activePortions, /*onLoad=*/true);
    SetLoadedKeyRanges(std::move(loadedKeyRanges));
    if (!firstBatch && LoadedKeyRanges.CoversAll()) {
        OptimizerPlanner->OnAllPortionsLoadedInBatches();
    }
    return loadedPortions;
}

std::vector<std::shared_ptr<TPortionInfo>> TGranuleMeta::GetActivePortions() const {
    std::vector<std::shared_ptr<TPortionInfo>> result;
    for (const auto& [_, portion] : Portions) {
        if (!portion->HasRemoveSnapshot()) {
            result.emplace_back(portion);
        }
    }
    return result;
}

void TGranuleMeta::BuildActualizationTasks(NActualizer::TTieringProcessContext& context, const TDuration actualizationLag) const {
    if (context.GetActualInstant() < NextActualizations) {
        YDB_LOG_DEBUG("",
            {"event", "skip_actualization"},
            {"waiting", NextActualizations - context.GetActualInstant()});
        return;
    }
    NActualizer::TExternalTasksContext extTasks(Portions);
    ActualizationIndex->ExtractActualizationTasks(context, extTasks);
    NextActualizations = context.GetActualInstant() + actualizationLag;
}

void TGranuleMeta::ResetAccessorsManager(const std::shared_ptr<NDataAccessorControl::IManagerConstructor>& constructor,
    const NDataAccessorControl::TManagerConstructionContext& context) {
    MetadataMemoryManager = constructor->Build(context).DetachResult();
}

void TGranuleMeta::ResetOptimizer(const std::shared_ptr<NStorageOptimizer::IOptimizerPlannerConstructor>& constructor,
    std::shared_ptr<IStoragesManager>& storages, const std::shared_ptr<arrow::Schema>& pkSchema) {
    if (constructor->ApplyToCurrentObject(OptimizerPlanner)) {
        YDB_LOG_NOTICE("",
            {"event", "applied_optimizer"},
            {"constructor", constructor->GetClassName()});
        return;
    }
    YDB_LOG_NOTICE("",
        {"event", "reset_optimizer"},
        {"constructor", constructor->GetClassName()});
    NStorageOptimizer::IOptimizerPlannerConstructor::TBuildContext context(PathId, storages, pkSchema, OptimizerPlanner->GetRuntimeSettings());
    OptimizerPlanner = constructor->BuildPlanner(context).DetachResult();
<<<<<<< HEAD
    AFL_VERIFY(!!OptimizerPlanner);
    std::vector<std::shared_ptr<TPortionInfo>> portions;
    for (auto&& i : Portions) {
        if (i.second->HasRemoveSnapshot()) {
            continue;
        }
        portions.emplace_back(i.second);
    }
    OptimizerPlanner->AddLoadedPortions(portions);
=======
    YDB_LOG_VERIFY(!!OptimizerPlanner);
<<<<<<< HEAD
    AddPortionsToOptimizer(GetActivePortions());
>>>>>>> f64b7371bcf (CS fast start: C7: load portions in batches after the shard starts, behind a flag (#60181))
=======
    OptimizerPlanner->AddLoadedPortions(GetActivePortions());
>>>>>>> 4abf06f2ed2 (Fix ColumnShard eviction after restart and scan cleanup test timing (#62889))
}

/*

void TGranuleMeta::ResetMetadataManager(const std::shared_ptr<NDataAccessorControl::IManagerConstructor>& constructor,
    std::shared_ptr<IStoragesManager>& storages, const std::shared_ptr<arrow::Schema>& pkSchema) {
    if (constructor->ApplyToCurrentObject(MetadataMemoryManager)) {
        return;
    }
    NStorageOptimizer::IManagerConstructor::TBuildContext context(PathId, storages, pkSchema);
    MetadataMemoryManager = constructor->Build(context).DetachResult();
    AFL_VERIFY(!!OptimizerPlanner);
    THashMap<ui64, std::shared_ptr<TPortionInfo>> portions;
    for (auto&& i : Portions) {
        if (i.second->HasRemoveSnapshot()) {
            continue;
        }
        portions.emplace(i.first, i.second);
    }
    OptimizerPlanner->ModifyPortions(portions, {});
}
*/

std::shared_ptr<NKikimr::ITxReader> TGranuleMeta::BuildLoader(
    const std::shared_ptr<IBlobGroupSelector>& dsGroupSelector, TColumnEngineForLogs& engine) {
    auto portionsLoader = std::make_shared<NLoading::TGranuleOnlyPortionsReader>("portions", this, &engine, dsGroupSelector);
    auto metadataLoader = MetadataMemoryManager->BuildLoader(engine.GetVersionedIndex(), this, dsGroupSelector);
    auto registerActivePortions = std::make_shared<NLoading::TRegisterActivePortions>("optimizer", this);

    auto result = std::make_shared<TTxCompositeReader>("granule");
    result->AddNameSuffix(":" + ::ToString(GetPathId()));
    result->AddChildren(portionsLoader);
    if (metadataLoader) {
        result->AddChildren(metadataLoader);
    }
    result->AddChildren(registerActivePortions);
    return result;
}

<<<<<<< HEAD
bool TGranuleMeta::TestingLoad(IDbWrapper& db, TColumnEngineForLogs& engine) {
    TInGranuleConstructors constructors;
    const TVersionedIndex& versionedIndex = engine.GetVersionedIndex();
    {
        if (!db.LoadPortions([&](std::unique_ptr<TPortionInfoConstructor>&& portion, const NKikimrTxColumnShard::TIndexPortionMeta& metaProto) {
                const TIndexInfo& indexInfo = portion->GetSchema(versionedIndex)->GetIndexInfo();
                AFL_VERIFY(portion->MutableMeta().LoadMetadata(metaProto, indexInfo, db.GetDsGroupSelectorVerified()));
                AFL_VERIFY(constructors.AddConstructorVerified(std::move(portion)));
                return true;
            }, PathId)) {
            return false;
        }
    }

    {
        if (!db.LoadColumns([&](TColumnChunkLoadContextV2&& loadContext) {
                auto* constructor = constructors.GetConstructorVerified(loadContext.GetPortionId());
                constructor->AddBuildInfo(loadContext.CreateBuildInfo());
            }, PathId)) {
            return false;
        }
    }

    {
        if (!db.LoadIndexes([&](const TInternalPathId /*pathId*/, const ui64 portionId, TIndexChunkLoadContext&& loadContext) {
                auto* constructor = constructors.GetConstructorVerified(portionId);
                constructor->LoadIndex(std::move(loadContext));
                return true;
            }, PathId)) {
            return false;
        };
    }
    for (auto&& [portionId, constructor] : constructors) {
        auto accessor = constructor.Build(false);
        DataAccessorsManager->AddPortion(accessor);
        engine.AddPortionLoadedOnStart(*this, accessor->MutablePortionInfoPtr());
    }
    return true;
}

=======
>>>>>>> 4abf06f2ed2 (Fix ColumnShard eviction after restart and scan cleanup test timing (#62889))
void TGranuleMeta::InsertPortionOnExecute(
    NTabletFlatExecutor::TTransactionContext& txc, const std::shared_ptr<TPortionDataAccessor>& portion) const {
    auto portionImpl = portion->MutablePortionInfoPtr();
    if (portionImpl->GetPortionType() == EPortionType::Written) {
        auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);
        AFL_VERIFY(!InsertedPortions.contains(writtenPortion->GetInsertWriteId()));
    } else {
        AFL_VERIFY(!InsertedPortions.contains((TInsertWriteId)0));
    }
    TDbWrapper wrapper(txc.DB, nullptr);
    portion->SaveToDatabase(wrapper, FirstPKColumnId, false);
    DataStats->AddPortionOnExecute(*portionImpl);
}

void TGranuleMeta::InsertPortionOnComplete(const std::shared_ptr<TPortionDataAccessor>& portion, IColumnEngine& /*engine*/) {
    auto portionImpl = portion->MutablePortionInfoPtr();
    AFL_VERIFY(portionImpl->GetPortionType() == EPortionType::Written);
    auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);
<<<<<<< HEAD
<<<<<<< HEAD
    AFL_VERIFY(InsertedPortions.emplace(writtenPortion->GetInsertWriteId(), writtenPortion).second);
    AFL_VERIFY(InsertedPortionsById.emplace(portionImpl->GetPortionId(), writtenPortion).second);
    AFL_VERIFY(InsertedAccessors.emplace(writtenPortion->GetInsertWriteId(), portion).second);
=======
    AddInsertedPortion(writtenPortion);
=======
    AddInsertedPortion(writtenPortion, /*onLoad=*/false);
<<<<<<< HEAD
>>>>>>> 3d2d1068ae6 (CS fast start: C10: persist the essential statistics of the shard (#61318))
    YDB_LOG_VERIFY(InsertedAccessors.emplace(writtenPortion->GetInsertWriteId(), portion).second);
>>>>>>> dc2dcbaff2e (CS fast start: C9: count uncommitted portions in the shard statistics (#60987))
=======
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    DataAccessorsManager->AddPortion(portion);
}

void TGranuleMeta::CommitPortionOnExecute(
    NTabletFlatExecutor::TTransactionContext& txc, const TInsertWriteId insertWriteId, const TSnapshot& snapshot) const {
    auto it = InsertedPortions.find(insertWriteId);
<<<<<<< HEAD
    AFL_VERIFY(it != InsertedPortions.end());
    it->second->SetCommitSnapshot(snapshot);
=======
    YDB_LOG_VERIFY(it != InsertedPortions.end());
    it->second->Commit(snapshot);
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
    TDbWrapper wrapper(txc.DB, nullptr);
    it->second->CommitToDatabase(wrapper);
    DataStats->CommitInsertedPortionOnExecute(*it->second);
}

void TGranuleMeta::CommitPortionOnComplete(const TInsertWriteId insertWriteId, IColumnEngine& engine) {
<<<<<<< HEAD
    auto it = InsertedPortions.find(insertWriteId);
    AFL_VERIFY(it != InsertedPortions.end());
    AFL_VERIFY(InsertedPortionsById.erase(it->second->GetPortionId()));
    (static_cast<TColumnEngineForLogs*>(&engine))->AppendPortion(it->second);
    InsertedPortions.erase(it);
    {
        auto it = InsertedAccessors.find(insertWriteId);
        if (it != InsertedAccessors.end()) {
            InsertedAccessors.erase(it);
        }
    }
=======
    static_cast<TColumnEngineForLogs&>(engine).AppendPortion(ExtractInsertedPortion(insertWriteId));
>>>>>>> dc2dcbaff2e (CS fast start: C9: count uncommitted portions in the shard statistics (#60987))
}

void TGranuleMeta::CommitImmediateOnExecute(
    NTabletFlatExecutor::TTransactionContext& txc, const TSnapshot& snapshot, const TPortionDataAccessor& portion) const {
    auto portionImpl = portion.MutablePortionInfoPtr();
    AFL_VERIFY(portionImpl->GetPortionType() == EPortionType::Written);
    auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);

<<<<<<< HEAD
    AFL_VERIFY(!InsertedPortions.contains(writtenPortion->GetInsertWriteId()));
    writtenPortion->SetCommitSnapshot(snapshot);
=======
    YDB_LOG_VERIFY(!InsertedPortions.contains(writtenPortion->GetInsertWriteId()));
    writtenPortion->Commit(snapshot);
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
    TDbWrapper wrapper(txc.DB, nullptr);
    portion.SaveToDatabase(wrapper, FirstPKColumnId, false);
    DataStats->AddPortionOnExecute(*writtenPortion);
}

void TGranuleMeta::AppendPortionOnExecute(IDbWrapper& db, const TPortionDataAccessor& portion) const {
    portion.SaveToDatabase(db, FirstPKColumnId, false);
    DataStats->AddPortionOnExecute(portion.GetPortionInfo());
}

void TGranuleMeta::ErasePortionOnExecute(IDbWrapper& db, const TPortionDataAccessor& portion) const {
    portion.RemoveFromDatabase(db);
    DataStats->RemovePortionOnExecute(portion.GetPortionInfo());
}

<<<<<<< HEAD
void TGranuleMeta::CommitImmediateOnComplete(const std::shared_ptr<TPortionInfo> /*portion*/, IColumnEngine& /*engine*/) {
    AFL_VERIFY(false);
    //    (static_cast<TColumnEngineForLogs&>(engine)).AppendPortion(portion);
}

=======
>>>>>>> dc2dcbaff2e (CS fast start: C9: count uncommitted portions in the shard statistics (#60987))
}   // namespace NKikimr::NOlap
