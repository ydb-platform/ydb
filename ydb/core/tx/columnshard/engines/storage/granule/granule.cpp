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

    OnBeforeChangePortion(nullptr);
    Portions.emplace(info->GetPortionId(), info);
    OnAfterChangePortion(info);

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
    OnBeforeChangePortion(it->second);
    Portions.erase(it);
    OnAfterChangePortion(nullptr);
    return true;
}

void TGranuleMeta::OnAfterChangePortion(const std::shared_ptr<TPortionInfo> portionAfter, const bool passToOptimizer) {
    if (portionAfter) {
        PortionInfoGuard.OnNewPortion(portionAfter);
        if (!portionAfter->HasRemoveSnapshot()) {
            PortionsIndex.AddPortion(portionAfter);
            if (passToOptimizer) {
                OptimizerPlanner->StartModificationGuard().AddPortion(portionAfter);
            }
            if (ActualizationIndex->IsStarted()) {
                NActualizer::TAddExternalContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now(), Portions);
                ActualizationIndex->AddPortion(portionAfter, context);
            }
        }
        Stats->OnAddPortion(*portionAfter);
    }
    if (!!AdditiveSummaryCache) {
        if (portionAfter && !portionAfter->HasRemoveSnapshot()) {
            auto g = AdditiveSummaryCache->StartEdit(Counters);
            g.AddPortion(*portionAfter);
        }
    }

    ModificationLastTime = TMonotonic::Now();
    Stats->UpdateGranuleInfo(*this);
}

void TGranuleMeta::OnBeforeChangePortion(const std::shared_ptr<TPortionInfo> portionBefore) {
    if (portionBefore) {
        PortionInfoGuard.OnDropPortion(portionBefore);
        if (!portionBefore->HasRemoveSnapshot()) {
            PortionsIndex.RemovePortion(portionBefore);
            OptimizerPlanner->StartModificationGuard().RemovePortion(portionBefore);
            ActualizationIndex->RemovePortion(portionBefore);
        }
        Stats->OnRemovePortion(*portionBefore);
    }
    if (!!AdditiveSummaryCache) {
        if (portionBefore && !portionBefore->HasRemoveSnapshot()) {
            auto g = AdditiveSummaryCache->StartEdit(Counters);
            g.RemovePortion(*portionBefore);
        }
    }
}

void TGranuleMeta::OnCompactionFinished() {
    AllowInsertionFlag = false;
    YDB_LOG_DEBUG("",
        {"event", "OnCompactionFinished"},
        {"info", DebugString()});
    Stats->UpdateGranuleInfo(*this);
}

void TGranuleMeta::OnCompactionFailed(const TString& reason) {
    AllowInsertionFlag = false;
    YDB_LOG_WARN("",
        {"event", "OnCompactionFailed"},
        {"reason", reason},
        {"info", DebugString()});
    Stats->UpdateGranuleInfo(*this);
}

void TGranuleMeta::OnCompactionStarted() {
    AllowInsertionFlag = false;
}

void TGranuleMeta::RebuildAdditiveMetrics() const {
    TGranuleAdditiveSummary result;
    {
        auto g = result.StartEdit(Counters);
        for (auto&& i : Portions) {
            if (i.second->HasRemoveSnapshot()) {
                continue;
            }
            g.AddPortion(*i.second);
        }
    }
    AdditiveSummaryCache = result;
}

const NKikimr::NOlap::TGranuleAdditiveSummary& TGranuleMeta::GetAdditiveSummary() const {
    if (!AdditiveSummaryCache) {
        RebuildAdditiveMetrics();
    }
    return *AdditiveSummaryCache;
}

TGranuleMeta::TGranuleMeta(const TInternalPathId pathId, const TGranulesStorage& owner, const NColumnShard::TGranuleDataCounters& counters,
    const TVersionedIndex& versionedIndex)
    : PathId(pathId)
    , DataAccessorsManager(owner.GetDataAccessorsManager())
    , Counters(counters)
    , PortionInfoGuard(owner.GetCounters().BuildPortionBlobsGuard())
    , Stats(owner.GetStats())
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
        const std::shared_ptr<TWrittenPortionInfo> portionImpl = std::static_pointer_cast<TWrittenPortionInfo>(portion);
        const TInsertWriteId insertWriteId = portionImpl->GetInsertWriteId();
        AFL_VERIFY(InsertedPortions.emplace(insertWriteId, portionImpl).second);
        AFL_VERIFY(InsertedPortionsById.emplace(portionImpl->GetPortionId(), portionImpl).second);
        AFL_VERIFY(!Portions.contains(portionImpl->GetPortionId()));
    } else {
        auto portionId = portion->GetPortionId();
        AFL_VERIFY(Portions.emplace(portionId, portion).second);
        if (IntervalTree) {
            IntervalTree->AddRange(
                PortionIntervalTree::TPortionIntervalTree::TOwnedRange(PortionIntervalTree::TPositionView::FromPortionInfoIndexStart(portion),
                    true, PortionIntervalTree::TPositionView::FromPortionInfoIndexEnd(portion), true), portion);
        }
        // the granule tracks only committed portions
        OnAfterChangePortion(portion, /*passToOptimizer=*/false);
    }
}

void TGranuleMeta::AddPortionsToOptimizer(const std::vector<std::shared_ptr<TPortionInfo>>& activePortions) {
    OptimizerPlanner->AddLoadedPortions(activePortions);
}

std::vector<std::shared_ptr<TPortionInfo>> TGranuleMeta::AddPortionsLoadedInBatch(
    const std::vector<std::shared_ptr<TPortionInfo>>& portions, TLoadedKeyRanges&& loadedKeyRanges) {
    std::vector<std::shared_ptr<TPortionInfo>> loaded;
    std::vector<std::shared_ptr<TPortionInfo>> active;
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
        loaded.emplace_back(portion);
        if (!portion->HasRemoveSnapshot()) {
            active.emplace_back(portion);
        }
    }
    AddPortionsToOptimizer(active);
    LoadedKeyRanges = std::move(loadedKeyRanges);
    return loaded;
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
    AddPortionsToOptimizer(GetActivePortions());
>>>>>>> f64b7371bcf (CS fast start: C7: load portions in batches after the shard starts, behind a flag (#60181))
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
    auto optimizerLoader = std::make_shared<NLoading::TGranuleOptimizerLoading>("optimizer", this);

    auto result = std::make_shared<TTxCompositeReader>("granule");
    result->AddNameSuffix(":" + ::ToString(GetPathId()));
    result->AddChildren(portionsLoader);
    if (metadataLoader) {
        result->AddChildren(metadataLoader);
    }
    result->AddChildren(optimizerLoader);
    return result;
}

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

void TGranuleMeta::InsertPortionOnExecute(
    NTabletFlatExecutor::TTransactionContext& txc, const std::shared_ptr<TPortionDataAccessor>& portion, const ui64 firstPKColumnId) const {
    auto portionImpl = portion->MutablePortionInfoPtr();
    if (portionImpl->GetPortionType() == EPortionType::Written) {
        auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);
        AFL_VERIFY(!InsertedPortions.contains(writtenPortion->GetInsertWriteId()));
    } else {
        AFL_VERIFY(!InsertedPortions.contains((TInsertWriteId)0));
    }
    TDbWrapper wrapper(txc.DB, nullptr);
    portion->SaveToDatabase(wrapper, firstPKColumnId, false);
}

void TGranuleMeta::InsertPortionOnComplete(const std::shared_ptr<TPortionDataAccessor>& portion, IColumnEngine& /*engine*/) {
    auto portionImpl = portion->MutablePortionInfoPtr();
    AFL_VERIFY(portionImpl->GetPortionType() == EPortionType::Written);
    auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);
    AFL_VERIFY(InsertedPortions.emplace(writtenPortion->GetInsertWriteId(), writtenPortion).second);
    AFL_VERIFY(InsertedPortionsById.emplace(portionImpl->GetPortionId(), writtenPortion).second);
    AFL_VERIFY(InsertedAccessors.emplace(writtenPortion->GetInsertWriteId(), portion).second);
    DataAccessorsManager->AddPortion(portion);
}

void TGranuleMeta::CommitPortionOnExecute(
    NTabletFlatExecutor::TTransactionContext& txc, const TInsertWriteId insertWriteId, const TSnapshot& snapshot) const {
    auto it = InsertedPortions.find(insertWriteId);
    AFL_VERIFY(it != InsertedPortions.end());
    it->second->SetCommitSnapshot(snapshot);
    TDbWrapper wrapper(txc.DB, nullptr);
    it->second->CommitToDatabase(wrapper);
}

void TGranuleMeta::CommitPortionOnComplete(const TInsertWriteId insertWriteId, IColumnEngine& engine) {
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
}

void TGranuleMeta::CommitImmediateOnExecute(NTabletFlatExecutor::TTransactionContext& txc, const TSnapshot& snapshot,
    const TPortionDataAccessor& portion, const ui64 firstPKColumnId) const {
    auto portionImpl = portion.MutablePortionInfoPtr();
    AFL_VERIFY(portionImpl->GetPortionType() == EPortionType::Written);
    auto writtenPortion = std::static_pointer_cast<TWrittenPortionInfo>(portionImpl);

    AFL_VERIFY(!InsertedPortions.contains(writtenPortion->GetInsertWriteId()));
    writtenPortion->SetCommitSnapshot(snapshot);
    TDbWrapper wrapper(txc.DB, nullptr);
    portion.SaveToDatabase(wrapper, firstPKColumnId, false);
}

void TGranuleMeta::CommitImmediateOnComplete(const std::shared_ptr<TPortionInfo> /*portion*/, IColumnEngine& /*engine*/) {
    AFL_VERIFY(false);
    //    (static_cast<TColumnEngineForLogs&>(engine)).AppendPortion(portion);
}

}   // namespace NKikimr::NOlap
