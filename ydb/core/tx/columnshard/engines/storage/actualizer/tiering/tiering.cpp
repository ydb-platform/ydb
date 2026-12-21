#include "tiering.h"

#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

namespace NKikimr::NOlap::NActualizer {

namespace {

bool NeedsTierChange(const TString& current, const TString& target, const TTiering& tiering, const bool tieringNeedActualization) {
    if (current == target) {
        return false;
    }

    if (tieringNeedActualization || current == IStoragesManager::DefaultStorageId || target == IStoragesManager::DefaultStorageId ||
        target == NTiering::NCommon::DeleteTierName) {
        return true;
    }

    using NColumnShard::NTiers::TExternalStorageId;
    const auto currentStorage = TExternalStorageId::FromString(current);
    if (currentStorage.GetConfigPath() != TExternalStorageId::FromString(target).GetConfigPath()) {
        return true;
    }

    for (auto&& tier : tiering.GetOrderedTiers()) {
        if (tier.Get().GetExternalStorageId() == currentStorage) {
            return true;
        }
    }

    return false;
}

}   // namespace

std::optional<TTieringActualizer::TFullActualizationInfo> TTieringActualizer::BuildActualizationInfo(
    const TPortionInfo& portion, const TInstant now) const {
    std::shared_ptr<ISnapshotSchema> portionSchema = portion.GetSchema(VersionedIndex);
    std::shared_ptr<ISnapshotSchema> targetSchema = portion.GetRewriteSchema(VersionedIndex);
    const TString& currentTierName = portion.GetTierNameDef(IStoragesManager::DefaultStorageId);

    if (Tiering) {
        YDB_LOG_VERIFY(TieringColumnId);
        std::shared_ptr<arrow::Scalar> max;
        {
            auto it = MaxByPortionId.find(portion.GetPortionId());
            if (it == MaxByPortionId.end()) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                    {"event", "skip_add_portion"},
                    {"reason", "data not ready"});
                return {};
            } else if (!it->second) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                    {"event", "skip_add_portion"},
                    {"reason", "no data for ttl usage (need to create index or use first pk column)"});
                return {};
            } else if (!it->second->is_valid) {
                // A NULL in the tiering column prevents the whole portion from expiring.
                // Keep the cached result, but do not queue the portion at an infinite deadline.
                YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                    {"event", "skip_add_portion"},
                    {"reason", "tiering column contains NULL"});
                return {};
            } else {
                max = it->second;
            }
        }
        const bool skipEviction = !NYDBTest::TControllers::GetColumnShardController()->CheckPortionForEvict(portion);
        auto tieringInfo = Tiering->GetTierToMove(
            max, now, skipEviction, portionSchema->GetIndexInfo().GetColumnFeaturesVerified(*TieringColumnId).GetTypeInfo().GetTypeId());
        YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"tieringInfo", tieringInfo.DebugString()});
        std::optional<i64> d;
        std::set<TString> storagesWrite;
        TString targetTierName;
        if (NeedsTierChange(currentTierName, tieringInfo.GetCurrentTierName(), *Tiering,
                VersionedIndex.GetLastSchema()->GetIndexInfo().GetTieringNeedActualization())) {
            d = -1 * tieringInfo.GetCurrentTierLag().GetValue();
            targetTierName = tieringInfo.GetCurrentTierName();
        } else if (tieringInfo.GetNextTierName()) {
            // DyNumber can represent dates beyond the signed scheduling range.
            d = Min<ui64>(tieringInfo.GetNextTierWaitingVerified().GetValue(), Max<i64>());
            targetTierName = tieringInfo.GetNextTierNameVerified();
        }
        if (d) {
            //            if (currentTierName == "deploy_logs_s3" && targetTierName == IStoragesManager::DefaultStorageId) {
            //                YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            //                    {"tieringInfo", tieringInfo.DebugString()},
            //                    {"max", max->ToString()},
            //                    {"now", now},
            //                    {"d", *d},
            //                    {"tiering", Tiering->GetDebugString()},
            //                    {"pathId", PathId});
            //                YDB_LOG_VERIFY(false,
            //                    {"tieringInfo", tieringInfo.DebugString()},
            //                    {"max", max->ToString()},
            //                    {"now", now},
            //                    {"d", *d},
            //                    {"tiering", Tiering->GetDebugString()},
            //                    {"pathId", PathId});
            //            }
            auto storagesWrite = targetSchema->GetIndexInfo().GetUsedStorageIds(targetTierName);
            auto storagesRead = portionSchema->GetIndexInfo().GetUsedStorageIds(currentTierName);
            return TFullActualizationInfo(TRWAddress(std::move(storagesRead), std::move(storagesWrite)), targetTierName, *d, targetSchema);
        } else {
            YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
                {"event", "skip_add_portion"},
                {"reason", "no_eviction"},
                {"portion", portion.GetPortionId()},
                {"skipEviction", skipEviction},
                {"optimized", portion.HasRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized)},
                {"hasInsertWriteId", portion.GetPortionType()});
            return {};
        }
    } else if (currentTierName != IStoragesManager::DefaultStorageId) {
        //        if (currentTierName == "deploy_logs_s3") {
        //            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
        //                  {"pathId", PathId});
        //            YDB_LOG_VERIFY(false,
        //                  {"pathId", PathId});
        //        }
        auto storagesWrite = targetSchema->GetIndexInfo().GetUsedStorageIds(IStoragesManager::DefaultStorageId);
        auto storagesRead = portionSchema->GetIndexInfo().GetUsedStorageIds(currentTierName);
        TRWAddress address(std::move(storagesRead), std::move(storagesWrite));
        return TFullActualizationInfo(std::move(address), IStoragesManager::DefaultStorageId, 0, targetSchema);
    }
    YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "skip_add_portion"},
        {"reason", "no_tiering"});
    return {};
}

void TTieringActualizer::AddPortionImpl(const TPortionInfo& portion, const TInstant now) {
    auto info = BuildActualizationInfo(portion, now);
    if (!info) {
        return;
    }
    YDB_LOG_VERIFY(PortionIdByWaitDuration[info->GetAddress()].AddPortion(*info, portion.GetPortionId(), now));
    auto address = info->GetAddress();
    TFindActualizationInfo findId(std::move(address), info->GetWaitInstant(now));
    YDB_LOG_VERIFY(PortionsInfo.emplace(portion.GetPortionId(), std::move(findId)).second);
}

void TTieringActualizer::DoAddPortion(const TPortionInfo& portion, const TAddExternalContext& addContext) {
    YDB_LOG_VERIFY(PathId == portion.GetPathId());
    if (!addContext.GetPortionExclusiveGuarantee()) {
        if (PortionsInfo.contains(portion.GetPortionId())) {
            return;
        }
    } else {
        YDB_LOG_VERIFY(!PortionsInfo.contains(portion.GetPortionId()),
            {"id", portion.GetPortionId()},
            {"pathId", portion.GetPathId()});
        YDB_LOG_VERIFY(!NewPortionIds.contains(portion.GetPortionId()),
            {"id", portion.GetPortionId()},
            {"pathId", portion.GetPathId()});
    }
    if (!Tiering || MaxByPortionId.contains(portion.GetPortionId())) {
        AddPortionImpl(portion, addContext.GetNow());
    } else {
        auto schema = portion.GetSchema(VersionedIndex);
        if (*TValidator::CheckNotNull(TieringColumnId) == schema->GetIndexInfo().GetPKColumnIds().front()) {
            NYDBTest::TControllers::GetColumnShardController()->OnMaxValueUsage();
            // NULLs sort first. The last key alone loses them in a mixed portion.
            const auto first = portion.IndexKeyStart().GetScalar(0);
            const auto max = first->is_valid /* is not null */ ? portion.IndexKeyEnd().GetScalar(0) : first;
            YDB_LOG_VERIFY(MaxByPortionId.emplace(portion.GetPortionId(), max).second);
            AddPortionImpl(portion, addContext.GetNow());
        } else {
            NewPortionIds.emplace(portion.GetPortionId());
        }
    }
}

void TTieringActualizer::ActualizePortionInfo(const TPortionDataAccessor& accessor, const TActualizationContext& context) {
    if (!NewPortionIds.erase(accessor.GetPortionInfo().GetPortionId())) {
        return;
    }
    if (NewPortionIds.empty()) {
        NYDBTest::TControllers::GetColumnShardController()->OnTieringMetadataActualized();
    }
    auto& portion = accessor.GetPortionInfo();
    if (Tiering) {
        std::shared_ptr<ISnapshotSchema> portionSchema = portion.GetSchema(VersionedIndex);
        std::shared_ptr<arrow::Scalar> max;
        YDB_LOG_VERIFY(*TieringColumnId != portionSchema->GetIndexInfo().GetPKColumnIds().front());
        if (auto indexMetaMinMax = portionSchema->GetIndexInfo().GetIndexMetaMinMax(*TieringColumnId)) {
            NYDBTest::TControllers::GetColumnShardController()->OnStatisticsUsage(NIndexes::TIndexMetaContainer(indexMetaMinMax));
            const std::vector<TString> indexChunks = accessor.GetIndexInplaceDataOptional(indexMetaMinMax->GetIndexId());
            if (!indexChunks.empty()) {
                const auto type = portionSchema->GetIndexInfo().GetColumnFieldVerified(*TieringColumnId)->type();
                auto minmax = NArrow::NAccessor::TMinMax::MakeNull(type);
                for (auto&& chunk : indexChunks) {
                    const auto chunkIndexData = NIndexes::NMinMax::TIndexData::FromBinaryString(chunk, type);
                    if (chunkIndexData.HasNulls() == true || chunkIndexData.HasNaNs() == true) {
                        // Special values cannot expire with the comparable maximum.
                        // Unknown flags retain the legacy TTL behavior.
                        max = arrow::MakeNullScalar(type);
                        break;
                    }
                    minmax.UniteWith(chunkIndexData.GetComparableBounds());
                    max = minmax.Max();
                }
            }
        }
        YDB_LOG_VERIFY(MaxByPortionId.emplace(portion.GetPortionId(), max).second);
    }
    AddPortionImpl(portion, context.GetNow());
}

void TTieringActualizer::DoRemovePortion(const ui64 portionId) {
    MaxByPortionId.erase(portionId);
    NewPortionIds.erase(portionId);
    auto it = PortionsInfo.find(portionId);
    if (it == PortionsInfo.end()) {
        return;
    }
    auto itAddress = PortionIdByWaitDuration.find(it->second.GetRWAddress());
    YDB_LOG_VERIFY(itAddress != PortionIdByWaitDuration.end());
    if (itAddress->second.RemovePortion(it->second, portionId)) {
        PortionIdByWaitDuration.erase(itAddress);
    }
    PortionsInfo.erase(it);
}

void TTieringActualizer::DoExtractTasks(
    TTieringProcessContext& tasksContext, const TExternalTasksContext& externalContext, TInternalTasksContext& /*internalContext*/) {
    THashSet<ui64> portionIds;
    THashSet<ui64> rejectedPortions;
    for (auto&& [address, addressPortions] : PortionIdByWaitDuration) {
        if (addressPortions.GetPortions().size() && tasksContext.GetActualInstant() < addressPortions.GetPortions().begin()->first) {
            Counters.SkipEvictionForTooEarly->Add(1);
            continue;
        }
        // This is a best-effort check, address might differ from the queue key when the task is built
        if (!tasksContext.IsRWAddressAvailable(address)) {
            Counters.SkipEvictionForLimit->Add(1);
            continue;
        }
        for (auto&& [wInstant, portions] : addressPortions.GetPortions()) {
            if (tasksContext.GetActualInstant() < wInstant) {
                break;
            }
            bool limitEnriched = false;
            for (auto&& p : portions) {
                const auto& portion = externalContext.GetPortionVerified(p);
                auto info = BuildActualizationInfo(*portion, tasksContext.GetActualInstant());
                if (!info) {
                    Counters.SkipEvictionForNoLongerNeeded->Add(1);
                    rejectedPortions.insert(p);
                    continue;
                }
                auto portionScheme = portion->GetSchema(VersionedIndex);
                TPortionEvictionFeatures features(portion->GetSchemaVersionVerified(), portionScheme, info->GetTargetScheme(),
                    portion->GetTierNameDef(IStoragesManager::DefaultStorageId));
                features.SetTargetTierName(info->GetTargetTierName());

                switch (tasksContext.AddPortion(portion, std::move(features), info->GetLateness())) {
                    case TTieringProcessContext::EAddPortionResult::TASK_LIMIT_EXCEEDED:
                        Counters.SkipEvictionForLimit->Add(1);
                        limitEnriched = true;
                        break;
                    case TTieringProcessContext::EAddPortionResult::PORTION_LOCKED:
                        break;
                    case TTieringProcessContext::EAddPortionResult::SUCCESS:
                        YDB_LOG_VERIFY(portionIds.emplace(portion->GetPortionId()).second);
                        break;
                }
                if (limitEnriched) {
                    break;
                }
            }
            if (limitEnriched) {
                break;
            }
        }
    }
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_ACTUALIZATION, "",
        {"event", "ExtractTtlTasks"},
        {"totalPortions", PortionsInfo.size()},
        {"tasks", portionIds.size()});
    if (portionIds.size()) {
        ui64 waitDurationEvict = 0;
        ui64 waitQueueEvict = 0;
        ui64 waitDurationDelete = 0;
        ui64 waitQueueDelete = 0;
        for (auto&& i : PortionIdByWaitDuration) {
            std::shared_ptr<NColumnShard::TValueAggregationClient> waitDurationSignal;
            std::shared_ptr<NColumnShard::TValueAggregationClient> queueSizeSignal;
            if (i.first.WriteIs(NTiering::NCommon::DeleteTierName)) {
                i.second.CorrectSignals(waitQueueDelete, waitDurationDelete, tasksContext.GetActualInstant());
            } else {
                i.second.CorrectSignals(waitQueueEvict, waitDurationEvict, tasksContext.GetActualInstant());
            }
        }
        Counters.DifferenceWaitToDelete->SetValue(waitDurationDelete);
        Counters.DifferenceWaitToEvict->SetValue(waitDurationEvict);
        Counters.QueueSizeToDelete->SetValue(waitQueueDelete);
        Counters.QueueSizeToEvict->SetValue(waitQueueEvict);
    }
    for (auto&& i : portionIds) {
        RemovePortion(i);
    }
    for (auto&& i : rejectedPortions) {
        RemovePortion(i);
    }
}

void TTieringActualizer::RefreshScheme(const TAddExternalContext& externalContext) {
    Refresh(Tiering, externalContext);
}

void TTieringActualizer::Refresh(const std::optional<TTiering>& info, const TAddExternalContext& externalContext) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_TIERING, "",
        {"event", "refresh_tiering"},
        {"hasTiering", !!info},
        {"tiers", info ? info->GetOrderedTiers().size() : 0},
        {"hadTieringBefore", !!Tiering});
    Tiering = info;
    std::optional<ui32> newTieringColumnId;
    if (Tiering) {
        newTieringColumnId = VersionedIndex.GetLastSchema()->GetColumnId(Tiering->GetEvictColumnName());
    }
    PortionsInfo.clear();
    NewPortionIds.clear();
    PortionIdByWaitDuration.clear();
    if (newTieringColumnId != TieringColumnId) {
        MaxByPortionId.clear();
    }
    TieringColumnId = newTieringColumnId;

    for (auto&& i : externalContext.GetPortions()) {
        AddPortion(i.second, externalContext);
    }
}

namespace {
class TActualizationReply: public IMetadataAccessorResultProcessor {
private:
    std::weak_ptr<TTieringActualizer> TieringActualizer;

    virtual void DoApplyResult(
        NResourceBroker::NSubscribe::TResourceContainer<TDataAccessorsResult>&& result, TColumnEngineForLogs& /*engine*/) override {
        auto locked = TieringActualizer.lock();
        if (!locked) {
            return;
        }

        if (result.GetValue().HasErrors()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"error", "Data accessor result with errors " + result.GetValue().GetErrorMessage()});
        }

        if (result.GetValue().HasRemovedData()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"error", TStringBuilder{} << "Data accessor result with removed data, " << result.GetValue().GetRemovedData().size()});
        }

        TActualizationContext context(HasAppData() ? AppDataVerified().TimeProvider->Now() : TInstant::Now());
        for (auto&& [_, portion] : result.GetValue().GetPortions()) {
            locked->ActualizePortionInfo(*portion, context);
        }
    }

public:
    TActualizationReply(const std::shared_ptr<TTieringActualizer>& tieringActualizer)
        : TieringActualizer(tieringActualizer)
    {
        YDB_LOG_VERIFY(tieringActualizer);
    }
};

}   // namespace

std::vector<TCSMetadataRequest> TTieringActualizer::BuildMetadataRequests(
    const TInternalPathId /*pathId*/, const THashMap<ui64, TPortionInfo::TPtr>& portions, const std::shared_ptr<TTieringActualizer>& index) {
    if (NewPortionIds.empty()) {
        NYDBTest::TControllers::GetColumnShardController()->OnTieringMetadataActualized();
        return {};
    }

    const ui64 batchMemorySoftLimit = NYDBTest::TControllers::GetColumnShardController()->GetMetadataRequestSoftMemoryLimit();
    std::vector<TCSMetadataRequest> requests;
    std::shared_ptr<TDataAccessorsRequest> currentRequest;
    for (auto&& i : NewPortionIds) {
        if (!currentRequest) {
            currentRequest = std::make_shared<TDataAccessorsRequest>(NGeneralCache::TPortionsMetadataCachePolicy::EConsumer::TTL);
        }
        auto it = portions.find(i);
        YDB_LOG_VERIFY(it != portions.end());
        currentRequest->AddPortion(it->second);
        if (currentRequest->PredictAccessorsMemory(it->second->GetSchema(VersionedIndex)) >= batchMemorySoftLimit) {
            requests.emplace_back(currentRequest, std::make_shared<TActualizationReply>(index));
            currentRequest.reset();
        }
    }
    if (currentRequest) {
        requests.emplace_back(std::move(currentRequest), std::make_shared<TActualizationReply>(index));
    }
    return requests;
}

}   // namespace NKikimr::NOlap::NActualizer
