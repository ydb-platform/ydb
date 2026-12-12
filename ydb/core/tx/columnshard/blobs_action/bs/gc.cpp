#include "gc.h"
#include "storage.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/maintenance/move_data/coordinator.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_BLOBS_BS

namespace NKikimr::NOlap::NBlobOperations::NBlobStorage {

void TGCTask::RemoveBlobIdFromDB(const TTabletId tabletId, const TUnifiedBlobId& blobId, TBlobManagerDb& dbBlobs) {
    dbBlobs.EraseBlobToDelete(blobId, tabletId);
}

void TGCTask::DoOnExecuteTxAfterCleaning(NColumnShard::TColumnShard& /*self*/, TBlobManagerDb& dbBlobs) {
    for (auto&& i : KeepsToErase) {
        dbBlobs.EraseBlobToKeep(i);
    }
    Manager->OnGCFinishedOnExecute(CollectGenStepInFlight, dbBlobs);
}

bool TGCTask::DoOnCompleteTxAfterCleaning(NColumnShard::TColumnShard& self, const std::shared_ptr<IBlobsGCAction>& /*taskAction*/) {
    Manager->OnGCFinishedOnComplete(CollectGenStepInFlight);
    NColumnShard::TMoveDataCoordinator::Get(self).OnGCTaskFinished(TActivationContext::AsActorContext());
    if (FirstGC && CollectGenStepInFlight) {
        self.OnFirstGC(CollectGenStepInFlight->Generation(), TActivationContext::AsActorContext());
    }
    return true;
}

void TGCTask::DoOnExecuteTxBeforeCleaning(NColumnShard::TColumnShard& /*self*/, TBlobManagerDb& dbBlobs) {
    Manager->OnGCStartOnExecute(CollectGenStepInFlight, dbBlobs);
}

bool TGCTask::DoOnCompleteTxBeforeCleaning(NColumnShard::TColumnShard& /*self*/, const std::shared_ptr<IBlobsGCAction>& /*taskAction*/) {
    Manager->OnGCStartOnComplete(CollectGenStepInFlight);
    return true;
}

TGCTask::TGCTask(const TString& storageId, TGCListsByGroup&& listsByGroupId, const std::optional<TGenStep>& collectGenStepInFlight,
    std::deque<TUnifiedBlobId>&& keepsToErase, const std::shared_ptr<TBlobManager>& manager, TBlobsCategories&& blobsToRemove,
    const std::shared_ptr<TRemoveGCCounters>& counters, const ui64 tabletId, const ui64 currentGen, const bool firstGC)
    : TBase(storageId, std::move(blobsToRemove), counters)
    , ListsByGroupId(std::move(listsByGroupId))
    , CollectGenStepInFlight(collectGenStepInFlight)
    , FirstGC(firstGC)
    , TabletId(tabletId)
    , CurrentGen(currentGen)
    , KeepsToErase(std::move(keepsToErase))
    , Manager(manager)
{
}

void TGCTask::OnGCResult(TEvBlobStorage::TEvCollectGarbageResult::TPtr ev) {
    if (ev->Get()->Status != NKikimrProto::OK) {
        Failures++;
    }
    TBlobAddress bAddress(ev->Cookie, ev->Get()->Channel);
    auto itGroup = ListsByGroupId.find(bAddress);
    YDB_LOG_VERIFY(itGroup != ListsByGroupId.end(),
        {"address", bAddress.DebugString()});
    ListsByGroupId.erase(itGroup);
}

namespace {
static TAtomicCounter PerGenerationCounter = 1;
}

std::unique_ptr<TEvBlobStorage::TEvCollectGarbage> TGCTask::BuildRequest(const TBlobAddress& address) const {
    auto it = ListsByGroupId.find(address);
    YDB_LOG_VERIFY(it != ListsByGroupId.end());
    if (++it->second.RequestsCount >= TGCLists::RequestsLimit) {
        YDB_LOG_CRIT("",
            {"event", "build_gc_request"},
            {"address", address.DebugString()},
            {"currentGen", CurrentGen},
            {"gen", CollectGenStepInFlight},
            {"count", it->second.RequestsCount});
        return nullptr;
    }
    YDB_LOG_DEBUG("",
        {"event", "build_gc_request"},
        {"address", address.DebugString()},
        {"currentGen", CurrentGen},
        {"gen", CollectGenStepInFlight},
        {"count", it->second.RequestsCount});
    auto result = std::make_unique<TEvBlobStorage::TEvCollectGarbage>(TabletId, CurrentGen, PerGenerationCounter.Val(), address.GetChannelId(),
        !!CollectGenStepInFlight, CollectGenStepInFlight ? CollectGenStepInFlight->Generation() : 0,
        CollectGenStepInFlight ? CollectGenStepInFlight->Step() : 0,
        new TVector<TLogoBlobID>(it->second.KeepList.begin(), it->second.KeepList.end()),
        new TVector<TLogoBlobID>(it->second.DontKeepList.begin(), it->second.DontKeepList.end()), TInstant::Max(), true,
        TWriteSource::ColumnShardGC);
    result->PerGenerationCounter = PerGenerationCounter.Add(result->PerGenerationCounterStepSize());
    return std::move(result);
}

}   // namespace NKikimr::NOlap::NBlobOperations::NBlobStorage
