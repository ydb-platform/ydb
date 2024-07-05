#include "blob_manager.h"
#include "gc.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/tx/columnshard/blobs_action/blob_manager_db.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_BLOBS_BS

namespace NKikimr::NOlap {

TLogoBlobID ParseLogoBlobId(TString blobId) {
    TLogoBlobID logoBlobId;
    TString err;
    if (!TLogoBlobID::Parse(logoBlobId, blobId, err)) {
        Y_ABORT("%s", err.c_str());
    }
    return logoBlobId;
}

struct TBlobBatch::TBatchInfo: TNonCopyable {
private:
    std::vector<TUnifiedBlobId> BlobIds;

public:
    const std::vector<TUnifiedBlobId>& GetBlobIds() const {
        return BlobIds;
    }

    TIntrusivePtr<TTabletStorageInfo> TabletInfo;
    TAllocatedGenStepConstPtr GenStepRef;
    const NColumnShard::TBlobsManagerCounters Counters;
    const ui32 Gen;
    const ui32 Step;
    const ui32 Channel;

    std::vector<bool> InFlight;
    i32 InFlightCount;
    ui64 TotalSizeBytes;

    TBatchInfo(TIntrusivePtr<TTabletStorageInfo> tabletInfo, TAllocatedGenStepConstPtr genStep, ui32 channel,
        const NColumnShard::TBlobsManagerCounters& counters)
        : TabletInfo(tabletInfo)
        , GenStepRef(genStep)
        , Counters(counters)
        , Gen(GenStepRef->GenStep.Generation())
        , Step(GenStepRef->GenStep.Step())
        , Channel(channel)
        , InFlightCount(0)
        , TotalSizeBytes(0)
    {
    }

    TUnifiedBlobId NextBlobId(const ui32 blobSize) {
        InFlight.push_back(true);
        ++InFlightCount;
        TotalSizeBytes += blobSize;

        const ui32 dsGroup = TabletInfo->GroupFor(Channel, Gen);
        TUnifiedBlobId nextBlobId(dsGroup, TLogoBlobID(TabletInfo->TabletID, Gen, Step, Channel, blobSize, BlobIds.size()));
        BlobIds.emplace_back(std::move(nextBlobId));
        return BlobIds.back();
    }
};

TBlobBatch::TBlobBatch(std::unique_ptr<TBatchInfo> batchInfo)
    : BatchInfo(std::move(batchInfo))
{
}

TBlobBatch::TBlobBatch() = default;
TBlobBatch::TBlobBatch(TBlobBatch&& other) = default;
TBlobBatch& TBlobBatch::operator=(TBlobBatch&& other) = default;
TBlobBatch::~TBlobBatch() = default;

void TBlobBatch::SendWriteRequest(
    const TActorContext& ctx, ui32 groupId, const TLogoBlobID& logoBlobId, const TString& data, ui64 cookie, TInstant deadline) {
    YDB_LOG_TRACE_COMP(TX_COLUMNSHARD, "EvPut bytes to group at tablet",
        {"dataSize", data.size()},
        {"groupId", groupId},
        {"tabletID", BatchInfo->TabletInfo->TabletID});

    auto handleClass = NKikimrBlobStorage::UserData;
    //auto handleClass = NKikimrBlobStorage::AsyncBlob; // TODO: what's the difference?
    auto tactic = TEvBlobStorage::TEvPut::TacticMaxThroughput;

    THolder<TEvBlobStorage::TEvPut> put(new TEvBlobStorage::TEvPut(TEvBlobStorage::TEvPut::TParameters{
        .BlobId = logoBlobId,
        .Buffer = TRope(data),
        .Deadline = deadline,
        .HandleClass = handleClass,
        .Tactic = tactic,
        .WriteSource = TWriteSource::ColumnShardPut,
    }));
    SendPutToGroup(ctx, groupId, BatchInfo->TabletInfo.Get(), std::move(put), cookie);
}

void TBlobBatch::SendWriteBlobRequest(const TString& blobData, const TUnifiedBlobId& blobId, TInstant deadline, const TActorContext& ctx) {
    Y_ABORT_UNLESS(blobData.size() <= NColumnShard::TLimits::GetBlobSizeLimit(), "Blob %" PRISZT " size exceeds the limit %" PRIu64,
        blobData.size(), NColumnShard::TLimits::GetBlobSizeLimit());

    const ui32 groupId = blobId.GetDsGroup();
    SendWriteRequest(ctx, groupId, blobId.GetLogoBlobId(), blobData, 0, deadline);
}

void TBlobBatch::OnBlobWriteResult(const TLogoBlobID& blobId, const NKikimrProto::EReplyStatus status) {
    Y_ABORT_UNLESS(status == NKikimrProto::OK, "The caller must handle unsuccessful status");
    Y_ABORT_UNLESS(BatchInfo);
    Y_ABORT_UNLESS(blobId.Cookie() < BatchInfo->InFlight.size());
    Y_ABORT_UNLESS(BatchInfo->InFlight[blobId.Cookie()], "Blob %s is already acked!", blobId.ToString().c_str());

    BatchInfo->InFlight[blobId.Cookie()] = false;
    --BatchInfo->InFlightCount;
    Y_ABORT_UNLESS(BatchInfo->InFlightCount >= 0);
}

bool TBlobBatch::AllBlobWritesCompleted() const {
    Y_ABORT_UNLESS(BatchInfo);
    return BatchInfo->InFlightCount == 0;
}

ui64 TBlobBatch::GetBlobCount() const {
    if (BatchInfo) {
        return BatchInfo->GetBlobIds().size();
    }
    return 0;
}

ui64 TBlobBatch::GetTotalSize() const {
    if (BatchInfo) {
        return BatchInfo->TotalSizeBytes;
    }
    return 0;
}

TUnifiedBlobId TBlobBatch::AllocateNextBlobId(const TString& blobData) {
    return BatchInfo->NextBlobId(blobData.size());
}

TBlobManager::TBlobManager(
    TIntrusivePtr<TTabletStorageInfo> tabletInfo, ui32 gen, const TTabletId selfTabletId, bool weightedDataChannelSelection)
    : SelfTabletId(selfTabletId)
    , TabletInfo(tabletInfo)
    , WeightedDataChannelSelection(weightedDataChannelSelection)
    , CurrentGen(gen)
    , CurrentStep(0)
{
    BlobsManagerCounters.CurrentGen->Set(CurrentGen);
    BlobsManagerCounters.CurrentStep->Set(CurrentStep);
    if (TabletInfo && TabletInfo->Channels.size() > 2) {
        DataChannels.reserve(TabletInfo->Channels.size() - 2);
        for (size_t i = 2; i < TabletInfo->Channels.size(); ++i) {
            const ui32 channel = TabletInfo->Channels[i].Channel;
            Y_ENSURE(channel <= Max<ui8>());
            DataChannels.push_back(static_cast<ui8>(channel));
        }
    }
}

void TBlobManager::RegisterControls(NKikimr::TControlBoard& /*icb*/) {
}

bool TBlobManager::LoadState(IBlobManagerDb& db, const TTabletId selfTabletId) {
    // Load last collected Generation
    if (!db.LoadLastGcBarrier(LastCollectedGenStep)) {
        return false;
    }
    if (!db.LoadGCBarrierPreparation(GCBarrierPreparation)) {
        return false;
    }
    AFL_VERIFY(!GCBarrierPreparation.Generation() || LastCollectedGenStep <= GCBarrierPreparation)("prepared", GCBarrierPreparation)(
                                                       "last", LastCollectedGenStep);

    // Load the keep and delete queues
    std::vector<TUnifiedBlobId> blobsToKeep;
    NColumnShard::TBlobGroupSelector dsGroupSelector(TabletInfo);
    if (!db.LoadLists(blobsToKeep, BlobsToDelete, &dsGroupSelector, selfTabletId)) {
        return false;
    }

    BlobsManagerCounters.OnBlobsToDelete(BlobsToDelete);

    // Build the list of steps that cannot be garbage collected before Keep flag is set on the blobs
    TBlobsByGenStep blobsToKeepLocal;
    for (const auto& unifiedBlobId : blobsToKeep) {
        YDB_LOG_DEBUG("",
            {"addBlobToKeep", unifiedBlobId.ToStringNew()});
        TLogoBlobID blobId = unifiedBlobId.GetLogoBlobId();
        Y_ABORT_UNLESS(LastCollectedGenStep < TGenStep(blobId));

        AFL_VERIFY(blobsToKeepLocal.Add(blobId))("blob_to_keep_double", unifiedBlobId.ToStringNew());
    }
    std::swap(blobsToKeepLocal, BlobsToKeep);
    BlobsManagerCounters.OnBlobsToKeep(BlobsToKeep);

    return true;
}

void TBlobManager::PopGCBarriers(const TGenStep gs) {
    while (AllocatedGenSteps.size() && AllocatedGenSteps.front()->GenStep <= gs) {
        AllocatedGenSteps.pop_front();
    }
}

std::deque<TGenStep> TBlobManager::FindNewGCBarriers() {
    TGenStep newCollectGenStep = LastCollectedGenStep;
    std::deque<TGenStep> result;
    if (AllocatedGenSteps.empty() && LastCollectedGenStep < TGenStep(CurrentGen, CurrentStep)) {
        result.emplace_back(TGenStep(CurrentGen, CurrentStep));
    }
    for (auto& allocated : AllocatedGenSteps) {
        AFL_VERIFY(allocated->GenStep > newCollectGenStep);
        if (!allocated->Finished()) {
            break;
        }
        result.emplace_back(allocated->GenStep);
        newCollectGenStep = allocated->GenStep;
    }
    return result;
}

class TBlobManager::TGCContext {
private:
    static inline const ui32 BlobsGCCountLimit = 500000;
    YDB_ACCESSOR_DEF(NBlobOperations::NBlobStorage::TGCTask::TGCListsByGroup, PerGroupGCListsInFlight);
    YDB_ACCESSOR_DEF(TTabletsByBlob, ExtractedToRemoveFromDB);
    YDB_ACCESSOR_DEF(std::deque<TUnifiedBlobId>, KeepsToErase);
    YDB_READONLY_DEF(std::shared_ptr<NDataSharing::TStorageSharedBlobsManager>, SharedBlobsManager);

public:
    ui64 GetKeepBytes() const {
        ui64 size = 0;
        for (auto&& i : KeepsToErase) {
            size += i.BlobSize();
        }
        return size;
    }

    ui64 GetDeleteBytes() const {
        ui64 size = 0;
        for (TTabletsByBlob::TIterator it(ExtractedToRemoveFromDB); it.IsValid(); ++it) {
            size += it.GetBlobId().BlobSize();
        }
        return size;
    }

    TGCContext(const std::shared_ptr<NDataSharing::TStorageSharedBlobsManager>& sharedBlobsManager)
        : SharedBlobsManager(sharedBlobsManager)
    {
    }

    void InitializeFirst(const TIntrusivePtr<TTabletStorageInfo>& tabletInfo) {
        // Clear all possibly not kept trash in channel's groups: create an event for each group
        // TODO: we need only actual channel history here
        for (ui32 channelIdx = 2; channelIdx < tabletInfo->Channels.size(); ++channelIdx) {
            const auto& channelHistory = tabletInfo->ChannelInfo(channelIdx)->History;
            for (auto it = channelHistory.begin(); it != channelHistory.end(); ++it) {
                PerGroupGCListsInFlight[TBlobAddress(it->GroupID, channelIdx)];
            }
        }
    }

    bool IsFull() const {
        return KeepsToErase.size() + ExtractedToRemoveFromDB.GetSize() >= BlobsGCCountLimit;
    }

    ui64 GetFreeSpace() const {
        return IsFull() ? 0 : (BlobsGCCountLimit - ExtractedToRemoveFromDB.GetSize() - KeepsToErase.size());
    }
};

void TBlobManager::DrainDeleteTo(const TGenStep& dest, TGCContext& gcContext) {
    const auto predShared = [&](const TUnifiedBlobId& id, const THashSet<TTabletId>& /*tabletIds*/) {
        if (id.GetLogoBlobId().TabletID() == (ui64)SelfTabletId) {
            auto logoBlobId = id.GetLogoBlobId();
            TGenStep genStep{ logoBlobId.Generation(), logoBlobId.Step() };
            if (dest < genStep) {
                return false;
            }
        }
        return true;
    };
    TTabletsByBlob extractedOld = BlobsToDelete.ExtractBlobs(predShared, gcContext.GetFreeSpace());
    gcContext.MutableExtractedToRemoveFromDB().Add(extractedOld);

    for (TTabletsByBlob::TIterator it(extractedOld); it.IsValid(); ++it) {
        const auto& unifiedBlobId = it.GetBlobId();
        TBlobAddress bAddress(unifiedBlobId.GetDsGroup(), unifiedBlobId.GetLogoBlobId().Channel());
        auto logoBlobId = unifiedBlobId.GetLogoBlobId();
        if (!gcContext.GetSharedBlobsManager()->BuildStoreCategories({ unifiedBlobId }).GetDirect().IsEmpty()) {
            YDB_LOG_INFO("",
                {"toDeleteGc", unifiedBlobId.ToStringNew()});
            NBlobOperations::NBlobStorage::TGCTask::TGCLists& gl = gcContext.MutablePerGroupGCListsInFlight()[bAddress];
            gl.DontKeepList.insert(logoBlobId);
        } else {
            YDB_LOG_INFO("",
                {"toDeleteGc", unifiedBlobId.ToStringNew()},
                {"skipReason", "not_direct"});
        }
    }
}

<<<<<<< HEAD
bool TBlobManager::DrainKeepTo(const TGenStep& dest, TGCContext& gcContext) {
    YDB_LOG_INFO("",
        {"event", "PreparePerGroupGCRequests"},
        {"genStep", dest},
        {"gsBlobsToKeepCount", BlobsToKeep.GetSize()});

    const auto pred = [&](const TGenStep& genStep, const TLogoBlobID& logoBlobId) {
        AFL_VERIFY(LastCollectedGenStep < genStep)("last", LastCollectedGenStep.ToString())("gen", genStep.ToString());
        const ui32 blobGroup = TabletInfo->GroupFor(logoBlobId.Channel(), logoBlobId.Generation());
        TBlobAddress bAddress(blobGroup, logoBlobId.Channel());
        const TUnifiedBlobId keepUnified(blobGroup, logoBlobId);
        gcContext.MutableKeepsToErase().emplace_back(keepUnified);
        if (BlobsToDelete.ExtractBlobTo(keepUnified, gcContext.MutableExtractedToRemoveFromDB())) {
            if (logoBlobId.Generation() == CurrentGen) {
                YDB_LOG_INFO("",
                    {"toNotKeep", keepUnified.ToStringNew()});
                return;
=======
bool TBlobManager::DrainKeepTo(const TGenStep& dest, TGCContext& gcContext, const bool controlCapacity) {
    AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("event", "PreparePerGroupGCRequests")("gen_step", dest)("gs_blobs_to_keep_count", BlobsToKeep.size());
    for (; BlobsToKeep.size() && (!controlCapacity || !gcContext.IsFull()); BlobsToKeep.erase(BlobsToKeep.begin())) {
        auto gsBlobs = BlobsToKeep.begin();
        TGenStep genStep = gsBlobs->first;
        AFL_VERIFY(LastCollectedGenStep < genStep)("last", LastCollectedGenStep.ToString())("gen", genStep.ToString());
        if (dest < genStep) {
            return true;
        }
        for (auto&& keepBlobIt : gsBlobs->second) {
            const ui32 blobGroup = TabletInfo->GroupFor(keepBlobIt.Channel(), keepBlobIt.Generation());
            TBlobAddress bAddress(blobGroup, keepBlobIt.Channel());
            const TUnifiedBlobId keepUnified(blobGroup, keepBlobIt);
            gcContext.MutableKeepsToErase().emplace_back(keepUnified);
            if (BlobsToDelete.ExtractBlobTo(keepUnified, gcContext.MutableExtractedToRemoveFromDB())) {
                if (keepBlobIt.Generation() == CurrentGen) {
                    AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("to_not_keep", keepUnified.ToStringNew());
                    continue;
                }
                if (gcContext.GetSharedBlobsManager()->BuildStoreCategories({ keepUnified }).GetDirect().IsEmpty()) {
                    AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("to_not_keep_not_direct", keepUnified.ToStringNew());
                    continue;
                }
                AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("to_not_keep_old", keepUnified.ToStringNew());
                gcContext.MutablePerGroupGCListsInFlight()[bAddress].DontKeepList.insert(keepBlobIt);
            } else {
                AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("to_keep", keepUnified.ToStringNew());
                gcContext.MutablePerGroupGCListsInFlight()[bAddress].KeepList.insert(keepBlobIt);
>>>>>>> 6205210bf4d (speed up gc tasks construction (#6297))
            }
            if (gcContext.GetSharedBlobsManager()->BuildStoreCategories({ keepUnified }).GetDirect().IsEmpty()) {
                YDB_LOG_INFO("",
                    {"toNotKeepNotDirect", keepUnified.ToStringNew()});
                return;
            }
            YDB_LOG_INFO("",
                {"toNotKeepOld", keepUnified.ToStringNew()});
            gcContext.MutablePerGroupGCListsInFlight()[bAddress].DontKeepList.insert(logoBlobId);
        } else {
            YDB_LOG_INFO("",
                {"toKeep", keepUnified.ToStringNew()});
            gcContext.MutablePerGroupGCListsInFlight()[bAddress].KeepList.insert(logoBlobId);
        }
<<<<<<< HEAD
    };

    return BlobsToKeep.ExtractTo(dest, gcContext.GetFreeSpace(), pred);
=======
    }
    return BlobsToKeep.empty();
>>>>>>> 6205210bf4d (speed up gc tasks construction (#6297))
}

std::shared_ptr<NBlobOperations::NBlobStorage::TGCTask> TBlobManager::BuildGCTask(const TString& storageId,
    const std::shared_ptr<TBlobManager>& manager, const std::shared_ptr<NDataSharing::TStorageSharedBlobsManager>& sharedBlobsInfo,
    const std::shared_ptr<NBlobOperations::TRemoveGCCounters>& counters) noexcept {
    AFL_VERIFY(!CollectGenStepInFlight);
    if (BlobsToKeep.IsEmpty() && BlobsToDelete.IsEmpty() && LastCollectedGenStep == TGenStep{ CurrentGen, CurrentStep }) {
        BlobsManagerCounters.GCCounters.SkipCollectionEmpty->Add(1);
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
            {"event", "TBlobManager::BuildGCTask skip"},
            {"currentGen", CurrentGen},
            {"currentStep", CurrentStep},
            {"reason", "empty"});
        return nullptr;
    }

    if (AppData()->TimeProvider->Now() - PreviousGCTime < NYDBTest::TControllers::GetColumnShardController()->GetOverridenGCPeriod()) {
        YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
            {"event", "TBlobManager::BuildGCTask skip"},
            {"currentGen", CurrentGen},
            {"currentStep", CurrentStep},
            {"reason", "too_often"});
        BlobsManagerCounters.GCCounters.SkipCollectionThrottling->Add(1);
        return nullptr;
    }

    PreviousGCTime = AppData()->TimeProvider->Now();
    TGCContext gcContext(sharedBlobsInfo);
    YDB_LOG_CREATE_CONTEXT(
        {"actionId", TGUID::CreateTimebased().AsGuidString()});
    const std::deque<TGenStep> newCollectGenSteps = FindNewGCBarriers();
<<<<<<< HEAD
    if (GCBarrierPreparation != LastCollectedGenStep) {
        if (GCBarrierPreparation.Generation()) {
            AFL_VERIFY(GCBarrierPreparation.Generation() < CurrentGen);
            AFL_VERIFY(LastCollectedGenStep <= GCBarrierPreparation);
            if (DrainKeepTo(GCBarrierPreparation, gcContext)) {
                CollectGenStepInFlight = GCBarrierPreparation;
            }
        }
    } else {
        DrainDeleteTo(LastCollectedGenStep, gcContext);
    }
    for (auto&& newCollectGenStep : newCollectGenSteps) {
        if (!DrainKeepTo(newCollectGenStep, gcContext)) {
            break;
        }
        if (newCollectGenStep.Generation() == CurrentGen) {
            CollectGenStepInFlight = std::max(CollectGenStepInFlight.value_or(newCollectGenStep), newCollectGenStep);
        }
    }

    if (CollectGenStepInFlight) {
        PopGCBarriers(*CollectGenStepInFlight);
        if (FirstGC) {
            gcContext.InitializeFirst(TabletInfo);
        }
        if (!BlobsToKeep.IsEmpty()) {
            AFL_VERIFY(*CollectGenStepInFlight < BlobsToKeep.GetMinGenStepVerified())("gs", *CollectGenStepInFlight)(
                                                   "first", BlobsToKeep.GetMinGenStepVerified());
        }
        AFL_VERIFY(LastCollectedGenStep < *CollectGenStepInFlight);
    }
    YDB_LOG_INFO("",
        {"notice", "collect_gen_step"},
        {"value", CollectGenStepInFlight},
        {"currentGen", CurrentGen});
=======
    AFL_VERIFY(newCollectGenSteps.size());
    AFL_VERIFY(newCollectGenSteps.front() == LastCollectedGenStep);
    if (GCBarrierPreparation != LastCollectedGenStep) {
        if (!GCBarrierPreparation.Generation()) {
            for (auto&& newCollectGenStep : newCollectGenSteps) {
                if (!DrainKeepTo(newCollectGenStep, gcContext)) {
                    break;
                }
                CollectGenStepInFlight = std::max(CollectGenStepInFlight.value_or(newCollectGenStep), newCollectGenStep);
            }
            AFL_VERIFY(LastCollectedGenStep <= CollectGenStepInFlight)("last", LastCollectedGenStep)("collect", CollectGenStepInFlight);
        } else {
            AFL_VERIFY(GCBarrierPreparation.Generation() != CurrentGen);
            AFL_VERIFY(LastCollectedGenStep <= GCBarrierPreparation);
            CollectGenStepInFlight = GCBarrierPreparation;
            AFL_VERIFY(DrainKeepTo(*CollectGenStepInFlight, gcContext, false));
        }
    } else {
        DrainDeleteTo(LastCollectedGenStep, gcContext);
    }
    for (auto&& newCollectGenStep : newCollectGenSteps) {
        if (!DrainKeepTo(newCollectGenStep, gcContext)) {
            break;
        }
        CollectGenStepInFlight = std::max(CollectGenStepInFlight.value_or(newCollectGenStep), newCollectGenStep);
    }

    if (!CollectGenStepInFlight) {
        CollectGenStepInFlight = LastCollectedGenStep;
    }
    PopGCBarriers(*CollectGenStepInFlight);
    AFL_VERIFY(LastCollectedGenStep <= *CollectGenStepInFlight);
    AFL_INFO(NKikimrServices::TX_COLUMNSHARD_BLOBS_BS)("notice", "collect_gen_step")("value", *CollectGenStepInFlight)("current_gen", CurrentGen);
>>>>>>> 6205210bf4d (speed up gc tasks construction (#6297))

    if (gcContext.IsFull()) {
        PreviousGCTime = TInstant::Zero();
    }

    BlobsManagerCounters.GCCounters.OnGCTask(gcContext.GetKeepsToErase().size(), gcContext.GetKeepBytes(),
        gcContext.GetExtractedToRemoveFromDB().GetSize(), gcContext.GetDeleteBytes(), gcContext.IsFull(), !!CollectGenStepInFlight);
    auto removeCategories = sharedBlobsInfo->BuildRemoveCategories(std::move(gcContext.MutableExtractedToRemoveFromDB()));
    auto result = std::make_shared<NBlobOperations::NBlobStorage::TGCTask>(storageId, std::move(gcContext.MutablePerGroupGCListsInFlight()),
        CollectGenStepInFlight, std::move(gcContext.MutableKeepsToErase()), manager, std::move(removeCategories), counters, TabletInfo->TabletID,
        CurrentGen, FirstGC);
    if (result->IsEmpty()) {
        BlobsManagerCounters.GCCounters.OnEmptyGCTask();
        CollectGenStepInFlight = {};
        return nullptr;
    }

    return result;
}

ui32 TBlobManager::PickDataChannel() const {
    AFL_VERIFY(TabletInfo->Channels.size() > 2);
    if (!WeightedDataChannelSelection) {
        return TabletInfo->Channels[(CurrentStep % (TabletInfo->Channels.size() - 2)) + 2].Channel;
    }

    return ChannelsShares.Select(DataChannels);
}

void TBlobManager::UpdateChannelApproximateFreeSpace(ui32 channel, float approximateFreeSpaceShare) {
    ChannelsShares.Update(channel, approximateFreeSpaceShare);
}

TBlobBatch TBlobManager::StartBlobBatch() {
    AFL_VERIFY(++CurrentStep < Max<ui32>() - 10);
    BlobsManagerCounters.CurrentStep->Set(CurrentStep);
    const ui32 channel = PickDataChannel();
    ++CountersUpdate.BatchesStarted;
    TAllocatedGenStepConstPtr genStepRef = new TAllocatedGenStep({ CurrentGen, CurrentStep });
    AllocatedGenSteps.push_back(genStepRef);
    auto batchInfo = std::make_unique<TBlobBatch::TBatchInfo>(TabletInfo, genStepRef, channel, BlobsManagerCounters);
    return TBlobBatch(std::move(batchInfo));
}

void TBlobManager::DoSaveBlobBatchOnComplete(TBlobBatch&& blobBatch) {
    Y_ABORT_UNLESS(blobBatch.BatchInfo);
    ++CountersUpdate.BatchesCommitted;
    CountersUpdate.BlobsWritten += blobBatch.GetBlobCount();

    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "BlobManager at tablet save batch",
        {"tabletId", TabletInfo->TabletID},
        {"genStep", blobBatch.BatchInfo->Gen},
        {"step", blobBatch.BatchInfo->Step},
        {"count", blobBatch.BatchInfo->GetBlobIds().size()});

    // Add this batch to KeepQueue
    TGenStep edgeGenStep = EdgeGenStep();
    for (auto&& blobId : blobBatch.BatchInfo->GetBlobIds()) {
        auto logoBlobId = blobId.GetLogoBlobId();
        TGenStep genStep{ logoBlobId.Generation(), logoBlobId.Step() };

        AFL_VERIFY(genStep > edgeGenStep)("gen_step", genStep)("edge_gen_step", edgeGenStep)("blob_id", blobId.ToStringNew());
        YDB_LOG_INFO("",
            {"toKeep", logoBlobId});

        AFL_VERIFY(BlobsToKeep.Add(logoBlobId));
        BlobsManagerCounters.OnBlobsToKeep(BlobsToKeep);
    }
    blobBatch.BatchInfo->GenStepRef.Reset();
}

void TBlobManager::DoSaveBlobBatchOnExecute(const TBlobBatch& blobBatch, IBlobManagerDb& db) {
    Y_ABORT_UNLESS(blobBatch.BatchInfo);
    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "BlobManager on execute at tablet save batch blob",
        {"tabletID", TabletInfo->TabletID},
        {"genStep", blobBatch.BatchInfo->Gen},
        {"step", blobBatch.BatchInfo->Step},
        {"count", blobBatch.BatchInfo->GetBlobIds().size()});

    TGenStep edgeGenStep = EdgeGenStep();
    for (auto&& blobId : blobBatch.BatchInfo->GetBlobIds()) {
        auto logoBlobId = blobId.GetLogoBlobId();
        TGenStep genStep{ logoBlobId.Generation(), logoBlobId.Step() };

        AFL_VERIFY(genStep > edgeGenStep)("gen_step", genStep)("edge_gen_step", edgeGenStep)("blob_id", blobId.ToStringNew());
        YDB_LOG_INFO("",
            {"toKeepOnExecute", logoBlobId});
        db.AddBlobToKeep(blobId);
    }
}

void TBlobManager::DeleteBlobOnExecute(const TTabletId tabletId, const TUnifiedBlobId& blobId, IBlobManagerDb& db) {
    // Persist deletion intent
    db.AddBlobToDelete(blobId, tabletId);
    YDB_LOG_INFO("",
        {"toDeleteOnExecute", blobId});
}

void TBlobManager::DeleteBlobOnComplete(const TTabletId tabletId, const TUnifiedBlobId& blobId) {
    YDB_LOG_INFO("",
        {"toDeleteOnComplete", blobId},
        {"tabletIdDelete", (ui64)tabletId});
    ++CountersUpdate.BlobsDeleted;

    // Check if the deletion needs to be delayed until the blob is no longer
    // used by in-flight requests
    if (!IsBlobInUsage(blobId)) {
        YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "BlobManager at tablet delete blob",
            {"tabletId", TabletInfo->TabletID},
            {"blobId", blobId});
        AFL_VERIFY(BlobsToDelete.Add(tabletId, blobId));
        BlobsManagerCounters.OnBlobsToDelete(BlobsToDelete);
    } else {
        YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "BlobManager at tablet delay delete blob",
            {"tabletId", TabletInfo->TabletID},
            {"blobId", blobId});
        AFL_VERIFY(BlobsToDeleteDelayed.Add(tabletId, blobId));
        BlobsManagerCounters.OnBlobsToDeleteDelayed(BlobsToDeleteDelayed);
    }
}

TSmallBlobsStat TBlobManager::CalcSmallBlobsToDelete(const ui64 sizeThreshold) const {
    TSmallBlobsStat result;
    const auto account = [&](const TUnifiedBlobId& blobId) {
        if (blobId.BlobSize() <= sizeThreshold) {
            result.VolumeBytes += blobId.BlobSize();
            ++result.Count;
        }
    };
    // BlobsToDelete and BlobsToDeleteDelayed are disjoint sets
    for (auto&& i : BlobsToDelete) {
        account(i.first);
    }
    for (auto&& i : BlobsToDeleteDelayed) {
        account(i.first);
    }
    return result;
}

TBlobStorageGroupType TBlobManager::GetBlobStorageGroupType() const {
    // We assume here that all the channels have the same group type.
    // We get [2] because it is the first channel where we store data.
    // So, just in case, in the future 0, 1 channels be different from the rest, the code will still work.
    if (TabletInfo && TabletInfo->Channels.size() > 2) {
        return TabletInfo->Channels[2].Type;
    }
    return TBlobStorageGroupType(TBlobStorageGroupType::ErasureNone);
}

void TBlobManager::OnGCFinishedOnExecute(const std::optional<TGenStep>& genStep, IBlobManagerDb& db) {
    if (genStep) {
        db.SaveLastGcBarrier(*genStep);
    }
}

void TBlobManager::OnGCFinishedOnComplete(const std::optional<TGenStep>& genStep) {
    if (genStep) {
        LastCollectedGenStep = *genStep;
        AFL_VERIFY(GCBarrierPreparation == LastCollectedGenStep)("prepare", GCBarrierPreparation)("last", LastCollectedGenStep);
        CollectGenStepInFlight.reset();
        FirstGC = false;
    } else {
        AFL_VERIFY(!CollectGenStepInFlight);
    }
}

void TBlobManager::OnGCStartOnExecute(const std::optional<TGenStep>& genStep, IBlobManagerDb& db) {
    if (genStep) {
        AFL_VERIFY(LastCollectedGenStep < *genStep)("last", LastCollectedGenStep)("prepared", genStep);
        db.SaveGCBarrierPreparation(*genStep);
    }
}

void TBlobManager::OnGCStartOnComplete(const std::optional<TGenStep>& genStep) {
    if (genStep) {
        AFL_VERIFY(GCBarrierPreparation <= *genStep)("last", GCBarrierPreparation)("prepared", genStep);
        GCBarrierPreparation = *genStep;
    }
}

void TBlobManager::OnBlobFree(const TUnifiedBlobId& blobId) {
    YDB_LOG_INFO("",
        {"event", "blob_free"},
        {"blobId", blobId});
    // Check if the blob is marked for delayed deletion
    if (BlobsToDeleteDelayed.ExtractBlobTo(blobId, BlobsToDelete)) {
        YDB_LOG_INFO("",
            {"blobId", blobId},
            {"event", "blob_delayed_deleted"});
        BlobsManagerCounters.OnBlobsToDelete(BlobsToDelete);
        BlobsManagerCounters.OnBlobsToDeleteDelayed(BlobsToDeleteDelayed);
    }
}

}   // namespace NKikimr::NOlap
