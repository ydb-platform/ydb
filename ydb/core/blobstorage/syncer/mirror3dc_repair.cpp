#include "syncer.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>

#include <bit>
#include <map>

namespace NKikimr::NGroupSyncer {
namespace {

class TMirror3dcRepairSyncer : public TActorBootstrapped<TMirror3dcRepairSyncer> {
    using TBlock = TEvBlobStorage::TEvAssimilateResult::TBlock;
    using TBlob = TEvBlobStorage::TEvAssimilateResult::TBlob;
    using TBarrier = TEvBlobStorage::TEvAssimilateResult::TBarrier;

    const TIntrusivePtr<TBlobStorageGroupInfo> Info;
    const TActorId NotifyId;
    static constexpr TDuration RestorePartTimeout = TDuration::Seconds(30);
    static constexpr ui32 MaxBlocksInFlight = 16;
    static constexpr ui32 MaxGCInFlight = 16;
    std::optional<ui64> SkipBlocks;
    std::optional<std::tuple<ui64, ui8>> SkipBarriers;
    std::optional<TLogoBlobID> SkipBlobs;
    std::map<std::tuple<ui64, ui8>, TBarrier> Barriers;
    std::map<std::tuple<ui64, ui8>, TVector<TLogoBlobID>> PageKeeps;
    ui32 GCInFlight = 0;
    bool ScanFinished = false;
    bool RequirePromotionQuorum = false;
    std::deque<TBlock> Blocks;
    ui32 BlocksInFlight = 0;
    std::deque<TBlob> Blobs;
    ui32 PendingDisk = 0;
    ui32 PendingPart = 0;
    std::optional<TActorId> RestoreTarget;
    ui64 RestoreCookie = 0;

    void ClearRestoreTarget() {
        if (RestoreTarget && RestoreTarget->NodeId() != SelfId().NodeId()) {
            Send(TActivationContext::InterconnectProxy(RestoreTarget->NodeId()), NActors::NewEvent<TEvents::TEvUnsubscribe>());
        }
        RestoreTarget.reset();
    }

    void PassAway() override {
        ClearRestoreTarget();
        TActorBootstrapped::PassAway();
    }

    void Finish(NKikimrProto::EReplyStatus status) {
        Send(NotifyId, NActors::NewEvent<TEvMirror3dcRepairScanResult>(status));
        PassAway();
    }

    void ReadPage() {
        std::unique_ptr<TEvBlobStorage::TEvAssimilate> request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(
            SkipBlocks, SkipBarriers, SkipBlobs, /*ignoreDecommitState=*/ true, /*reverse=*/ true);
        request->ExpectedGeneration = Info->GroupGeneration;
        request->IncludePartPlacement = true;
        SendToBSProxy(SelfId(), Info->GroupID, request.release());
    }

    void Handle(TEvBlobStorage::TEvAssimilateResult::TPtr& ev) {
        TEvBlobStorage::TEvAssimilateResult& result = *ev->Get();
        if (result.Status != NKikimrProto::OK) {
            return Finish(result.Status);
        }
        if (result.Blocks.empty() && result.Barriers.empty() && result.Blobs.empty()) {
            ScanFinished = true;
            return RepairBarriers();
        }
        if (!result.Blocks.empty()) {
            SkipBlocks = result.Blocks.back().TabletId;
        }
        for (const TBarrier& barrier : result.Barriers) {
            Barriers.insert_or_assign(barrier.GetKey(), barrier);
        }
        if (!result.Barriers.empty()) {
            const TBarrier& barrier = result.Barriers.back();
            SkipBarriers.emplace(barrier.TabletId, barrier.Channel);
        }
        if (!result.Blobs.empty()) {
            SkipBlobs = result.Blobs.back().Id;
        }
        Blocks.swap(result.Blocks);
        Blobs.swap(result.Blobs);
        RepairBlocks();
    }

    // A realm may have missed a confirmed block, and VDisks of the other Included realm are enough to confirm the
    // promotion while this one is still behind in SyncLog. Once the other realms are excluded, there is nowhere to get
    // the block from, so write it here with the quorum of the current state, which covers every realm that may remain
    // alone afterwards.
    void RepairBlocks() {
        for (; !Blocks.empty() && BlocksInFlight < MaxBlocksInFlight; Blocks.pop_front(), ++BlocksInFlight) {
            const TBlock& block = Blocks.front();
            auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(block.TabletId, block.BlockedGeneration,
                TInstant::Max(), TWriteSource::SyncerMergeBlock);
            request->IsIdempotent = true;
            SendToBSProxy(SelfId(), Info->GroupID, request.release());
        }
        if (!BlocksInFlight) {
            RepairNext();
        }
    }

    void Handle(TEvBlobStorage::TEvBlockResult::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            return Finish(ev->Get()->Status);
        }
        --BlocksInFlight;
        RepairBlocks();
    }

    static bool HasBarrier(const TBarrier::TValue& value) {
        return value.RecordGeneration || value.PerGenerationCounter || value.CollectGeneration || value.CollectStep;
    }

    void SendGC(const TBarrier& barrier, bool hard, std::unique_ptr<TVector<TLogoBlobID>> keep = {}) {
        const auto& value = hard ? barrier.Hard : barrier.Soft;
        const bool collect = !keep;
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(barrier.TabletId,
            value.RecordGeneration, value.PerGenerationCounter, barrier.Channel, collect,
            collect ? value.CollectGeneration : 0, collect ? value.CollectStep : 0, keep.release(), nullptr,
            TActivationContext::Now() + TDuration::Seconds(30), false, TWriteSource::SyncerMergeGC, hard,
            /*ignoreBlock=*/true);
        request->ForceGroupGeneration = Info->GroupGeneration;
        request->RequirePromotionQuorum = RequirePromotionQuorum;
        ++GCInFlight;
        SendToBSProxy(SelfId(), Info->GroupID, request.release());
    }

    // Assimilate returns barriers before blobs. Drain the live Keep flags one page at a time
    // so the last page can still protect a blob covered by a barrier from the first page.
    void RepairKeeps() {
        while (!PageKeeps.empty() && GCInFlight < MaxGCInFlight) {
            auto it = PageKeeps.begin();
            auto& ids = it->second;
            auto first = ids.end() - Min<size_t>(ids.size(), MaxCollectGarbageFlagsPerMessage);
            SendGC(Barriers.at(it->first), false, std::make_unique<TVector<TLogoBlobID>>(first, ids.end()));
            ids.erase(first, ids.end());
            if (ids.empty()) {
                PageKeeps.erase(it);
            }
        }
        if (!GCInFlight) {
            ReadPage();
        }
    }

    // A snapshot copies the old ingress unchanged. Reissue only barriers exported by
    // Assimilate, preserving the original command key, to acquire the new voters' bits.
    void RepairBarriers() {
        while (!Barriers.empty() && GCInFlight + 2 <= MaxGCInFlight) {
            const auto& barrier = Barriers.begin()->second;
            if (HasBarrier(barrier.Soft)) {
                SendGC(barrier, false);
            }
            if (HasBarrier(barrier.Hard)) {
                SendGC(barrier, true);
            }
            Barriers.erase(Barriers.begin());
        }
        if (!GCInFlight) {
            Finish(NKikimrProto::OK);
        }
    }

    void Handle(TEvBlobStorage::TEvCollectGarbageResult::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            return Finish(ev->Get()->Status);
        }
        --GCInFlight;
        if (ScanFinished) {
            RepairBarriers();
        } else {
            RepairKeeps();
        }
    }

    void RepairNext() {
        ui32 subgroupSize = Info->Type.BlobSubgroupSize();
        while (!Blobs.empty()) {
            const TBlob& blob = Blobs.front();
            bool repairKeep = false;
            if (auto it = Barriers.find({blob.Id.TabletID(), blob.Id.Channel()}); it != Barriers.end()) {
                const TBarrier& barrier = it->second;
                std::pair<ui32, ui32> blobPosition(blob.Id.Generation(), blob.Id.Step());
                auto coversBlob = [&blobPosition](const TBarrier::TValue& value) {
                    std::pair<ui32, ui32> collectPosition(value.CollectGeneration, value.CollectStep);
                    return HasBarrier(value) && blobPosition <= collectPosition;
                };
                const bool underSoft = coversBlob(barrier.Soft);
                repairKeep = underSoft && blob.Keep && !blob.DoNotKeep;
                if (coversBlob(barrier.Hard) || (underSoft && !repairKeep)) {
                    Blobs.pop_front();
                    continue;
                }
            }
            const auto checker = Info->TryPrepareBlobQuorum(blob.Id.Hash());
            if (!checker) {
                return Finish(NKikimrProto::ERROR);
            }
            TSubgroupPartLayout layout;
            for (ui32 part = 0; part < blob.PartDisks.size(); ++part) {
                for (ui32 disk = 0; disk < subgroupSize; ++disk) {
                    if (blob.PartDisks[part] & (1u << disk)) {
                        layout.AddItem(disk, part, Info->Type);
                    }
                }
            }
            for (ui32 disk = 0; disk < subgroupSize; ++disk) {
                ui32 parts = checker->GetPartsToResurrect(layout, disk);
                if (parts) {
                    PendingDisk = disk;
                    PendingPart = std::countr_zero(parts);
                    RestorePart(blob);
                    return;
                }
            }
            if (repairKeep) {
                PageKeeps[{blob.Id.TabletID(), blob.Id.Channel()}].push_back(blob.Id);
            }
            Blobs.pop_front();
        }
        RepairKeeps();
    }

    void RestorePart(const TBlob& blob) {
        const TLogoBlobID& blobId = blob.Id;
        TVDiskID diskId = Info->GetVDiskInSubgroup(PendingDisk, blobId.Hash());
        std::unique_ptr<TEvVRestorePart> request = std::make_unique<TEvVRestorePart>();
        VDiskIDFromVDiskID(diskId, request->Record.MutableVDiskID());
        LogoBlobIDFromLogoBlobID(TLogoBlobID(blobId, PendingPart + 1), request->Record.MutableBlobID());
        TInstant deadline = TActivationContext::Now() + RestorePartTimeout;
        request->Record.SetDeadline(deadline.GetValue());
        request->Record.SetIssueKeepFlag(blob.Keep && !blob.DoNotKeep);
        RestoreTarget = Info->GetActorId(TVDiskIdShort(diskId));
        ui32 flags = IEventHandle::FlagTrackDelivery;
        if (RestoreTarget->NodeId() != SelfId().NodeId()) {
            flags |= IEventHandle::FlagSubscribeOnSession;
        }
        Send(*RestoreTarget, request.release(), flags, ++RestoreCookie);
    }

    void Handle(TEvVRestorePartResult::TPtr& ev) {
        if (!RestoreTarget || ev->Cookie != RestoreCookie) {
            return;
        }
        ClearRestoreTarget();
        NKikimrProto::EReplyStatus status = ev->Get()->Record.GetStatus();
        if (status != NKikimrProto::OK && status != NKikimrProto::ALREADY) {
            return Finish(status);
        }
        Blobs.front().PartDisks[PendingPart] |= 1u << PendingDisk;
        RepairNext();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (RestoreTarget && ev->Cookie == RestoreCookie && ev->Get()->SourceType == TEvVRestorePart::EventType) {
            Finish(NKikimrProto::ERROR);
        }
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        if (RestoreTarget && ev->Cookie == RestoreCookie && ev->Get()->NodeId == RestoreTarget->NodeId()) {
            Finish(NKikimrProto::ERROR);
        }
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvBlobStorage::TEvAssimilateResult, Handle)
        hFunc(TEvBlobStorage::TEvBlockResult, Handle)
        hFunc(TEvBlobStorage::TEvCollectGarbageResult, Handle)
        hFunc(TEvVRestorePartResult, Handle)
        hFunc(TEvents::TEvUndelivered, Handle)
        hFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
        IgnoreFunc(TEvInterconnect::TEvNodeConnected)
        cFunc(TEvents::TSystem::Poison, PassAway)
    )

public:
    TMirror3dcRepairSyncer(TIntrusivePtr<TBlobStorageGroupInfo> info, TActorId notifyId)
        : Info(std::move(info))
        , NotifyId(notifyId)
    {}

    void Bootstrap() {
        if (!Info || Info->IsBridged() || Info->Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc
                || Info->GetTopology().GetTotalFailRealmsNum() != 3) {
            return Finish(NKikimrProto::ERROR);
        }
        const TMirror3dcGroupState& state = Info->GetMirror3dcState();
        if (!IsValidMirror3dcGroupConfiguration({state.State, state.FailRealmStates})) {
            return Finish(NKikimrProto::ERROR);
        }
        RequirePromotionQuorum = RecoveringComplete({state.State, state.FailRealmStates}).has_value();
        Become(&TThis::StateWork);
        ReadPage();
    }
};

} // namespace

IActor* CreateMirror3dcRepairSyncer(TIntrusivePtr<TBlobStorageGroupInfo> info, TActorId notifyId) {
    return new TMirror3dcRepairSyncer(std::move(info), notifyId);
}

} // namespace NKikimr::NGroupSyncer
