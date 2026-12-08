#include "blobstorage_syncer_recoverlostdata.h"
#include "blobstorage_syncer_recoverlostdata_proxy.h"
#include "blobstorage_syncer_committer.h"
#include "blobstorage_syncer_data.h"
#include "syncer_job_actor.h"
#include "syncer_job_task.h"
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_write_quorum.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_osiris.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCER

using namespace NKikimrServices;
using namespace NKikimr::NSync;
using namespace NKikimr::NSyncer;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerRecoverLostDataActor
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerRecoverLostDataActor : public TActorBootstrapped<TSyncerRecoverLostDataActor> {
        friend class TActorBootstrapped<TSyncerRecoverLostDataActor>;

        // from protobuf
        using ESyncState = NKikimrBlobStorage::TSyncGuidInfo::EState;
        using TSyncVal = NKikimrBlobStorage::TSyncGuidInfo;
        using ELocalState = NKikimrBlobStorage::TLocalGuidInfo::EState;
        using TLocalVal = NKikimrBlobStorage::TLocalGuidInfo;

        TIntrusivePtr<TSyncerContext> SyncerCtx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        enum class EPhase { Gathering, Replaying, Cancelling };
        EPhase Phase = EPhase::Gathering;
        THashMap<TActorId, TVDiskIdShort> Proxies;
        THashMap<TVDiskIdShort, TRecoveredPeer> RecoveredPeers;
        TBlobStorageGroupInfo::TGroupVDisks Baselines;
        TBlobStorageGroupInfo::TGroupVDisks Committed;
        TIntrusivePtr<TBlobStorageGroupInfo> NextGroup;
        const TActorId CommitterId;
        const TActorId NotifyId;
        const TVDiskEternalGuid Guid;
        ui64 DbBirthLsn = 0;
        std::shared_ptr<TSjCtx> JobCtx;

        void Bootstrap(const TActorContext &ctx) {
            // FIXME: RecoverLostData actor MUST remove artefacts of the previous recover try
            // according to cthulhu@: VDisk can send to Node Warden a special message that
            // will lead to VDisk reformat
            // Run full sync recovery and gather quorum
            RunFullSync(ctx);
        }

        void StartProxy(TVDiskIdShort disk, const TActorContext& ctx) {
            const auto vdisk = GInfo->GetVDiskId(disk);
            const auto it = RecoveredPeers.find(disk);
            const auto prior = it != RecoveredPeers.end() ? it->second.State : TPeerSyncState{};
            const auto proxy = ctx.Register(CreateProxyForFullSyncWithPeer(SyncerCtx, CommitterId, SelfId(),
                    JobCtx, vdisk, GInfo->GetActorId(disk), prior));
            Proxies.emplace(proxy, disk);
        }

        void RunFullSync(const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: START"));
            Y_ABORT_UNLESS(Proxies.empty());
            if (NextGroup) {
                GInfo = std::move(NextGroup);
                JobCtx = TSjCtx::Create(SyncerCtx, GInfo);
            }
            Phase = EPhase::Gathering;
            Baselines = TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology());
            Committed = TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology());
            const ui32 selfDomain = GInfo->GetFailDomainOrderNumber(SyncerCtx->VCtx->ShortSelfVDisk);
            for (const auto& disk : GInfo->GetVDisks()) {
                const auto vdisk = GInfo->GetVDiskId(disk.OrderNumber);
                if (GInfo->GetFailDomainOrderNumber(vdisk) != selfDomain && !GInfo->IsFailRealmExcluded(vdisk.FailRealm)) {
                    StartProxy(vdisk, ctx);
                }
            }
            Become(&TThis::FullSyncStateFunc);
        }

        bool HasQuorum(const TBlobStorageGroupInfo::TGroupVDisks& disks) const {
            return GInfo->Type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc
                ? TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(*GInfo, disks)
                : GInfo->GetQuorumChecker().CheckQuorumForGroup(disks);
        }

        void Handle(TEvFullSyncBaselineReady::TPtr& ev, const TActorContext& ctx) {
            auto it = Proxies.find(ev->Sender);
            if (Phase == EPhase::Cancelling || it == Proxies.end()) {
                return;
            }
            if (Phase == EPhase::Replaying) {
                ctx.Send(ev->Sender, new TEvDrainFullSyncTail);
                return;
            }
            Baselines |= TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology(), it->second);
            if (HasQuorum(Baselines)) {
                // These baselines are already in Hull. Later peers can finish replay independently.
                Phase = EPhase::Replaying;
                for (const auto& [proxy, disk] : Proxies) {
                    if (Baselines[GInfo->GetOrderNumber(disk)]) {
                        ctx.Send(proxy, new TEvDrainFullSyncTail);
                    }
                }
            }
        }

        void FinishIfDrained(const TActorContext& ctx) {
            if (!Proxies.empty()) {
                return;
            }
            if (NextGroup) {
                RunFullSync(ctx);
            } else {
                CallOsiris(ctx);
            }
        }

        void CancelOutstandingJobs(const TActorContext& ctx) {
            Phase = EPhase::Cancelling;
            for (const auto& [proxy, _] : Proxies) {
                ctx.Send(proxy, new TEvCancelFullSyncJob);
            }
            FinishIfDrained(ctx);
        }

        void Handle(TEvSyncerFullSyncedWithPeer::TPtr& ev, const TActorContext& ctx) {
            auto it = Proxies.find(ev->Sender);
            if (it == Proxies.end()) {
                return;
            }
            const auto& msg = *ev->Get();
            auto& peer = RecoveredPeers[msg.VDiskId];
            peer.State = msg.State;
            peer.FullSyncGeneration = msg.VDiskId.GroupGeneration;
            if (Phase == EPhase::Cancelling && msg.Tail) {
                // A cancelled live tail acknowledges its outstanding work with TEvGone.
                return;
            }
            Proxies.erase(it);
            if (Phase == EPhase::Cancelling) {
                FinishIfDrained(ctx);
                return;
            }
            peer.Tail = msg.Tail;
            Committed |= TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology(), msg.VDiskId);
            if (HasQuorum(Committed)) {
                CancelOutstandingJobs(ctx);
            }
        }

        void Handle(TEvents::TEvGone::TPtr& ev, const TActorContext& ctx) {
            auto it = Proxies.find(ev->Sender);
            if (it == Proxies.end()) {
                return;
            }
            const auto disk = it->second;
            Proxies.erase(it);
            if (Phase == EPhase::Cancelling) {
                FinishIfDrained(ctx);
            } else {
                Baselines -= TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology(), disk);
                StartProxy(disk, ctx);
            }
        }

        void HandleDuringFullSync(TEvVGenerationChange::TPtr& ev, const TActorContext& ctx) {
            if (ev->Get()->NewInfo->GroupGeneration > (NextGroup ? NextGroup : GInfo)->GroupGeneration) {
                NextGroup = ev->Get()->NewInfo;
                for (auto& [disk, peer] : RecoveredPeers) {
                    if (peer.Tail) {
                        Proxies.emplace(std::exchange(peer.Tail, {}), disk);
                    }
                }
                CancelOutstandingJobs(ctx);
            }
        }

        STRICT_STFUNC(FullSyncStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvFullSyncBaselineReady, Handle)
            HFunc(TEvSyncerFullSyncedWithPeer, Handle)
            HFunc(TEvents::TEvGone, Handle)
            HFunc(TEvVGenerationChange, HandleDuringFullSync)
        )

        ////////////////////////////////////////////////////////////////////////
        // CALL OSIRIS
        ////////////////////////////////////////////////////////////////////////
        void CallOsiris(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: CallOsiris"));
            // We must fix DbBirthLsn here, because at this moment we have written some
            // data into Hull Db, but we don't want this data to sync back to other VDisks.
            // This is done by skeleton, because it have access to all Lsn positions (CurrentLsn,
            // AllocLsnForSyncLogLock, etc). Selected Lsn goes back to us via TEvOsirisDone reply.
            ctx.Send(SyncerCtx->SkeletonId, new TEvCallOsiris());
            Become(&TThis::WaitOsirisStateFunc);
        }

        void Handle(TEvOsirisDone::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: TEvOsirisDone"));
            DbBirthLsn = ev->Get()->DbBirthLsn;
            WriteFinalLocally(ctx);
        }

        STRICT_STFUNC(WaitOsirisStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvOsirisDone, Handle)
            IgnoreFunc(TEvSyncerFullSyncedWithPeer)
            CFunc(TEvBlobStorage::EvVGenerationChange, DropRecoveredTails)
        )

        ////////////////////////////////////////////////////////////////////////
        // WRITE FINAL GUID LOCALLY
        ////////////////////////////////////////////////////////////////////////
        void WriteFinalLocally(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: WriteFinalLocally"));
            auto msg = TEvSyncerCommit::LocalFinal(Guid, DbBirthLsn);
            ctx.Send(CommitterId, msg.release());
            Become(&TThis::WriteFinalLocallyStateFunc);
        }

        void HandleFinalLocally(TEvSyncerCommitDone::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: TEvSyncerCommitDone"));
            Y_UNUSED(ev);
            Finish(ctx);
        }

        STRICT_STFUNC(WriteFinalLocallyStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvSyncerCommitDone, HandleFinalLocally)
            CFunc(TEvBlobStorage::EvVGenerationChange, DropRecoveredTails)
            IgnoreFunc(TEvSyncerFullSyncedWithPeer)
        )

        ////////////////////////////////////////////////////////////////////////
        // WRITE FINAL GUID LOCALLY
        ////////////////////////////////////////////////////////////////////////
        void Finish(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRecoverLostDataActor: FINISH"));

            TLocalSyncerState lss(TLocalVal::Final, Guid, DbBirthLsn);
            ctx.Send(NotifyId, new TEvSyncerLostDataRecovered(lss, RecoveredPeers));
            // Keep ownership until the parent acknowledges. A VDisk shutdown can race with delivery.
            Become(&TThis::WaitForTransfer);
        }

        STRICT_STFUNC(WaitForTransfer,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            CFunc(TEvents::TSystem::Completed, Die)
            IgnoreFunc(TEvVGenerationChange)
        )

        void DropRecoveredTails(const TActorContext& ctx) {
            for (auto& [_, peer] : RecoveredPeers) {
                if (peer.Tail) {
                    ctx.Send(peer.Tail, new TEvents::TEvPoisonPill);
                    peer.Tail = {};
                }
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // HandlePoison
        ////////////////////////////////////////////////////////////////////////
        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            DropRecoveredTails(ctx);
            for (const auto& [proxy, _] : Proxies) {
                ctx.Send(proxy, new TEvents::TEvPoisonPill);
            }
            Die(ctx);
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_RECOVER_LOST_DATA;
        }

        TSyncerRecoverLostDataActor(const TIntrusivePtr<TSyncerContext> &sc,
                                    const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                    const TActorId &committerId,
                                    const TActorId &notifyId,
                                    TVDiskEternalGuid guid,
                                    const TSyncNeighbors& neighbors)
            : TActorBootstrapped<TSyncerRecoverLostDataActor>()
            , SyncerCtx(sc)
            , GInfo(info)
            , Baselines(&info->GetTopology())
            , Committed(&info->GetTopology())
            , CommitterId(committerId)
            , NotifyId(notifyId)
            , Guid(guid)
            , JobCtx(TSjCtx::Create(SyncerCtx, GInfo))
        {
            for (const auto& disk : neighbors) {
                const auto& state = disk.Get().PeerSyncState;
                if (!disk.Myself && state.SyncState != TSyncState{}) {
                    RecoveredPeers.emplace(GInfo->GetVDiskId(disk.OrderNumber), TRecoveredPeer{state, {}, {}});
                }
            }
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // CreateSyncerRecoverLostDataActor
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateSyncerRecoverLostDataActor(const TIntrusivePtr<TSyncerContext> &sc,
                                             const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                             const TActorId &committerId,
                                             const TActorId &notifyId,
                                             TVDiskEternalGuid guid,
                                             const TSyncNeighbors& neighbors) {
        return new TSyncerRecoverLostDataActor(sc, info, committerId, notifyId, guid, neighbors);
    }

} // NKikimr
