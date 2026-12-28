#include "blobstorage_syncer_scheduler.h"
#include "blobstorage_syncer_localwriter.h"
#include "blobstorage_syncer_committer.h"
#include "index_sst_writer.h"
#include "syncer_job_task.h"
#include "syncer_job_actor.h"
#include "syncer_merger.h"
#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_status.h>

#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <util/generic/queue.h>
#include <util/generic/deque.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCER

using namespace NKikimrServices;
using namespace NKikimr::NSyncer;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerSchedulerHttpActor
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerSchedulerHttpActor : public TActorBootstrapped<TSyncerSchedulerHttpActor> {
        TIntrusivePtr<TSyncerContext> SyncerContext;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TIntrusivePtr<TSyncerData> SyncerData;
        NMon::TEvHttpInfo::TPtr Ev;
        const TActorId NotifyId;

        friend class TActorBootstrapped<TSyncerSchedulerHttpActor>;

        // outputs state in HTML
        struct TPrinter {
            const TBlobStorageGroupInfo &GInfo;
            TEvInterconnect::TEvNodesInfo::TPtr NodesInfo;

            TPrinter(const TBlobStorageGroupInfo &ginfo,
                     TEvInterconnect::TEvNodesInfo::TPtr nodesInfo)
                : GInfo(ginfo)
                , NodesInfo(nodesInfo)
            {}

            void operator() (IOutputStream &str, TSyncNeighbors::TConstIterator it) {
                HTML(str) {
                    SMALL() {
                        STRONG() {
                            // output VDiskID
                            auto vd = GInfo.GetVDiskId(it->VDiskIdShort);
                            str << "VDiskId: " << vd.ToStringWOGeneration() << "<br>";
                            // output node info
                            TActorId aid = GInfo.GetActorId(it->VDiskIdShort);
                            ui32 nodeId = aid.NodeId();
                            using TNodeInfo = TEvInterconnect::TNodeInfo;
                            const TNodeInfo *info = NodesInfo->Get()->GetNodeInfo(nodeId);
                            if (!info) {
                                str << "Node: NameService Error<br>";
                            } else {
                                str << "Node: " << info->Host << ":" << info->Port << "<br>";
                            }
                        }
                    }

                    if (it->Myself) {
                        PARA_CLASS("text-info") {str << "Self";}
                    } else {
                        const NSyncer::TPeer &peer = it->Get();
                        peer.OutputHtml(str);
                    }
                }
            }
        };

        void Bootstrap(const TActorContext &ctx) {
            ctx.Send(GetNameserviceActorId(), NActors::NewEvent<TEvInterconnect::TEvListNodes>());
            Become(&TThis::StateFunc);
        }

        void Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev, const TActorContext &ctx) {
            TStringStream str;
            TPrinter printer(*GInfo, ev);
            SyncerData->Neighbors->OutputHtmlTable(str, printer);
            ctx.Send(Ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), TDbMon::SyncerInfoId));
            ctx.Send(NotifyId, NActors::NewEvent<TEvents::TEvGone>());
            Die(ctx);
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        STRICT_STFUNC(StateFunc,
                      HFunc(TEvInterconnect::TEvNodesInfo, Handle)
                      HFunc(TEvents::TEvPoisonPill, HandlePoison)
                      )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_HTTPREQ;
        }

        TSyncerSchedulerHttpActor(const TIntrusivePtr<TSyncerContext> &sc,
                                  const TIntrusivePtr<TBlobStorageGroupInfo> &ginfo,
                                  const TIntrusivePtr<TSyncerData> &syncerData,
                                  NMon::TEvHttpInfo::TPtr &ev,
                                  const TActorId &notifyId)
            : TActorBootstrapped<TSyncerSchedulerHttpActor>()
            , SyncerContext(sc)
            , GInfo(ginfo)
            , SyncerData(syncerData)
            , Ev(ev)
            , NotifyId(notifyId)
        {
            Y_VERIFY_S(Ev->Get()->SubRequestId == TDbMon::SyncerInfoId, SyncerContext->VCtx->VDiskLogPrefix);
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerCommitProxyDone
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerCommitProxyDone :
        public TEventLocal<TEvSyncerCommitProxyDone, TEvBlobStorage::EvSyncerCommitProxyDone>
    {
        TVDiskID VDiskId;
        NSyncer::TPeerSyncState PeerSyncState;
        bool FullRecovery = false;

        TEvSyncerCommitProxyDone(
                const TVDiskID& vDiskId,
                const NSyncer::TPeerSyncState& peerSyncState,
                bool fullRecovery)
            : VDiskId(vDiskId)
            , PeerSyncState(peerSyncState)
            , FullRecovery(fullRecovery)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerCommitterProxy
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerCommitterProxy : public TActorBootstrapped<TSyncerCommitterProxy> {
        friend class TActorBootstrapped<TSyncerCommitterProxy>;

        const TActorId NotifyId;
        const TActorId CommitterId;
        TVDiskID VDiskId;
        NSyncer::TPeerSyncState PeerSyncState;
        bool FullRecovery = false;

        void Bootstrap(const TActorContext &ctx) {
            auto msg = TEvSyncerCommit::Remote(VDiskId, PeerSyncState);
            ctx.Send(CommitterId, msg.release());
            TThis::Become(&TThis::StateFunc);
        }

        void Handle(TEvSyncerCommitDone::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            ctx.Send(NotifyId, NActors::NewEvent<TEvSyncerCommitProxyDone>(VDiskId, PeerSyncState, FullRecovery));
            Die(ctx);
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvSyncerCommitDone, Handle);
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
        )

    public:
        static constexpr auto ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_COMMITTER_PROXY;
        }

        TSyncerCommitterProxy(const TActorId &notifyId,
                              const TActorId &committerId,
                              const TVDiskID &vDiskId,
                              const NSyncer::TPeerSyncState &peerSyncState,
                              bool fullRecovery)
            : TActorBootstrapped<TSyncerCommitterProxy>()
            , NotifyId(notifyId)
            , CommitterId(committerId)
            , VDiskId(vDiskId)
            , PeerSyncState(peerSyncState)
            , FullRecovery(fullRecovery)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerScheduler
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerScheduler : public TActorBootstrapped<TSyncerScheduler> {
        using IActor::Schedule; // name is used by IActor API

        // from protobuf
        using ESyncStatus = NKikimrVDiskData::TSyncerVDiskEntry::ESyncStatus;
        using TSyncStatusVal = NKikimrVDiskData::TSyncerVDiskEntry;
        // other
        using TVDiskInfoPtr = const TSyncNeighbors::TValue *;

        struct TGreater {
            bool operator() (const TVDiskInfoPtr &x, const TVDiskInfoPtr &y) {
                return x->Get().PeerSyncState.SchTimeMonotonic > y->Get().PeerSyncState.SchTimeMonotonic;
            }
        };

        using TSchedulerQueue = TPriorityQueue<TVDiskInfoPtr, TVector<TVDiskInfoPtr>, TGreater>;

        using TPeerSyncStateMap = std::unordered_map<TVDiskID, NSyncer::TPeerSyncState>;

        TIntrusivePtr<TSyncerContext> SyncerContext;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TIntrusivePtr<TSyncerData> SyncerData;
        TSchedulerQueue SchedulerQueue;
        TActiveActors ActiveActors;
        const TDuration SyncTimeInterval;
        TActorId CommitterId;
        TActorId NotifyId;
        bool Scheduled;
        THashSet<ui32> StartupDataSyncPeers;
        THashMap<ui32, TActorId> RecoveredPeers;
        THashSet<ui32> FullSyncRequested;
        bool StartupDataSyncDoneReported = false;
        std::shared_ptr<TSjCtx> JobCtx;

        bool FullSyncGatherMode = false;
        TPeerSyncStateMap GatheredDisksForFullSync;
        std::unordered_map<TActorId, TPeerSyncStateMap> FullSyncsInProgress;

        friend class TActorBootstrapped<TSyncerScheduler>;

        struct TEvPrivate {
            enum EEv {
                EvFullSyncGatherTimeout = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
                EvEnd
            };
            static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE),
                "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

            struct TEvFullSyncGatherTimeout :
                public TEventLocal<TEvFullSyncGatherTimeout, EvFullSyncGatherTimeout> {};
        };

        void ReportStartupDataSyncDone(const TActorContext& ctx) {
            if (!StartupDataSyncDoneReported) {
                StartupDataSyncDoneReported = true;
                ctx.Send(NotifyId, NActors::NewEvent<TEvStartupDataSyncDone>());
            }
        }

        void FinishStartupPeer(ui32 orderNumber, const TActorContext& ctx) {
            if (StartupDataSyncPeers.erase(orderNumber) && StartupDataSyncPeers.empty()) {
                ReportStartupDataSyncDone(ctx);
            }
        }

        void Handle(TEvFullSyncTailCommitted::TPtr& ev, const TActorContext& ctx) {
            FinishStartupPeer(GInfo->GetOrderNumber(ev->Get()->VDiskId), ctx);
        }

        void ActualizeUnsyncedDisksNum() {
            unsigned unsyncedDisks = 0;
            for (const auto &x : *SyncerData->Neighbors) {
                if (!x.Myself) {
                    auto state = x.Get().PeerSyncState.LastSyncStatus;
                    if (!NSyncer::TPeerSyncState::Good(state))
                        unsyncedDisks++;
                }
            }
            SyncerContext->MonGroup.SyncerUnsyncedDisks() = unsyncedDisks;
        }

        void RequestFullSyncWithAvailablePeers() {
            for (const TSyncNeighbors::TValue& peer : *SyncerData->Neighbors) {
                ui32 realm = GInfo->GetVDiskId(peer.OrderNumber).FailRealm;
                if (!peer.Myself && !GInfo->IsFailRealmExcluded(realm)) {
                    FullSyncRequested.insert(peer.OrderNumber);
                }
            }
        }

        void Bootstrap(const TActorContext &ctx) {
            // NodeWarden restarts a returning VDisk, so its new scheduler starts directly in R.
            if (SyncerData->RequireMetadataSnapshot
                    || GInfo->IsFailRealmRecovering(SyncerContext->VCtx->ShortSelfVDisk.FailRealm)) {
                RequestFullSyncWithAvailablePeers();
            }
            // fill in SchedulerQueue
            const TMonotonic monotonicNow = ctx.Monotonic();
            for (auto &x : *SyncerData->Neighbors) {
                if (!x.Myself) {
                    if (x.Get().PeerSyncState.SyncState != TSyncState()) {
                        SyncerContext->VCtx->SetPeerFenced(x.OrderNumber); // may have been committed by the lost data recovery
                    }
                    x.Get().PeerSyncState.SchTimeMonotonic = monotonicNow;
                    Y_DEBUG_ABORT_UNLESS(x.Get().PeerSyncState.LastSyncStatus != TSyncStatusVal::Running);
                    if (auto it = RecoveredPeers.find(x.OrderNumber); it != RecoveredPeers.end()) {
                        // This peer has already completed a full scan in this generation.
                        FullSyncRequested.erase(x.OrderNumber);
                        if (it->second) {
                            ActiveActors.Insert(it->second, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                            ctx.Send(it->second, NActors::NewEvent<TEvAdoptFullSyncTail>());
                            continue;
                        }
                        RecoveredPeers.erase(it);
                    } else {
                        StartupDataSyncPeers.insert(x.OrderNumber);
                    }
                    SchedulerQueue.push(&x);
                }
            }

            ActualizeUnsyncedDisksNum();

            // if we haven't found any neighbors to sync with, notify skeleton
            if (SchedulerQueue.empty() && RecoveredPeers.empty()) {
                Become(&TThis::NothingToDo);
            } else {
                // start sync immediately
                Schedule(ctx);
            }

            if (StartupDataSyncPeers.empty()) {
                ReportStartupDataSyncDone(ctx);
            }
        }

        void HandleWakeup(const TActorContext &ctx) {
            Scheduled = false;
            Schedule(ctx);
        }

        void HandleFullSyncGatherTimeout(TEvPrivate::TEvFullSyncGatherTimeout::TPtr& /*ev*/, const TActorContext& ctx) {
            Y_VERIFY_S(FullSyncGatherMode, SyncerContext->VCtx->VDiskLogPrefix);
            FullSyncGatherMode = false;
            StartFullSyncJob(ctx);
            Schedule(ctx);
        }

        void ApplyChanges(
                const TActorContext &ctx,
                const TVDiskID& vDiskId,
                const NSyncer::TPeerSyncState& peerSyncState,
                bool fullRecovery) {
            YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: sync job done: vDiskId# %s status# %s newSyncState# %s", vDiskId.ToString().data(), NKikimrVDiskData::TSyncerVDiskEntry::ESyncStatus_Name(peerSyncState.LastSyncStatus).data(), peerSyncState.SyncState.ToString().data()));

            const ui32 peerOrderNumber = GInfo->GetOrderNumber(TVDiskIdShort(vDiskId));
            const bool fullSyncPending = FullSyncRequested.contains(peerOrderNumber);
            const bool good = NSyncer::TPeerSyncState::Good(peerSyncState.LastSyncStatus);
            if (fullRecovery && !good) {
                FullSyncRequested.insert(peerOrderNumber);
            }
            if (good && peerSyncState.SyncState != TSyncState()) {
                SyncerContext->VCtx->SetPeerFenced(peerOrderNumber);
            }
            TDuration interval;
            if (fullRecovery && good) {
                interval = TDuration::Zero();
            } else if (fullSyncPending) {
                interval = TDuration::Zero();
            } else {
                interval = SyncTimeInterval;
            }
            SyncerData->Neighbors->ApplyChanges(vDiskId, peerSyncState,
                TAppData::TimeProvider->Now(), ctx.Monotonic(), interval);
            ActualizeUnsyncedDisksNum();
            FinishStartupPeer(peerOrderNumber, ctx);
            SchedulerQueue.push(&(*SyncerData->Neighbors)[vDiskId]);
            Schedule(ctx);
        }

        void Commit(
                const TActorContext& ctx,
                const TVDiskID& vDiskId,
                const NSyncer::TPeerSyncState& peerSyncState,
                bool fullRecovery) {
            auto proxy = std::make_unique<TSyncerCommitterProxy>(
                    ctx.SelfID,
                    CommitterId,
                    vDiskId,
                    peerSyncState,
                    fullRecovery);
            const TActorId aid = ctx.Register(proxy.release());
            ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void Handle(TEvSyncerJobDone::TPtr &ev, const TActorContext &ctx) {
            ActiveActors.Erase(ev->Sender);
            const auto& task = *ev->Get()->Task;
            const auto& current = task.GetCurrent();
            RecoveredPeers.erase(GInfo->GetOrderNumber(TVDiskIdShort(task.VDiskId)));
            // After a durable baseline, a failed tail handoff can resume at the committed cursor.
            const bool fullRecovery = task.IsFullRecoveryTask() &&
                    (!task.HasCommittedBaseline() || NSyncer::TPeerSyncState::Good(current.LastSyncStatus));
#ifdef USE_MERGE_FULL_SYNC_SCHEME
            if (fullRecovery && !task.HasCommittedBaseline()) {
                YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: need full sync for vDiskId# %s", task.VDiskId.ToString().data()));

                GatheredDisksForFullSync[task.VDiskId] = current;
                if (!FullSyncGatherMode) {
                    EnterFullSyncGatherMode(ctx);
                }
                return;
            }
#endif
            if (task.NeedCommit()) {
                Commit(ctx, task.VDiskId, current, fullRecovery);
            } else {
                ApplyChanges(ctx, task.VDiskId, current, fullRecovery);
            }
        }

        void Handle(TEvSyncerFullSyncFinished::TPtr& ev, const TActorContext& ctx) {
            ActiveActors.Erase(ev->Sender);

            Y_VERIFY_S(FullSyncsInProgress.contains(ev->Sender), SyncerContext->VCtx->VDiskLogPrefix);
            auto& oldSyncStates = FullSyncsInProgress[ev->Sender];

            for (const auto& [vDiskId, peerSyncState] : ev->Get()->PeerSyncStates) {
                auto it = oldSyncStates.find(vDiskId);
                if (it == oldSyncStates.end()) {
                    continue;
                }

                YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: full sync finished: vDiskId# %s oldSyncState# %s newSyncState# %s", vDiskId.ToString().data(), it->second.SyncState.ToString().data(), peerSyncState.SyncState.ToString().data()));

                if (it->second.SyncState != peerSyncState.SyncState) {
                    Commit(ctx, vDiskId, peerSyncState, false);
                } else {
                    ApplyChanges(ctx, vDiskId, peerSyncState, false);
                }
            }
            FullSyncsInProgress.erase(ev->Sender);
        }

        void Handle(TEvSyncerFullSyncDiskCancelled::TPtr& ev, const TActorContext& ctx) {
            const auto vDiskId = ev->Get()->VDiskId;
            const auto peerSyncState = ev->Get()->PeerSyncState;
            YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: full sync disk cancelled: vDiskId# %s status# %s", vDiskId.ToString().data(), NKikimrVDiskData::TSyncerVDiskEntry::ESyncStatus_Name(peerSyncState.LastSyncStatus).data()));
            ApplyChanges(ctx, vDiskId, peerSyncState, true);
        }

        void Handle(TEvSyncerCommitProxyDone::TPtr &ev, const TActorContext &ctx) {
            ActiveActors.Erase(ev->Sender);
            TEvSyncerCommitProxyDone *msg = ev->Get();
            ApplyChanges(ctx, msg->VDiskId, msg->PeerSyncState, msg->FullRecovery);
        }

        void StartSyncJob(const TActorContext& ctx, const TVDiskInfoPtr& info) {
            auto vDiskId = GInfo->GetVDiskId(info->OrderNumber);
            const TSyncerJobTask::EJobType jobType = FullSyncRequested.erase(info->OrderNumber)
                ? TSyncerJobTask::EFullRecover : TSyncerJobTask::EJustSync;
            auto task = std::make_unique<TSyncerJobTask>(
                    jobType,
                    vDiskId,
                    GInfo->GetActorId(info->OrderNumber),
                    TActorId(),
                    info->Get().PeerSyncState,
                    JobCtx);
            const TActorId aid = ctx.Register(CreateSyncerJob(SyncerContext, std::move(task), ctx.SelfID, CommitterId));
            ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);

            YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: start sync job: vDiskId# %s", vDiskId.ToString().data()));
        }

        void StartFullSyncJob(const TActorContext& ctx) {
            YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: start full sync job: %u disks", (ui32)GatheredDisksForFullSync.size()));

            for (const auto& [vDiskId, peerSyncState] : GatheredDisksForFullSync) {
                YDB_LOG_INFO_CTX(ctx, VDISKP(SyncerContext->VCtx->VDiskLogPrefix, "SyncerScheduler: full sync started: vDiskId# %s syncState# %s", vDiskId.ToString().data(), peerSyncState.SyncState.ToString().data()));
            }

            auto mergerActor = ctx.Register(CreateIndexMergerActor(SyncerContext, ctx.SelfID, GatheredDisksForFullSync, GInfo));
            ActiveActors.Insert(mergerActor, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);

            FullSyncsInProgress[mergerActor].swap(GatheredDisksForFullSync);
        }

        void EnterFullSyncGatherMode(const TActorContext &ctx) {
            while (!SchedulerQueue.empty()) {
                TVDiskInfoPtr info = SchedulerQueue.top();
                SchedulerQueue.pop();
                Y_DEBUG_ABORT_UNLESS(info->Get().PeerSyncState.LastSyncStatus != TSyncStatusVal::Running);
                StartSyncJob(ctx, info);
            }
            FullSyncGatherMode = true;
            ctx.Schedule(SyncTimeInterval, NActors::NewEvent<TEvPrivate::TEvFullSyncGatherTimeout>());
        }

        void Schedule(const TActorContext &ctx) {
            Become(&TThis::StateFunc);

            const TMonotonic now = ctx.Monotonic();
            // NOTE: After full recovery we run sync op immediately. We achieve this by setting
            //       SchTimeMonotonic to 'now' in ApplyChanges and running sync op below
            //       (SchTimeMonotonic <= now is always true):
            while (!SchedulerQueue.empty() &&
                   SchedulerQueue.top()->Get().PeerSyncState.SchTimeMonotonic <= now) {
                TVDiskInfoPtr info = SchedulerQueue.top();
                SchedulerQueue.pop();
                Y_DEBUG_ABORT_UNLESS(info->Get().PeerSyncState.LastSyncStatus != TSyncStatusVal::Running);
                StartSyncJob(ctx, info);
            }

            if (!SchedulerQueue.empty() && !Scheduled) {
                TDuration waitTime = SchedulerQueue.top()->Get().PeerSyncState.SchTimeMonotonic - now;
                Scheduled = true;
                ctx.Schedule(waitTime, NActors::NewEvent<TEvents::TEvWakeup>());
            }
        }

        void Handle(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx) {
            Y_DEBUG_ABORT_UNLESS(ev->Get()->SubRequestId == TDbMon::SyncerInfoId);
            // create an actor to handle request
            auto actor = std::make_unique<TSyncerSchedulerHttpActor>(SyncerContext, GInfo, SyncerData, ev, ctx.SelfID);
            auto aid = ctx.RegisterWithSameMailbox(actor.release());
            ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void Handle(TEvLocalStatus::TPtr &ev, const TActorContext &ctx) {
            std::unique_ptr<TEvLocalStatusResult> result(new TEvLocalStatusResult());
            NKikimrBlobStorage::TSyncerStatus *rec = result->Record.MutableSyncerStatus();
            rec->SetPhase(NKikimrBlobStorage::TSyncerStatus::PhaseStandardMode);
            for (const auto &x: *SyncerData->Neighbors) {
                NKikimrBlobStorage::TSyncState *st = rec->AddSyncState();
                SyncStateFromSyncState(x.Get().PeerSyncState.SyncState, st);
            }
            ctx.Send(ev->Sender, result.release());
        }

        void Handle(NPDisk::TEvCutLog::TPtr &ev, const TActorContext &ctx) {
            ctx.Send(ev->Forward(CommitterId));
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            ActiveActors.KillAndClear(ctx);
            Die(ctx);
        }

        // BlobStorage Group reconfiguration
        void Handle(TEvVGenerationChange::TPtr &ev, const TActorContext &ctx) {
            const TEvVGenerationChange* msg = ev->Get();
            if (msg->NewInfo->GroupGeneration <= GInfo->GroupGeneration) {
                return;
            }
            ui32 localRealm = SyncerContext->VCtx->ShortSelfVDisk.FailRealm;
            bool localRealmReturned = GInfo->IsFailRealmExcluded(localRealm)
                && msg->NewInfo->IsFailRealmRecovering(localRealm);
            for (const auto& [_, proxy] : RecoveredPeers) {
                ctx.Send(proxy, NActors::NewEvent<TEvCancelFullSyncJob>());
            }
            GInfo = msg->NewInfo;
            if (localRealmReturned || msg->RequireMetadataSnapshot) {
                RequestFullSyncWithAvailablePeers();
            }
            JobCtx = TSjCtx::Create(SyncerContext, GInfo);

            // Running jobs finish first; queued peers can start full sync immediately.
            TVector<TVDiskInfoPtr> queued;
            while (!SchedulerQueue.empty()) {
                queued.push_back(SchedulerQueue.top());
                SchedulerQueue.pop();
            }
            const TInstant now = TAppData::TimeProvider->Now();
            const TMonotonic monotonicNow = ctx.Monotonic();
            for (TVDiskInfoPtr peer : queued) {
                if (FullSyncRequested.contains(peer->OrderNumber)) {
                    NSyncer::TPeerSyncState& peerState = (*SyncerData->Neighbors)[GInfo->GetVDiskId(peer->OrderNumber)].Get().PeerSyncState;
                    peerState.SchTime = now;
                    peerState.SchTimeMonotonic = monotonicNow;
                }
                SchedulerQueue.push(peer);
            }
            Schedule(ctx);
        }

        void Handle(TEvents::TEvGone::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ctx);
            ActiveActors.Erase(ev->Sender);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvSyncerJobDone, Handle)
            HFunc(TEvFullSyncTailCommitted, Handle)
            HFunc(TEvSyncerCommitProxyDone, Handle)
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvLocalStatus, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(NPDisk::TEvCutLog, Handle)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvents::TEvGone, Handle)
            HFunc(TEvPrivate::TEvFullSyncGatherTimeout, HandleFullSyncGatherTimeout)
            HFunc(TEvSyncerFullSyncFinished, Handle)
            HFunc(TEvSyncerFullSyncDiskCancelled, Handle)
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup)
        )

        STRICT_STFUNC(NothingToDo,
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvLocalStatus, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(NPDisk::TEvCutLog, Handle)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvents::TEvGone, Handle)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_SCHEDULER;
        }

        TSyncerScheduler(const TIntrusivePtr<TSyncerContext> &sc,
                         const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                         const TIntrusivePtr<TSyncerData> &syncerData,
                         const TActorId &committerId,
                         const TActorId &notifyId,
                         THashMap<ui32, TActorId> recoveredPeers)
            : TActorBootstrapped<TSyncerScheduler>()
            , SyncerContext(sc)
            , GInfo(info)
            , SyncerData(syncerData)
            , SchedulerQueue()
            , ActiveActors()
            , SyncTimeInterval(SyncerContext->Config->SyncTimeInterval)
            , CommitterId(committerId)
            , NotifyId(notifyId)
            , Scheduled(false)
            , RecoveredPeers(std::move(recoveredPeers))
            , JobCtx(TSjCtx::Create(SyncerContext, GInfo))
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // SYNCER ACTOR CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateSyncerSchedulerActor(const TIntrusivePtr<TSyncerContext> &sc,
                                       const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                       const TIntrusivePtr<TSyncerData> &syncerData,
                                       const TActorId &committerId,
                                       const TActorId &notifyId,
                                       THashMap<ui32, TActorId> recoveredPeers) {
        return new TSyncerScheduler(sc, info, syncerData, committerId, notifyId, std::move(recoveredPeers));
    }

} // NKikimr
