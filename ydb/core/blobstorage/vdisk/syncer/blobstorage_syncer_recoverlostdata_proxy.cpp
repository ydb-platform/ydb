#include "blobstorage_syncer_recoverlostdata_proxy.h"
#include "blobstorage_syncer_committer.h"
#include "blobstorage_syncer_data.h"
#include "syncer_job_actor.h"
#include "syncer_job_task.h"

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCER

using namespace NKikimrServices;
using namespace NKikimr::NSync;
using namespace NKikimr::NSyncer;

namespace NKikimr {


    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerRLDWakeup
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerRLDWakeup
        : public TEventLocal<TEvSyncerRLDWakeup, TEvBlobStorage::EvSyncerRLDWakeup>
    {
        // Our task we working on
        std::unique_ptr<TSyncerJobTask> Task;

        TEvSyncerRLDWakeup(std::unique_ptr<TSyncerJobTask> task)
            : Task(std::move(task))
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // TSyncerRLDFullSyncProxyActor
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerRLDFullSyncProxyActor : public TActorBootstrapped<TSyncerRLDFullSyncProxyActor> {
        friend class TActorBootstrapped<TSyncerRLDFullSyncProxyActor>;

        TIntrusivePtr<TSyncerContext> SyncerCtx;
        const TActorId CommitterId;
        const TActorId NotifyId;
        TActorId Job;
        std::unique_ptr<TSyncerJobTask> FinishedTask;
        TActorId Scheduler;
        bool BaselineReady = false;
        bool TailCommitted = false;
        bool Stopping = false;
        const std::shared_ptr<TSjCtx> JobCtx;
        const TVDiskID TargetVDiskId;
        const TActorId TargetActorId;
        const TPeerSyncState Prior;

        void Bootstrap(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRLDFullSyncProxyActor(%s): START", TargetVDiskId.ToString().data()));
            CreateAndRunTask(ctx);
        }

        void CreateAndRunTask(const TActorContext &ctx) {
            // create task
            auto task = std::make_unique<TSyncerJobTask>(
                TSyncerJobTask::EFullRecover,
                TargetVDiskId,
                TargetActorId,
                TActorId(),
                Prior,
                JobCtx);
            // run task
            Job = ctx.Register(CreateSyncerJob(SyncerCtx, std::move(task), ctx.SelfID, CommitterId,
                    EFullSyncPurpose::LostDataRecovery));
            // state func
            Become(&TThis::WaitForSyncStateFunc);
        }

        void Handle(TEvSyncerJobDone::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRLDFullSyncProxyActor(%s): TEvSyncerJobDone; Task# %s", TargetVDiskId.ToString().data(), ev->Get()->Task->ToString().data()));
            Y_ABORT_UNLESS(ev->Sender == Job);
            Job = {};
            auto task = std::move(ev->Get()->Task);
            const bool good = TPeerSyncState::Good(task->GetCurrent().LastSyncStatus);
            if (Scheduler) {
                ctx.Send(Scheduler, NActors::NewEvent<TEvSyncerJobDone>(std::move(task)));
                Die(ctx);
            } else if (Stopping) {
                FinishStopped(ctx);
            } else if (TailCommitted) {
                // A disconnected tail can finish before the scheduler takes ownership.
                FinishedTask = std::move(task);
            } else if (BaselineReady) {
                FinishStopped(ctx);
            } else if (!good) {
                RerunTaskAfterTimeout(ctx);
            } else {
                // A serial peer has no speculative tail. Its complete baseline can join the quorum.
                FinishedTask = std::move(task);
                ReportBaseline(ctx);
            }
        }

        void Handle(TEvFullSyncTailCommitted::TPtr& ev, const TActorContext& ctx) {
            TailCommitted = true;
            ctx.Send(NotifyId, NActors::NewEvent<TEvSyncerFullSyncedWithPeer>(TargetVDiskId, ev->Get()->State, SelfId()));
        }

        void Handle(TEvAdoptFullSyncTail::TPtr& ev, const TActorContext& ctx) {
            Y_ABORT_UNLESS(TailCommitted && !Stopping && !Scheduler);
            Scheduler = ev->Sender;
            if (Job) {
                ctx.Send(Job, NActors::NewEvent<TEvAdoptFullSyncTail>());
            } else {
                ctx.Send(Scheduler, NActors::NewEvent<TEvSyncerJobDone>(std::move(FinishedTask)));
                Die(ctx);
            }
        }

        void ReportBaseline(const TActorContext& ctx) {
            BaselineReady = true;
            ctx.Send(NotifyId, NActors::NewEvent<TEvFullSyncBaselineReady>());
        }

        void Handle(TEvFullSyncBaselineReady::TPtr& ev, const TActorContext& ctx) {
            if (!Stopping && ev->Sender == Job) {
                ReportBaseline(ctx);
            }
        }

        void Handle(TEvDrainFullSyncTail::TPtr&, const TActorContext& ctx) {
            if (Stopping) {
                return;
            }
            if (FinishedTask) {
                Commit(ctx);
            } else {
                Y_ABORT_UNLESS(Job && BaselineReady);
                ctx.Send(Job, NActors::NewEvent<TEvDrainFullSyncTail>());
            }
        }

        STRICT_STFUNC(WaitForSyncStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvCancelFullSyncJob, Handle)
            HFunc(TEvSyncerJobDone, Handle)
            HFunc(TEvFullSyncBaselineReady, Handle)
            HFunc(TEvDrainFullSyncTail, Handle)
            HFunc(TEvFullSyncTailCommitted, Handle)
            HFunc(TEvAdoptFullSyncTail, Handle)
        )

        ////////////////////////////////////////////////////////////////////////
        // WAIT FOR TIMEOUT
        ////////////////////////////////////////////////////////////////////////
        void RerunTaskAfterTimeout(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRLDFullSyncProxyActor(%s): RerunTaskAfterTimeout", TargetVDiskId.ToString().data()));
            auto timeout = SyncerCtx->Config->SyncerRLDRetryTimeout;
            ctx.Schedule(timeout, NActors::NewEvent<TEvSyncerRLDWakeup>(nullptr));
            // state func
            Become(&TThis::WaitForTimeoutStateFunc);
        }

        void Handle(TEvSyncerRLDWakeup::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            CreateAndRunTask(ctx);
        }

        STRICT_STFUNC(WaitForTimeoutStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvCancelFullSyncJob, Handle)
            HFunc(TEvSyncerRLDWakeup, Handle)
            IgnoreFunc(TEvSyncerJobDone)
        )

        ////////////////////////////////////////////////////////////////////////
        // COMMIT
        ////////////////////////////////////////////////////////////////////////
        void Commit(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRLDFullSyncProxyActor(%s): Commit", TargetVDiskId.ToString().data()));
            auto msg = TEvSyncerCommit::Remote(TargetVDiskId, FinishedTask->GetCurrent());
            ctx.Send(CommitterId, msg.release());
            Become(&TThis::WaitForCommitStateFunc);
        }

        void Handle(TEvSyncerCommitDone::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            YDB_LOG_DEBUG_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerRLDFullSyncProxyActor(%s): FINISH", TargetVDiskId.ToString().data()));
            ctx.Send(NotifyId, NActors::NewEvent<TEvSyncerFullSyncedWithPeer>(TargetVDiskId, FinishedTask->GetCurrent()));
            Die(ctx);
        }

        STRICT_STFUNC(WaitForCommitStateFunc,
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            IgnoreFunc(TEvCancelFullSyncJob)
            HFunc(TEvSyncerCommitDone, Handle)
        )

        ////////////////////////////////////////////////////////////////////////
        // HandlePoison
        ////////////////////////////////////////////////////////////////////////
        void FinishStopped(const TActorContext& ctx) {
            ctx.Send(NotifyId, NActors::NewEvent<TEvents::TEvGone>());
            Die(ctx);
        }

        void Handle(TEvCancelFullSyncJob::TPtr&, const TActorContext& ctx) {
            if (!Stopping) {
                Stopping = true;
                if (Job) {
                    ctx.Send(Job, NActors::NewEvent<TEvCancelFullSyncJob>());
                } else {
                    FinishStopped(ctx);
                }
            }
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr&, const TActorContext& ctx) {
            if (Job) {
                ctx.Send(Job, new TEvents::TEvPoisonPill);
            }
            Die(ctx);
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_RECOVER_LOST_DATA;
        }

        TSyncerRLDFullSyncProxyActor(const TIntrusivePtr<TSyncerContext> &sc,
                                     const TActorId &committerId,
                                     const TActorId &notifyId,
                                     const std::shared_ptr<TSjCtx> &jobCtx,
                                     const TVDiskID &targetVDiskId,
                                     const TActorId &targetActorId,
                                     const TPeerSyncState& prior)
            : TActorBootstrapped<TSyncerRLDFullSyncProxyActor>()
            , SyncerCtx(sc)
            , CommitterId(committerId)
            , NotifyId(notifyId)
            , JobCtx(jobCtx)
            , TargetVDiskId(targetVDiskId)
            , TargetActorId(targetActorId)
            , Prior(prior)
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // TSyncerRLDFullSyncProxyActor CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateProxyForFullSyncWithPeer(const TIntrusivePtr<TSyncerContext> &sc,
                                           const TActorId &committerId,
                                           const TActorId &notifyId,
                                           const std::shared_ptr<TSjCtx> &jobCtx,
                                           const TVDiskID &targetVDiskId,
                                           const TActorId &targetActorId,
                                           const TPeerSyncState& prior) {
        return new TSyncerRLDFullSyncProxyActor(sc, committerId, notifyId,
                                                jobCtx, targetVDiskId, targetActorId, prior);
    }

} // NKikimr
