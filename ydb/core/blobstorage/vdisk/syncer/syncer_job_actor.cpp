#include "syncer_job_actor.h"
#include "syncer_job_task.h"
#include "syncer_context.h"
#include "blobstorage_syncer_broker.h"
#include "blobstorage_syncer_localwriter.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_anubisrunner.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/core/base/interconnect_channels.h>
#include <ydb/library/actors/core/interconnect.h>
#include <library/cpp/random_provider/random_provider.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCER

using namespace NKikimrServices;
using namespace NKikimr::NSyncer;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerJob
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerJob : public TActorBootstrapped<TSyncerJob> {
    protected:
        // from protobuf
        using ESyncStatus = NKikimrVDiskData::TSyncerVDiskEntry::ESyncStatus;
        using TSyncStatusVal = NKikimrVDiskData::TSyncerVDiskEntry;
        using TBase = TActorBootstrapped<TSyncerJob>;

        TIntrusivePtr<TSyncerContext> SyncerCtx;
        std::unique_ptr<TSyncerJobTask> Task;
        const ui32 NodeId;
        const TActorId NotifyId;
        const ui64 JobId;       // just unique job id for log readability

        TSjOutcome PostponedOutcome;
        bool SyncTokenRequested = false;

        ui64 FullSyncAttempt = 0;
        std::optional<NKikimrBlobStorage::TEvVSyncFull> OpeningRequest;
        TActorId FullSyncHandler;
        TActorId FullSyncTransport;

        friend class TActorBootstrapped<TSyncerJob>;

        // handle outcome
        void Handle(TSjOutcome &&outcome, const TActorContext &ctx) {
            if (outcome.EnterFullRecovery) {
                CloseSession();
                PostponedOutcome = std::move(outcome);
                PostponedOutcome.EnterFullRecovery = false;
                ctx.Send(MakeBlobStorageSyncBrokerID(), new TEvQuerySyncToken(SyncerCtx->VCtx->VDiskActorId),
                    IEventHandle::FlagTrackDelivery);
                SyncTokenRequested = true;
                Become(&TThis::WaitForSyncBrokerFunc);
                return;
            }

            if (outcome.Ev) {
                SendOutcomeMsg(std::move(outcome.Ev), outcome.To);
            }

            if (outcome.ActorActivity) {
                if (outcome.RunInBatchPool) {
                    RunInBatchPool(ctx, outcome.ActorActivity.release());
                } else {
                    ctx.Register(outcome.ActorActivity.release());
                }
            }

            if (outcome.Die) {
                // if full sync, notify AnubisRunner about it
#ifndef USE_MERGE_FULL_SYNC_SCHEME
                if (Task->IsFullRecoveryTask()) {
                    TVDiskIdShort vd = Task->VDiskId;
                    ctx.Send(SyncerCtx->AnubisRunnerId, new TEvFullSyncedWith(vd));
                }
#endif
                ctx.Send(NotifyId, new TEvSyncerJobDone(std::move(Task)));
                Die(ctx);
            }
        }

        void SendRequest(const TActorId& to, std::unique_ptr<IEventBase> request, ui32 flags,
                const TActorId& transport) {
            if (request->Type() == TEvBlobStorage::EvVSyncFull) {
                SyncerCtx->MonGroup.SyncerVSyncFullBytesSent() += request->CalculateSerializedSizeCached();
                ++SyncerCtx->MonGroup.SyncerVSyncFullMessagesSent();
            }
            auto handle = std::make_unique<IEventHandle>(to, SelfId(), request.release(),
                    IEventHandle::MakeFlags(TInterconnectChannels::IC_BLOBSTORAGE_SYNCER, flags));
            if (transport) {
                handle->Rewrite(TEvInterconnect::EvForward, transport);
            }
            Send(handle.release());
        }

        void SendSessionControl(NKikimrBlobStorage::EFullSyncSessionAction action, ui32 flags) {
            auto msg = std::make_unique<TEvBlobStorage::TEvVSyncFull>();
            msg->Record = *OpeningRequest;
            msg->Record.SetSessionAction(action);
            SendRequest(FullSyncHandler, std::move(msg), flags, FullSyncTransport);
        }

        void CloseSession() {
            if (FullSyncHandler) {
                SendSessionControl(NKikimrBlobStorage::FullSyncClose, 0);
                FullSyncHandler = {};
                FullSyncTransport = {};
            }
            OpeningRequest.reset();
        }

        void SendOutcomeMsg(std::unique_ptr<IEventBase> ev, const TActorId& to) {
            Y_VERIFY_S(ev && to != TActorId(), SyncerCtx->VCtx->VDiskLogPrefix);
            ui32 flags = IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession;
            TActorId transport;
            if (ev->Type() == TEvBlobStorage::EvVSyncFull) {
                auto* request = static_cast<TEvBlobStorage::TEvVSyncFull*>(ev.get());
                if (request->IsInitial()) {
                    request->Record.SetSessionAttempt(++FullSyncAttempt);
                    request->Record.SetSessionAction(NKikimrBlobStorage::FullSyncOpen);
                    OpeningRequest = request->Record;
                } else if (FullSyncHandler) {
                    request->Record.SetSessionAttempt(FullSyncAttempt);
                    flags = IEventHandle::FlagTrackDelivery;
                    transport = FullSyncTransport;
                }
            }

            SendRequest(to, std::move(ev), flags, transport);
        }

        void ProcessPostponedOutcome(const TActorContext &ctx) {
            Handle(std::move(PostponedOutcome), ctx);
            Become(&TThis::StateFunc);
        }

        // overridden Die (unsubsribe from Message/Session tracking)
        void Die(const TActorContext &ctx) override {
            CloseSession();
            if (SyncTokenRequested) {
                ctx.Send(MakeBlobStorageSyncBrokerID(), new TEvReleaseSyncToken(SyncerCtx->VCtx->VDiskActorId));
            }
            // unsubscribe on session when die
            ctx.Send(TActivationContext::InterconnectProxy(NodeId),
                     new TEvents::TEvUnsubscribe);
            TBase::Die(ctx);
        }

        void Handle(TEvSyncToken::TPtr& /*ev*/, const TActorContext& ctx) {
            ProcessPostponedOutcome(ctx);
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Handle(TEvNodeDisconnected): msg# %s", ev->Get()->ToString().data()));

            TSjOutcome outcome = Task->Terminate(TSyncStatusVal::DroppedConnection);
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvents::TEvUndelivered::TPtr &ev, const TActorContext &ctx) {
            // no sync broker service
            if (ev->Get()->SourceType == TEvQuerySyncToken::EventType) {
                ProcessPostponedOutcome(ctx);
                return;
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Handle(TEvUndelivered): msg# %s", ev->Get()->ToString().data()));

            TSjOutcome outcome = Task->Terminate(TSyncStatusVal::DroppedConnection);
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvBlobStorage::TEvVSyncFullResult::TPtr &ev, const TActorContext &ctx) {
            SyncerCtx->MonGroup.SyncerVSyncFullBytesReceived() += ev->Get()->GetCachedByteSize();
            const auto& record = ev->Get()->Record;
            if (record.HasSessionOffer()) {
                if (OpeningRequest && !FullSyncHandler && record.GetSessionOffer() == FullSyncAttempt &&
                        ev->Sender.NodeId() == NodeId && VDiskIDFromVDiskID(record.GetVDiskID()) == Task->VDiskId) {
                    // Record the close destination before sending the accept that pins the Hull snapshot.
                    FullSyncHandler = ev->Sender;
                    FullSyncTransport = ev->InterconnectSession;
                    SendSessionControl(NKikimrBlobStorage::FullSyncAccept, IEventHandle::FlagTrackDelivery);
                }
                return;
            }
            if (!FullSyncHandler) {
                OpeningRequest.reset();
            }
            TSjOutcome outcome = Task->Handle(ev, SelfId());
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvBlobStorage::TEvVSyncResult::TPtr &ev, const TActorContext &ctx) {
            TSjOutcome outcome = Task->Handle(ev, SelfId());
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvLocalSyncDataResult::TPtr &ev, const TActorContext &ctx) {
            TSjOutcome outcome = Task->Handle(ev);
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvFullSyncFinished::TPtr &ev, const TActorContext &ctx) {
            TSjOutcome outcome = Task->Handle(ev);
            Handle(std::move(outcome), ctx);
        }

        void HandleWakeup(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob: job timed out"));

            TSjOutcome outcome = Task->Terminate(TSyncStatusVal::Timeout);
            Handle(std::move(outcome), ctx);
        }

        void Bootstrap(const TActorContext &ctx) {
            // don't run sync job for too long
            if (const auto timeout = SyncerCtx->Config->SyncJobTimeout; timeout != TDuration::Max()) {
                ctx.Schedule(timeout, new TEvents::TEvWakeup());
            }

            // initiate requests
            TSjOutcome outcome = Task->NextRequest();
            Y_VERIFY_S(!outcome.Die && outcome.Ev, SyncerCtx->VCtx->VDiskLogPrefix); // can't die in this case and must have event
            Handle(std::move(outcome), ctx);

            if (!PostponedOutcome.Ev) {
                Become(&TThis::StateFunc);
            }
        }

        // use it for debug purposes
        void HeavyDump(const TActorContext &ctx, const TString &data) const {
            // record handlers
            auto blobHandler = [&] (const NSyncLog::TLogoBlobRec *rec) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Sync: JobId# %" PRIu64 " FullRecover# %u" " id# %s ignress# %s", JobId, unsigned(Task->IsFullRecoveryTask()), rec->LogoBlobID().ToString().data(), rec->Ingress.ToString(SyncerCtx->VCtx->Top.get(), SyncerCtx->VCtx->ShortSelfVDisk, rec->LogoBlobID()).data()));
            };
            auto blockHandler = [&] (const NSyncLog::TBlockRec *rec) {
                YDB_LOG_ERROR_CTX(ctx, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Sync: JobId# %" PRIu64 " FullRecover# %u rec# %s", JobId, unsigned(Task->IsFullRecoveryTask()), rec->ToString().data()));
            };
            auto barrierHandler = [&] (const NSyncLog::TBarrierRec *rec) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Sync: JobId# %" PRIu64 " FullRecover# %u rec# %s", JobId, unsigned(Task->IsFullRecoveryTask()), rec->ToString().data()));
            };
            auto blockHandlerV2 = [&](const NSyncLog::TBlockRecV2 *rec) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Sync: JobId# %" PRIu64 " FullRecover# %u rec# %s", JobId, unsigned(Task->IsFullRecoveryTask()), rec->ToString().data()));
            };

            NSyncLog::TFragmentReader fragment(data);
            fragment.ForEach(blobHandler, blockHandler, barrierHandler, blockHandlerV2);
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNCER_JOB;
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvBlobStorage::TEvVSyncFullResult, Handle)
            HFunc(TEvBlobStorage::TEvVSyncResult, Handle)
            HFunc(TEvLocalSyncDataResult, Handle)
            HFunc(TEvFullSyncFinished, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup)
            HFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
            IgnoreFunc(TEvInterconnect::TEvNodeConnected)
            HFunc(TEvents::TEvUndelivered, Handle)
            IgnoreFunc(TEvBlobStorage::TEvVWindowChange) // ignore TEvVWindowChange
        )

        STRICT_STFUNC(WaitForSyncBrokerFunc,
            IgnoreFunc(TEvBlobStorage::TEvVSyncFullResult)
            IgnoreFunc(TEvBlobStorage::TEvVSyncResult)
            IgnoreFunc(TEvLocalSyncDataResult)
            IgnoreFunc(TEvFullSyncFinished)
            HFunc(TEvSyncToken, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup)
            HFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
            IgnoreFunc(TEvInterconnect::TEvNodeConnected)
            HFunc(TEvents::TEvUndelivered, Handle)
            IgnoreFunc(TEvBlobStorage::TEvVWindowChange) // ignore TEvVWindowChange
        )

    public:
        TSyncerJob(const TIntrusivePtr<TSyncerContext> &sc,
                   std::unique_ptr<TSyncerJobTask> task,
                   const TActorId &notifyId)
            : TActorBootstrapped<TSyncerJob>()
            , SyncerCtx(sc)
            , Task(std::move(task))
            , NodeId(Task->ServiceId.NodeId())
            , NotifyId(notifyId)
            , JobId(TAppData::RandomProvider->GenRand64())
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerJob CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateSyncerJob(const TIntrusivePtr<TSyncerContext> &sc,
                            std::unique_ptr<TSyncerJobTask> task,
                            const TActorId &notifyId) {
        return new TSyncerJob(sc, std::move(task), notifyId);
    }

} // NKikimr
