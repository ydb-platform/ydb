#include "syncer_job_actor.h"
#include "syncer_job_task.h"
#include "syncer_tail_spool.h"
#include "blobstorage_syncer_committer.h"
#include "syncer_context.h"
#include "blobstorage_syncer_broker.h"
#include "blobstorage_syncer_localwriter.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_anubisrunner.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogmsgreader.h>
#include <ydb/core/base/appdata.h>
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

        const TActorId CommitterId;
        const EFullSyncPurpose Purpose;
        const bool LostDataRecovery; // the peer has to change its RecoveryEpoch before supplying a baseline
        bool QuorumCancelled = false;
        bool ReadAfterNegotiated = false;
        enum class ETailPhase { Copy, WaitQuorum, Replay, Commit, WaitScheduler, Handoff };
        enum class ETailReader { Idle, Reading, Appending, Waiting };
        enum class ETailApply { Idle, Reading, Writing };
        struct TTail {
            TActorId Spool;
            TSyncState Baseline;
            TSyncState Staged;
            TSyncState Applied;
            TSyncState Cutover;
            TSyncState FragmentEnd;
            ETailPhase Phase = ETailPhase::Copy;
            ETailReader Reader = ETailReader::Idle;
            ETailApply Apply = ETailApply::Idle;
            bool AtEnd = false;
        };
        std::optional<TTail> Tail;
        std::optional<ESyncStatus> Stopping;

        friend class TActorBootstrapped<TSyncerJob>;

        // handle outcome
        void Handle(TSjOutcome &&outcome, const TActorContext &ctx) {
            if (outcome.EnterFullRecovery) {
                CloseSession();
                DropTail();
                PostponedOutcome = std::move(outcome);
                PostponedOutcome.EnterFullRecovery = false;
                RequestSyncToken(ctx);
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
                if (Tail && Tail->Phase == ETailPhase::Copy && !Stopping &&
                        Task->GetCurrent().LastSyncStatus == TSyncStatusVal::SyncDone) {
                    BaselineReady(ctx);
                    return;
                }
                // if full sync, notify AnubisRunner about it
#ifndef USE_MERGE_FULL_SYNC_SCHEME
                if (Task->IsFullRecoveryTask() && !QuorumCancelled) {
                    TVDiskIdShort vd = Task->VDiskId;
                    ctx.Send(SyncerCtx->AnubisRunnerId, NActors::NewEvent<TEvFullSyncedWith>(vd));
                }
#endif
                ctx.Send(NotifyId, NActors::NewEvent<TEvSyncerJobDone>(std::move(Task)));
                Die(ctx);
            }
        }

        void SendRequest(const TActorId& to, std::unique_ptr<IEventBase> request, ui32 flags,
                const TActorId& transport, ui64 cookie = 0) {
            if (request->Type() == TEvBlobStorage::EvVSyncFull) {
                SyncerCtx->MonGroup.SyncerVSyncFullBytesSent() += request->CalculateSerializedSizeCached();
                ++SyncerCtx->MonGroup.SyncerVSyncFullMessagesSent();
            }
            auto handle = IEventHandle::MakeUnique(to, SelfId(), request.release(),
                    IEventHandle::MakeFlags(TInterconnectChannels::IC_BLOBSTORAGE_SYNCER, flags), cookie);
            if (transport) {
                handle->Rewrite(TEvInterconnect::EvForward, transport);
            }
            Send(handle.release());
        }

        void SendSessionControl(NKikimrBlobStorage::EFullSyncSessionAction action, ui32 flags) {
            auto msg = std::make_unique<TEvBlobStorage::TEvVSyncFull>();
            msg->Record = *OpeningRequest;
            if (action == NKikimrBlobStorage::FullSyncAccept && !ReadAfterNegotiated) {
                msg->Record.ClearSupportsReadAfter();
            }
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
            ReadAfterNegotiated = false;
        }

        void DropTail() {
            if (Tail) {
                Send(Tail->Spool, new TEvents::TEvPoisonPill);
                Tail.reset();
            }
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
                    request->Record.SetLostDataRecovery(LostDataRecovery);
                    if (CommitterId && AppData()->FeatureFlags.GetEnableVDiskFullSyncReadAfter()) {
                        request->Record.SetSupportsReadAfter(true);
                    }
                    OpeningRequest = request->Record;
                } else if (FullSyncHandler) {
                    request->Record.SetSessionAttempt(FullSyncAttempt);
                    flags = IEventHandle::FlagTrackDelivery;
                    transport = FullSyncTransport;
                }
            }

            SendRequest(to, std::move(ev), flags, transport);
        }

        void RequestSyncToken(const TActorContext& ctx) {
            SyncTokenRequested = true;
            ctx.Send(MakeBlobStorageSyncBrokerID(), NActors::NewEvent<TEvQuerySyncToken>(SyncerCtx->VCtx->VDiskActorId),
                    IEventHandle::FlagTrackDelivery);
        }

        void SyncTokenGranted(const TActorContext& ctx) {
            if (Tail) {
                Y_ABORT_UNLESS(Tail->Phase == ETailPhase::WaitQuorum);
                Tail->Phase = ETailPhase::Replay;
                AdvanceTail(ctx);
            } else {
                Handle(std::move(PostponedOutcome), ctx);
                Become(&TThis::StateFunc);
            }
        }

        void ReleaseSyncToken(const TActorContext& ctx) {
            if (SyncTokenRequested) {
                SyncTokenRequested = false;
                ctx.Send(MakeBlobStorageSyncBrokerID(), NActors::NewEvent<TEvReleaseSyncToken>(SyncerCtx->VCtx->VDiskActorId));
            }
        }

        // overridden Die (unsubsribe from Message/Session tracking)
        void Die(const TActorContext &ctx) override {
            CloseSession();
            DropTail();
            ReleaseSyncToken(ctx);
            // unsubscribe on session when die
            ctx.Send(TActivationContext::InterconnectProxy(NodeId),
                     NActors::NewEvent<TEvents::TEvUnsubscribe>());
            TBase::Die(ctx);
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Handle(TEvNodeDisconnected): msg# %s", ev->Get()->ToString().data()));

            Stop(TSyncStatusVal::DroppedConnection, ctx);
        }

        void Handle(TEvents::TEvUndelivered::TPtr &ev, const TActorContext &ctx) {
            if (Stopping || (ev->Cookie && ev->Cookie != FullSyncAttempt)) {
                return;
            }
            // no sync broker service
            if (ev->Get()->SourceType == TEvQuerySyncToken::EventType) {
                SyncTokenGranted(ctx);
                return;
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob::Handle(TEvUndelivered): msg# %s", ev->Get()->ToString().data()));

            Stop(TSyncStatusVal::DroppedConnection, ctx);
        }

        void Handle(TEvBlobStorage::TEvVSyncFullResult::TPtr &ev, const TActorContext &ctx) {
            SyncerCtx->MonGroup.SyncerVSyncFullBytesReceived() += ev->Get()->GetCachedByteSize();
            if (Stopping) {
                return;
            }
            const auto& record = ev->Get()->Record;
            if (record.HasSessionReady() || record.HasLogChanged()) {
                const ui64 attempt = record.HasSessionReady() ? record.GetSessionReady() : record.GetLogChanged();
                if (attempt != FullSyncAttempt || !ReadAfterNegotiated || ev->Sender != FullSyncHandler ||
                        ev->InterconnectSession != FullSyncTransport) {
                    return;
                }
                if (record.GetStatus() != NKikimrProto::OK || !record.HasSyncState() ||
                        VDiskIDFromVDiskID(record.GetVDiskID()) != Task->VDiskId) {
                    return Stop(TSyncStatusVal::Error, ctx);
                }
                const TSyncState cursor = SyncStateFromSyncState(record.GetSyncState());
                if (record.HasSessionReady()) {
                    StartTail(cursor, ctx);
                } else if (Tail && Tail->Reader == ETailReader::Waiting && Tail->Staged == cursor) {
                    Tail->Reader = ETailReader::Idle;
                    AdvanceTail(ctx);
                }
                return;
            }
            if (record.HasSessionOffer()) {
                if (OpeningRequest && !FullSyncHandler && record.GetSessionOffer() == FullSyncAttempt &&
                        ev->Sender.NodeId() == NodeId && VDiskIDFromVDiskID(record.GetVDiskID()) == Task->VDiskId) {
                    // Record the close destination before sending the accept that pins the Hull snapshot.
                    ReadAfterNegotiated = OpeningRequest->GetSupportsReadAfter() && record.GetSupportsReadAfter();
                    FullSyncHandler = ev->Sender;
                    FullSyncTransport = ev->InterconnectSession;
                    SendSessionControl(NKikimrBlobStorage::FullSyncAccept, IEventHandle::FlagTrackDelivery);
                }
                return;
            }
            if (!FullSyncHandler) {
                OpeningRequest.reset();
            }
            if (ReadAfterNegotiated && record.GetStatus() == NKikimrProto::OK &&
                    !StartTail(SyncStateFromSyncState(record.GetSyncState()), ctx)) {
                return;
            }
            TSjOutcome outcome = Task->Handle(ev, SelfId());
            Handle(std::move(outcome), ctx);
        }

        void ReportGenerationSync(const NKikimrBlobStorage::TEvVSyncResult& reply, const TSyncState& applied,
                const TActorContext& ctx) {
            if (AppData(ctx)->FeatureFlags.GetEnableVDiskGroupConfigPersistence() && Task->MarkGenerationSynced(reply, applied)) {
                const bool hasSnapshot = Task->GetCurrent().HasSnapshot(Task->VDiskId.GroupGeneration, applied.Guid);
                ctx.Send(SyncerCtx->SkeletonId, NActors::NewEvent<TEvPeerSyncedForGeneration>(
                    Task->VDiskId, hasSnapshot, reply.HasGenerationStartLsn()));
            }
        }

        void Handle(TEvBlobStorage::TEvVSyncResult::TPtr &ev, const TActorContext &ctx) {
            if (Stopping) {
                return;
            }
            if (ev->Cookie) {
                if (Tail && ev->Cookie == FullSyncAttempt) {
                    HandleTailResult(ev, ctx);
                }
                return;
            }
            // Only the request cursor has landed locally. This reply may still have data to apply.
            if (!Task->IsFullRecoveryTask()) {
                ReportGenerationSync(ev->Get()->Record, Task->GetCurrent().SyncState, ctx);
            }
            TSjOutcome outcome = Task->Handle(ev, SelfId());
            Handle(std::move(outcome), ctx);
        }

        void Handle(TEvLocalSyncDataResult::TPtr &ev, const TActorContext &ctx) {
            if (Tail && Tail->Apply == ETailApply::Writing) {
                Tail->Apply = ETailApply::Idle;
                if (ev->Get()->Status == NKikimrProto::OK) {
                    Tail->Applied = Tail->FragmentEnd;
                } else if (!Stopping) {
                    return Stop(TSyncStatusVal::OutOfSpace, ctx);
                }
                return AdvanceTail(ctx);
            }
            TSjOutcome outcome = Task->Handle(ev);
            Handle(std::move(outcome), ctx);
        }

        void ReadTail() {
            const auto source = VDiskIDFromVDiskID(OpeningRequest->GetSourceVDiskID());
            auto request = std::make_unique<TEvBlobStorage::TEvVSync>(
                    Task->GetCheckpoint(), source, Task->VDiskId);
            if (Task->HasCommittedBaseline()) {
                request->Record.SetConfirmSyncState(true);
            }
            SyncStateFromSyncState(Tail->Staged, request->Record.MutableReadAfter());
            Tail->Reader = ETailReader::Reading;
            SyncerCtx->MonGroup.SyncerVSyncBytesSent() += request->GetCachedByteSize();
            ++SyncerCtx->MonGroup.SyncerVSyncMessagesSent();
            SendRequest(Task->ServiceId, std::move(request), IEventHandle::FlagTrackDelivery, FullSyncTransport,
                    FullSyncAttempt);
        }

        bool StartTail(const TSyncState& baseline, const TActorContext& ctx) {
            if (Tail) {
                if (Tail->Baseline != baseline) {
                    Stop(TSyncStatusVal::ProtocolError, ctx);
                    return false;
                }
            } else {
                const auto spool = Register(CreateSyncerTailSpool(SyncerCtx->PDiskCtx, SelfId()));
                Tail.emplace(TTail{spool, baseline, baseline, baseline, {}, {}});
                AdvanceTail(ctx);
            }
            return true;
        }

        void HandleTailResult(TEvBlobStorage::TEvVSyncResult::TPtr& ev, const TActorContext& ctx) {
            auto& record = ev->Get()->Record;
            SyncerCtx->MonGroup.SyncerVSyncBytesReceived() += ev->Get()->GetCachedByteSize();
            if (record.GetStatus() != NKikimrProto::OK && record.GetStatus() != NKikimrProto::ALREADY) {
                return Stop(TSyncStatusVal::Error, ctx);
            }
            const auto end = SyncStateFromSyncState(record.GetNewSyncState());
            const bool atEnd = record.GetFinished() || record.GetStatus() == NKikimrProto::ALREADY;
            const bool validData = record.GetData().empty() ||
                    (end != Tail->Staged && Task->CheckFragmentFormat(record.GetData()));
            if (Tail->Reader != ETailReader::Reading || !record.HasReadAfter() ||
                    VDiskIDFromVDiskID(record.GetVDiskID()) != Task->VDiskId ||
                    SyncStateFromSyncState(record.GetReadAfter()) != Tail->Staged ||
                    end.Guid != Tail->Baseline.Guid || end.SyncedLsn < Tail->Staged.SyncedLsn || !validData ||
                    (end == Tail->Staged && !atEnd)) {
                return Stop(TSyncStatusVal::ProtocolError, ctx);
            }
            Task->HandleStatusFlags(record);
            if (Task->HasCommittedBaseline()) {
                ReportGenerationSync(record, Task->GetCheckpoint(), ctx);
            }
            Tail->AtEnd = atEnd;
            if (end != Tail->Staged) {
                Tail->Reader = ETailReader::Appending;
                Send(Tail->Spool, NActors::NewEvent<TEvTailAppend>(end, std::move(*record.MutableData())));
            } else {
                ContinueTailRead(ctx);
            }
        }

        void Handle(TEvTailAppended::TPtr& ev, const TActorContext& ctx) {
            if (Tail && ev->Sender == Tail->Spool && !Stopping) {
                Tail->Staged = ev->Get()->End;
                ContinueTailRead(ctx);
            }
        }

        void ContinueTailRead(const TActorContext& ctx) {
            if (Tail->AtEnd) {
                Tail->Reader = ETailReader::Waiting;
                auto request = std::make_unique<TEvBlobStorage::TEvVSyncFull>();
                request->Record = *OpeningRequest;
                request->Record.SetSessionAction(NKikimrBlobStorage::FullSyncWaitForLog);
                SyncStateFromSyncState(Tail->Staged, request->Record.MutableSyncState());
                SendRequest(FullSyncHandler, std::move(request), IEventHandle::FlagTrackDelivery,
                        FullSyncTransport, FullSyncAttempt);
            } else {
                Tail->Reader = ETailReader::Idle;
            }
            AdvanceTail(ctx);
        }

        void BaselineReady(const TActorContext& ctx) {
            // Freeze a finite replay prefix even when the provider keeps appending.
            Tail->Cutover = Tail->Staged;
            if (Purpose == EFullSyncPurpose::LostDataRecovery) {
                ReleaseSyncToken(ctx);
                Tail->Phase = ETailPhase::WaitQuorum;
                ctx.Send(NotifyId, NActors::NewEvent<TEvFullSyncBaselineReady>());
                return;
            }
            Tail->Phase = ETailPhase::Replay;
            AdvanceTail(ctx);
        }

        void Handle(TEvDrainFullSyncTail::TPtr&, const TActorContext& ctx) {
            if (Tail && Tail->Phase == ETailPhase::WaitQuorum && !SyncTokenRequested && !Stopping) {
                RequestSyncToken(ctx);
            }
        }

        void Handle(TEvAdoptFullSyncTail::TPtr&, const TActorContext& ctx) {
            if (Tail && Tail->Phase == ETailPhase::WaitScheduler && !Stopping) {
                Tail->Phase = ETailPhase::Handoff;
                AdvanceTail(ctx);
            }
        }

        void Handle(TEvCancelFullSyncJob::TPtr&, const TActorContext& ctx) {
            QuorumCancelled = true;
            Stop(TSyncStatusVal::Error, ctx);
        }

        bool CanReadTail() const {
            if (Purpose != EFullSyncPurpose::LostDataRecovery || Tail->Phase == ETailPhase::Copy) {
                return true;
            }
            // Replay the finite prefix before requesting data that may have aged out during the quorum wait.
            // While waiting for the scheduler, keep at most one unread fragment beyond the checkpoint.
            return Task->HasCommittedBaseline() &&
                    (Tail->Phase != ETailPhase::WaitScheduler || Tail->Staged == Task->GetCheckpoint());
        }

        void AdvanceTail(const TActorContext& ctx) {
            if (Stopping) {
                return FinishStoppedTail(ctx);
            }
            if (Tail->Reader == ETailReader::Idle && CanReadTail()) {
                ReadTail();
            }
            if (Tail->Apply != ETailApply::Idle ||
                    (Tail->Phase != ETailPhase::Replay && Tail->Phase != ETailPhase::Handoff)) {
                return;
            }
            if (Tail->Phase == ETailPhase::Handoff) {
                if (Tail->Applied == Tail->Staged && Tail->Reader == ETailReader::Waiting) {
                    return FinishTail(TSyncStatusVal::SyncDone, ctx);
                }
                // Commit a finite batch of the staged suffix while the reader continues filling the spool.
                if (Tail->Applied == Task->GetCheckpoint()) {
                    Tail->Cutover = Tail->Staged;
                }
            }
            if (Tail->Applied == Tail->Cutover &&
                    (Tail->Phase == ETailPhase::Replay || Tail->Applied != Task->GetCheckpoint())) {
                Tail->Phase = ETailPhase::Commit;
                auto state = Task->GetCurrent();
                state.SyncState = Tail->Cutover;
                Send(CommitterId, TEvSyncerCommit::Remote(Task->VDiskId, state).release());
            } else if (Tail->Applied != Tail->Staged) {
                Tail->Apply = ETailApply::Reading;
                Send(Tail->Spool, NActors::NewEvent<TEvTailRead>());
            }
        }

        void Handle(TEvTailFragment::TPtr& ev, const TActorContext& ctx) {
            if (!Tail || ev->Sender != Tail->Spool || Stopping) {
                return;
            }
            auto& fragment = *ev->Get();
            Tail->FragmentEnd = fragment.End;
            if (fragment.Data.empty()) {
                Tail->Applied = fragment.End;
                Tail->Apply = ETailApply::Idle;
                return AdvanceTail(ctx);
            }
            Tail->Apply = ETailApply::Writing;
            // Publish individual incremental cursors only after the cutover entry point is durable.
            const bool incremental = Tail->Phase == ETailPhase::Handoff;
            // An earlier rejected chunk must stop replay before a later barrier can reach Hull.
            Handle(Task->WriteLocalData(Task->VDiskId, std::move(fragment.Data),
                    incremental ? Tail->Applied : Task->GetCheckpoint(),
                    incremental ? fragment.End : Task->GetCheckpoint(), SelfId(), /*maxChunksInFlight=*/1), ctx);
        }

        void Handle(TEvSyncerCommitDone::TPtr& ev, const TActorContext& ctx) {
            Y_ABORT_UNLESS(Tail && Tail->Phase == ETailPhase::Commit && ev->Sender == CommitterId);
            const bool first = !Task->HasCommittedBaseline();
            Task->ConfirmTailCheckpoint(Tail->Cutover);
            if (!first) {
                Tail->Phase = ETailPhase::Handoff;
                return AdvanceTail(ctx);
            }
            ReleaseSyncToken(ctx);
            Tail->Phase = Purpose == EFullSyncPurpose::LostDataRecovery ? ETailPhase::WaitScheduler : ETailPhase::Handoff;
            ctx.Send(NotifyId, NActors::NewEvent<TEvFullSyncTailCommitted>(Task->VDiskId, Task->GetCurrent()));
            AdvanceTail(ctx);
        }

        void Handle(TEvTailSpoolError::TPtr& ev, const TActorContext& ctx) {
            if (Tail && ev->Sender == Tail->Spool) {
                Stop(ev->Get()->Status == NKikimrProto::OUT_OF_SPACE ? TSyncStatusVal::OutOfSpace : TSyncStatusVal::Error, ctx);
            }
        }

        void FinishTail(ESyncStatus status, const TActorContext& ctx) {
            const auto completed = Tail->Phase == ETailPhase::Handoff ? Tail->Applied : Task->GetCheckpoint();
            DropTail();
            Handle(Task->FinishTail(status, completed), ctx);
        }

        void FinishStoppedTail(const TActorContext& ctx) {
            if (Tail->Phase != ETailPhase::Commit && Tail->Apply != ETailApply::Writing) {
                FinishTail(*Stopping, ctx);
            }
        }

        void Stop(ESyncStatus status, const TActorContext& ctx) {
            if (Stopping) {
                return;
            }
            Stopping = status;
            CloseSession();
            if (Tail && Tail->Phase != ETailPhase::Copy) {
                // Commit and local data writes, including cutter children, must finish before the next job.
                Send(Tail->Spool, new TEvents::TEvPoisonPill);
                FinishStoppedTail(ctx);
            } else {
                DropTail();
                Handle(Task->Terminate(status), ctx);
            }
        }

        void Handle(TEvFullSyncFinished::TPtr &ev, const TActorContext &ctx) {
            TSjOutcome outcome = Task->Handle(ev);
            Handle(std::move(outcome), ctx);
        }

        void HandleWakeup(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCER, VDISKP(SyncerCtx->VCtx->VDiskLogPrefix, "TSyncerJob: job timed out"));

            Stop(TSyncStatusVal::Timeout, ctx);
        }

        void Bootstrap(const TActorContext &ctx) {
            // don't run sync job for too long
            if (const auto timeout = SyncerCtx->Config->SyncJobTimeout; timeout != TDuration::Max()) {
                ctx.Schedule(timeout, NActors::NewEvent<TEvents::TEvWakeup>());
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
            HFunc(TEvDrainFullSyncTail, Handle)
            CFunc(TEvSyncToken::EventType, SyncTokenGranted)
            HFunc(TEvAdoptFullSyncTail, Handle)
            HFunc(TEvSyncerCommitDone, Handle)
            HFunc(TEvTailAppended, Handle)
            HFunc(TEvTailFragment, Handle)
            HFunc(TEvTailSpoolError, Handle)
            HFunc(TEvCancelFullSyncJob, Handle)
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
            IgnoreFunc(TEvTailAppended)
            IgnoreFunc(TEvTailFragment)
            IgnoreFunc(TEvTailSpoolError)
            CFunc(TEvSyncToken::EventType, SyncTokenGranted)
            HFunc(TEvCancelFullSyncJob, Handle)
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
                   const TActorId &notifyId,
                   TActorId committerId, EFullSyncPurpose purpose)
            : TActorBootstrapped<TSyncerJob>()
            , SyncerCtx(sc)
            , Task(std::move(task))
            , NodeId(Task->ServiceId.NodeId())
            , NotifyId(notifyId)
            , JobId(TAppData::RandomProvider->GenRand64())
            , CommitterId(committerId)
            , Purpose(purpose)
            , LostDataRecovery(Purpose == EFullSyncPurpose::LostDataRecovery ||
                    !SyncerCtx->VCtx->IsPeerFenced(SyncerCtx->VCtx->Top->GetOrderNumber(Task->VDiskId)))
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerJob CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateSyncerJob(const TIntrusivePtr<TSyncerContext> &sc,
                            std::unique_ptr<TSyncerJobTask> task,
                            const TActorId &notifyId, TActorId committerId, EFullSyncPurpose purpose) {
        return new TSyncerJob(sc, std::move(task), notifyId, committerId, purpose);
    }

} // NKikimr
