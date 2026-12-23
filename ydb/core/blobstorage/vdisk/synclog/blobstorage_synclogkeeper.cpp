#include "blobstorage_synclogkeeper.h"
#include "blobstorage_synclogkeeper_state.h"
#include "blobstorage_synclog.h"
#include "blobstorage_synclog_private_events.h"
#include "blobstorage_synclog_public_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/vdisk/common/sublog.h>
#include <ydb/core/blobstorage/vdisk/common/circlebufstream.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>

#include <util/generic/scope.h>
#include <set>

#define YDB_LOG_THIS_FILE_COMPONENT BS_LOGCUTTER

using namespace NKikimrServices;

namespace NKikimr {
    namespace NSyncLog {

        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogKeeperActor
        ////////////////////////////////////////////////////////////////////////////
        class TSyncLogKeeperActor : public TActorBootstrapped<TSyncLogKeeperActor>
        {
            friend class TActorBootstrapped<TSyncLogKeeperActor>;

            TIntrusivePtr<TSyncLogCtx> SlCtx;
            TSyncLogKeeperState KeepState;
            // Sublog with circle buffer
            TSublog<TCircleBufStringStream<4096>> Sublog;
            // SyncLog actor: TEvSyncLogPut comes from PDisk log callbacks through its mailbox. The committer
            // reports through the same mailbox, so TEvSyncLogCommitDone for an entry point reaches the keeper
            // only after every TEvSyncLogPut logged before that entry point. Otherwise the keeper could rely
            // on an entry point LSN (and the confirmed LSN taken for it) while a record below it is still on
            // its way, and let the recovery log be cut past a record SyncLog has never stored.
            const TActorId SyncLogId;
            // committer actor id, or empty if we don't have commit activity at this moment
            TActorId CommitterId = {};
            // FirstLsnToKeep reported to LogCutter last time
            TMaybe<ui64> LastReportedFirstLsnToKeep;
            std::set<std::tuple<ui64, TActorId, ui64>> LogWatches; // after LSN, subscriber, session cookie

            void NotifyLogWatches() {
                if (!LogWatches.empty()) {
                    const ui64 last = KeepState.GetLastLsn();
                    auto it = LogWatches.begin();
                    while (it != LogWatches.end() && std::get<0>(*it) < last) {
                        const auto& [_, actor, cookie] = *it;
                        Send(actor, NActors::NewEvent<TEvSyncLogChanged>(), 0, cookie);
                        it = LogWatches.erase(it);
                    }
                }
            }

            void Handle(TEvSyncLogWatch::TPtr& ev) {
                auto key = std::make_tuple(ev->Get()->AfterLsn, ev->Sender, ev->Cookie);
                if (ev->Get()->Subscribe) {
                    LogWatches.emplace(key);
                    NotifyLogWatches();
                } else {
                    LogWatches.erase(key);
                }
            }

            void Bootstrap(const TActorContext &ctx) {
                KeepState.Init(
                    std::make_shared<TActorNotify>(ctx.ActorSystem(), ctx.SelfID),
                    std::make_shared<TActorSystemLoggerCtx>(ctx.ActorSystem()),
                    ctx.SelfID);
                // The group checkpoint refers to the incarnation stored in the SyncLog
                // entry point. A quiet disk may never trigger a trim or a log cut.
                const bool persistIncarnation = !SlCtx->IsReadOnlyVDisk
                    && AppData(ctx)->FeatureFlags.GetEnableVDiskGroupConfigPersistence();
                PerformActions(ctx, persistIncarnation);
                UpdateCounters();
                Become(&TThis::StateFunc);
            }

            ////////////////////////////////////////////////////////////////////////
            // ACTIONS
            ////////////////////////////////////////////////////////////////////////

            // reaction on CutLog event from PDisk, mainly perform commit
            bool PerformCutLogAction(const TActorContext &ctx) {
                auto notCommitHandler = [&ctx, this] (ui64 firstLsnToKeep) {
                    FixateFirstLsnToKeep(ctx, firstLsnToKeep);
                };
                return KeepState.PerformCutLogAction(std::move(notCommitHandler));
            }

            // just trim log based by TrimTailLsn (which is confirmed lsn from peers)
            bool PerformTrimTailAction() {
                return KeepState.PerformTrimTailAction();
            }

            bool PerformMemOverflowAction() {
                return KeepState.PerformMemOverflowAction();
            }

            bool PerformInitialCommit() {
                return KeepState.PerformInitialCommit();
            }


            ////////////////////////////////////////////////////////////////////////
            // PERFORM ACTIONS
            ////////////////////////////////////////////////////////////////////////
            void PerformActions(const TActorContext &ctx, bool checkInitialCommit = false) {
                Y_DEFER { NotifyLogWatches(); };
                KeepState.UpdateAtomics(TActivationContext::Now());

                if (auto v = KeepState.GetChunksToForget(); !v.empty()) {
                    Send(SlCtx->PDiskCtx->PDiskId, NActors::NewEvent<NPDisk::TEvChunkForget>(SlCtx->PDiskCtx->Dsk->Owner,
                        SlCtx->PDiskCtx->Dsk->OwnerRound, std::move(v)));
                }

                if (CommitterId || (!checkInitialCommit && !KeepState.HasDelayedActions())) {
                    // be fast: already committing or has no actions? Return.
                    return;
                }

                bool generateCommit = false;
                generateCommit |= PerformTrimTailAction();
                generateCommit |= PerformCutLogAction(ctx);
                generateCommit |= PerformMemOverflowAction();
                generateCommit |= PerformInitialCommit();
                generateCommit |= KeepState.GetDeleteChunkAndClear();

                if (generateCommit) {
                    Y_VERIFY_S(!CommitterId, SlCtx->VCtx->VDiskLogPrefix);
                    // we must save recovery log records after
                    const ui64 recoveryLogConfirmedLsn = SlCtx->LsnMngr->GetConfirmedLsnForSyncLog();
                    // create and run committer
                    TSyncLogKeeperCommitData commitData = KeepState.PrepareCommitData(recoveryLogConfirmedLsn);

                    YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: start committer; commitData# %s", commitData.ToString().data()));

                    CommitterId = ctx.Register(CreateSyncLogCommitter(SlCtx, SyncLogId, std::move(commitData)));
                }
            }

            /*

                                                               we are here
                                                                   \/
            ----------------------------------------------------------------------------------> lsns (time)
                                 ^                  ^                             ^
                                 |                  |                             |
                           ConfirmedLsns       Some records infligth          Our entry point lsn (future)

            */

            ////////////////////////////////////////////////////////////////////////
            // HELPERS
            ////////////////////////////////////////////////////////////////////////
            void FixateFirstLsnToKeep(const TActorContext &ctx, ui64 firstLsnToKeep) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: FixateFirstLsnToKeep: firstLsnToKeep# %" PRIu64 " decomposed# %s", firstLsnToKeep, KeepState.CalculateFirstLsnToKeepDecomposed().data()));

                if (LastReportedFirstLsnToKeep.Empty() || firstLsnToKeep > *LastReportedFirstLsnToKeep) {
                    SlCtx->SyncLogFirstLsnToKeep->Set(firstLsnToKeep);
                    ctx.Send(SlCtx->LogCutterID, NActors::NewEvent<TEvVDiskCutLog>(TEvVDiskCutLog::SyncLog, firstLsnToKeep));
                    LastReportedFirstLsnToKeep = firstLsnToKeep;

                    YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: FixateFirstLsnToKeep: CutLog: firstLsnToKeep# %" PRIu64 " decomposed# %s", firstLsnToKeep, KeepState.CalculateFirstLsnToKeepDecomposed().data()));
                }
            }


            ////////////////////////////////////////////////////////////////////////
            // HANDLERS
            ////////////////////////////////////////////////////////////////////////
            void Handle(TEvSyncLogPut::TPtr &ev, const TActorContext &ctx) {
                if (SlCtx->VCtx->Top->GType.GetErasure() == TBlobStorageGroupType::ErasureNone) {
                    return;
                }
                KeepState.PutMany(ev->Get()->GetRecs().GetData(), ev->Get()->GetRecs().GetSize());
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogPutSst::TPtr& ev, const TActorContext& ctx) {
                if (SlCtx->VCtx->Top->GType.GetErasure() == TBlobStorageGroupType::ErasureNone) {
                    return;
                }
                KeepState.PutLevelSegment(ev->Get()->LevelSegment.Get());
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogDbBirthLsn::TPtr& ev, const TActorContext& ctx) {
                KeepState.AdvanceRecoveryBase(ev->Get()->DbBirthLsn);
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogTrim::TPtr &ev, const TActorContext &ctx) {
                const ui64 trimTailLsn = ev->Get()->Lsn;
                KeepState.TrimTailEvent(trimTailLsn);
                PerformActions(ctx);
            }

            void Handle(NPDisk::TEvCutLog::TPtr &ev, const TActorContext &ctx) {
                const ui64 freeUpToLsn = ev->Get()->FreeUpToLsn;
                KeepState.CutLogEvent(freeUpToLsn);
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogFreeChunk::TPtr &ev, const TActorContext &ctx) {
                const ui32 chunkIdx = ev->Get()->ChunkIdx;
                KeepState.FreeChunkEvent(chunkIdx);
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogCommitDone::TPtr &ev, const TActorContext &ctx) {
                auto *msg = ev->Get();
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogCommitDone: ev# %s", msg->ToString().data()));

                YDB_LOG_DEBUG_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogCommitDone: ev# %s", msg->ToString().data()));

                // log commit to Sublog
                Sublog.Log() << ToStringLocalTimeUpToSeconds(ctx.Now())
                    << " Commit done: message# " << msg->ToString().data() << "\n";

                // commit finished
                CommitterId = TActorId();
                const ui64 firstLsnToKeep = KeepState.ApplyCommitResult(msg);

                // If we have done some work to free up recovery log, the layout
                // of SyncLog has been changed. Actually we have written some
                // mem pages to disk, have written new entry point, so
                // firt keep lsn have moved forward even without any actions
                // towards explicit log trimming. It means we don't need to
                // call some 'trim log' function on SyncLog, we can just recalculate
                // firstKeepLsn

                // we notify log cutter about our first lsn to keep in recovery log
                FixateFirstLsnToKeep(ctx, firstLsnToKeep);

                // NOTE: sometimes one commit is not enough to cut the log according FreeUpToLsn
                // several commits are required
                if (!KeepState.FreeUpToLsnSatisfied()) {
                    KeepState.RetryCutLogEvent();
                }

                // perform delayed actions
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogDiskOutOfSpace::TPtr &ev, const TActorContext &ctx) {
                auto *msg = ev->Get();
                YDB_LOG_NOTICE_CTX_COMP(ctx, BS_SYNCLOG, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "KEEPER: TEvSyncLogDiskOutOfSpace: disposing disk sync log; writtenChunks# %s chunksToDelete# %s", FormatList(msg->WrittenChunks).data(), FormatList(msg->ChunksToDelete).data()));

                Sublog.Log() << ToStringLocalTimeUpToSeconds(ctx.Now())
                    << " Disk sync log disposed due to OUT_OF_SPACE\n";

                // committer aborted the commit
                CommitterId = TActorId();
                KeepState.DisposeDiskSyncLog(*msg);

                // start the disposal commit (and any other delayed actions)
                PerformActions(ctx);
            }

            void Handle(TEvSyncLogSnapshot::TPtr &ev, const TActorContext &ctx) {
                ++SlCtx->IFaceMonGroup.SyncLogGetSnapshot();
                if (const auto& peer = ev->Get()->PeerRead) {
                    KeepState.NotePeerReadSnapshot(peer->OrderNumber, peer->SyncedLsn, peer->Speculative);
                }
                auto snap = KeepState.GetSyncLogSnapshot();
                TString sublogContent;
                if (ev->Get()->IntrospectionInfo)
                    sublogContent = Sublog.Get();
                ctx.Send(ev->Sender, NActors::NewEvent<TEvSyncLogSnapshotResult>(snap, sublogContent));
            }

            void Handle(TEvSyncLogLocalStatus::TPtr &ev, const TActorContext &ctx) {
                ++SlCtx->IFaceMonGroup.SyncLogLocalStatus();
                TLogEssence e;
                KeepState.FillInSyncLogEssence(&e);
                ctx.Send(ev->Sender, NActors::NewEvent<TEvSyncLogLocalStatusResult>(e));
            }

            void Handle(TEvSyncLogSpaceStat::TPtr &ev, const TActorContext &ctx) {
                auto result = NActors::MakeEventUnique<TEvSyncLogSpaceStatResult>();
                KeepState.FillInSpaceStat(result.get());
                ctx.Send(ev->Sender, result.release(), 0, ev->Cookie);
            }

            void Handle(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ev);
                if (CommitterId) {
                    ctx.Send(CommitterId, new TEvents::TEvPoisonPill());
                }
                KeepState.Terminate();
                Die(ctx);
            }

            // for tests/debug purposes only, remove almost all log
            void Handle(TEvBlobStorage::TEvVBaldSyncLog::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ev);
                bool dropChunksExplicitly = ev->Get()->Record.HasDropChunksExplicitly()
                        ? ev->Get()->Record.GetDropChunksExplicitly()
                        : false;
                KeepState.BaldLogEvent(dropChunksExplicitly);
                PerformActions(ctx);
            }

            void Handle(TEvListChunks::TPtr ev, const TActorContext& ctx) {
                auto response = NActors::MakeEventUnique<TEvListChunksResult>();
                KeepState.ListChunks(ev->Get()->ChunksOfInterest, response->ChunksSyncLog);
                ctx.Send(ev->Sender, response.release(), 0, ev->Cookie);
            }

            void Handle(TEvPhantomFlagStorageFinishBuilder::TPtr ev) {
                KeepState.FinishPhantomFlagStorageBuilder(std::move(ev->Get()->Flags),
                        std::move(ev->Get()->Thresholds));
            }

            void Handle(const TEvPhantomFlagStorageGetSnapshot::TPtr& ev) {
                KeepState.RequestPhantomFlagStorageSnapshot(ev);
            }

            void Handle(const TEvPhantomFlagStorageGetSnapshotResult::TPtr& ev) {
                // This actor only requests PhantomFlagStorage snapshot on restart
                // to rebuild ThresholdsStructure
                auto* msg = ev->Get();
                KeepState.RecoverPhantomFlagStorage(std::move(msg->Thresholds), msg->Eof);
                if (!msg->Eof) {
                    auto next = NActors::MakeEventUnique<TEvPhantomFlagStorageGetSnapshot>();
                    next->ProcessedChunks = std::move(msg->ProcessedChunks);
                    KeepState.ContinuePhantomFlagStorageSnapshot(std::move(next));
                }
            }

            void Handle(const TEvLocalSyncData::TPtr& ev) {
                TVDiskIdShort vdiskId(ev->Get()->VDiskID);
                ui32 orderNumber = SlCtx->VCtx->Top->GetOrderNumber(vdiskId);
                KeepState.ProcessLocalSyncData(orderNumber, ev->Get()->Data);
            }

            void Handle(const TEvSyncLogReserveFullSync::TPtr& ev) {
                const auto* msg = ev->Get();
                const bool reserved = KeepState.ReserveFullSync(msg->OrderNumber, msg->Lsn);
                Send(ev->Sender, NActors::NewEvent<TEvSyncLogReserveFullSyncResult>(reserved), 0, ev->Cookie);
            }

            void Handle(const TEvSyncLogUpdateNeighbourSyncedLsn::TPtr& ev) {
                KeepState.UpdateNeighbourSyncedLsn(ev->Get()->OrderNumber, ev->Get()->SyncedLsn);
            }

            void Handle(TEvPhantomFlagStorageCommitData::TPtr ev) {
                KeepState.UpdatePhantomFlagStorageData(std::move(ev->Get()->Data));
                KeepState.RetireExtractedChunks(ev->Get()->RetiredChunks);
            }

            void UpdateCounters() {
                KeepState.UpdateMetrics();
                Schedule(TDuration::Seconds(15), NActors::NewEvent<TEvents::TEvWakeup>());
            }

            STRICT_STFUNC(StateFunc,
                HFunc(TEvSyncLogPut, Handle)
                HFunc(TEvSyncLogPutSst, Handle)
                HFunc(TEvSyncLogTrim, Handle)
                HFunc(TEvSyncLogDbBirthLsn, Handle)
                HFunc(TEvSyncLogFreeChunk, Handle)
                HFunc(TEvSyncLogCommitDone, Handle)
                HFunc(TEvSyncLogDiskOutOfSpace, Handle)
                HFunc(TEvSyncLogSnapshot, Handle)
                HFunc(TEvSyncLogLocalStatus, Handle)
                HFunc(TEvSyncLogSpaceStat, Handle)
                HFunc(TEvBlobStorage::TEvVBaldSyncLog, Handle)
                HFunc(NPDisk::TEvCutLog, Handle)
                HFunc(TEvents::TEvPoisonPill, Handle)
                HFunc(TEvListChunks, Handle)
                hFunc(TEvPhantomFlagStorageFinishBuilder, Handle)
                hFunc(TEvPhantomFlagStorageGetSnapshot, Handle)
                hFunc(TEvPhantomFlagStorageCommitData, Handle)
                hFunc(TEvLocalSyncData, Handle)
                hFunc(TEvSyncLogReserveFullSync, Handle)
                hFunc(TEvSyncLogWatch, Handle)
                hFunc(TEvSyncLogUpdateNeighbourSyncedLsn, Handle)
                cFunc(TEvents::TEvWakeup::EventType, UpdateCounters)
                hFunc(NPDisk::TEvChunkForgetResult, [&](auto&) {});
            )

        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::BS_SYNCLOG_KEEPER;
            }

            TSyncLogKeeperActor(
                    TIntrusivePtr<TSyncLogCtx> slCtx,
                    std::unique_ptr<TSyncLogRepaired> repaired,
                    const TActorId &syncLogId)
                : TActorBootstrapped<TSyncLogKeeperActor>()
                , SlCtx(std::move(slCtx))
                , KeepState(SlCtx, std::move(repaired), SlCtx->SyncLogMaxMemAmount, SlCtx->SyncLogMaxDiskAmount,
                    SlCtx->SyncLogMaxEntryPointSize)
                , SyncLogId(syncLogId)
            {}
        };

        IActor* CreateSyncLogKeeperActor(
                TIntrusivePtr<TSyncLogCtx> slCtx,
                std::unique_ptr<TSyncLogRepaired> repaired,
                const TActorId &syncLogId) {
            return new TSyncLogKeeperActor(std::move(slCtx), std::move(repaired), syncLogId);
        }

    } // NSyncLog
} // NKikimr
