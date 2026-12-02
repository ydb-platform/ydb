#include "blobstorage_syncfullhandler.h"
#include "blobstorage_db.h"
#include "blobstorage_syncfull.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hull.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCJOB

using namespace NKikimrServices;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TVSyncFullHandler -- this actor starts on handling TEvVSyncFull requst.
    // It receives last lsn from sync log to make a snapshot of hull database.
    // This actor must be run on the same mailbox as TSkeleton
    // This actor creates THullSyncFull actor to be run on a different mailbox
    ////////////////////////////////////////////////////////////////////////////
    class TVSyncFullHandler : public TActorBootstrapped<TVSyncFullHandler> {
        TIntrusivePtr<TDb> Db;
        TIntrusivePtr<THullCtx> HullCtx;
        TVDiskID SelfVDiskId;
        const TActorId ParentId;
        const TActorId SyncLogActorId;
        std::shared_ptr<THull> Hull;
        std::shared_ptr<NMonGroup::TVDiskIFaceGroup> IFaceMonGroup;
        std::shared_ptr<NMonGroup::TFullSyncGroup> FullSyncGroup;
        const ui64 DbBirthLsn;

        using TSessionKey = std::pair<TVDiskID, TVDiskID>; // { SourceVDisk, TargetVDisk }
        THashMap<TSessionKey, TActorId> UnorderedDataFullSyncSessions;
        THashMap<TActorId, TSessionKey> UnorderedDataFullSyncSessionLookup;

        friend class TActorBootstrapped<TVSyncFullHandler>;

        struct TEventInfo {
            TEventInfo(TEvBlobStorage::TEvVSyncFull::TPtr&& ev, bool enablePhantomFlagStorage)
                : Event(std::move(ev))
                , Record(Event->Get()->Record)
                , SourceVDisk(VDiskIDFromVDiskID(Record.GetSourceVDiskID()))
                , TargetVDisk(VDiskIDFromVDiskID(Record.GetTargetVDiskID()))
                , SessionKey(SourceVDisk, TargetVDisk)
                , ClientSyncState(SyncStateFromSyncState(Record.GetSyncState()))
                , Protocol(enablePhantomFlagStorage
                        ? Event->Get()->GetProtocol()
                        : NKikimrBlobStorage::EFullSyncProtocol::Legacy)
                , Now(TActivationContext::Now())
            {}

            TEvBlobStorage::TEvVSyncFull::TPtr Event;
            const NKikimrBlobStorage::TEvVSyncFull& Record;
            const TVDiskID SourceVDisk;
            const TVDiskID TargetVDisk;
            TSessionKey SessionKey;
            TSyncState ClientSyncState;

            NKikimrBlobStorage::EFullSyncProtocol Protocol;

            TInstant Now;
        };

        struct TPendingFullSync {
            TEventInfo EventInfo;
            TSyncState SyncState;
            THullDsSnap Snapshot;
        };
        THashMap<ui32, TPendingFullSync> PendingFullSyncs; // keyed by source order number

        void RespondWithErroneousStatus(const TEventInfo& evInfo, TSyncState syncState,
                    NKikimrProto::EReplyStatus status) {
            auto result = std::make_unique<TEvBlobStorage::TEvVSyncFullResult>(status, SelfVDiskId,
                    syncState, evInfo.Record.GetCookie(), evInfo.Now,
                    IFaceMonGroup->SyncFullResMsgsPtr(), nullptr, evInfo.Event->GetChannel(),
                    evInfo.Protocol, HullCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags());
            SendVDiskResponse(TActivationContext::AsActorContext(), evInfo.Event->Sender, result.release(),
                    evInfo.Event->Cookie, HullCtx->VCtx, {});
        }

        bool CheckEvent(const TEventInfo& evInfo) {
            // check that the disk is from this group
            if (!SelfVDiskId.SameGroupAndGeneration(evInfo.SourceVDisk) ||
                    !SelfVDiskId.SameDisk(evInfo.TargetVDisk) || evInfo.SourceVDisk == SelfVDiskId ||
                    !HullCtx->VCtx->Top->IsValidId(evInfo.SourceVDisk)) {
                YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: Invalid VDisk ids",
                    {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                    {"selfVDiskId", SelfVDiskId},
                    {"sorceVDiskId", evInfo.SourceVDisk},
                    {"targetVDiskId", evInfo.TargetVDisk},
                    {"marker", "BSVSFH07"});
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
                return false;
            }

            // check disk guid and start from the beginning if it has changed
            TVDiskIncarnationGuid incarnationGuid = Db->GetVDiskIncarnationGuid();
            if (incarnationGuid != evInfo.ClientSyncState.Guid) {
                YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: GUID CHANGED;",
                    {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                    {"sourceVDisk", evInfo.SourceVDisk},
                    {"dbBirthLsn", DbBirthLsn},
                    {"VDiskIncarnationGuid", incarnationGuid},
                    {"clientGuid", evInfo.ClientSyncState.Guid},
                    {"marker", "BSVSFH02"});
                RespondWithErroneousStatus(evInfo, TSyncState(incarnationGuid, DbBirthLsn), NKikimrProto::NODATA);
                return false;
            }

            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler",
                {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                {"syncedLsn", evInfo.ClientSyncState.SyncedLsn},
                {"sourceVDisk", evInfo.SourceVDisk},
                {"targetVDisk", evInfo.TargetVDisk},
                {"marker", "BSVSFH90"});
            return true;
        }

        void Bootstrap() {
            Become(&TThis::StateFunc);

            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: Bootstrap",
                {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                {"selfVDiskId", SelfVDiskId},
                {"marker", "BSVSFH01"});
        }

        void CreateActorForLegacyProtocol(const TEventInfo& evInfo, const TSyncState& syncState,
                THullDsSnap&& snapshot) {
            // parse stage and keys
            const NKikimrBlobStorage::ESyncFullStage stage = evInfo.Record.GetStage();
            const TLogoBlobID logoBlobFrom = LogoBlobIDFromLogoBlobID(evInfo.Record.GetLogoBlobFrom());
            const ui64 blockTabletFrom = evInfo.Record.GetBlockTabletFrom();
            const TKeyBarrier barrierFrom(evInfo.Record.GetBarrierFrom());

            Register(CreateHullSyncFullActorLegacyProtocol(
                    Db->Config,
                    HullCtx,
                    SelfId(),
                    std::move(snapshot),
                    syncState,
                    SelfVDiskId,
                    IFaceMonGroup,
                    FullSyncGroup,
                    evInfo.Event,
                    TKeyLogoBlob(logoBlobFrom),
                    TKeyBlock(blockTabletFrom),
                    barrierFrom,
                    stage));
        }

        void HandleInitialEventUnorderedDataProtocol(const TEventInfo& evInfo, const TSyncState& syncState,
                THullDsSnap&& snapshot) {
            DeleteUnorderedDataSession(evInfo.SessionKey);

            TActorId actorId = Register(CreateHullSyncFullActorUnorderedDataProtocol(
                    Db->Config,
                    HullCtx,
                    SelfId(),
                    SyncLogActorId,
                    std::move(snapshot),
                    syncState,
                    SelfVDiskId,
                    IFaceMonGroup,
                    FullSyncGroup,
                    evInfo.Event));

            UnorderedDataFullSyncSessions[evInfo.SessionKey] = actorId;
            UnorderedDataFullSyncSessionLookup[actorId] = evInfo.SessionKey;
        }

        void HandleConsequentEventUnorderedDataProtocol(const TEventInfo& evInfo) {
            auto it = UnorderedDataFullSyncSessions.find(evInfo.SessionKey);
            if (it == UnorderedDataFullSyncSessions.end()) {
                // no session found
                // either protocol violation, or race on generation change
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
            } else {
                Send(it->second, new TEvUnorderedFullSyncRequest(evInfo.Event, Hull->GetIndexSnapshot()));
            }
        }

        void DeleteUnorderedDataSession(const TSessionKey& sessionKey) {
            auto it1 = UnorderedDataFullSyncSessions.find(sessionKey);
            if (it1 != UnorderedDataFullSyncSessions.end()) {
                // Recipient demanded fullsync restart, kill existing actor
                TActorId actorId = it1->second;
                Send(actorId, new TEvents::TEvPoisonPill);
                UnorderedDataFullSyncSessions.erase(it1);
                bool erased = UnorderedDataFullSyncSessionLookup.erase(actorId);
                Y_VERIFY(erased);
            }
        }

        void Handle(TEvents::TEvGone::TPtr& ev) {
            auto it1 = UnorderedDataFullSyncSessionLookup.find(ev->Sender);
            if (it1 != UnorderedDataFullSyncSessionLookup.end()) {
                TSessionKey sessionKey = it1->second;
                bool erased = UnorderedDataFullSyncSessions.erase(sessionKey);
                Y_VERIFY(erased);
                UnorderedDataFullSyncSessionLookup.erase(it1);
            }
        }

        void TerminateAllUnorderedDataSessions() {
            for (const auto& [_, actorId] : UnorderedDataFullSyncSessions) {
                Send(actorId, new TEvents::TEvPoisonPill);
            }
            UnorderedDataFullSyncSessionLookup.clear();
            UnorderedDataFullSyncSessions.clear();
        }

        void HandlePoison() {
            TerminateAllUnorderedDataSessions();
            PassAway();
        }

        void Handle(TEvBlobStorage::TEvVSyncFull::TPtr& ev) {
            TEventInfo evInfo(std::move(ev), HullCtx->VCfg->EnablePhantomFlagStorage);
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: Handle TEvVSyncFull, From",
                {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                {"ev", evInfo.Event->ToString()},
                {"syncState", evInfo.ClientSyncState},
                {"marker", "BSVSFH04"});

            IFaceMonGroup->SyncFullMsgs()++;

            if (!CheckEvent(evInfo)) {
                YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: TEvVSyncFull event discarded,",
                    {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                    {"marker", "BSVSFH05"});
                return;
            }

            if (evInfo.Protocol != NKikimrBlobStorage::EFullSyncProtocol::Legacy &&
                    evInfo.Protocol != NKikimrBlobStorage::EFullSyncProtocol::UnorderedData) {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
            } else if (evInfo.Event->Get()->IsInitial()) {
                // Capture the cursor and Hull snapshot together on the skeleton mailbox.
                // Start serving it once the keeper has reserved the following incremental tail.
                const ui32 orderNumber = HullCtx->VCtx->Top->GetOrderNumber(TVDiskIdShort(evInfo.SourceVDisk));
                if (PendingFullSyncs.contains(orderNumber)) {
                    RespondWithErroneousStatus(evInfo, {}, NKikimrProto::BLOCKED);
                    return;
                }
                const ui64 lsn = Db->LsnMngr->GetConfirmedLsnForSyncLog();
                PendingFullSyncs.emplace(orderNumber, TPendingFullSync{
                    std::move(evInfo), TSyncState(Db->GetVDiskIncarnationGuid(), lsn), Hull->GetIndexSnapshot()});
                Send(SyncLogActorId, new NSyncLog::TEvSyncLogReserveFullSync(orderNumber, lsn), 0, orderNumber);
            } else if (evInfo.Protocol == NKikimrBlobStorage::EFullSyncProtocol::Legacy) {
                CreateActorForLegacyProtocol(evInfo, evInfo.ClientSyncState, Hull->GetIndexSnapshot());
            } else {
                HandleConsequentEventUnorderedDataProtocol(evInfo);
            }
        }

        void Handle(NSyncLog::TEvSyncLogReserveFullSyncResult::TPtr& ev) {
            auto it = PendingFullSyncs.find(ev->Cookie);
            Y_ABORT_UNLESS(it != PendingFullSyncs.end());
            auto pending = std::move(it->second);
            PendingFullSyncs.erase(it);

            const auto& evInfo = pending.EventInfo;
            if (!CheckEvent(evInfo)) {
                return;
            }
            if (!ev->Get()->Reserved) {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::NOTREADY);
            } else if (evInfo.Protocol == NKikimrBlobStorage::EFullSyncProtocol::Legacy) {
                CreateActorForLegacyProtocol(evInfo, pending.SyncState, std::move(pending.Snapshot));
            } else {
                HandleInitialEventUnorderedDataProtocol(evInfo, pending.SyncState, std::move(pending.Snapshot));
            }
        }

        void Handle(const TEvVGenerationChange::TPtr& ev) {
            SelfVDiskId = ev->Get()->NewVDiskId;
            // We must restart all fullsync sessions when VDisk generation changes
            TerminateAllUnorderedDataSessions();
        }


        STRICT_STFUNC(StateFunc,
            hFunc(TEvents::TEvGone, Handle)
            cFunc(TEvents::TEvPoisonPill::EventType, HandlePoison)
            hFunc(TEvVGenerationChange, Handle)
            hFunc(TEvBlobStorage::TEvVSyncFull, Handle)
            hFunc(NSyncLog::TEvSyncLogReserveFullSyncResult, Handle)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_SYNC_FULL_HANDLER;
        }

        TVSyncFullHandler(const TIntrusivePtr<TDb> &db,
                          const TIntrusivePtr<THullCtx> &hullCtx,
                          const TVDiskID &selfVDiskId,
                          const TActorId &parentId,
                          const TActorId& syncLogActorId,
                          const std::shared_ptr<THull> &hull,
                          const std::shared_ptr<NMonGroup::TVDiskIFaceGroup> &ifaceMonGroup,
                          const std::shared_ptr<NMonGroup::TFullSyncGroup>& fullSyncGroup,
                          ui64 dbBirthLsn)
            : TActorBootstrapped<TVSyncFullHandler>()
            , Db(db)
            , HullCtx(hullCtx)
            , SelfVDiskId(selfVDiskId)
            , ParentId(parentId)
            , SyncLogActorId(syncLogActorId)
            , Hull(hull)
            , IFaceMonGroup(ifaceMonGroup)
            , FullSyncGroup(fullSyncGroup)
            , DbBirthLsn(dbBirthLsn)
        {}
    };


    ////////////////////////////////////////////////////////////////////////////
    // CreateHullSyncFullHandler
    // VDisk Skeleton Handler for TEvVSyncFull event
    // MUST work on the same mailbox as Skeleton
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateHullSyncFullHandler(const TIntrusivePtr<TDb> &db,
                                      const TIntrusivePtr<THullCtx> &hullCtx,
                                      const TVDiskID &selfVDiskId,
                                      const TActorId &parentId,
                                      const TActorId& syncLogActorId,
                                      const std::shared_ptr<THull> &hull,
                                      const std::shared_ptr<NMonGroup::TVDiskIFaceGroup> &ifaceMonGroup,
                                      const std::shared_ptr<NMonGroup::TFullSyncGroup>& fullSyncGroup,
                                      ui64 dbBirthLsn) {
        return new TVSyncFullHandler(db, hullCtx, selfVDiskId, parentId, syncLogActorId, hull,
                    ifaceMonGroup, fullSyncGroup, dbBirthLsn);
    }



} // NKikimr
