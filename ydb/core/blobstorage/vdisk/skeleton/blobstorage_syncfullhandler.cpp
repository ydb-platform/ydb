#include "blobstorage_syncfullhandler.h"
#include "blobstorage_db.h"
#include "blobstorage_syncfull.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hull.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>
#include <ydb/library/actors/core/interconnect.h>

#include <util/generic/algorithm.h>

#include <list>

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
        struct TSession {
            TSessionKey Key;
            TActorId Requester;
            TActorId InterconnectSession;
            ui64 Attempt;
            ui64 Cookie;
            TActorId Worker;
            ui64 LastPageCookie = 0;
            TSyncState SyncState = {};
        };

        // Keep the current scan until its replacement has reserved its incremental tail.
        // On idle expiry an older requester keeps only its page cookie and SyncLog position.
        std::list<TSession> Sessions;
        THashMap<TActorId, ui32> SessionUsers;
        ui64 LastCookie = 0;

        friend class TActorBootstrapped<TVSyncFullHandler>;

        struct TEventInfo {
            TEventInfo(TEvBlobStorage::TEvVSyncFull::TPtr&& ev, bool enablePhantomFlagStorage)
                : Event(std::move(ev))
                , Record(Event->Get()->Record)
                , SourceVDisk(VDiskIDFromVDiskID(Record.GetSourceVDiskID()))
                , TargetVDisk(VDiskIDFromVDiskID(Record.GetTargetVDiskID()))
                , SessionKey(SourceVDisk, TargetVDisk)
                , ClientSyncState(SyncStateFromSyncState(Record.GetSyncState()))
                , Protocol(!Event->Get()->IsInitial() || enablePhantomFlagStorage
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
        THashMap<ui64, TPendingFullSync> PendingFullSyncs; // keyed by reservation cookie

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

        void ReserveFullSync(TEventInfo& evInfo, ui64 cookie) {
            // Capture the cursor and Hull snapshot together on the skeleton mailbox.
            const ui32 orderNumber = HullCtx->VCtx->Top->GetOrderNumber(TVDiskIdShort(evInfo.SourceVDisk));
            const ui64 lsn = Db->LsnMngr->GetConfirmedLsnForSyncLog();
            PendingFullSyncs.emplace(cookie, TPendingFullSync{
                std::move(evInfo), TSyncState(Db->GetVDiskIncarnationGuid(), lsn), Hull->GetIndexSnapshot()});
            Send(SyncLogActorId, new NSyncLog::TEvSyncLogReserveFullSync(orderNumber, lsn), 0, cookie);
        }

        void StartWorker(const TEventInfo& evInfo, TSession& session, THullDsSnap&& snapshot) {
            session.LastPageCookie = evInfo.Record.GetCookie();
            session.Worker = Register(CreateHullSyncFullActorUnorderedDataProtocol(
                    Db->Config,
                    HullCtx,
                    SelfId(),
                    SyncLogActorId,
                    std::move(snapshot),
                    session.SyncState,
                    SelfVDiskId,
                    IFaceMonGroup,
                    FullSyncGroup,
                    evInfo.Event));
        }

        TSession& AddSession(const TEventInfo& evInfo) {
            const TActorId transport = evInfo.Event->InterconnectSession;
            if (transport && SessionUsers[transport]++ == 0) {
                Send(transport, new TEvents::TEvSubscribe, IEventHandle::FlagTrackDelivery);
            }
            return Sessions.emplace_back(TSession{evInfo.SessionKey, evInfo.Event->Sender, transport,
                    evInfo.Record.GetSessionAttempt(), ++LastCookie, {}});
        }

        template<typename TPredicate>
        void DropSessions(TPredicate matches, bool poisonWorker = true) {
            Sessions.remove_if([&](const TSession& session) {
                if (!matches(session)) {
                    return false;
                }
                if (auto pending = PendingFullSyncs.find(session.Cookie); pending != PendingFullSyncs.end()) {
                    RespondWithErroneousStatus(pending->second.EventInfo, {}, NKikimrProto::ERROR);
                    PendingFullSyncs.erase(pending);
                }
                if (session.Worker && poisonWorker) {
                    Send(session.Worker, new TEvents::TEvPoisonPill);
                }
                if (const auto transport = session.InterconnectSession) {
                    auto it = SessionUsers.find(transport);
                    if (!--it->second) {
                        Send(transport, new TEvents::TEvUnsubscribe);
                        SessionUsers.erase(it);
                    }
                }
                return true;
            });
        }

        bool MatchesRequest(const TSession& session, const TEventInfo& evInfo) const {
            return session.Key == evInfo.SessionKey && session.Requester == evInfo.Event->Sender &&
                    session.Attempt == evInfo.Record.GetSessionAttempt() &&
                    session.InterconnectSession == evInfo.Event->InterconnectSession;
        }

        bool IsOffer(const TSession& session) const {
            return session.Attempt && !session.Worker && !PendingFullSyncs.contains(session.Cookie);
        }

        void OpenSession(const TEventInfo& evInfo) {
            DropSessions([&](const TSession& session) { return session.Key == evInfo.SessionKey && IsOffer(session); });
            const auto& session = AddSession(evInfo);
            const auto channel = evInfo.Event->GetChannel();
            auto* offer = new TEvBlobStorage::TEvVSyncFullResult(NKikimrProto::OK, SelfVDiskId,
                    evInfo.Record.GetCookie(), evInfo.Now, IFaceMonGroup->SyncFullResMsgsPtr(), nullptr,
                    channel, evInfo.Protocol, HullCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags());
            offer->Record.SetSessionOffer(session.Attempt);
            auto reply = std::make_unique<IEventHandle>(session.Requester, SelfId(), offer,
                    IEventHandle::MakeFlags(channel, IEventHandle::FlagTrackDelivery), session.Cookie);
            if (session.InterconnectSession) {
                reply->Rewrite(TEvInterconnect::EvForward, session.InterconnectSession);
            }
            offer->FinalizeAndSend(TActivationContext::AsActorContext(), std::move(reply));
        }

        void HandleSessionRequest(TEventInfo& evInfo) {
            auto it = FindIf(Sessions, [&](const TSession& session) { return MatchesRequest(session, evInfo); });
            if (it != Sessions.end()) {
                const auto action = evInfo.Record.GetSessionAction();
                if (action == NKikimrBlobStorage::FullSyncAccept && IsOffer(*it) && evInfo.Event->Get()->IsInitial()) {
                    ReserveFullSync(evInfo, it->Cookie);
                    return;
                }
                if (action == NKikimrBlobStorage::FullSyncPage && !evInfo.Event->Get()->IsInitial()) {
                    if (it->Worker) {
                        it->LastPageCookie = evInfo.Record.GetCookie();
                        Send(evInfo.Event->Forward(it->Worker));
                        return;
                    }
                    if (!it->Attempt && !PendingFullSyncs.contains(it->Cookie) &&
                            evInfo.Record.GetCookie() == it->LastPageCookie + 1 &&
                            evInfo.ClientSyncState == it->SyncState) {
                        // Older jobs can commit a partial scan on error. Replay the entire Hull scan
                        // at their next cookie and keep their original incremental position.
                        StartWorker(evInfo, *it, Hull->GetIndexSnapshot());
                        return;
                    }
                }
            }
            RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
        }

        void HandleUnorderedData(TEventInfo& evInfo) {
            if (evInfo.Event->Get()->IsInitial()) {
                DropSessions([&](const TSession& session) { return session.Key == evInfo.SessionKey && IsOffer(session); });
                const ui64 cookie = AddSession(evInfo).Cookie;
                ReserveFullSync(evInfo, cookie);
            } else {
                HandleSessionRequest(evInfo);
            }
        }

        void Handle(TEvents::TEvGone::TPtr& ev) {
            DropSessions([&](const TSession& session) { return session.Worker == ev->Sender; }, false);
        }

        void Handle(TEvCheckFullSyncIdle::TPtr& ev) {
            // A continuation already forwarded to the worker takes precedence over its idle timeout.
            auto it = FindIf(Sessions, [&](const TSession& session) {
                return session.Worker == ev->Sender && session.LastPageCookie == ev->Cookie;
            });
            if (it != Sessions.end()) {
                Send(it->Worker, new TEvents::TEvPoisonPill);
                it->Worker = {};
            }
        }

        void DropTransportSessions(const TActorId& transport) {
            DropSessions([&](const TSession& session) { return session.InterconnectSession == transport; });
        }

        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
            DropTransportSessions(ev->Sender);
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            if (ev->Get()->SourceType == TEvents::TEvSubscribe::EventType) {
                DropTransportSessions(ev->Sender);
            } else if (ev->Get()->SourceType == TEvBlobStorage::EvVSyncFullResult) {
                DropSessions([&](const TSession& session) { return IsOffer(session) && session.Cookie == ev->Cookie; });
            }
        }

        void DropAllSessions() {
            DropSessions([](const TSession&) { return true; });
        }

        void HandlePoison() {
            DropAllSessions();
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

            const auto action = evInfo.Record.GetSessionAction();
            if (action == NKikimrBlobStorage::FullSyncClose) {
                if (evInfo.Record.GetSessionAttempt()) {
                    DropSessions([&](const TSession& session) { return MatchesRequest(session, evInfo); });
                }
                return;
            }

            if (!CheckEvent(evInfo)) {
                YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TVSyncFullHandler: TEvVSyncFull event discarded,",
                    {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                    {"marker", "BSVSFH05"});
                return;
            }

            const bool initial = evInfo.Event->Get()->IsInitial();
            const bool sessionRequest = action != NKikimrBlobStorage::FullSyncPage || evInfo.Record.HasSessionAttempt();
            if (sessionRequest && (!evInfo.Record.GetSessionAttempt() ||
                    (evInfo.Event->Sender.NodeId() != SelfId().NodeId() && !evInfo.Event->InterconnectSession))) {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
                return;
            }
            const bool opening = initial && action == NKikimrBlobStorage::FullSyncOpen;
            if (opening && evInfo.Protocol == NKikimrBlobStorage::UnorderedData) {
                OpenSession(evInfo);
                return;
            }

            if (initial && AnyOf(PendingFullSyncs, [&](const auto& item) {
                    return item.second.EventInfo.SourceVDisk.SameExceptGeneration(evInfo.SourceVDisk);
                })) {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::BLOCKED);
                return;
            }
            if (sessionRequest && !opening) {
                HandleSessionRequest(evInfo);
                return;
            }

            if (evInfo.Protocol == NKikimrBlobStorage::Legacy) {
                if (initial) {
                    ReserveFullSync(evInfo, ++LastCookie);
                } else {
                    CreateActorForLegacyProtocol(evInfo, evInfo.ClientSyncState, Hull->GetIndexSnapshot());
                }
            } else if (evInfo.Protocol == NKikimrBlobStorage::UnorderedData) {
                HandleUnorderedData(evInfo);
            } else {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
            }
        }

        void Handle(NSyncLog::TEvSyncLogReserveFullSyncResult::TPtr& ev) {
            auto it = PendingFullSyncs.find(ev->Cookie);
            if (it == PendingFullSyncs.end()) {
                return; // the requester has already closed this reservation
            }
            auto pending = std::move(it->second);
            PendingFullSyncs.erase(it);

            const auto& evInfo = pending.EventInfo;
            if (CheckEvent(evInfo)) {
                if (!ev->Get()->Reserved) {
                    RespondWithErroneousStatus(evInfo, {}, NKikimrProto::NOTREADY);
                } else if (evInfo.Protocol == NKikimrBlobStorage::Legacy) {
                    CreateActorForLegacyProtocol(evInfo, pending.SyncState, std::move(pending.Snapshot));
                    return;
                } else {
                    auto session = FindIf(Sessions, [&](const TSession& s) { return s.Cookie == ev->Cookie; });
                    Y_ABORT_UNLESS(session != Sessions.end());
                    DropSessions([&](const TSession& other) {
                        return other.Key == session->Key && other.Cookie != session->Cookie && !IsOffer(other);
                    });
                    session->SyncState = pending.SyncState;
                    StartWorker(evInfo, *session, std::move(pending.Snapshot));
                    return;
                }
            }
            DropSessions([&](const TSession& session) { return session.Cookie == ev->Cookie; });
        }

        void Handle(const TEvVGenerationChange::TPtr& ev) {
            SelfVDiskId = ev->Get()->NewVDiskId;
            // We must restart all fullsync sessions when VDisk generation changes
            DropAllSessions();
        }


        STRICT_STFUNC(StateFunc,
            hFunc(TEvents::TEvGone, Handle)
            hFunc(TEvCheckFullSyncIdle, Handle)
            hFunc(TEvents::TEvUndelivered, Handle)
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
            IgnoreFunc(TEvInterconnect::TEvNodeConnected)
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
