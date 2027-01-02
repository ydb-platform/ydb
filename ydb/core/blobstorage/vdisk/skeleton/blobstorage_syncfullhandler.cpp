#include "blobstorage_syncfullhandler.h"
#include "blobstorage_db.h"
#include "blobstorage_syncfull.h"
#include <ydb/core/base/appdata.h>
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
        enum class ESessionState { Offered, Reserving, Scanning, Expired, Tail };

        struct TSession {
            TSessionKey Key;
            TActorId Requester;
            TActorId InterconnectSession;
            ui64 Attempt;
            ui64 Cookie;
            ESessionState State;
            bool LostDataRecovery;
            TActorId Worker = {};
            bool ReadAfter = false;
            TEvBlobStorage::TEvVSyncFull::TPtr LogWait = {};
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

        TEvBlobStorage::TEvVSyncFullResult* MakeResult(const TEventInfo& evInfo, NKikimrProto::EReplyStatus status) {
            auto* result = new TEvBlobStorage::TEvVSyncFullResult(status, SelfVDiskId, evInfo.Record.GetCookie(), evInfo.Now,
                    IFaceMonGroup->SyncFullResMsgsPtr(), nullptr, evInfo.Event->GetChannel(),
                    evInfo.Protocol, HullCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags());
            if (evInfo.Record.GetSessionAction() == NKikimrBlobStorage::FullSyncWaitForLog) {
                result->Record.SetLogChanged(evInfo.Record.GetSessionAttempt());
            }
            return result;
        }

        void RespondWithErroneousStatus(const TEventInfo& evInfo, TSyncState syncState,
                    NKikimrProto::EReplyStatus status) {
            auto* result = MakeResult(evInfo, status);
            SyncStateFromSyncState(syncState, result->Record.MutableSyncState());
            SendVDiskResponse(TActivationContext::AsActorContext(), evInfo.Event->Sender, result,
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

            // Legacy pages can resume at a later database.
            if (stage >= NKikimrBlobStorage::Blocks) {
                snapshot.LogoBlobsSnap.Destroy();
            }
            if (stage >= NKikimrBlobStorage::Barriers) {
                snapshot.BlocksSnap.Destroy();
            }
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

        void ReserveFullSync(TEventInfo&& evInfo, TSession* session = nullptr) {
            if (session) {
                // Only UnorderedData offers a session. Accept honors that offer even if the control changed.
                evInfo.Protocol = NKikimrBlobStorage::UnorderedData;
                session->ReadAfter &= evInfo.Record.GetSupportsReadAfter();
                session->LostDataRecovery |= evInfo.Record.GetLostDataRecovery();
                session->State = ESessionState::Reserving;
            } else if (evInfo.Protocol == NKikimrBlobStorage::UnorderedData) {
                session = &AddSession(evInfo, ESessionState::Reserving);
            }
            const ui64 cookie = session ? session->Cookie : ++LastCookie;
            if (session ? session->LostDataRecovery : evInfo.Record.GetLostDataRecovery()) {
                // Replies to the writes missing from this snapshot will carry another epoch.
                HullCtx->VCtx->ChangeRecoveryEpoch();
            }
            // Capture the cursor and Hull snapshot together on the skeleton mailbox.
            const ui32 orderNumber = HullCtx->VCtx->Top->GetOrderNumber(TVDiskIdShort(evInfo.SourceVDisk));
            const ui64 lsn = Db->LsnMngr->GetConfirmedLsnForSyncLog();
            PendingFullSyncs.emplace(cookie, TPendingFullSync{
                std::move(evInfo), TSyncState(Db->GetVDiskIncarnationGuid(), lsn), Hull->GetIndexSnapshot()});
            Send(SyncLogActorId, NActors::NewEvent<NSyncLog::TEvSyncLogReserveFullSync>(orderNumber, lsn), 0, cookie);
        }

        void StartWorker(const TEventInfo& evInfo, TSession& session, THullDsSnap&& snapshot) {
            session.State = ESessionState::Scanning;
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

        void DropOffers(const TSessionKey& key) {
            DropSessions([&](const TSession& session) {
                return session.Key == key && session.State == ESessionState::Offered;
            });
        }

        TSession& AddSession(const TEventInfo& evInfo, ESessionState state) {
            DropOffers(evInfo.SessionKey);
            const TActorId transport = evInfo.Event->InterconnectSession;
            if (transport && SessionUsers[transport]++ == 0) {
                Send(transport, NActors::NewEvent<TEvents::TEvSubscribe>(), IEventHandle::FlagTrackDelivery);
            }
            return Sessions.emplace_back(TSession{evInfo.SessionKey, evInfo.Event->Sender, transport,
                    evInfo.Record.GetSessionAttempt(), ++LastCookie, state,
                    evInfo.Record.GetLostDataRecovery()});
        }

        auto DropSession(std::list<TSession>::iterator session) {
            if (session->LogWait) {
                TEventInfo wait(std::move(session->LogWait), true);
                Send(SyncLogActorId, NActors::NewEvent<NSyncLog::TEvSyncLogWatch>(wait.ClientSyncState.SyncedLsn, false), 0, session->Cookie);
                RespondWithErroneousStatus(wait, wait.ClientSyncState, NKikimrProto::ERROR);
            }
            if (auto pending = PendingFullSyncs.find(session->Cookie); pending != PendingFullSyncs.end()) {
                RespondWithErroneousStatus(pending->second.EventInfo, {}, NKikimrProto::ERROR);
                PendingFullSyncs.erase(pending);
            }
            if (session->Worker) {
                Send(session->Worker, new TEvents::TEvPoisonPill);
            }
            if (const auto transport = session->InterconnectSession) {
                auto it = SessionUsers.find(transport);
                if (!--it->second) {
                    Send(transport, NActors::NewEvent<TEvents::TEvUnsubscribe>());
                    SessionUsers.erase(it);
                }
            }
            return Sessions.erase(session);
        }

        template<typename TPredicate>
        void DropSessions(TPredicate matches) {
            for (auto it = Sessions.begin(); it != Sessions.end();) {
                if (matches(*it)) {
                    it = DropSession(it);
                } else {
                    ++it;
                }
            }
        }

        bool MatchesRequest(const TSession& session, const TEventInfo& evInfo) const {
            return session.Key == evInfo.SessionKey && session.Requester == evInfo.Event->Sender &&
                    session.Attempt == evInfo.Record.GetSessionAttempt() &&
                    session.InterconnectSession == evInfo.Event->InterconnectSession;
        }

        auto FindSession(const TEventInfo& evInfo) {
            return FindIf(Sessions, [&](const TSession& session) { return MatchesRequest(session, evInfo); });
        }

        void SendSessionResult(const TSession& session, ui32 channel, TEvBlobStorage::TEvVSyncFullResult* result,
                ui32 flags = 0) {
            auto reply = IEventHandle::MakeUnique(session.Requester, SelfId(), result,
                    IEventHandle::MakeFlags(channel, flags), session.Cookie);
            if (session.InterconnectSession) {
                reply->Rewrite(TEvInterconnect::EvForward, session.InterconnectSession);
            }
            result->FinalizeAndSend(TActivationContext::AsActorContext(), std::move(reply));
        }

        void OpenSession(const TEventInfo& evInfo) {
            auto& session = AddSession(evInfo, ESessionState::Offered);
            session.ReadAfter = evInfo.Record.GetSupportsReadAfter() && AppData()->FeatureFlags.GetEnableVDiskFullSyncReadAfter();
            auto* offer = MakeResult(evInfo, NKikimrProto::OK);
            offer->Record.SetSessionOffer(session.Attempt);
            if (session.ReadAfter) {
                offer->Record.SetSupportsReadAfter(true);
            }
            SendSessionResult(session, evInfo.Event->GetChannel(), offer, IEventHandle::FlagTrackDelivery);
        }

        void Handle(NSyncLog::TEvSyncLogChanged::TPtr& ev) {
            auto it = FindIf(Sessions, [&](const TSession& s) { return s.Cookie == ev->Cookie; });
            if (it != Sessions.end() && it->LogWait) {
                TEventInfo wait(std::move(it->LogWait), true);
                auto* result = MakeResult(wait, NKikimrProto::OK);
                *result->Record.MutableSyncState() = wait.Record.GetSyncState();
                SendSessionResult(*it, wait.Event->GetChannel(), result);
            }
        }

        void HandlePage(TEventInfo& evInfo) {
            if (evInfo.Event->Get()->IsInitial()) {
                if (!evInfo.Record.HasSessionAttempt() && (evInfo.Protocol == NKikimrBlobStorage::Legacy ||
                        evInfo.Protocol == NKikimrBlobStorage::UnorderedData)) {
                    return ReserveFullSync(std::move(evInfo));
                }
            } else if (!evInfo.Record.HasSessionAttempt() && evInfo.Protocol == NKikimrBlobStorage::Legacy) {
                return CreateActorForLegacyProtocol(evInfo, evInfo.ClientSyncState, Hull->GetIndexSnapshot());
            } else if (auto it = FindSession(evInfo); it != Sessions.end() &&
                    (evInfo.Record.HasSessionAttempt() || evInfo.Protocol == NKikimrBlobStorage::UnorderedData)) {
                if (it->State == ESessionState::Scanning) {
                    it->LastPageCookie = evInfo.Record.GetCookie();
                    Send(evInfo.Event->Forward(it->Worker));
                    return;
                }
                if (it->State == ESessionState::Expired && evInfo.Record.GetCookie() == it->LastPageCookie + 1 &&
                        evInfo.ClientSyncState == it->SyncState) {
                    // Older jobs can commit a partial scan on error. Replay the entire Hull scan
                    // at their next cookie and keep their original incremental position.
                    if (it->LostDataRecovery) {
                        HullCtx->VCtx->ChangeRecoveryEpoch();
                    }
                    StartWorker(evInfo, *it, Hull->GetIndexSnapshot());
                    return;
                }
            }
            RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
        }

        void Handle(TEvents::TEvGone::TPtr& ev) {
            auto it = FindIf(Sessions, [&](const TSession& session) { return session.Worker == ev->Sender; });
            if (it != Sessions.end()) {
                it->Worker = {};
                if (it->ReadAfter) {
                    it->State = ESessionState::Tail;
                } else {
                    DropSession(it);
                }
            }
        }

        void Handle(TEvCheckFullSyncIdle::TPtr& ev) {
            // A continuation already forwarded to the worker takes precedence over its idle timeout.
            auto it = FindIf(Sessions, [&](const TSession& session) {
                return session.Worker == ev->Sender && session.LastPageCookie == ev->Cookie;
            });
            if (it != Sessions.end()) {
                if (it->Attempt) {
                    // Negotiated requesters can retry from their durable checkpoint.
                    DropSession(it);
                } else {
                    Send(it->Worker, new TEvents::TEvPoisonPill);
                    it->Worker = {};
                    it->State = ESessionState::Expired;
                }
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
                DropSessions([&](const TSession& session) {
                    return session.Cookie == ev->Cookie && session.State == ESessionState::Offered;
                });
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
            const bool sessionRequest = action != NKikimrBlobStorage::FullSyncPage || evInfo.Record.HasSessionAttempt();
            if (sessionRequest && (!evInfo.Record.GetSessionAttempt() ||
                    (evInfo.Event->Sender.NodeId() != SelfId().NodeId() && !evInfo.Event->InterconnectSession))) {
                RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
                return;
            }
            const bool initial = evInfo.Event->Get()->IsInitial();
            if (initial && action != NKikimrBlobStorage::FullSyncWaitForLog) {
                if (action == NKikimrBlobStorage::FullSyncOpen && evInfo.Protocol == NKikimrBlobStorage::UnorderedData) {
                    return OpenSession(evInfo);
                }
                if (AnyOf(PendingFullSyncs, [&](const auto& item) {
                        return item.second.EventInfo.SourceVDisk.SameExceptGeneration(evInfo.SourceVDisk);
                    })) {
                    return RespondWithErroneousStatus(evInfo, {}, NKikimrProto::BLOCKED);
                }
            }
            switch (action) {
                case NKikimrBlobStorage::FullSyncOpen:
                    if (initial && evInfo.Protocol == NKikimrBlobStorage::Legacy) {
                        return ReserveFullSync(std::move(evInfo));
                    }
                    break;
                case NKikimrBlobStorage::FullSyncAccept:
                    if (auto it = FindSession(evInfo);
                            initial && it != Sessions.end() && it->State == ESessionState::Offered) {
                        return ReserveFullSync(std::move(evInfo), &*it);
                    }
                    break;
                case NKikimrBlobStorage::FullSyncPage:
                    return HandlePage(evInfo);
                case NKikimrBlobStorage::FullSyncWaitForLog:
                    if (auto it = FindSession(evInfo); it != Sessions.end() && it->ReadAfter && !it->LogWait &&
                            (it->State == ESessionState::Scanning || it->State == ESessionState::Tail) &&
                            evInfo.ClientSyncState.SyncedLsn >= it->SyncState.SyncedLsn) {
                        it->LogWait = evInfo.Event;
                        Send(SyncLogActorId, NActors::NewEvent<NSyncLog::TEvSyncLogWatch>(evInfo.ClientSyncState.SyncedLsn, true), 0, it->Cookie);
                        return;
                    }
                    break;
                default:
                    break;
            }
            RespondWithErroneousStatus(evInfo, {}, NKikimrProto::ERROR);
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
                    Y_ABORT_UNLESS(session != Sessions.end() && session->State == ESessionState::Reserving);
                    DropSessions([&](const TSession& other) {
                        return other.Key == session->Key && other.Cookie != session->Cookie &&
                                other.State != ESessionState::Offered;
                    });
                    session->SyncState = pending.SyncState;
                    if (session->ReadAfter) {
                        auto* ready = MakeResult(evInfo, NKikimrProto::OK);
                        ready->Record.SetSessionReady(session->Attempt);
                        SyncStateFromSyncState(session->SyncState, ready->Record.MutableSyncState());
                        SendSessionResult(*session, evInfo.Event->GetChannel(), ready);
                    }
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
            hFunc(NSyncLog::TEvSyncLogChanged, Handle)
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
