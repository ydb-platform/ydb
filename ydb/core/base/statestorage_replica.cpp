#include "statestorage_impl.h"
#include "tabletid.h"
#include "appdata.h"
#include "tablet.h"

#include <ydb/library/services/services.pb.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <util/generic/map.h>
#include <util/generic/hash_set.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::STATESTORAGE

namespace NKikimr {

class TStateStorageReplica : public TActorBootstrapped<TStateStorageReplica> {
    TIntrusivePtr<TStateStorageInfo> Info;
    const ui32 ReplicaIndex;

    struct TTabletState {
        enum ETabletState {
            Unknown,
            Normal,
            Locked,
        };
    };

    struct TFollowerEntryInfo {
        /**
         * The follower ID for this follower.
         *
         * @warning There are some situations, when this value is not known.
         *          For example, this may happen, if the given follower is running
         *          on an older node, which does not support reporting follower IDs.
         */
        TEvStateStorage::TEvInfo::TFollowerIdHolder FollowerId;

        TActorId FollowerSys;
        TActorId FollowerTablet;
        bool Candidate = false;

        TFollowerEntryInfo() = default;
        TFollowerEntryInfo(
            TEvStateStorage::TEvInfo::TFollowerIdHolder followerId,
            const TActorId& sys,
            const TActorId& tablet,
            bool candidate
        )
            : FollowerId(followerId)
            , FollowerSys(sys)
            , FollowerTablet(tablet)
            , Candidate(candidate)
        {}
    };

    struct TEntry {
        TTabletState::ETabletState TabletState;
        TActorId CurrentLeader;
        TActorId CurrentLeaderTablet;
        TActorId CurrentGuardian;
        ui32 CurrentGeneration;
        ui32 CurrentStep;
        ui64 LockedFrom;

        TMap<TActorId, TFollowerEntryInfo> Followers; // guardian -> follower actors

        TEntry()
            : TabletState(TTabletState::Unknown)
            , CurrentGeneration(0)
            , CurrentStep(0)
            , LockedFrom(0)
        {}
    };

    typedef TMap<ui64, TEntry> TTablets;
    TTablets Tablets;

    TMap<ui32, std::map<ui64, ui64>> FollowerIndex; // node, tablet, refcounter

    ui64 Signature() const {
        return SelfId().LocalId();
    }

    template<typename TEv>
    bool CheckSignature(const TEv *msg) const {
        const bool ok = msg->Record.HasSignature() && msg->Record.GetSignature() == Signature();
        return ok;
    }

    void NotifyWithTabletInfo(const TActorId &recp, ui64 tabletId, ui64 cookie, const TEntry *entry) {
        THolder<TEvStateStorage::TEvReplicaInfo> msg;
        if (entry && entry->CurrentLeader) {
            const bool locked = (entry->TabletState == TTabletState::Locked);
            auto now = TActivationContext::Now();

            const ui64 lockedFor = (locked && (now.MicroSeconds() > entry->LockedFrom)) ? (now.MicroSeconds() - entry->LockedFrom) : 0;
            msg.Reset(
                new TEvStateStorage::TEvReplicaInfo(
                    tabletId,
                    entry->CurrentLeader,
                    entry->CurrentLeaderTablet,
                    entry->CurrentGeneration,
                    entry->CurrentStep,
                    locked,
                    lockedFor,
                    Info ? Info->ClusterStateGeneration : 0,
                    Info ? Info->ClusterStateGuid : 0
                )
            );

            if (entry->Followers.size()) {
                // NOTE: The Follower, FollowerTablet and FollowerCandidate fields
                //       are deprecated and will be removed from the API at some point.
                //       The new code should use the FollowerInfo field instead.
                //       For now, both the new field and the old fields are populated
                //       to allow old nodes to handle messages from the new code.
                //
                msg->Record.MutableFollowerInfo()->Reserve(entry->Followers.size());

                // TODO: Remove the code, which populated the old deprecated fields
                msg->Record.MutableFollowerTablet()->Reserve(entry->Followers.size());
                msg->Record.MutableFollower()->Reserve(entry->Followers.size());

                for (const auto& [key, followerInfo] : entry->Followers) {
                    auto followerInfoRecord = msg->Record.AddFollowerInfo();

                    ActorIdToProto(followerInfo.FollowerSys, followerInfoRecord->MutableFollower());
                    followerInfoRecord->SetIsCandidate(followerInfo.Candidate);

                    if (!followerInfo.Candidate) {
                        ActorIdToProto(followerInfo.FollowerTablet, followerInfoRecord->MutableFollowerTablet());
                    }

                    if (followerInfo.FollowerId.Defined()) {
                        followerInfoRecord->SetFollowerId(followerInfo.FollowerId.Get());
                    }

                    // TODO: Remove the code, which populated the old deprecated fields
                    if (followerInfo.Candidate) {
                        ActorIdToProto(followerInfo.FollowerSys, msg->Record.AddFollowerCandidates());
                    } else {
                        ActorIdToProto(followerInfo.FollowerSys, msg->Record.AddFollower());
                        ActorIdToProto(followerInfo.FollowerTablet, msg->Record.AddFollowerTablet());
                    }
                }
            }
        } else {
            // FIXME: change to NODATA in a future version
            msg.Reset(new TEvStateStorage::TEvReplicaInfo(tabletId, NKikimrProto::ERROR, Info ? Info->ClusterStateGeneration : 0, Info ? Info->ClusterStateGuid : 0));
        }
        msg->Record.SetCookie(cookie);
        msg->Record.SetSignature(Signature());
        msg->Record.SetConfigContentHash(Info->ContentHash());
        Send(recp, msg.Release());
    }

    void ReplyWithStatus(const TActorId &recp, ui64 tabletId, ui64 cookie, NKikimrProto::EReplyStatus status) {
        THolder<TEvStateStorage::TEvReplicaInfo> msg(new TEvStateStorage::TEvReplicaInfo(tabletId, status, Info ? Info->ClusterStateGeneration : 0, Info ? Info->ClusterStateGuid : 0));
        msg->Record.SetCookie(cookie);
        msg->Record.SetSignature(Signature());
        msg->Record.SetConfigContentHash(Info->ContentHash());
        Send(recp, msg.Release());
    }

    bool EraseFollowerAndNotify(ui64 tabletId, TEntry &tabletEntry, TActorId followerGuardian) {
        if (!tabletEntry.Followers.erase(followerGuardian))
            return false;

        if (tabletEntry.CurrentGuardian)
            NotifyWithTabletInfo(followerGuardian, tabletId, 0, &tabletEntry);

        return true;
    }

    void ForgetFollower(ui64 tabletId, TActorId followerGuardian) {
        auto tabletIt = Tablets.find(tabletId);
        if (tabletIt == Tablets.end())
            return;

        const bool erased = EraseFollowerAndNotify(tabletId, tabletIt->second, followerGuardian);
        if (!erased)
            return;

        const ui32 followerNodeId = followerGuardian.NodeId();
        auto *followerIndex = FollowerIndex.FindPtr(followerNodeId);
        if (followerIndex == nullptr)
            return;

        auto it = followerIndex->find(tabletId);
        if (it == followerIndex->end())
            return;

        if (--it->second == 0)
            followerIndex->erase(it);
    }

    void PassAway() override {
        const ui32 selfNode = SelfId().NodeId();
        THashSet<ui32> nodesToUnsubscribe;

        for (auto &xpair : Tablets) {
            const auto &entry = xpair.second;

            if (entry.CurrentGuardian)
                Send(entry.CurrentGuardian, new TEvStateStorage::TEvReplicaShutdown());

            for (auto &spair : entry.Followers) {
                const TActorId followerGuardian = spair.first;
                if (followerGuardian.NodeId() != selfNode)
                    nodesToUnsubscribe.insert(followerGuardian.NodeId());
                Send(followerGuardian, new TEvStateStorage::TEvReplicaShutdown());
            }
        }

        for (ui32 xnode : nodesToUnsubscribe) {
            Send(TActivationContext::InterconnectProxy(xnode), new TEvents::TEvUnsubscribe());
        }

        TActor::PassAway();
    }

    void Handle(TEvStateStorage::TEvReplicaLookup::TPtr &ev) {
        TEvStateStorage::TEvReplicaLookup *msg = ev->Get();
        YDB_LOG_DEBUG("Replica::Handle",
            {"ev", msg->ToString()});

        const ui64 tabletId = msg->Record.GetTabletID();
        if (!CheckConfigVersion(ev->Sender, msg)) {
            return ReplyWithStatus(ev->Sender, tabletId, msg->Record.GetCookie(), NKikimrProto::ERROR);
        }
        TTablets::const_iterator it = Tablets.find(msg->Record.GetTabletID());
        if (it != Tablets.end())
            NotifyWithTabletInfo(ev->Sender, it->first, msg->Record.GetCookie(), &it->second);
        else
            NotifyWithTabletInfo(ev->Sender, tabletId, msg->Record.GetCookie(), nullptr);
    }

    void Handle(TEvStateStorage::TEvReplicaDumpRequest::TPtr &ev) {
        TAutoPtr<TEvStateStorage::TEvReplicaDump> dump = new TEvStateStorage::TEvReplicaDump();
        for (const auto &it : Tablets) {
            NKikimrStateStorage::TEvInfo& info = *dump->Record.AddInfo();
            info.SetTabletID(it.first);
            info.SetCurrentGeneration(it.second.CurrentGeneration);
            info.SetCurrentStep(it.second.CurrentStep);
            ActorIdToProto(it.second.CurrentLeader, info.MutableCurrentLeader());
            ActorIdToProto(it.second.CurrentLeaderTablet, info.MutableCurrentLeaderTablet());
            if (it.second.TabletState == TTabletState::Locked) {
                info.SetLockedFor(TActivationContext::Now().MicroSeconds() - it.second.LockedFrom);
            }
        }
        Send(ev->Sender, dump.Release(), 0, ev->Cookie);
    }

    void Handle(TEvStateStorage::TEvReplicaUpdate::TPtr &ev) {
        TEvStateStorage::TEvReplicaUpdate *msg = ev->Get();
        YDB_LOG_DEBUG("Replica::Handle",
            {"ev", msg->ToString()});

        const ui64 tabletId = msg->Record.GetTabletID();
        if (!CheckConfigVersion(ev->Sender, msg)) {
            return ReplyWithStatus(ev->Sender, tabletId, msg->Record.GetCookie(), NKikimrProto::ERROR);
        }
        TEntry *x = nullptr;
        auto tabletIt = Tablets.find(tabletId);
        if (tabletIt != Tablets.end())
            x = &tabletIt->second;

        const TActorId proposedLeader = ActorIdFromProto(msg->Record.GetProposedLeader());
        const ui32 proposedGeneration = msg->Record.GetProposedGeneration();
        const ui32 proposedStep = msg->Record.GetProposedStep();

        const bool allow = CheckSignature(msg) &&
            (!x
                || (proposedGeneration > x->CurrentGeneration)
                || (proposedGeneration == x->CurrentGeneration && proposedLeader == x->CurrentLeader && proposedStep >= x->CurrentStep)
            );

        if (allow) {
            if (tabletIt == Tablets.end())
                tabletIt = Tablets.insert(std::make_pair(tabletId, TEntry())).first;
            x = &tabletIt->second;

            if (x->CurrentLeader && proposedLeader != x->CurrentLeader)
                Send(x->CurrentLeader, new TEvStateStorage::TEvReplicaLeaderDemoted(tabletId, Signature()));

            x->CurrentGeneration = proposedGeneration;
            x->CurrentStep = proposedStep;
            x->CurrentLeader = proposedLeader;

            if (msg->Record.HasProposedLeaderTablet())
                x->CurrentLeaderTablet = ActorIdFromProto(msg->Record.GetProposedLeaderTablet());

            if (msg->Record.GetIsGuardian())
                x->CurrentGuardian = ev->Sender;

            x->TabletState = TTabletState::Normal;
            x->LockedFrom = 0;
        }

        NotifyWithTabletInfo(ev->Sender, tabletId, msg->Record.GetCookie(), x);
    }

    void Handle(TEvStateStorage::TEvReplicaCleanup::TPtr &ev) {
        const auto &record = ev->Get()->Record;
        YDB_LOG_DEBUG("Replica::Handle",
            {"ev", ev->Get()->ToString()});
        const ui64 tabletId = record.GetTabletID();
        const TActorId proposedLeader = ActorIdFromProto(record.GetProposedLeader());

        if (!CheckConfigVersion(ev->Sender, ev->Get())) {
            return;
        }

        auto tabletIt = Tablets.find(tabletId);
        if (tabletIt == Tablets.end() || tabletIt->second.CurrentLeader != proposedLeader)
            return;

        if (tabletIt->second.Followers) {
            YDB_LOG_ERROR("Trying to cleanup entry with attached followers. Suspicious!",
                {"tabletId", tabletId});
            return;
        }

        Tablets.erase(tabletIt);
        // do not reply anything
    }

    void Handle(TEvStateStorage::TEvReplicaDelete::TPtr &ev) {
        TEvStateStorage::TEvReplicaDelete *msg = ev->Get();
        YDB_LOG_DEBUG("Replica::Handle",
            {"ev", msg->ToString()});
        const ui64 tabletId = msg->Record.GetTabletID();

        if (!CheckConfigVersion(ev->Sender, msg)) {
            return ReplyWithStatus(ev->Sender, tabletId, 0, NKikimrProto::ERROR);
        }

        auto tabletIt = Tablets.find(tabletId);
        if (tabletIt == Tablets.end()) {
            ReplyWithStatus(ev->Sender, tabletId, 0/*msg->Record.GetCookie()*/, NKikimrProto::ALREADY);
            return;
        }

        for (auto &sp : tabletIt->second.Followers) {
            const ui32 followerNodeId = sp.first.NodeId();
            if (auto *x = FollowerIndex.FindPtr(followerNodeId))
                x->erase(tabletId);
        }

        Tablets.erase(tabletIt);
        ReplyWithStatus(ev->Sender, tabletId, 0/*msg->Record.GetCookie()*/, NKikimrProto::OK);
    }

    bool CheckConfigVersion(const TActorId &sender, const auto *msg) {
        ui64 msgGeneration = msg->Record.GetClusterStateGeneration();
        ui64 msgGuid = msg->Record.GetClusterStateGuid();
        Y_ABORT_UNLESS(Info);
        if (Info->ClusterStateGeneration < msgGeneration || (Info->ClusterStateGeneration == msgGeneration && Info->ClusterStateGuid != msgGuid)) {
            YDB_LOG_DEBUG("Replica TEvNodeWardenNotifyConfigMismatch",
                {"clusterStateGeneration", Info->ClusterStateGeneration},
                {"msgGeneration", msgGeneration},
                {"clusterStateGuid", Info->ClusterStateGuid},
                {"msgGuid", msgGuid});
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                new NStorage::TEvNodeWardenNotifyConfigMismatch(sender.NodeId(), msgGeneration, msgGuid));
        }
        return Info->ClusterStateGeneration || msgGeneration || Info->ClusterStateGuid == msgGuid;
    }

    void Handle(TEvStateStorage::TEvReplicaLock::TPtr &ev) {
        TEvStateStorage::TEvReplicaLock *msg = ev->Get();
        YDB_LOG_DEBUG("Replica::Handle",
            {"ev", msg->ToString()});
        const ui64 tabletId = msg->Record.GetTabletID();
        const TActorId &sender = ev->Sender;

        if (!CheckConfigVersion(sender, msg)) {
            return ReplyWithStatus(sender, tabletId, msg->Record.GetCookie(), NKikimrProto::ERROR);
        }

        if (CheckSignature(msg)) {
            TEntry &x = Tablets[tabletId];

            const ui32 proposedGeneration = msg->Record.GetProposedGeneration();
            const TActorId proposedLeader = ActorIdFromProto(msg->Record.GetProposedLeader());

            const bool allow = (proposedGeneration > x.CurrentGeneration
                || (x.TabletState == TTabletState::Locked && proposedGeneration == x.CurrentGeneration && proposedLeader == x.CurrentLeader));

            if (allow) {
                if (x.CurrentLeader && proposedLeader != x.CurrentLeader)
                    Send(x.CurrentLeader, new TEvStateStorage::TEvReplicaLeaderDemoted(tabletId, Signature()));

                x.CurrentGeneration = proposedGeneration;
                x.CurrentStep = 0;
                x.CurrentLeader = proposedLeader;
                x.CurrentLeaderTablet = TActorId();
                x.CurrentGuardian = TActorId();
                x.TabletState = TTabletState::Locked;
                x.LockedFrom = TActivationContext::Now().MicroSeconds();
            }

            NotifyWithTabletInfo(sender, tabletId, msg->Record.GetCookie(), &x);
        } else {
            NotifyWithTabletInfo(sender, tabletId, msg->Record.GetCookie(), nullptr);
        }
    }

    void Handle(TEvStateStorage::TEvReplicaRegFollower::TPtr &ev) {
        const NKikimrStateStorage::TEvRegisterFollower &record = ev->Get()->Record;

        YDB_LOG_DEBUG("Replica::Handle received TEvReplicaRegFollower",
            {"tabletId", record.GetTabletID()},
            {"followerId", ((record.HasFollowerId()) ? ToString(record.GetFollowerId()) : "UNSET")},
            {"followerActorId", record.GetFollower()},
            {"followerTabletActorId", record.GetFollowerTablet()});

        CheckConfigVersion(ev->Sender, ev->Get());
        const ui64 tabletId = record.GetTabletID();
        TEntry &x = Tablets[tabletId]; // could lead to creation of zombie entries when follower exist w/o leader so we must filter on info

        const TEvStateStorage::TEvInfo::TFollowerIdHolder followerId =
            (record.HasFollowerId())
                ? TEvStateStorage::TEvInfo::TFollowerIdHolder(record.GetFollowerId())
                : TEvStateStorage::TEvInfo::TFollowerIdHolder();

        const TActorId follower = ActorIdFromProto(record.GetFollower());
        const TActorId tablet = ActorIdFromProto(record.GetFollowerTablet());
        const bool isCandidate = record.HasCandidate() && record.GetCandidate();

        auto insIt = x.Followers.emplace(ev->Sender, TFollowerEntryInfo(followerId, follower, tablet, isCandidate));
        TFollowerEntryInfo &followerInfo = insIt.first->second;
        bool hasChanges = insIt.second;

        if (insIt.second == false) { // already known
            Y_ABORT_UNLESS(insIt.first->second.FollowerSys == follower);

            hasChanges =
                (followerInfo.FollowerId != followerId)
                || (followerInfo.FollowerTablet != tablet)
                || (followerInfo.Candidate != isCandidate);

            if (hasChanges) {
                followerInfo.FollowerId = followerId;
                followerInfo.Candidate = isCandidate;
                followerInfo.FollowerTablet = tablet;
            }
        } else { // new entry
            auto indIt = FollowerIndex[follower.NodeId()].insert(std::make_pair(tabletId, 1));
            if (indIt.second == false)
                ++indIt.first->second;
        }

        // Acknowledge updates and retries as well as new registrations. The
        // guardian also uses the ping to clear its missing-replica status.
        Send(ev->Sender, // ping replica guardian, not tablet as follower could be promoted to leader
            new TEvTablet::TEvPing(tabletId, 0),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession,
            tabletId);

        if (hasChanges && x.CurrentGuardian)
            NotifyWithTabletInfo(x.CurrentGuardian, tabletId, 0, &x);
    }

    void Handle(TEvStateStorage::TEvReplicaUnregFollower::TPtr &ev) {
        const NKikimrStateStorage::TEvUnregisterFollower &record = ev->Get()->Record;

        YDB_LOG_DEBUG("Replica::Handle received TEvReplicaUnregFollower",
            {"tabletId", record.GetTabletID()},
            {"followerId", ((record.HasFollowerId()) ? ToString(record.GetFollowerId()) : "UNSET")},
            {"followerActorId", record.GetFollower()});

        const ui64 tabletId = record.GetTabletID();
        CheckConfigVersion(ev->Sender, ev->Get());
        ForgetFollower(tabletId, ev->Sender);
    }

    void Handle(TEvents::TEvUndelivered::TPtr &ev) {
        const ui64 tabletId = ev->Cookie;
        ForgetFollower(tabletId, ev->Sender);
    }

    void Handle(TEvents::TEvPing::TPtr &ev) {
        Send(ev->Sender, new TEvents::TEvPong());
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
        const ui32 nodeId = ev->Get()->NodeId;

        auto *followerIndex = FollowerIndex.FindPtr(nodeId);
        if (followerIndex == nullptr)
            return;

        for (const auto &xpair : *followerIndex) {
            const ui64 tabletId = xpair.first;

            if (auto *x = Tablets.FindPtr(tabletId)) {
                bool changed = false;

                for (auto it = x->Followers.begin(); it != x->Followers.end();) {
                    if (it->first.NodeId() == nodeId) {
                        changed = true;
                        it = x->Followers.erase(it);
                    }
                    else
                        ++it;
                }

                if (changed && x->CurrentGuardian)
                    NotifyWithTabletInfo(x->CurrentGuardian, tabletId, 0, x);
            }
        }

        followerIndex->clear();
    }

    void Handle(TEvStateStorage::TEvUpdateGroupConfig::TPtr ev) {
        Info = ev->Get()->GroupConfig;
        Y_ABORT_UNLESS(!ev->Get()->BoardConfig);
        Y_ABORT_UNLESS(!ev->Get()->SchemeBoardConfig);
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SS_REPLICA;
    }

    TStateStorageReplica(const TIntrusivePtr<TStateStorageInfo> &info, ui32 replicaIndex)
        : Info(info)
        , ReplicaIndex(replicaIndex)
    {
        Y_UNUSED(ReplicaIndex);
    }

    void Bootstrap() {
        auto localNodeId = SelfId().NodeId();
        auto whiteboardId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(localNodeId);
        Send(whiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddRole("StateStorage"));
        Become(&TThis::StateInit);
    }

    STATEFN(StateInit) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaLookup, Handle);
            hFunc(TEvStateStorage::TEvReplicaDumpRequest, Handle);
            hFunc(TEvStateStorage::TEvReplicaUpdate, Handle);
            hFunc(TEvStateStorage::TEvReplicaLock, Handle);
            hFunc(TEvStateStorage::TEvReplicaRegFollower, Handle);
            hFunc(TEvStateStorage::TEvReplicaUnregFollower, Handle);
            hFunc(TEvStateStorage::TEvReplicaDelete, Handle);
            hFunc(TEvStateStorage::TEvReplicaCleanup, Handle);
            hFunc(TEvents::TEvPing, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
            hFunc(TEvStateStorage::TEvUpdateGroupConfig, Handle);

            default:
                YDB_LOG_WARN("Replica::StateInit unexpected event",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString()});
                break;
        }
    }
};

IActor* CreateStateStorageReplica(const TIntrusivePtr<TStateStorageInfo> &info, ui32 replicaIndex) {
    return new TStateStorageReplica(info, replicaIndex);
}

}
