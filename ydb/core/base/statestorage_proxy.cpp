#include "statestorage_impl.h"
#include "tabletid.h"

#include <ydb/library/services/services.pb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <util/digest/city.h>
#include <util/generic/xrange.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::STATESTORAGE

namespace NKikimr {

// make configurable, here is no sense in too low ttl
const static ui64 StateStorageRequestTimeout = 30 * 1000 * 1000;


/**
 * Convert a map of TFollowerInfo objects (keyed by the ActorId)
 * to a flat vector of TFollowerInfo objects.
 *
 * @param[in] followerInfoMap The map to convert
 *
 * @return The corresponding vector with TFollowerInfo objects.
 */
TVector<TEvStateStorage::TEvInfo::TFollowerInfo> GetFollowersAsVector(
    const TMap<TActorId, TEvStateStorage::TEvInfo::TFollowerInfo>& followerInfoMap
) {
    TVector<TEvStateStorage::TEvInfo::TFollowerInfo> result;
    result.reserve(followerInfoMap.size());

    for (const auto& [key, followerInfo] : followerInfoMap) {
        result.emplace_back(followerInfo);
    }

    return result;
}


class TStateStorageProxyRequest : public TActor<TStateStorageProxyRequest> {
    TIntrusivePtr<TStateStorageInfo> Info;

    const bool UseInterconnectSubscribes;
    ui64 TabletID;
    ui64 Cookie;
    TEvStateStorage::TProxyOptions ProxyOptions;
    ui32 SuggestedGeneration;
    ui32 SuggestedStep;
    TActorId SuggestedLeader;
    TActorId SuggestedLeaderTablet;
    TActorId Source;
    ui64 SourceCookie = 0;

    ui32 Replicas;
    THolder<TStateStorageInfo::TSelection> ReplicaSelection;
    TEvStateStorage::TSignature Signature;
    THashSet<TActorId> UndeliveredReplicas;
    THashSet<TActorId> ReplySenders;
    TVector<TActorId> ReplyTo;

    TStateStorageInfo::TSelection::EStatus ReplyStatus;
    // Used only to decide whether to send a signature update on timeout.
    ui32 RepliesAfterReply;
    ui32 NoDataReplies;

    TActorId ReplyLeader;
    TActorId ReplyLeaderTablet;
    ui32 LeaderTabletVotes = 0;
    TMap<TActorId, ui32> ConflictingTabletVotes;
    ui32 ReplyGeneration;
    ui32 ReplyStep;
    bool ReplyLocked;
    ui64 ReplyLockedFor;

    TMap<TActorId, TEvStateStorage::TEvInfo::TFollowerInfo> Followers;

    const ui32 RingGroupIndex;
    bool NotifyRingGroupProxy;

    ui32 RepliedReplicasCount() const {
        // Each actual replica reply carries a signature, regardless of its status.
        return Signature.Size();
    }

    ui32 AccountedReplicasCount() const {
        // A late reply moves the replica from UndeliveredReplicas to Signature.
        return RepliedReplicasCount() + UndeliveredReplicas.size();
    }

    ui32 Majority() const {
        return Replicas / 2 + 1;
    }

    void SelectRequestReplicas(TStateStorageInfo *info) {
        THolder<TStateStorageInfo::TSelection> selection(new TStateStorageInfo::TSelection());
        info->SelectReplicas(TabletID, selection.Get(), RingGroupIndex);
        Replicas = selection->Sz;
        ReplicaSelection = std::move(selection);
    }

    template<typename T>
    void SendRequest(const T &op) {
        Y_ABORT_UNLESS(ReplicaSelection && ReplicaSelection->SelectedReplicas && ReplicaSelection->Sz);

        const ui32 sendFlags = IEventHandle::FlagTrackDelivery | (UseInterconnectSubscribes ? IEventHandle::FlagSubscribeOnSession : 0);
        // A service replies from its concrete actor ID. On a shared node
        // the sender alone cannot distinguish which service we contacted.
        THashMap<ui32, ui32> replicasPerNode;
        for (const auto& replica : *ReplicaSelection) {
            ++replicasPerNode[replica.NodeId()];
        }
        ReplyTo.reserve(Replicas);
        for (ui64 cookie = 0; cookie < ReplicaSelection->Sz; ++cookie) {
            const auto replicaId = ReplicaSelection->SelectedReplicas[cookie];
            const bool needsAlias = replicaId.IsService() && replicasPerNode[replicaId.NodeId()] > 1;
            ReplyTo.push_back(needsAlias ? RegisterAlias() : SelfId());
            TActorIdentity(ReplyTo.back()).Send(replicaId, op(cookie, replicaId), sendFlags, cookie);
        }
    }

    void PassAway() override {
        if (UseInterconnectSubscribes && ReplicaSelection) {
            const ui32 selfNode = SelfId().NodeId();
            for (ui32 i = 0; i < ReplicaSelection->Sz; ++i) {
                const ui32 node = ReplicaSelection->SelectedReplicas[i].NodeId();
                if (node != selfNode) {
                    TActorIdentity(ReplyTo[i]).Send(TActivationContext::InterconnectProxy(node), new TEvents::TEvUnsubscribe());
                }
            }
        }
        if (NotifyRingGroupProxy)
            Send(Source, new TEvStateStorage::TEvRingGroupPassAway(), 0, SourceCookie);
        TActor::PassAway();
    }

    void Reply(NKikimrProto::EReplyStatus status) {
        auto* msg = new TEvStateStorage::TEvInfo(
            status,
            TabletID,
            Cookie,
            ReplyLeader,
            ReplyLeaderTablet,
            ReplyGeneration,
            ReplyStep,
            ReplyLocked,
            ReplyLockedFor,
            Signature,
            GetFollowersAsVector(Followers)
        );
        msg->ClusterStateGeneration = Info->ClusterStateGeneration;
        msg->ClusterStateGuid = Info->ClusterStateGuid;
        Send(Source, msg, 0, SourceCookie);
    }

    void ReplyAndDie(NKikimrProto::EReplyStatus status) {
        Reply(status);
        PassAway();
    }

    void ReplyAndSig(NKikimrProto::EReplyStatus status) {
        Reply(status);
        if (ProxyOptions.SigWaitMode == ProxyOptions.SigAsync && AccountedReplicasCount() != Replicas)
            Become(&TThis::StateUpdateSig);
        else
            PassAway();
    }

    struct TCloneUpdateEventOp {
        const TEvStateStorage::TEvUpdate * const Ev;
        const bool UpdateLeaderTablet;
        ui64 ClusterStateGeneration;
        ui64 ClusterStateGuid;

        TCloneUpdateEventOp(const TEvStateStorage::TEvUpdate *ev, ui64 clusterStateGeneration, ui64 clusterStateGuid)
            : Ev(ev)
            , UpdateLeaderTablet(!!ev->ProposedLeaderTablet)
            , ClusterStateGeneration(clusterStateGeneration)
            , ClusterStateGuid(clusterStateGuid)
        {}

        IEventBase* operator()(ui64 cookie, TActorId replicaId) const {
            THolder<TEvStateStorage::TEvReplicaUpdate> req(new TEvStateStorage::TEvReplicaUpdate());
            req->Record.SetSignature(Ev->Signature.GetReplicaSignature(replicaId));
            req->Record.SetTabletID(Ev->TabletID);
            req->Record.SetClusterStateGeneration(ClusterStateGeneration);
            req->Record.SetClusterStateGuid(ClusterStateGuid);
            ActorIdToProto(Ev->ProposedLeader, req->Record.MutableProposedLeader());

            if (UpdateLeaderTablet)
                ActorIdToProto(Ev->ProposedLeaderTablet, req->Record.MutableProposedLeaderTablet());

            req->Record.SetProposedGeneration(Ev->ProposedGeneration);
            req->Record.SetProposedStep(Ev->ProposedStep);
            req->Record.SetCookie(cookie);
            return req.Release();
        }
    };

    struct TCloneLockEventOp {
        const TEvStateStorage::TEvLock * const Ev;
        ui64 ClusterStateGeneration;
        ui64 ClusterStateGuid;

        TCloneLockEventOp(const TEvStateStorage::TEvLock *ev, ui64 clusterStateGeneration, ui64 clusterStateGuid)
            : Ev(ev)
            , ClusterStateGeneration(clusterStateGeneration)
            , ClusterStateGuid(clusterStateGuid)
        {}

        IEventBase* operator()(ui64 cookie, TActorId replicaId) const {
            THolder<TEvStateStorage::TEvReplicaLock> req(new TEvStateStorage::TEvReplicaLock());
            req->Record.SetSignature(Ev->Signature.GetReplicaSignature(replicaId));
            req->Record.SetTabletID(Ev->TabletID);
            req->Record.SetClusterStateGeneration(ClusterStateGeneration);
            req->Record.SetClusterStateGuid(ClusterStateGuid);
            ActorIdToProto(Ev->ProposedLeader, req->Record.MutableProposedLeader());
            req->Record.SetProposedGeneration(Ev->ProposedGeneration);
            req->Record.SetCookie(cookie);

            return req.Release();
        }
    };

    void MergeNodeError(ui32 node) {
        for (ui32 cookie = 0; cookie < ReplicaSelection->Sz; ++cookie) {
            auto replicaId = ReplicaSelection->SelectedReplicas[cookie];
            if (replicaId.NodeId() == node)
                MergeConnectionError(cookie);
        }
    }

    void MergeConnectionError(ui64 cookie) {
        Y_ABORT_UNLESS(cookie < Replicas);
        auto replicaId = ReplicaSelection->SelectedReplicas[cookie];
        if (!Signature.HasReplicaSignature(replicaId) && UndeliveredReplicas.insert(replicaId).second) {
            ReplicaSelection->MergeReply(TStateStorageInfo::TSelection::StatusUnavailable, &ReplyStatus, cookie, false);
        }
    }

    enum class EReplyPhase { Initial, Signatures };

    bool CheckConfigVersion(TActorId &sender, TEvStateStorage::TEvReplicaInfo *ev, EReplyPhase phase) {
        const auto &record = ev->Record;
        const ui64 clusterStateGeneration = record.GetClusterStateGeneration();
        const ui64 clusterStateGuid = record.GetClusterStateGuid();
        if (Info->ClusterStateGeneration < clusterStateGeneration ||
            (Info->ClusterStateGeneration == clusterStateGeneration && Info->ClusterStateGuid != clusterStateGuid)) {
            YDB_LOG_DEBUG("StateStorageProxy TEvNodeWardenNotifyConfigMismatch",
                {"clusterStateGeneration", Info->ClusterStateGeneration},
                {"msgGeneration", clusterStateGeneration},
                {"clusterStateGuid", Info->ClusterStateGuid},
                {"msgGuid", clusterStateGuid});
            if (NotifyRingGroupProxy) {
                Send(Source, new TEvStateStorage::TEvConfigVersionInfo(clusterStateGeneration, clusterStateGuid), 0, SourceCookie);
            }
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                new NStorage::TEvNodeWardenNotifyConfigMismatch(sender.NodeId(), clusterStateGeneration, clusterStateGuid));
            // The signature phase starts only after TEvInfo has been sent.
            if (phase == EReplyPhase::Initial) {
                Reply(NKikimrProto::ERROR);
            }
            PassAway();
            return false;
        }
        return true;
    }

    bool ValidateReply(TEvStateStorage::TEvReplicaInfo::TPtr &reply, EReplyPhase phase) {
        auto& sender = reply->Sender;
        auto* ev = reply->Get();
        const auto &record = ev->Record;
        const auto status = record.GetStatus();
        // An unusable reply is neither a vote for an empty tablet nor a signature.
        // Leave this replica pending so a later valid reply can still count.
        if (!record.HasCookie() || record.GetCookie() >= Replicas || record.GetTabletID() != TabletID ||
                !record.HasStatus() || !record.HasSignature() || record.GetSignature() == Max<ui64>() ||
                (status == NKikimrProto::OK && !ActorIdFromProto(record.GetCurrentLeader())) ||
                (status != NKikimrProto::OK && status != NKikimrProto::ERROR && status != NKikimrProto::NODATA) ||
                (!record.FollowerInfoSize() && record.FollowerSize() != record.FollowerTabletSize())) {
            YDB_LOG_ERROR("StateStorageProxy ignored invalid replica reply",
                {"sender", sender}, {"tabletId", TabletID}, {"cookie", record.GetCookie()}, {"status", (ui32)status});
            return false;
        }
        const auto replica = ReplicaSelection->SelectedReplicas[record.GetCookie()];
        if (reply->Recipient != ReplyTo[record.GetCookie()] || !sender ||
                (replica.IsService() ? sender.NodeId() != replica.NodeId() : sender != replica)
                || Signature.HasReplicaSignature(replica) || !ReplySenders.insert(sender).second) {
            YDB_LOG_ERROR("StateStorageProxy ignored unexpected or duplicate replica reply",
                {"sender", sender}, {"replica", replica}, {"cookie", record.GetCookie()});
            return false;
        }
        return CheckConfigVersion(sender, ev, phase);
    }

    void MergeLeaderTablet(const TActorId& tablet) {
        // A replica may not know the tablet actor yet. Keep that compatible
        // with a single known actor, but never use it to break a tie.
        if (!tablet) {
            return;
        }
        if (ConflictingTabletVotes.empty()) {
            if (!ReplyLeaderTablet || ReplyLeaderTablet == tablet) {
                ReplyLeaderTablet = tablet;
                ++LeaderTabletVotes;
                return;
            }
            // Allocate per-actor counters only on an actual conflict.
            ConflictingTabletVotes[ReplyLeaderTablet] = LeaderTabletVotes;
            if (LeaderTabletVotes < Majority()) {
                ReplyLeaderTablet = {};
            }
        }
        if (++ConflictingTabletVotes[tablet] >= Majority()) {
            ReplyLeaderTablet = tablet;
        }
    }

    TStateStorageInfo::TSelection::EStatus EffectiveReplyStatus() const {
        using TSelection = TStateStorageInfo::TSelection;
        if (ReplyStatus == TSelection::StatusOk && !ConflictingTabletVotes.empty() && !ReplyLeaderTablet) {
            return AccountedReplicasCount() == Replicas ? TSelection::StatusOutdated : TSelection::StatusUnknown;
        }
        return ReplyStatus;
    }

    bool MergeReply(TEvStateStorage::TEvReplicaInfo::TPtr &reply) {
        if (!ValidateReply(reply, EReplyPhase::Initial)) {
            return false;
        }
        const auto &record = reply->Get()->Record;
        const auto status = record.GetStatus();
        const ui64 cookie = record.GetCookie();
        auto replicaId = ReplicaSelection->SelectedReplicas[cookie];

        if (status == NKikimrProto::OK) {
            const ui32 gen = record.GetCurrentGeneration();
            const ui32 step = record.GetCurrentStep();
            const TActorId leader = ActorIdFromProto(record.GetCurrentLeader());

            if (gen < ReplyGeneration || (gen == ReplyGeneration && step < ReplyStep)) {
                ReplicaSelection->MergeReply(TStateStorageInfo::TSelection::StatusOutdated, &ReplyStatus, cookie, false);
            } else {
                const bool reset = gen > ReplyGeneration || step > ReplyStep || leader != ReplyLeader;
                const TActorId replyLeaderTablet = ActorIdFromProto(record.GetCurrentLeaderTablet());

                if (reset) {
                    ReplyStatus = TStateStorageInfo::TSelection::StatusUnknown;
                    ReplyLeader = leader;
                    ReplyGeneration = gen;
                    ReplyStep = step;
                    ReplyLeaderTablet = {};
                    LeaderTabletVotes = 0;
                    ConflictingTabletVotes.clear();
                }
                MergeLeaderTablet(replyLeaderTablet);

                // todo: accurate handling of locked flag
                ReplyLocked = (reset ? false : ReplyLocked) || record.GetLocked();
                ReplyLockedFor = reset ? record.GetLockedFor() : Max(ReplyLockedFor, record.GetLockedFor());

                ReplicaSelection->MergeReply(TStateStorageInfo::TSelection::StatusOk, &ReplyStatus, cookie, reset);
            }
        } else {
            // Legacy replicas use ERROR for an absent tablet, newer ones may use NODATA.
            ++NoDataReplies;
            ReplicaSelection->MergeReply(TStateStorageInfo::TSelection::StatusNoInfo, &ReplyStatus, cookie, false);
        }

        UndeliveredReplicas.erase(replicaId);
        Signature.SetReplicaSignature(replicaId, record.GetSignature());

        // NOTE: The "FollowerInfo" field is preferred: if it is populated,
        //       it should be used. However, it may not be populated, if the message
        //       comes from an older node. In this case, the code should fall back
        //       to using the deprecated "Follower" and "FollowerTablet" fields.
        if (record.FollowerInfoSize() > 0) {
            for (const auto& followerInfo : record.GetFollowerInfo()) {
                // Do not report candidate followers here
                if (followerInfo.GetIsCandidate()) {
                    continue;
                }

                const TActorId follower = ActorIdFromProto(followerInfo.GetFollower());

                Followers.insert_or_assign(
                    follower,
                    TEvStateStorage::TEvInfo::TFollowerInfo(
                        follower,
                        ActorIdFromProto(followerInfo.GetFollowerTablet()),
                        // NOTE: If FollowerId is populated, it must not be zero. If this happens,
                        //       the code below silently drops this value and sets the follower ID
                        //       for this entry to "followerId is not known".
                        //
                        //       If FollowerId is not populated, then the default value of zero
                        //       is also translated to "followerId is not known".
                        TEvStateStorage::TEvInfo::TFollowerIdHolder(followerInfo.GetFollowerId())
                    )
                );
            }
        } else {
            // TODO: Remove this code once Follower and FollowerTablet fields
            //       become fully deprecated and are removed from the API.
            //       For now this code should be here to be able to handle messages
            //       from older nodes, which do not know about the FollowerInfo field.
            for (size_t i = 0; i < record.FollowerSize(); ++i) {
                const TActorId follower = ActorIdFromProto(record.GetFollower(i));

                Followers.insert_or_assign(
                    follower,
                    TEvStateStorage::TEvInfo::TFollowerInfo(
                        follower,
                        ActorIdFromProto(record.GetFollowerTablet(i)),
                        TEvStateStorage::TEvInfo::TFollowerIdHolder() // No follower ID!
                    )
                );
            }
        }
        return true;
    }

    template<typename TEv>
    void PrepareInit(TEv *ev) {
        TabletID = ev->TabletID;
        Cookie = ev->Cookie;
        ProxyOptions = ev->ProxyOptions;
        SelectRequestReplicas(Info.Get());
    }

    // request setup

    void HandleInit(TEvStateStorage::TEvLookup::TPtr &ev) {
        TEvStateStorage::TEvLookup *msg = ev->Get();
        YDB_LOG_DEBUG("ProxyRequest::HandleInit",
            {"ringGroup", RingGroupIndex},
            {"ev", msg->ToString()});
        Source = ev->Sender;
        SourceCookie = ev->Cookie;

        PrepareInit(msg);
        SendRequest([this](ui64 cookie, TActorId /*replica*/) { return new TEvStateStorage::TEvReplicaLookup(TabletID, cookie, Info->ClusterStateGeneration, Info->ClusterStateGuid); });

        Become(&TThis::StateLookup, TDuration::MicroSeconds(StateStorageRequestTimeout), new TEvents::TEvWakeup());
    }

    void HandleInit(TEvStateStorage::TEvUpdate::TPtr &ev) {
        TEvStateStorage::TEvUpdate *msg = ev->Get();
        YDB_LOG_DEBUG("ProxyRequest::HandleInit",
            {"ringGroup", RingGroupIndex},
            {"ev", msg->ToString()});
        Source = ev->Sender;
        SourceCookie = ev->Cookie;

        PrepareInit(msg);

        SuggestedLeader = msg->ProposedLeader;
        SuggestedLeaderTablet = msg->ProposedLeaderTablet;
        SuggestedGeneration = msg->ProposedGeneration;
        SuggestedStep = msg->ProposedStep;

        TCloneUpdateEventOp op(msg, Info->ClusterStateGeneration, Info->ClusterStateGuid);
        SendRequest(op);
        Become(&TThis::StateUpdate, TDuration::MicroSeconds(StateStorageRequestTimeout), new TEvents::TEvWakeup());
    }

    void HandleInit(TEvStateStorage::TEvLock::TPtr &ev) {
        TEvStateStorage::TEvLock *msg = ev->Get();
        YDB_LOG_DEBUG("ProxyRequest::HandleInit",
            {"ringGroup", RingGroupIndex},
            {"ev", msg->ToString()});
        Source = ev->Sender;
        SourceCookie = ev->Cookie;

        PrepareInit(msg);

        SuggestedLeader = msg->ProposedLeader;
        SuggestedGeneration = msg->ProposedGeneration;
        SuggestedStep = 0;

        TCloneLockEventOp op(msg, Info->ClusterStateGeneration, Info->ClusterStateGuid);
        SendRequest(op);
        Become(&TThis::StateUpdate, TDuration::MicroSeconds(StateStorageRequestTimeout), new TEvents::TEvWakeup());
    }

    // lookup handling

    void HandleLookupTimeout() {
        YDB_LOG_DEBUG("ProxyRequest::HandleLookupTimeout");
        switch (EffectiveReplyStatus()) {
        case TStateStorageInfo::TSelection::StatusUnknown:
            ReplyAndDie(NKikimrProto::TIMEOUT);
            return;
        case TStateStorageInfo::TSelection::StatusOk:
            ReplyAndDie(NKikimrProto::OK);
            return;
        case TStateStorageInfo::TSelection::StatusNoInfo:
            ReplyAndDie(NoDataReplies >= Majority() ? NKikimrProto::NODATA : NKikimrProto::TIMEOUT);
            return;
        case TStateStorageInfo::TSelection::StatusOutdated:
            ReplyAndDie(NKikimrProto::RACE);
            return;
        case TStateStorageInfo::TSelection::StatusUnavailable:
            ReplyAndDie(NKikimrProto::ERROR);
            return;
        }
        Y_DEBUG_ABORT_UNLESS(false);
        PassAway();
    }

    void CheckLookupReply() {
        const bool allowReply = ProxyOptions.SigWaitMode == ProxyOptions.SigNone
            || (ProxyOptions.SigWaitMode == ProxyOptions.SigAsync && RepliedReplicasCount() >= Majority())
            || AccountedReplicasCount() == Replicas;

        if (allowReply) {
            switch (EffectiveReplyStatus()) {
            case TStateStorageInfo::TSelection::StatusUnknown:
                return; // not yet ready, do nothing
            case TStateStorageInfo::TSelection::StatusOk:
                ReplyAndSig(NKikimrProto::OK);
                return;
            case TStateStorageInfo::TSelection::StatusNoInfo:
                // StatusNoInfo may include delivery failures. Only actual empty
                // replica replies count towards a negative lookup quorum.
                if (NoDataReplies >= Majority()) {
                    ReplyAndSig(NKikimrProto::NODATA);
                } else if (AccountedReplicasCount() == Replicas) {
                    ReplyAndSig(NKikimrProto::ERROR);
                }
                return;
            case TStateStorageInfo::TSelection::StatusOutdated:
                ReplyAndSig(NKikimrProto::RACE);
                return;
            case TStateStorageInfo::TSelection::StatusUnavailable:
                ReplyAndSig(NKikimrProto::ERROR);
                return;
            }
        }
    }

    void HandleLookup(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleLookup",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        const ui32 node = ev->Get()->NodeId;
        MergeNodeError(node);
        CheckLookupReply();
    }

    void HandleLookup(TEvents::TEvUndelivered::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleLookup",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        MergeConnectionError(ev->Cookie);
        CheckLookupReply();
    }

    void HandleLookup(TEvStateStorage::TEvReplicaInfo::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleLookup",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        if (MergeReply(ev)) {
            CheckLookupReply();
        }
    }

    // update handling

    void HandleUpdateTimeout() {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdateTimeout",
            {"ringGroup", RingGroupIndex});
        switch (EffectiveReplyStatus()) {
        case TStateStorageInfo::TSelection::StatusUnknown:
            ReplyAndDie(NKikimrProto::TIMEOUT);
            return;
        case TStateStorageInfo::TSelection::StatusOk:
            {
                const bool race = (ReplyLeader != SuggestedLeader || ReplyGeneration != SuggestedGeneration);
                const NKikimrProto::EReplyStatus status = race ? NKikimrProto::RACE : NKikimrProto::OK;
                ReplyAndDie(status);
            }
            return;
        case TStateStorageInfo::TSelection::StatusNoInfo:
        case TStateStorageInfo::TSelection::StatusUnavailable:
            // Note: StatusNoInfo shouldn't really happen for update queries
            ReplyAndDie(NKikimrProto::ERROR);
            return;
        case TStateStorageInfo::TSelection::StatusOutdated:
            ReplyAndDie(NKikimrProto::RACE);
            return;
        }
        Y_DEBUG_ABORT_UNLESS(false);
        PassAway();
    }

    void CheckUpdateReply() {
        const bool allowReply = ProxyOptions.SigWaitMode != ProxyOptions.SigSync || AccountedReplicasCount() == Replicas;

        if (allowReply) {
            switch (EffectiveReplyStatus()) {
            case TStateStorageInfo::TSelection::StatusUnknown:
                return;
            case TStateStorageInfo::TSelection::StatusOk:
            {
                const bool race = (ReplyLeader != SuggestedLeader || ReplyGeneration != SuggestedGeneration); // step overrun is consumed
                const NKikimrProto::EReplyStatus status = race ? NKikimrProto::RACE : NKikimrProto::OK;
                ReplyAndSig(status);
            }
            return;
            case TStateStorageInfo::TSelection::StatusNoInfo:
            case TStateStorageInfo::TSelection::StatusUnavailable:
                // Note: StatusNoInfo shouldn't really happen for update queries
                ReplyAndSig(NKikimrProto::ERROR);
                return;
            case TStateStorageInfo::TSelection::StatusOutdated:
                ReplyAndSig(NKikimrProto::RACE);
                return;
            }
        }
    }

    void HandleUpdate(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdate",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        const ui32 node = ev->Get()->NodeId;
        MergeNodeError(node);
        CheckUpdateReply();
    }

    void HandleUpdate(TEvents::TEvUndelivered::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdate",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        MergeConnectionError(ev->Cookie);
        CheckUpdateReply();
    }

    void HandleUpdate(TEvStateStorage::TEvReplicaInfo::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdate",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});
        if (MergeReply(ev)) {
            CheckUpdateReply();
        }
    }

    // async wait for full signature

    void MergeSigNodeError(ui32 node) {
        for (ui32 i = 0; i < ReplicaSelection->Sz; ++i) {
            const auto replicaId = ReplicaSelection->SelectedReplicas[i];
            if (replicaId.NodeId() == node) {
                if (!Signature.HasReplicaSignature(replicaId) && UndeliveredReplicas.insert(replicaId).second) {
                    ++RepliesAfterReply;
                }
            }
        }
    }

    void UpdateSigFor(ui64 cookie, ui64 sig) {
        Y_ABORT_UNLESS(cookie < Replicas);
        const auto replicaId = ReplicaSelection->SelectedReplicas[cookie];
        if (Signature.HasReplicaSignature(replicaId)) {
            return;
        }
        if (sig == Max<ui64>()) {
            UndeliveredReplicas.insert(replicaId);
        } else {
            UndeliveredReplicas.erase(replicaId);
            Signature.SetReplicaSignature(replicaId, sig);
        }
        ++RepliesAfterReply;

        if (AccountedReplicasCount() == Replicas) {
            Send(Source, new TEvStateStorage::TEvUpdateSignature(TabletID, Signature), 0, SourceCookie);
            return PassAway();
        }
    }

    void HandleUpdateSig(TEvents::TEvUndelivered::TPtr &ev) {
        const ui64 cookie = ev->Cookie;
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdateSig undelivered",
            {"ringGroup", RingGroupIndex},
            {"cookie", cookie});
        return UpdateSigFor(cookie, Max<ui64>());
    }

    void HandleUpdateSig(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
        const ui32 node = ev->Get()->NodeId;
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdateSig",
            {"ringGroup", RingGroupIndex},
            {"disconnectedNode", node});
        MergeSigNodeError(node);

        if (AccountedReplicasCount() == Replicas) {
            Send(Source, new TEvStateStorage::TEvUpdateSignature(TabletID, Signature), 0, SourceCookie);
            return PassAway();
        }
    }

    void HandleUpdateSig(TEvStateStorage::TEvReplicaInfo::TPtr &ev) {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdateSig",
            {"ringGroup", RingGroupIndex},
            {"ev", ev->Get()->ToString()});

        TEvStateStorage::TEvReplicaInfo *msg = ev->Get();

        if (!ValidateReply(ev, EReplyPhase::Signatures)) {
            return;
        }

        const ui64 cookie = msg->Record.GetCookie();
        return UpdateSigFor(cookie, msg->Record.GetSignature());
    }

    void HandleUpdateSigTimeout() {
        YDB_LOG_DEBUG("ProxyRequest::HandleUpdateSigTimeout",
            {"ringGroup", RingGroupIndex},
            {"repliesAfterReply", (ui32)RepliesAfterReply});
        if (RepliesAfterReply > 0)
            Send(Source, new TEvStateStorage::TEvUpdateSignature(TabletID, Signature), 0, SourceCookie);
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SS_PROXY_REQUEST;
    }

    TStateStorageProxyRequest(const TIntrusivePtr<TStateStorageInfo> &info, ui32 ringGroupIndex, bool notifyRingGroupProxy = true)
        : TActor(&TThis::StateInit)
        , Info(info)
        , UseInterconnectSubscribes(true)
        , TabletID(0)
        , Cookie(0)
        , SuggestedGeneration(0)
        , SuggestedStep(0)
        , Replicas(0)
        , ReplyStatus(TStateStorageInfo::TSelection::StatusUnknown)
        , RepliesAfterReply(0)
        , NoDataReplies(0)
        , ReplyGeneration(0)
        , ReplyStep(0)
        , ReplyLocked(false)
        , ReplyLockedFor(0)
        , RingGroupIndex(ringGroupIndex)
        , NotifyRingGroupProxy(notifyRingGroupProxy)
    {}

    STATEFN(StateInit) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvLookup, HandleInit);
            hFunc(TEvStateStorage::TEvUpdate, HandleInit);
            hFunc(TEvStateStorage::TEvLock, HandleInit);
            default:
                YDB_LOG_WARN("ProxyRequest::StateInit unexpected event",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString()});
                break;
        }
    }

    // main lookup

    STATEFN(StateLookup) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaInfo, HandleLookup);
            hFunc(TEvents::TEvUndelivered, HandleLookup);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
            hFunc(TEvInterconnect::TEvNodeDisconnected, HandleLookup);
            cFunc(TEvents::TSystem::Wakeup, HandleLookupTimeout);
            default:
                YDB_LOG_WARN("ProxyRequest::StateLookup unexpected event",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString()});
                break;
        }
    }

    // both update and lock
    STATEFN(StateUpdate) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaInfo, HandleUpdate);
            hFunc(TEvents::TEvUndelivered, HandleUpdate);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
            hFunc(TEvInterconnect::TEvNodeDisconnected, HandleUpdate);
            cFunc(TEvents::TSystem::Wakeup, HandleUpdateTimeout);
            default:
                YDB_LOG_WARN("ProxyRequest::StateUpdate unexpected event",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString()});
                break;
        }
    }

    // already replied, async signature update
    STATEFN(StateUpdateSig) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaInfo, HandleUpdateSig);
            hFunc(TEvents::TEvUndelivered, HandleUpdateSig);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
            hFunc(TEvInterconnect::TEvNodeDisconnected, HandleUpdateSig);
            cFunc(TEvents::TSystem::Wakeup, HandleUpdateSigTimeout);
            default:
                YDB_LOG_WARN("ProxyRequest::StateUpdateSig unexpected event",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString()});
                break;
        }
    }
};

class TStateStorageRingGroupProxyRequest : public TActorBootstrapped<TStateStorageRingGroupProxyRequest> {
    TIntrusivePtr<TStateStorageInfo> Info;
    THashMap<TActorId, ui32> RingGroupActors;
    THashMap<ui32, TActorId> RingGroupActorsByIndex;

    TActorId Source;
    ui64 SourceCookie = 0;
    THashSet<TActorId> Replies;
    ui32 RingGroupPassAwayCounter;

    ui64 TabletID;
    ui64 Cookie;
    TActorId CurrentLeader;
    TActorId CurrentLeaderTablet;
    ui32 CurrentGeneration;
    ui32 CurrentStep;
    bool Locked;
    ui64 LockedFor;
    TMap<TActorId, TEvStateStorage::TEvInfo::TFollowerInfo> Followers;

    bool Replied = false;

    TEvStateStorage::TSignature Signature;

    enum class ERequestKind : ui8 {
        None,
        Lookup,
        Mutation,
    };

    ERequestKind RequestKind = ERequestKind::None;
    TEvStateStorage::TProxyOptions ProxyOptions;
    NKikimrProto::EReplyStatus AggregatedStatus = NKikimrProto::OK;
    NKikimrProto::EReplyStatus StateStatus = NKikimrProto::UNKNOWN;
    ui32 StateRingGroupIdx = Max<ui32>();
    bool HasState = false;

    static bool HasTabletState(NKikimrProto::EReplyStatus status) {
        return status == NKikimrProto::OK || status == NKikimrProto::RACE;
    }

    static ui32 StatusPriority(NKikimrProto::EReplyStatus status) {
        switch (status) {
            case NKikimrProto::OK: return 0;
            case NKikimrProto::NODATA: return 1;
            case NKikimrProto::TIMEOUT: return 2;
            case NKikimrProto::ERROR: return 3;
            case NKikimrProto::RACE: return 4;
            default: return 5;
        }
    }

    void MergeStatus(NKikimrProto::EReplyStatus status) {
        if (StatusPriority(status) > StatusPriority(AggregatedStatus)) {
            AggregatedStatus = status;
        }
    }

    bool SameState(const TEvStateStorage::TEvInfo& msg) const {
        return CurrentLeader == msg.CurrentLeader
            && CurrentLeaderTablet == msg.CurrentLeaderTablet
            && CurrentGeneration == msg.CurrentGeneration
            && CurrentStep == msg.CurrentStep
            && Locked == msg.Locked;
    }

    void SelectState(ui32 ringGroupIdx, const TEvStateStorage::TEvInfo& msg) {
        CurrentLeader = msg.CurrentLeader;
        CurrentLeaderTablet = msg.CurrentLeaderTablet;
        CurrentGeneration = msg.CurrentGeneration;
        CurrentStep = msg.CurrentStep;
        Locked = msg.Locked;
        LockedFor = msg.LockedFor;
        StateStatus = msg.Status;
        StateRingGroupIdx = ringGroupIdx;
        HasState = true;
    }


    void HandleInit(TEvStateStorage::TEvLookup::TPtr &ev) {
        TEvStateStorage::TEvLookup *msg = ev->Get();
        Source = ev->Sender;
        SourceCookie = ev->Cookie;
        TabletID = msg->TabletID;
        Cookie = msg->Cookie;
        RequestKind = ERequestKind::Lookup;
        ProxyOptions = msg->ProxyOptions;
        YDB_LOG_DEBUG("RingGroupProxyRequest::HandleInit",
            {"ev", msg->ToString()});
        for (ui32 ringGroupIndex = 0; ringGroupIndex < Info->RingGroups.size(); ++ringGroupIndex) {
            const auto &ringGroup = Info->RingGroups[ringGroupIndex];
            if (ringGroup.State == ERingGroupState::DISCONNECTED || ringGroup.State == ERingGroupState::NOT_SYNCHRONIZED) {
                continue;
            }
            auto actorId = RegisterWithSameMailbox(new TStateStorageProxyRequest(Info, ringGroupIndex));
            RingGroupActors[actorId] = ringGroupIndex;
            RingGroupActorsByIndex[ringGroupIndex] = actorId;
            Send(actorId, new TEvStateStorage::TEvLookup(*msg));
        }
        if (RingGroupActors.empty()) {
            Reply(NKikimrProto::ERROR);
            PassAway();
        }
    }

    template<class T>
    void HandleInit(T::TPtr &ev) {
        T *msg = ev->Get();
        Source = ev->Sender;
        SourceCookie = ev->Cookie;
        TabletID = msg->TabletID;
        Cookie = msg->Cookie;
        RequestKind = ERequestKind::Mutation;
        ProxyOptions = msg->ProxyOptions;
        YDB_LOG_DEBUG("RingGroupProxyRequest::HandleInit",
            {"ev", msg->ToString()});
        for (ui32 ringGroupIndex = 0; ringGroupIndex < Info->RingGroups.size(); ++ringGroupIndex) {
            const auto &ringGroup = Info->RingGroups[ringGroupIndex];
            if (ringGroup.State == ERingGroupState::DISCONNECTED || ringGroup.State == ERingGroupState::NOT_SYNCHRONIZED) {
                continue;
            }
            auto actorId = RegisterWithSameMailbox(new TStateStorageProxyRequest(Info, ringGroupIndex));
            RingGroupActors[actorId] = ringGroupIndex;
            RingGroupActorsByIndex[ringGroupIndex] = actorId;
            Send(actorId, new T(*msg));
        }
        if (RingGroupActors.empty()) {
            Reply(NKikimrProto::ERROR);
            PassAway();
        }
    }

    void ProcessEvInfo(ui32 ringGroupIdx, TEvStateStorage::TEvInfo *msg) {
        if (!Info->RingGroups[ringGroupIdx].WriteOnly) {
            MergeStatus(msg->Status);
            for (const auto& followerInfo : msg->Followers) {
                Followers.insert_or_assign(followerInfo.Follower, followerInfo);
            }
            if (HasTabletState(msg->Status)) {
                if (!HasState) {
                    SelectState(ringGroupIdx, *msg);
                } else if (!SameState(*msg) || StateStatus != msg->Status) {
                    YDB_LOG_ERROR("StateStorage ring groups returned different tablet state",
                        {"tabletId", TabletID},
                        {"selectedRingGroup", StateRingGroupIdx},
                        {"selectedStatus", static_cast<ui32>(StateStatus)},
                        {"selectedLeader", CurrentLeader},
                        {"selectedGeneration", CurrentGeneration},
                        {"selectedStep", CurrentStep},
                        {"ringGroup", ringGroupIdx},
                        {"ev", msg->ToString()});
                }
            }
        }
        Signature.Merge(msg->Signature);
    }

    bool ShouldReply() {
        if (RequestKind == ERequestKind::Lookup && HasState
                && ProxyOptions.SigWaitMode != TEvStateStorage::TProxyOptions::SigSync
                && !ProxyOptions.WaitForAllRingGroups) {
            return true;
        }
        for(ui32 i : xrange(Info->RingGroups.size())) {
            auto& rg = Info->RingGroups[i];
            if (!rg.WriteOnly && RingGroupActorsByIndex.contains(i) && !Replies.contains(RingGroupActorsByIndex[i])) {
                return false;
            }
        }
        return true;
    }

    void Reply(NKikimrProto::EReplyStatus status) {
        auto* msg = new TEvStateStorage::TEvInfo(
            status,
            TabletID,
            Cookie,
            CurrentLeader,
            CurrentLeaderTablet,
            CurrentGeneration,
            CurrentStep,
            Locked,
            LockedFor,
            Signature,
            GetFollowersAsVector(Followers)
        );

        msg->ClusterStateGeneration = Info->ClusterStateGeneration;
        msg->ClusterStateGuid = Info->ClusterStateGuid;

        YDB_LOG_DEBUG("RingGroupProxyRequest::Reply TEvInfo",
            {"ev", msg->ToString()});
        Send(Source, msg, 0, SourceCookie);
        Replied = true;
    }

    void MaybeReply() {
        if (!ShouldReply()) {
            return;
        }
        if (Replied) {
            if (ProxyOptions.SigWaitMode != TEvStateStorage::TProxyOptions::SigAsync) {
                return;
            }
            auto* msg = new TEvStateStorage::TEvUpdateSignature(TabletID, Signature);
            YDB_LOG_DEBUG("RingGroupProxyRequest::Reply TEvUpdateSignature",
                {"ev", msg->ToString()});
            Send(Source, msg, 0, SourceCookie);
        } else {
            Reply(RequestKind == ERequestKind::Lookup && HasState ? StateStatus : AggregatedStatus);
        }
    }

    void HandleResult(TEvStateStorage::TEvInfo::TPtr &ev) {
        TEvStateStorage::TEvInfo *msg = ev->Get();
        Replies.insert(ev->Sender);
        ProcessEvInfo(RingGroupActors[ev->Sender], msg);
        YDB_LOG_DEBUG("RingGroupProxyRequest::HandleTEvInfo",
            {"ev", msg->ToString()});
        MaybeReply();
    }

    void HandleResult(TEvStateStorage::TEvUpdateSignature::TPtr &ev) {
        TEvStateStorage::TEvUpdateSignature *msg = ev->Get();
        Signature.Merge(msg->Signature);
        MaybeReply();
    }

    void HandleConfigVersion(TEvStateStorage::TEvConfigVersionInfo::TPtr &ev) {
        TEvStateStorage::TEvConfigVersionInfo *msg = ev->Get();
        if (Info->ClusterStateGeneration < msg->ClusterStateGeneration ||
            (Info->ClusterStateGeneration == msg->ClusterStateGeneration && Info->ClusterStateGuid != msg->ClusterStateGuid)) {
            if (!Replied) {
                Reply(NKikimrProto::ERROR);
            }
            PassAway();
        }
    }

    void Timeout() {
        if (!Replied) {
            // Missing ring-group replies must not turn a mutation into a success.
            MergeStatus(NKikimrProto::TIMEOUT);
            Reply(RequestKind == ERequestKind::Lookup && HasState ? StateStatus : AggregatedStatus);
        }
        PassAway();
    }

    void Handle(TEvStateStorage::TEvRingGroupPassAway::TPtr& /*ev*/) {
        RingGroupPassAwayCounter++;
        if (RingGroupPassAwayCounter >= RingGroupActors.size()) {
            Timeout();
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SS_PROXY_REQUEST;
    }

    TStateStorageRingGroupProxyRequest(TIntrusivePtr<TStateStorageInfo> info)
        : Info(info)
        , RingGroupPassAwayCounter(0)
        , TabletID(0)
        , Cookie(0)
        , CurrentGeneration(0)
        , CurrentStep(0)
        , Locked(false)
        , LockedFor(0)
    {
    }

    void Bootstrap() {
        Schedule(TDuration::Seconds(60), new TEvents::TEvWakeup());
        Become(&TThis::StateInit);
    }

    STRICT_STFUNC(StateInit,
        hFunc(TEvStateStorage::TEvLookup, HandleInit);
        hFunc(TEvStateStorage::TEvUpdate, HandleInit<TEvStateStorage::TEvUpdate>);
        hFunc(TEvStateStorage::TEvLock, HandleInit<TEvStateStorage::TEvLock>);

        hFunc(TEvStateStorage::TEvInfo, HandleResult);
        hFunc(TEvStateStorage::TEvUpdateSignature, HandleResult);
        hFunc(TEvStateStorage::TEvConfigVersionInfo, HandleConfigVersion);
        hFunc(TEvStateStorage::TEvRingGroupPassAway, Handle);
        cFunc(TEvents::TSystem::Wakeup, Timeout);
    )

};

class TStateStorageDumpRequest : public TActorBootstrapped<TStateStorageDumpRequest> {
protected:
    const TActorId Sender;
    const ui64 Cookie;
    TIntrusivePtr<TStateStorageInfo> Info;
    TList<TActorId> AllReplicas;
    TAutoPtr<TEvStateStorage::TEvResponseReplicasDumps> Response;
    ui64 UndeliveredCount;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_FORWARDING_ACTOR;
    }

    TStateStorageDumpRequest(const TActorId &sender, ui64 cookie, const TIntrusivePtr<TStateStorageInfo> &info)
        : Sender(sender)
        , Cookie(cookie)
        , Info(info)
        , UndeliveredCount(0)
    {}

    void SendResponse() {
        Send(Sender, Response.Release(), 0, Cookie);
        PassAway();
    }

    void Bootstrap() {
        Response = new TEvStateStorage::TEvResponseReplicasDumps();
        AllReplicas = Info->SelectAllReplicas();
        if (!AllReplicas.empty()) {
            Response->ReplicasDumps.reserve(AllReplicas.size());
            for (const TActorId &replica : AllReplicas) {
                Send(replica, new TEvStateStorage::TEvReplicaDumpRequest(), IEventHandle::FlagTrackDelivery);
            }
            Schedule(TDuration::Seconds(60), new TEvents::TEvWakeup());
            Become(&TThis::StateRequestedDumps);
        } else {
            SendResponse();
        }
    }

    STATEFN(StateRequestedDumps) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaDump, Handle);
            hFunc(TEvents::TEvUndelivered, Undelivered);
            cFunc(TEvents::TSystem::Wakeup, Timeout);
        }
    }

    void OnResponseReceived() {
        if (Response->ReplicasDumps.size() + UndeliveredCount >= AllReplicas.size())
            SendResponse();
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr &) {
        ++UndeliveredCount;
        OnResponseReceived();
    }

    void Handle(TEvStateStorage::TEvReplicaDump::TPtr &ev) {
        Response->ReplicasDumps.emplace_back(std::make_pair(ev->Sender, ev->Release()));
        OnResponseReceived();
    }

    void Timeout() {
        SendResponse();
    }
};

class TStateStorageDeleteRequest : public TActorBootstrapped<TStateStorageDeleteRequest> {
protected:
    const TActorId Sender;
    const ui64 Cookie;
    TIntrusivePtr<TStateStorageInfo> Info;
    ui64 TabletID;
    // Each target gets its own reply address because legacy replicas reply with a zero cookie.
    THashMap<TActorId, ui32> PendingTargets;
    TVector<ui32> GroupAcks;

    static bool RequiresQuorum(const TStateStorageInfo::TRingGroup& group) {
        return !group.WriteOnly
            && (group.State == ERingGroupState::PRIMARY || group.State == ERingGroupState::SYNCHRONIZED);
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_FORWARDING_ACTOR;
    }

    TStateStorageDeleteRequest(const TActorId &sender, ui64 cookie, const TIntrusivePtr<TStateStorageInfo> &info, ui64 tabletId)
        : Sender(sender)
        , Cookie(cookie)
        , Info(info)
        , TabletID(tabletId)
    {}

    bool QuorumReached() const {
        bool anyGroup = false;
        for (ui32 idx : xrange(Info->RingGroups.size())) {
            const auto& ringGroup = Info->RingGroups[idx];
            if (!RequiresQuorum(ringGroup)) {
                continue;
            }
            anyGroup = true;
            if (GroupAcks[idx] <= ringGroup.NToSelect / 2) {
                return false;
            }
        }
        return anyGroup;
    }

    void SendResponse(NKikimrProto::EReplyStatus status) {
        Send(Sender, new TEvStateStorage::TEvDeleteResult(TabletID, status), 0, Cookie);
        PassAway();
    }

    void SendResponse() {
        SendResponse(QuorumReached() ? NKikimrProto::OK : NKikimrProto::ERROR);
    }

    void Bootstrap() {
        GroupAcks.assign(Info->RingGroups.size(), 0);
        for (ui32 idx : xrange(Info->RingGroups.size())) {
            TStateStorageInfo::TSelection selection;
            Info->SelectReplicas(TabletID, &selection, idx);
            // Clean up the selected replicas even in groups that do not require a quorum.
            for (const TActorId& replica : selection) {
                const TActorIdentity replyTo(RegisterAlias());
                PendingTargets.emplace(replyTo, idx);
                replyTo.Send(replica,
                    new TEvStateStorage::TEvReplicaDelete(TabletID, Info->ClusterStateGeneration, Info->ClusterStateGuid),
                    IEventHandle::FlagTrackDelivery);
            }
        }
        if (!PendingTargets.empty()) {
            Schedule(TDuration::Seconds(60), new TEvents::TEvWakeup());
            Become(&TThis::StateRequestedDelete);
        } else {
            SendResponse();
        }
    }

    STATEFN(StateRequestedDelete) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaInfo, Handle);
            hFunc(TEvents::TEvUndelivered, Undelivered);
            cFunc(TEvents::TSystem::Wakeup, Timeout);
        }
    }

    void OnResponseReceived() {
        if (PendingTargets.empty())
            SendResponse();
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr &ev) {
        if (PendingTargets.erase(ev->Recipient)) {
            OnResponseReceived();
        }
    }

    void Handle(TEvStateStorage::TEvReplicaInfo::TPtr &ev) {
        const auto target = PendingTargets.find(ev->Recipient);
        if (target == PendingTargets.end()) {
            return;
        }

        const auto& record = ev->Get()->Record;
        const ui64 clusterStateGeneration = record.GetClusterStateGeneration();
        const ui64 clusterStateGuid = record.GetClusterStateGuid();
        if (Info->ClusterStateGeneration < clusterStateGeneration ||
            (Info->ClusterStateGeneration == clusterStateGeneration && Info->ClusterStateGuid != clusterStateGuid)) {
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                new NStorage::TEvNodeWardenNotifyConfigMismatch(ev->Sender.NodeId(), clusterStateGeneration, clusterStateGuid));
            SendResponse(NKikimrProto::ERROR);
            return;
        }
        ++GroupAcks[target->second];
        PendingTargets.erase(target);
        OnResponseReceived();
    }

    void Timeout() {
        SendResponse();
    }
};

class TStateStorageProxy : public TActor<TStateStorageProxy> {
    TIntrusivePtr<TStateStorageInfo> Info;
    TIntrusivePtr<TStateStorageInfo> BoardInfo;
    TIntrusivePtr<TStateStorageInfo> SchemeBoardInfo;

    THashMap<std::tuple<TActorId, ui64>, std::tuple<ui64, TIntrusivePtr<TStateStorageInfo> TThis::*>> Subscriptions;
    THashSet<std::tuple<TActorId, ui64>> SchemeBoardSubscriptions;

    void Handle(TEvStateStorage::TEvRequestReplicasDumps::TPtr &ev) {
        TActivationContext::Register(new TStateStorageDumpRequest(ev->Sender, ev->Cookie, Info));
    }

    void Handle(TEvStateStorage::TEvDelete::TPtr &ev) {
        TActivationContext::Register(new TStateStorageDeleteRequest(ev->Sender, ev->Cookie, Info, ev->Get()->TabletID));
    }

    void SpreadCleanupRequest(const TStateStorageInfo::TSelection &selection, ui64 tabletId, TActorId proposedLeader) {
        for (ui32 i = 0; i < selection.Sz; ++i)
            Send(selection.SelectedReplicas[i], new TEvStateStorage::TEvReplicaCleanup(tabletId, proposedLeader, Info->ClusterStateGeneration, Info->ClusterStateGuid));
    }

    void Handle(TEvStateStorage::TEvCleanup::TPtr &ev) {
        const auto *msg = ev->Get();
        for (size_t ringGroupIdx = 0; ringGroupIdx < Info->RingGroups.size(); ++ringGroupIdx) {
            THolder<TStateStorageInfo::TSelection> selection(new TStateStorageInfo::TSelection());
            Info->SelectReplicas(msg->TabletID, selection.Get(), ringGroupIdx);
            SpreadCleanupRequest(*selection, msg->TabletID, msg->ProposedLeader);
        }
    }

    void Handle(TEvStateStorage::TEvResolveReplicas::TPtr &ev) {
        if (ev->Get()->Subscribe) {
            Subscriptions.try_emplace(std::make_tuple(ev->Sender, ev->Cookie), ev->Get()->TabletID, &TThis::Info);
        }
        ResolveReplicas(ev, ev->Get()->TabletID, Info);
    }

    void HandleUnsubscribe(STATEFN_SIG) {
        const auto key = std::make_tuple(ev->Sender, ev->Cookie);
        Subscriptions.erase(key);
        SchemeBoardSubscriptions.erase(key);
    }

    void Handle(TEvStateStorage::TEvResolveBoard::TPtr &ev) {
        if (!BoardInfo) {
            Send(ev->Sender, new TEvStateStorage::TEvResolveReplicasList(), 0, ev->Cookie);
            return;
        }

        const auto *msg = ev->Get();
        const ui64 pathHash = CityHash64(msg->Path);

        if (msg->Subscribe) {
            Subscriptions.try_emplace(std::make_tuple(ev->Sender, ev->Cookie), pathHash, &TThis::BoardInfo);
        }

        ResolveReplicas(ev, pathHash, BoardInfo);
    }

    void Handle(TEvStateStorage::TEvResolveSchemeBoard::TPtr &ev) {
        if (!SchemeBoardInfo) {
            Send(ev->Sender, new TEvStateStorage::TEvResolveReplicasList(), 0, ev->Cookie);
            return;
        }

        const auto *msg = ev->Get();

        ui64 fakeTabletId;
        switch (msg->KeyType) {
        case TEvStateStorage::TEvResolveSchemeBoard::KeyTypePath:
            fakeTabletId = GetSchemeBoardSelectionKey(msg->Path);
            break;

        case TEvStateStorage::TEvResolveSchemeBoard::KeyTypePathId:
            fakeTabletId = GetSchemeBoardSelectionKey(msg->PathId);
            break;

        default:
            Y_ABORT("unreachable");
        }

        if (ev->Get()->Subscribe) {
            Subscriptions.try_emplace(std::make_tuple(ev->Sender, ev->Cookie), fakeTabletId, &TThis::SchemeBoardInfo);
        }

        ResolveReplicas(ev, fakeTabletId, SchemeBoardInfo);
    }

    void Handle(TEvStateStorage::TEvListSchemeBoard::TPtr &ev) {
        if (ev->Get()->Subscribe) {
            SchemeBoardSubscriptions.emplace(std::make_tuple(ev->Sender, ev->Cookie));
        }
        Send(ev->Sender, new TEvStateStorage::TEvListSchemeBoardResult(SchemeBoardInfo), 0, ev->Cookie);
    }

    void Handle(TEvStateStorage::TEvListStateStorage::TPtr &ev) {
        Send(ev->Sender, new TEvStateStorage::TEvListStateStorageResult(Info), 0, ev->Cookie);
    }

    void Handle(TEvStateStorage::TEvListBoard::TPtr &ev) {
        Send(ev->Sender, new TEvStateStorage::TEvListBoardResult(BoardInfo), 0, ev->Cookie);
    }

    void Handle(TEvStateStorage::TEvUpdateGroupConfig::TPtr &ev) {
        auto *msg = ev->Get();
        Info = msg->GroupConfig;
        BoardInfo = msg->BoardConfig;
        SchemeBoardInfo = msg->SchemeBoardConfig;

        for (const auto& [key, value] : Subscriptions) {
            const auto& [sender, cookie] = key;
            const auto& [tabletId, ptr] = value;
            struct { TActorId Sender; ui64 Cookie; } ev{sender, cookie};
            ResolveReplicas(&ev, tabletId, this->*ptr);
        }
        for (const auto& [sender, cookie] : SchemeBoardSubscriptions) {
            Send(sender, new TEvStateStorage::TEvListSchemeBoardResult(SchemeBoardInfo), 0, cookie);
        }
    }

    void Handle(TEvStateStorage::TEvRingGroupPassAway::TPtr& /*ev*/) {
        // Do nothng
    }

    template<typename TEventPtr>
    void ResolveReplicas(const TEventPtr &ev, ui64 tabletId, const TIntrusivePtr<TStateStorageInfo> &info) const {
        TAutoPtr<TEvStateStorage::TEvResolveReplicasList> reply(new TEvStateStorage::TEvResolveReplicasList());
        reply->ClusterStateGeneration = info->ClusterStateGeneration;
        reply->ClusterStateGuid = info->ClusterStateGuid;
        reply->ReplicaGroups.reserve(info->RingGroups.size());
        for (ui32 ringGroupIndex : xrange(info->RingGroups.size())) {
            if (info->RingGroups[ringGroupIndex].State == ERingGroupState::DISCONNECTED) {
                continue;
            }
            THolder<TStateStorageInfo::TSelection> selection(new TStateStorageInfo::TSelection());
            info->SelectReplicas(tabletId, selection.Get(), ringGroupIndex);
            reply->ReplicaGroups.resize(reply->ReplicaGroups.size() + 1);
            auto &rg = reply->ReplicaGroups.back();
            rg.WriteOnly = info->RingGroups[ringGroupIndex].WriteOnly;
            rg.State = info->RingGroups[ringGroupIndex].State;
            rg.Replicas.insert(rg.Replicas.end(), selection->SelectedReplicas.Get(), selection->SelectedReplicas.Get() + selection->Sz);
        }
        reply->ConfigContentHash = info->ContentHash();
        Send(ev->Sender, reply.Release(), 0, ev->Cookie);
    }
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SS_PROXY;
    }

    TStateStorageProxy(
            const TIntrusivePtr<TStateStorageInfo> &info,
            const TIntrusivePtr<TStateStorageInfo> &boardInfo,
            const TIntrusivePtr<TStateStorageInfo> &schemeBoardInfo)
        : TActor(&TThis::StateInit)
        , Info(info)
        , BoardInfo(boardInfo)
        , SchemeBoardInfo(schemeBoardInfo)
    {}

    STATEFN(StateInit) {
        YDB_LOG_TRACE("Proxy::StateInit",
            {"type", ev->GetTypeRewrite()},
            {"event", ev->ToString()});

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvRequestReplicasDumps, Handle);
            hFunc(TEvStateStorage::TEvDelete, Handle);
            hFunc(TEvStateStorage::TEvCleanup, Handle);
            hFunc(TEvStateStorage::TEvResolveReplicas, Handle);
            hFunc(TEvStateStorage::TEvResolveBoard, Handle);
            hFunc(TEvStateStorage::TEvResolveSchemeBoard, Handle);
            hFunc(TEvStateStorage::TEvListSchemeBoard, Handle);
            hFunc(TEvStateStorage::TEvListStateStorage, Handle);
            hFunc(TEvStateStorage::TEvUpdateGroupConfig, Handle);
            hFunc(TEvStateStorage::TEvRingGroupPassAway, Handle);
            hFunc(TEvStateStorage::TEvListBoard, Handle);
            fFunc(TEvents::TSystem::Unsubscribe, HandleUnsubscribe);
        default:
            if (Info->RingGroups.size() > 1)
                TActivationContext::Forward(ev, RegisterWithSameMailbox(new TStateStorageRingGroupProxyRequest(Info)));
            else
                TActivationContext::Forward(ev, RegisterWithSameMailbox(new TStateStorageProxyRequest(Info, 0, false)));
            break;
        }
    }
};

class TStateStorageProxyStub : public TActor<TStateStorageProxyStub> {
    std::deque<std::unique_ptr<IEventHandle>> PendingQ;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SS_PROXY_STUB;
    }

    TStateStorageProxyStub()
        : TActor(&TThis::StateFunc)
    {}

    STFUNC(StateFunc) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Poison) {
            for (auto& q : PendingQ) {
                TActivationContext::Send(q->Forward(ev->Sender));
            }
            PassAway();
        } else {
            PendingQ.emplace_back(ev.Release());
        }
    }
};

IActor* CreateStateStorageProxy(
    const TIntrusivePtr<TStateStorageInfo> &info,
    const TIntrusivePtr<TStateStorageInfo> &board,
    const TIntrusivePtr<TStateStorageInfo> &schemeBoard
) {
    return new TStateStorageProxy(info, board, schemeBoard);
}

IActor* CreateStateStorageProxyStub() {
    return new TStateStorageProxyStub();
}

}
