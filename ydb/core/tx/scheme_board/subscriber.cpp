#include "events.h"
#include "events_internal.h"
#include "helpers.h"
#include "monitorable_actor.h"
#include "subscriber.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/scheme_board.pb.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/set.h>
#include <util/generic/string.h>
#include <util/generic/utility.h>
#include <util/string/cast.h>
#include <util/generic/xrange.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEME_BOARD_SUBSCRIBER

namespace NKikimr {

using EDeletionPolicy = ESchemeBoardSubscriberDeletionPolicy;

namespace NSchemeBoard {

namespace {

    template <typename T, typename U>
    typename std::enable_if_t<!std::is_same_v<T, U>, bool> IsSame(const T&, const U&) {
        return false;
    }

    template <typename T, typename U>
    typename std::enable_if_t<std::is_same_v<T, U>, bool> IsSame(const T& t, const U& u) {
        return t == u;
    }

    template <typename TPath>
    bool IsValidNotification(const TPath& path, const NKikimrSchemeBoard::TEvNotify& record) {
        bool valid = false;

        if (record.HasPath()) {
            valid = IsSame(path, record.GetPath());
        }

        if (!valid && (record.HasPathOwnerId() && record.HasLocalPathId())) {
            valid = IsSame(path, TPathId(record.GetPathOwnerId(), record.GetLocalPathId()));
        }

        return valid;
    }

    template <typename TReplicaEvent>
    bool ClusterStatesMatch(const TClusterState& subscriberState, const TReplicaEvent& replicaEvent) {
        if (!replicaEvent.HasClusterState()) {
            return true;
        }
        return subscriberState == TClusterState(replicaEvent.GetClusterState());
    }

    struct TPathVersion {
        TPathId PathId;
        ui64 Version;

        TPathVersion()
            : PathId(TPathId())
            , Version(0)
        {
        }

        explicit TPathVersion(const TPathId& pathId, const ui64 version)
            : PathId(pathId)
            , Version(version)
        {
        }

        static TPathVersion FromNotify(const NKikimrSchemeBoard::TEvNotify& record) {
            TPathId pathId;
            if (record.HasPathOwnerId() && record.HasLocalPathId()) {
                pathId = TPathId(record.GetPathOwnerId(), record.GetLocalPathId());
            }

            return TPathVersion(pathId, record.GetVersion());
        }

        TString ToString() const {
            TString result;
            TStringOutput out(result);
            Out(out);
            return result;
        }

        void Out(IOutputStream& o) const {
            if (!*this) {
                PathId.Out(o);
            } else {
                o << "(PathId: " << PathId.ToString() << ", Version: " << Version << ")";
            }
        }

        bool operator<(const TPathVersion& x) const {
            return PathId != x.PathId ? PathId < x.PathId : Version < x.Version;
        }
        bool operator>(const TPathVersion& x) const {
            return x < *this;
        }
        bool operator<=(const TPathVersion& x) const {
            return PathId != x.PathId ? PathId < x.PathId : Version <= x.Version;
        }
        bool operator>=(const TPathVersion& x) const {
            return x <= *this;
        }
        bool operator==(const TPathVersion& x) const {
            return PathId == x.PathId && Version == x.Version;
        }
        bool operator!=(const TPathVersion& x) const {
            return PathId != x.PathId || Version != x.Version;
        }
        operator bool() const {
            return bool(PathId);
        }
    };

    // TNotifyResponse isolates changes of how NKikimrSchemeBoard::TEvNotify is filled
    // by previous and recent replica implementation.
    //
    // TNotifyResponse wouldn't be even needed if not for backward compatibility support.
    // Consider removing compatibility support at version stable-25-1.
    struct TNotifyResponse {
        NKikimrSchemeBoard::TEvNotify Notify;
        TPathId SubdomainPathId;
        TSet<ui64> PathAbandonedTenantsSchemeShards;
        TMaybe<NKikimrScheme::TEvDescribeSchemeResult> DescribeSchemeResult = Nothing();

        static TNotifyResponse FromNotify(NKikimrSchemeBoard::TEvNotify&& record) {
            // PathSubdomainPathId's absence is a marker that input message was sent
            // from the older replica implementation

            if (record.HasPathSubdomainPathId()) {
                // Sender implementation is as recent as ours.
                // Just copy two fields from the notify message (this branch is practically a stub)

                auto subdomainPathId = TPathId::FromProto(record.GetPathSubdomainPathId());
                auto pathAbandonedTenantsSchemeShards = TSet<ui64>(
                    record.GetPathAbandonedTenantsSchemeShards().begin(),
                    record.GetPathAbandonedTenantsSchemeShards().end()
                );
                return TNotifyResponse{
                    .Notify = std::move(record),
                    .SubdomainPathId = std::move(subdomainPathId),
                    .PathAbandonedTenantsSchemeShards = std::move(pathAbandonedTenantsSchemeShards),
                };

            } else {
                // Sender implementation is older then ours.
                // Extract two essential fields from the payload, hold deserialized proto,
                // drop original payload to save on memory

                // Move DescribeSchemeResult blob out of the input message.
                auto data = std::move(*record.MutableDescribeSchemeResultSerialized());
                record.ClearDescribeSchemeResultSerialized();

                // it's inconvenient to use arena here
                auto proto = DeserializeDescribeSchemeResult(data);

                return TNotifyResponse{
                    .Notify = std::move(record),
                    .SubdomainPathId = NSchemeBoard::GetDomainId(proto),
                    .PathAbandonedTenantsSchemeShards = NSchemeBoard::GetAbandonedSchemeShardIds(proto),
                    .DescribeSchemeResult = std::move(proto),
                };
            }
        }

        NKikimrScheme::TEvDescribeSchemeResult GetDescribeSchemeResult() {
            if (DescribeSchemeResult) {
                return *DescribeSchemeResult;
            } else {
                // it's inconvenient to use arena here
                return DeserializeDescribeSchemeResult(Notify.GetDescribeSchemeResultSerialized());
            }
        }
    };

    struct TState {
        bool Deleted = false;
        bool Strong = false;
        TPathVersion Version;
        TDomainId DomainId;
        TSet<ui64> AbandonedSchemeShards;

        TState() = default;

    private:
        explicit TState(const TPathVersion& version, const TDomainId& domainId, const TSet<ui64>& abandonedSchemeShards)
            : Deleted(false)
            , Strong(true)
            , Version(version)
            , DomainId(domainId)
            , AbandonedSchemeShards(abandonedSchemeShards)
        {
        }

        explicit TState(bool strong, const TPathVersion& version)
            : Deleted(true)
            , Strong(strong)
            , Version(version)
        {
        }

    public:
        static TState FromNotify(const TNotifyResponse& notifyResponse) {
            const auto& record = notifyResponse.Notify;
            const TPathVersion& pathVersion = TPathVersion::FromNotify(record);
            if (!record.GetIsDeletion()) {
                return TState(
                    pathVersion,
                    notifyResponse.SubdomainPathId,
                    notifyResponse.PathAbandonedTenantsSchemeShards
                );
            } else {
                return TState(record.GetStrong(), pathVersion);
            }
        }

        TString ToString() const {
            TString result;
            TStringOutput out(result);
            Out(out);
            return result;
        }

        void Out(IOutputStream& o) const {
            o << "{"
                << " Deleted: " << Deleted
                << " Strong: " << Strong
                << " Version: " << Version
                << " DomainId: " << DomainId
                << " AbandonedSchemeShards: " << "there are " << AbandonedSchemeShards.size() << " elements";
            if (AbandonedSchemeShards.size() > 0) {
                o << ", first is " << *AbandonedSchemeShards.begin();
            }
            if (AbandonedSchemeShards.size() > 1) {
                o << ", last is " << *AbandonedSchemeShards.rbegin();
            }
            o << " }";
        }

        bool LessThan(const TState& other, TString& reason) const {
            if (!Strong && other.Strong) {
                reason = "Update to strong state";
                return true;
            }

            if (!other.Version) {
                reason = "Ignore empty state";
                return false;
            }

            if (!Version) {
                reason = "Update to non-empty state";
                return true;
            }

            if (Version.PathId.OwnerId == other.Version.PathId.OwnerId) {
                if (other.Version <= Version) {
                    reason = "Path was already updated";
                    return false;
                }

                reason = "Path was updated to new version";
                return true;
            }

            if (!DomainId && Deleted) {
                if (other.Version <= Version) {
                    reason = "Path was already deleted";
                    return false;
                }

                reason = "Path was updated to new version";
                return true;
            }

            // it is only because we need to manage undo of upgrade subdomain, finally remove it

            if (Version.PathId == other.DomainId) { // Update from TSS, GSS->TSS
                if (AbandonedSchemeShards.contains(other.Version.PathId.OwnerId)) { // TSS is ignored, present GSS reverted that TSS
                    reason = "Update was ignored, GSS implicitly banned that TSS";
                    return false;
                }

                reason = "Path was updated as a replacement from TSS, GSS->TSS";
                return true;
            }

            if (DomainId == other.Version.PathId) { // Update from GSS, TSS->GSS
                if (other.AbandonedSchemeShards.contains(Version.PathId.OwnerId)) { // GSS reverts TSS
                    reason = "Path was updated as a replacement from GSS, GSS implicitly reverts TSS";
                    return true;
                }

                reason = "Update was ignored, TSS is preserved";
                return false;
            }

            if (DomainId == other.DomainId) {
                if (other.Version <= Version) {
                    reason = "Path was already updated";
                    return false;
                }

                reason = "Path was updated to new version";
                return true;
            } else if (PathIdLessThan(DomainId, other.DomainId)) {
                reason = "New domain is detected, it is newer path then we know";
                return true;
            } else {
                reason = "Totally ignore the update";
                return false;
            }

            Y_FAIL_S("Unknown update"
                << ": state# " << *this
                << ", other state# " << other);
        }

        bool LessThan(const TState& other) const {
            TString unused;
            return LessThan(other, unused);
        }

        bool operator==(const TState&) const = default;

        bool IsConfirmedAbsence() const {
            return Deleted && Strong && !Version.Version;
        }

        TPathId PresentPathId() const {
            return Deleted ? TPathId() : Version.PathId;
        }

        TState Tombstone() const {
            return TState(true, TPathVersion(Version.PathId, Max<ui64>()));
        }
    };

} // anonymous

template <typename TPath, typename TDerived>
class TReplicaSubscriber: public TMonitorableActor<TDerived> {
    void Handle(NInternalEvents::TEvNotify::TPtr& ev) {
        auto& record = *ev->Get()->MutableRecord();

        YDB_LOG_DEBUG("Handle",
            {"path", Path},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        this->Send(ev->Sender, new NInternalEvents::TEvNotifyAck(record.GetVersion()));

        if (!IsValidNotification(Path, record)) {
            YDB_LOG_ERROR("Suspicious",
                {"path", Path},
                {"ev", ev->Get()->ToString()},
                {"sender", ev->Sender});
            return;
        }

        this->Send(Parent, ev->Release().Release(), 0, ev->Cookie);
    }

    void Handle(NInternalEvents::TEvSyncVersionRequest::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        CurrentSyncRequest = ev->Cookie;
        this->Send(Replica, ev->Release().Release(), IEventHandle::FlagTrackDelivery, ev->Cookie);
    }

    void Handle(NInternalEvents::TEvSyncVersionResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        if (ev->Cookie != CurrentSyncRequest) {
            return;
        }

        this->Send(Parent, ev->Release().Release(), 0, ev->Cookie);
        CurrentSyncRequest = 0;
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(this->SelfId(), this->ActorActivityType());
        auto& record = *response->Record.MutableReplicaSubscriberResponse();

        ActorIdToProto(Parent, record.MutableParent());
        ActorIdToProto(Replica, record.MutableReplica());

        record.SetDomainOwnerId(DomainOwnerId);
        record.SetCurrentSyncRequest(CurrentSyncRequest);

        if constexpr (std::is_same_v<TPath, TString>) {
            record.SetPath(Path);
        } else {
            record.MutablePathId()->SetOwnerId(Path.OwnerId);
            record.MutablePathId()->SetLocalPathId(Path.LocalPathId);
        }

        this->Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void PassAway() override {
        YDB_LOG_CREATE_CONTEXT(LogPrefix());
        if (Replica.NodeId() != this->SelfId().NodeId()) {
            this->Send(MakeInterconnectProxyId(Replica.NodeId()), new TEvents::TEvUnsubscribe());
        }

        this->Send(Replica, new NInternalEvents::TEvUnsubscribe(Path));
        this->Send(Parent, new TEvents::TEvGone());

        TMonitorableActor<TDerived>::PassAway();
    }

    NJson::TJsonMap MonAttributes() const override {
        return {
            {"Parent", TMonitorableActor<TDerived>::PrintActorIdAttr(NKikimrServices::TActivity::SCHEME_BOARD_SUBSCRIBER_PROXY_ACTOR, Parent)},
            {"Replica", TMonitorableActor<TDerived>::PrintActorIdAttr(NKikimrServices::TActivity::SCHEME_BOARD_REPLICA_ACTOR, Replica)},
            {"Path", ToString(Path)},
        };
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_REPLICA_SUBSCRIBER_ACTOR;
    }

    NStructuredLog::TStructuredMessage LogPrefix() {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "TReplicaSubscriber"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", this->SelfId()},
            {"path", Path});
    }

    explicit TReplicaSubscriber(
            const TActorId& parent,
            const TActorId& replica,
            const TPath& path,
            const ui64 domainOwnerId)
        : Parent(parent)
        , Replica(replica)
        , Path(path)
        , DomainOwnerId(domainOwnerId)
        , CurrentSyncRequest(0)
    {
    }

    void Bootstrap(const TActorContext&) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix());
        TMonitorableActor<TDerived>::Bootstrap();

        this->Send(Replica, new NInternalEvents::TEvSubscribe(Path, DomainOwnerId),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
        this->Become(&TDerived::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix(),
            {"actorStateFn", "StateWork"});

        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvNotify, Handle);
            hFunc(NInternalEvents::TEvSyncVersionRequest, Handle);
            hFunc(NInternalEvents::TEvSyncVersionResponse, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvStateStorage::TEvReplicaShutdown::EventType, PassAway);
            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, PassAway);
            cFunc(TEvents::TEvUndelivered::EventType, PassAway);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    using TBase = TReplicaSubscriber<TPath, TDerived>;

private:
    const TActorId Parent;
    const TActorId Replica;
    const TPath Path;
    const ui64 DomainOwnerId;

    ui64 CurrentSyncRequest;

}; // TReplicaSubscriber

class TReplicaSubscriberByPath: public TReplicaSubscriber<TString, TReplicaSubscriberByPath> {
public:
    using TBase::TBase;
};

class TReplicaSubscriberByPathId: public TReplicaSubscriber<TPathId, TReplicaSubscriberByPathId> {
public:
    using TBase::TBase;
};

template <typename TPath, typename TDerived, typename TReplicaDerived>
class TSubscriberProxy: public TMonitorableActor<TDerived> {
    void Sleep() {
        YDB_LOG_TRACE("Sleep",
            {"delay", Delay});

        if (CurrentSyncRequest) {
            this->Send(Parent, new NInternalEvents::TEvSyncVersionResponse(0), 0, CurrentSyncRequest);
            CurrentSyncRequest = 0;
        }

        ReplicaSubscriber = TActorId();
        this->Send(Parent, new NInternalEvents::TEvNotifyBuilder(Path, true));
        this->Become(&TDerived::StateSleep, Delay, new TEvents::TEvWakeup());
        Delay = Min(Delay * 2, MaxDelay);
    }

    void Handle(NInternalEvents::TEvNotify::TPtr& ev) {
        if (ev->Sender != ReplicaSubscriber) {
            return;
        }
        if (const auto& record = ev->Get()->GetRecord(); !ClusterStatesMatch(ClusterState, record)) {
            YDB_LOG_DEBUG("Cluster state mismatch in replica notification",
                {"sender", ev->Sender},
                {"clusterState", ClusterState},
                {"state", record.GetClusterState().ShortDebugString()});
            this->Send(ReplicaSubscriber, new TEvents::TEvPoisonPill());
            return Sleep();
        }

        this->Send(Parent, ev->Release().Release(), 0, ev->Cookie);
        Delay = DefaultDelay;
    }

    void Handle(NInternalEvents::TEvSyncVersionRequest::TPtr& ev) {
        CurrentSyncRequest = ev->Cookie;
        this->Send(ReplicaSubscriber, ev->Release().Release(), 0, ev->Cookie);
    }

    void HandleSleep(NInternalEvents::TEvSyncVersionRequest::TPtr& ev) {
        YDB_LOG_TRACE("HandleSleep",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        this->Send(Parent, new NInternalEvents::TEvSyncVersionResponse(0), 0, ev->Cookie);
    }

    void Handle(NInternalEvents::TEvSyncVersionResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"request", CurrentSyncRequest});

        if (ev->Sender != ReplicaSubscriber || ev->Cookie != CurrentSyncRequest) {
            return;
        }

        this->Send(Parent, ev->Release().Release(), 0, ev->Cookie);
        CurrentSyncRequest = 0;
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(this->SelfId(), this->ActorActivityType());
        auto& record = *response->Record.MutableSubscriberProxyResponse();

        ActorIdToProto(Parent, record.MutableParent());
        ActorIdToProto(Replica, record.MutableReplica());
        ActorIdToProto(ReplicaSubscriber, record.MutableReplicaSubscriber());

        record.SetDomainOwnerId(DomainOwnerId);
        record.SetCurrentSyncRequest(CurrentSyncRequest);

        if constexpr (std::is_same_v<TPath, TString>) {
            record.SetPath(Path);
        } else {
            record.MutablePathId()->SetOwnerId(Path.OwnerId);
            record.MutablePathId()->SetLocalPathId(Path.LocalPathId);
        }

        this->Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void Handle(TEvents::TEvGone::TPtr& ev) {
        if (ev->Sender != ReplicaSubscriber) {
            return;
        }

        Sleep();
    }

    void PassAway() override {
        YDB_LOG_CREATE_CONTEXT(LogPrefix());
        if (ReplicaSubscriber) {
            this->Send(ReplicaSubscriber, new TEvents::TEvPoisonPill());
        }

        TMonitorableActor<TDerived>::PassAway();
    }

    NJson::TJsonMap MonAttributes() const override {
        return {
            {"Parent", TMonitorableActor<TDerived>::PrintActorIdAttr(NKikimrServices::TActivity::SCHEME_BOARD_SUBSCRIBER_ACTOR, Parent)},
            {"ReplicaIndex", TStringBuilder() << ReplicaIndex << '/' << TotalReplicas},
            {"Path", ToString(Path)},
        };
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_SUBSCRIBER_PROXY_ACTOR;
    }

    NStructuredLog::TStructuredMessage LogPrefix() {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "TSubscriberProxy"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", this->SelfId()},
            {"path", Path});
    }

    explicit TSubscriberProxy(
            const TActorId& parent,
            const ui32 replicaIndex,
            const ui32 totalReplicas,
            const TActorId& replica,
            const TPath& path,
            const ui64 domainOwnerId,
            const TClusterState& clusterState)
        : Parent(parent)
        , ReplicaIndex(replicaIndex)
        , TotalReplicas(totalReplicas)
        , Replica(replica)
        , Path(path)
        , DomainOwnerId(domainOwnerId)
        , ClusterState(clusterState)
        , Delay(DefaultDelay)
        , CurrentSyncRequest(0)
    {
    }

    void Bootstrap(const TActorContext&) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix());
        TMonitorableActor<TDerived>::Bootstrap();

        ReplicaSubscriber = this->RegisterWithSameMailbox(new TReplicaDerived(this->SelfId(), Replica, Path, DomainOwnerId));
        this->Become(&TDerived::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix(),
            {"actorStateFn", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvNotify, Handle);
            hFunc(NInternalEvents::TEvSyncVersionRequest, Handle);
            hFunc(NInternalEvents::TEvSyncVersionResponse, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            hFunc(TEvents::TEvGone, Handle);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STFUNC(StateSleep) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix(),
            {"actorStateFn", "StateSleep"});
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvSyncVersionRequest, HandleSleep);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            CFunc(TEvents::TEvWakeup::EventType, Bootstrap);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    using TBase = TSubscriberProxy<TPath, TDerived, TReplicaDerived>;

private:
    const TActorId Parent;
    const ui32 ReplicaIndex;
    const ui32 TotalReplicas;
    TActorId Replica;
    const TPath Path;
    const ui64 DomainOwnerId;
    TClusterState ClusterState;

    TActorId ReplicaSubscriber;
    TDuration Delay;

    ui64 CurrentSyncRequest;

    static constexpr TDuration DefaultDelay = TDuration::MilliSeconds(10);
    static constexpr TDuration MaxDelay = TDuration::Seconds(5);

}; // TSubscriberProxy

class TSubscriberProxyByPath: public TSubscriberProxy<TString, TSubscriberProxyByPath, TReplicaSubscriberByPath> {
public:
    using TBase::TBase;
};

class TSubscriberProxyByPathId: public TSubscriberProxy<TPathId, TSubscriberProxyByPathId, TReplicaSubscriberByPathId> {
public:
    using TBase::TBase;
};

template <typename TPath, typename TDerived, typename TProxyDerived>
class TSubscriber: public TMonitorableActor<TDerived> {

    struct TProxyInfo {
        TActorId Proxy;
        TActorId Replica;
    };

    struct TProxyGroup {
        TVector<TProxyInfo> Proxies;
        ui32 Quorum = 0;
    };

    template <typename TNotify, typename... Args>
    static THolder<TNotify> BuildNotify(const NKikimrSchemeBoard::TEvNotify& record, Args&&... args) {
        THolder<TNotify> notify;

        TString path;
        TPathId pathId;

        if (record.HasPath()) {
            path = record.GetPath();
        }
        if (record.HasPathOwnerId() && record.HasLocalPathId()) {
            pathId = TPathId(record.GetPathOwnerId(), record.GetLocalPathId());
        }

        Y_ABORT_UNLESS(path || pathId);

        if (!pathId) {
            notify = MakeHolder<TNotify>(path, std::forward<Args>(args)...);
        } else if (!path) {
            notify = MakeHolder<TNotify>(pathId, std::forward<Args>(args)...);
        } else {
            notify = MakeHolder<TNotify>(path, pathId, std::forward<Args>(args)...);
        }

        return notify;
    }

    bool IsEligible(const TState& state, const TPathId* pathId) const {
        return (!SchemeBoardReplicaGroup || state.Strong) && (!pathId || state.PresentPathId() == *pathId);
    }

    TMap<TActorId, TState>::const_iterator SelectStateImpl(const TPathId* pathId = nullptr) const {
        Y_ABORT_UNLESS(!States.empty());

        auto newest = States.end();
        for (auto it = States.begin(); it != States.end(); ++it) {
            if (!IsEligible(it->second, pathId)) {
                continue;
            }
            if (newest == States.end() || newest->second.LessThan(it->second)) {
                newest = it;
            }
        }

        return newest;
    }

    enum class ENotificationQuorum { Pending, Ready, Unavailable };

    ENotificationQuorum GetNotificationQuorum(const TPathId* pathId = nullptr) const {
        bool ready = true;
        for (const auto& group : ProxyGroups) {
            ui32 successes = 0;
            ui32 failures = 0;
            for (const auto& proxy : group.Proxies) {
                if (const auto* state = States.FindPtr(proxy.Proxy)) {
                    if (IsEligible(*state, pathId)) {
                        ++successes;
                    } else {
                        ++failures;
                    }
                }
            }
            if (SchemeBoardReplicaGroup && group.Proxies.size() - failures < group.Quorum) {
                return ENotificationQuorum::Unavailable;
            }
            ready &= successes >= group.Quorum;
        }
        return ready ? ENotificationQuorum::Ready : ENotificationQuorum::Pending;
    }

    TMap<TActorId, TState>::const_iterator SelectConfirmedIncarnation() const {
        // A majority in every group must also be a majority in the first one.
        THashMap<TPathId, ui32> votes;
        const auto& group = ProxyGroups.front();
        for (const auto& proxy : group.Proxies) {
            if (const auto* state = States.FindPtr(proxy.Proxy); state && state->Strong) {
                const TPathId id = state->PresentPathId();
                if (++votes[id] == group.Quorum) {
                    if (GetNotificationQuorum(&id) == ENotificationQuorum::Ready) {
                        return SelectStateImpl(&id);
                    }
                    break;
                }
            }
        }
        return States.end();
    }

    void NotifyUnavailable() {
        if (!UnavailableReported) {
            UnavailableReported = true;
            this->Send(Owner, new TSchemeBoardEvents::TEvNotifyDelete(Path, false));
        }
    }

    void ReportUnavailable() {
        QuorumWaitCookie = 0;
        NotifyUnavailable();
        if (CurrentSyncRequest) {
            this->Send(Owner, new NInternalEvents::TEvSyncResponse(Path, true), 0, CurrentSyncRequest);
            CurrentSyncRequest = 0;
            PendingSync.clear();
            ReceivedSync.clear();
        }
        if (DelayedSyncRequest) {
            this->Send(Owner, new NInternalEvents::TEvSyncResponse(Path, true), 0, DelayedSyncRequest);
            DelayedSyncRequest = 0;
        }
    }

    void EnqueueSyncRequest(NInternalEvents::TEvSyncRequest::TPtr& ev) {
        DelayedSyncRequest = Max(DelayedSyncRequest, ev->Cookie);
    }

    void StartQuorumWaitTimeout() {
        if (SchemeBoardReplicaGroup && DelayedSyncRequest && !QuorumWaitCookie) {
            QuorumWaitCookie = DelayedSyncRequest;
            this->Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup(QuorumWaitCookie));
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (QuorumWaitCookie && ev->Get()->Tag == QuorumWaitCookie) {
            ReportUnavailable();
        }
    }

    bool MaybeRunVersionSync() {
        YDB_LOG_TRACE("MaybeRunVersionSync",
            {"request", DelayedSyncRequest});
        if (!DelayedSyncRequest) {
            return false;
        }

        CurrentSyncRequest = DelayedSyncRequest;
        DelayedSyncRequest = 0;
        QuorumWaitCookie = 0;

        Y_ABORT_UNLESS(PendingSync.empty());
        for (const auto& proxyGroup : ProxyGroups) {
            for (const auto& [proxy, _] : proxyGroup.Proxies) {
                this->Send(proxy, new NInternalEvents::TEvSyncVersionRequest(Path), 0, CurrentSyncRequest);
                PendingSync.emplace(proxy);
            }
        }

        return true;
    }

    void Handle(NInternalEvents::TEvNotify::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        if (!IsValidNotification(Path, ev->Get()->GetRecord())) {
            YDB_LOG_ERROR("Suspicious",
                {"ev", ev->Get()->ToString()},
                {"sender", ev->Sender});
            return;
        }

        if (!ProxyToGroupMap.contains(ev->Sender)) {
            YDB_LOG_ERROR("Unknown",
                {"ev", ev->Get()->ToString()},
                {"sender", ev->Sender});
            return;
        }

        // TEvNotify message is consumed here, can't be used after this point
        TNotifyResponse notifyResponse = TNotifyResponse::FromNotify(std::move(*ev->Get()->MutableRecord()));
        TNotifyResponse* selectedNotify = &notifyResponse;

        const bool collectResponses = SchemeBoardReplicaGroup || GetNotificationQuorum() != ENotificationQuorum::Ready;
        States[ev->Sender] = TState::FromNotify(notifyResponse);
        if (collectResponses) {
            // Rotated groups can lose and regain a ready quorum as replicas finish populating or reconnect.
            Responses[ev->Sender] = std::move(notifyResponse);
            switch (GetNotificationQuorum()) {
            case ENotificationQuorum::Pending:
                if (SchemeBoardReplicaGroup && State && State->Strong) {
                    ReportUnavailable();
                }
                return;
            case ENotificationQuorum::Unavailable:
                ReportUnavailable();
                return;
            case ENotificationQuorum::Ready:
                break;
            }
        }

        auto newest = SelectStateImpl();
        Y_ABORT_UNLESS(newest != States.end());
        const bool wasAbsent = SchemeBoardReplicaGroup && State && State->IsConfirmedAbsence();
        const bool hasAbsence = SchemeBoardReplicaGroup && std::ranges::any_of(States, [](const auto& entry) {
            return entry.second.IsConfirmedAbsence();
        });
        if ((wasAbsent || hasAbsence) && !newest->second.Deleted) {
            if (wasAbsent && StateChangedSinceResolve) {
                // A delayed positive can belong to the incarnation whose deletion was just confirmed by name.
                ReportUnavailable();
                ResolveReplicas();
                return;
            }
            // Version zero cannot order a confirmed absence against a live reply from a stale replica.
            newest = SelectConfirmedIncarnation();
            if (newest == States.end()) {
                return ReportUnavailable();
            }
        }
        if (collectResponses) {
            selectedNotify = &Responses.at(newest->first);
        }
        const TState& newestState = newest->second;
        TString reason;

        const bool confirmsState = State && (*State == newestState || (SchemeBoardReplicaGroup && State->Deleted &&
            (newestState.IsConfirmedAbsence() || (wasAbsent && !State->Version && newestState.Deleted))));
        if (confirmsState) {
            if (!UnavailableReported) {
                return;
            }
            // A restarted replica can confirm absence without retaining the original tombstone and its version.
            YDB_LOG_INFO("Restore last state",
                {"owner", Owner},
                {"state", *State});
        } else if (SchemeBoardReplicaGroup && State && !State->Deleted && newestState.IsConfirmedAbsence()) {
            if (StateChangedSinceResolve) {
                // These negative replies may predate the live path we observed on a different replica.
                // Fresh subscriptions ask the owning SchemeShard to confirm absence again.
                ReportUnavailable();
                ResolveReplicas();
                return;
            }
            // Describe confirms absence by name without the PathId or the version of the dropped path.
            State = State->Tombstone();
        } else if (!State) {
            YDB_LOG_NOTICE("Set up state",
                {"owner", Owner},
                {"state", newestState});
            State = newestState;
        } else if (State->LessThan(newestState, reason)) {
            YDB_LOG_NOTICE("New",
                {"reason", reason},
                {"owner", Owner},
                {"state", *State},
                {"newestState", newestState});
            State = newestState;
        } else if (!State->Deleted && newestState.Deleted && newestState.Strong &&
                (!SchemeBoardReplicaGroup || newestState.Version.PathId == State->DomainId)) {
            YDB_LOG_NOTICE("Path was deleted new",
                {"owner", Owner},
                {"state", *State},
                {"newestState", newestState});
            State = newestState;
        } else {
            YDB_LOG_INFO("Other",
                {"reason", reason},
                {"owner", Owner},
                {"state", *State},
                {"newestState", newestState});
            if (SchemeBoardReplicaGroup) {
                // The ready replicas are all behind the last state observed by this subscriber.
                ReportUnavailable();
            }
            return;
        }

        UnavailableReported = false;
        StateChangedSinceResolve |= !confirmsState;
        if (collectResponses && !CurrentSyncRequest) {
            MaybeRunVersionSync();
        }
        const auto& record = selectedNotify->Notify;

        if (!record.GetIsDeletion()) {
            NKikimrScheme::TEvDescribeSchemeResult proto = selectedNotify->GetDescribeSchemeResult();
            YDB_LOG_TRACE("Send notification to the owner",
                {"owner", Owner},
                {"proto", proto.ShortDebugString()});
            this->Send(Owner, BuildNotify<TSchemeBoardEvents::TEvNotifyUpdate>(record, std::move(proto)));
        } else {
            YDB_LOG_TRACE("Send deletion notification to the owner",
                {"owner", Owner});
            this->Send(Owner, BuildNotify<TSchemeBoardEvents::TEvNotifyDelete>(record, record.GetStrong()));
        }
    }

    void Handle(NInternalEvents::TEvSyncRequest::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        if (ev->Sender != Owner) {
            YDB_LOG_WARN("Suspicious",
                {"ev", ev->Get()->ToString()},
                {"sender", ev->Sender},
                {"owner", Owner});
            return;
        }

        EnqueueSyncRequest(ev);

        if (UnavailableReported) {
            // A reachable quorum may still be behind the last version delivered to the owner.
            return ReportUnavailable();
        }
        if (PendingSync) {
            YDB_LOG_TRACE("Pending sync");
            return;
        }
        switch (GetNotificationQuorum()) {
        case ENotificationQuorum::Unavailable:
            ReportUnavailable();
            return;
        case ENotificationQuorum::Pending:
            StartQuorumWaitTimeout();
            return;
        case ENotificationQuorum::Ready:
            break;
        }

        Y_ABORT_UNLESS(MaybeRunVersionSync());
    }

    void Handle(NInternalEvents::TEvSyncVersionResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        if (ev->Cookie != CurrentSyncRequest) {
            YDB_LOG_DEBUG("Sync cookie mismatch",
                {"sender", ev->Sender},
                {"cookie", ev->Cookie},
                {"currentCookie", CurrentSyncRequest});
            return;
        }

        auto it = PendingSync.find(ev->Sender);
        if (it == PendingSync.end()) {
            YDB_LOG_DEBUG("Unexpected sync response",
                {"sender", ev->Sender},
                {"cookie", ev->Cookie});
            return;
        }

        if (!ProxyToGroupMap.contains(ev->Sender)) {
            YDB_LOG_ERROR("Sync sender is unknown",
                {"sender", ev->Sender},
                {"cookie", ev->Cookie});
            return;
        }

        const auto& record = ev->Get()->Record;
        const bool clusterStatesMatch = ClusterStatesMatch(ClusterState, record);
        if (!clusterStatesMatch) {
            YDB_LOG_INFO("Cluster State mismatch in sync version response",
                {"sender", ev->Sender},
                {"cookie", ev->Cookie},
                {"clusterState", ClusterState},
                {"state", record.GetClusterState().ShortDebugString()});
        }

        PendingSync.erase(it);
        Y_ABORT_UNLESS(!ReceivedSync.contains(ev->Sender));
        // Treat both partial syncs and configuration mismatches as sync failures.
        ReceivedSync[ev->Sender] = record.GetPartial() || !clusterStatesMatch;

        TVector<ui32> successesByGroup(ProxyGroups.size(), 0);
        TVector<ui32> failuresByGroup(ProxyGroups.size(), 0);
        for (const auto& [proxy, partial] : ReceivedSync) {
            const auto* groupIdx = ProxyToGroupMap.FindPtr(proxy);
            if (!groupIdx) {
                YDB_LOG_NOTICE("Previously received sync sender is currently unknown",
                    {"sender", proxy});
                continue;
            }
            if (!partial) {
                ++successesByGroup[*groupIdx];
            } else {
                ++failuresByGroup[*groupIdx];
            }
        }
        bool syncIsComplete = true;
        bool syncFailed = false;
        for (size_t groupIdx : xrange(ProxyGroups.size())) {
            const ui32 size = ProxyGroups[groupIdx].Proxies.size();
            const ui32 quorum = ProxyGroups[groupIdx].Quorum;
            if (size - failuresByGroup[groupIdx] < quorum) {
                YDB_LOG_NOTICE("Sync quorum is unreachable",
                    {"cookie", ev->Cookie},
                    {"group", groupIdx},
                    {"size", size},
                    {"quorum", quorum},
                    {"successes", successesByGroup[groupIdx]},
                    {"failures", failuresByGroup[groupIdx]});
                syncFailed = true;
                break;
            }
            syncIsComplete &= successesByGroup[groupIdx] >= quorum;
        }
        if (!syncFailed && !syncIsComplete) {
            return;
        }

        this->Send(Owner, new NInternalEvents::TEvSyncResponse(Path, syncFailed), 0, ev->Cookie);

        CurrentSyncRequest = 0;
        PendingSync.clear();
        ReceivedSync.clear();

        MaybeRunVersionSync();
    }

    static bool ShouldIgnore(const TEvStateStorage::TEvResolveReplicasList::TReplicaGroup& replicaGroup) {
        return replicaGroup.WriteOnly || replicaGroup.State == ERingGroupState::DISCONNECTED;
    }

    void Handle(TEvStateStorage::TEvResolveReplicasList::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& replicaGroups = ev->Get()->ReplicaGroups;

        if (replicaGroups.empty()) {
            Y_ABORT_UNLESS(ProxyGroups.empty());
            YDB_LOG_ERROR("Subscribe on unconfigured SchemeBoard");
            this->Become(&TDerived::StateCalm);
            return;
        }

        for (const auto& group : ProxyGroups) {
            for (const auto& [proxy, _] : group.Proxies) {
                this->Send(proxy, new TEvents::TEvPoisonPill());
            }
        }

        if (CurrentSyncRequest) {
            YDB_LOG_INFO("Delay current sync",
                {"request", CurrentSyncRequest});
            DelayedSyncRequest = Max(DelayedSyncRequest, CurrentSyncRequest);
            CurrentSyncRequest = 0;
        }

        ProxyToGroupMap.clear();
        ProxyGroups.clear();
        States.clear();
        Responses.clear();
        StateChangedSinceResolve = false;
        const auto nextGroup = ev->Get()->SchemeBoardReplicaGroup;
        if (nextGroup && State && State->Strong) {
            NotifyUnavailable();
        }
        if (!nextGroup || nextGroup != SchemeBoardReplicaGroup) {
            State.Clear();
        }
        SchemeBoardReplicaGroup = nextGroup;
        if (!SchemeBoardReplicaGroup) {
            QuorumWaitCookie = 0;
            UnavailableReported = false;
        }
        PendingSync.clear();
        ReceivedSync.clear();

        ClusterState.Generation = ev->Get()->ClusterStateGeneration;
        ClusterState.Guid = ev->Get()->ClusterStateGuid;

        for (size_t groupIdx = 0; groupIdx < replicaGroups.size(); ++groupIdx) {
            const auto& replicaGroup = replicaGroups[groupIdx];
            if (ShouldIgnore(replicaGroup)) {
                continue;
            }
            auto& proxyGroup = ProxyGroups.emplace_back();
            proxyGroup.Quorum = replicaGroup.Quorum;
            proxyGroup.Proxies.reserve(replicaGroup.Replicas.size());
            for (size_t i = 0; i < replicaGroup.Replicas.size(); ++i) {
                auto& proxy = proxyGroup.Proxies.emplace_back();
                proxy.Replica = replicaGroup.Replicas[i];
                proxy.Proxy = this->RegisterWithSameMailbox(
                    new TProxyDerived(
                        this->SelfId(),
                        i,
                        replicaGroup.Replicas.size(),
                        replicaGroup.Replicas[i],
                        Path,
                        DomainOwnerId,
                        ClusterState
                    )
                );
                ProxyToGroupMap[proxy.Proxy] = ProxyGroups.size() - 1;
            }
        }

        StartQuorumWaitTimeout();
        this->Become(&TDerived::StateWork);
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(this->SelfId(), this->ActorActivityType());
        auto& record = *response->Record.MutableSubscriberResponse();

        ActorIdToProto(Owner, record.MutableOwner());

        record.SetDomainOwnerId(DomainOwnerId);
        record.SetDelayedSyncRequest(DelayedSyncRequest);
        record.SetCurrentSyncRequest(CurrentSyncRequest);

        auto fillState = [](const auto& from, auto& to) {
            to.SetDeleted(from.Deleted);
            to.SetStrong(from.Strong);
            to.SetVersion(from.Version.Version);

            to.MutablePathId()->SetOwnerId(from.Version.PathId.OwnerId);
            to.MutablePathId()->SetLocalPathId(from.Version.PathId.LocalPathId);

            to.MutableDomainId()->SetOwnerId(from.DomainId.OwnerId);
            to.MutableDomainId()->SetLocalPathId(from.DomainId.LocalPathId);

            for (const auto tabletId : from.AbandonedSchemeShards) {
                to.AddAbandonedSchemeShards(tabletId);
            }
        };

        for (const auto& [proxy, state] : States) {
            auto& proxyState = *record.AddProxyStates();

            ActorIdToProto(proxy, proxyState.MutableProxy());
            fillState(state, *proxyState.MutableState());
        }

        if (UnavailableReported) {
            record.MutableState()->SetDeleted(true);
            record.MutableState()->SetStrong(false);
        } else if (State) {
            fillState(*State, *record.MutableState());
        }

        if constexpr (std::is_same_v<TPath, TString>) {
            record.SetPath(Path);
        } else {
            record.MutablePathId()->SetOwnerId(Path.OwnerId);
            record.MutablePathId()->SetLocalPathId(Path.LocalPathId);
        }

        this->Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void HandleUndelivered() {
        YDB_LOG_ERROR("Subscribe on unavailable SchemeBoard");
        this->Become(&TDerived::StateCalm);
    }

    void PassAway() override {
        for (const auto& group : ProxyGroups) {
            for (const auto& [proxy, _] : group.Proxies) {
                this->Send(proxy, new TEvents::TEvPoisonPill());
            }
        }
        TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, MakeStateStorageProxyID(),
            this->SelfId(), nullptr, 0));

        TMonitorableActor<TDerived>::PassAway();
    }

    NJson::TJsonMap MonAttributes() const override {
        return {
            {"Owner", ToString(Owner)},
            {"Path", ToString(Path)},
        };
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_SUBSCRIBER_ACTOR;
    }

    ::NActors::NStructuredLog::TStructuredMessage GetLogContext() {
        using namespace NActors::NStructuredLog;
        return YDB_LOG_CREATE_MESSAGE(
            {"selfId", this->SelfId()},
            {"actorName", "TSubscriber"},
            {"path", Path}
        );;
    }

    explicit TSubscriber(
            const TActorId& owner,
            const TPath& path,
            const ui64 domainOwnerId)
        : Owner(owner)
        , Path(path)
        , DomainOwnerId(domainOwnerId)
        , DelayedSyncRequest(0)
        , CurrentSyncRequest(0)
    {
    }

    void Bootstrap(const TActorContext&) {
        YDB_LOG_CREATE_CONTEXT(
            GetLogContext(),
            {"actorAction", "bootstrap"},
        );
        TMonitorableActor<TDerived>::Bootstrap();

        ResolveReplicas();
    }

    void ResolveReplicas() {
        this->Send(MakeStateStorageProxyID(), new TEvStateStorage::TEvResolveSchemeBoard(Path, true), IEventHandle::FlagTrackDelivery);
        this->Become(&TDerived::StateResolve);
    }

    STATEFN(StateResolve) {
        YDB_LOG_CREATE_CONTEXT(
            GetLogContext(),
            {"actorAction", "StateResolve"},
        );
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvSyncRequest, EnqueueSyncRequest); // from owner (cache)

            hFunc(TEvStateStorage::TEvResolveReplicasList, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvents::TEvUndelivered::EventType, HandleUndelivered);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(
            GetLogContext(),
            {"actorAction", "StateWork"},
        );
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvResolveReplicasList, Handle);

            hFunc(NInternalEvents::TEvNotify, Handle);
            hFunc(NInternalEvents::TEvSyncRequest, Handle); // from owner (cache)
            hFunc(NInternalEvents::TEvSyncVersionResponse, Handle); // from proxies
            hFunc(TEvents::TEvWakeup, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateCalm) {
        YDB_LOG_CREATE_CONTEXT(
            GetLogContext(),
            {"actorAction", "StateCalm"},
        );
        switch (ev->GetTypeRewrite()) {
            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    using TBase = TSubscriber<TPath, TDerived, TProxyDerived>;

private:
    const TActorId Owner;
    const TPath Path;
    const ui64 DomainOwnerId;

    THashMap<TActorId, ui32> ProxyToGroupMap;
    TVector<TProxyGroup> ProxyGroups;
    TMap<TActorId, TState> States;
    TMap<TActorId, TNotifyResponse> Responses;
    TMaybe<TState> State;
    bool UnavailableReported = false;
    bool StateChangedSinceResolve = false;
    ui32 SchemeBoardReplicaGroup = 0;

    ui64 DelayedSyncRequest;
    ui64 CurrentSyncRequest;
    ui64 QuorumWaitCookie = 0;
    TSet<TActorId> PendingSync;
    TMap<TActorId, bool> ReceivedSync;

    TClusterState ClusterState;

}; // TSubscriber

class TSubscriberByPath: public TSubscriber<TString, TSubscriberByPath, TSubscriberProxyByPath> {
public:
    using TBase::TBase;
};

class TSubscriberByPathId: public TSubscriber<TPathId, TSubscriberByPathId, TSubscriberProxyByPathId> {
public:
    using TBase::TBase;
};

} // NSchemeBoard

IActor* CreateSchemeBoardSubscriber(
    const TActorId& owner,
    const TString& path
) {
    auto *domain = AppData()->DomainsInfo->GetDomain();
    ui64 domainOwnerId = domain->SchemeRoot;
    return CreateSchemeBoardSubscriber(owner, path, domainOwnerId);
}

IActor* CreateSchemeBoardSubscriber(
    const TActorId& owner,
    const TString& path,
    const ui64 domainOwnerId
) {
    return new NSchemeBoard::TSubscriberByPath(owner, path, domainOwnerId);
}

IActor* CreateSchemeBoardSubscriber(
    const TActorId& owner,
    const TPathId& pathId,
    const ui64 domainOwnerId
) {
    return new NSchemeBoard::TSubscriberByPathId(owner, pathId, domainOwnerId);
}

IActor* CreateSchemeBoardSubscriber(
    const TActorId& owner,
    const TString& path,
    const EDeletionPolicy deletionPolicy
) {
    Y_UNUSED(deletionPolicy);
    return new NSchemeBoard::TSubscriberByPath(owner, path, 0);
}

IActor* CreateSchemeBoardSubscriber(
    const TActorId& owner,
    const TPathId& pathId,
    const EDeletionPolicy deletionPolicy
) {
    Y_UNUSED(deletionPolicy);
    return new NSchemeBoard::TSubscriberByPathId(owner, pathId, 0);
}

} // NKikimr

Y_DECLARE_OUT_SPEC(inline, NKikimr::NSchemeBoard::TPathVersion, o, x) {
    return x.Out(o);
}

Y_DECLARE_OUT_SPEC(inline, NKikimr::NSchemeBoard::TState, o, x) {
    return x.Out(o);
}
