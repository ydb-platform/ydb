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

#include <atomic>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEME_BOARD_SUBSCRIBER

namespace NKikimr {

using EDeletionPolicy = ESchemeBoardSubscriberDeletionPolicy;

namespace NSchemeBoard {

namespace {

    // One subscriber actor exists per (subscription, replica). Bound the bases
    // across all of them so large partition maps cannot grow with fan-out.
    constexpr size_t MaxRetainedDescriptionBytes = 64 * 1024 * 1024;
    constexpr size_t MinRetainedDescriptionBytes = 4096;
    std::atomic<size_t> RetainedDescriptionBytes = 0;

    class TNotifyDeltaBase {
        TString Description;
        TActorId Sender;
        TPathId PathId;
        ui64 Version = 0;

    public:
        TNotifyDeltaBase() = default;
        TNotifyDeltaBase(const TNotifyDeltaBase&) = delete;
        TNotifyDeltaBase& operator=(const TNotifyDeltaBase&) = delete;

        ~TNotifyDeltaBase() {
            Clear();
        }

        bool Restore(const TActorId& sender, NKikimrSchemeBoard::TEvNotify& record) const {
            const auto& delta = record.GetPathDescriptionDelta();
            TString restored;
            if (Description.empty() || Sender != sender || !record.GetStrong() || record.GetIsDeletion()
                || !record.HasPathOwnerId() || !record.HasLocalPathId()
                || PathId != TPathId(record.GetPathOwnerId(), record.GetLocalPathId())
                || !delta.HasBaseVersion() || Version != delta.GetBaseVersion() || Version >= record.GetVersion()
                || record.HasDescribeSchemeResultSerialized()
                || !TryApplyPathDescriptionDelta(Description, delta, restored))
            {
                return false;
            }

            record.ClearPathDescriptionDelta();
            record.SetDescribeSchemeResultSerialized(std::move(restored));
            return true;
        }

        bool Retain(const TActorId& sender, const NKikimrSchemeBoard::TEvNotify& record) {
            Clear();
            const auto& data = record.GetDescribeSchemeResultSerialized();
            if (data.size() < MinRetainedDescriptionBytes || !record.GetStrong() || record.GetIsDeletion()
                || !record.HasVersion() || !record.HasPathOwnerId() || !record.HasLocalPathId())
            {
                return false;
            }

            TString retained(data);
            const size_t bytes = retained.capacity();
            if (RetainedDescriptionBytes.fetch_add(bytes, std::memory_order_relaxed) + bytes
                    > MaxRetainedDescriptionBytes)
            {
                RetainedDescriptionBytes.fetch_sub(bytes, std::memory_order_relaxed);
                return false;
            }
            Description.swap(retained);
            Sender = sender;
            PathId = TPathId(record.GetPathOwnerId(), record.GetLocalPathId());
            Version = record.GetVersion();
            return true;
        }

        void Clear() {
            if (!Description.empty()) {
                const size_t bytes = Description.capacity();
                TString().swap(Description);
                RetainedDescriptionBytes.fetch_sub(bytes, std::memory_order_relaxed);
            }
        }
    };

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

        auto ack = MakeHolder<NInternalEvents::TEvNotifyAck>(record.GetVersion());
        const bool valid = IsValidNotification(Path, record);
        const bool deltaProtocol = ev->Cookie && Replica.NodeId() != this->SelfId().NodeId();
        if (record.HasPathDescriptionDelta()) {
            if (!deltaProtocol || !valid || !DeltaBase.Restore(ev->Sender, record)) {
                DeltaBase.Clear();
                ack->Record.SetRejectedPathDescriptionDelta(true);
                this->Send(ev->Sender, ack.Release(), 0, ev->Cookie);
                return;
            }
            ev->Get()->InvalidateCachedByteSize();
        }

        if (deltaProtocol && valid && DeltaBase.Retain(ev->Sender, record)) {
            TPathId(record.GetPathOwnerId(), record.GetLocalPathId()).ToProto(*ack->Record.MutableRetainedPathId());
        } else {
            DeltaBase.Clear();
        }
        this->Send(ev->Sender, ack.Release(), 0, ev->Cookie);

        if (!valid) {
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
            this->Send(MakeInterconnectProxyId(Replica.NodeId()), NActors::NewEvent<TEvents::TEvUnsubscribe>());
        }

        this->Send(Replica, new NInternalEvents::TEvUnsubscribe(Path));
        this->Send(Parent, NActors::NewEvent<TEvents::TEvGone>());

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

        auto subscribe = MakeHolder<NInternalEvents::TEvSubscribe>(Path, DomainOwnerId);
        if (Replica.NodeId() != this->SelfId().NodeId()) {
            subscribe->Record.MutableCapabilities()->SetSupportsPathDescriptionDelta(true);
        }
        this->Send(Replica, subscribe.Release(),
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
    TNotifyDeltaBase DeltaBase;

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
        this->Become(&TDerived::StateSleep, Delay, NActors::NewEvent<TEvents::TEvWakeup>());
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

    TMap<TActorId, TState>::const_iterator SelectStateImpl() const {
        Y_ABORT_UNLESS(!States.empty());

        auto it = States.begin();
        auto newest = it;

        while (++it != States.end()) {
            if (newest->second.LessThan(it->second)) {
                newest = it;
            }
        }

        return newest;
    }

    const TState& SelectState() const {
        auto it = SelectStateImpl();
        Y_ABORT_UNLESS(it != States.end());
        return it->second;
    }

    TNotifyResponse* SelectResponse() {
        Y_ABORT_UNLESS(IsMajorityReached());

        auto newest = SelectStateImpl();
        Y_ABORT_UNLESS(newest != States.end());

        auto it = InitialResponses.find(newest->first);
        Y_ABORT_UNLESS(it != InitialResponses.end());

        return &it->second;
    }

    bool IsMajorityReached() const {
        TVector<ui32> responsesByGroup(ProxyGroups.size(), 0);
        for (const auto& [proxy, _] : InitialResponses) {
            if (const auto* groupIdx = ProxyToGroupMap.FindPtr(proxy)) {
                responsesByGroup[*groupIdx]++;
            } else {
                YDB_LOG_NOTICE("Previously received response sender is currently unknown",
                    {"sender", proxy});
            }
        }
        for (size_t groupIdx : xrange(ProxyGroups.size())) {
            if (responsesByGroup[groupIdx] <= ProxyGroups[groupIdx].Proxies.size() / 2) {
                return false;
            }
        }
        return true;
    }

    void EnqueueSyncRequest(NInternalEvents::TEvSyncRequest::TPtr& ev) {
        DelayedSyncRequest = Max(DelayedSyncRequest, ev->Cookie);
    }

    bool MaybeRunVersionSync() {
        YDB_LOG_TRACE("MaybeRunVersionSync",
            {"request", DelayedSyncRequest});
        if (!DelayedSyncRequest) {
            return false;
        }

        CurrentSyncRequest = DelayedSyncRequest;
        DelayedSyncRequest = 0;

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

        States[ev->Sender] = TState::FromNotify(notifyResponse);
        if (!IsMajorityReached()) {
            InitialResponses[ev->Sender] = std::move(notifyResponse);
            if (IsMajorityReached()) {
                MaybeRunVersionSync();
                selectedNotify = SelectResponse();
            } else {
                return;
            }
        }

        const TState& newestState = SelectState();
        TString reason;

        if (!State) {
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
        } else if (!State->Deleted && newestState.Deleted && newestState.Strong) {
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
            return;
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

        if (PendingSync) {
            YDB_LOG_TRACE("Pending sync");
            return;
        }
        if (!IsMajorityReached()) {
            YDB_LOG_TRACE("Haven't reached the majority");
            return;
        }

        Y_ABORT_UNLESS(MaybeRunVersionSync());
    }

    static bool IsSyncFinished(ui32 successes, ui32 failures, ui32 expectedTotal, ui32 half) {
        return successes > half || failures > half || successes + failures >= expectedTotal;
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
        for (size_t groupIdx : xrange(ProxyGroups.size())) {
            const ui32 size = ProxyGroups[groupIdx].Proxies.size();
            const ui32 half = size / 2;
            if (!IsSyncFinished(successesByGroup[groupIdx], failuresByGroup[groupIdx], size, half)) {
                YDB_LOG_DEBUG("Sync is in progress",
                    {"cookie", ev->Cookie},
                    {"group", groupIdx},
                    {"size", size},
                    {"half", half},
                    {"successes", successesByGroup[groupIdx]},
                    {"failures", failuresByGroup[groupIdx]});
                return;
            }
            syncIsComplete &= successesByGroup[groupIdx] > half;
            const auto finalMessage = TStringBuilder() << "Sync is done in the ring group"
                << ": cookie# " << ev->Cookie
                << ", ring group# " << groupIdx
                << ", size# " << size
                << ", half# " << half
                << ", successes# " << successesByGroup[groupIdx]
                << ", failures# " << failuresByGroup[groupIdx]
                << ", partial# " << !syncIsComplete;
            if (syncIsComplete) {
                YDB_LOG_DEBUG("Dump logPrefix, SelfId, path, finalMessage",
                    {"finalMessage", finalMessage});
            } else {
                YDB_LOG_NOTICE("Dump logPrefix, SelfId, path, finalMessage",
                    {"finalMessage", finalMessage});
            }
        }
        if (!syncIsComplete) {
            YDB_LOG_WARN("Sync is incomplete in one of the ring groups",
                {"cookie", ev->Cookie});
        }

        this->Send(Owner, NActors::NewEvent<NInternalEvents::TEvSyncResponse>(Path, !syncIsComplete), 0, ev->Cookie);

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
        InitialResponses.clear();
        State.Clear();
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

        if (State) {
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

        const TActorId proxy = MakeStateStorageProxyID();
        this->Send(proxy, NActors::NewEvent<TEvStateStorage::TEvResolveSchemeBoard>(Path, true), IEventHandle::FlagTrackDelivery);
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
    TMap<TActorId, TNotifyResponse> InitialResponses;
    TMaybe<TState> State;

    ui64 DelayedSyncRequest;
    ui64 CurrentSyncRequest;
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
