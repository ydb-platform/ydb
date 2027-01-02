#include "events.h"
#include "events_internal.h"
#include "events_schemeshard.h"
#include "helpers.h"
#include "monitorable_actor.h"
#include "opaque_path_description.h"
#include "populator.h"

#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>

#include <array>

#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEME_BOARD_POPULATOR

namespace NKikimr {
namespace NSchemeBoard {

namespace {

    struct TEvPrivate {
        enum EEv {
            EvPublicationComplete = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvRefreshUpdate,
            EvEnd,
        };

        static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE));

        struct TEvPublicationComplete: public TEventLocal<TEvPublicationComplete, EvPublicationComplete> {
            const TPathId PathId;
            const ui64 Version;
            const ui64 Cookie;

            TEvPublicationComplete(TPathId pathId, ui64 version, ui64 cookie)
                : PathId(pathId)
                , Version(version)
                , Cookie(cookie)
            {}
        };

        struct TEvRefreshUpdate: public TEventLocal<TEvRefreshUpdate, EvRefreshUpdate> {
            THolder<NInternalEvents::TEvUpdateBuilder> Update;

            explicit TEvRefreshUpdate(THolder<NInternalEvents::TEvUpdateBuilder> update)
                : Update(std::move(update))
            {}
        };
    };

    using TDelayedUpdates = TVector<THolder<IEventHandle>>;

    void ReplayUpdates(TDelayedUpdates& updates) {
        for (auto& update : updates) {
            TlsActivationContext->Send(update.Release());
        }

        TDelayedUpdates().swap(updates);
    }

} // anonymous

bool ShouldIgnore(const TStateStorageInfo::TRingGroup& ringGroup) {
    return ringGroup.State == ERingGroupState::DISCONNECTED;
}

bool ShouldIgnoreInQuorum(const TStateStorageInfo::TRingGroup& ringGroup) {
    return ShouldIgnore(ringGroup) || ringGroup.WriteOnly;
}

bool IsMajorityReached(const TStateStorageInfo::TRingGroup& ringGroup, ui32 ringGroupAcks) {
    return ringGroupAcks > ringGroup.NToSelect / 2;
}

class TReplicaPopulator: public TMonitorableActor<TReplicaPopulator> {
    void SendUpdate(THolder<NInternalEvents::TEvUpdateBuilder> update, ui64 cookie) {
        auto delta = std::move(update->Delta);
        const auto* acknowledged = AcknowledgedVersions.FindPtr(update->GetPathId());
        const bool canSendDelta = SendDeltas && delta && acknowledged
            && *acknowledged == delta->GetBaseVersion();
        const size_t fullWireSize = canSendDelta ? update->CalculateSerializedSize() : 0;
        if (CompressUpdates) {
            update->TryCompressPathDescription();
        }
        if (canSendDelta) {
            update->PreferPathDescriptionDelta(*delta, fullWireSize);
        }
        Send(Replica, std::move(update), IEventHandle::FlagTrackDelivery, cookie);
    }

    void ProcessSync(NInternalEvents::TEvDescribeResult* msg = nullptr, const TPathId& pathId = TPathId()) {
        if (msg == nullptr) {
            BatchSize = 0;
            Send(Parent, NActors::NewEvent<NInternalEvents::TEvRequestDescribe>(pathId, Replica));
            return;
        }

        if (msg->Commit) {
            auto commit = MakeHolder<NInternalEvents::TEvCommitRequest>(Owner, Generation);
            Send(Replica, std::move(commit), IEventHandle::FlagTrackDelivery);
            return;
        }

        auto update = msg->HasDescription()
            ? MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation, msg->Description)
            : MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation);

        if (msg->HasDeletedLocalPathIds()) {
            auto& deletedLocalPathIds = *update->Record.MutableDeletedLocalPathIds();

            deletedLocalPathIds.SetBegin(msg->DeletedPathBegin);
            deletedLocalPathIds.SetEnd(msg->DeletedPathEnd);

            CurPathId = TPathId(Owner, msg->DeletedPathEnd);
        }

        if (msg->HasDescription()) {
            if (msg->Description.Status != NKikimrScheme::StatusSuccess) {
                YDB_LOG_ERROR("Ignore description",
                    {"selfId", SelfId()},
                    {"description", msg->Description});
            } else {
                CurPathId = msg->Description.PathId;
                update->SetDescribeSchemeResultSerialized(std::move(msg->Description.DescribeSchemeResultSerialized));
            }
        }

        if (msg->HasMigratedPath()) {
            YDB_LOG_DEBUG("Ignore description of migrated path",
                {"selfId", SelfId()},
                {"owner", Owner},
                {"localPathId", msg->MigratedPathId});
            // this path should be described by another owner (tenant schemeshard)
            auto& migratedLocalPathIds = *update->Record.MutableMigratedLocalPathIds();
            migratedLocalPathIds.SetBegin(msg->MigratedPathId);
            migratedLocalPathIds.SetEnd(msg->MigratedPathId);

            CurPathId = TPathId(Owner, msg->MigratedPathId);
        }

        if (++BatchSize < BatchSizeLimit) {
            CurPathId = CurPathId.NextId();
            Send(Parent, NActors::NewEvent<NInternalEvents::TEvRequestDescribe>(CurPathId, Replica));
        } else {
            update->Record.SetNeedAck(true);
            BatchSize = 0;
        }

        SendUpdate(std::move(update), FullSyncCookie);
    }

    void ResumeSync(const TPathId& fromPathId) {
        ProcessSync(nullptr, fromPathId);
    }

    void EnqueueUpdate(THolder<NInternalEvents::TEvUpdateBuilder> update, TMaybe<ui64> publicationCookie, bool canSend) {
        const TPathId pathId = update->GetPathId();
        const auto& record = update->Record;
        const ui64 version = record.GetIsDeletion() ? Max<ui64>() : NSchemeBoard::GetPathVersion(record);

        if (canSend && UpdatesInFlight.size() < BatchSizeLimit) {
            bool needSend = true;

            auto it = UpdatesInFlight.find(pathId);
            if (it != UpdatesInFlight.end() && it->second.Version >= version) {
                needSend = false;
            }

            it = UpdatesRequested.find(pathId);
            if (it != UpdatesRequested.end()) {
                UpdatesInFlight[pathId].Merge(it->second);
                UpdatesRequested.erase(it);
            }

            auto& pending = UpdatesInFlight[pathId];
            pending.Version = Max(pending.Version, version);
            if (publicationCookie) {
                pending.AddPublication(version, *publicationCookie);
            }
            if (needSend) {
                // Publication cookies are retained in UpdatesInFlight. The
                // replica only needs to echo the kind of update being ACKed.
                SendUpdate(std::move(update), HandshakeCookie);
            }
        } else {
            auto it = UpdatesRequested.find(pathId);
            if (it != UpdatesRequested.end()) {
                Updates[pathId].Merge(it->second);
                UpdatesRequested.erase(it);
            }

            auto& pending = Updates[pathId];
            pending.Version = Max(pending.Version, version);
            if (publicationCookie) {
                pending.AddPublication(version, *publicationCookie);
            }
        }
    }

    void EnqueueUpdate(NInternalEvents::TEvUpdate::TPtr& ev, bool canSend = false) {
        auto update = THolder<NInternalEvents::TEvUpdateBuilder>(
            static_cast<NInternalEvents::TEvUpdateBuilder*>(ev->Release().Release()));
        EnqueueUpdate(std::move(update), TMaybe<ui64>(ev->Cookie), canSend);
    }

    void EnqueueUpdate(TEvPrivate::TEvRefreshUpdate::TPtr& ev, bool canSend = false) {
        EnqueueUpdate(std::move(ev->Get()->Update), Nothing(), canSend);
    }

    void Handle(TEvPrivate::TEvRefreshUpdate::TPtr& ev) {
        EnqueueUpdate(ev, true);
    }

    void Handle(TEvPrivate::TEvPublicationComplete::TPtr& ev) {
        Y_ABORT_UNLESS(ev->Sender == Parent);
        const auto* msg = ev->Get();
        for (auto* updates : {&Updates, &UpdatesRequested, &UpdatesInFlight}) {
            if (auto it = updates->find(msg->PathId); it != updates->end()) {
                it->second.ForgetPublication(msg->Version, msg->Cookie);
            }
        }
    }

    void DequeueUpdate(NSchemeshardEvents::TEvUpdateAck::TPtr& ev) {
        const TPathId pathId = ev->Get()->GetPathId();
        const ui64 version = ev->Get()->Record.GetVersion();

        auto it = UpdatesInFlight.find(pathId);
        if (it != UpdatesInFlight.end()) {
            const auto txIds = it->second.AckVersion(version);
            if (it->second.Versions.empty() && version >= it->second.Version) {
                UpdatesInFlight.erase(it);
            }

            for (ui64 txId : txIds) {
                Send(Parent, new NSchemeshardEvents::TEvUpdateAck(Owner, Generation, pathId, version), 0, txId);
            }
        }

        if (UpdatesInFlight.size() < BatchSizeLimit) {
            RequestUpdate();
        }
    }

    bool RequestUpdate() {
        if (UpdatesRequested.size() >= BatchSizeLimit) {
            return false;
        }

        auto it = Updates.begin();
        if (it == Updates.end()) {
            return false;
        }

        UpdatesRequested[it->first].Merge(it->second);
        Send(Parent, NActors::NewEvent<NInternalEvents::TEvRequestUpdate>(it->first));
        Updates.erase(it);

        return true;
    }

    void RequestUpdates() {
        auto move = [](auto& src, auto& dst) {
            for (const auto& [pathId, pending] : src) {
                dst[pathId].Merge(pending);
            }
            src.clear();
        };

        move(UpdatesRequested, Updates);
        move(UpdatesInFlight, Updates);
        while (RequestUpdate());
    }

    template <typename TEvent, typename T>
    bool Check(TEvent& ev, T this_, T that, const TString& what) {
        if (this_ != that) {
            YDB_LOG_ERROR(TStringBuilder() << "Suspicious " << what,
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"expected", this_},
                {"got", that});
            return false;
        }

        return true;
    }

    template <typename TEvent>
    bool CheckOwner(TEvent& ev) {
        return Check(ev, Owner, ev->Get()->Record.GetOwner(), "owner");
    }

    template <typename TEvent>
    bool CheckGeneration(TEvent& ev) {
        return Check(ev, Generation, ev->Get()->Record.GetGeneration(), "generation");
    }

    void Handle(NInternalEvents::TEvHandshakeResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        if (ev->Cookie != HandshakeCookie || !CheckOwner(ev)) {
            return;
        }

        const auto& record = ev->Get()->Record;
        const ui64 generation = record.GetGeneration();
        if (generation > Generation) {
            YDB_LOG_CRIT("Keep calm",
                {"selfId", SelfId()});
            Become(&TThis::StateCalm);
        } else {
            YDB_LOG_NOTICE("Successful handshake",
                {"selfId", SelfId()},
                {"replica", ev->Sender});

            const bool remote = Replica.NodeId() != SelfId().NodeId();
            CompressUpdates = !CompressionRejected && remote && record.GetSupportsLz4Update();
            SendDeltas = remote && record.GetSupportsPathDescriptionDelta();
            ConnectedReplica = ev->Sender;

            if (generation < Generation) {
                YDB_LOG_NOTICE("Start full sync",
                    {"selfId", SelfId()},
                    {"replica", ev->Sender});
                ProcessSync();
            } else {
                YDB_LOG_NOTICE("Resume sync",
                    {"selfId", SelfId()},
                    {"replica", ev->Sender},
                    {"fromPathId", LastAckedPathId.NextId()});
                ResumeSync(LastAckedPathId.NextId());
            }

            RequestUpdates();
            Become(&TThis::StateWork);
        }
    }

    void Handle(NInternalEvents::TEvDescribeResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        ProcessSync(ev->Get());
    }

    void Handle(NInternalEvents::TEvUpdate::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        EnqueueUpdate(ev, true);
    }

    void Handle(NSchemeshardEvents::TEvUpdateAck::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        if (!CheckOwner(ev) || !CheckGeneration(ev)
            || (ev->Cookie != FullSyncCookie && ev->Cookie != HandshakeCookie))
        {
            return;
        }

        const auto& record = ev->Get()->Record;
        if (record.GetRejectedPathDescriptionDelta()) {
            if (SendDeltas && ev->Sender == ConnectedReplica && ev->Cookie == HandshakeCookie) {
                // The replica expects a new handshake. Pending publications will
                // be refreshed from the parent without a delta candidate.
                SomeSleep();
            }
            return;
        }

        if (record.GetRejectedLz4()) {
            if (ev->Sender.NodeId() == Replica.NodeId()) {
                CompressionRejected = true;
                CompressUpdates = false;
                SomeSleep();
            }
            return;
        }

        if (ev->Cookie == FullSyncCookie && ev->Get()->GetPathId() == CurPathId) {
            LastAckedPathId = CurPathId;

            CurPathId = CurPathId.NextId();
            Send(Parent, NActors::NewEvent<NInternalEvents::TEvRequestDescribe>(CurPathId, Replica));
        }

        if (SendDeltas && ev->Sender == ConnectedReplica && ev->Cookie == HandshakeCookie) {
            const TPathId pathId = ev->Get()->GetPathId();
            const ui64 version = record.GetVersion();
            if (version && version != Max<ui64>()) {
                if (AcknowledgedVersions.size() >= MaxAcknowledgedVersions
                    && !AcknowledgedVersions.contains(pathId))
                {
                    // Forgetting a base only makes the next update use a full description.
                    AcknowledgedVersions.clear();
                }
                AcknowledgedVersions[pathId] = version;
            } else {
                AcknowledgedVersions.erase(pathId);
            }
        }
        DequeueUpdate(ev);
    }

    void Handle(NInternalEvents::TEvCommitResponse::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        if (!CheckOwner(ev) || !CheckGeneration(ev)) {
            return;
        }

        LastAckedPathId = CurPathId.PrevId();
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        const auto limit = ev->Get()->Record.GetLimitRepeatedFields();

        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(SelfId(), ActorActivityType());
        auto& record = *response->Record.MutableReplicaPopulatorResponse();

        ActorIdToProto(Parent, record.MutableParent());
        ActorIdToProto(Replica, record.MutableReplica());

        record.SetOwner(Owner);
        record.SetGeneration(Generation);
        record.SetBatchSize(BatchSize);
        record.SetBatchSizeLimit(BatchSizeLimit);

        record.MutableCurPathId()->SetOwnerId(CurPathId.OwnerId);
        record.MutableCurPathId()->SetLocalPathId(CurPathId.LocalPathId);

        record.MutableLastAckedPathId()->SetOwnerId(LastAckedPathId.OwnerId);
        record.MutableLastAckedPathId()->SetLocalPathId(LastAckedPathId.LocalPathId);

        auto fillUpdates = [limit, &response = response->Record](const auto& from, auto& to) {
            ui32 count = 0;
            for (const auto& [pathId, pending] : from) {
                auto& update = *to.Add();

                update.MutablePathId()->SetOwnerId(pathId.OwnerId);
                update.MutablePathId()->SetLocalPathId(pathId.LocalPathId);

                NKikimrSchemeBoardMon::TReplicaPopulatorResponse::TUpdateInfo::TVersionInfo* info = nullptr;
                TMaybe<ui64> prevVersion;

                for (const auto& [version, txId] : pending.Versions) {
                    if (!prevVersion || *prevVersion != version) {
                        info = update.AddVersions();
                    }

                    Y_ABORT_UNLESS(info);
                    info->SetVersion(version);
                    info->AddTxIds(txId);
                    prevVersion = version;
                }

                if (++count >= limit) {
                    response.SetTruncated(true);
                    break;
                }
            }
        };

        fillUpdates(Updates, *record.MutableUpdates());
        fillUpdates(UpdatesRequested, *record.MutableUpdatesRequested());
        fillUpdates(UpdatesInFlight, *record.MutableUpdatesInFlight());

        Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void SomeSleep() {
        Become(&TThis::StateSleep, TDuration::MilliSeconds(50), NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void PassAway() override {
        if (Replica.NodeId() != SelfId().NodeId()) {
            Send(MakeInterconnectProxyId(Replica.NodeId()), NActors::NewEvent<TEvents::TEvUnsubscribe>());
        }

        TMonitorableActor::PassAway();
    }

    NJson::TJsonMap MonAttributes() const override {
        return {
            {"Parent", PrintActorIdAttr(NKikimrServices::TActivity::SCHEME_BOARD_POPULATOR_ACTOR, Parent)},
            {"Replica", PrintActorIdAttr(NKikimrServices::TActivity::SCHEME_BOARD_REPLICA_ACTOR, Replica)},
            {"Owner", Owner},
            {"Generation", Generation},
        };
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_REPLICA_POPULATOR_ACTOR;
    }

    explicit TReplicaPopulator(
            const TActorId& parent,
            const TActorId& replica,
            const ui64 owner,
            const ui64 generation)
        : Parent(parent)
        , Replica(replica)
        , Owner(owner)
        , Generation(generation)
        , BatchSize(0)
    {
    }

    void Bootstrap() {
        TMonitorableActor::Bootstrap();

        AcknowledgedVersions.clear();
        auto handshake = MakeHolder<NInternalEvents::TEvHandshakeRequest>(Owner, Generation);
        Send(Replica, std::move(handshake),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, ++HandshakeCookie);
        Become(&TThis::StateHandshake);
    }

    STATEFN(StateHandshake) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvHandshakeResponse, Handle);
            hFunc(NInternalEvents::TEvUpdate, EnqueueUpdate);
            hFunc(TEvPrivate::TEvRefreshUpdate, EnqueueUpdate);
            hFunc(TEvPrivate::TEvPublicationComplete, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, SomeSleep);

            cFunc(TEvents::TEvUndelivered::EventType, SomeSleep);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvDescribeResult, Handle);
            hFunc(NInternalEvents::TEvUpdate, Handle);
            hFunc(TEvPrivate::TEvRefreshUpdate, Handle);
            hFunc(TEvPrivate::TEvPublicationComplete, Handle);
            hFunc(NSchemeshardEvents::TEvUpdateAck, Handle);
            hFunc(NInternalEvents::TEvCommitResponse, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, SomeSleep);

            cFunc(TEvents::TEvUndelivered::EventType, SomeSleep);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateSleep) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvUpdate, EnqueueUpdate);
            hFunc(TEvPrivate::TEvRefreshUpdate, EnqueueUpdate);
            hFunc(TEvPrivate::TEvPublicationComplete, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvents::TEvWakeup::EventType, Bootstrap);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateCalm) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvPublicationComplete, Handle);
            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);

            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TActorId Replica;
    const ui64 Owner;
    const ui64 Generation;

    struct TPendingUpdate {
        ui64 Version = 0;
        TSet<std::pair<ui64, ui64>> Versions;
        TSet<std::pair<ui64, ui64>> VersionsByCookie;

        void AddPublication(ui64 version, ui64 cookie) {
            Versions.emplace(version, cookie);
            VersionsByCookie.emplace(cookie, version);
        }

        void ForgetPublication(ui64 version, ui64 cookie) {
            auto it = VersionsByCookie.lower_bound({cookie, 0});
            while (it != VersionsByCookie.end() && it->first == cookie && it->second <= version) {
                Versions.erase({it->second, cookie});
                it = VersionsByCookie.erase(it);
            }
        }

        TSet<ui64> AckVersion(ui64 version) {
            TSet<ui64> cookies;
            auto it = Versions.begin();
            while (it != Versions.end() && it->first <= version) {
                cookies.insert(it->second);
                VersionsByCookie.erase({it->second, it->first});
                it = Versions.erase(it);
            }
            return cookies;
        }

        void Merge(const TPendingUpdate& other) {
            Version = Max(Version, other.Version);
            Versions.insert(other.Versions.begin(), other.Versions.end());
            VersionsByCookie.insert(other.VersionsByCookie.begin(), other.VersionsByCookie.end());
        }
    };

    THashMap<TPathId, TPendingUpdate> Updates;
    THashMap<TPathId, TPendingUpdate> UpdatesRequested;
    THashMap<TPathId, TPendingUpdate> UpdatesInFlight;

    // Incremental ACKs echo the handshake cookie and cannot confirm a base
    // from an earlier connection. Full sync retains its separate cursor.
    static constexpr ui64 FullSyncCookie = 0;
    static constexpr size_t MaxAcknowledgedVersions = 256;
    THashMap<TPathId, ui64> AcknowledgedVersions;
    TActorId ConnectedReplica;
    bool SendDeltas = false;
    ui64 HandshakeCookie = 0;
    bool CompressUpdates = false;
    bool CompressionRejected = false;

    // used during sync
    TPathId CurPathId;
    TPathId LastAckedPathId;
    ui32 BatchSize;
    static constexpr ui32 BatchSizeLimit = 100;

}; // TReplicaPopulator

class TPopulator: public TMonitorableActor<TPopulator> {
    TConstArrayRef<TActorId> SelectReplicas(TPathId pathId, TStringBuf path) {
        SelectionReplicaCache.clear();

        const ui64 pathKey = GetSchemeBoardSelectionKey(path);
        const ui64 idKey = GetSchemeBoardSelectionKey(pathId);

        for (ui32 ringGroupIndex : xrange(GroupInfo->RingGroups.size())) {
            if (ShouldIgnore(GroupInfo->RingGroups[ringGroupIndex])) {
                continue;
            }
            TStateStorageInfo::TSelection selection;

            GroupInfo->SelectReplicas(pathKey, &selection, ringGroupIndex);
            SelectionReplicaCache.insert(SelectionReplicaCache.end(), selection.begin(), selection.end());

            GroupInfo->SelectReplicas(idKey, &selection, ringGroupIndex);
            for (const TActorId& replica : selection) {
                if (Find(SelectionReplicaCache, replica) == SelectionReplicaCache.end()) {
                    SelectionReplicaCache.emplace_back(replica);
                }
            }
        }

        if (SelectionReplicaCache) {
            return TConstArrayRef<TActorId>(&SelectionReplicaCache.front(), SelectionReplicaCache.size());
        } else {
            return TConstArrayRef<TActorId>();
        }
    }

    void Update(const TPathId pathId, const bool isDeletion, const ui64 cookie, TStringBuf path,
                const TOpaquePathDescription* previous = nullptr) {
        const auto* desc = Descriptions.FindPtr(pathId);
        Y_ABORT_UNLESS(desc || isDeletion);

        // Replay sends the latest description, so use its current path too.
        // Keep quorum routing in sync with the description actually sent.
        // The saved publication route is needed after deletion.
        auto& info = UpdateAcks.at(cookie);
        auto& route = info.Paths.at(pathId);
        const TStringBuf currentPath = desc ? TStringBuf(desc->Path) : path;
        if (route.Path != currentPath) {
            route.Path = currentPath;
            route.MinAckVersion = Max(route.MinAckVersion, isDeletion ? Max<ui64>() : desc->PathVersion);
            // Earlier ACKs describe the previous path, including those still
            // in flight. Require fresh ACKs of the description sent below.
            auto it = info.PathAcks.lower_bound({pathId, 0});
            for (; it != info.PathAcks.end() && it->first.first == pathId; ++it) {
                it->second.clear();
            }
        }
        TConstArrayRef<TActorId> replicas = SelectReplicas(pathId, route.Path);
        std::shared_ptr<const NKikimrSchemeBoard::TPathDescriptionDelta> delta;
        if (previous && previous->Path == desc->Path && previous->PathVersion < desc->PathVersion
            && desc->SubdomainPathId && AnyOf(replicas, [&](const auto& replica) {
                return replica.NodeId() != SelfId().NodeId();
            }))
        {
            NKikimrSchemeBoard::TPathDescriptionDelta candidate;
            if (TryBuildPathDescriptionDelta(previous->DescribeSchemeResultSerialized,
                    desc->DescribeSchemeResultSerialized, candidate))
            {
                candidate.SetBaseVersion(previous->PathVersion);
                delta = std::make_shared<NKikimrSchemeBoard::TPathDescriptionDelta>(std::move(candidate));
            }
        }
        for (const auto& replica : replicas) {
            const TActorId* replicaPopulator = ReplicaToReplicaPopulator.FindPtr(replica);
            Y_ABORT_UNLESS(replicaPopulator != nullptr);

            auto update = desc
                ? MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation, *desc, isDeletion)
                : MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation, pathId);
            if (!isDeletion) {
                update->SetDescribeSchemeResultSerialized(desc->DescribeSchemeResultSerialized);
                if (replica.NodeId() != SelfId().NodeId()) {
                    update->Delta = delta;
                }
            }
            update->Record.SetNeedAck(true);

            if (Find(route.ReplicaPopulators, *replicaPopulator) == route.ReplicaPopulators.end()) {
                route.ReplicaPopulators.push_back(*replicaPopulator);
            }
            Send(*replicaPopulator, std::move(update), 0, cookie);
        }
    }

    void Handle(NInternalEvents::TEvRequestDescribe::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        const TActorId replicaPopulator = ev->Sender;
        const TActorId replica = ev->Get()->Replica;

        if (ReplicaToReplicaPopulator[replica] != replicaPopulator) {
            YDB_LOG_CRIT("Inconsistent replica populator",
                {"selfId", SelfId()},
                {"replica", replica},
                {"replicaPopulator", replicaPopulator});
            return;
        }

        if (Descriptions.empty()) {
            Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(true));
            return;
        }

        TPathId startPathId = ev->Get()->PathId;
        auto it = Descriptions.end();

        if (ev->Get()->PathId) {
            startPathId = ev->Get()->PathId;
            MaxRequestedPathId = Max(MaxRequestedPathId, startPathId);
            it = Descriptions.lower_bound(startPathId);
        } else {
            it = Descriptions.begin();
            startPathId = it->first;
        }

        while (it != Descriptions.end()) { // skip irrelevant to the replica
            const auto& desc = it->second;
            if (desc.Status == NKikimrScheme::StatusPathDoesNotExist) {
                // KIKIMR-13173
                // it is assumed that not deleted pathes present in Descriptions
                // but it might be, since we have the difference at path description and init population
                // and it is in that path description consider path deteleted even when it only planned to delete (for BSV and PQ)
                // mean while init population consider path deteleted consider path deteleted only when it is dpropped
                // globally path description should do the same thing, we are correcting it
                ++it;
                continue;
            }

            TConstArrayRef<TActorId> replicas = SelectReplicas(desc.PathId, desc.Path);
            if (Find(replicas, replica) != replicas.end()) {
                break;
            }
            ++it;
        }

        if (it == Descriptions.end()) {
            if (startPathId >= MaxPathId) {
                Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(true));
                return;
            }

            if (startPathId.OwnerId == Owner) {
                Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(startPathId.LocalPathId, MaxPathId.LocalPathId));
            } else {
                Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(1, MaxPathId.LocalPathId));
            }
            return;
        }

        const auto& description = it->second;

        if (description.PathId.OwnerId != Owner) {
            // this is an alien migrated migrated path from another owner, push it as a dot
            Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(0, 0, description));
            return;
        }

        TLocalPathId deletedBegin = startPathId.LocalPathId;
        TLocalPathId deletedEnd = description.PathId.LocalPathId - 1;

        if (startPathId.OwnerId != Owner) {
            deletedBegin = 1;
        }

        // the interval is inclusive, so [N; N] holds one deleted path and only end < begin is empty
        if (deletedEnd < deletedBegin) {
            // if pushing migrated pathes hasn'n finished jet, we do not set up deteled ranges between them
            deletedBegin = 0;
            deletedEnd = 0;
        }

        if (description.Status == NKikimrScheme::EStatus::StatusRedirectDomain) {
            // this path has been migrated to another owner
            Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(deletedBegin, deletedEnd, it->first.LocalPathId));
            return;
        }

        Send(replicaPopulator, NActors::NewEvent<NInternalEvents::TEvDescribeResult>(deletedBegin, deletedEnd, description));
    }

    void Handle(NInternalEvents::TEvRequestUpdate::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        const TPathId pathId = ev->Get()->PathId;
        THolder<NInternalEvents::TEvUpdateBuilder> update;

        auto it = Descriptions.find(pathId);
        if (it == Descriptions.end()) {
            update = MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation, pathId);
        } else {
            const auto& desc = it->second;
            update = MakeHolder<NInternalEvents::TEvUpdateBuilder>(Owner, Generation, desc);
            update->SetDescribeSchemeResultSerialized(desc.DescribeSchemeResultSerialized);
        }
        update->Record.SetNeedAck(true);

        Send(ev->Sender, NActors::NewEvent<TEvPrivate::TEvRefreshUpdate>(std::move(update)));
    }

    void DelayUpdate(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        YDB_LOG_DEBUG("DelayUpdate",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        DelayedUpdates.emplace_back(ev.Release());
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        //NOTE: avoid using TEventPreSerializedPB::GetRecord() or TEventPreSerializedPB::ToString()
        // that will cause full reconstruction of TEvDescribeSchemeResult from base stab
        // and PreSerializedData
        auto* msg = static_cast<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder*>(ev->Get());
        auto& record = msg->Record;

        YDB_LOG_DEBUG("Handle TEvSchemeShard::TEvDescribeSchemeResult",
            {"selfId", SelfId()},
            {"ev", record.ShortDebugString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"eventSize", msg->GetCachedByteSize()},
            {"preserializedSize", msg->PreSerializedData.size()});

        if (!record.HasStatus()) {
            YDB_LOG_ERROR("Description without status",
                {"selfId", SelfId()});
            return;
        }

        const TPathId pathId = GetPathId(record);
        const bool isDeletion = record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist;
        const ui64 version = isDeletion ? Max<ui64>() : NSchemeBoard::GetPathVersion(record);

        YDB_LOG_NOTICE("Update description",
            {"selfId", SelfId()},
            {"owner", Owner},
            {"pathId", pathId},
            {"cookie", ev->Cookie},
            {"isDeletion", (isDeletion ? "true" : "false")},
            {"version", (isDeletion ? 0 : version)});

        TMaybe<TOpaquePathDescription> previous;
        if (isDeletion) {
            if (!Descriptions.contains(pathId) && record.GetPath().empty()) {
                YDB_LOG_NOTICE("Immediate ack for deleted path",
                    {"selfId", SelfId()},
                    {"sender", ev->Sender},
                    {"cookie", ev->Cookie},
                    {"pathId", pathId});

                auto ack = MakeHolder<NSchemeshardEvents::TEvUpdateAck>(Owner, Generation, pathId, Max<ui64>());
                Send(ev->Sender, std::move(ack), 0, ev->Cookie);
                return;
            }
        } else {
            auto& desc = Descriptions[pathId];
            if (!desc.IsEmpty()) {
                previous = std::move(desc);
            }
            desc = MakeOpaquePathDescription(msg->PreSerializedData, record);
            MaxPathId = Max(MaxPathId, pathId.NextId());
        }

        auto it = UpdateAcks.find(ev->Cookie);
        if (it == UpdateAcks.end()) {
            it = UpdateAcks.emplace(ev->Cookie, TUpdateAckInfo{ev->Sender, {}, {}}).first;
        }

        it->second.AckTo = ev->Sender;
        it->second.PathAcks.emplace(std::make_pair(pathId, version), THashSet<TActorId>{});

        it->second.Paths.try_emplace(pathId);
        Update(pathId, isDeletion, ev->Cookie, record.GetPath(), previous.Get());

        if (isDeletion) {
            Descriptions.erase(pathId);
        }
    }

    bool CheckQuorum(TPathId pathId, TStringBuf path, const THashSet<TActorId>& ackedPopulators) const {
        const std::array keys = {GetSchemeBoardSelectionKey(path), GetSchemeBoardSelectionKey(pathId)};
        for (ui32 ringGroupIndex : xrange(GroupInfo->RingGroups.size())) {
            const auto& ringGroup = GroupInfo->RingGroups[ringGroupIndex];
            if (ShouldIgnoreInQuorum(ringGroup)) {
                continue;
            }

            TStateStorageInfo::TSelection selection;
            for (ui64 key : keys) {
                GroupInfo->SelectReplicas(key, &selection, ringGroupIndex);
                ui32 acks = 0;
                for (const auto& replica : selection) {
                    const auto* populator = ReplicaToReplicaPopulator.FindPtr(replica);
                    acks += populator && ackedPopulators.contains(*populator);
                }
                if (!IsMajorityReached(ringGroup, acks)) {
                    return false;
                }
            }
        }
        return true;
    }

    void Handle(NSchemeshardEvents::TEvUpdateAck::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        auto it = UpdateAcks.find(ev->Cookie);
        if (it == UpdateAcks.end()) {
            YDB_LOG_DEBUG("Ack for unknown update",
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"cookie", ev->Cookie},
                {"reason", "already acked"});
            return;
        }
        TActorId* ackedReplica = ReplicaToReplicaPopulatorBackMap.FindPtr(ev->Sender);
        if (ackedReplica == nullptr) {
            YDB_LOG_DEBUG("Ack from unknown replica",
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"cookie", ev->Cookie},
                {"reason", "config changed"});
            return;
        }
        const TPathId pathId = ev->Get()->GetPathId();
        const ui64 version = record.GetVersion();
        const auto* route = it->second.Paths.FindPtr(pathId);
        if (!route || version < route->MinAckVersion) {
            return;
        }

        auto pathIt = it->second.PathAcks.lower_bound({pathId, 0});
        while (pathIt != it->second.PathAcks.end()
               && pathIt->first.first == pathId
               && pathIt->first.second <= version) {
            pathIt->second.insert(ev->Sender);
            if (CheckQuorum(pathId, route->Path, pathIt->second)) {
                YDB_LOG_NOTICE("Ack update",
                    {"selfId", SelfId()},
                    {"to", it->second.AckTo},
                    {"cookie", ev->Cookie},
                    {"pathId", pathId},
                    {"version", pathIt->first.second});

                auto ack = MakeHolder<NSchemeshardEvents::TEvUpdateAck>(Owner, Generation, pathId, pathIt->first.second);
                Send(it->second.AckTo, std::move(ack), 0, ev->Cookie);

                const ui64 completedVersion = pathIt->first.second;
                auto eraseIt = pathIt;
                ++pathIt;
                it->second.PathAcks.erase(eraseIt);

                const auto pendingPath = it->second.PathAcks.lower_bound({pathId, 0});
                const bool pathComplete = pendingPath == it->second.PathAcks.end() || pendingPath->first.first != pathId;
                if (pathComplete || completedVersion < pendingPath->first.second) {
                    const ui64 releaseVersion = pathComplete ? Max<ui64>() : completedVersion;
                    for (const auto& replicaPopulator : route->ReplicaPopulators) {
                        Send(replicaPopulator, NActors::NewEvent<TEvPrivate::TEvPublicationComplete>(pathId, releaseVersion, ev->Cookie));
                    }
                }
                if (pathComplete) {
                    it->second.Paths.erase(pathId);
                    if (it->second.PathAcks.empty()) {
                        UpdateAcks.erase(it);
                    }
                    break;
                }
            } else {
                ++pathIt;
            }
        }
    }

    void Handle(TEvStateStorage::TEvListSchemeBoardResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        const auto& info = ev->Get()->Info;

        if (!info) {
            Y_ABORT_UNLESS(!GroupInfo);
            YDB_LOG_ERROR("Publish on unconfigured SchemeBoard",
                {"selfId", SelfId()});
            Become(&TThis::StateCalm);
            return;
        }

        THashSet<TActorId> neededReplicas;

        GroupInfo = info;
        for (const auto& ringGroup : info->RingGroups) {
            if (ShouldIgnore(ringGroup)) {
                continue;
            }
            for (const auto& ring : ringGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    neededReplicas.emplace(replica);
                    if (!ReplicaToReplicaPopulator.contains(replica)) {
                        IActor* replicaPopulator = new TReplicaPopulator(SelfId(), replica, Owner, Generation);
                        TActorId replicaPopulatorId = Register(replicaPopulator, TMailboxType::ReadAsFilled);
                        ReplicaToReplicaPopulator.emplace(replica, replicaPopulatorId);
                        ReplicaToReplicaPopulatorBackMap[replicaPopulatorId] = replica;
                    }
                }
            }
        }

        for (auto it = ReplicaToReplicaPopulator.begin(); it != ReplicaToReplicaPopulator.end(); ) {
            if (neededReplicas.contains(it->first)) {
                ++it;
            } else {
                TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, it->second, SelfId(), nullptr, 0));
                ReplicaToReplicaPopulatorBackMap.erase(it->second);
                ReplicaToReplicaPopulator.erase(it++);
            }
        }

        Become(&TThis::StateWork);

        // Full synchronization does not acknowledge publication cookies.
        // Replay unfinished publications to the current selection, including
        // deletions whose descriptions have already been removed.
        // Include existing children: a ring change can select a child that did
        // not receive the original publication. Repeated updates and ACKs are
        // idempotent, so resending to the whole current selection is safe.
        for (const auto& [cookie, info] : UpdateAcks) {
            TPathId previousPath;
            for (const auto& [pathVersion, _] : info.PathAcks) {
                const auto& pathId = pathVersion.first;
                if (pathId != previousPath) {
                    Update(pathId, !Descriptions.contains(pathId), cookie, info.Paths.at(pathId).Path);
                    previousPath = pathId;
                }
            }
        }
        ReplayUpdates(DelayedUpdates);
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        const auto limit = ev->Get()->Record.GetLimitRepeatedFields();

        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(SelfId(), ActorActivityType());
        auto& record = *response->Record.MutablePopulatorResponse();

        record.SetOwner(Owner);
        record.SetGeneration(Generation);
        record.SetDescriptionsCount(Descriptions.size());

        record.MutableMaxPathId()->SetOwnerId(MaxPathId.OwnerId);
        record.MutableMaxPathId()->SetLocalPathId(MaxPathId.LocalPathId);
        record.MutableMaxRequestedPathId()->SetOwnerId(MaxRequestedPathId.OwnerId);
        record.MutableMaxRequestedPathId()->SetLocalPathId(MaxRequestedPathId.LocalPathId);

        record.SetDelayedUpdatesCount(DelayedUpdates.size());

        for (const auto& [_, replicaPopulator] : ReplicaToReplicaPopulator) {
            ActorIdToProto(replicaPopulator, record.MutableReplicaPopulators()->Add());
        }

        for (const auto& [cookie, info] : UpdateAcks) {
            auto& updateAck = *record.AddUpdateAcks();

            updateAck.SetCookie(cookie);
            ActorIdToProto(info.AckTo, updateAck.MutableAckTo());

            for (const auto& [pathIdVersion, acksCount] : info.PathAcks) {
                auto& pathAck = *updateAck.AddPathAcks();

                pathAck.MutablePathId()->SetOwnerId(pathIdVersion.first.OwnerId);
                pathAck.MutablePathId()->SetLocalPathId(pathIdVersion.first.LocalPathId);

                pathAck.SetVersion(pathIdVersion.second);
                pathAck.SetAcksCount(acksCount.size());
            }

            if (record.UpdateAcksSize() >= limit) {
                response->SetTruncated();
                break;
            }
        }

        Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void Handle(TSchemeBoardMonEvents::TEvDescribeRequest::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        TOpaquePathDescription* desc = nullptr;
        if (record.HasPathId()) {
            desc = Descriptions.FindPtr(TPathId(record.GetPathId().GetOwnerId(), record.GetPathId().GetLocalPathId()));
        }

        TString json;
        if (desc) {
            json = JsonFromDescribeSchemeResult(desc->DescribeSchemeResultSerialized);
        } else {
            json = "{}";
        }

        Send(ev->Sender, new TSchemeBoardMonEvents::TEvDescribeResponse(json), 0, ev->Cookie);
    }

    void HandleUndelivered() {
        YDB_LOG_ERROR("Publish on unavailable SchemeBoard",
            {"selfId", SelfId()});
        Become(&TThis::StateCalm);
    }

    void PassAway() override {
        for (const auto& x : ReplicaToReplicaPopulator) {
            Send(x.second, new TEvents::TEvPoisonPill());
        }
        TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, MakeStateStorageProxyID(), SelfId(),
            nullptr, 0));

        TMonitorableActor::PassAway();
    }

    NJson::TJsonMap MonAttributes() const override {
        return {
            {"Owner", Owner},
            {"Generation", Generation},
        };
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_POPULATOR_ACTOR;
    }

    explicit TPopulator(
            const ui64 owner,
            const ui64 generation,
            std::vector<std::pair<TPathId, NSchemeBoard::TTwoPartDescription>>&& twoPartDescriptions,
            const ui64 maxPathId)
        : Owner(owner)
        , Generation(generation)
        , MaxPathId(owner, maxPathId)
        , MaxRequestedPathId(owner, 0)
    {
        for (const auto& [pathId, twoPart] : twoPartDescriptions) {
            Descriptions.emplace(pathId, MakeOpaquePathDescription(twoPart));
        }
    }

    void Bootstrap() {
        TMonitorableActor::Bootstrap();

        const TActorId proxy = MakeStateStorageProxyID();
        Send(proxy, NActors::NewEvent<TEvStateStorage::TEvListSchemeBoard>(true), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateResolve);
    }

    STATEFN(StateResolve) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvListSchemeBoardResult, Handle);

            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, DelayUpdate);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);
            hFunc(TSchemeBoardMonEvents::TEvDescribeRequest, Handle);

            cFunc(TEvents::TEvUndelivered::EventType, HandleUndelivered);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvListSchemeBoardResult, Handle);

            hFunc(NInternalEvents::TEvRequestDescribe, Handle);
            hFunc(NInternalEvents::TEvRequestUpdate, Handle);

            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(NSchemeshardEvents::TEvUpdateAck, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);
            hFunc(TSchemeBoardMonEvents::TEvDescribeRequest, Handle);

            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateCalm) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);
            hFunc(TSchemeBoardMonEvents::TEvDescribeRequest, Handle);

            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

private:
    const ui64 Owner;
    const ui64 Generation;

    TMap<TPathId, TOpaquePathDescription> Descriptions;
    TPathId MaxPathId;
    TPathId MaxRequestedPathId;

    TDelayedUpdates DelayedUpdates;

    TIntrusiveConstPtr<TStateStorageInfo> GroupInfo;
    THashMap<TActorId, TActorId> ReplicaToReplicaPopulator;
    THashMap<TActorId, TActorId> ReplicaToReplicaPopulatorBackMap;

    TVector<TActorId> SelectionReplicaCache;

    struct TUpdateAckInfo {
        TActorId AckTo;
        // ReplicaPopulator actor IDs identify the replica incarnations that acknowledged each publication.
        TMap<std::pair<TPathId, ui64>, THashSet<TActorId>> PathAcks;
        struct TPublicationRoute {
            TString Path;
            // ACKs of an older path must not satisfy the current route's quorum.
            ui64 MinAckVersion = 0;
            TVector<TActorId> ReplicaPopulators;
        };
        // Keep routing information until completion, even for deleted paths.
        THashMap<TPathId, TPublicationRoute> Paths;
    };

    THashMap<ui64, TUpdateAckInfo> UpdateAcks; // ui64 is a cookie

}; // TPopulator

} // NSchemeBoard

IActor* CreateSchemeBoardPopulator(
    const ui64 owner,
    const ui64 generation,
    std::vector<std::pair<TPathId, NSchemeBoard::TTwoPartDescription>>&& twoPartDescriptions,
    const ui64 maxPathId
) {
    return new NSchemeBoard::TPopulator(owner, generation, std::move(twoPartDescriptions), maxPathId);
}

} // NKikimr
