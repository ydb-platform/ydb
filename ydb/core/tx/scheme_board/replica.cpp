#include "double_indexed.h"
#include "events.h"
#include "events_internal.h"
#include "events_schemeshard.h"
#include "helpers.h"
#include "monitorable_actor.h"
#include "opaque_path_description.h"
#include "replica.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <ydb/library/services/services.pb.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/util/memory_track.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>
#include <util/generic/variant.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SCHEME_BOARD_REPLICA

namespace NKikimr {
namespace NSchemeBoard {

class TReplica: public TMonitorableActor<TReplica> {
    using TDescribeSchemeResult = NKikimrScheme::TEvDescribeSchemeResult;
    using TCapabilities = NKikimrSchemeBoard::TEvSubscribe::TCapabilities;

    struct TEvPrivate {
        enum EEv {
            EvSendStrongNotifications = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),

            EvEnd,
        };

        static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

        struct TEvSendStrongNotifications: public TEventLocal<TEvSendStrongNotifications, EvSendStrongNotifications> {
            static constexpr ui32 BatchSize = 1000;
            const ui64 Owner;

            explicit TEvSendStrongNotifications(ui64 owner)
                : Owner(owner)
            {
            }

            TString ToString() const override {
                return TStringBuilder() << ToStringHeader() << " {"
                    << " Owner: " << Owner
                << " }";
            }
        };
    };

public:
    explicit TReplica(const TIntrusivePtr<TStateStorageInfo>& info)
        : Info(info)
    {}

    enum ESubscriptionType {
        SUBSCRIPTION_UNSPECIFIED, // for filtration
        SUBSCRIPTION_BY_PATH,
        SUBSCRIPTION_BY_PATH_ID,
    };

private:
    class TSubscriberInfo {
    public:
        explicit TSubscriberInfo(ESubscriptionType type, ui64 domainOwnerId, const TCapabilities& capabilities)
            : Type(type)
            , DomainOwnerId(domainOwnerId)
            , Capabilities(capabilities)
            , WaitForAck(false)
            , LastVersionSent(0)
            , NotifiedStrongly(true)
            , SyncRequestCookie(0)
            , SyncResponseCookie(0)
        {
        }

        ESubscriptionType GetType() const {
            return Type;
        }

        ui64 AbsenceCheckCookie = 0;
        void SetDomainOwnerId(ui64 owner) { DomainOwnerId = owner; }

        ui64 GetDomainOwnerId() const {
            return DomainOwnerId;
        }

        const TCapabilities& GetCapabilities() const {
            return Capabilities;
        }

        bool EnqueueVersion(ui64 version, bool strong) {
            if (!Capabilities.GetAckNotifications()) {
                NotifiedStrongly = strong;
                return true;
            }

            if (WaitForAck) {
                return false;
            }

            WaitForAck = true;
            LastVersionSent = version;
            NotifiedStrongly = strong;
            return true;
        }

        bool EnqueueVersion(const NInternalEvents::TEvNotifyBuilder* notify) {
            const auto& record = notify->Record;
            return EnqueueVersion(record.GetVersion(), record.GetStrong());
        }

        bool AckVersion(ui64 version) {
            if (LastVersionSent > version) {
                return false;
            }

            WaitForAck = false;
            return true;
        }

        bool IsWaitForAck() const {
            return WaitForAck;
        }

        void NeedStrongNotification() {
            NotifiedStrongly = false;
        }

        bool IsNotifiedStrongly() const {
            return NotifiedStrongly;
        }

        bool EnqueueSyncRequest(ui64 cookie) {
            if (cookie <= SyncRequestCookie) {
                return false;
            }

            SyncRequestCookie = cookie;
            return true;
        }

        TMaybe<ui64> ProcessSyncRequest() {
            if (SyncRequestCookie == SyncResponseCookie) {
                return Nothing();
            }

            SyncResponseCookie = SyncRequestCookie;
            return SyncResponseCookie;
        }

    private:
        const ESubscriptionType Type;
        ui64 DomainOwnerId;
        const TCapabilities Capabilities;

        bool WaitForAck;
        ui64 LastVersionSent;
        bool NotifiedStrongly;

        ui64 SyncRequestCookie;
        ui64 SyncResponseCookie;
    };

public:
    class TDescription {
        static constexpr char MemoryLabelDescribeResult[] = "SchemeBoard/Replica/DescribeSchemeResult";

        void Notify() {
            if (!Subscribers) {
                return;
            }

            auto notify = BuildNotify();
            TVector<const TActorId*> subscribers(Reserve(Subscribers.size()));

            for (auto& [subscriber, info] : Subscribers) {
                if (info.AbsenceCheckCookie) {
                    continue;
                }
                if (!Owner->CanServeSubscription(this, info.GetDomainOwnerId(), info.GetType())) {
                    Owner->Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
                    continue;
                }
                if (!info.EnqueueVersion(notify.Get())) {
                    continue;
                }

                subscribers.push_back(&subscriber);
            }

            MultiSend(subscribers, Owner->SelfId(), std::move(notify));
        }

        void TrackMemory() const {
            NActors::NMemory::TLabel<MemoryLabelDescribeResult>::Add(
                PathDescription.DescribeSchemeResultSerialized.size()
            );
        }

        void UntrackMemory() const {
            NActors::NMemory::TLabel<MemoryLabelDescribeResult>::Sub(
                PathDescription.DescribeSchemeResultSerialized.size()
            );
        }

        void Move(TDescription&& other) {
            UntrackMemory();
            other.UntrackMemory();

            Owner = other.Owner;
            Path = std::move(other.Path);
            PathId = std::move(other.PathId);
            PathDescription = std::move(other.PathDescription);
            ExplicitlyDeleted = other.ExplicitlyDeleted;
            Subscribers = std::move(other.Subscribers);

            TrackNotify = other.TrackNotify;

            TrackMemory();
            other.TrackMemory();
        }

        auto SelfId() const {
            return Owner->SelfId();
        }

    public:
        explicit TDescription(TReplica* owner, const TString& path)
            : Owner(owner)
            , Path(path)
        {
            TrackMemory();
        }

        explicit TDescription(TReplica* owner, const TPathId& pathId)
            : Owner(owner)
            , PathId(pathId)
        {
            TrackMemory();
        }

        explicit TDescription(TReplica* owner, const TString& path, const TPathId& pathId)
            : Owner(owner)
            , Path(path)
            , PathId(pathId)
        {
            TrackMemory();
        }

        explicit TDescription(
                TReplica* owner,
                const TString& path,
                const TPathId& pathId,
                TOpaquePathDescription&& pathDescription)
            : Owner(owner)
            , Path(path)
            , PathId(pathId)
            , PathDescription(std::move(pathDescription))
        {
            TrackMemory();
        }

        TDescription(TDescription&& other) {
            TrackMemory();
            Move(std::move(other));
        }

        TDescription& operator=(TDescription&& other) {
            Move(std::move(other));
            return *this;
        }

        TDescription(const TDescription& other) = delete;
        TDescription& operator=(const TDescription& other) = delete;

        ~TDescription() {
            UntrackMemory();
        }

        bool operator<(const TDescription& other) const {
            return GetVersion() < other.GetVersion();
        }

        bool operator>(const TDescription& other) const {
            return other < *this;
        }

        TDescription& Merge(TDescription&& other) noexcept {
            Y_ABORT_UNLESS(Owner == other.Owner);

            if (!Path) {
                Path = other.Path;
            }

            Y_VERIFY_S(!other.Path || Path == other.Path, "Descriptions"
                << ": self# " << ToString()
                << ", other# " << other.ToString());

            if (!PathId) {
                PathId = other.PathId;
            }

            Y_VERIFY_S(!other.PathId || PathId == other.PathId, "Descriptions"
                << ": self# " << ToString()
                << ", other# " << other.ToString());

            YDB_LOG_TRACE("Merge descriptions",
                {"selfId", SelfId()},
                {"self", ToLogString()},
                {"other", other.ToLogString()});

            UntrackMemory();
            other.UntrackMemory();
            TrackNotify = false;
            other.TrackNotify = false;

            if (*this > other) {
                // this desc is newer then the other
                std::swap(other.PathDescription, PathDescription);
                other.ExplicitlyDeleted = ExplicitlyDeleted;
                other.Notify();
                std::swap(PathDescription, other.PathDescription);
            } else if (*this < other) {
                // this desc is older then the other
                PathDescription = std::move(other.PathDescription);
                ExplicitlyDeleted = other.ExplicitlyDeleted;
                Notify();
            }

            TrackNotify = true;
            other.TrackNotify = true;
            TrackMemory();
            other.TrackMemory();

            Subscribers.insert(other.Subscribers.begin(), other.Subscribers.end());

            return *this;
        }

        TString GetDescribeSchemeResultSerialized() const {
            return PathDescription.DescribeSchemeResultSerialized;
        }

        TString ToString() const {
            return TStringBuilder() << "{"
                << " Path# " << Path
                << " PathId# " << PathId
                << " PathDescription# " << PathDescription.ToString()
                << " ExplicitlyDeleted# " << (ExplicitlyDeleted ? "true" : "false")
            << " }";
        }

        TString ToLogString() const {
            return TStringBuilder() << "{"
                << " Path# " << Path
                << " PathId# " << PathId
                << " Version# " << GetVersion()
                << " ExplicitlyDeleted# " << (ExplicitlyDeleted ? "true" : "false")
            << " }";
        }

        const TString& GetPath() const {
            return Path;
        }

        const TPathId& GetPathId() const {
            return PathId;
        }

        bool IsExplicitlyDeleted() const {
            return ExplicitlyDeleted;
        }

        bool IsAllocatedTenantStub() const {
            return PathDescription.IsAllocatedTenantStub;
        }

        ui64 GetPublisher() const {
            return PathDescription.Publisher;
        }

        ui64 GetVersion() const {
            if (ExplicitlyDeleted) {
                return Max<ui64>();
            }
            return PathDescription.PathVersion;
        }

        TDomainId GetDomainId() const {
            if (IsEmpty()) {
                return TDomainId();
            }
            return PathDescription.SubdomainPathId;
        }

        TSet<ui64> GetAbandonedSchemeShardIds() const {
            if (IsEmpty()) {
                return TSet<ui64>();
            }
            return PathDescription.PathAbandonedTenantsSchemeShards;
        }

        bool IsEmpty() const {
            return PathDescription.IsEmpty();
        }

        void Clear(ui64 publisher) {
            ExplicitlyDeleted = true;
            UntrackMemory();
            {
                TOpaquePathDescription empty;
                empty.Publisher = publisher;
                std::swap(PathDescription, empty);
            }
            TrackMemory();
            Notify();
        }

        THolder<NInternalEvents::TEvNotifyBuilder> BuildNotify(bool forceStrong = false) const {
            THolder<NInternalEvents::TEvNotifyBuilder> notify;

            const bool isDeletion = IsEmpty();

            if (!PathId) {
                Y_ABORT_UNLESS(isDeletion);
                notify = MakeHolder<NInternalEvents::TEvNotifyBuilder>(Path, isDeletion);
            } else if (!Path) {
                Y_ABORT_UNLESS(isDeletion);
                notify = MakeHolder<NInternalEvents::TEvNotifyBuilder>(PathId, isDeletion);
            } else {
                notify = MakeHolder<NInternalEvents::TEvNotifyBuilder>(Path, PathId, isDeletion);
            }

            if (!isDeletion) {
                notify->SetPathDescription(PathDescription);
                if (TrackNotify) {
                    TrackMemory();
                }
            }

            notify->Record.SetVersion(GetVersion());
            Y_ABORT_UNLESS(Owner);
            if (Owner->Info) {
                TClusterState(Owner->Info.Get()).ToProto(*notify->Record.MutableClusterState());
            }

            if (!IsEmpty() || IsExplicitlyDeleted() || forceStrong) {
                notify->Record.SetStrong(true);
            }

            return notify;
        }

        void Subscribe(const TActorId& subscriber, const TString&, ui64 domainOwnerId, const TCapabilities& capabilities) {
            Subscribers.emplace(subscriber, TSubscriberInfo(SUBSCRIPTION_BY_PATH, domainOwnerId, capabilities));
        }

        void Subscribe(const TActorId& subscriber, const TPathId&, ui64 domainOwnerId, const TCapabilities& capabilities) {
            Subscribers.emplace(subscriber, TSubscriberInfo(SUBSCRIPTION_BY_PATH_ID, domainOwnerId, capabilities));
        }

        void Unsubscribe(const TActorId& subscriber) {
            if (const auto* info = Subscribers.FindPtr(subscriber); info && info->AbsenceCheckCookie) {
                Owner->RemoveAbsenceWaiter(info->AbsenceCheckCookie, subscriber);
            }
            Subscribers.erase(subscriber);
        }

        TSubscriberInfo& GetSubscriberInfo(const TActorId& subscriber) {
            auto it = Subscribers.find(subscriber);
            Y_ABORT_UNLESS(it != Subscribers.end());
            return it->second;
        }

        THashMap<TActorId, TSubscriberInfo> GetSubscribers(const ESubscriptionType type = SUBSCRIPTION_UNSPECIFIED) const {
            THashMap<TActorId, TSubscriberInfo> result;

            for (const auto& [subscriber, info] : Subscribers) {
                if (type == SUBSCRIPTION_UNSPECIFIED || type == info.GetType()) {
                    result.emplace(subscriber, info);
                }
            }

            return result;
        }

    private:
        // used to notifications
        TReplica* Owner;

        // data
        TString Path;
        TPathId PathId;
        TOpaquePathDescription PathDescription;

        bool ExplicitlyDeleted = false;

        // subscribers
        THashMap<TActorId, TSubscriberInfo> Subscribers;

        // memory tracking
        bool TrackNotify = true;

    }; // TDescription

    struct TMerger {
        TDescription& operator()(TDescription& dst, TDescription&& src) {
            return dst.Merge(std::move(src));
        }
    };

private:
    struct TPopulatorInfo {
        ui64 Generation = 0;
        ui64 PendingGeneration = 0;
        bool IsCommited = false;
        TActorId PopulatorActor;
    };

    bool IsPopulatorCommited(ui64 ownerId) const {
        auto it = Populators.find(ownerId);
        if (it != Populators.end() && it->second.IsCommited) {
            return true;
        }

        return false;
    }

    bool CanServeSubscription(const TDescription* desc, ui64 domainOwnerId, ESubscriptionType type) const {
        if (!Info || !Info->SchemeBoardReplicaGroup) {
            return true;
        }
        // A new group has no prior schema. Wait for the publisher's full snapshot before counting this replica.
        // With no matching path, only the subscriber's authoritative SchemeShard can certify absence.
        if (type == SUBSCRIPTION_BY_PATH && desc && desc->IsAllocatedTenantStub()) {
            return false; // The tenant SchemeShard publishes the database root selected by name.
        }
        const ui64 publisher = desc ? desc->GetPublisher() : 0;
        return IsPopulatorCommited(publisher ? publisher : domainOwnerId);
    }

    // register empty entry by path OR pathId
    template <typename TPath>
    TDescription& UpsertDescription(const TPath& path) {
        YDB_LOG_INFO("Upsert description",
            {"selfId", SelfId()},
            {"path", path});

        return Descriptions.Upsert(path, TDescription(this, path));
    }

    // register empty entry by path AND pathId both
    TDescription& UpsertDescription(const TString& path, const TPathId& pathId) {
        YDB_LOG_INFO("Upsert description",
            {"selfId", SelfId()},
            {"path", path},
            {"pathId", pathId});

        return Descriptions.Upsert(path, pathId, TDescription(this, path, pathId));
    }

    // upsert description only by pathId
    TDescription& UpsertDescriptionByPathId(const TString& path, const TPathId& pathId, TOpaquePathDescription&& pathDescription) {
        YDB_LOG_INFO("Upsert description",
            {"selfId", SelfId()},
            {"pathId", pathId},
            {"pathDescription", pathDescription});

        return Descriptions.Upsert(pathId, TDescription(this, path, pathId, std::move(pathDescription)));
    }

    // upsert description by path AND pathId both
    TDescription& UpsertDescription(const TString& path, const TPathId& pathId, TOpaquePathDescription&& pathDescription) {
        YDB_LOG_INFO("Upsert description",
            {"selfId", SelfId()},
            {"path", path},
            {"pathId", pathId},
            {"pathDescription", pathDescription});

        return Descriptions.Upsert(path, pathId, TDescription(this, path, pathId, std::move(pathDescription)));
    }

    void SoftDeleteDescription(const TPathId& pathId, ui64 publisher, bool createIfNotExists = false) {
        TDescription* desc = Descriptions.FindPtr(pathId);

        if (!desc) {
            if (createIfNotExists) {
                desc = &UpsertDescription(pathId);
                desc->Clear(publisher); // mark as deleted
            }

            return;
        }

        if (desc->IsEmpty()) {
            if (createIfNotExists && !desc->IsExplicitlyDeleted()) {
                desc->Clear(publisher);
            }
            return;
        }

        auto path = desc->GetPath();

        YDB_LOG_INFO("Delete description",
            {"selfId", SelfId()},
            {"path", path},
            {"pathId", pathId});

        if (TDescription* descByPath = Descriptions.FindPtr(path)) {
            if (descByPath != desc && !descByPath->IsEmpty()) {
                if (descByPath->GetPathId().OwnerId != pathId.OwnerId) {
                    auto curPathId = descByPath->GetPathId();
                    auto curDomainId = descByPath->GetDomainId();
                    auto domainId = desc->GetDomainId();

                    if (curDomainId == pathId) { // Deletion from GSS
                        YDB_LOG_NOTICE("Delete description by GSS",
                            {"selfId", SelfId()},
                            {"path", path},
                            {"pathId", pathId},
                            {"domainId", domainId},
                            {"curPathId", curPathId},
                            {"curDomainId", curDomainId});

                        Descriptions.DeleteIndex(path);
                        UpsertDescription(path, pathId);
                        RelinkSubscribers(descByPath, path);

                        descByPath->Clear(publisher);
                    }
                }
            }
        }

        desc->Clear(publisher);
    }

    void RelinkSubscribers(TDescription* fromDesc, const TString& path) {
        for (const auto& [subscriber, info] : fromDesc->GetSubscribers(SUBSCRIPTION_BY_PATH)) {
            fromDesc->Unsubscribe(subscriber);
            Subscribers.erase(subscriber);
            SubscribeBy(subscriber, path, info.GetDomainOwnerId(), info.GetCapabilities(), false);
        }
    }

    void SoftDeleteDescriptions(const TPathId& begin, const TPathId& end) {
        const auto& pathIdIndex = Descriptions.GetSecondaryIndex();

        auto it = pathIdIndex.lower_bound(begin);
        if (it == pathIdIndex.end()) {
            return;
        }

        const auto endIt = pathIdIndex.upper_bound(end);
        while (it != endIt) {
            SoftDeleteDescription(it->first, begin.OwnerId);
            ++it;
        }
    }

    // call it _after_ Subscribe() & _before_ Unsubscribe()
    bool IsSingleSubscriberOnNode(const TActorId& subscriber) const {
        const ui32 nodeId = subscriber.NodeId();
        auto it = Subscribers.lower_bound(TActorId(nodeId, 0, 0, 0));
        Y_ABORT_UNLESS(it != Subscribers.end());

        return ++it == Subscribers.end() || it->first.NodeId() != nodeId;
    }

    template <typename TPath>
    void Subscribe(const TActorId& subscriber, const TPath& path, ui64 domainOwnerId, const TCapabilities& capabilities) {
        TDescription* desc = Descriptions.FindPtr(path);
        Y_ABORT_UNLESS(desc);

        YDB_LOG_INFO("Subscribe",
            {"selfId", SelfId()},
            {"subscriber", subscriber},
            {"path", path},
            {"domainOwnerId", domainOwnerId},
            {"capabilities", capabilities.ShortDebugString()});

        desc->Subscribe(subscriber, path, domainOwnerId, capabilities);

        auto it = Subscribers.find(subscriber);
        Y_DEBUG_ABORT_UNLESS(it == Subscribers.end() || std::holds_alternative<TPath>(it->second) && std::get<TPath>(it->second) == path);
        Subscribers.emplace(subscriber, path);
    }

    template <typename TPath>
    void Unsubscribe(const TActorId& subscriber, const TPath& path) {
        TDescription* desc = Descriptions.FindPtr(path);
        Y_ABORT_UNLESS(desc);

        YDB_LOG_INFO("Unsubscribe",
            {"selfId", SelfId()},
            {"subscriber", subscriber},
            {"path", path});

        desc->Unsubscribe(subscriber);
        Subscribers.erase(subscriber);
    }

    template <typename TPath>
    void SubscribeBy(const TActorId& subscriber, const TPath& path, ui64 domainOwnerId, const TCapabilities& capabilities,
            bool needNotify = true, TActorId session = {}) {
        TDescription* desc = Descriptions.FindPtr(path);
        if (Info && Info->SchemeBoardReplicaGroup) {
            if constexpr (std::is_same_v<TPath, TPathId>) {
                if (!desc || !desc->GetPublisher() || !domainOwnerId) {
                    domainOwnerId = path.OwnerId;
                }
            } else if ((!desc || !desc->GetPublisher() || !domainOwnerId) && AppData()->DomainsInfo) {
                if (const auto* domain = AppData()->DomainsInfo->GetDomainByName(ExtractDomain(path))) {
                    domainOwnerId = domain->SchemeRoot;
                }
            }
            constexpr auto type = std::is_same_v<TPath, TString> ? SUBSCRIPTION_BY_PATH : SUBSCRIPTION_BY_PATH_ID;
            if (needNotify && !CanServeSubscription(desc, domainOwnerId, type)) {
                // SubscriberProxy reports unavailability and retries a fresh subscription with backoff.
                Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
                return;
            }
        }
        if (!desc) {
            desc = &UpsertDescription(path);
        }

        Subscribe(subscriber, path, domainOwnerId, capabilities);

        if (!needNotify) {
            return;
        }

        ui32 flags = 0;
        if ((Info && Info->SchemeBoardReplicaGroup) || IsSingleSubscriberOnNode(subscriber)) {
            flags = IEventHandle::FlagSubscribeOnSession;
        }

        if (Info && Info->SchemeBoardReplicaGroup && !desc->GetPublisher()) {
            auto& info = desc->GetSubscriberInfo(subscriber);
            if (info.AbsenceCheckCookie) {
                return;
            }
            const TAbsenceKey key{path, domainOwnerId};
            if (AbsenceBatches.size() >= 128 && !AbsenceBatches.contains(key)) {
                UnsubscribeBy(subscriber, path);
                Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
                return;
            }
            auto& batches = AbsenceBatches[key];
            // A subscriber arriving after Describe was sent needs a fresh read. Collect all such
            // subscribers in one batch while the first read follows any SchemeShard redirects.
            const bool start = !batches.Active;
            ui64& cookie = start ? batches.Active : batches.Pending;
            const ui64 waiterCookie = ++LastAbsenceCookie;
            if (!cookie) {
                cookie = waiterCookie;
                AbsenceChecks.emplace(cookie, TAbsenceCheck{key, {domainOwnerId}, {}});
                Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup(cookie));
                if (start) {
                    DescribeMissingPath(path, domainOwnerId, cookie);
                }
            }
            info.AbsenceCheckCookie = cookie;
            AbsenceChecks.at(cookie).Waiters.emplace(subscriber, waiterCookie);
            if (session) {
                PendingSessionSubscriptions.emplace(waiterCookie, subscriber);
                Send(session, new TEvents::TEvSubscribe, IEventHandle::FlagTrackDelivery, waiterCookie);
            }
            return;
        }
        auto notify = desc->BuildNotify(IsPopulatorCommited(domainOwnerId));

        if (!notify->Record.GetStrong()) {
            auto& info = desc->GetSubscriberInfo(subscriber);
            info.NeedStrongNotification();

            WaitStrongNotifications[domainOwnerId].insert(subscriber);
        }

        Send(subscriber, std::move(notify), flags);
    }

    using TSubscriptionPath = std::variant<TString, TPathId>;
    using TAbsenceKey = std::pair<TSubscriptionPath, ui64>; // path and initial SchemeShard
    struct TAbsenceBatches {
        ui64 Active = 0;
        ui64 Pending = 0;
    };
    struct TAbsenceCheck {
        TAbsenceKey Key;
        TVector<ui64> Owners;
        THashMap<TActorId, ui64> Waiters;
    };

    void RemoveAbsenceWaiter(ui64 cookie, const TActorId& subscriber) {
        auto& check = AbsenceChecks.at(cookie);
        PendingSessionSubscriptions.erase(check.Waiters.at(subscriber));
        check.Waiters.erase(subscriber);
        if (check.Waiters.empty()) {
            FinishAbsenceCheck(cookie);
        }
    }

    template <typename TPath>
    void DescribeMissingPath(const TPath& path, ui64 owner, ui64 cookie) {
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>(path);
        auto* options = request->Record.MutableOptions();
        options->SetShowPrivateTable(true);
        options->SetReturnChildren(false);
        options->SetReturnPartitioningInfo(false);
        options->SetReturnPartitionConfig(false);
        options->SetReturnRangeKey(false);
        // No per-tablet pipe subscription is needed: a lost request expires at the original deadline.
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(request.Release(), owner, false), 0, cookie);
    }

    void FinishAbsenceCheck(ui64 cookie, bool absent = false) {
        auto it = AbsenceChecks.find(cookie);
        if (it == AbsenceChecks.end()) {
            return;
        }
        auto check = std::move(it->second);
        AbsenceChecks.erase(it);
        const auto& path = check.Key.first;
        const ui64 owner = check.Owners.back();
        auto* desc = std::visit([&](const auto& key) { return Descriptions.FindPtr(key); }, path);
        // A publication or a new publisher may have appeared while Describe was in flight.
        const bool confirmed = absent && desc && !desc->GetPublisher() && IsPopulatorCommited(owner);
        for (const auto& [subscriber, waiterCookie] : check.Waiters) {
            PendingSessionSubscriptions.erase(waiterCookie);
            auto& info = desc->GetSubscriberInfo(subscriber);
            info.AbsenceCheckCookie = 0;
            if (confirmed) {
                info.SetDomainOwnerId(owner);
                auto notify = desc->BuildNotify(true);
                info.EnqueueVersion(notify.Get());
                Send(subscriber, std::move(notify), IEventHandle::FlagSubscribeOnSession);
            } else {
                std::visit([&](const auto& key) { UnsubscribeBy(subscriber, key); }, path);
                Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
            }
        }
        auto& batches = AbsenceBatches.at(check.Key);
        if (cookie == batches.Pending) {
            batches.Pending = 0;
        } else if (batches.Pending) {
            batches.Active = std::exchange(batches.Pending, 0);
            std::visit([&](const auto& key) { DescribeMissingPath(key, check.Key.second, batches.Active); }, path);
        } else {
            AbsenceBatches.erase(check.Key);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto it = AbsenceChecks.find(ev->Cookie);
        if (it == AbsenceChecks.end()) {
            return;
        }
        const auto& result = ev->Get()->GetRecord();
        auto& check = it->second;
        const auto status = result.GetStatus();
        const ui64 owner = result.GetPathDescription().GetDomainDescription().GetProcessingParams().GetSchemeShard();
        if (status == NKikimrScheme::StatusPathDoesNotExist && (!owner || owner == check.Owners.back())) {
            return FinishAbsenceCheck(ev->Cookie, true);
        }
        if (status == NKikimrScheme::StatusRedirectDomain || status == NKikimrScheme::StatusPathDoesNotExist) {
            const auto& path = check.Key.first;
            if (owner && Find(check.Owners, owner) == check.Owners.end() && check.Owners.size() < 8) {
                check.Owners.push_back(owner);
                std::visit([&](const auto& key) { DescribeMissingPath(key, owner, ev->Cookie); }, path);
                return;
            }
            // An external database stub without an allocated SchemeShard cannot have tenant-owned children.
            const auto& domain = result.GetPathDescription().GetDomainDescription();
            const auto& prefix = result.GetLastExistedPrefixPath();
            const auto& entry = result.GetLastExistedPrefixDescription().GetSelf();
            const auto* name = std::get_if<TString>(&path);
            if (!owner && name && prefix && TStringBuf(*name).StartsWith(prefix + "/") && domain.HasProcessingParams() &&
                    entry.GetPathType() == NKikimrSchemeOp::EPathTypeExtSubDomain && entry.HasPathId() && entry.HasSchemeshardId() &&
                    entry.GetPathId() == domain.GetDomainKey().GetPathId() && entry.GetSchemeshardId() == domain.GetDomainKey().GetSchemeShard()) {
                return FinishAbsenceCheck(ev->Cookie, true);
            }
        }
        FinishAbsenceCheck(ev->Cookie);
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        FinishAbsenceCheck(ev->Get()->Tag);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvents::TEvSubscribe::EventType) {
            if (const auto* waiter = PendingSessionSubscriptions.FindPtr(ev->Cookie)) {
                const TActorId subscriber = *waiter;
                const auto path = Subscribers.at(subscriber);
                std::visit([&](const auto& key) { UnsubscribeBy(subscriber, key); }, path);
                Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
            }
        }
    }

    template <typename TPath>
    void UnsubscribeBy(const TActorId& subscriber, const TPath& path) {
        if (!Descriptions.FindPtr(path) || !Subscribers.contains(subscriber)) {
            return;
        }

        if (IsSingleSubscriberOnNode(subscriber)) {
            Send(MakeInterconnectProxyId(subscriber.NodeId()), new TEvents::TEvUnsubscribe());
        }

        Unsubscribe(subscriber, path);
    }

    template <typename TPath>
    ui64 GetVersion(const TPath& path) const {
        const TDescription* desc = Descriptions.FindPtr(path);
        return desc ? desc->GetVersion() : 0;
    }

    void AckUpdate(NInternalEvents::TEvUpdate::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();

        const ui64 owner = record.GetOwner();
        const ui64 generation = record.GetGeneration();

        Y_ABORT_UNLESS(Populators.contains(owner));
        Y_ABORT_UNLESS(Populators.at(owner).PendingGeneration == generation);

        if (!record.GetNeedAck()) {
            return;
        }

        TPathId ackPathId;

        if (record.HasDeletedLocalPathIds()) {
            ackPathId = TPathId(owner, record.GetDeletedLocalPathIds().GetEnd());
        }

        if (record.HasLocalPathId()) {
            ackPathId = ev->Get()->GetPathId();
        }

        if (record.HasMigratedLocalPathIds()) {
            ackPathId = TPathId(owner, record.GetMigratedLocalPathIds().GetEnd());
        }

        const ui64 version = GetVersion(ackPathId);
        Send(ev->Sender, new NSchemeshardEvents::TEvUpdateAck(owner, generation, ackPathId, version), 0, ev->Cookie);
    }

    void Handle(NInternalEvents::TEvHandshakeRequest::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        const auto& record = ev->Get()->Record;
        const ui64 owner = record.GetOwner();
        const ui64 generation = record.GetGeneration();

        TPopulatorInfo& info = Populators[owner];
        if (generation < info.PendingGeneration) {
            YDB_LOG_ERROR("Reject handshake from stale populator",
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"owner", owner},
                {"generation", generation},
                {"pendingGeneration", info.PendingGeneration});
            return;
        }

        YDB_LOG_NOTICE("Successful handshake",
            {"selfId", SelfId()},
            {"owner", owner},
            {"generation", generation});

        info.PendingGeneration = generation;
        info.PopulatorActor = ev->Sender;

        Send(ev->Sender, new NInternalEvents::TEvHandshakeResponse(owner, info.Generation), 0, ev->Cookie);
    }

    void Handle(NInternalEvents::TEvUpdate::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"size", ev->Get()->GetCachedByteSize()});

        const TString& path = ev->Get()->GetPath();
        const TPathId& pathId = ev->Get()->GetPathId();

       {
            auto& record = *ev->Get()->MutableRecord();
            const ui64 owner = record.GetOwner();
            const ui64 generation = record.GetGeneration();

            const auto populatorIt = Populators.find(owner);
            if (populatorIt == Populators.end()) {
                YDB_LOG_ERROR("Reject update from unknown populator",
                    {"selfId", SelfId()},
                    {"sender", ev->Sender},
                    {"owner", owner},
                    {"generation", generation});
                return;
            }
            if (generation != populatorIt->second.PendingGeneration) {
                YDB_LOG_ERROR("Reject update from stale populator",
                    {"selfId", SelfId()},
                    {"sender", ev->Sender},
                    {"owner", owner},
                    {"generation", generation},
                    {"pendingGeneration", populatorIt->second.PendingGeneration});
                return;
            }

            if (record.HasDeletedLocalPathIds()) {
                const TPathId begin(owner, record.GetDeletedLocalPathIds().GetBegin());
                const TPathId end(owner, record.GetDeletedLocalPathIds().GetEnd());
                SoftDeleteDescriptions(begin, end);
            }

            if (!record.HasLocalPathId()) {
                return AckUpdate(ev);
            }

            YDB_LOG_NOTICE("Update description",
                {"selfId", SelfId()},
                {"path", path},
                {"pathId", pathId},
                {"deletion", (record.GetIsDeletion() ? "true" : "false")});

            if (record.GetIsDeletion()) {
                SoftDeleteDescription(pathId, owner, true);
                return AckUpdate(ev);
            }
       }

        if (TDescription* desc = Descriptions.FindPtr(pathId)) {
            if (desc->IsExplicitlyDeleted()) {
                YDB_LOG_NOTICE("Path was explicitly deleted, ignoring",
                    {"selfId", SelfId()},
                    {"path", path},
                    {"pathId", pathId});

                return AckUpdate(ev);
            }
        }

        // TEvUpdate is partially consumed here, with DescribeSchemeResult blob being moved out.
        // AckUpdate(ev) calls below are ok, AckUpdate() doesn't use DescribeSchemeResult.
        TOpaquePathDescription pathDescription = ev->Get()->ExtractPathDescription();
        pathDescription.Publisher = ev->Get()->GetRecord().GetOwner();
        if (Info && Info->SchemeBoardReplicaGroup && pathId == pathDescription.SubdomainPathId) {
            // Only a domain root can be a parent SchemeShard stub. Decode its routing metadata once per update.
            google::protobuf::Arena arena;
            const auto* body = DeserializeDescribeSchemeResult(pathDescription.DescribeSchemeResultSerialized, &arena);
            const auto& description = body->GetPathDescription();
            const ui64 tenant = description.GetDomainDescription().GetProcessingParams().GetSchemeShard();
            pathDescription.IsAllocatedTenantStub = description.GetSelf().GetPathType() == NKikimrSchemeOp::EPathTypeExtSubDomain &&
                tenant && tenant != pathDescription.Publisher && !pathDescription.PathAbandonedTenantsSchemeShards.contains(tenant);
        }

        TDescription* desc = Descriptions.FindPtr(path);
        if (!desc) {
            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        }

        if (!desc->GetPathId()) {
            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        }

        auto curPathId = desc->GetPathId();

        if (curPathId.OwnerId == pathId.OwnerId || desc->IsEmpty()) {
            if (curPathId > pathId) {
                return AckUpdate(ev);
            }

            if (curPathId < pathId) {
                SoftDeleteDescription(desc->GetPathId(), pathDescription.Publisher);
                Descriptions.DeleteIndex(path);
                RelinkSubscribers(desc, path);
            }

            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        }

        Y_VERIFY_S(!desc->IsEmpty(), "Description is not filled"
            << ": desc# " << desc->ToLogString());

        auto curDomainId = desc->GetDomainId();
        const auto& domainId = pathDescription.SubdomainPathId;

        auto log = [&](const TString& message) {
            YDB_LOG_NOTICE(message,
                {"selfId", SelfId()},
                {"path", path},
                {"pathId", pathId},
                {"domainId", domainId},
                {"curPathId", curPathId},
                {"curDomainId", curDomainId});
        };

        if (curPathId == domainId) { // Update from TSS, GSS->TSS
            // it is only because we need to manage undo of upgrade subdomain, finally remove it
            const auto& abandonedSchemeShards = desc->GetAbandonedSchemeShardIds();
            if (abandonedSchemeShards.contains(pathId.OwnerId)) { // TSS is ignored, present GSS reverted it
                log("Replace GSS by TSS description is rejected, GSS implicitly knows that TSS has been reverted"
                    ", but still inject description only by pathId for safe");
                UpsertDescriptionByPathId(path, pathId, std::move(pathDescription));
                return AckUpdate(ev);
            }

            log("Replace GSS by TSS description");
            // unlink GSS desc by path
            Descriptions.DeleteIndex(path);
            RelinkSubscribers(desc, path);
            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        }

        if (curDomainId == pathId) { // Update from GSS, TSS->GSS
            // it is only because we need to manage undo of upgrade subdomain, finally remove it
            const auto& abandonedSchemeShards = pathDescription.PathAbandonedTenantsSchemeShards;
            if (abandonedSchemeShards.contains(curPathId.OwnerId)) { // GSS reverts TSS
                log("Replace TSS by GSS description, TSS was implicitly reverted by GSS");
                // unlink TSS desc by path
                Descriptions.DeleteIndex(path);
                RelinkSubscribers(desc, path);
                UpsertDescription(path, pathId, std::move(pathDescription));
                return AckUpdate(ev);
            }

            log("Inject description only by pathId, it is update from GSS");
            UpsertDescriptionByPathId(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        }

        if (curDomainId == domainId) {
            if (curPathId > pathId) {
                log("Totally ignore description, path with obsolete pathId");
                return AckUpdate(ev);
            }

            if (curPathId < pathId) {
                log("Update description by newest path from tenant schemeshard");
                SoftDeleteDescription(desc->GetPathId(), pathDescription.Publisher);
                Descriptions.DeleteIndex(path);
                RelinkSubscribers(desc, path);
            }

            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        } else if (PathIdLessThan(curDomainId, domainId)) {
            log("Update description by newest path with newer domainId");
            Descriptions.DeleteIndex(path);
            RelinkSubscribers(desc, path);
            UpsertDescription(path, pathId, std::move(pathDescription));
            return AckUpdate(ev);
        } else {
            log("Totally ignore description, path with obsolete domainId");
            return AckUpdate(ev);
        }

        Y_FAIL_S("Can't insert old description, no relation between obj"
            << ": path# " << path
            << ", pathId# " << pathId
            << ", domainId# " << domainId
            << ", curPathId# " << curPathId
            << ", curDomainId# " << curDomainId);
    }

    void Handle(NInternalEvents::TEvCommitRequest::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        const auto& record = ev->Get()->Record;
        const ui64 owner = record.GetOwner();
        const ui64 generation = record.GetGeneration();

        auto it = Populators.find(owner);
        if (it == Populators.end()) {
            YDB_LOG_ERROR("Reject commit from unknown populator",
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"owner", owner},
                {"generation", generation});
            return;
        }

        TPopulatorInfo& info = it->second;
        if (generation != info.PendingGeneration) {
            YDB_LOG_ERROR("Reject commit from stale populator",
                {"selfId", SelfId()},
                {"sender", ev->Sender},
                {"owner", owner},
                {"generation", generation},
                {"pendingGeneration", info.PendingGeneration});
            return;
        }

        YDB_LOG_NOTICE("Commit generation",
            {"selfId", SelfId()},
            {"owner", owner},
            {"generation", generation});

        info.Generation = info.PendingGeneration;
        info.IsCommited = true;
        Send(ev->Sender, new NInternalEvents::TEvCommitResponse(owner, info.Generation), 0, ev->Cookie);

        if (WaitStrongNotifications.contains(owner)) {
            Send(SelfId(), new TEvPrivate::TEvSendStrongNotifications(owner));
        }
    }

    void Handle(TEvPrivate::TEvSendStrongNotifications::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()});

        const auto owner = ev->Get()->Owner;
        if (!IsPopulatorCommited(owner)) {
            YDB_LOG_NOTICE("Populator is not commited",
                {"selfId", SelfId()},
                {"owner", owner});
            return;
        }

        auto itSubscribers = WaitStrongNotifications.find(owner);
        if (itSubscribers == WaitStrongNotifications.end()) {
            YDB_LOG_ERROR("Invalid owner",
                {"selfId", SelfId()},
                {"owner", owner});
            return;
        }

        auto& subscribers = itSubscribers->second;
        auto it = subscribers.begin();
        ui32 count = 0;

        const auto limit = ev->Get()->BatchSize;
        while (count++ < limit && it != subscribers.end()) {
            const TActorId subscriber = *it;
            it = subscribers.erase(it);

            auto jt = Subscribers.find(subscriber);
            if (jt == Subscribers.end()) {
                continue;
            }

            TDescription* desc = nullptr;

            if (const TString* path = std::get_if<TString>(&jt->second)) {
                desc = Descriptions.FindPtr(*path);
            } else if (const TPathId* pathId = std::get_if<TPathId>(&jt->second)) {
                desc = Descriptions.FindPtr(*pathId);
            }

            Y_ABORT_UNLESS(desc);
            auto& info = desc->GetSubscriberInfo(subscriber);

            Y_ABORT_UNLESS(info.GetDomainOwnerId() == owner);
            if (info.IsNotifiedStrongly() || info.IsWaitForAck()) {
                continue;
            }
            if (!CanServeSubscription(desc, info.GetDomainOwnerId(), info.GetType())) {
                Send(subscriber, new TEvStateStorage::TEvReplicaShutdown());
                continue;
            }

            auto notify = desc->BuildNotify(true);
            info.EnqueueVersion(notify.Get());
            Send(subscriber, std::move(notify));
        }

        if (subscribers) {
            Send(SelfId(), new TEvPrivate::TEvSendStrongNotifications(owner));
        } else {
            WaitStrongNotifications.erase(itSubscribers);
        }
    }

    void Handle(NInternalEvents::TEvSubscribe::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const ui64 domainOwnerId = record.GetDomainOwnerId();
        const auto& capabilities = record.GetCapabilities();

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        if (record.HasPath()) {
            SubscribeBy(ev->Sender, record.GetPath(), domainOwnerId, capabilities, true, ev->InterconnectSession);
        } else {
            Y_ABORT_UNLESS(record.HasPathOwnerId() && record.HasLocalPathId());
            SubscribeBy(ev->Sender, TPathId(record.GetPathOwnerId(), record.GetLocalPathId()), domainOwnerId, capabilities, true, ev->InterconnectSession);
        }
    }

    void Handle(NInternalEvents::TEvUnsubscribe::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        if (record.HasPath()) {
            UnsubscribeBy(ev->Sender, record.GetPath());
        } else {
            Y_ABORT_UNLESS(record.HasPathOwnerId() && record.HasLocalPathId());
            UnsubscribeBy(ev->Sender, TPathId(record.GetPathOwnerId(), record.GetLocalPathId()));
        }
    }

    void Handle(NInternalEvents::TEvNotifyAck::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender});

        auto it = Subscribers.find(ev->Sender);
        if (it == Subscribers.end()) {
            return;
        }

        TDescription* desc = nullptr;

        if (const TString* path = std::get_if<TString>(&it->second)) {
            desc = Descriptions.FindPtr(*path);
        } else if (const TPathId* pathId = std::get_if<TPathId>(&it->second)) {
            desc = Descriptions.FindPtr(*pathId);
        }

        Y_ABORT_UNLESS(desc);
        auto& info = desc->GetSubscriberInfo(ev->Sender);

        const ui64 version = record.GetVersion();
        if (info.AbsenceCheckCookie) {
            return;
        }
        if (!CanServeSubscription(desc, info.GetDomainOwnerId(), info.GetType())) {
            Send(ev->Sender, new TEvStateStorage::TEvReplicaShutdown());
            return;
        }
        if (!info.AckVersion(version)) {
            return;
        }

        if (version < desc->GetVersion()) {
            auto notify = desc->BuildNotify(IsPopulatorCommited(info.GetDomainOwnerId()));
            info.EnqueueVersion(notify.Get());
            Send(ev->Sender, std::move(notify));
        }

        if (auto cookie = info.ProcessSyncRequest()) {
            Send(ev->Sender, new NInternalEvents::TEvSyncVersionResponse(desc->GetVersion(), TClusterState(Info.Get())), 0, *cookie);
        }
    }

    void Handle(NInternalEvents::TEvSyncVersionRequest::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie});

        auto it = Subscribers.find(ev->Sender);
        if (it == Subscribers.end()) {
            // for backward compatibility
            if (Info && Info->SchemeBoardReplicaGroup) {
                Send(ev->Sender, new NInternalEvents::TEvSyncVersionResponse(0), 0, ev->Cookie);
                return;
            }
            ui64 version = 0;

            if (record.HasPath()) {
                version = GetVersion(record.GetPath());
            } else {
                version = GetVersion(TPathId(record.GetPathOwnerId(), record.GetLocalPathId()));
            }

            Send(ev->Sender, new NInternalEvents::TEvSyncVersionResponse(version, TClusterState(Info.Get())), 0, ev->Cookie);
            return;
        }

        TDescription* desc = nullptr;

        if (const TString* path = std::get_if<TString>(&it->second)) {
            desc = Descriptions.FindPtr(*path);
        } else if (const TPathId* pathId = std::get_if<TPathId>(&it->second)) {
            desc = Descriptions.FindPtr(*pathId);
        }

        Y_ABORT_UNLESS(desc);
        auto& info = desc->GetSubscriberInfo(ev->Sender);

        if (info.AbsenceCheckCookie || !CanServeSubscription(desc, info.GetDomainOwnerId(), info.GetType())) {
            Send(ev->Sender, new NInternalEvents::TEvSyncVersionResponse(0), 0, ev->Cookie);
            return;
        }
        if (!info.EnqueueSyncRequest(ev->Cookie) || info.IsWaitForAck()) {
            return;
        }

        auto cookie = info.ProcessSyncRequest();
        Y_ABORT_UNLESS(cookie && *cookie == ev->Cookie);

        Send(ev->Sender, new NInternalEvents::TEvSyncVersionResponse(desc->GetVersion(), TClusterState(Info.Get())), 0, *cookie);
    }

    void Handle(TSchemeBoardMonEvents::TEvInfoRequest::TPtr& ev) {
        const auto limit = ev->Get()->Record.GetLimitRepeatedFields();

        auto response = MakeHolder<TSchemeBoardMonEvents::TEvInfoResponse>(SelfId(), ActorActivityType());
        auto& record = *response->Record.MutableReplicaResponse();

        for (const auto& [owner, populator] : Populators) {
            auto& info = *record.AddPopulators();

            info.SetOwner(owner);
            info.SetGeneration(populator.Generation);
            info.SetPendingGeneration(populator.PendingGeneration);
            ActorIdToProto(populator.PopulatorActor, info.MutableActorId());

            if (record.PopulatorsSize() >= limit) {
                response->SetTruncated();
                break;
            }
        }

        record.MutableDescriptions()->SetTotalCount(Descriptions.Size());
        record.MutableDescriptions()->SetByPathCount(Descriptions.GetPrimaryIndex().size());
        record.MutableDescriptions()->SetByPathIdCount(Descriptions.GetSecondaryIndex().size());

        for (const auto& [subscriber, id] : Subscribers) {
            auto& info = *record.AddSubscribers();

            ActorIdToProto(subscriber, info.MutableActorId());
            if (const TString* path = std::get_if<TString>(&id)) {
                info.SetPath(*path);
            } else if (const TPathId* pathId = std::get_if<TPathId>(&id)) {
                info.MutablePathId()->SetOwnerId(pathId->OwnerId);
                info.MutablePathId()->SetLocalPathId(pathId->LocalPathId);
            }

            if (record.SubscribersSize() >= limit) {
                response->SetTruncated();
                break;
            }
        }

        Send(ev->Sender, std::move(response), 0, ev->Cookie);
    }

    void Handle(TSchemeBoardMonEvents::TEvDescribeRequest::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        TDescription* desc = nullptr;
        if (record.HasPath()) {
            desc = Descriptions.FindPtr(record.GetPath());
            if (record.GetRequireAuthoritative() && !CanServeSubscription(desc, 0, SUBSCRIPTION_BY_PATH)) {
                desc = nullptr;
            }
        } else if (record.HasPathId()) {
            desc = Descriptions.FindPtr(TPathId(record.GetPathId().GetOwnerId(), record.GetPathId().GetLocalPathId()));
        }

        TString json;
        if (desc) {
            json = JsonFromDescribeSchemeResult(desc->GetDescribeSchemeResultSerialized());
        } else {
            json = "{}";
        }

        Send(ev->Sender, new TSchemeBoardMonEvents::TEvDescribeResponse(json), 0, ev->Cookie);
    }

    void Handle(TEvStateStorage::TEvUpdateGroupConfig::TPtr ev) {
        YDB_LOG_INFO("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()});

        Info = ev->Get()->SchemeBoardConfig;
        Y_ABORT_UNLESS(!ev->Get()->GroupConfig);
        Y_ABORT_UNLESS(!ev->Get()->BoardConfig);
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        const ui32 nodeId = ev->Get()->NodeId;

        YDB_LOG_DEBUG("Handle",
            {"selfId", SelfId()},
            {"ev", ev->Get()->ToString()},
            {"nodeId", nodeId});

        auto it = Subscribers.lower_bound(TActorId(nodeId, 0, 0, 0));
        while (it != Subscribers.end() && it->first.NodeId() == nodeId) {
            const TActorId subscriber = it->first;
            const auto id = it->second;
            ++it;

            if (const TString* path = std::get_if<TString>(&id)) {
                Unsubscribe(subscriber, *path);
            } else if (const TPathId* pathId = std::get_if<TPathId>(&id)) {
                Unsubscribe(subscriber, *pathId);
            }
        }

        Send(MakeInterconnectProxyId(nodeId), new TEvents::TEvUnsubscribe());
    }

    void PassAway() override {
        YDB_LOG_TRACE("PassAway",
            {"selfId", SelfId()});
        for (const auto& [_, info] : Populators) {
            if (const auto& actorId = info.PopulatorActor) {
                Send(actorId, new TEvStateStorage::TEvReplicaShutdown());
            }
        }

        for (const auto& [actorId, _] : Subscribers) {
            Send(actorId, new TEvStateStorage::TEvReplicaShutdown());
        }

        TMonitorableActor::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SCHEME_BOARD_REPLICA_ACTOR;
    }

    void Bootstrap() {
        YDB_LOG_TRACE("Bootstrap",
            {"selfId", SelfId()});
        TMonitorableActor::Bootstrap();
        auto localNodeId = SelfId().NodeId();
        auto whiteboardId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(localNodeId);
        Send(whiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddRole("SchemeBoard"));
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NInternalEvents::TEvHandshakeRequest, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(NInternalEvents::TEvUpdate, Handle);
            hFunc(NInternalEvents::TEvCommitRequest, Handle);
            hFunc(TEvPrivate::TEvSendStrongNotifications, Handle);
            hFunc(NInternalEvents::TEvSubscribe, Handle);
            hFunc(NInternalEvents::TEvUnsubscribe, Handle);
            hFunc(NInternalEvents::TEvNotifyAck, Handle);
            hFunc(NInternalEvents::TEvSyncVersionRequest, Handle);

            hFunc(TSchemeBoardMonEvents::TEvInfoRequest, Handle);
            hFunc(TSchemeBoardMonEvents::TEvDescribeRequest, Handle);

            hFunc(TEvStateStorage::TEvUpdateGroupConfig, Handle);

            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

private:
    THashMap<TAbsenceKey, TAbsenceBatches> AbsenceBatches;
    THashMap<ui64, TAbsenceCheck> AbsenceChecks;
    THashMap<ui64, TActorId> PendingSessionSubscriptions;
    ui64 LastAbsenceCookie = 0;
    THashMap<ui64, TPopulatorInfo> Populators;
    TDoubleIndexedMap<TString, TPathId, TDescription, TMerger, THashMap, TMap> Descriptions;
    TMap<TActorId, TSubscriptionPath, TActorId::TOrderedCmp> Subscribers;
    THashMap<ui64, TSet<TActorId>> WaitStrongNotifications;
    TIntrusivePtr<TStateStorageInfo> Info;

}; // TReplica

} // NSchemeBoard

IActor* CreateSchemeBoardReplica(const TIntrusivePtr<TStateStorageInfo>& info, ui32) {
    return new NSchemeBoard::TReplica(info);
}

} // NKikimr
