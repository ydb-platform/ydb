#pragma once
#include "long_tx_service.h"
#include "snapshots_storage.h"

#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/core/util/intrusive_heap.h>
#include <ydb/core/util/ulid.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/base/row_version.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <util/generic/set.h>

namespace NKikimr {
namespace NLongTxService {
    class TLongTxServiceActor : public TActorBootstrapped<TLongTxServiceActor> {
    private:
        class TCommitActor;
        class TAcquireSnapshotActor;
        class TResolveSnapshotDatabaseActor;

    private:
        enum class ETxState {
            Uninitialized,
            Active,
            Committing,
        };

        struct TSenderId {
            TActorId Sender;
            ui64 Cookie;
        };

        struct TTransaction {
            TLongTxId TxId;
            TString DatabaseName;
            ETxState State = ETxState::Uninitialized;
            // Maps column shards to known write ids by partId
            using TShardWriteIds = std::vector<ui64>;
            THashMap<ui64, TShardWriteIds> ColumnShardWrites;
            // A list of currently known committers
            TVector<TSenderId> Committers;
            // The currently running commit actor
            TActorId CommitActor;
        };

        struct TLockIsland;
        struct TWaitEdge;

        struct TTagAwaiter {};
        struct TTagBlocker {};
        struct TTagIsland {};

        struct TWaitNode : public TIntrusiveListItem<TWaitNode, TTagIsland> {
            // Current island of connected locks (lock subgraph).
            TLockIsland* Island = nullptr;
            // Incoming edges waiting for this lock (this == Blocker)
            TIntrusiveList<TWaitEdge, TTagAwaiter> Awaiters;
            // Outgoing edges blocking this lock (this == Awaiter)
            TIntrusiveList<TWaitEdge, TTagBlocker> Blockers;

            // True if the lock has been marked by deadlock detection. After such lock
            // has been removed, we need to run deadlock detection again to break any
            // remaining cycles.
            bool DeadlockDetectionVictim = false;

            // Bookkeeping for the SCC finding algorithm
            bool DfsVisited = false;
            size_t SccId = -1;

            void ClearBookkeeping() {
                DfsVisited = false;
                SccId = -1;
            }
        };

        enum class ERequestType {
            Commit,
            Rollback,
            AttachColumnShardWrites,
        };

        enum class ERequestState {
            Pending,
            Sent,
        };

        enum class EProxyLockState {
            Unknown,
            Subscribed,
            Unavailable,
        };

        enum class EProxyState {
            Disconnected,
            Connecting,
            Connected,
        };

        struct TProxyRequestState {
            ERequestType Type;
            ERequestState State;
            TActorId Sender;
            ui64 Cookie;
        };

        struct TProxyPendingRequest {
            THolder<IEventHandle> Ev;
            TProxyRequestState* Request = nullptr;
        };

        struct TProxyNodeState;

        struct TProxyLockState {
            const ui64 LockId;
            TProxyNodeState& ProxyNode;

            EProxyLockState State = EProxyLockState::Unknown;
            ui64 Cookie = 0;
            THashMap<TActorId, ui64> NewSubscribers;
            THashMap<TActorId, ui64> RepliedSubscribers;
            TInstant Timestamp = TInstant::Zero();
            bool TimestampReady = false;
            // Intrusive heap support
            size_t HeapIndex = -1;
            TMonotonic ExpiresAt;

            TWaitNode WaitNode;

            TProxyLockState(ui64 lockId, TProxyNodeState& proxyNode)
                : LockId(lockId), ProxyNode(proxyNode)
            {}

            bool Empty() const {
                return NewSubscribers.empty() && RepliedSubscribers.empty()
                    && WaitNode.Awaiters.Empty() && WaitNode.Blockers.Empty();
            }

            struct THeapIndex {
                size_t& operator()(TProxyLockState& value) const {
                    return value.HeapIndex;
                }
            };

            struct THeapLess {
                bool operator()(const TProxyLockState& a, const TProxyLockState& b) const {
                    return a.ExpiresAt < b.ExpiresAt;
                }
            };
        };

        struct TProxyNodeState {
            EProxyState State = EProxyState::Disconnected;
            ui32 NodeId = 0;
            // Currently connected interconnect session
            TActorId Session;
            // Cookie to an active request
            THashMap<ui64, TProxyRequestState> ActiveRequests;
            // Pending events, waiting for the node to become connected
            TVector<TProxyPendingRequest> Pending;
            // Locks requested by local subscribers
            THashMap<ui64, TProxyLockState> Locks;
            TIntrusiveHeap<TProxyLockState, TProxyLockState::THeapIndex, TProxyLockState::THeapLess> LockExpireQueue;
            THashMap<ui64, ui64> CookieToLock;
        };

        struct TAcquireSnapshotUserRequest {
            TActorId Sender;
            ui64 Cookie;
            TVector<::NKikimr::TTableId> TableIds;
            TString SessionId;
            NLWTrace::TOrbit Orbit;
        };

        struct TAcquireSnapshotBeginTxRequest {
            TLongTxId TxId;
            TActorId Sender;
            ui64 Cookie;
        };

        struct TAcquireSnapshotState {
            TString DatabaseName;
            TVector<TAcquireSnapshotUserRequest> UserRequests;
            TVector<TAcquireSnapshotBeginTxRequest> BeginTxRequests;
            ui32 FreshnessRetries = 0;
        };

        struct TDatabaseSnapshotState {
            THashSet<ui64> ActiveRequests;
            TVector<TAcquireSnapshotUserRequest> PendingUserRequests;
            TVector<TAcquireSnapshotBeginTxRequest> PendingBeginTxRequests;
            bool FlushPending = false;
        };

        struct TLockState {
            const ui64 LockId;
            ui64 RefCount = 0;
            TInstant Timestamp = TInstant::Zero();

            THashMap<TActorId, ui64> LocalSubscribers;
            THashMap<TActorId, THashMap<TActorId, ui64>> RemoteSubscribers;

            TWaitNode WaitNode;

            explicit TLockState(ui64 lockId) : LockId(lockId) {}
        };

        struct TSessionState {
            THashSet<ui64> SubscribedLocks;
        };

        struct TLockStateHandle {
            std::variant<TLockState*, TProxyLockState*> Impl;

            TLockStateHandle() = default;
            explicit TLockStateHandle(TLockState& ls) : Impl(&ls) {}
            explicit TLockStateHandle(TProxyLockState& ls) : Impl(&ls) {}

            explicit operator bool() const {
                return std::visit([] (auto ptr) { return !!ptr; }, Impl);
            }

            ui64 LockId() const {
                return std::visit([](auto ptr) {
                    return ptr->LockId;
                }, Impl);
            }

            ui32 LockNodeId(const TActorId& selfId) const {
                struct TVisitor {
                    ui32 SelfNodeId;
                    ui32 operator()(TLockState*) { return SelfNodeId; }
                    ui32 operator()(TProxyLockState* ls) { return ls->ProxyNode.NodeId; }
                };
                return std::visit(TVisitor{.SelfNodeId = selfId.NodeId()}, Impl);
            }

            TLockInfo LockInfo(const TActorId& selfId) const {
                return TLockInfo(LockId(), LockNodeId(selfId));
            }

            TWaitNode& WaitNode() const {
                return *std::visit([](auto ptr) {
                    return &ptr->WaitNode;
                }, Impl);
            }

            TInstant Timestamp() const {
                return std::visit([](auto ptr) {
                    return ptr->Timestamp;
                }, Impl);
            }

            bool TimestampReady() const {
                struct TVisitor {
                    bool operator()(TLockState*) { return true; }
                    bool operator()(TProxyLockState* ls) { return ls->TimestampReady; }
                };
                return std::visit(TVisitor{}, Impl);
            }

            TLockState* LocalState() const {
                if (auto ptr = std::get_if<TLockState*>(&Impl)) {
                    return *ptr;
                }
                return nullptr;
            }

            TProxyLockState* ProxyState() const {
                if (auto ptr = std::get_if<TProxyLockState*>(&Impl)) {
                    return *ptr;
                }
                return nullptr;
            }
        };

        struct TLockIsland : public TIntrusiveListItem<TLockIsland> {
            ui64 Id;
            TIntrusiveList<TWaitNode, TTagIsland> Locks;
            // Current number of locks in this island (we merge smaller island into the bigger island)
            size_t LocksCount = 0;
            bool DeadlockDetectionScheduled = false;

            explicit TLockIsland(ui64 id) : Id(id) {}
        };

        struct TWaitEdge
                : public TIntrusiveListItem<TWaitEdge, TTagAwaiter>
                , public TIntrusiveListItem<TWaitEdge, TTagBlocker> {
            TWaitEdgeId Id;
            TLockStateHandle Awaiter;
            TLockStateHandle Blocker;
            bool Broken = false; // True if the deadlock detection algo sent a request to break it.

            TWaitEdge(const TWaitEdgeId& id, TLockStateHandle awaiter, TLockStateHandle blocker)
                : Id(id)
                , Awaiter(awaiter)
                , Blocker(blocker)
            {
                Awaiter.WaitNode().Blockers.PushBack(this);
                Blocker.WaitNode().Awaiters.PushBack(this);
            }
        };

        struct TWaitEdgeInfo {
            TWaitEdgeId Id;
            TLockInfo Blocker;
        };

    private:
        struct TEvPrivate {
            enum EEv {
                EvCommitFinished = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvAcquireSnapshotFlush,
                EvAcquireSnapshotFinished,
                EvReconnect,
                EvSnapshotMaintenance,
                EvRunDeadlockDetection,
                EvAcquireSnapshotRetry,
            };

            struct TEvCommitFinished : public TEventLocal<TEvCommitFinished, EvCommitFinished> {
                TLongTxId TxId;
                Ydb::StatusIds::StatusCode Status;
                NYql::TIssues Issues;

                TEvCommitFinished(const TLongTxId& txId, Ydb::StatusIds::StatusCode status)
                    : TxId(txId)
                    , Status(status)
                { }

                TEvCommitFinished(const TLongTxId& txId, Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues)
                    : TxId(txId)
                    , Status(status)
                    , Issues(std::move(issues))
                { }
            };

            struct TEvAcquireSnapshotFlush : public TEventLocal<TEvAcquireSnapshotFlush, EvAcquireSnapshotFlush> {
                TString DatabaseName;

                explicit TEvAcquireSnapshotFlush(TString databaseName)
                    : DatabaseName(std::move(databaseName))
                { }
            };

            struct TEvAcquireSnapshotFinished : public TEventLocal<TEvAcquireSnapshotFinished, EvAcquireSnapshotFinished> {
                TRowVersion Snapshot;
                Ydb::StatusIds::StatusCode Status;
                NYql::TIssues Issues;

                explicit TEvAcquireSnapshotFinished(const TRowVersion& snapshot)
                    : Snapshot(snapshot)
                    , Status(Ydb::StatusIds::SUCCESS)
                { }

                TEvAcquireSnapshotFinished(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues)
                    : Status(status)
                    , Issues(std::move(issues))
                { }
            };

            struct TEvAcquireSnapshotRetry : public TEventLocal<TEvAcquireSnapshotRetry, EvAcquireSnapshotRetry> {
                const ui64 RequestId;

                explicit TEvAcquireSnapshotRetry(ui64 requestId)
                    : RequestId(requestId)
                { }
            };

            struct TEvReconnect : public TEventLocal<TEvReconnect, EvReconnect> {
                const ui32 NodeId;

                explicit TEvReconnect(ui32 nodeId)
                    : NodeId(nodeId)
                { }
            };

            struct TEvSnapshotMaintenance : public TEventLocal<TEvSnapshotMaintenance, EvSnapshotMaintenance> {
            };

            struct TEvRunDeadlockDetection : public TEventLocal<
                    TEvRunDeadlockDetection, EvRunDeadlockDetection> {
                const ui64 IslandId;

                explicit TEvRunDeadlockDetection(ui64 islandId)
                    : IslandId(islandId)
                {}
            };
        };

    private:
        class TSessionSubscribeActor : public TActor<TSessionSubscribeActor> {
            friend class TLongTxServiceActor;

        public:
            TSessionSubscribeActor(TLongTxServiceActor* self)
                : TActor(&TThis::StateWork)
                , Self(self)
            { }

            ~TSessionSubscribeActor() {
                if (Self) {
                    Self->SessionSubscribeActor = nullptr;
                    Self = nullptr;
                }
            }

            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::LONG_TX_SERVICE;
            }

            STFUNC(StateWork) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvInterconnect::TEvNodeConnected, Handle);
                    hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
                    hFunc(TEvents::TEvUndelivered, Handle);
                }
            }

            void Subscribe(const TActorId& sessionId);
            void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev);
            void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev);
            void Handle(TEvents::TEvUndelivered::TPtr& ev);

        private:
            TLongTxServiceActor* Self;
        };

    public:
        TLongTxServiceActor(const TLongTxServiceSettings& settings)
            : Settings(settings)
        {}

        ~TLongTxServiceActor() {
            if (SessionSubscribeActor) {
                SessionSubscribeActor->Self = nullptr;
                SessionSubscribeActor = nullptr;
            }
        }

        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::LONG_TX_SERVICE;
        }

        void Bootstrap();

    private:
        TSessionState& SubscribeToSession(const TActorId& sessionId);
        void OnSessionDisconnected(const TActorId& sessionId);

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                sFunc(TEvents::TEvPoison, HandlePoison);
                hFunc(TEvLongTxService::TEvBeginTx, Handle);
                hFunc(TEvLongTxService::TEvCommitTx, Handle);
                hFunc(TEvLongTxService::TEvCommitTxResult, Handle);
                hFunc(TEvPrivate::TEvCommitFinished, Handle);
                hFunc(TEvLongTxService::TEvRollbackTx, Handle);
                hFunc(TEvLongTxService::TEvRollbackTxResult, Handle);
                hFunc(TEvLongTxService::TEvAttachColumnShardWrites, Handle);
                hFunc(TEvLongTxService::TEvAttachColumnShardWritesResult, Handle);
                hFunc(TEvLongTxService::TEvAcquireReadSnapshot, Handle);
                hFunc(TEvPrivate::TEvAcquireSnapshotFlush, Handle);
                hFunc(TEvPrivate::TEvAcquireSnapshotFinished, Handle);
                hFunc(TEvPrivate::TEvAcquireSnapshotRetry, Handle);
                hFunc(TEvLongTxService::TEvRegisterLock, Handle);
                hFunc(TEvLongTxService::TEvUnregisterLock, Handle);
                hFunc(TEvLongTxService::TEvSubscribeLock, Handle);
                hFunc(TEvLongTxService::TEvLockStatus, Handle);
                hFunc(TEvLongTxService::TEvUnsubscribeLock, Handle);
                hFunc(TEvLongTxService::TEvWaitingLockAdd, Handle);
                hFunc(TEvLongTxService::TEvWaitingLockRemove, Handle);
                hFunc(TEvLongTxService::TEvUpdateLockWaitEdges, Handle);
                hFunc(TEvLongTxService::TEvGetLockWaitGraph, Handle);
                hFunc(TEvPrivate::TEvRunDeadlockDetection, Handle);
                hFunc(TEvInterconnect::TEvNodeConnected, Handle);
                hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
                hFunc(TEvPrivate::TEvReconnect, Handle);
                hFunc(TEvPrivate::TEvSnapshotMaintenance, Handle);
                hFunc(TEvents::TEvUndelivered, Handle);
                hFunc(NMon::TEvHttpInfo, Handle);
            }
        }

        void HandlePoison();
        void Handle(TEvLongTxService::TEvBeginTx::TPtr& ev);
        void Handle(TEvLongTxService::TEvCommitTx::TPtr& ev);
        void Handle(TEvLongTxService::TEvCommitTxResult::TPtr& ev);
        void Handle(TEvPrivate::TEvCommitFinished::TPtr& ev);
        void Handle(TEvLongTxService::TEvRollbackTx::TPtr& ev);
        void Handle(TEvLongTxService::TEvRollbackTxResult::TPtr& ev);
        void Handle(TEvLongTxService::TEvAttachColumnShardWrites::TPtr& ev);
        void Handle(TEvLongTxService::TEvAttachColumnShardWritesResult::TPtr& ev);
        void Handle(TEvLongTxService::TEvAcquireReadSnapshot::TPtr& ev);
        void RegisterRequestedSnapshot(TEvLongTxService::TEvAcquireReadSnapshot::TPtr& ev, const TString& databaseName);
        ui64 GetOldestAllowedSnapshotStep() const;
        void Handle(TEvPrivate::TEvAcquireSnapshotFlush::TPtr& ev);
        void Handle(TEvPrivate::TEvAcquireSnapshotFinished::TPtr& ev);
        void Handle(TEvPrivate::TEvAcquireSnapshotRetry::TPtr& ev);
        void Handle(TEvLongTxService::TEvRegisterLock::TPtr& ev);
        void Handle(TEvLongTxService::TEvUnregisterLock::TPtr& ev);
        void Handle(TEvLongTxService::TEvSubscribeLock::TPtr& ev);
        void Handle(TEvLongTxService::TEvLockStatus::TPtr& ev);
        void Handle(TEvLongTxService::TEvUnsubscribeLock::TPtr& ev);
        void Handle(TEvLongTxService::TEvWaitingLockAdd::TPtr& ev);
        void Handle(TEvLongTxService::TEvWaitingLockRemove::TPtr& ev);
        void Handle(TEvPrivate::TEvSnapshotMaintenance::TPtr& ev);
        void Handle(TEvLongTxService::TEvUpdateLockWaitEdges::TPtr& ev);
        void Handle(TEvLongTxService::TEvGetLockWaitGraph::TPtr& ev);
        void Handle(TEvPrivate::TEvRunDeadlockDetection::TPtr& ev);

    private:
        void SendViaSession(const TActorId& sessionId, const TActorId& recipient,
                IEventBase* event, ui32 flags = 0, ui64 cookie = 0);

        void SendReply(ERequestType type, TActorId sender, ui64 cookie,
                Ydb::StatusIds::StatusCode status, TStringBuf details);
        void SendReplyIssues(ERequestType type, TActorId sender, ui64 cookie,
                Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues);
        void SendReplyUnavailable(ERequestType type, TActorId sender, ui64 cookie, TStringBuf details);

        TProxyNodeState& ConnectProxyNode(ui32 nodeId);
        void SendProxyRequest(ui32 nodeId, ERequestType type, THolder<IEventHandle> ev);
        // Precondition: the node is not in the Disconnected state.
        TProxyLockState& SubscribeToProxyLock(TProxyNodeState& node, ui64 lockId);

        void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev);
        void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev);
        void OnNodeDisconnected(ui32 nodeId, const TActorId& sender);
        void Handle(TEvPrivate::TEvReconnect::TPtr& ev);
        void Handle(TEvents::TEvUndelivered::TPtr& ev);

    private:
        void RemoveUnavailableLock(TProxyNodeState& node, TProxyLockState& lock);

    private:
        void StartCommitActor(TTransaction& tx);
        void ResolveSnapshotDatabase(TEvLongTxService::TEvAcquireReadSnapshot::TPtr& ev);
        void ScheduleAcquireSnapshot(const TString& databaseName, TDatabaseSnapshotState& state);
        void StartAcquireSnapshotActor(const TString& databaseName, TDatabaseSnapshotState& state);
        void StartAcquireSnapshotAttempt(ui64 requestId, const TString& databaseName);

    private:
        const TString& GetDatabaseNameOrLegacyDefault(const TString& databaseName);

    private:
        void UpdateLocalSnapshots();
        void UpdateImmutableSnapshotsRegistry();

    private:
        TLockStateHandle GetAwaiterHandle(const TLockInfo& awaiterInfo);

        void UpdateLockWaitEdges(
            TLockStateHandle awaiter,
            const TVector<TWaitEdgeInfo>& added, const TVector<TWaitEdgeId>& removed);

        template<typename TProtoList, typename TFilter>
        void SyncLockWaitEdgesSubset(
            TLockStateHandle awaiter,
            const TProtoList& newEdges,
            TFilter edgeFilter);

        void UnlinkWaitEdge(TWaitEdge&);
        void UnlinkWaitNode(TWaitNode&);

        void ScheduleDeadlockDetection(TLockIsland&, TDuration delay);

    private:
        void Handle(NMon::TEvHttpInfo::TPtr& ev);
        TString RenderLocksMonPage();
        TString RenderSnapshotsMonPage();

    private:
        const TLongTxServiceSettings Settings;
        TString LogPrefix;
        TSessionSubscribeActor* SessionSubscribeActor = nullptr;
        THashMap<TULID, TTransaction> Transactions;
        TULIDGenerator IdGenerator;
        THashMap<ui32, TProxyNodeState> ProxyNodes;
        THashMap<TString, TDatabaseSnapshotState> DatabaseSnapshots;
        THashMap<ui64, TAcquireSnapshotState> AcquireSnapshotInFlight;
        TString DefaultDatabaseName;
        THashMap<ui64, TLockState> Locks;
        THashMap<TActorId, TSessionState> Sessions;
        ui64 LastCookie = 0;
        TActorId SnapshotsExchangeActorId;
        TLocalSnapshotsStoragePtr LocalSnapshotsStorage = MakeIntrusive<TLocalSnapshotsStorage>();
        TRemoteSnapshotsStoragePtr RemoteSnapshotsStorage = MakeIntrusive<TRemoteSnapshotsStorage>();
        TInstant LastRegistryBuildTime;

        ui64 NextLockIslandId = 1;
        THashMap<ui64, TLockIsland> LockIslands;
        THashMap<TWaitEdgeId, TWaitEdge> WaitEdges;
    };

} // namespace NLongTxService
} // namespace NKikimr
