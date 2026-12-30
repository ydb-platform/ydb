#pragma once
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tablet_flat/flat_table_committed.h>
#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/hash.h>
#include <util/generic/intrlist.h>
#include <util/system/hp_timer.h>

namespace NKikimr::NTabletFlatExecutor {

    class TTransactionContext;

} // namespace NKikimr::NTabletFlatExecutor

namespace NKikimr::NIceDb {

    class TNiceDb;

} // namespace NKikimr::NIceDb

namespace NKikimrDataEvents {
    class TEvWriteResult;
}

namespace NKikimr::NDataShard {

    class TDataShard;

    enum class EVolatileReadSetDecision {
        Commit,
        Abort,
        Retry,
    };

    EVolatileReadSetDecision ClassifyVolatileReadSet(const NKikimrTx::TEvReadSet& record,
        std::optional<ui64> expectedStep);

    enum class EVolatileTxState : ui32 {
        // Volatile transaction is waiting for decisions from other participants
        Waiting = 0,
        // Volatile transaction is logically committed, but not yet committed in storage
        Committed = 1,
        // Volatile transaction is aborting, waiting to be persistently removed
        Aborting = 2,
    };

    class IVolatileTxCallback : public TThrRefBase {
    public:
        using TPtr = TIntrusivePtr<IVolatileTxCallback>;

    public:
        virtual void OnCommit(ui64 txId) = 0;
        virtual void OnAbort(ui64 txId) = 0;
    };

    struct TVolatileTxInfoCommitOrderListTag {};

    class TVolatileTxPersistence;

    struct TVolatileTxInfo
        : public TIntrusiveListItem<TVolatileTxInfo, TVolatileTxInfoCommitOrderListTag>
    {
        ui64 CommitOrder;
        ui64 TxId;
        // KQP reuses this id across attempts of one logical commit. Zero for non-retryable transactions.
        ui64 CommitId = 0;
        EVolatileTxState State = EVolatileTxState::Waiting;
        ui32 AddCommitted : 1 = false;
        ui32 CommitOrdered : 1 = false;
        ui32 IsArbiter : 1 = false;
        ui32 IsArbiterOnHold : 1 = false;
        ui32 DisableExpectations : 1 = false;
        ui32 AbortNotFatal : 1 = false;
        TRowVersion Version;
        // LocalDB transaction ids that own the deltas: lock ids for previously
        // flushed writes and the volatile transaction's own TxId for direct writes.
        absl::flat_hash_set<ui64> CommitTxIds;
        // Retained locks, including those without deltas, restored from CommitIdToLockIds.
        TVector<ui64> LockIds;
        // Only used for retryable commits (CommitId != 0). Keep the fatal abort
        // result written to CommitResults in Execute until OnAbort sends it.
        std::unique_ptr<NKikimrDataEvents::TEvWriteResult> FatalWriteResult;
        absl::flat_hash_set<ui64> Dependencies;
        absl::flat_hash_set<ui64> Dependents;
        absl::flat_hash_set<ui64> Participants;
        std::optional<ui64> ChangeGroup;
        absl::flat_hash_set<ui64> BlockedOperations;
        absl::flat_hash_set<ui64> WaitingRemovalOperations;
        TStackVec<IVolatileTxCallback::TPtr, 2> Callbacks;

        TVector<THolder<IEventHandle>> DelayedAcks;
        absl::flat_hash_set<ui64> DelayedConfirmations;

        // A list of readset sequence numbers that are on hold until arbiter
        // transaction is decided. These readsets will be replaced with a
        // DECISION_ABORT on abort.
        std::vector<ui64> ArbiterReadSets;

        // A pending commit or abort persistence transaction
        TVolatileTxPersistence* Persistence = nullptr;

        // Calculates Waiting and Total latency
        THPTimer LatencyTimer;

        ~TVolatileTxInfo() noexcept;

        template<class TTag>
        bool IsInList() const {
            using TItem = TIntrusiveListItem<TVolatileTxInfo, TTag>;
            return !static_cast<const TItem*>(this)->Empty();
        }

        template<class TTag>
        void UnlinkFromList() {
            using TItem = TIntrusiveListItem<TVolatileTxInfo, TTag>;
            static_cast<TItem*>(this)->Unlink();
        }
    };

    class TVolatileTxManager {
        using TTransactionContext = NKikimr::NTabletFlatExecutor::TTransactionContext;

        friend class TDataShard;

    private:
        /**
         * A custom implementation of tx map without any copy-on-write support,
         * instead the map is changed directly whenever the set of transaction
         * changes, possibly affecting existing iterators. Since this tx map
         * is never used for scans it should be safe to do.
         */
        class TTxMap final : public NTable::ITransactionMap {
        public:
            void Add(ui64 txId, TRowVersion version);
            void Remove(ui64 txId);

            bool Empty() const {
                return Map.empty();
            }

            const TRowVersion* Find(ui64 txId) const override;

        private:
            absl::flat_hash_map<ui64, TRowVersion> Map;
        };

        /**
         * A helper access class that automatically converts to the optimal
         * executor argument type.
         */
        class TTxMapAccess {
        public:
            TTxMapAccess(const TIntrusivePtr<TTxMap>& txMap)
                : TxMap(txMap)
            { }

            explicit operator bool() const {
                return TxMap && !TxMap->Empty();
            }

            operator NTable::ITransactionMapPtr() const {
                if (TxMap && !TxMap->Empty()) {
                    return TxMap;
                } else {
                    return nullptr;
                }
            }

            operator NTable::ITransactionMapSimplePtr() const {
                if (TxMap && !TxMap->Empty()) {
                    return static_cast<NTable::ITransactionMap*>(TxMap.Get());
                } else {
                    return nullptr;
                }
            }

        private:
            const TIntrusivePtr<TTxMap>& TxMap;
        };

        struct TCompareInfoByVersion {
            using is_transparent = void;

            bool operator()(const TVolatileTxInfo* a, const TVolatileTxInfo* b) const {
                // Note: we may have multiple infos with the same version
                return std::tie(a->Version, a) < std::tie(b->Version, b);
            }

            bool operator()(const TVolatileTxInfo* a, const TRowVersion& b) const {
                return a->Version < b;
            }

            bool operator()(const TRowVersion& a, const TVolatileTxInfo* b) const {
                return a < b->Version;
            }
        };

        struct TWaitingSnapshotEvent {
            TRowVersion Snapshot;
            std::unique_ptr<IEventHandle> Event;

            TWaitingSnapshotEvent(const TRowVersion& snapshot, std::unique_ptr<IEventHandle>&& event)
                : Snapshot(snapshot)
                , Event(std::move(event))
            { }

            bool operator<(const TWaitingSnapshotEvent& rhs) const {
                // Note: inverted for max-heap
                return rhs.Snapshot < Snapshot;
            }
        };

    public:
        using TVolatileTxByVersion = std::set<TVolatileTxInfo*, TCompareInfoByVersion>;

    public:
        TVolatileTxManager(TDataShard* self)
            : Self(self)
        { }

        void Clear();
        bool Load(NIceDb::TNiceDb& db);
        void Start(const TActorContext& ctx);

        TVolatileTxInfo* FindByTxId(ui64 txId) const;
        TVolatileTxInfo* FindByCommitTxId(ui64 txId) const;
        bool OwnsLockDeltas(ui64 lockId) const;

        size_t GetTxInFlight() const { return VolatileTxs.size(); }

        const TVolatileTxByVersion& GetVolatileTxByVersion() const { return VolatileTxByVersion; }

        bool HasVolatileTxsAtSnapshot(const TRowVersion& snapshot) const {
            return !VolatileTxByVersion.empty() && (*VolatileTxByVersion.begin())->Version <= snapshot;
        }

        bool HasUnstableVolatileTxsAtSnapshot(const TRowVersion& snapshot) const {
            return !UnstableVolatileTxByVersion.empty() && (*UnstableVolatileTxByVersion.begin())->Version <= snapshot;
        }

        TRowVersion GetMinUncertainVersion() const {
            if (!VolatileTxByVersion.empty()) {
                return (*VolatileTxByVersion.begin())->Version;
            } else {
                return TRowVersion::Max();
            }
        }

        void PersistAddVolatileTx(
            ui64 txId, const TRowVersion& version,
            TConstArrayRef<ui64> commitTxIds,
            const absl::flat_hash_set<ui64>& dependencies,
            TConstArrayRef<ui64> participants,
            std::optional<ui64> changeGroup,
            bool commitOrdered,
            bool isArbiter,
            bool disableExpectations,
            TTransactionContext& txc,
            ui64 commitId = 0,
            TVector<ui64> lockIds = {});

        bool AttachVolatileTxCallback(
            ui64 txId, IVolatileTxCallback::TPtr callback);

        bool AttachBlockedOperation(
            ui64 txId, ui64 dependentTxId);

        bool AttachWaitingRemovalOperation(
            ui64 txId, ui64 dependentTxId);

        void AttachWaitingSnapshotEvent(
            const TRowVersion& snapshot, std::unique_ptr<IEventHandle>&& event);

        void AbortWaitingTransaction(TVolatileTxInfo* info, bool notFatal);

        /**
         * Process incoming readset for a known volatile transaction.
         *
         * Returns true when readset should be acknowledged (e.g. because it
         * was persisted), false when ack is consumed.
         */
        bool ProcessReadSet(
            const TEvTxProcessing::TEvReadSet& rs,
            THolder<IEventHandle>&& ack,
            TTransactionContext& txc);

        void ProcessReadSetMissing(
            ui64 source, ui64 txId,
            TTransactionContext& txc);

        TTxMapAccess GetTxMap() const {
            return TTxMapAccess(TxMap);
        }

    private:
        void RollbackAddVolatileTx(ui64 txId);
        void PersistRemoveVolatileTx(TVolatileTxInfo* info, TTransactionContext& txc);
        void RemoveVolatileTx(TVolatileTxInfo* info);

        bool LoadTxDetails(NIceDb::TNiceDb& db);
        bool LoadTxParticipants(NIceDb::TNiceDb& db);
        void RunCommitCallbacks(TVolatileTxInfo* info);
        void RunAbortCallbacks(TVolatileTxInfo* info);
        void RemoveFromTxMap(TVolatileTxInfo* info);
        void UnblockDependents(TVolatileTxInfo* info);
        void UnblockOperations(TVolatileTxInfo* info, bool success);
        void UnblockWaitingRemovalOperations(TVolatileTxInfo* info);
        void ScheduleCommitTx(TVolatileTxInfo* info);
        void ScheduleAbortTx(TVolatileTxInfo* info);

        bool RemoveFromCommitOrder(TVolatileTxInfo* info);
        void ScheduleReadyCommitOrdered();
        bool ReadyToDbCommit(TVolatileTxInfo* info) const;

        void UpdateCountersAdd(TVolatileTxInfo* info);
        void UpdateCountersRemove(TVolatileTxInfo* info);
        void ChangeState(TVolatileTxInfo* info, EVolatileTxState state);

    private:
        TDataShard* const Self;
        absl::flat_hash_map<ui64, std::unique_ptr<TVolatileTxInfo>> VolatileTxs; // TxId -> Info
        absl::flat_hash_map<ui64, TVolatileTxInfo*> VolatileTxByCommitTxId; // CommitTxId -> Info
        TVolatileTxByVersion VolatileTxByVersion;
        TVolatileTxByVersion UnstableVolatileTxByVersion;
        TIntrusiveList<TVolatileTxInfo, TVolatileTxInfoCommitOrderListTag> VolatileTxByCommitOrder;
        std::vector<TWaitingSnapshotEvent> WaitingSnapshotEvents;
        TIntrusivePtr<TTxMap> TxMap;
        ui64 NextCommitOrder = 1;
    };

} // namespace NKikimr::NDataShard
