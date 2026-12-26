#include "datashard_impl.h"
#include "datashard_locks_db.h"

namespace NKikimr::NDataShard {

using namespace NLongTxService;

class TDataShard::TTxRemoveLock
    : public NTabletFlatExecutor::TTransactionBase<TDataShard>
{
public:
    TTxRemoveLock(TDataShard* self, ui64 lockId)
        : TBase(self)
        , LockId(lockId)
    { }

    TTxType GetTxType() const override { return TXTYPE_REMOVE_LOCK; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        // CommitId has its own LongTxService handle, distinct from the row locks.
        if (Self->HasCommitState(LockId)) {
            return Self->CleanupCommit(LockId, txc);
        }

        // Remove the lock from memory, it's no longer needed
        // Note: locksDb will also remove uncommitted changes
        //       when removing a persistent lock.
        TDataShardLocksDb locksDb(*Self, txc);
        Self->SysLocks.RemoveSubscribedLock(LockId, &locksDb);

        return true;
    }

    void Complete(const TActorContext&) override {
        // nothing
    }

private:
    const ui64 LockId;
};

void TDataShard::TrackCommitOwner(ui64 commitId, ui32 ownerNodeId) {
    if (CommitOwners.try_emplace(commitId, TCommitOwner{ownerNodeId}).second) {
        Send(MakeLongTxServiceID(SelfId().NodeId()),
            new TEvLongTxService::TEvSubscribeLock(commitId, ownerNodeId));
    }
}

void TDataShard::RestoreCommitOwner(ui64 commitId, ui32 ownerNodeId, bool cleanupRequested) {
    auto it = CommitOwners.try_emplace(commitId, TCommitOwner{ownerNodeId}).first;
    // A cleanup request from any lock or merge source applies to the whole commit.
    it->second.CleanupRequested |= cleanupRequested;
}

bool TDataShard::LoadCommitOwners(NIceDb::TNiceDb& db) {
    using TResults = Schema::CommitResults;
    using TLocks = Schema::CommitIdToLockIds;
    CommitOwners.clear();
    // PreOffline shards skip creation of missing system tables.
    if (!db.HaveTable<TResults>()) {
        return true;
    }

    // A validation failure may have a result without locks, while an early
    // non-fatal abort can leave only the lock links.
    auto results = db.Table<TResults>().Select<TResults::CommitId, TResults::OwnerNodeId>();
    auto locks = db.Table<TLocks>().Select<TLocks::CommitId, TLocks::OwnerNodeId, TLocks::CleanupRequested>();
    if (!results.IsReady() || !locks.IsReady()) {
        return false;
    }
    while (!results.EndOfSet()) {
        RestoreCommitOwner(results.GetValue<TResults::CommitId>(), results.GetValue<TResults::OwnerNodeId>());
        if (!results.Next()) {
            return false;
        }
    }
    while (!locks.EndOfSet()) {
        RestoreCommitOwner(locks.GetValue<TLocks::CommitId>(), locks.GetValue<TLocks::OwnerNodeId>(),
            locks.GetValueOrDefault<TLocks::CleanupRequested>());
        if (!locks.Next()) {
            return false;
        }
    }
    return true;
}

void TDataShard::StartCommitSubscriptions() {
    for (const auto& [commitId, owner] : CommitOwners) {
        if (owner.CleanupRequested) {
            Enqueue(new TTxRemoveLock(this, commitId));
        } else {
            Send(MakeLongTxServiceID(SelfId().NodeId()),
                new TEvLongTxService::TEvSubscribeLock(commitId, owner.NodeId));
        }
    }
}

void TDataShard::ResumeCommitCleanup(ui64 commitId) {
    if (const auto* owner = CommitOwners.FindPtr(commitId); owner && owner->CleanupRequested) {
        Enqueue(new TTxRemoveLock(this, commitId));
    }
}

bool TDataShard::CleanupCommit(ui64 commitId, TTransactionContext& txc) {
    using TResults = Schema::CommitResults;
    using TLocks = Schema::CommitIdToLockIds;
    NIceDb::TNiceDb db(txc.DB);

    // Finish both scans before mutating any locks or tables: either may fault.
    auto results = db.Table<TResults>().Prefix(commitId).Select<TResults::OriginalShardId, TResults::Result>();
    auto locks = db.Table<TLocks>().Prefix(commitId).Select<TLocks::LockId>();
    if (!results.IsReady() || !locks.IsReady()) {
        return false;
    }
    TVector<ui64> origins;
    TVector<ui64> lockIds;
    bool busy = false;
    while (!results.EndOfSet()) {
        const ui64 origin = results.GetValue<TResults::OriginalShardId>();
        origins.push_back(origin);
        // A participant without deltas has no entry in the lock-to-tx index.
        if (origin == TabletID() && VolatileTxManager.GetTxInFlight()) {
            const auto result = results.GetValue<TResults::Result>();
            // A successful IMMEDIATE has no plan step. Its decision is final even
            // if a volatile predecessor still delays the physical commit.
            const bool immediateSuccess = result.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                && !result.HasStep();
            busy = !immediateSuccess && VolatileTxManager.FindByTxId(result.GetTxId());
        }
        if (!results.Next()) {
            return false;
        }
    }
    while (!locks.EndOfSet()) {
        const ui64 lockId = locks.GetValue<TLocks::LockId>();
        lockIds.push_back(lockId);
        busy = busy || VolatileTxManager.OwnsLockDeltas(lockId);
        if (!locks.Next()) {
            return false;
        }
    }

    auto& owner = CommitOwners.at(commitId);
    if (busy) {
        // Removal of the volatile owner will resume GC, including on a non-fatal abort.
        if (!owner.CleanupRequested) {
            for (ui64 lockId : lockIds) {
                db.Table<TLocks>().Key(commitId, lockId).Update(NIceDb::TUpdate<TLocks::CleanupRequested>(true));
            }
            owner.CleanupRequested = true;
        }
        return true;
    }

    TDataShardLocksDb locksDb(*this, txc);
    for (ui64 lockId : lockIds) {
        // A split destination can have borrowed deltas with only an in-memory
        // tracker. Only a persistent lock invokes PersistRemoveLock on removal.
        const auto lock = SysLocks.GetRawLock(lockId);
        if (!lock || !lock->IsPersistent()) {
            locksDb.RemoveLockDeltas(lockId);
        }
        SysLocks.RemoveSubscribedLock(lockId, &locksDb);
        db.Table<TLocks>().Key(commitId, lockId).Delete();
    }
    for (ui64 origin : origins) {
        db.Table<TResults>().Key(commitId, origin).Delete();
    }
    Send(MakeLongTxServiceID(SelfId().NodeId()),
        new TEvLongTxService::TEvUnsubscribeLock(commitId, owner.NodeId));
    CommitOwners.erase(commitId);
    return true;
}

void TDataShard::Handle(TEvLongTxService::TEvLockStatus::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();
    const ui64 lockId = msg->Record.GetLockId();
    switch (msg->Record.GetStatus()) {
        case NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND:
        case NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE:
            Execute(new TTxRemoveLock(this, lockId), ctx);
            break;

        default:
            break;
    }
}

void TDataShard::SubscribeNewLocks(const TActorContext&) {
    SubscribeNewLocks();
}

void TDataShard::SubscribeNewLocks() {
    while (auto pendingSubscribeLock = SysLocks.NextPendingSubscribeLock()) {
        Send(MakeLongTxServiceID(SelfId().NodeId()),
            new TEvLongTxService::TEvSubscribeLock(
                pendingSubscribeLock.LockId,
                pendingSubscribeLock.LockNodeId));
    }
}

} // namespace NKikimr::NDataShard
