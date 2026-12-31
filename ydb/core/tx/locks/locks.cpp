#include "locks.h"
#include "time_counters.h"

#include <ydb/core/protos/tx_datashard.pb.h>

#include <ydb/core/tablet_flat/flat_dbase_scheme.h>
#include <ydb/core/base/appdata.h>

#include <util/generic/map.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

/**
 * Locks are tested without an actor system, where actor context is unavailable
 *
 * This class is the minimum context implementation that doesn't log anything
 * when running outside an event handler.
 */
struct TLockLoggerContext {
    TLockLoggerContext() = default;

    TInstant Timestamp() const {
        return TInstant::Now();
    }

    NLog::TSettings* LoggerSettings() const {
        return TlsActivationContext ? TlsActivationContext->LoggerSettings() : nullptr;
    }

    bool Send(TAutoPtr<IEventHandle> ev) const {
        return TlsActivationContext ? TlsActivationContext->Send(ev) : false;
    }
};

// Logger requires an l-value, so we use an empty static variable
static TLockLoggerContext LockLoggerContext;

// TPointKey

ILocksDb::TLockRange TPointKey::ToSerializedLockRange() const {
    ILocksDb::TLockRange range;
    range.TableId = Table->GetTableId();
    range.Flags = ui64(ELockRangeFlags::Read | ELockRangeFlags::SerializedPointKey);
    range.Data = TSerializedCellVec::Serialize(Key);
    return range;
}

bool TPointKey::ParseSerializedLockRange(const ILocksDb::TLockRange& range) {
    if (range.Data) {
        Key = TOwnedCellVec::FromSerialized(range.Data);
    }
    return true;
}

// TRangeKey

ILocksDb::TLockRange TRangeKey::ToSerializedLockRange() const {
    ILocksDb::TLockRange range;
    range.TableId = Table->GetTableId();
    range.Flags = ui64(ELockRangeFlags::Read | ELockRangeFlags::SerializedRangeKey);
    NKikimrTx::TKeyRange protoRange;
    if (From) {
        protoRange.SetFrom(TSerializedCellVec::Serialize(From));
    }
    if (To) {
        protoRange.SetTo(TSerializedCellVec::Serialize(To));
    }
    if (InclusiveFrom) {
        protoRange.SetFromInclusive(true);
    }
    if (InclusiveTo) {
        protoRange.SetToInclusive(true);
    }
    bool ok = protoRange.SerializeToString(&range.Data);
    Y_ENSURE(ok, "Unexpected failure to serialize TRangeKey");
    return range;
}

bool TRangeKey::ParseSerializedLockRange(const ILocksDb::TLockRange& range) {
    NKikimrTx::TKeyRange protoRange;
    bool ok = protoRange.ParseFromString(range.Data);
    if (!ok) {
        return false;
    }
    if (protoRange.HasFrom()) {
        From = TOwnedCellVec::FromSerialized(protoRange.GetFrom());
    }
    if (protoRange.HasTo()) {
        To = TOwnedCellVec::FromSerialized(protoRange.GetTo());
    }
    InclusiveFrom = protoRange.GetFromInclusive();
    InclusiveTo = protoRange.GetToInclusive();
    return true;
}

TString SerializeLockShardsPath(TConstArrayRef<ui64> path) {
    Y_ENSURE(!path.empty());
    NKikimrTxDataShard::TLockShardsPath proto;
    for (ui64 shard : path) {
        Y_ENSURE(shard);
        proto.AddShards(shard);
    }
    return proto.SerializeAsString();
}

TVector<ui64> DeserializeLockShardsPath(const TString& data) {
    NKikimrTxDataShard::TLockShardsPath proto;
    Y_ENSURE(proto.ParseFromString(data) && proto.ShardsSize(), "Invalid persisted lock path");
    return {proto.GetShards().begin(), proto.GetShards().end()};
}

TString SerializeLockCreatedOnRange(const std::optional<TSerializedTableRange>& range) {
    if (!range) {
        return {};
    }
    NKikimrTx::TKeyRange proto;
    range->Serialize(proto);
    return proto.SerializeAsString();
}

std::optional<TSerializedTableRange> DeserializeLockCreatedOnRange(const TString& data) {
    if (data.empty()) {
        return std::nullopt;
    }
    NKikimrTx::TKeyRange proto;
    Y_ENSURE(proto.ParseFromString(data), "Invalid persisted lock range");
    return TSerializedTableRange(proto);
}

bool TAncestorLock::Merge(const TAncestorLock& other, TString* error) {
    auto fail = [&](TString reason) {
        if (error) {
            *error = TStringBuilder() << "Logical lock " << TabletId << ":" << CreatedOn << ": " << reason;
        }
        return false;
    };
    if (error) {
        error->clear();
    }
    if (GetKey() != other.GetKey()) {
        return fail("different key");
    }
    if (Generation != other.Generation) {
        return fail("different generation");
    }
    if (Counter != other.Counter) {
        return fail("different counter");
    }
    if (SerializeLockCreatedOnRange(CreatedOnRange) != SerializeLockCreatedOnRange(other.CreatedOnRange)) {
        return fail("different creation range");
    }

    auto merged = WriteSeqNumStates;
    for (const auto& [writer, incoming] : other.WriteSeqNumStates) {
        auto [it, inserted] = merged.try_emplace(writer, incoming);
        if (inserted) {
            continue;
        }
        auto& state = it->second;
        // Only the current chain on CreatedOn may advance this writer's GC bound.
        // Transfer freezes it in the ancestor state, so all copies of the same
        // (TabletId, CreatedOn, writer) must agree, including an unset bound.
        if (state.GcWriteSeqNum != incoming.GcWriteSeqNum) {
            return fail(TStringBuilder() << "different GC WSN for writer " << writer);
        }
        state.WriteSeqNum = Max(state.WriteSeqNum, incoming.WriteSeqNum);
        // Index once per writer instead of rescanning all accumulated paths for
        // each incoming branch. Store offsets: appending can relocate the vector.
        TMap<TVector<ui64>, size_t> branchIndex;
        for (size_t i = 0; i < state.Branches.size(); ++i) {
            branchIndex.emplace(state.Branches[i].ShardsPath, i);
        }
        for (const auto& branch : incoming.Branches) {
            auto [position, inserted] = branchIndex.emplace(branch.ShardsPath, state.Branches.size());
            if (inserted) {
                state.Branches.push_back(branch);
            } else if (state.Branches[position->second].WriteSeqNum != branch.WriteSeqNum) {
                return fail(TStringBuilder() << "different WSN for the same branch of writer " << writer);
            }
        }
    }
    WriteSeqNumStates = std::move(merged);
    return true;
}

// TLockInfo

TLockInfo::TLockInfo(TLockLocker * locker, ui64 lockId, ui32 lockNodeId)
    : Locker(locker)
    , LockId(lockId)
    , LockNodeId(lockNodeId)
    , Generation(locker->Generation())
    , Counter(locker->IncCounter())
    , CreationTime(TAppData::TimeProvider->Now())
{}

TLockInfo::TLockInfo(TLockLocker * locker, const ILocksDb::TLockRow& row)
    : Locker(locker)
    , LockId(row.LockId)
    , LockNodeId(row.LockNodeId)
    , Generation(row.Generation)
    , Counter(row.Counter)
    , CreationTime(TInstant::MicroSeconds(row.CreateTs))
    , Flags(ELockFlags(row.Flags))
    , VictimQuerySpanId(row.VictimQuerySpanId)
    , BreakerQuerySpanId_(row.BreakerQuerySpanId)
    , BreakerNodeId_(row.BreakerNodeId)
{
    for (const auto& state : row.WriteSeqNumStates) {
        if (state.WriteSeqNum) {
            WriteSeqNumStates[state.WriterIndex] = state;
        }
    }
    if (row.BreakVersion != TRowVersion::Max()) {
        BreakVersion.emplace(row.BreakVersion);
    } else if (Counter == Max<ui64>()) {
        BreakVersion.emplace(TRowVersion::Min());
    }
    if (IsPessimistic() && !IsBroken()) {
        ++Locker->PessimisticLocksCount_;
    }
    if (IsShardLock()) {
        for (const auto& tableId : row.ReadTables) {
            // Note: table could be missing after it's dropped
            if (auto* table = Locker->FindTablePtr(tableId)) {
                if (ReadTables.insert(tableId).second) {
                    table->AddShardLock(this);
                    UnpersistedRanges = true;
                }
            }
        }
    }
    // NOTE: we don't restore WriteTables, they must be persistent
}

TLockInfo::~TLockInfo() {
    if (!ConflictLocks.empty()) {
        for (auto& pr : ConflictLocks) {
            // Ensure there are no dangling pointers
            pr.first->ConflictLocks.erase(this);
        }
        ConflictLocks.clear();
    }
}

void TLockInfo::PersistAncestorLock(TAncestorLock lock, ILocksDb& db) {
    Y_ENSURE(IsPersistent());
    Y_ENSURE(!AncestorLocks.contains(lock.GetKey()), "Logical lock already exists");
    // Each ancestor has its own row keyed by (LockId, Owner, CreatedOn), followed
    // by its WSN rows. The parent's PersistentMask only controls Locks.Flags.
    db.PersistAddAncestorLock(LockId, lock);
    for (const auto& [writer, state] : lock.WriteSeqNumStates) {
        db.PersistAncestorLockWriteSeqNum(LockId, lock.GetKey(), writer,
            state.WriteSeqNum, state.SerializedResult, state.GcWriteSeqNum);
        for (const auto& branch : state.Branches) {
            db.PersistAncestorLockBranch(LockId, lock.GetKey(), writer, branch);
        }
    }
    AddAncestorLock(std::move(lock));
}

void TLockInfo::AddAncestorLock(TAncestorLock lock) {
    const auto key = lock.GetKey();
    Y_ENSURE(key.Owner && key.CreatedOn);
    const bool inserted = AncestorLocks.insert_or_assign(key, std::move(lock)).second;
    if (Locker && inserted) {
        ++Locker->AncestorCount;
    }
}

void TLockInfo::SetAncestorBranch(TLockKey key, ui64 writerIndex,
        const TWriteSeqNumBranch& branch, ILocksDb* db) {
    auto& state = AncestorLocks.at(key).WriteSeqNumStates[writerIndex];
    state.WriterIndex = writerIndex;
    state.WriteSeqNum = Max(state.WriteSeqNum, branch.WriteSeqNum);
    auto it = std::find_if(state.Branches.begin(), state.Branches.end(),
        [&](const auto& item) { return item.ShardsPath == branch.ShardsPath; });
    if (it == state.Branches.end()) {
        state.Branches.push_back(branch);
    } else {
        Y_ENSURE(it->WriteSeqNum < branch.WriteSeqNum);
        *it = branch;
    }
    if (db && IsPersistent()) {
        db->PersistAncestorLockWriteSeqNum(LockId, key, writerIndex,
            state.WriteSeqNum, state.SerializedResult, state.GcWriteSeqNum);
        db->PersistAncestorLockBranch(LockId, key, writerIndex, branch);
    }
}

void TLockInfo::SetAncestorBranchResult(TLockKey key, ui64 writerIndex, const TVector<ui64>& path,
        ui64 writeSeqNum, const TString& serializedResult, ILocksDb* db) {
    auto& state = AncestorLocks.at(key).WriteSeqNumStates.at(writerIndex);
    auto it = std::find_if(state.Branches.begin(), state.Branches.end(),
        [&](const auto& item) { return item.ShardsPath == path; });
    Y_ENSURE(it != state.Branches.end() && it->WriteSeqNum == writeSeqNum);
    it->SerializedResult = serializedResult;
    if (db && IsPersistent()) {
        db->PersistAncestorLockBranch(LockId, key, writerIndex, *it);
    }
}

void TLockInfo::MakeShardLock() {
    Flags |= ELockFlags::WholeShard;
    Points.clear();
    Ranges.clear();
}

bool TLockInfo::AddShardLock(const TPathId& pathId) {
    Y_ENSURE(IsShardLock());
    Y_DEBUG_ABORT_UNLESS(Locker->FindTablePtr(pathId));
    if (ReadTables.insert(pathId).second) {
        UnpersistedRanges = true;
        return true;
    }
    return false;
}

bool TLockInfo::AddPoint(const TPointKey& point) {
    if (ReadTables.insert(point.Table->GetTableId()).second) {
        UnpersistedRanges = true;
    }
    if (!IsShardLock()) {
        Points.emplace_back(point);
    }
    return !IsShardLock();
}

bool TLockInfo::AddRange(const TRangeKey& range) {
    if (ReadTables.insert(range.Table->GetTableId()).second) {
        UnpersistedRanges = true;
    }
    if (!IsShardLock()) {
        Ranges.emplace_back(range);
    }
    return !IsShardLock();
}

bool TLockInfo::AddWriteLock(const TPathId& pathId) {
    Y_DEBUG_ABORT_UNLESS(Locker->FindTablePtr(pathId));
    if (WriteTables.insert(pathId).second) {
        UnpersistedRanges = true;
        return true;
    }
    return false;
}

void TLockInfo::SetBroken(TRowVersion at) {
    if (IsPersistent()) {
        // Persistent locks always break completely
        at = TRowVersion::Min();
    }

    if (!IsBroken(at)) {
        YDB_LOG_TRACE_CTX(LockLoggerContext, "Lock marked broken",
            {"lockId", LockId},
            {"at", at});

        UntrackPessimisticLock();
        BreakVersion = at;
        Locker->ScheduleRemoveBrokenRanges(LockId, at);

        if (!at) {
            // This lock is now broken in all versions, clear as soon as possible
            Counter = Max<ui64>();
            Points.clear();
            Ranges.clear();
            Locker->ScheduleBrokenLock(this);
        }

        OnBrokenEvent.NotifyAll();
    }
}

void TLockInfo::OnRemoved() {
    if (!IsBroken()) {
        UntrackPessimisticLock();
        BreakVersion = TRowVersion::Min();
        Counter = Max<ui64>();
        Points.clear();
        Ranges.clear();
        OnBrokenEvent.NotifyAll();
    }

    OnRemovedEvent.NotifyAll();
}

void TLockInfo::PersistLock(ILocksDb* db) {
    Y_ENSURE(!IsPersistent());
    Y_ENSURE(!IsTrackingOnly());
    Y_ENSURE(db, "Cannot persist lock without a db");
    db->PersistAddLock(LockId, LockNodeId, Generation, Counter, CreationTime.MicroSeconds(), ui64(Flags & ELockFlags::PersistentMask));
    Flags |= ELockFlags::Persistent;
    // A newly activated tracker now follows the persistent logical lock's life.
    Locker->ExpireQueue.Remove(this);

    PersistRanges(db);
    PersistConflicts(db);
}

void TLockInfo::PersistBrokenLock(ILocksDb* db) {
    Y_ENSURE(!IsRemoved());
    Y_ENSURE(IsPersistent());
    Y_ENSURE(db, "Cannot persist lock without a db");
    db->PersistLockCounter(LockId, Max<ui64>());

    db->OnPersistent([lock = TLockInfo::TPtr(this)]() {
        // Remove conflicts with non-persistent locks (broken lock cannot have conflicts)
        for (auto it = lock->ConflictLocks.begin(); it != lock->ConflictLocks.end();) {
            TLockInfo* otherLock = it->first;
            if (!otherLock->IsPersistent()) {
                otherLock->ConflictLocks.erase(lock.Get());
                lock->ConflictLocks.erase(it++);
            } else {
                ++it;
            }
        }
    });
}

void TLockInfo::PersistRemoveLock(ILocksDb* db) {
    Y_ENSURE(!IsRemoved());
    Y_ENSURE(IsPersistent());
    Y_ENSURE(db, "Cannot persist lock without a db");

    // Remove persistent volatile dependencies
    for (ui64 txId : VolatileDependencies) {
        db->PersistRemoveVolatileDependency(LockId, txId);
    }
    VolatileDependencies.clear();

    // Remove persistent conflicts
    for (auto it = ConflictLocks.begin(); it != ConflictLocks.end(); ++it) {
        TLockInfo* otherLock = it->first;
        if (otherLock->IsPersistent() && !otherLock->IsRemoved()) {
            if (!!(it->second.Flags & ELockConflictFlags::BreakThemOnOurCommit)) {
                db->PersistRemoveConflict(LockId, otherLock->LockId);
            }
            if (!!(it->second.Flags & ELockConflictFlags::BreakUsOnTheirCommit)) {
                db->PersistRemoveConflict(otherLock->LockId, LockId);
            }
        }
    }

    // Remove persistent ranges
    for (auto& range : PersistentRanges) {
        db->PersistRemoveRange(LockId, range.Id);
    }
    PersistentRanges.clear();

    // Remove write seq nums
    for (const auto& pr : WriteSeqNumStates) {
        db->PersistRemoveLockWriteSeqNum(LockId, pr.first);
    }
    WriteSeqNumStates.clear();

    // Release the parent immediately. Its persisted children can exceed the
    // redo budget and remain reserved until their background deletes commit.
    if (!AncestorLocks.empty()) {
        db->ScheduleAncestorGc({LockId, std::nullopt});
    }
    if (Locker) {
        YDB_LOG_ENSURE(Locker->AncestorCount >= AncestorLocks.size());
        Locker->AncestorCount -= AncestorLocks.size();
    }
    AncestorLocks.clear();

    // Remove the lock itself
    db->PersistRemoveLock(LockId);
    Flags |= ELockFlags::Removed;

    db->OnPersistent([lock = TLockInfo::TPtr(this)]() {
        for (auto& pr : lock->ConflictLocks) {
            TLockInfo* otherLock = pr.first;
            otherLock->ConflictLocks.erase(lock.Get());
        }
        lock->ConflictLocks.clear();
    });
}

bool TLockInfo::PersistRanges(ILocksDb* db) {
    Y_ENSURE(IsPersistent());
    bool changed = false;
    if (UnpersistedRanges) {
        for (const TPathId& pathId : ReadTables) {
            changed |= PersistAddRange(pathId, ELockRangeFlags::Read, db);
        }
        for (const TPathId& pathId : WriteTables) {
            changed |= PersistAddRange(pathId, ELockRangeFlags::Write, db);
        }
        UnpersistedRanges = false;
    }
    return changed;
}

bool TLockInfo::PersistAddRange(const TPathId& tableId, ELockRangeFlags flags, ILocksDb* db) {
    Y_ENSURE(IsPersistent());
    Y_ENSURE(db, "Cannot persist ranges without a db");
    // We usually have a single range with flags, so linear search is ok
    ui64 maxId = 0;
    for (auto& range : PersistentRanges) {
        if (range.TableId == tableId) {
            auto prevFlags = range.Flags;
            range.Flags |= flags;
            if (range.Flags != prevFlags) {
                db->PersistRangeFlags(LockId, range.Id, ui64(range.Flags));
                return true;
            }
            return false;
        }
        maxId = Max(maxId, range.Id);
    }
    auto& range = PersistentRanges.emplace_back();
    range.Id = maxId + 1;
    range.TableId = tableId;
    range.Flags = flags;
    db->PersistAddRange(LockId, range.Id, range.TableId, ui64(range.Flags));
    return true;
}

bool TLockInfo::AddConflict(TLockInfo* otherLock, ILocksDb* db, ui64 breakerQuerySpanId) {
    Y_ENSURE(!IsRemoved());
    Y_ENSURE(!otherLock->IsRemoved());

    Y_ENSURE(this != otherLock, "Lock cannot conflict with itself");
    Y_ENSURE(LockId != otherLock->LockId, "Unexpected conflict between a pair of locks with the same id");
    bool changed = false;

    auto& conflictInfo = ConflictLocks[otherLock];
    if (!(conflictInfo.Flags & ELockConflictFlags::BreakThemOnOurCommit)) {
        conflictInfo.Flags |= ELockConflictFlags::BreakThemOnOurCommit;
        // Store the BreakerQuerySpanId if provided (only set once, when the conflict is first added)
        if (breakerQuerySpanId != 0 && conflictInfo.BreakerQuerySpanId == 0) {
            conflictInfo.BreakerQuerySpanId = breakerQuerySpanId;
        }
        auto& otherConflictInfo = otherLock->ConflictLocks[this];
        otherConflictInfo.Flags |= ELockConflictFlags::BreakUsOnTheirCommit;
        if (IsPersistent() && otherLock->IsPersistent()) {
            // Any conflict between persistent locks is also persistent
            Y_ENSURE(db, "Cannot persist conflicts without a db");
            db->PersistAddConflict(LockId, otherLock->LockId);
            changed = true;
        }
    }

    return changed;
}

bool TLockInfo::AddVolatileDependency(ui64 txId, ILocksDb* db) {
    Y_ENSURE(!IsRemoved());

    Y_ENSURE(LockId != txId, "Unexpected volatile dependency between a lock and itself");
    bool changed = false;

    if (VolatileDependencies.insert(txId).second && IsPersistent()) {
        Y_ENSURE(db, "Cannot persist dependencies without a db");
        db->PersistAddVolatileDependency(LockId, txId);
        changed = true;
    }
    return changed;
}

bool TLockInfo::PersistConflicts(ILocksDb* db) {
    Y_ENSURE(!IsRemoved());
    Y_ENSURE(IsPersistent());
    Y_ENSURE(db, "Cannot persist conflicts without a db");
    bool changed = false;
    for (auto& pr : ConflictLocks) {
        TLockInfo* otherLock = pr.first;
        if (!otherLock->IsPersistent()) {
            // We don't persist non-persistent conflicts
            continue;
        }
        if (!!(pr.second.Flags & ELockConflictFlags::BreakThemOnOurCommit)) {
            db->PersistAddConflict(LockId, otherLock->LockId);
            changed = true;
        }
        if (!!(pr.second.Flags & ELockConflictFlags::BreakUsOnTheirCommit)) {
            db->PersistAddConflict(otherLock->LockId, LockId);
            changed = true;
        }
    }
    for (ui64 txId : VolatileDependencies) {
        db->PersistAddVolatileDependency(LockId, txId);
        changed = true;
    }
    return changed;
}

void TLockInfo::CleanupConflicts() {
    if (IsPersistent()) {
        // We keep all conflicts in memory until broken/removed state is persistent
    } else {
        for (auto& pr : ConflictLocks) {
            TLockInfo* otherLock = pr.first;
            otherLock->ConflictLocks.erase(this);
        }
        ConflictLocks.clear();
        VolatileDependencies.clear();
    }
}

bool TLockInfo::RestoreInMemoryState(const ILocksDb::TLockRow& lockRow) {
    if (IsTrackingOnly()) {
        // The migrated tracker has no logical state to merge from another row.
        return false;
    }
    SetBreakerInfo(lockRow.BreakerQuerySpanId, lockRow.BreakerNodeId);

    auto flags = ELockFlags(lockRow.Flags);
    if (!!(flags & ELockFlags::Persistent)) {
        Y_ENSURE(IsPersistent());

        if (Generation != lockRow.Generation || Counter != lockRow.Counter || lockRow.BreakVersion != TRowVersion::Max()) {
            // Ignore locks which have been broken, removed or recreated
            // We will use the coarse lock restored from storage
            return false;
        }

        if (IsShardLock() && !(flags & ELockFlags::WholeShard)) {
            // Lock was not a shard lock in the previous generation
            // Note: shard lock is not a persistent state
            Locker->UndoShardLock(this);
            Flags &= ~ELockFlags::WholeShard;

            // Try to restore accurate in-memory ranges from the previous generation
            for (auto& rangeRow : lockRow.Ranges) {
                if (!RestoreInMemoryRange(rangeRow)) {
                    // Lock reverts to shard lock on errors
                    break;
                }
            }
        }
    } else {
        Y_ENSURE(!IsPersistent());

        for (auto& rangeRow : lockRow.Ranges) {
            RestoreInMemoryRange(rangeRow);
        }
    }

    for (const auto& incoming : lockRow.WriteSeqNumStates) {
        if (incoming.SerializedResult.empty() || incoming.WriteSeqNum == 0) {
            continue;
        }
        auto it = WriteSeqNumStates.find(incoming.WriterIndex);
        if (it != WriteSeqNumStates.end() && it->second.WriteSeqNum == incoming.WriteSeqNum) {
            SetWriteSeqNumResult(incoming.WriterIndex, incoming.SerializedResult);
        }
    }

    return true;
}

bool TLockInfo::RestoreInMemoryRange(const ILocksDb::TLockRange& rangeRow) {
    auto flags = ELockRangeFlags(rangeRow.Flags);
    if (!!(flags & ELockRangeFlags::Read)) {
        if (IsPersistent() && !ReadTables.contains(rangeRow.TableId)) {
            // We don't restore read ranges which failed to persist
            if (!IsShardLock()) {
                Locker->MakeShardLock(this);
            }
            return false;
        }
        if (auto* table = Locker->FindTablePtr(rangeRow.TableId)) {
            if (IsShardLock()) {
                if (AddShardLock(rangeRow.TableId)) {
                    table->AddShardLock(this);
                }
            } else if (!!(flags & ELockRangeFlags::SerializedPointKey)) {
                TPointKey point;
                point.Table = table;
                if (!point.ParseSerializedLockRange(rangeRow)) {
                    Locker->MakeShardLock(this);
                    return false;
                }
                Locker->AddPointLock(this, point);
            } else if (!!(flags & ELockRangeFlags::SerializedRangeKey)) {
                TRangeKey range;
                range.Table = table;
                if (!range.ParseSerializedLockRange(rangeRow)) {
                    Locker->MakeShardLock(this);
                    return false;
                }
                Locker->AddRangeLock(this, range);
            }
        }
    }
    return true;
}

void TLockInfo::RestorePersistentRange(const ILocksDb::TLockRange& rangeRow) {
    auto& range = PersistentRanges.emplace_back();
    range.Id = rangeRow.RangeId;
    range.TableId = rangeRow.TableId;
    range.Flags = ELockRangeFlags(rangeRow.Flags);

    if (!!(range.Flags & ELockRangeFlags::Read)) {
        // Note: table could be missing after it's dropped
        if (auto* table = Locker->FindTablePtr(range.TableId)) {
            if (ReadTables.insert(range.TableId).second) {
                Flags |= ELockFlags::WholeShard;
                table->AddShardLock(this);
            }
        }
    }
    if (!!(range.Flags & ELockRangeFlags::Write)) {
        // Note: table could be missing after it's dropped
        if (auto* table = Locker->FindTablePtr(range.TableId)) {
            if (WriteTables.insert(range.TableId).second) {
                table->AddWriteLock(this);
            }
        }
    }
}

void TLockInfo::RestoreInMemoryConflict(TLockInfo* otherLock) {
    this->ConflictLocks[otherLock].Flags |= ELockConflictFlags::BreakThemOnOurCommit;
    otherLock->ConflictLocks[this].Flags |= ELockConflictFlags::BreakUsOnTheirCommit;
}

void TLockInfo::RestorePersistentConflict(TLockInfo* otherLock) {
    Y_ENSURE(IsPersistent() && otherLock->IsPersistent());
    RestoreInMemoryConflict(otherLock);
}

void TLockInfo::RestoreInMemoryVolatileDependency(ui64 txId) {
    VolatileDependencies.insert(txId);
}

void TLockInfo::RestorePersistentVolatileDependency(ui64 txId) {
    Y_ENSURE(IsPersistent());
    RestoreInMemoryVolatileDependency(txId);
}

void TLockInfo::SetFrozen(ILocksDb* db) {
    Y_ENSURE(IsPersistent());
    Flags |= ELockFlags::Frozen;
    if (db) {
        db->PersistLockFlags(LockId, ui64(Flags & ELockFlags::PersistentMask));
        AddWaitPersistentCallback(db);
    }
}

void TLockInfo::SetPessimistic() {
    if (IsPessimistic()) {
        return;
    }
    Y_ENSURE(!IsBroken());
    // We expect EvLockRows before the first flush so PersistLock saves the flag.
    Flags |= ELockFlags::Pessimistic;
    ++Locker->PessimisticLocksCount_;
}

void TLockInfo::UntrackPessimisticLock() {
    if (IsPessimistic() && !IsBroken()) {
        Y_ENSURE(Locker->PessimisticLocksCount_);
        --Locker->PessimisticLocksCount_;
    }
}

void TLockInfo::SetTrackingOnly(bool value) {
    if (IsTrackingOnly() == value) {
        return;
    }
    if (value) {
        Y_ENSURE(!IsPersistent());
        Y_ENSURE(LockNodeId);
        Y_ENSURE(AncestorLocks.empty() && WriteSeqNumStates.empty());
        Y_ENSURE(ReadTables.empty() && WriteTables.empty() && !IsFrozen());
        Y_ENSURE(ConflictLocks.empty() && VolatileDependencies.empty());
        Flags |= ELockFlags::TrackingOnly;
        ++Locker->TrackingOnlyLocksCount_;
        Locker->ExpireQueue.PushBack(this);
    } else {
        Flags &= ~ELockFlags::TrackingOnly;
        --Locker->TrackingOnlyLocksCount_;
    }
}

bool TLockInfo::SetWriteSeqNum(ui64 writerIndex, ui64 writeSeqNum, ILocksDb* db) {
    auto& state = WriteSeqNumStates[writerIndex];
    state.WriterIndex = writerIndex;
    state.WriteSeqNum = writeSeqNum;
    state.SerializedResult.clear();
    if (db && IsPersistent()) {
        db->PersistLockWriteSeqNum(LockId, writerIndex, writeSeqNum, {}, state.GcWriteSeqNum);
        return true;
    }
    return false;
}

bool TLockInfo::SetWriteSeqNumWithGc(ui64 writerIndex, std::optional<ui64> freshWriteSeqNum, ui64 bound, ILocksDb& db) {
    if (freshWriteSeqNum) {
        // Persist the fresh WSN and the bound in a single row update below.
        SetWriteSeqNum(writerIndex, *freshWriteSeqNum, nullptr);
    }
    auto& current = WriteSeqNumStates.at(writerIndex);
    YDB_LOG_ENSURE(IsPersistent() && bound && bound <= current.WriteSeqNum);
    if (current.GcWriteSeqNum) {
        YDB_LOG_ENSURE(bound >= *current.GcWriteSeqNum);
        if (!freshWriteSeqNum && bound == *current.GcWriteSeqNum) {
            return false;
        }
    } else {
        // The first bound closes every ancestor path on this shard. Later advances
        // only move the current bound. Keep ancestor maxima for lock validation.
        for (auto& [key, ancestor] : AncestorLocks) {
            if (auto* state = ancestor.WriteSeqNumStates.FindPtr(writerIndex); state && !state->Branches.empty()) {
                // Persisting the bound makes all these rows unreachable. Reclaim them
                // in separate transactions so the write's redo is independent of their size.
                db.ScheduleAncestorGc({LockId, std::tuple{key.Owner, key.CreatedOn, writerIndex}});
                TVector<TWriteSeqNumBranch>().swap(state->Branches);
            }
        }
    }
    // The current chain stores only its latest WSN and result.
    current.GcWriteSeqNum = bound;
    db.PersistLockWriteSeqNum(LockId, writerIndex, current.WriteSeqNum, current.SerializedResult, bound);
    return true;
}

void TLockInfo::SetWriteSeqNumResult(ui64 writerIndex, TString serializedResult, ILocksDb* db) {
    auto it = WriteSeqNumStates.find(writerIndex);
    Y_ENSURE(it != WriteSeqNumStates.end() && it->second.WriteSeqNum,
        "Result of an uncommitted write imply its position in the chain");
    it->second.SerializedResult = std::move(serializedResult);
    if (db && IsPersistent()) {
        db->PersistLockWriteSeqNum(LockId, writerIndex, it->second.WriteSeqNum, it->second.SerializedResult, it->second.GcWriteSeqNum);
    }
}

void TLockInfo::AddWaitPersistentCallback(ILocksDb* db) {
    ++WaitPersistentCounter;
    auto done = [lock = TLockInfo::TPtr(this)]() {
        --lock->WaitPersistentCounter;
    };
    db->OnPersistent(done);
    db->OnRollback(std::move(done));
}

void TLockInfo::AddWaitPersistentCallback(ILocksDb* db, TVector<TLockInfo::TPtr>&& locks) {
    for (auto& lock : locks) {
        ++lock->WaitPersistentCounter;
    }
    auto done = [locks = std::move(locks)]() {
        for (auto& lock : locks) {
            --lock->WaitPersistentCounter;
        }
    };
    db->OnPersistent(done);
    db->OnRollback(std::move(done));
}

// TTableLocks

TTableLocks::~TTableLocks() {
}

TTableLocks::TRuntimeLockHolderList::~TRuntimeLockHolderList() {
    while (!Empty()) {
        // We must detach all lock holders and make them invalid
        TRuntimeLockHolder* holder = PopFront();
        holder->Self = nullptr;
    }
    LockTails.clear();
}

void TTableLocks::AddShardLock(TLockInfo* lock) {
    ShardLocks.insert(lock);
}

void TTableLocks::AddPointLock(const TPointKey& point, TLockInfo* lock) {
    Y_ENSURE(lock->MayHavePointsAndRanges());
    Y_ENSURE(point.Table == this);
    TRangeTreapTraits::TOwnedRange added(
            point.Key,
            true,
            point.Key,
            true);
    Ranges.AddRange(std::move(added), lock);
}

void TTableLocks::AddRangeLock(const TRangeKey& range, TLockInfo* lock) {
    Y_ENSURE(lock->MayHavePointsAndRanges());
    Y_ENSURE(range.Table == this);
    // FIXME: we have to force empty From/To to be inclusive due to outdated
    // scripts/tests assuming missing columns are +inf, and that expect
    // non-inclusive +inf to include everything. This clashes with the new
    // notion of missing border columns meaning "any", thus non-inclusive
    // empty key would not include anything. Thankfully when there's at least
    // one column present engines tend to use inclusive for partial keys.
    TRangeTreapTraits::TOwnedRange added(
            range.From,
            range.InclusiveFrom || !range.From,
            range.To,
            range.InclusiveTo || !range.To);
    Ranges.AddRange(std::move(added), lock);
}

void TTableLocks::AddWriteLock(TLockInfo* lock) {
    WriteLocks.insert(lock);
}

void TTableLocks::RemoveReadLock(TLockInfo* lock) {
    if (lock->IsShardLock()) {
        RemoveShardLock(lock);
    } else {
        RemoveRangeLock(lock);
    }
}

void TTableLocks::RemoveShardLock(TLockInfo* lock) {
    ShardLocks.erase(lock);
}

void TTableLocks::RemoveRangeLock(TLockInfo* lock) {
    Ranges.RemoveRanges(lock);
}

void TTableLocks::RemoveWriteLock(TLockInfo* lock) {
    WriteLocks.erase(lock);
}

TTableLocks::TRuntimeLockHolder TTableLocks::AddRuntimeLock(TConstArrayRef<TCell> key, TLockInfo::TPtr lock) {
    auto it = RuntimeLocks.find(key);
    if (it == RuntimeLocks.end()) {
        auto res = RuntimeLocks.emplace(
            std::piecewise_construct,
            std::forward_as_tuple(TOwnedCellVec(key)),
            std::forward_as_tuple());
        Y_ENSURE(res.second);
        it = res.first;
    }
    TRuntimeLockHolder holder(this, it, std::move(lock));
    auto& tail = it->second.LockTails[holder.Lock];
    if (!tail) {
        it->second.PushBack(&holder);
    } else {
        // Note: we don't need to activate the next lock holder because the lock doesn't change
        holder.LinkAfter(tail);
    }
    tail = &holder;
    return holder;
}

void TTableLocks::MovedRuntimeLock(TRuntimeLocks::iterator key, TRuntimeLockHolder* holder, TRuntimeLockHolder* was) {
    Y_ENSURE(key->second);
    auto& tail = key->second.LockTails[holder->Lock];
    Y_ENSURE(tail, "Unexpected move of an unregistered lock holder");
    if (tail == was) {
        tail = holder;
    }
}

void TTableLocks::RemoveRuntimeLock(TRuntimeLocks::iterator key, TRuntimeLockHolder* holder) {
    Y_ENSURE(key->second);
    auto& tail = key->second.LockTails[holder->Lock];
    Y_ENSURE(tail, "Unexpected remove of an unregistered lock holder");
    TRuntimeLockHolder* prev = key->second.Front() != holder ? holder->Prev()->Node() : nullptr;
    TRuntimeLockHolder* next = key->second.Back() != holder ? holder->Next()->Node() : nullptr;
    bool predecessorChanged = !prev || prev->Lock != holder->Lock;
    if (tail == holder) {
        if (predecessorChanged) {
            key->second.LockTails.erase(holder->Lock);
        } else {
            tail = prev;
        }
    }
    holder->Unlink();
    if (next) {
        // Activate the next lock holder when predecessor lock changes
        if (predecessorChanged) {
            next->OnChangedEvent.NotifyAll();
        }
    } else if (!key->second) {
        // This key has no holders, remove
        RuntimeLocks.erase(key);
    }
}

// TLockLocker

namespace {

    static constexpr ui64 DefaultLockLimit() {
        // Valgrind and sanitizers are too slow
        // Some tests cannot exhaust default limit in under 5 minutes
        return NValgrind::PlainOrUnderValgrind(
                    NSan::PlainOrUnderSanitizer(
                        20000,
                        1000),
                    1000);
    }

    static constexpr ui64 DefaultLockRangesLimit() {
        return 50000;
    }

    static constexpr ui64 DefaultTotalRangesLimit() {
        return 1000000;
    }

    static std::atomic<ui64> g_LockLimit{ DefaultLockLimit() };
    static std::atomic<ui64> g_LockRangesLimit{ DefaultLockRangesLimit() };
    static std::atomic<ui64> g_TotalRangesLimit{ DefaultTotalRangesLimit() };

} // namespace

ui64 TLockLocker::LockLimit() {
    return g_LockLimit.load(std::memory_order_relaxed);
}

ui64 TLockLocker::LockRangesLimit() {
    return g_LockRangesLimit.load(std::memory_order_relaxed);
}

ui64 TLockLocker::TotalRangesLimit() {
    return g_TotalRangesLimit.load(std::memory_order_relaxed);
}

void TLockLocker::SetLockLimit(ui64 newLimit) {
    g_LockLimit.store(newLimit, std::memory_order_relaxed);
}

void TLockLocker::SetLockRangesLimit(ui64 newLimit) {
    g_LockRangesLimit.store(newLimit, std::memory_order_relaxed);
}

void TLockLocker::SetTotalRangesLimit(ui64 newLimit) {
    g_TotalRangesLimit.store(newLimit, std::memory_order_relaxed);
}

void TLockLocker::AddPointLock(TLockInfo* lock, const TPointKey& key) {
    if (lock->AddPoint(key)) {
        key.Table->AddPointLock(key, lock);
        LocksWithRanges.PushBack(lock);
    } else {
        key.Table->AddShardLock(lock);
    }
}

void TLockLocker::AddRangeLock(TLockInfo* lock, const TRangeKey& key) {
    if (lock->AddRange(key)) {
        key.Table->AddRangeLock(key, lock);
        LocksWithRanges.PushBack(lock);
    } else {
        key.Table->AddShardLock(lock);
    }
}

void TLockLocker::MakeShardLock(TLockInfo* lock) {
    if (!lock->IsShardLock()) {
        for (const TPathId& tableId : lock->GetReadTables()) {
            Tables.at(tableId)->RemoveRangeLock(lock);
        }
        lock->MakeShardLock();
        LocksWithRanges.Remove(lock);
        for (const TPathId& tableId : lock->GetReadTables()) {
            Tables.at(tableId)->AddShardLock(lock);
        }
    }
}

void TLockLocker::UndoShardLock(TLockInfo* lock) {
    Y_ENSURE(lock->IsShardLock());
    for (const TPathId& tableId : lock->GetReadTables()) {
        Tables.at(tableId)->RemoveShardLock(lock);
    }
}

void TLockLocker::AddShardLock(const TLockInfo::TPtr& lock, TIntrusiveList<TTableLocks, TTableLocksReadListTag>& readTables) {
    MakeShardLock(lock.Get());
    for (auto& table : readTables) {
        const TPathId& tableId = table.GetTableId();
        Y_ENSURE(Tables.at(tableId).Get() == &table);
        if (lock->AddShardLock(tableId)) {
            table.AddShardLock(lock.Get());
        }
    }
}

void TLockLocker::AddWriteLock(const TLockInfo::TPtr& lock, TIntrusiveList<TTableLocks, TTableLocksWriteListTag>& writeTables) {
    for (auto& table : writeTables) {
        const TPathId& tableId = table.GetTableId();
        Y_ENSURE(Tables.at(tableId).Get() == &table);
        if (lock->AddWriteLock(tableId)) {
            table.AddWriteLock(lock.Get());
        }
    }
}

TLockInfo::TPtr TLockLocker::GetLock(ui64 lockTxId) const {
    auto it = Locks.find(lockTxId);
    if (it != Locks.end()) {
        return it->second;
    }
    return nullptr;
}

TLockInfo::TPtr TLockLocker::GetLock(ui64 lockTxId, const TRowVersion& at) const {
    auto lock = GetLock(lockTxId);
    if (lock && !lock->IsBroken(at)) {
        return lock;
    }
    return nullptr;
}

void TLockLocker::BreakLocks(TIntrusiveList<TLockInfo, TLockInfoBreakListTag>& locks, const TRowVersion& at) {
    for (auto& lock : locks) {
        lock.SetBroken(at);
    }

    RemoveBrokenRanges();
}

void TLockLocker::RemoveBrokenRanges() {
    for (ui64 lockId : CleanupPending) {
        auto it = Locks.find(lockId);
        if (it != Locks.end()) {
            const TLockInfo::TPtr& lock = it->second;

            for (const TPathId& tableId : lock->GetReadTables()) {
                Tables.at(tableId)->RemoveReadLock(lock.Get());
            }
            for (const TPathId& tableId : lock->GetWriteTables()) {
                Tables.at(tableId)->RemoveWriteLock(lock.Get());
            }
            lock->CleanupConflicts();
        }
    }
    CleanupPending.clear();

    if (CleanupCandidates.empty())
        return;

    auto till = Self->LastCompleteTxVersion();
    while (!CleanupCandidates.empty() && CleanupCandidates.top().Version <= till) {
        ui64 lockId = CleanupCandidates.top().LockId;
        CleanupCandidates.pop();

        auto it = Locks.find(lockId);
        if (it != Locks.end()) {
            const TLockInfo::TPtr& lock = it->second;

            if (lock->Counter == Max<ui64>()) {
                // Skip locks that have been cleaned up already
                continue;
            }

            lock->BreakVersion = TRowVersion::Min();
            lock->Counter = Max<ui64>();
            lock->Points.clear();
            lock->Ranges.clear();
            ScheduleBrokenLock(lock.Get());

            for (const TPathId& tableId : lock->GetReadTables()) {
                Tables.at(tableId)->RemoveReadLock(lock.Get());
            }
            for (const TPathId& tableId : lock->GetWriteTables()) {
                Tables.at(tableId)->RemoveWriteLock(lock.Get());
            }
            lock->CleanupConflicts();

            lock->OnBrokenEvent.NotifyAll();
        }
    }
}

TLockInfo::TPtr TLockLocker::GetOrAddLock(ui64 lockId, ui32 lockNodeId) {
    auto it = Locks.find(lockId);
    if (it != Locks.end()) {
        if (it->second->IsInList<TLockInfoRangesListTag>()) {
            LocksWithRanges.PushBack(it->second.Get());
        }
        if (it->second->IsInList<TLockInfoExpireListTag>()) {
            ExpireQueue.PushBack(it->second.Get());
        }
        if (lockNodeId && !it->second->LockNodeId) {
            // This should never happen, but better safe than sorry
            it->second->LockNodeId = lockNodeId;
            PendingSubscribeLocks.emplace_back(lockId, lockNodeId);
        }
        return it->second;
    }

    if (RemovedLocks.contains(lockId)) {
        return nullptr;
    }

    while (Locks.size() >= LockLimit()) {
        if (!BrokenLocks.Empty()) {
            // We remove broken locks first
            TLockInfo* lock = BrokenLocks.Front();
            RemoveOneLock(lock->GetLockId());
            continue;
        }
        if (!ExpireQueue.Empty()) {
            TLockInfo* lock = ExpireQueue.Front();
            if (TAppData::TimeProvider->Now() - lock->GetCreationTime() >= LockTimeLimit()) {
                RemoveOneLock(lock->GetLockId());
                continue;
            }
        }
        // We cannot add any more locks
        return nullptr;
    }

    TLockInfo::TPtr lock = MakeIntrusive<TLockInfo>(this, lockId, lockNodeId);
    Y_ENSURE(!lock->IsPersistent());
    Locks[lockId] = lock;
    if (lockNodeId) {
        PendingSubscribeLocks.emplace_back(lockId, lockNodeId);
    }
    ExpireQueue.PushBack(lock.Get());
    return lock;
}

TLockInfo::TPtr TLockLocker::AddLock(const ILocksDb::TLockRow& row) {
    Y_ENSURE(Locks.find(row.LockId) == Locks.end());

    TLockInfo::TPtr lock = MakeIntrusive<TLockInfo>(this, row);
    Y_ENSURE(lock->IsPersistent());
    Locks[row.LockId] = lock;
    if (row.LockNodeId) {
        PendingSubscribeLocks.emplace_back(row.LockId, row.LockNodeId);
    }
    return lock;
}

TLockInfo::TPtr TLockLocker::AddLockToPersist(ui64 lockId, ui32 lockNodeId) {
    Y_ENSURE(Locks.find(lockId) == Locks.end());

    TLockInfo::TPtr lock = MakeIntrusive<TLockInfo>(this, lockId, lockNodeId);
    Locks[lockId] = lock;
    if (lockNodeId) {
        PendingSubscribeLocks.emplace_back(lockId, lockNodeId);
    }
    return lock;
}

TLockInfo::TPtr TLockLocker::RestoreInMemoryLock(const ILocksDb::TLockRow& row) {
    auto flags = ELockFlags(row.Flags);
    if (!!(flags & ELockFlags::Persistent)) {
        // Persistent locks must be restored from storage
        // This includes coarse ranges, flags and break versions which could fail to persist
        auto it = Locks.find(row.LockId);
        if (it != Locks.end() && it->second->IsPersistent()) {
            if (!!(flags & ELockFlags::Removed)) {
                // Lock was removed in the previous generation, but that removal
                // has failed to commit. Since subsequent reads may not have
                // detected conflicts we need to repeat the removal.
                PendingRestoreRemoveQueue.PushBack(it->second.Get());
                return nullptr;
            }
            if (!it->second->BreakVersion && (row.BreakVersion != TRowVersion::Max() || row.Counter == Max<ui64>())) {
                // Lock was broken in the previous generation, but that break
                // has failed to commit. Since subsequent reads may not have
                // detected conflicts we need to repeat the break.
                it->second->SetBreakerInfo(row.BreakerQuerySpanId, row.BreakerNodeId);
                PendingRestoreBreakQueue.PushBack(it->second.Get());
                return nullptr;
            }
            // Accurate ranges are not persistent, this will attempt to restore them
            if (it->second->RestoreInMemoryState(row)) {
                return it->second;
            }
        }
    } else {
        // In-memory locks can only be migrated as new in-memory locks
        auto it = Locks.find(row.LockId);
        if (it == Locks.end()) {
            TLockInfo::TPtr lock = MakeIntrusive<TLockInfo>(this, row);
            Locks[row.LockId] = lock;
            if (lock->IsTrackingOnly()) {
                // Trackers survive tablet migration through this state transfer.
                // A cold start may lose them and reject the transaction.
                ++TrackingOnlyLocksCount_;
                ExpireQueue.PushBack(lock.Get());
            }
            if (row.LockNodeId) {
                PendingSubscribeLocks.emplace_back(row.LockId, row.LockNodeId);
            }
            // Restore in-memory ranges from the previous generation
            lock->RestoreInMemoryState(row);
            return lock;
        }
    }
    return nullptr;
}

void TLockLocker::RemoveOneLock(ui64 lockTxId, ILocksDb* db) {
    auto it = Locks.find(lockTxId);
    if (it != Locks.end()) {
        TLockInfo::TPtr txLock = it->second;

        TDuration lifetime = TAppData::TimeProvider->Now() - txLock->GetCreationTime();
        Self->IncCounter(COUNTER_LOCKS_LIFETIME, lifetime);
        Self->IncCounter(COUNTER_LOCKS_REMOVED);

        ExpireQueue.Remove(txLock.Get());
        if (txLock->InBrokenLocks) {
            BrokenLocks.Remove(txLock.Get());
            --BrokenLocksCount_;
        }

        for (const TPathId& tableId : txLock->GetReadTables()) {
            Tables.at(tableId)->RemoveReadLock(txLock.Get());
        }
        for (const TPathId& tableId : txLock->GetWriteTables()) {
            Tables.at(tableId)->RemoveWriteLock(txLock.Get());
        }
        LocksWithRanges.Remove(txLock.Get());
        txLock->CleanupConflicts();
        TrackingOnlyLocksCount_ -= txLock->IsTrackingOnly();
        Locks.erase(it);

        if (txLock->IsPersistent()) {
            Y_ENSURE(db, "Cannot remove persistent locks without a database");
            txLock->PersistRemoveLock(db);
            RemovedLocks[lockTxId] = txLock;
            db->OnPersistent([this, lockTxId, txLock]() {
                auto it = RemovedLocks.find(lockTxId);
                if (it != RemovedLocks.end() && it->second == txLock) {
                    RemovedLocks.erase(it);
                }
            });
        }

        txLock->OnRemoved();
    }
}

void TLockLocker::ForceBreakLock(ui64 lockId) {
    if (auto lock = GetLock(lockId, TRowVersion::Min())) {
        lock->SetBroken(TRowVersion::Min());
        RemoveBrokenRanges();
    }
}

void TLockLocker::RemoveLock(ui64 lockId, ILocksDb* db) {
    RemoveOneLock(lockId, db);
}

void TLockLocker::UpdateSchema(const TPathId& tableId, const TVector<NScheme::TTypeInfo>& keyColumnTypes) {
    TTableLocks::TPtr& table = Tables[tableId];
    if (!table)
        table.Reset(new TTableLocks(tableId));
    table->UpdateKeyColumnsTypes(keyColumnTypes);
}

void TLockLocker::RemoveSchema(const TPathId& tableId, ILocksDb* db) {
    // Make sure all persistent locks are removed from the database
    for (auto& pr : Locks) {
        if (pr.second->IsPersistent()) {
            pr.second->PersistRemoveLock(db);
        }
        pr.second->OnRemoved();
    }

    Tables.erase(tableId);
    Y_ENSURE(Tables.empty());
    Locks.clear();
    ShardLocks.clear();
    LocksWithRanges.Clear();
    ExpireQueue.Clear();
    BrokenLocks.Clear();
    BrokenPersistentLocks.Clear();
    BrokenLocksCount_ = 0;
    TrackingOnlyLocksCount_ = 0;
    CleanupPending.clear();
    CleanupCandidates.clear();
    PendingSubscribeLocks.clear();
}

bool TLockLocker::ForceShardLock(
    const TLockInfo::TPtr& lock,
    const TIntrusiveList<TTableLocks, TTableLocksReadListTag>& readTables,
    ui64 newRanges)
{
    if (lock->NumPoints() + lock->NumRanges() + newRanges > LockRangesLimit()) {
        // Lock has too many ranges, will never fit in
        return true;
    }

    for (auto& table : readTables) {
        while (table.RangeCount() + newRanges > TotalRangesLimit()) {
            if (LocksWithRanges.Empty()) {
                // Too many new ranges (e.g. TotalRangesLimit < LockRangesLimit)
                return true;
            }

            // Try to reduce the number of ranges until new ranges fit in
            TLockInfo* next = LocksWithRanges.PopFront();
            if (next == lock.Get()) {
                bool wasLast = LocksWithRanges.Empty();
                LocksWithRanges.PushBack(next);
                if (wasLast) {
                    return true;
                }
                // We want to handle the newest lock last
                continue;
            }

            // Reduce the number of ranges by making the oldest lock into a shard lock
            MakeShardLock(next);
            Self->IncCounter(COUNTER_LOCKS_WHOLE_SHARD);
        }
    }

    return false;
}

void TLockLocker::ScheduleBrokenLock(TLockInfo* lock) {
    auto it = Locks.find(lock->GetLockId());
    Y_ENSURE(it != Locks.end() && it->second.Get() == lock,
        "Sanity check: adding an unknown broken lock");
    if (lock->IsPersistent()) {
        BrokenPersistentLocks.PushBack(lock);
    } else if (!lock->InBrokenLocks) {
        BrokenLocks.PushBack(lock);
        ++BrokenLocksCount_;
        lock->InBrokenLocks = true;
    }
}

void TLockLocker::ScheduleRemoveBrokenRanges(ui64 lockId, const TRowVersion& at) {
    if (at) {
        CleanupCandidates.emplace(lockId, at);
    } else {
        CleanupPending.push_back(lockId);
    }

    Self->IncCounter(COUNTER_LOCKS_BROKEN);
}

void TLockLocker::RemoveSubscribedLock(ui64 lockId, ILocksDb* db) {
    auto it = Locks.find(lockId);
    if (it != Locks.end() && !it->second->IsFrozen()) {
        RemoveLock(lockId, db);
    }
}

void TLockLocker::SaveBrokenPersistentLocks(ILocksDb* db) {
    while (BrokenPersistentLocks) {
        TLockInfo* lock = BrokenPersistentLocks.PopFront();
        lock->PersistBrokenLock(db);
    }
}

// Prepare one operation without changing the physical lock or persistent state.
TLocksUpdate::TWriteSeqNumUpdate::TResult TLocksUpdate::TWriteSeqNumUpdate::StageOperation(
        const TLockInfo* lock, ui64 currentShard, TConstArrayRef<ui64> ancestors,
        ui64 writeSeqNum, const TPathId& table) {
    if (!writeSeqNum) {
        return {EStatus::BadRequest, "WriteSeqNum must be non-zero", {}};
    }
    THashSet<ui64> visited;
    for (ui64 shard : ancestors) {
        if (!shard || shard == currentShard || !visited.insert(shard).second) {
            return {EStatus::BadRequest, "Ancestors must contain distinct non-current shard ids", {}};
        }
    }
    // Within a request, even duplicate ancestor operations must precede current ones.
    if (!ancestors.empty() && SeenCurrent) {
        return {EStatus::BadRequest, "Ancestor operations must precede current operations", {}};
    }
    SeenCurrent |= ancestors.empty();
    if (lock && lock->IsBroken()) {
        return {EStatus::LocksBroken, "Physical lock is broken", {}};
    }
    if (lock) {
        if (auto other = lock->FindOtherWriter(WriterIndex)) {
            return {EStatus::BadRequest, TStringBuilder()
                << "Multiple writers per lock are not supported: lock already has writer "
                << *other << ", got " << WriterIndex, {}};
        }
        // Check committed bounds before classifying even a duplicate. A transferred
        // bound belongs to the former current lock (S, S) and only covers paths via S.
        const auto* current = lock->FindWriteSeqNumState(WriterIndex);
        if (current && current->GcWriteSeqNum && (!ancestors.empty() || writeSeqNum < *current->GcWriteSeqNum)) {
            return {EStatus::WrongShardState, "Write precedes the current shard's GC bound", {}};
        }
        for (ui64 shard : ancestors) {
            if (const auto* ancestor = lock->FindAncestorLock({shard, shard})) {
                const auto* state = ancestor->WriteSeqNumStates.FindPtr(WriterIndex);
                if (state && state->GcWriteSeqNum && (shard != ancestors.front() || writeSeqNum < *state->GcWriteSeqNum)) {
                    return {EStatus::WrongShardState, "Write precedes a transferred shard's GC bound", {}};
                }
            }
        }
    }

    // Include the receiver in the full path; a current operation has only this shard.
    TVector<ui64> path(ancestors.begin(), ancestors.end());
    path.push_back(currentShard);
    TSelectedLock selected;
    if (auto error = SelectLogicalLock(lock, path, writeSeqNum, selected)) {
        return *error;
    }
    return ClassifyWriteSeqNum(lock, selected, std::move(path), writeSeqNum, table);
}

// Resolve (Owner, CreatedOn), including locks staged earlier in this request.
std::optional<TLocksUpdate::TWriteSeqNumUpdate::TResult>
TLocksUpdate::TWriteSeqNumUpdate::SelectLogicalLock(
        const TLockInfo* lock, TConstArrayRef<ui64> path, ui64 writeSeqNum, TSelectedLock& selected) {
    const ui64 owner = path.front();
    selected.Key = {owner, path.back()};
    if (path.size() == 1) {
        // A current chain without history may only start at WSN=1.
        selected.Original = lock ? lock->FindWriteSeqNumState(WriterIndex) : nullptr;
        if (!selected.Original && !StagedStates.contains(selected.Key) && writeSeqNum != 1) {
            return TResult{EStatus::LocksBroken, "Current lock is missing for the writer chain", {}};
        }
    } else {
        const TAncestorLock* ancestor = nullptr;
        bool found = false;
        // The first existing candidate wins; a broken candidate must not be skipped.
        for (ui64 createdOn : path) {
            TLockKey candidate{owner, createdOn};
            ancestor = lock ? lock->FindAncestorLock(candidate) : nullptr;
            if (ancestor || NewLocks.contains(candidate)) {
                selected.Key = candidate;
                found = true;
                break;
            }
        }
        if (!found) {
            if (writeSeqNum != 1) {
                return TResult{EStatus::LocksBroken, "Ancestor lock is missing for the writer chain", {}};
            }
            // No ancestor copy exists: create the logical lock on the receiver.
            if (NewLocks.size() >= AvailableAncestors) {
                return TResult{EStatus::AncestorLimit, "Too many ancestor locks on the shard", {}};
            }
            NewLocks.insert(selected.Key);
        } else if (ancestor) {
            if (TSysLocks::TLock::IsError(ancestor->Counter)) {
                return TResult{EStatus::LocksBroken, "Selected ancestor lock is broken", {}};
            }
            for (const auto& [writer, state] : ancestor->WriteSeqNumStates) {
                if (writer != WriterIndex && state.WriteSeqNum) {
                    return TResult{EStatus::BadRequest, "Ancestor lock has another writer", {}};
                }
            }
            if (auto it = ancestor->WriteSeqNumStates.find(WriterIndex); it != ancestor->WriteSeqNumStates.end()) {
                selected.Original = &it->second;
            }
        }
    }
    return std::nullopt;
}

// Classify against state copies shared by all operations in the request.
TLocksUpdate::TWriteSeqNumUpdate::TResult TLocksUpdate::TWriteSeqNumUpdate::ClassifyWriteSeqNum(
        const TLockInfo* lock, const TSelectedLock& selected, TVector<ui64> path,
        ui64 writeSeqNum, const TPathId& table) {
    const auto key = selected.Key;
    const bool current = path.size() == 1;
    // Copy once so later operations observe earlier staged advances.
    auto [it, inserted] = StagedStates.try_emplace(key);
    if (inserted && selected.Original) {
        it->second = *selected.Original;
    }
    // Selected logical lock.
    auto& state = it->second;
    state.WriterIndex = WriterIndex;
    // Ancestor branch with the longest matching prefix that already covers the requested WSN.
    const TWriteSeqNumBranch* duplicate = nullptr;
    // Current WSN or maximum WSN among matching ancestor prefixes; fresh writes must use the next WSN.
    ui64 prefixMax = 0;
    if (current) {
        prefixMax = state.WriteSeqNum;
        if (writeSeqNum <= prefixMax) {
            // Known WriteSeqNum at current (not ancestor) shard => duplicate.
            EchoLocks[key].insert(table);
            return {EStatus::Duplicate, {}, state.SerializedResult};
        }
    } else {
        // Only path prefixes cover this fragment; sibling maxima do not.
        for (const auto& branch : state.Branches) {
            // For inside for looks slow, however we don't expect here a lot of branches or long shardspath.
            if (branch.ShardsPath.size() <= path.size()
                    && std::equal(branch.ShardsPath.begin(), branch.ShardsPath.end(), path.begin())) {
                prefixMax = Max(prefixMax, branch.WriteSeqNum);
                // Replay the result of the longest prefix that covers this WSN.
                if (writeSeqNum <= branch.WriteSeqNum
                        && (!duplicate || branch.ShardsPath.size() > duplicate->ShardsPath.size())) {
                    duplicate = &branch;
                }
            }
        }
        if (duplicate) {
            // A stored branch is a prefix of the operation's path and covers its WSN.
            EchoLocks[key].insert(table);
            return {EStatus::Duplicate, {}, duplicate->SerializedResult};
        }
        // Once current writes have started, only ancestor duplicates are allowed.
        if (lock && lock->GetWriteSeqNum(WriterIndex)) {
            return {EStatus::BadRequest, "Fresh ancestor writes are forbidden after current writes", {}};
        }
    }
    if (prefixMax == Max<ui64>() || writeSeqNum != prefixMax + 1) {
        return {EStatus::BadRequest, TStringBuilder()
            << "Uncommitted write must continue the writer chain at " << prefixMax + 1
            << ", got " << WriterIndex << ":" << writeSeqNum, {}};
    }

    // Advance the copy, preserving shorter prefixes for retries on sibling paths.
    state.WriteSeqNum = Max(state.WriteSeqNum, writeSeqNum);
    if (current) {
        state.SerializedResult.clear();
    } else {
        auto branch = std::find_if(state.Branches.begin(), state.Branches.end(),
            [&](const auto& item) { return item.ShardsPath == path; });
        if (branch == state.Branches.end()) {
            // SelectLogicalLock rules out other writers on this ancestor. This copy
            // includes earlier operations in the same EvWrite; retries consume no slot.
            if (state.Branches.size() >= TAncestorLock::MaxPaths) {
                return {EStatus::AncestorLimit, "Too many paths on an ancestor lock", {}};
            }
            state.Branches.push_back({path, writeSeqNum, {}});
        } else {
            branch->WriteSeqNum = writeSeqNum;
            branch->SerializedResult.clear();
        }
    }
    // Keep the final update for each exact path, including the current chain.
    auto update = std::find_if(Branches.begin(), Branches.end(),
        [&](const auto& item) { return item.Key == key && item.Branch.ShardsPath == path; });
    if (update == Branches.end()) {
        Branches.push_back({key, {std::move(path), writeSeqNum, {}}});
    } else {
        update->Branch.WriteSeqNum = writeSeqNum;
    }
    EchoLocks[key].insert(table);
    return {EStatus::Fresh, {}, {}};
}

// TLocksUpdate

TLocksUpdate::~TLocksUpdate() {
    auto cleanList = [](auto& list) {
        while (!list.Empty()) {
            list.PopFront();
        }
    };

    // We clean all lists to make sure items are not left linked together
    cleanList(ReadTables);
    cleanList(WriteTables);
    cleanList(AffectedTables);
    cleanList(BreakLocks);
    cleanList(BreakShardLocks);
    cleanList(BreakRangeLocks);
    cleanList(ReadConflictLocks);
    cleanList(WriteConflictLocks);
    cleanList(WriteConflictShardLocks);
    cleanList(EraseLocks);
}

// TSysLocks

void TSysLocks::ActivateLock(TLockInfo& lock, ILocksDb& db) {
    if (!lock.IsTrackingOnly()) {
        return;
    }
    // ApplyLocks needs the new logical state in this Execute (including lock
    // echo and WSN updates), so publishing only in OnCommit is too late. All
    // logical state is new for a tracker; undo it if localdb rolls back.
    db.OnRollback([this, lock = TLockInfo::TPtr(&lock), flags = lock.Flags] {
        for (const auto& tableId : lock->ReadTables) {
            Locker.Tables.at(tableId)->RemoveReadLock(lock.Get());
        }
        for (const auto& tableId : lock->WriteTables) {
            Locker.Tables.at(tableId)->RemoveWriteLock(lock.Get());
        }
        Locker.LocksWithRanges.Remove(lock.Get());
        for (const auto& [other, _] : lock->ConflictLocks) {
            other->ConflictLocks.erase(lock.Get());
        }
        lock->ReadTables.clear();
        lock->WriteTables.clear();
        lock->Points.clear();
        lock->Ranges.clear();
        lock->PersistentRanges.clear();
        lock->UnpersistedRanges = false;
        lock->ConflictLocks.clear();
        lock->VolatileDependencies.clear();
        lock->WriteSeqNumStates.clear();
        Locker.AncestorCount -= lock->AncestorLocks.size();
        lock->AncestorLocks.clear();
        lock->Flags = flags & ~ELockFlags::TrackingOnly;
        lock->SetTrackingOnly(true);
    });
    lock.SetTrackingOnly(false);
}

std::pair<TVector<TSysLocks::TLock>, TVector<ui64>> TSysLocks::ApplyLocks() {
    Y_ENSURE(Update);

    TMicrosecTimerCounter measureApplyLocks(*Self, COUNTER_APPLY_LOCKS_USEC);

    // Note: we don't use CheckVersion here, because ApplyLocks is all about
    //       setting locks, not validating them. If the lock is broken in any
    //       version, then extending it is pointless: validation would be at
    //       some point in the future, where it is broken already.
    TRowVersion breakVersion = Update->BreakVersion;

    // TODO: move this somewhere earlier, like the start of a new update guard
    Locker.RemoveBrokenRanges();

    Update->FlattenBreakLocks();

    TVector<ui64> brokenLocks;
    brokenLocks.reserve(Update->BreakLocks.Size());
    if (Update->BreakLocks) {
        Locker.BreakLocks(Update->BreakLocks, breakVersion);
        ui64 breakerSpanId = Update->GetEffectiveBreakerQuerySpanId();
        ui32 breakerNodeId = breakerSpanId != 0 ? Update->LockNodeId : 0;
        for (auto& lock : Update->BreakLocks) {
            if (breakerSpanId) {
                lock.SetBreakerInfo(breakerSpanId, breakerNodeId);
            }
            brokenLocks.push_back(lock.GetLockId());
        }
    }

    Locker.SaveBrokenPersistentLocks(Db);

    // Merge shard lock conflicts into write conflicts, we do this once as an optimization
    for (auto& table : Update->WriteConflictShardLocks) {
        for (auto* lock : table.ShardLocks) {
            if (lock->GetLockId() != Update->LockTxId) {
                Update->WriteConflictLocks.PushBack(lock);
            }
        }
    }

    size_t erases = 0;
    while (Update->EraseLocks) {
        Y_ENSURE(!Update->HasLocks(), "Can't erase and set locks in one Tx");
        auto* lock = Update->EraseLocks.PopFront();
        Locker.RemoveLock(lock->GetLockId(), Db);
        ++erases;
    }

    if (erases > 0) {
        Self->IncCounter(COUNTER_LOCKS_ERASED, erases);
    }

    if (!Update->HasLocks()) {
        // Adding read/write conflicts implies locking
        Y_ENSURE(!Update->ReadConflictLocks);
        Y_ENSURE(!Update->WriteConflictLocks);
        if (!Update->HasSeqNumUpdates()) {
            return {TVector<TLock>(), brokenLocks};
        }
        // Seq num is still consumed when no ranges were taken (e.g. INCREMENT of a missing row).
    }

    TLockInfo::TPtr lock;
    ui64 counter = TLock::ErrorNotSet;

    if (Update->BreakOwn) {
        counter = TLock::ErrorAlreadyBroken;
        Locker.ForceBreakLock(Update->LockTxId);
        Locker.SaveBrokenPersistentLocks(Db);
    } else {
        if (Update->Lock) {
            lock = std::move(Update->Lock);
        } else if (Locker.FindLockPtr(Update->LockTxId) || !Db || !Db->HasPendingAncestorGc(Update->LockTxId)) {
            // Some callers acquire optimistic locks directly in ApplyLocks.
            // They must also leave ids with pending ancestor deletes reserved.
            lock = Locker.GetOrAddLock(Update->LockTxId, Update->LockNodeId);
        }
        if (lock && Update->QuerySpanId != 0 && lock->GetVictimQuerySpanId() == 0) {
            lock->SetVictimQuerySpanId(Update->QuerySpanId);
        }
        if (!lock) {
            counter = TLock::ErrorTooMuch;
        } else if (lock->IsBroken()) {
            counter = TLock::ErrorBroken;
        } else {
            // Validation and row reads have finished; promote together with the
            // first real lock/WSN update, never while merely checking a request.
            if (lock->IsTrackingOnly()) {
                Y_ENSURE(Db);
                ActivateLock(*lock, *Db);
            }
            bool shardLock = (
                lock->IsShardLock() ||
                Locker.ForceShardLock(
                    lock,
                    Update->ReadTables,
                    Update->PointLocks.size() + Update->RangeLocks.size()));
            if (shardLock) {
                Locker.AddShardLock(lock, Update->ReadTables);
                Self->IncCounter(COUNTER_LOCKS_WHOLE_SHARD);
            } else {
                for (const auto& key : Update->PointLocks) {
                    Locker.AddPointLock(lock.Get(), key);
                }
                for (const auto& key : Update->RangeLocks) {
                    Locker.AddRangeLock(lock.Get(), key);
                }
            }
            if (Update->WriteTables) {
                Locker.AddWriteLock(lock, Update->WriteTables);
            }
            if (Update->HasSeqNumUpdates()) {
                // Empty operations consume WSNs too; bind their lock to the table for commit validation.
                for (const auto& [key, tables] : Update->WriteSeqNumUpdate->EchoLocks) {
                    for (const auto& tableId : tables) {
                        auto* table = Locker.FindTablePtr(tableId);
                        Y_ENSURE(table);
                        if (lock->AddWriteLock(tableId)) {
                            // Register the reverse link only for a newly added table.
                            table->AddWriteLock(lock.Get());
                        }
                    }
                }
            }
            counter = lock->GetCounter();
            Update->Lock = lock;

            bool waitPersistent = false;
            TVector<TLockInfo::TPtr> waitPersistentMore;

            if (lock->IsPersistent()) {
                if (lock->PersistRanges(Db)) {
                    waitPersistent = true;
                }
            }
            for (auto& readConflictLock : Update->ReadConflictLocks) {
                if (readConflictLock.AddConflict(lock.Get(), Db, Update->GetEffectiveBreakerQuerySpanId())) {
                    waitPersistent = true;
                    waitPersistentMore.emplace_back(&readConflictLock);
                }
            }
            for (auto& writeConflictLock : Update->WriteConflictLocks) {
                if (lock->AddConflict(&writeConflictLock, Db, Update->GetEffectiveBreakerQuerySpanId())) {
                    waitPersistent = true;
                    waitPersistentMore.emplace_back(&writeConflictLock);
                }
            }
            for (ui64 txId : Update->VolatileDependencies) {
                if (lock->AddVolatileDependency(txId, Db)) {
                    waitPersistent = true;
                }
            }

            if (!lock->IsPersistent() && (lock->GetWriteTables() || Update->HasSeqNumUpdates())) {
                // Deduplication state must survive a restart even when no rows were written.
                lock->PersistLock(Db);
                // Make sure it tracks persistence progress
                waitPersistent = true;
            }

            if (Update->WriteSeqNumUpdate) {
                // Apply prepared changes; duplicate-only requests have no new locks or branch updates.
                auto& seqNumUpdate = *Update->WriteSeqNumUpdate;
                for (const auto& key : seqNumUpdate.NewLocks) {
                    TAncestorLock ancestor;
                    ancestor.TabletId = key.Owner;
                    ancestor.CreatedOn = key.CreatedOn;
                    ancestor.Generation = lock->GetGeneration();
                    ancestor.Counter = lock->GetCounter();
                    ancestor.CreationTime = lock->GetCreationTime();
                    lock->PersistAncestorLock(std::move(ancestor), *Db);
                    waitPersistent = true;
                }
                std::optional<ui64> freshCurrent;
                for (const auto& branch : seqNumUpdate.Branches) {
                    if (branch.Key.Owner == Self->TabletID()) {
                        // Current updates share the pending list but use the scalar WSN state.
                        freshCurrent = branch.Branch.WriteSeqNum;
                    } else {
                        lock->SetAncestorBranch(branch.Key, seqNumUpdate.WriterIndex, branch.Branch, Db);
                        waitPersistent = true;
                    }
                }
                if (seqNumUpdate.GcWriteSeqNum) {
                    waitPersistent |= lock->SetWriteSeqNumWithGc(seqNumUpdate.WriterIndex, freshCurrent, *seqNumUpdate.GcWriteSeqNum, *Db);
                } else if (freshCurrent) {
                    waitPersistent |= lock->SetWriteSeqNum(seqNumUpdate.WriterIndex, *freshCurrent, Db);
                }
                // Allow result storage only after the prepared updates have been applied.
                seqNumUpdate.Applied = true;
            }

            if (waitPersistent) {
                if (waitPersistentMore.empty()) {
                    lock->AddWaitPersistentCallback(Db);
                } else {
                    waitPersistentMore.push_back(lock);
                    TLockInfo::AddWaitPersistentCallback(Db, std::move(waitPersistentMore));
                }
            }
        }
    }

    UpdateCounters(counter);

    TVector<TLock> out;
    if (Update->WriteSeqNumUpdate) {
        // Echo logical locks for both fresh operations and duplicates, using aggregate WSNs.
        const auto& update = *Update->WriteSeqNumUpdate;
        for (const auto& [key, tables] : update.EchoLocks) {
            const auto* ancestor = Update->Lock ? Update->Lock->FindAncestorLock(key) : nullptr;
            const bool current = key.Owner == Self->TabletID();
            Y_ENSURE(current || ancestor || TLock::IsError(counter));
            const auto* state = current
                ? (Update->Lock ? Update->Lock->FindWriteSeqNumState(update.WriterIndex) : nullptr)
                : (ancestor && ancestor->WriteSeqNumStates.contains(update.WriterIndex)
                    ? &ancestor->WriteSeqNumStates.at(update.WriterIndex) : nullptr);
            const ui32 generation = ancestor ? ancestor->Generation
                : (Update->Lock ? Update->Lock->GetGeneration() : Self->Generation());
            const ui64 echoCounter = TLock::IsError(counter) ? counter : (ancestor ? ancestor->Counter : counter);
            for (const auto& table : tables) {
                out.push_back(MakeLock(Update->LockTxId, key.Owner, key.CreatedOn,
                    generation, echoCounter, table, Update->Lock && Update->Lock->IsWriteLock(),
                    TLockWriteSeqNum{update.WriterIndex, state ? state->WriteSeqNum : 0}));
            }
        }
    } else {
        for (auto& table : Update->AffectedTables) {
            out.push_back(MakeLock(Update->LockTxId, Self->TabletID(), Self->TabletID(),
                lock ? lock->GetGeneration() : Self->Generation(), counter,
                table.GetTableId(), Update->Lock && Update->Lock->IsWriteLock(),
                Update->Lock ? Update->Lock->GetLockWriteSeqNum() : TLockWriteSeqNum{}));
        }
    }

    return {out, brokenLocks};
}

void TSysLocks::UpdateCounters() {
    Self->IncCounter(COUNTER_LOCKS_ACTIVE_PER_SHARD, LocksCount());
    Self->IncCounter(COUNTER_LOCKS_BROKEN_PER_SHARD, BrokenLocksCount());
}

void TSysLocks::UpdateCounters(ui64 counter) {
    UpdateCounters();

    if (TLock::IsError(counter)) {
        if (TLock::IsBroken(counter)) {
            Self->IncCounter(COUNTER_LOCKS_REJECT_BROKEN);
        } else {
            Self->IncCounter(COUNTER_LOCKS_REJECTED);
        }
    } else {
        Self->IncCounter(COUNTER_LOCKS_ACQUIRED);
    }
}

ui64 TSysLocks::ExtractLockTxId(const TArrayRef<const TCell>& key) const {
    ui64 lockTxId, tabletId;
    bool ok = TLocksTable::ExtractKey(key, TLocksTable::EColumns::LockId, lockTxId);
    ok = ok && TLocksTable::ExtractKey(key, TLocksTable::EColumns::DataShard, tabletId);
    Y_ENSURE(ok && Self->TabletID() == tabletId);
    return lockTxId;
}
TVector<ui64> TSysLocks::ExtractVictimQuerySpanIds(const TVector<ui64>& lockIds) const {
    TVector<ui64> victimQuerySpanIds;
    victimQuerySpanIds.reserve(lockIds.size());

    for (ui64 lockId : lockIds) {
        if (auto* lock = Locker.FindLockPtr(lockId)) {
            ui64 victimQuerySpanId = lock->GetVictimQuerySpanId();
            if (victimQuerySpanId != 0) {
                victimQuerySpanIds.push_back(victimQuerySpanId);
            }
        }
    }

    return victimQuerySpanIds;
}

TMaybe<ui64> TSysLocks::GetVictimQuerySpanIdForLock(ui64 lockTxId) const {
    if (auto* lock = Locker.FindLockPtr(lockTxId)) {
        ui64 victimQuerySpanId = lock->GetVictimQuerySpanId();
        if (victimQuerySpanId != 0) {
            return victimQuerySpanId;
        }
    }
    return Nothing();
}

TSysLocks::TLock TSysLocks::GetLock(const TArrayRef<const TCell>& key) const {
    ui64 lockTxId, tabletId;
    bool ok = TLocksTable::ExtractKey(key, TLocksTable::EColumns::LockId, lockTxId);
    ok = ok && TLocksTable::ExtractKey(key, TLocksTable::EColumns::DataShard, tabletId);
    Y_ENSURE(ok && Self->TabletID() == tabletId);

    if (Cache) {
        auto it = Cache->Locks.find(lockTxId);
        if (it != Cache->Locks.end())
            return it->second;
        YDB_LOG_TRACE_CTX(LockLoggerContext, "TSysLocks::GetLock: lock not found in cache",
            {"lockTxId", lockTxId});
        return TLock();
    }

    Y_ENSURE(Update);

    auto &checkVersion = Update->CheckVersion;
    TLockInfo::TPtr txLock = Locker.GetLock(lockTxId, checkVersion);
    if (txLock && !txLock->IsTrackingOnly()) {
        if (key.size() == 2) { // locks v1
            const auto& tableIds = txLock->GetReadTables();
            Y_ENSURE(tableIds.size() == 1);
            return MakeAndLogLock(
                lockTxId, tabletId, txLock->GetGeneration(), txLock->GetCounter(checkVersion),
                *tableIds.begin(), txLock->IsWriteLock(), txLock->GetLockWriteSeqNum());
        } else { // locks v2
            Y_ENSURE(key.size() == 4);
            TPathId tableId;
            ok = ok && TLocksTable::ExtractKey(key, TLocksTable::EColumns::SchemeShard, tableId.OwnerId);
            ok = ok && TLocksTable::ExtractKey(key, TLocksTable::EColumns::PathId, tableId.LocalPathId);
            if (ok && tableId) {
                if (txLock->GetReadTables().contains(tableId) || txLock->GetWriteTables().contains(tableId)) {
                    return MakeAndLogLock(
                        lockTxId, tabletId, txLock->GetGeneration(), txLock->GetCounter(checkVersion),
                        tableId, txLock->IsWriteLock(), txLock->GetLockWriteSeqNum());
                } else {
                    YDB_LOG_TRACE_CTX(LockLoggerContext, "TSysLocks::GetLock: lock exists, but not set for table",
                        {"lockTxId", lockTxId},
                        {"tableId", tableId});
                }
            } else {
                YDB_LOG_TRACE_CTX(LockLoggerContext, "TSysLocks::GetLock: bad request for lock",
                    {"lockTxId", lockTxId});
            }
        }
    } else {
        YDB_LOG_TRACE_CTX(LockLoggerContext, "TSysLocks::GetLock: lock not found",
            {"lockTxId", lockTxId});
    }

    Self->IncCounter(COUNTER_LOCKS_LOST);
    return TLock();
}

void TSysLocks::EraseLock(ui64 lockId) {
    Y_ENSURE(Update);
    if (auto* lock = Locker.FindLockPtr(lockId)) {
        Update->AddEraseLock(lock);
    }
}

void TSysLocks::EraseLock(const TArrayRef<const TCell>& key) {
    Y_ENSURE(Update);
    if (auto* lock = Locker.FindLockPtr(GetLockId(key))) {
        Update->AddEraseLock(lock);
    }
}

void TSysLocks::CommitLock(ui64 lockId, bool retainLock) {
    Y_ENSURE(Update);
    if (auto* lock = Locker.FindLockPtr(lockId)) {
        bool foundStoredBreakerQuerySpanId = false;
        for (auto& pr : lock->ConflictLocks) {
            if (!!(pr.second.Flags & ELockConflictFlags::BreakThemOnOurCommit) && !pr.first->IsRemoved()) {
                Update->AddBreakLock(pr.first);
                // Prefer the conflict-stored ID (actual breaker query) over the default.
                if (pr.second.BreakerQuerySpanId != 0 && !foundStoredBreakerQuerySpanId) {
                    Update->BreakerQuerySpanId = pr.second.BreakerQuerySpanId;
                    foundStoredBreakerQuerySpanId = true;
                }
            }
        }
        // A retryable commit via a coordinator keeps the lock for another attempt after a non-fatal abort.
        // IMMEDIATE commits have already decided. Non-retryable commits via a coordinator
        // may still be waiting for votes, but no later attempt will need the lock.
        if (!retainLock) {
            Update->AddEraseLock(lock);
        }
    }
}

void TSysLocks::SetLock(const TTableId& tableId, const TArrayRef<const TCell>& key) {
    Y_ENSURE(Update && Update->LockTxId);
    Y_ENSURE(!TSysTables::IsSystemTable(tableId));
    if (!Self->IsUserTable(tableId))
        return;

    Update->AddPointLock(Locker.MakePoint(tableId, key));
}

void TSysLocks::SetLock(const TTableId& tableId, const TTableRange& range) {
    if (range.Point) { // if range is point replace it with a point lock
        SetLock(tableId, range.From);
        return;
    }

    Y_ENSURE(Update && Update->LockTxId);
    Y_ENSURE(!TSysTables::IsSystemTable(tableId));
    if (!Self->IsUserTable(tableId))
        return;

    Update->AddRangeLock(Locker.MakeRange(tableId, range));
}

void TSysLocks::SetWriteLock(const TTableId& tableId, const TArrayRef<const TCell>& key) {
    Y_ENSURE(Update && Update->LockTxId);
    Y_ENSURE(!TSysTables::IsSystemTable(tableId));
    if (!Self->IsUserTable(tableId))
        return;

    if (auto* table = Locker.FindTablePtr(tableId)) {
        Update->AddWriteLock(table);
        AddWriteConflict(tableId, key);
    }
}

void TSysLocks::BreakLock(ui64 lockId) {
    if (auto* lock = Locker.FindLockPtr(lockId)) {
        Update->AddBreakLock(lock);
    }
}

void TSysLocks::BreakLocks(const TTableId& tableId, const TArrayRef<const TCell>& key) {
    Y_ENSURE(!tableId.HasSamePath(TTableId(TSysTables::SysSchemeShard, TSysTables::SysTableLocks)));

    if (auto* table = Locker.FindTablePtr(tableId)) {
        if (table->HasRangeLocks()) {
            // Note: avoid copying the key, find all locks here
            table->Ranges.EachIntersection(key, [update = Update](const TRangeTreapTraits::TRange&, TLockInfo* lock) {
                update->AddBreakLock(lock);
                return true;
            });
        }
        if (table->HasShardLocks()) {
            // We also want to break all shard locks in this table
            Update->AddBreakShardLocks(table);
        }
    }
}

void TSysLocks::AddReadConflict(ui64 conflictId) {
    Y_ENSURE(Update && Update->LockTxId);

    if (conflictId != Update->LockTxId) {
        if (auto* lock = Locker.FindLockPtr(conflictId)) {
            Update->AddReadConflictLock(lock);
        }
    }
}

void TSysLocks::AddWriteConflict(ui64 conflictId) {
    Y_ENSURE(Update && Update->LockTxId);

    if (conflictId != Update->LockTxId) {
        if (auto* lock = Locker.FindLockPtr(conflictId)) {
            Update->AddWriteConflictLock(lock);
        }
    }
}

void TSysLocks::AddWriteConflict(const TTableId& tableId, const TArrayRef<const TCell>& key) {
    Y_ENSURE(Update && Update->LockTxId);

    if (auto* table = Locker.FindTablePtr(tableId)) {
        if (table->HasRangeLocks()) {
            // Note: avoid copying the key, find all locks here
            table->Ranges.EachIntersection(key, [update = Update](const TRangeTreapTraits::TRange&, TLockInfo* lock) {
                if (lock->GetLockId() != update->LockTxId) {
                    update->AddWriteConflictLock(lock);
                }
                return true;
            });
        }
        if (table->HasShardLocks()) {
            // We also want to conflict with all shard locks in this table
            Update->AddWriteConflictShardLocks(table);
        }
    }
}

void TSysLocks::AddVolatileDependency(ui64 txId) {
    Y_ENSURE(Update && Update->LockTxId);

    Update->AddVolatileDependency(txId);
}

void TSysLocks::BreakAllLocks(const TTableId& tableId) {
    Y_ENSURE(Update);
    Y_ENSURE(!tableId.HasSamePath(TTableId(TSysTables::SysSchemeShard, TSysTables::SysTableLocks)));
    if (!Self->IsUserTable(tableId))
        return;

    if (auto* table = Locker.FindTablePtr(tableId)) {
        if (table->HasShardLocks()) {
            Update->AddBreakShardLocks(table);
        }
        if (table->HasRangeLocks()) {
            Update->AddBreakRangeLocks(table);
        }
    }
}

TSysLocks::TBreakLocksStats TSysLocks::BreakAllLocksExcept(const TTableId& tableId, TConstArrayRef<ui64> preserveLockIds) {
    Y_ENSURE(Update);
    Y_ENSURE(!tableId.HasSamePath(TTableId(TSysTables::SysSchemeShard, TSysTables::SysTableLocks)));
    if (!Self->IsUserTable(tableId))
        return {};

    auto* table = Locker.FindTablePtr(tableId);
    if (!table)
        return {};

    const absl::flat_hash_set<ui64> preserved(preserveLockIds.begin(), preserveLockIds.end());
    absl::flat_hash_set<ui64> broken;
    absl::flat_hash_set<ui64> spared;
    TBreakLocksStats stats;

    // Note this covers write locks as well, unlike BreakAllLocks: a lock taken by an uncommitted
    // write without any read is in neither ShardLocks nor Ranges, so BreakAllLocks alone would
    // leave it intact. Dedup is required because one lock may sit in several of the lists, and
    // BreakLocks is an intrusive list.

    auto breakUnlessPreserved = [&](TLockInfo* lock) {
        const ui64 lockId = lock->GetLockId();
        if (preserved.contains(lockId)) {
            if (spared.insert(lockId).second)
                ++stats.Preserved;
            return;
        }
        if (!broken.insert(lockId).second)
            return;
        Update->AddBreakLock(lock);
        ++stats.Broken;
    };

    table->ForEachShardLock(breakUnlessPreserved);
    table->ForEachRangeLock(breakUnlessPreserved);
    table->ForEachWriteLock(breakUnlessPreserved);

    return stats;
}

void TSysLocks::BreakSetLocks() {
    Y_ENSURE(Update && Update->LockTxId);

    Update->BreakSetLocks();
}

bool TSysLocks::IsMyKey(const TArrayRef<const TCell>& key) const {
    ui64 tabletId;
    bool ok = TLocksTable::ExtractKey(key, TLocksTable::EColumns::DataShard, tabletId);
    return ok && (Self->TabletID() == tabletId);
}

bool TSysLocks::HasCurrentWriteLock(const TTableId& tableId) const {
    Y_ENSURE(Update && Update->LockTxId);

    if (Update->WriteTables) {
        if (auto* table = Locker.FindTablePtr(tableId.PathId)) {
            if (table->IsInList<TTableLocksWriteListTag>()) {
                return true;
            }
        }
    }

    if (auto* lock = Locker.FindLockPtr(Update->LockTxId)) {
        if (lock->WriteTables.contains(tableId.PathId)) {
            return true;
        }
    }

    return false;
}

bool TSysLocks::HasCurrentWriteLocks() const {
    Y_ENSURE(Update && Update->LockTxId);

    if (Update->WriteTables) {
        return true;
    }

    if (auto* lock = Locker.FindLockPtr(Update->LockTxId)) {
        if (lock->IsWriteLock()) {
            return true;
        }
    }

    return false;
}

bool TSysLocks::HasWriteLocks(const TTableId& tableId) const {
    if (Update && Update->WriteTables) {
        return true;
    }

    if (auto* table = Locker.FindTablePtr(tableId.PathId)) {
        if (!table->WriteLocks.empty()) {
            return true;
        }
    }

    return false;
}

EEnsureCurrentLock TSysLocks::EnsureCurrentLock(bool createMissing) {
    Y_ENSURE(Update && Update->LockTxId);
    Y_ENSURE(Db, "EnsureCurrentLock needs a valid locks database");

    if (auto* lock = Locker.FindLockPtr(Update->LockTxId)) {
        // We cannot expand a broken lock
        if (lock->IsBroken()) {
            return EEnsureCurrentLock::Broken;
        }

        if (lock->IsTrackingOnly()) {
            if (Update->LockNodeId != lock->GetLockNodeId()
                    || !Db->MayActivateLock(Update->LockTxId)) {
                return EEnsureCurrentLock::Abort;
            }
            if (!createMissing) {
                return EEnsureCurrentLock::Missing;
            }
        }

        Update->Lock = lock;

        return EEnsureCurrentLock::Success;
    }

    if (Locker.GetRemovedLocks().contains(Update->LockTxId)) {
        // This lock was removed, but the removal is not persistent yet
        return EEnsureCurrentLock::Abort;
    }

    if (!Db->MayAddLock(Update->LockTxId)) {
        return EEnsureCurrentLock::Abort;
    }

    if (!createMissing) {
        return EEnsureCurrentLock::Missing;
    }

    Update->Lock = Locker.GetOrAddLock(Update->LockTxId, Update->LockNodeId);
    if (!Update->Lock) {
        return EEnsureCurrentLock::TooMany;
    }
    if (Update->QuerySpanId != 0 && Update->Lock->GetVictimQuerySpanId() == 0) {
        Update->Lock->SetVictimQuerySpanId(Update->QuerySpanId);
    }

    return EEnsureCurrentLock::Success;
}

TSysLocks::TLock TSysLocks::MakeLock(
    ui64 lockTxId, ui64 shardId, ui64 createdOn, ui32 generation, ui64 counter,
    const TPathId& pathId, bool hasWrites, TLockWriteSeqNum writeSeqNum) const
{
    TLock lock;
    lock.LockId = lockTxId;
    lock.DataShard = shardId;
    lock.CreatedOn = createdOn;
    lock.Generation = generation;
    lock.Counter = counter;
    lock.SchemeShard = pathId.OwnerId;
    lock.PathId = pathId.LocalPathId;
    lock.HasWrites = hasWrites;
    lock.WriteSeqNumKnown = true;
    lock.WriterIndex = writeSeqNum.WriterIndex;
    lock.WriteSeqNum = writeSeqNum.WriteSeqNum;
    return lock;
}

TSysLocks::TLock TSysLocks::MakeAndLogLock(
    ui64 lockTxId, ui64 shardId, ui32 generation, ui64 counter,
    const TPathId& pathId, bool hasWrites,TLockWriteSeqNum writeSeqNum) const
{
    TLock lock = MakeLock(lockTxId, shardId, shardId, generation, counter, pathId, hasWrites, writeSeqNum);
    // This raw access log is only for /sys/locks reads of current locks.
    // Ancestor echoes are built separately and must never enter TxArtifacts.Locks.
    // TODO: Do we need ancestors lock here?
    Y_ENSURE(shardId == Self->TabletID());
    if (AccessLog)
        AccessLog->Locks[lockTxId] = lock;
    return lock;
}

bool TSysLocks::Load(ILocksDb& db) {
    TVector<ILocksDb::TLockRow> rows;
    if (!db.Load(rows)) {
        return false;
    }

    Load(std::move(rows));
    return true;
}

void TSysLocks::Load(TVector<ILocksDb::TLockRow> rows) {
    Locker.Clear();

    for (auto& lockRow : rows) {
        lockRow.Flags |= ui64(ELockFlags::Persistent);
        TLockInfo::TPtr lock = Locker.AddLock(lockRow);
        for (auto& rangeRow : lockRow.Ranges) {
            lock->RestorePersistentRange(rangeRow);
        }
        for (auto& ancestorLock : lockRow.AncestorLocks) {
            lock->AddAncestorLock(std::move(ancestorLock));
        }
    }

    for (auto& lockRow : rows) {
        auto* lock = Locker.FindLockPtr(lockRow.LockId);
        Y_ENSURE(lock);
        for (ui64 conflictId : lockRow.Conflicts) {
            if (auto* otherLock = Locker.FindLockPtr(conflictId)) {
                lock->RestorePersistentConflict(otherLock);
            }
        }
        for (ui64 txId : lockRow.VolatileDependencies) {
            lock->RestorePersistentVolatileDependency(txId);
        }
    }
}

void TSysLocks::RestoreInMemoryLocks(THashMap<ui64, ILocksDb::TLockRow>&& rows) {
    for (auto& pr : rows) {
        auto& lockRow = pr.second;
        Locker.RestoreInMemoryLock(lockRow);
    }

    for (auto& pr : rows) {
        auto& lockRow = pr.second;
        auto* lock = Locker.FindLockPtr(lockRow.LockId);
        if (!lock || lock->IsTrackingOnly()) {
            // Skip locks that have not been restored
            continue;
        }
        for (ui64 conflictId : lockRow.Conflicts) {
            if (auto* otherLock = Locker.FindLockPtr(conflictId)) {
                // Note: we only restore in-memory conflicts (at least one
                // lock is not persistent). Conflicts must be persistent when
                // both locks are, otherwise such conflicts might be lost on
                // restarts where in-memory migration fails.
                if (!otherLock->IsTrackingOnly() && (!lock->IsPersistent() || !otherLock->IsPersistent())) {
                    lock->RestoreInMemoryConflict(otherLock);
                }
            }
        }
        if (!lock->IsPersistent()) {
            for (ui64 txId : lockRow.VolatileDependencies) {
                lock->RestoreInMemoryVolatileDependency(txId);
            }
        }
    }
}

bool TSysLocks::RestorePersistentState(ILocksDb* db) {
    while (Locker.PendingRestoreRemoveQueue) {
        TLockInfo* lock = Locker.PendingRestoreRemoveQueue.PopFront();
        ui64 lockId = lock->GetLockId();
        Locker.RemoveOneLock(lockId, db);
        if (db->HasChanges()) {
            return true;
        }
    }
    while (Locker.PendingRestoreBreakQueue) {
        TLockInfo* lock = Locker.PendingRestoreBreakQueue.PopFront();
        lock->SetBroken(TRowVersion::Min());
        Locker.RemoveBrokenRanges();
        Locker.SaveBrokenPersistentLocks(db);
        if (db->HasChanges()) {
            return true;
        }
    }
    return false;
}

TRuntimeLockHolder TSysLocks::AddRuntimeLock(const TTableId& tableId, TConstArrayRef<TCell> key) {
    Y_ENSURE(Update && Update->Lock);
    auto* table = Locker.FindTablePtr(tableId);
    Y_ENSURE(table, "Cannot find table " << tableId);
    return table->AddRuntimeLock(key, Update->Lock);
}

size_t TSysLocks::AvailableAncestorLocks() const {
    // The quota counts attached locks. Pending GC reserves the id separately.
    const size_t used = Locker.AncestorCount;
    return used < TAncestorLock::MaxPerShard ? TAncestorLock::MaxPerShard - used : 0;
}

TLockInfo::TPtr TSysLocks::PersistBrokenLock(ui64 lockId, ui32 nodeId, ILocksDb& locksDb) {
    auto lock = Locker.GetLock(lockId);
    // A failed transfer still has an ordinary persistent lock. Keep the
    // owner even when the logical metadata was missing from the snapshot.
    if (!lock) {
        lock = Locker.AddLockToPersist(lockId, nodeId);
        lock->PersistLock(&locksDb);
    } else if (!lock->LockNodeId && nodeId) {
        lock->LockNodeId = nodeId;
        locksDb.PersistAddLock(lockId, lock->LockNodeId, lock->Generation,
            lock->Counter, lock->CreationTime.MicroSeconds(), ui64(lock->Flags & ELockFlags::PersistentMask));
        Locker.PendingSubscribeLocks.emplace_back(lockId, nodeId);
    }
    ActivateLock(*lock, locksDb);
    if (!lock->IsPersistent()) {
        lock->PersistLock(&locksDb);
    }
    Locker.ForceBreakLock(lockId);
    Locker.SaveBrokenPersistentLocks(&locksDb);
    return lock;
}

bool TSysLocks::RejectAncestorLimit() {
    // EvWrite uses ordinary lock admission even when the new lock will be
    // created broken. Restoring snapshots can persist an existing remote id.
    if (EnsureCurrentLock() != EEnsureCurrentLock::Success) {
        return false;
    }
    PersistBrokenLock(Update->LockTxId, Update->LockNodeId, *Db);
    return true;
}

bool TSysLocks::RestoreLockFromSplitSrc(ILocksDb::TLockRow&& row, ILocksDb& locksDb, TString* error) {
    Y_ENSURE(row.ReadTables.empty(), "Read locks are not supported");
    auto fail = [&](TString reason) {
        if (error) {
            *error = std::move(reason);
        }
        return false;
    };
    if (error) {
        error->clear();
    }

    auto lock = Locker.GetLock(row.LockId);
    if (row.Counter == Max<ui64>()) {
        PersistBrokenLock(row.LockId, row.LockNodeId, locksDb);
        return true;
    }
    if (lock && lock->IsBroken()) {
        return fail("Lock was already rejected");
    }
    if ((!lock || lock->IsTrackingOnly()) && locksDb.HasPendingAncestorGc(row.LockId)) {
        return fail("Previous ancestor state is still being removed");
    }
    if (lock && lock->GetLockNodeId() != row.LockNodeId) {
        return fail("Different LockNodeId across sources");
    }
    const bool trackingOnly = !!(ELockFlags(row.Flags) & ELockFlags::TrackingOnly);
    if (trackingOnly && (!row.LockNodeId || !row.AncestorLocks.empty()
            || !row.WriteSeqNumStates.empty() || !row.WriteTables.empty()
            || !row.Ranges.empty() || !row.Conflicts.empty() || !row.VolatileDependencies.empty()
            || !!(ELockFlags(row.Flags) & ELockFlags::Frozen))) {
        return fail("TrackingOnly requires an owner and no logical state");
    }
    // Validate every logical copy before publishing any of this source's state.
    size_t available = AvailableAncestorLocks();
    auto withinPathLimit = [](const TAncestorLock& ancestor) {
        size_t paths = 0;
        for (const auto& [_, state] : ancestor.WriteSeqNumStates) {
            paths += state.Branches.size();
        }
        return paths <= TAncestorLock::MaxPaths;
    };
    auto rejectLimit = [&](const char* reason) {
        PersistBrokenLock(row.LockId, row.LockNodeId, locksDb);
        return fail(reason);
    };
    TVector<TAncestorLock> mergedAncestors;
    mergedAncestors.reserve(row.AncestorLocks.size());
    for (const auto& ancestor : row.AncestorLocks) {
        if (!!(ancestor.Flags & ELockFlags::TrackingOnly)) {
            return fail("Logical lock has the TrackingOnly flag");
        }
        if (lock) {
            if (const auto* previous = lock->FindAncestorLock(ancestor.GetKey())) {
                auto merged = *previous;
                if (!merged.Merge(ancestor, error)) {
                    return false;
                }
                if (!withinPathLimit(merged)) {
                    return rejectLimit("Too many paths on a merged ancestor lock");
                }
                mergedAncestors.push_back(std::move(merged));
                continue;
            }
        }
        if (!available) {
            return rejectLimit("Too many ancestor locks on the shard");
        }
        --available;
        if (!withinPathLimit(ancestor)) {
            return rejectLimit("Too many paths on an ancestor lock");
        }
        mergedAncestors.push_back(ancestor);
    }

    if (!lock) {
        lock = Locker.AddLockToPersist(row.LockId, row.LockNodeId);
        lock->SetTrackingOnly(trackingOnly);
    }

    // A tracking contribution must not downgrade logical locks from another
    // source. Promotion preserves the logical identities supplied by the source.
    if (trackingOnly) {
        return true;
    }
    ActivateLock(*lock, locksDb);
    if (!lock->IsPessimistic() && !!(ELockFlags(row.Flags) & ELockFlags::Pessimistic)) {
        lock->SetPessimistic();
        // Only undo the increment if this snapshot first set the flag.
        locksDb.OnRollback([lock] {
            lock->UntrackPessimisticLock();
            lock->Flags &= ~ELockFlags::Pessimistic;
        });
    }
    if (!lock->IsPersistent()) {
        lock->PersistLock(&locksDb);
    }

    for (const auto& pathId : row.WriteTables) {
        if (auto* table = Locker.FindTablePtr(TTableId(pathId))) {
            if (lock->AddWriteLock(pathId)) {
                table->AddWriteLock(lock.get());
            }
        }
    }
    lock->PersistRanges(&locksDb);

    for (size_t i = 0; i < row.AncestorLocks.size(); ++i) {
        const auto& incoming = row.AncestorLocks[i];
        auto& ancestor = mergedAncestors[i];
        const auto* previous = lock->FindAncestorLock(ancestor.GetKey());
        if (!previous) {
            locksDb.PersistAddAncestorLock(row.LockId, ancestor);
        }
        for (const auto& [writer, state] : ancestor.WriteSeqNumStates) {
            const auto* oldState = previous ? previous->WriteSeqNumStates.FindPtr(writer) : nullptr;
            if (!oldState || oldState->WriteSeqNum != state.WriteSeqNum
                    || oldState->SerializedResult != state.SerializedResult
                    || oldState->GcWriteSeqNum != state.GcWriteSeqNum) {
                locksDb.PersistAncestorLockWriteSeqNum(row.LockId, ancestor.GetKey(), writer,
                    state.WriteSeqNum, state.SerializedResult, state.GcWriteSeqNum);
            }
            // Keep the full union in memory, but charge redo only for this
            // source's new paths. Rewriting previous sources can exceed the
            // commit limit even when every individual snapshot fits it.
            const auto* incomingState = incoming.WriteSeqNumStates.FindPtr(writer);
            if (!incomingState) {
                continue;
            }
            TSet<TVector<ui64>> oldPaths;
            if (oldState) {
                for (const auto& branch : oldState->Branches) {
                    oldPaths.insert(branch.ShardsPath);
                }
            }
            for (const auto& branch : incomingState->Branches) {
                if (!oldPaths.contains(branch.ShardsPath)) {
                    locksDb.PersistAncestorLockBranch(row.LockId, ancestor.GetKey(), writer, branch);
                }
            }
        }
        lock->AddAncestorLock(std::move(ancestor));
    }
    return true;
}

void TSysLocks::RestoreConflictFromSplitSrc(ui64 lockId, ui64 conflictId, ILocksDb& locksDb) {
    auto* lock = Locker.FindLockPtr(lockId);
    auto* otherLock = Locker.FindLockPtr(conflictId);
    if (lock && otherLock && !lock->IsTrackingOnly() && !otherLock->IsTrackingOnly()) {
        lock->RestorePersistentConflict(otherLock);
        locksDb.PersistAddConflict(lockId, conflictId);
    }
}

}}
