#pragma once

#include "sys_tables.h"
#include "range_treap.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/protos/counters_datashard.pb.h>
#include <ydb/core/tablet/tablet_counters.h>

#include <ydb/library/actors/async/event.h>

#include <library/cpp/cache/cache.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <util/digest/multi.h>
#include <util/generic/list.h>
#include <util/generic/queue.h>
#include <util/generic/set.h>

#include <optional>
#include <utility>

#include <util/system/valgrind.h>
#include <util/system/sanitizers.h>

namespace NKikimr {
namespace NDataShard {

// One writer's position in a lock's uncommitted write chain
struct TLockWriteSeqNum {
    ui64 WriterIndex = 0;
    ui64 WriteSeqNum = 0;
};

// A logical lock within one physical LockTxId (and table).
struct TLockKey {
    ui64 Owner = 0;
    ui64 CreatedOn = 0;

    bool operator==(const TLockKey&) const = default;
};

struct TLockKeyHash {
    size_t operator()(const TLockKey& key) const {
        return MultiHash(key.Owner, key.CreatedOn);
    }
};

TString SerializeLockShardsPath(TConstArrayRef<ui64> path);
TVector<ui64> DeserializeLockShardsPath(const TString& data);
TString SerializeLockCreatedOnRange(const std::optional<TSerializedTableRange>& range);
std::optional<TSerializedTableRange> DeserializeLockCreatedOnRange(const TString& data);

struct TWriteSeqNumBranch {
    TVector<ui64> ShardsPath;
    ui64 WriteSeqNum = 0;
    TString SerializedResult; // serialized NKikimrDataEvents::TWriteSeqNumResult
};

// Aggregate maximum for one WriterIndex, retained independently of branch GC.
// The current chain also keeps its latest result here.
struct TWriteSeqNumState {
    ui64 WriterIndex = 0;
    ui64 WriteSeqNum = 0;
    TString SerializedResult; // latest current-chain result; empty if none
    std::optional<ui64> GcWriteSeqNum;
    TVector<TWriteSeqNumBranch> Branches;
};

// ELockFlags type safe enum

enum class ELockFlags : ui64 {
    None = 0,
    Frozen = 1,
    WholeShard = 2,
    Persistent = 4,
    Removed = 8,
    Pessimistic = 16,
    TrackingOnly = 32, // In-memory tracker for a transaction whose borrowed deltas are outside this shard.
    PersistentMask = Frozen | Pessimistic,
};

using ELockFlagsRaw = std::underlying_type<ELockFlags>::type;

inline ELockFlags operator|(ELockFlags a, ELockFlags b) { return ELockFlags(ELockFlagsRaw(a) | ELockFlagsRaw(b)); }
inline ELockFlags operator&(ELockFlags a, ELockFlags b) { return ELockFlags(ELockFlagsRaw(a) & ELockFlagsRaw(b)); }
inline ELockFlags& operator|=(ELockFlags& a, ELockFlags b) { return a = a | b; }
inline ELockFlags& operator&=(ELockFlags& a, ELockFlags b) { return a = a & b; }
inline ELockFlags operator~(ELockFlags c) { return ELockFlags(~ELockFlagsRaw(c)); }
inline bool operator!(ELockFlags c) { return ELockFlagsRaw(c) == 0; }

// Info about an ancestor shard that originally held a persistent lock whose uncommitted
// writes were transferred to this shard during split/merge.
struct TAncestorLock {
    static constexpr size_t MaxPerShard = 10'000;
    static constexpr size_t MaxPaths = 32;
    ui64 TabletId = 0;      // ancestor shard
    ui64 CreatedOn = 0;

    TLockKey GetKey() const { return {TabletId, CreatedOn}; }

    ui32 Generation = 0;
    ui64 Counter = 0;
    TInstant CreationTime;
    ELockFlags Flags = ELockFlags::None;
    THashMap<ui64, TWriteSeqNumState> WriteSeqNumStates; // WriterIndex -> state
    std::optional<TSerializedTableRange> CreatedOnRange; // Null means CreatedOn=self.

    // Merge copies without folding sibling paths into their aggregate maximum.
    // A mismatch leaves this copy unchanged.
    bool Merge(const TAncestorLock& other, TString* error = nullptr);
};

class ILocksDb {
protected:
    ~ILocksDb() = default;

public:
    struct TLockRange {
        ui64 RangeId = -1;
        TPathId TableId;
        ui64 Flags;
        TString Data;
    };

    struct TLockRow {
        ui64 LockId;
        ui32 LockNodeId;
        ui32 Generation;
        ui64 Counter;
        ui64 CreateTs;
        ui64 Flags;
        TVector<TWriteSeqNumState> WriteSeqNumStates;
        ui64 VictimQuerySpanId = 0;
        ui64 BreakerQuerySpanId = 0;
        ui32 BreakerNodeId = 0;

        TVector<TLockRange> Ranges;
        TVector<ui64> Conflicts;
        TVector<ui64> VolatileDependencies;
        TVector<TAncestorLock> AncestorLocks;

        // In-memory migration only (not persistent)
        TRowVersion BreakVersion = TRowVersion::Max();
        TVector<TPathId> ReadTables;
        TVector<TPathId> WriteTables;
    };

    virtual bool HasChanges() const = 0;
    virtual bool HasPendingAncestorGc(ui64) const { return false; }

    virtual bool Load(TVector<TLockRow>& rows) = 0;

    // Check whether a new lock may be added with the given lockId.
    // Sometimes new lock cannot be added, e.g. when it had uncommitted changes
    // in the past, and adding anything with the same lockId would conflict
    // with previous decisions.
    virtual bool MayAddLock(ui64 lockId) = 0;

    // A tracked transaction may reference borrowed data outside our slices, but
    // existing commit/abort decisions still prohibit acquiring a logical lock.
    virtual bool MayActivateLock(ui64 lockId) { return MayAddLock(lockId); }

    // Persist adding/removing a lock info
    virtual void PersistAddLock(ui64 lockId, ui32 lockNodeId, ui32 generation, ui64 counter, ui64 createTs, ui64 flags = 0) = 0;
    virtual void PersistLockCounter(ui64 lockId, ui64 counter) = 0;
    virtual void PersistLockFlags(ui64 lockId, ui64 flags) = 0;
    virtual void PersistLockWriteSeqNum(ui64 lockId, ui64 writerIndex, ui64 writeSeqNum, const TString& serializedResult, std::optional<ui64> gcWriteSeqNum = std::nullopt) = 0;
    virtual void PersistRemoveLockWriteSeqNum(ui64 lockId, ui64 writerIndex) = 0;
    virtual void PersistAddAncestorLock(ui64 lockId, const TAncestorLock& lock) = 0;
    virtual void PersistAncestorLockWriteSeqNum(ui64 lockId, TLockKey key, ui64 writerIndex, ui64 writeSeqNum, const TString& serializedResult, std::optional<ui64> gcWriteSeqNum = std::nullopt) = 0;
    virtual void PersistAncestorLockBranch(ui64 lockId, TLockKey key, ui64 writerIndex, const TWriteSeqNumBranch& branch) = 0;
    struct TAncestorGcTask {
        ui64 LockId;
        // A writer task removes branches only. A removed parent has one task for all its rows.
        std::optional<std::tuple<ui64, ui64, ui64>> Writer; // Owner, CreatedOn, WriterIndex
        auto operator<=>(const TAncestorGcTask&) const = default;
    };
    // Defer ancestor row deletion to bounded batches to limit redo in the caller's transaction.
    virtual void ScheduleAncestorGc(TAncestorGcTask task) = 0;
    virtual void PersistRemoveLock(ui64 lockId) = 0;

    // Persist adding/removing info on locked ranges
    virtual void PersistAddRange(ui64 lockId, ui64 rangeId, const TPathId& tableId, ui64 flags = 0, const TString& data = {}) = 0;
    virtual void PersistRangeFlags(ui64 lockId, ui64 rangeId, ui64 flags) = 0;
    virtual void PersistRemoveRange(ui64 lockId, ui64 rangeId) = 0;

    // Persist a conflict, i.e. this lock must break some other lock on commit
    virtual void PersistAddConflict(ui64 lockId, ui64 otherLockId) = 0;
    virtual void PersistRemoveConflict(ui64 lockId, ui64 otherLockId) = 0;

    // Persist volatile dependencies, i.e. which undecided transactions must be waited for on commit
    virtual void PersistAddVolatileDependency(ui64 lockId, ui64 txId) = 0;
    virtual void PersistRemoveVolatileDependency(ui64 lockId, ui64 txId) = 0;

    // Schedules callback when changes are confirmed to be persistent
    virtual void OnPersistent(std::function<void()> callback) = 0;
    // Undoes in-memory state when the database transaction is rolled back.
    virtual void OnRollback(std::function<void()> callback) = 0;
};

class TLocksDataShard {
public:
    virtual ~TLocksDataShard() = default;

    virtual void IncCounter(ECumulativeCounters counter,
                            ui64 num = 1) const = 0;
    virtual void IncCounter(EPercentileCounters counter,
                            ui64 num) const = 0;
    virtual void IncCounter(EPercentileCounters counter,
                            const TDuration& latency) const = 0;

    virtual ui64 TabletID() const = 0;
    virtual bool IsUserTable(const TTableId& tableId) const = 0;
    virtual ui32 Generation() const = 0;
    virtual TRowVersion LastCompleteTxVersion() const = 0;
};

template <typename T>
class TLocksDataShardAdapter : public TLocksDataShard
{
public:
    TLocksDataShardAdapter(const T *self)
        : Self(self)
    {
    }

    void IncCounter(ECumulativeCounters counter,
                    ui64 num = 1) const override
    {
        return Self->IncCounter(counter, num);
    }

    void IncCounter(EPercentileCounters counter,
                    ui64 num) const override
    {
        return Self->IncCounter(counter, num);
    }

    void IncCounter(EPercentileCounters counter,
                    const TDuration& latency) const override
    {
        return Self->IncCounter(counter, latency);
    }

    ui64 TabletID() const override
    {
        return Self->TabletID();
    }

    bool IsUserTable(const TTableId& tableId) const override
    {
        return Self->IsUserTable(tableId);
    }

    ui32 Generation() const override
    {
        return Self->Generation();
    }

    TRowVersion LastCompleteTxVersion() const override
    {
        return Self->LastCompleteTxVersion();
    }

private:
    const T *Self;
};

class TLockInfo;
class TTableLocks;
class TLockLocker;
class TSysLocks;

///
struct TPointKey {
    TIntrusivePtr<TTableLocks> Table;
    TOwnedCellVec Key;

    TOwnedTableRange ToOwnedTableRange() const {
        return TOwnedTableRange(Key);
    }

    ILocksDb::TLockRange ToSerializedLockRange() const;
    bool ParseSerializedLockRange(const ILocksDb::TLockRange&);
};

///
struct TRangeKey {
    TIntrusivePtr<TTableLocks> Table;
    TOwnedCellVec From;
    TOwnedCellVec To;
    bool InclusiveFrom;
    bool InclusiveTo;

    TOwnedTableRange ToOwnedTableRange() const {
        return TOwnedTableRange(From, InclusiveFrom, To, InclusiveTo);
    }

    ILocksDb::TLockRange ToSerializedLockRange() const;
    bool ParseSerializedLockRange(const ILocksDb::TLockRange&);
};

struct TVersionedLockId {
    TVersionedLockId(ui64 lockId, TRowVersion version)
        : LockId(lockId)
        , Version(version) {}

    ui64 LockId;
    TRowVersion Version;

    bool operator<(const TVersionedLockId& other) const {
        return Version < other.Version;
    }
};

struct TPendingSubscribeLock {
    ui64 LockId = 0;
    ui32 LockNodeId = 0;

    TPendingSubscribeLock() = default;

    TPendingSubscribeLock(ui64 lockId, ui32 lockNodeId)
        : LockId(lockId)
        , LockNodeId(lockNodeId)
    { }

    explicit operator bool() const {
        return LockId != 0;
    }
};

// ELockConflictFlags type safe enum

enum class ELockConflictFlags : ui8 {
    None = 0,
    BreakThemOnOurCommit = 1,
    BreakUsOnTheirCommit = 2,
};

using ELockConflictFlagsRaw = std::underlying_type<ELockConflictFlags>::type;

inline ELockConflictFlags operator|(ELockConflictFlags a, ELockConflictFlags b) { return ELockConflictFlags(ELockConflictFlagsRaw(a) | ELockConflictFlagsRaw(b)); }
inline ELockConflictFlags operator&(ELockConflictFlags a, ELockConflictFlags b) { return ELockConflictFlags(ELockConflictFlagsRaw(a) & ELockConflictFlagsRaw(b)); }
inline ELockConflictFlags& operator|=(ELockConflictFlags& a, ELockConflictFlags b) { return a = a | b; }
inline ELockConflictFlags& operator&=(ELockConflictFlags& a, ELockConflictFlags b) { return a = a & b; }
inline ELockConflictFlags operator~(ELockConflictFlags c) { return ELockConflictFlags(~ELockConflictFlagsRaw(c)); }
inline bool operator!(ELockConflictFlags c) { return ELockConflictFlagsRaw(c) == 0; }

struct TConflictLockInfo {
    ELockConflictFlags Flags = ELockConflictFlags::None;
    ui64 BreakerQuerySpanId = 0;

    TConflictLockInfo() = default;
    TConflictLockInfo(ELockConflictFlags flags, ui64 breakerQuerySpanId = 0)
        : Flags(flags)
        , BreakerQuerySpanId(breakerQuerySpanId)
    {}
};

// ELockRangeFlags type safe enum

enum class ELockRangeFlags : ui8 {
    None = 0,
    Read = 1,
    Write = 2,
    SerializedPointKey = 4,
    SerializedRangeKey = 8,
};

using ELockRangeFlagsRaw = std::underlying_type<ELockRangeFlags>::type;

inline ELockRangeFlags operator|(ELockRangeFlags a, ELockRangeFlags b) { return ELockRangeFlags(ELockRangeFlagsRaw(a) | ELockRangeFlagsRaw(b)); }
inline ELockRangeFlags operator&(ELockRangeFlags a, ELockRangeFlags b) { return ELockRangeFlags(ELockRangeFlagsRaw(a) & ELockRangeFlagsRaw(b)); }
inline ELockRangeFlags& operator|=(ELockRangeFlags& a, ELockRangeFlags b) { return a = a | b; }
inline ELockRangeFlags& operator&=(ELockRangeFlags& a, ELockRangeFlags b) { return a = a & b; }
inline ELockRangeFlags operator~(ELockRangeFlags c) { return ELockRangeFlags(~ELockRangeFlagsRaw(c)); }
inline bool operator!(ELockRangeFlags c) { return ELockRangeFlagsRaw(c) == 0; }

// Tags for various intrusive lists
struct TLockInfoBreakListTag {};
struct TLockInfoEraseListTag {};
struct TLockInfoReadConflictListTag {};
struct TLockInfoWriteConflictListTag {};
struct TLockInfoBrokenListTag {};
struct TLockInfoBrokenPersistentListTag {};
struct TLockInfoExpireListTag {};
struct TLockInfoRangesListTag {};

/// Aggregates shard, point and range locks
class TLockInfo
    : public TSimpleRefCount<TLockInfo>
    , public TIntrusiveListItem<TLockInfo, TLockInfoBreakListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoEraseListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoReadConflictListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoWriteConflictListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoBrokenListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoBrokenPersistentListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoExpireListTag>
    , public TIntrusiveListItem<TLockInfo, TLockInfoRangesListTag>
{
    friend class TTableLocks;
    friend class TLockLocker;
    friend class TSysLocks;

public:
    using TPtr = TIntrusivePtr<TLockInfo>;

    TLockInfo(TLockLocker * locker, ui64 lockId, ui32 lockNodeId);
    TLockInfo(TLockLocker * locker, const ILocksDb::TLockRow& row);
    ~TLockInfo();

    bool Empty() const {
        return !(
            IsPersistent() ||
            IsPessimistic() ||
            // A tracker must survive checks that add no logical lock state.
            IsTrackingOnly() ||
            !ReadTables.empty() ||
            !WriteTables.empty() ||
            IsBroken());
    }

    template<class TTag>
    bool IsInList() const {
        using TItem = TIntrusiveListItem<TLockInfo, TTag>;
        return !static_cast<const TItem*>(this)->Empty();
    }

    template<class TTag>
    void UnlinkFromList() {
        using TItem = TIntrusiveListItem<TLockInfo, TTag>;
        static_cast<TItem*>(this)->Unlink();
    }

    ui32 GetGeneration() const { return Generation; }
    ui64 GetRawCounter() const { return Counter; }
    ui64 GetCounter(const TRowVersion& at = TRowVersion::Max()) const { return !BreakVersion || at < *BreakVersion ? Counter : Max<ui64>(); }
    bool IsBroken(const TRowVersion& at = TRowVersion::Max()) const { return GetCounter(at) == Max<ui64>(); }
    const std::optional<TRowVersion>& GetBreakVersion() const { return BreakVersion; }

    void SetBreakerInfo(ui64 querySpanId, ui32 nodeId) {
        if (BreakerQuerySpanId_ == 0 && querySpanId != 0) {
            BreakerQuerySpanId_ = querySpanId;
            BreakerNodeId_ = nodeId;
        }
    }
    ui64 GetBreakerQuerySpanId() const { return BreakerQuerySpanId_; }
    ui32 GetBreakerNodeId() const { return BreakerNodeId_; }
    void ConsumeBreakerInfo() { BreakerConsumed_ = true; }
    bool IsBreakerConsumed() const { return BreakerConsumed_; }

    size_t NumPoints() const { return Points.size(); }
    size_t NumRanges() const { return Ranges.size(); }
    bool IsShardLock() const { return !!(Flags & ELockFlags::WholeShard); }
    bool IsWriteLock() const { return !WriteTables.empty(); }
    bool IsPersistent() const { return !!(Flags & ELockFlags::Persistent); }
    bool IsTrackingOnly() const { return !!(Flags & ELockFlags::TrackingOnly); }
    void SetTrackingOnly(bool value);
    bool IsRemoved() const { return !!(Flags & ELockFlags::Removed); }
    bool HasUnpersistedRanges() const { return UnpersistedRanges; }
    //ui64 MemorySize() const { return 1; } // TODO

    bool MayHavePointsAndRanges() const { return !IsShardLock() && (!BreakVersion || *BreakVersion); }

    ui64 GetLockId() const { return LockId; }
    ui32 GetLockNodeId() const { return LockNodeId; }
    ui64 GetVictimQuerySpanId() const { return VictimQuerySpanId; }
    void SetVictimQuerySpanId(ui64 victimQuerySpanId) { VictimQuerySpanId = victimQuerySpanId; }

    TInstant GetCreationTime() const { return CreationTime; }

    ELockFlags GetFlags() const { return Flags; }

    const THashSet<TPathId>& GetReadTables() const { return ReadTables; }
    const THashSet<TPathId>& GetWriteTables() const { return WriteTables; }

    const TVector<TPointKey>& GetPoints() const { return Points; }
    const TVector<TRangeKey>& GetRanges() const { return Ranges; }

    void PersistLock(ILocksDb* db);
    void PersistBrokenLock(ILocksDb* db);
    void PersistRemoveLock(ILocksDb* db);

    bool PersistRanges(ILocksDb* db);

    bool AddConflict(TLockInfo* otherLock, ILocksDb* db, ui64 breakerQuerySpanId = 0);
    // Dependencies use TVolatileTxInfo::TxId, not a physical id from CommitTxIds.
    bool AddVolatileDependency(ui64 txId, ILocksDb* db);
    bool PersistConflicts(ILocksDb* db);
    void CleanupConflicts();

    bool RestoreInMemoryState(const ILocksDb::TLockRow& lockRow);
    bool RestoreInMemoryRange(const ILocksDb::TLockRange& rangeRow);
    void RestorePersistentRange(const ILocksDb::TLockRange& rangeRow);
    void RestoreInMemoryConflict(TLockInfo* otherLock);
    void RestorePersistentConflict(TLockInfo* otherLock);
    void RestoreInMemoryVolatileDependency(ui64 txId);
    void RestorePersistentVolatileDependency(ui64 txId);

    template<class TCallback>
    void ForAllConflicts(TCallback&& callback) const {
        for (auto& pr : ConflictLocks) {
            callback(pr.first);
        }
    }

    template<class TCallback>
    void ForAllConflicts(TCallback&& callback, ELockConflictFlags mask) const {
        for (auto& pr : ConflictLocks) {
            if (!!(pr.second.Flags & mask)) {
                callback(pr.first);
            }
        }
    }

    ui64 GetConflictBreakerQuerySpanId(TLockInfo* otherLock) const {
        auto it = ConflictLocks.find(otherLock);
        if (it != ConflictLocks.end()) {
            return it->second.BreakerQuerySpanId;
        }
        return 0;
    }

    template<class TCallback>
    void ForAllVolatileDependencies(TCallback&& callback) const {
        for (auto& item : VolatileDependencies) {
            callback(item);
        }
    }

    ui64 GetLastOpId() const { return LastOpId; }
    void SetLastOpId(ui64 opId) { LastOpId = opId; }

    bool IsFrozen() const { return !!(Flags & ELockFlags::Frozen); }
    void SetFrozen(ILocksDb* db = nullptr);

    bool IsPessimistic() const { return !!(Flags & ELockFlags::Pessimistic); }
    void SetPessimistic();

    bool IsPersisting() const { return WaitPersistentCounter > 0; }
    void AddWaitPersistentCallback(ILocksDb* db);

    ui64 GetWriteSeqNum(ui64 writerIndex) const {
        auto it = WriteSeqNumStates.find(writerIndex);
        return it != WriteSeqNumStates.end() ? it->second.WriteSeqNum : 0;
    }
    std::optional<ui64> FindOtherWriter(ui64 writerIndex) const {
        for (const auto& [idx, state] : WriteSeqNumStates) {
            if (idx != writerIndex && state.WriteSeqNum != 0) {
                return idx;
            }
        }
        return std::nullopt;
    }
    TVector<TLockWriteSeqNum> GetWriteSeqNums() const {
        TVector<TLockWriteSeqNum> result;
        result.reserve(WriteSeqNumStates.size());
        for (const auto& [idx, state] : WriteSeqNumStates) {
            if (state.WriteSeqNum) {
                result.push_back(TLockWriteSeqNum{idx, state.WriteSeqNum});
            }
        }
        return result;
    }
    // TLock reports a single writer; DataShard enforces one writer per lock.
    TLockWriteSeqNum GetLockWriteSeqNum() const {
        auto seqs = GetWriteSeqNums();
        return seqs.size() == 1 ? seqs[0] : TLockWriteSeqNum{};
    }
    bool SetWriteSeqNum(ui64 writerIndex, ui64 writeSeqNum, ILocksDb* db);

    const TWriteSeqNumState* FindWriteSeqNumState(ui64 writerIndex) const {
        auto it = WriteSeqNumStates.find(writerIndex);
        return it != WriteSeqNumStates.end() ? &it->second : nullptr;
    }
    const THashMap<ui64, TWriteSeqNumState>& GetWriteSeqNumStates() const { return WriteSeqNumStates; }
    bool SetWriteSeqNumWithGc(ui64 writerIndex, std::optional<ui64> freshWriteSeqNum, ui64 bound, ILocksDb& db);
    void SetWriteSeqNumResult(ui64 writerIndex, TString serializedResult, ILocksDb* db = nullptr);

    static void AddWaitPersistentCallback(ILocksDb* db, TVector<TLockInfo::TPtr>&& locks);

    const THashMap<TLockKey, TAncestorLock, TLockKeyHash>& GetAncestorLocks() const { return AncestorLocks; }
    void AddAncestorLock(TAncestorLock lock);
    void PersistAncestorLock(TAncestorLock lock, ILocksDb& db);
    const TAncestorLock* FindAncestorLock(TLockKey key) const {
        auto it = AncestorLocks.find(key);
        return it != AncestorLocks.end() ? &it->second : nullptr;
    }

    void SetAncestorBranch(TLockKey key, ui64 writerIndex, const TWriteSeqNumBranch& branch, ILocksDb* db);
    void SetAncestorBranchResult(TLockKey key, ui64 writerIndex, const TVector<ui64>& path,
        ui64 writeSeqNum, const TString& serializedResult, ILocksDb* db);

private:
    void MakeShardLock();
    bool AddShardLock(const TPathId& pathId);
    bool AddPoint(const TPointKey& point);
    bool AddRange(const TRangeKey& range);
    bool AddWriteLock(const TPathId& pathId);
    void UntrackPessimisticLock();
    void SetBroken(TRowVersion at);
    void OnRemoved();

    bool PersistAddRange(const TPathId& tableId, ELockRangeFlags flags, ILocksDb* db);

private:
    struct TPersistentRange {
        ui64 Id;
        TPathId TableId;
        ELockRangeFlags Flags;
    };

private:
    TLockLocker * Locker;
    ui64 LockId;
    ui32 LockNodeId;
    ui32 Generation;
    ui64 Counter;
    TInstant CreationTime;
    ELockFlags Flags = ELockFlags::None;
    ui64 VictimQuerySpanId = 0;
    THashSet<TPathId> ReadTables;
    THashSet<TPathId> WriteTables;
    TVector<TPointKey> Points;
    TVector<TRangeKey> Ranges;
    bool UnpersistedRanges = false;
    bool InBrokenLocks = false;

    std::optional<TRowVersion> BreakVersion;
    ui64 BreakerQuerySpanId_ = 0;
    ui32 BreakerNodeId_ = 0;
    bool BreakerConsumed_ = false;

    THashMap<TLockInfo*, TConflictLockInfo> ConflictLocks;  // Locks to break on commit
    absl::flat_hash_set<ui64> VolatileDependencies;
    TVector<TPersistentRange> PersistentRanges;

    ui64 LastOpId = 0;
    ui64 WaitPersistentCounter = 0;
    THashMap<ui64, TWriteSeqNumState> WriteSeqNumStates;
    THashMap<TLockKey, TAncestorLock, TLockKeyHash> AncestorLocks;

public:
    TAsyncEvent OnBrokenEvent;
    TAsyncEvent OnRemovedEvent;
};

struct TTableLocksReadListTag {};
struct TTableLocksWriteListTag {};
struct TTableLocksAffectedListTag {};
struct TTableLocksBreakShardListTag {};
struct TTableLocksBreakRangeListTag {};
struct TTableLocksWriteConflictShardListTag {};

///
class TTableLocks
    : public TSimpleRefCount<TTableLocks>
    , public TIntrusiveListItem<TTableLocks, TTableLocksReadListTag>
    , public TIntrusiveListItem<TTableLocks, TTableLocksWriteListTag>
    , public TIntrusiveListItem<TTableLocks, TTableLocksAffectedListTag>
    , public TIntrusiveListItem<TTableLocks, TTableLocksBreakShardListTag>
    , public TIntrusiveListItem<TTableLocks, TTableLocksBreakRangeListTag>
    , public TIntrusiveListItem<TTableLocks, TTableLocksWriteConflictShardListTag>
{
    friend class TSysLocks;

public:
    using TPtr = TIntrusivePtr<TTableLocks>;

    static constexpr ui32 SavedKeys = 64;

    TTableLocks(const TPathId& tableId)
        : TableId(tableId)
        , RuntimeLocks(*this)
    {}

    ~TTableLocks();

    template<class TTag>
    bool IsInList() const {
        using TItem = TIntrusiveListItem<TTableLocks, TTag>;
        return !static_cast<const TItem*>(this)->Empty();
    }

    TPathId GetTableId() const { return TableId; }

    void AddShardLock(TLockInfo* lock);
    void AddPointLock(const TPointKey& point, TLockInfo* lock);
    void AddRangeLock(const TRangeKey& range, TLockInfo* lock);
    void AddWriteLock(TLockInfo* lock);
    void RemoveReadLock(TLockInfo* lock);
    void RemoveShardLock(TLockInfo* lock);
    void RemoveRangeLock(TLockInfo* lock);
    void RemoveWriteLock(TLockInfo* lock);

    ui64 NumKeyColumns() const {
        return KeyColumnTypes.size();
    }

    NScheme::TTypeInfo GetKeyColumnType(ui32 pos) const {
        Y_ENSURE(pos < KeyColumnTypes.size());
        return KeyColumnTypes[pos];
    }

    void UpdateKeyColumnsTypes(const TVector<NScheme::TTypeInfo>& keyTypes) {
        Y_ENSURE(KeyColumnTypes.size() <= keyTypes.size());
        if (KeyColumnTypes.size() < keyTypes.size()) {
            KeyColumnTypes = keyTypes;
            Ranges.MutableComparator().SetKeyTypes(keyTypes);
        }
    }

    bool HasShardLocks() const { return !ShardLocks.empty(); }
    bool HasRangeLocks() const { return Ranges.Size() > 0; }
    ui64 RangeCount() const { return Ranges.Size(); }

    void Clear() {
        Ranges.Clear();
        ShardLocks.clear();
        WriteLocks.clear();
    }

    template<class TCallback>
    void ForEachRangeLock(TCallback&& callback) {
        Ranges.EachRange([&callback](const TRangeTreapTraits::TRange&, TLockInfo* lock) {
            callback(lock);
            return true;
        });
    }

    template<class TCallback>
    void ForEachShardLock(TCallback&& callback) {
        for (TLockInfo* lock : ShardLocks) {
            callback(lock);
        }
    }

    template<class TCallback>
    void ForEachWriteLock(TCallback&& callback) {
        for (TLockInfo* lock : WriteLocks) {
            callback(lock);
        }
    }

public:
    class TRuntimeLockHolder;
    class TRuntimeLockHolderList : public TIntrusiveList<TRuntimeLockHolder> {
        friend TTableLocks;

    public:
        ~TRuntimeLockHolderList();

    private:
        THashMap<TLockInfo::TPtr, TRuntimeLockHolder*> LockTails;
    };

private:
    class TRuntimeLockKeyComparator {
    public:
        using is_transparent = void;

        TRuntimeLockKeyComparator(const TTableLocks& self)
            : Self(self)
        {}

        bool operator()(TConstArrayRef<TCell> a, TConstArrayRef<TCell> b) const {
            return Self.CompareRuntimeLockKeys(a, b) < 0;
        }

    private:
        const TTableLocks& Self;
    };

    int CompareRuntimeLockKeys(TConstArrayRef<TCell> a, TConstArrayRef<TCell> b) const {
        Y_ENSURE(a.size() <= KeyColumnTypes.size());
        Y_ENSURE(b.size() <= KeyColumnTypes.size());
        // Note: prefix is treated like a full range
        // Note: we cannot really handle prefixes right now
        return CompareTypedCellVectors(a.data(), b.data(), KeyColumnTypes.data(), std::min(a.size(), b.size()));
    }

private:
    using TRuntimeLocks = std::map<TOwnedCellVec, TRuntimeLockHolderList, TRuntimeLockKeyComparator>;

public:
    class TRuntimeLockHolder
        : private TIntrusiveListItem<TRuntimeLockHolder>
    {
        friend TTableLocks;
        friend TIntrusiveList<TRuntimeLockHolder>;
        friend TIntrusiveListItem<TRuntimeLockHolder>;

    public:
        TRuntimeLockHolder()
            : Self(nullptr)
        {}

        ~TRuntimeLockHolder() {
            Reset();
        }

        TRuntimeLockHolder(TRuntimeLockHolder&& rhs) noexcept
            : Self(rhs.Self)
            , Key(rhs.Key)
            , Lock(std::move(rhs.Lock))
        {
            LinkBefore(&rhs);
            rhs.Unlink();
            rhs.Self = nullptr;
            rhs.Lock = nullptr;
            if (Self) {
                Self->MovedRuntimeLock(Key, this, &rhs);
            }
        }

        TRuntimeLockHolder& operator=(TRuntimeLockHolder&& rhs) {
            if (this != &rhs) [[likely]] {
                Reset();
                Self = rhs.Self;
                Key = rhs.Key;
                Lock = std::move(rhs.Lock);
                LinkBefore(&rhs);
                rhs.Unlink();
                rhs.Self = nullptr;
                rhs.Lock = nullptr;
                if (Self) {
                    Self->MovedRuntimeLock(Key, this, &rhs);
                }
            }
            return *this;
        }

        bool IsValid() const {
            return Self && !Empty();
        }

        bool IsOwner() const {
            if (IsValid()) {
                Y_ENSURE(!Key->second.Empty());
                return Key->second.Front() == this;
            }

            return false;
        }

        void Reset() {
            if (Self && !Empty()) {
                Self->RemoveRuntimeLock(Key, this);
            }
            Self = nullptr;
        }

        const TRuntimeLockHolder& Predecessor() const {
            Y_ENSURE(IsValid());
            Y_ENSURE(!IsOwner());
            return *Prev()->Node();
        }

        const TLockInfo::TPtr& GetLock() const {
            return Lock;
        }

    private:
        TRuntimeLockHolder(TTableLocks* self, TRuntimeLocks::iterator key, TLockInfo::TPtr lock)
            : Self(self)
            , Key(key)
            , Lock(std::move(lock))
        {}

    private:
        TTableLocks* Self;
        TRuntimeLocks::iterator Key;
        TLockInfo::TPtr Lock;

    public:
        TAsyncEvent OnChangedEvent;
    };

    TRuntimeLockHolder AddRuntimeLock(TConstArrayRef<TCell> key, TLockInfo::TPtr lock);

private:
    void MovedRuntimeLock(TRuntimeLocks::iterator it, TRuntimeLockHolder* holder, TRuntimeLockHolder* was);
    void RemoveRuntimeLock(TRuntimeLocks::iterator it, TRuntimeLockHolder* holder);

private:
    const TPathId TableId;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;
    TRangeTreap<TLockInfo*> Ranges;
    THashSet<TLockInfo*> ShardLocks;
    THashSet<TLockInfo*> WriteLocks;
    TRuntimeLocks RuntimeLocks;
};

using TRuntimeLockHolder = TTableLocks::TRuntimeLockHolder;

/// Owns and manages locks
class TLockLocker {
    friend class TSysLocks;
    friend class TLockInfo;

public:
    /// Prevent unlimited locks count growth
    static ui64 LockLimit();

    /// Prevent unlimited range count growth
    static ui64 LockRangesLimit();

    /// Prevent unlimited number of total ranges
    static ui64 TotalRangesLimit();

    /// Make it possible to override defaults (e.g. for tests)
    static void SetLockLimit(ui64 newLimit);
    static void SetLockRangesLimit(ui64 newLimit);
    static void SetTotalRangesLimit(ui64 newLimit);

    /// We don't expire locks until this time limit after they are created
    static constexpr TDuration LockTimeLimit() { return TDuration::Minutes(5); }

    template <typename T>
    TLockLocker(const T * self)
        : Self(new TLocksDataShardAdapter<T>(self))
    {}

    ~TLockLocker() {
        for (auto& t : Tables)
            t.second->Clear();
        Tables.clear();
    }

    void AddPointLock(TLockInfo* lock, const TPointKey& key);
    void AddRangeLock(TLockInfo* lock, const TRangeKey& key);
    void MakeShardLock(TLockInfo* lock);
    void UndoShardLock(TLockInfo* lock);
    void AddShardLock(const TLockInfo::TPtr& lock, TIntrusiveList<TTableLocks, TTableLocksReadListTag>& readTables);
    void AddWriteLock(const TLockInfo::TPtr& lock, TIntrusiveList<TTableLocks, TTableLocksWriteListTag>& writeTables);

    TLockInfo::TPtr GetLock(ui64 lockTxId) const;
    TLockInfo::TPtr GetLock(ui64 lockTxId, const TRowVersion& at) const;

    ui64 LocksCount() const { return Locks.size(); }
    ui64 BrokenLocksCount() const { return BrokenLocksCount_; }
    ui64 TrackingOnlyLocksCount() const { return TrackingOnlyLocksCount_; }

    void BreakLocks(TIntrusiveList<TLockInfo, TLockInfoBreakListTag>& locks, const TRowVersion& at);
    void ForceBreakLock(ui64 lockId);
    void RemoveLock(ui64 lockTxId, ILocksDb* db);

    TLockInfo* FindLockPtr(ui64 lockId) const {
        auto it = Locks.find(lockId);
        if (it != Locks.end()) {
            return it->second.Get();
        } else {
            return nullptr;
        }
    }

    TTableLocks* FindTablePtr(const TTableId& tableId) const {
        auto it = Tables.find(tableId.PathId);
        if (it != Tables.end()) {
            return it->second.Get();
        } else {
            return nullptr;
        }
    }

    bool TableHasRangeLocks(const TTableId& tableId) const {
        auto it = Tables.find(tableId.PathId);
        if (it == Tables.end())
            return false;
        return it->second->HasRangeLocks();
    }

    TPointKey MakePoint(const TTableId& tableId, TConstArrayRef<TCell> point) const {
        return TPointKey{
            GetTableLocks(tableId),
            TOwnedCellVec(point),
        };
    }

    TRangeKey MakeRange(const TTableId& tableId, const TTableRange& range) const {
        Y_ENSURE(!range.Point);
        return TRangeKey{
            GetTableLocks(tableId),
            TOwnedCellVec(range.From),
            TOwnedCellVec(range.To),
            range.InclusiveFrom,
            range.InclusiveTo,
        };
    }

    void UpdateSchema(const TPathId& tableId, const TVector<NScheme::TTypeInfo>& keyColumnTypes);
    void RemoveSchema(const TPathId& tableId, ILocksDb* db);
    bool ForceShardLock(
        const TLockInfo::TPtr& lock,
        const TIntrusiveList<TTableLocks,
        TTableLocksReadListTag>& readTables, ui64 newRanges);

    void ScheduleBrokenLock(TLockInfo* lock);
    void ScheduleRemoveBrokenRanges(ui64 lockId, const TRowVersion& at);

    TPendingSubscribeLock NextPendingSubscribeLock() {
        TPendingSubscribeLock result;
        if (!PendingSubscribeLocks.empty()) {
            result = PendingSubscribeLocks.front();
            PendingSubscribeLocks.pop_front();
        }
        return result;
    }

    void RemoveSubscribedLock(ui64 lockId, ILocksDb* db);

    ui32 Generation() const { return Self->Generation(); }
    ui64 IncCounter() { return Counter++; };

    void Clear() {
        for (auto& pr : Tables) {
            pr.second->Clear();
        }
        Locks.clear();
        AncestorCount = 0;
        TrackingOnlyLocksCount_ = 0;
        PessimisticLocksCount_ = 0;
        ShardLocks.clear();
        BrokenLocks.Clear();
        CleanupPending.clear();
        CleanupCandidates.clear();
        PendingSubscribeLocks.clear();
        PendingRestoreRemoveQueue.Clear();
        PendingRestoreBreakQueue.Clear();
    }

    const THashMap<ui64, TLockInfo::TPtr>& GetLocks() const {
        return Locks;
    }

    const THashMap<ui64, TLockInfo::TPtr>& GetRemovedLocks() const {
        return RemovedLocks;
    }

private:
    const THolder<TLocksDataShard> Self;
    THashMap<ui64, TLockInfo::TPtr> Locks; // key is LockId
    THashMap<ui64, TLockInfo::TPtr> RemovedLocks; // key is LockId
    THashMap<TPathId, TTableLocks::TPtr> Tables;
    THashSet<ui64> ShardLocks;
    // A list of locks that have ranges (from oldest to newest)
    TIntrusiveList<TLockInfo, TLockInfoRangesListTag> LocksWithRanges;
    // A list of locks that may be removed when enough time passes
    TIntrusiveList<TLockInfo, TLockInfoExpireListTag> ExpireQueue;
    // A list of broken, but not yet removed locks
    TIntrusiveList<TLockInfo, TLockInfoBrokenPersistentListTag> BrokenPersistentLocks;
    TIntrusiveList<TLockInfo, TLockInfoBrokenListTag> BrokenLocks;
    size_t BrokenLocksCount_ = 0;
    size_t TrackingOnlyLocksCount_ = 0;
    // Count live pessimistic LockIds, including those still waiting for their first row.
    size_t PessimisticLocksCount_ = 0;
    size_t AncestorCount = 0;
    // A queue of locks that need their ranges to be cleaned up
    TVector<ui64> CleanupPending;
    TPriorityQueue<TVersionedLockId> CleanupCandidates;
    TList<TPendingSubscribeLock> PendingSubscribeLocks;
    ui64 Counter = 0;

    TIntrusiveList<TLockInfo, TLockInfoExpireListTag> PendingRestoreRemoveQueue;
    TIntrusiveList<TLockInfo, TLockInfoExpireListTag> PendingRestoreBreakQueue;

    TTableLocks::TPtr GetTableLocks(const TTableId& table) const {
        auto it = Tables.find(table.PathId);
        Y_ENSURE(it != Tables.end());
        return it->second;
    }

    void RemoveBrokenRanges();

    TLockInfo::TPtr GetOrAddLock(ui64 lockId, ui32 lockNodeId);
    TLockInfo::TPtr AddLock(const ILocksDb::TLockRow& row);
    TLockInfo::TPtr AddLockToPersist(ui64 lockId, ui32 lockNodeId);
    TLockInfo::TPtr RestoreInMemoryLock(const ILocksDb::TLockRow& row);
    void RemoveOneLock(ui64 lockId, ILocksDb* db = nullptr);

    void SaveBrokenPersistentLocks(ILocksDb* db);
};

/// A portion of locks update
struct TLocksUpdate {
    ui64 LockTxId = 0;
    ui32 LockNodeId = 0;
    // The current query's SpanId. Used as VictimQuerySpanId on the lock and as initial BreakerQuerySpanId on conflicts.
    ui64 QuerySpanId = 0;
    // Optional explicit override for breaker attribution, otherwise resolved from conflict data or QuerySpanId.
    ui64 BreakerQuerySpanId = 0;
    bool BreakerQuerySpanIdExplicitlySet = false;
    // QuerySpanId captured at the moment a lock break is first detected (AddBreakLock).
    ui64 ConflictBreakerQuerySpanId = 0;
    TLockInfo::TPtr Lock;

    struct TWriteSeqNumUpdate {
        const ui64 WriterIndex;
        enum class EStatus { Fresh, Duplicate, BadRequest, LocksBroken, WrongShardState, AncestorLimit };
        struct TResult {
            EStatus Status;
            TString Error;
            TString SerializedResult;
        };
        struct TBranchUpdate {
            TLockKey Key;
            TWriteSeqNumBranch Branch;
        };

        // Echoes include duplicates; only fresh operations produce branch updates.
        THashMap<TLockKey, THashSet<TPathId>, TLockKeyHash> EchoLocks;
        // Pending updates for both current and ancestor chains.
        TVector<TBranchUpdate> Branches;
        THashSet<TLockKey, TLockKeyHash> NewLocks;
        std::optional<ui64> GcWriteSeqNum;
        // ApplyLocks sets this only after publishing all prepared branch updates.
        bool Applied = false;

        // Validate and classify one operation, staging changes until ApplyLocks.
        TResult StageOperation(const TLockInfo* lock, ui64 currentShard, TConstArrayRef<ui64> ancestors,
            ui64 writeSeqNum, const TPathId& table);

        explicit TWriteSeqNumUpdate(ui64 writerIndex, size_t availableAncestors = TAncestorLock::MaxPerShard)
            : WriterIndex(writerIndex)
            , AvailableAncestors(availableAncestors)
        {}

    private:
        struct TSelectedLock {
            TLockKey Key;
            const TWriteSeqNumState* Original = nullptr;
        };

        // Select the first logical lock along the path, or stage its creation at WSN=1.
        std::optional<TResult> SelectLogicalLock(const TLockInfo* lock, TConstArrayRef<ui64> path,
            ui64 writeSeqNum, TSelectedLock& selected);
        // Classify against staged history and collect fresh updates and lock echoes.
        TResult ClassifyWriteSeqNum(const TLockInfo* lock, const TSelectedLock& selected,
            TVector<ui64> path, ui64 writeSeqNum, const TPathId& table);

        // Staging does not change the shard's quota. NewLocks tracks slots
        // already claimed by earlier operations in this request.
        const size_t AvailableAncestors;
        THashMap<TLockKey, TWriteSeqNumState, TLockKeyHash> StagedStates;
        bool SeenCurrent = false;
    };

    TMaybe<TWriteSeqNumUpdate> WriteSeqNumUpdate;

    // Returns effective BreakerQuerySpanId: explicit override (commit path) if set,
    // then conflict-derived SpanId (from AddBreakLock), then falls back to QuerySpanId.
    ui64 GetEffectiveBreakerQuerySpanId() const {
        if (BreakerQuerySpanId != 0) return BreakerQuerySpanId;
        if (ConflictBreakerQuerySpanId != 0) return ConflictBreakerQuerySpanId;
        return QuerySpanId;
    }

    TStackVec<TPointKey, 4> PointLocks;
    TStackVec<TRangeKey, 4> RangeLocks;

    TIntrusiveList<TTableLocks, TTableLocksReadListTag> ReadTables;
    TIntrusiveList<TTableLocks, TTableLocksWriteListTag> WriteTables;
    TIntrusiveList<TTableLocks, TTableLocksAffectedListTag> AffectedTables;

    TIntrusiveList<TLockInfo, TLockInfoBreakListTag> BreakLocks;
    TIntrusiveList<TTableLocks, TTableLocksBreakShardListTag> BreakShardLocks;
    TIntrusiveList<TTableLocks, TTableLocksBreakRangeListTag> BreakRangeLocks;

    TIntrusiveList<TLockInfo, TLockInfoReadConflictListTag> ReadConflictLocks;
    TIntrusiveList<TLockInfo, TLockInfoWriteConflictListTag> WriteConflictLocks;
    TIntrusiveList<TTableLocks, TTableLocksWriteConflictShardListTag> WriteConflictShardLocks;
    absl::flat_hash_set<ui64> VolatileDependencies;

    TIntrusiveList<TLockInfo, TLockInfoEraseListTag> EraseLocks;

    TRowVersion CheckVersion = TRowVersion::Max();
    TRowVersion BreakVersion = TRowVersion::Min();

    bool BreakOwn = false;

    ~TLocksUpdate();

    bool HasLocks() const {
        return bool(AffectedTables) || bool(ReadConflictLocks) || bool(WriteConflictLocks)
            || HasSeqNumEchoes();
    }

    void AddRangeLock(const TRangeKey& range) {
        ReadTables.PushBack(range.Table.Get());
        AffectedTables.PushBack(range.Table.Get());
        RangeLocks.push_back(range);
    }

    void AddPointLock(const TPointKey& key) {
        ReadTables.PushBack(key.Table.Get());
        AffectedTables.PushBack(key.Table.Get());
        PointLocks.push_back(key);
    }

    void AddWriteLock(TTableLocks* table) {
        WriteTables.PushBack(table);
        AffectedTables.PushBack(table);
    }

    void AddBreakLock(TLockInfo* lock) {
        BreakLocks.PushBack(lock);
        CaptureConflictBreakerQuerySpanId();
    }

    void AddBreakShardLocks(TTableLocks* table) {
        BreakShardLocks.PushBack(table);
        CaptureConflictBreakerQuerySpanId();
    }

    void AddBreakRangeLocks(TTableLocks* table) {
        BreakRangeLocks.PushBack(table);
        CaptureConflictBreakerQuerySpanId();
    }

    // Capture the current QuerySpanId as ConflictBreakerQuerySpanId
    // the first time a lock break is detected during operation processing.
    void CaptureConflictBreakerQuerySpanId() {
        if (ConflictBreakerQuerySpanId == 0 && QuerySpanId != 0) {
            ConflictBreakerQuerySpanId = QuerySpanId;
        }
    }

    void FlattenBreakLocks() {
        while (BreakShardLocks) {
            TTableLocks* table = BreakShardLocks.PopFront();
            table->ForEachShardLock([this](TLockInfo* lock) {
                BreakLocks.PushBack(lock);
            });
        }
        while (BreakRangeLocks) {
            TTableLocks* table = BreakRangeLocks.PopFront();
            table->ForEachRangeLock([this](TLockInfo* lock) {
                BreakLocks.PushBack(lock);
            });
        }
    }

    void AddReadConflictLock(TLockInfo* lock) {
        ReadConflictLocks.PushBack(lock);
    }

    void AddWriteConflictLock(TLockInfo* lock) {
        WriteConflictLocks.PushBack(lock);
    }

    void AddWriteConflictShardLocks(TTableLocks* table) {
        WriteConflictShardLocks.PushBack(table);
    }

    void AddVolatileDependency(ui64 txId) {
        VolatileDependencies.insert(txId);
    }

    void AddEraseLock(TLockInfo* lock) {
        EraseLocks.PushBack(lock);
    }

    void BreakSetLocks() {
        BreakOwn = true;
    }

    bool HasSeqNumEchoes() const {
        if (!WriteSeqNumUpdate) {
            return false;
        }
        return !WriteSeqNumUpdate->EchoLocks.empty();
    }

    bool HasSeqNumUpdates() const {
        if (!WriteSeqNumUpdate) {
            return false;
        }
        return !WriteSeqNumUpdate->Branches.empty();
    }
};

struct TLocksCache {
    THashMap<ui64, TSysTables::TLocksTable::TLock> Locks;
};

enum class EEnsureCurrentLock {
    // New lock was created or an existing unbroken lock was found.
    Success,
    // Lock was already broken, this is not an error for some operations, e.g.
    // readonly snapshot operations may usually continue until they write.
    Broken,
    // Some constraint prevents adding new lock, e.g. there are too many locks
    // or not enough memory. This is usually similar to Broken.
    TooMany,
    // Operation must abort due to temporal violation. This may happen when
    // transaction was already marked committed or aborted in the transaction
    // map, but not yet fully compacted. New reads and especially writes may
    // cause inconsistencies or data corruption and cannot be performed.
    Abort,
    // Current lock does not exist
    Missing,
};

/// /sys/locks table logic
class TSysLocks {
    // Publish the first logical state together with the database transaction.
    void ActivateLock(TLockInfo& lock, ILocksDb& db);

public:
    using TLocksTable = TSysTables::TLocksTable;
    using TLock = TLocksTable::TLock;

    template <typename T>
    TSysLocks(const T * self)
        : Self(new TLocksDataShardAdapter<T>(self))
        , Locker(self)
    {}

    ui64 SelfShardId() const {
        return Self->TabletID();
    }

    void SetupUpdate(TLocksUpdate* update, ILocksDb* db = nullptr) {
        Y_ENSURE(!Update, "Cannot setup a recursive update");
        Y_ENSURE(update, "Cannot setup a nullptr update");
        Update = update;
        Db = db;
    }

    void ResetUpdate() {
        if (Y_LIKELY(Update)) {
            if (Update->Lock && Update->Lock->Empty()) {
                Locker.RemoveLock(Update->LockTxId, nullptr);
            }
            Update = nullptr;
            Db = nullptr;
        }
    }

    void SetAccessLog(TLocksCache* log) {
        AccessLog = log;
    }

    void SetCache(TLocksCache* cache) {
        Cache = cache;
    }

    ui64 CurrentLockTxId() const {
        Y_ENSURE(Update);
        return Update->LockTxId;
    }

    void UpdateSchema(const TPathId& tableId, const TVector<NScheme::TTypeInfo>& keyColumnTypes) {
        Locker.UpdateSchema(tableId, keyColumnTypes);
    }

    void RemoveSchema(const TPathId& tableId, ILocksDb* db) {
        Locker.RemoveSchema(tableId, db);
    }

    std::pair<TVector<TLock>, TVector<ui64>> ApplyLocks();
    ui64 ExtractLockTxId(const TArrayRef<const TCell>& syslockKey) const;
    TVector<ui64> ExtractVictimQuerySpanIds(const TVector<ui64>& lockIds) const;
    TMaybe<ui64> GetVictimQuerySpanIdForLock(ui64 lockTxId) const;
    TLock GetLock(const TArrayRef<const TCell>& syslockKey) const;
    void EraseLock(ui64 lockId);
    void EraseLock(const TArrayRef<const TCell>& syslockKey);
    void CommitLock(ui64 lockId, bool retainLock = false);
    void SetLock(const TTableId& tableId, const TArrayRef<const TCell>& key);
    void SetLock(const TTableId& tableId, const TTableRange& range);
    void SetWriteLock(const TTableId& tableId, const TArrayRef<const TCell>& key);
    void BreakLock(ui64 lockId);
    void BreakLocks(const TTableId& tableId, const TArrayRef<const TCell>& key);
    void AddReadConflict(ui64 conflictId);
    void AddWriteConflict(ui64 conflictId);
    void AddWriteConflict(const TTableId& tableId, const TArrayRef<const TCell>& key);
    // txId is TVolatileTxInfo::TxId, not a physical id from CommitTxIds.
    void AddVolatileDependency(ui64 txId);
    void BreakAllLocks(const TTableId& tableId);

    struct TBreakLocksStats {
        ui64 Broken = 0;
        ui64 Preserved = 0;
    };
    // Same as BreakAllLocks, but the listed locks survive. Used by the unsafe truncate to spare
    // the locks of the user transaction that issued it.
    TBreakLocksStats BreakAllLocksExcept(const TTableId& tableId, TConstArrayRef<ui64> preserveLockIds);
    void BreakSetLocks();
    bool IsMyKey(const TArrayRef<const TCell>& key) const;
    bool HasCurrentWriteLock(const TTableId& tableId) const;
    bool HasCurrentWriteLocks() const;
    bool HasWriteLocks(const TTableId& tableId) const;
    bool HasPessimisticLocks() const { return Locker.PessimisticLocksCount_ != 0; }

    TRuntimeLockHolder AddRuntimeLock(const TTableId& tableId, TConstArrayRef<TCell> key);

    /**
     * Ensures current update has a valid lock pointer
     *
     * Prerequisites: TSetupSysLocks with LockId and LocksDb is active, and
     *                operation is planning to set read or write locks.
     *
     * Returns Success when a new lock is allocated or an existing (unbroken)
     * lock is found. Returns Broken when a lock is likely to fail, e.g. due
     * to memory or other constraints. Returns Abort when operation must abort
     * early, e.g. because the given LockId cannot be reused.
     */
    EEnsureCurrentLock EnsureCurrentLock(bool createMissing = true);

    ui64 LocksCount() const { return Locker.LocksCount(); }
    ui64 BrokenLocksCount() const { return Locker.BrokenLocksCount(); }
    ui64 TrackingOnlyLocksCount() const { return Locker.TrackingOnlyLocksCount(); }

    TLockInfo::TPtr GetRawLock(ui64 lockTxId) const {
        return Locker.GetLock(lockTxId);
    }

    TLockInfo::TPtr GetRawLock(ui64 lockTxId, const TRowVersion& at) const {
        return Locker.GetLock(lockTxId, at);
    }

    bool IsBroken(ui64 lockTxId, const TRowVersion& at = TRowVersion::Max()) const {
        TLockInfo::TPtr txLock = Locker.GetLock(lockTxId);
        if (txLock) {
            return txLock->IsBroken(at);
        }
        return true;
    }

    TPendingSubscribeLock NextPendingSubscribeLock() {
        return Locker.NextPendingSubscribeLock();
    }

    void RemoveSubscribedLock(ui64 lockId, ILocksDb* db) {
        Locker.RemoveSubscribedLock(lockId, db);
    }

    void UpdateCounters();
    void UpdateCounters(ui64 counter);

    bool Load(ILocksDb& db);
    void Load(TVector<ILocksDb::TLockRow> rows);
    size_t AvailableAncestorLocks() const;
    bool RejectAncestorLimit();

    /**
     * Restores in-memory lock state migrated from previous generations
     *
     * May also enqueue some persistent changes to be applied later.
     */
    void RestoreInMemoryLocks(THashMap<ui64, ILocksDb::TLockRow>&& rows);

    /**
     * Restores persistent lock state migrated from previous generations
     *
     * Returns true after performing some enqueued persistent changes, or false
     * when there are no changes and the queue is empty. Caller needs to call
     * this method until it returns false, possibly spanning multiple tablet
     * transactions.
     */
    bool RestorePersistentState(ILocksDb* db);

    const THashMap<ui64, TLockInfo::TPtr>& GetLocks() const {
        return Locker.GetLocks();
    }

    const THashMap<ui64, TLockInfo::TPtr>& GetRemovedLocks() const {
        return Locker.GetRemovedLocks();
    }

    TMaybe<ui64> GetCurrentBreakerQuerySpanId() const {
        if (Update) {
            ui64 effective = Update->GetEffectiveBreakerQuerySpanId();
            if (effective != 0) {
                return effective;
            }
        }
        return Nothing();
    }

    // Override BreakerQuerySpanId for the current update.
    void SetBreakerQuerySpanId(ui64 querySpanId) {
        if (Update && querySpanId != 0) {
            Update->BreakerQuerySpanId = querySpanId;
            Update->BreakerQuerySpanIdExplicitlySet = true;
        }
    }

    bool RestoreLockFromSplitSrc(ILocksDb::TLockRow&& row, ILocksDb& db, TString* error = nullptr);
    void RestoreConflictFromSplitSrc(ui64 lockId, ui64 conflictId, ILocksDb& db);

private:
    THolder<TLocksDataShard> Self;
    // Retain a rejected LockId and its owner for ordinary lock cleanup.
    TLockInfo::TPtr PersistBrokenLock(ui64 lockId, ui32 nodeId, ILocksDb& db);
    TLockLocker Locker;
    TLocksUpdate* Update = nullptr;
    TLocksCache* AccessLog = nullptr;
    TLocksCache* Cache = nullptr;
    ILocksDb* Db = nullptr;

    TLock MakeLock(
        ui64 lockTxId, ui64 shardId, ui64 createdOn, ui32 generation, ui64 counter,
        const TPathId& pathId, bool hasWrites, TLockWriteSeqNum writeSeqNum) const;
    TLock MakeAndLogLock(
        ui64 lockTxId, ui64 shardId, ui32 generation, ui64 counter,
        const TPathId& pathId, bool hasWrites, TLockWriteSeqNum writeSeqNum) const;

    static ui64 GetLockId(const TArrayRef<const TCell>& key) {
        ui64 lockId;
        bool ok = TLocksTable::ExtractKey(key, TLocksTable::EColumns::LockId, lockId);
        Y_ENSURE(ok);
        return lockId;
    }
};

} // namespace NDataShard
} // namespace NKikimr
