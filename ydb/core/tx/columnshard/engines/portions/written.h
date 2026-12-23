#pragma once
#include "portion_info.h"

#include <ydb/core/tx/columnshard/common/copyable_atomic.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>

#include <atomic>

namespace NKikimr::NOlap {

class TWrittenPortionInfoConstructor;
class IDbWrapper;

class TWrittenPortionInfo: public TPortionInfo {
private:
    using TBase = TPortionInfo;

    friend class TWrittenPortionInfoConstructor;

    enum class EState: ui8 {
        Uncommitted,
        Committed,
        Removed,
        Aborted,
    };

    TInsertWriteId InsertWriteId;
    // The shard sets each snapshot once, before publishing the new state to scan threads.
    TSnapshot CommitSnapshot = TSnapshot::Zero();
    TSnapshot RemoveSnapshot = TSnapshot::Zero();
    TCopyableAtomic<EState> State{ EState::Uncommitted };

    EState GetState() const {
        return State.load(std::memory_order_acquire);
    }

    static bool HasRemoval(EState state) {
        return state == EState::Removed || state == EState::Aborted;
    }

    virtual void DoSaveMetaToDatabase(const std::vector<TUnifiedBlobId>& blobIds, NIceDb::TNiceDb& db) const override;

    virtual EPortionType GetPortionType() const override {
        return EPortionType::Written;
    }

    size_t GetFixedSize() const override {
        return sizeof(*this);
    }

    const TSnapshot* GetRemoveSnapshot() const override {
        return HasRemoval(GetState()) ? &RemoveSnapshot : nullptr;
    }

    bool DoIsVisible(const TSnapshot& snapshot) const override {
        const auto state = GetState();
        if (state == EState::Uncommitted || state == EState::Aborted) {
            return false;
        }
        return CommitSnapshot <= snapshot && (state != EState::Removed || snapshot < RemoveSnapshot);
    }

    virtual std::shared_ptr<TPortionInfo> MakeCopy() const override {
        return std::make_shared<TWrittenPortionInfo>(*this);
    }

    virtual TString DoDebugString(const bool /*withDetails*/) const override {
        TStringBuilder sb;
        if (HasCommitSnapshot()) {
            sb << "cs:" << CommitSnapshot.DebugString() << ";aborted:" << IsAborted() << ";";
        }
        sb << "wi:" << (ui64)InsertWriteId << ";";
        return sb;
    }

public:
    virtual void FillDefaultColumn(NAssembling::TColumnAssemblingInfo& column, const std::optional<TSnapshot>& defaultSnapshot) const override;

    void CommitToDatabase(IDbWrapper& wrapper);

    virtual NSplitter::TEntityGroups GetEntityGroupsByStorageId(
        const TString& specialTier, const IStoragesManager& storages, const TIndexInfo& /*indexInfo*/) const override {
        const TString& storageId = [&]() {
            if (specialTier && specialTier != IStoragesManager::DefaultStorageId) {
                return specialTier;
            }
            return IStoragesManager::DefaultStorageId;
        }();
        NSplitter::TEntityGroups groups(storages.GetOperatorVerified(storageId)->GetBlobSplitSettings(), storageId);
        return groups;
    }

    virtual const TString& GetColumnStorageId(const ui32 /*columnId*/, const TIndexInfo& /*indexInfo*/) const override {
        if (GetMeta().GetTierName()) {
            return GetMeta().GetTierName();
        }
        return NBlobOperations::TGlobal::DefaultStorageId;
    }

    virtual const TString& GetEntityStorageId(const ui32 columnId, const TIndexInfo& indexInfo) const override {
        if (indexInfo.GetIndexOptional(columnId)) {
            return GetIndexStorageId(columnId, indexInfo);
        }
        return GetColumnStorageId(columnId, indexInfo);
    }

    virtual const TString& GetIndexStorageId(const ui32 indexId, const TIndexInfo& indexInfo) const override {
        if (indexInfo.GetIndexVerified(indexId)->GetInheritPortionStorage()) {
            return GetColumnStorageId(0, indexInfo);
        } else {
            return IStoragesManager::DefaultStorageId;
        }
    }

    virtual std::unique_ptr<TPortionInfoConstructor> BuildConstructor(const bool withMetadata) const override;

    TWrittenPortionInfo(TPortionMeta&& meta, TInsertWriteId insertWriteId)
        : TBase(std::move(meta))
        , InsertWriteId(insertWriteId)
    {
<<<<<<< HEAD
        //        AFL_VERIFY(!GetMeta().GetTierName());
=======
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
    }

    bool HasCommitSnapshot() const {
        return GetState() != EState::Uncommitted;
    }

    virtual bool IsCommitted() const override {
        return HasCommitSnapshot();
    }

    virtual bool IsAborted() const override {
        return GetState() == EState::Aborted;
    }

    const TSnapshot& GetCommitSnapshotVerified() const {
<<<<<<< HEAD
        AFL_VERIFY(HasCommitSnapshot());
        return CommitSnapshot.Get();
    }

    std::optional<TSnapshot> GetCommitSnapshotOptional() const {
        return CommitSnapshot.GetOptional();
    }

    TInsertWriteId GetInsertWriteId() const {
        AFL_VERIFY(!!InsertWriteId);
        return *InsertWriteId;
    }

    void SetCommitSnapshot(const TSnapshot& value) {
        AFL_VERIFY(!!InsertWriteId);
        AFL_VERIFY(!HasCommitSnapshot());
        AFL_VERIFY(value.Valid());
        CommitSnapshot.Set(value);
    }

    virtual const TSnapshot& RecordSnapshotMin(const std::optional<TSnapshot>& snapshotDefault = std::nullopt) const override {
        if (CommitSnapshot.Has()) {
            return CommitSnapshot.Get();
        } else {
            AFL_VERIFY(snapshotDefault);
            return *snapshotDefault;
=======
        YDB_LOG_ENSURE(HasCommitSnapshot(), {"portionId", GetPortionId()});
        return CommitSnapshot;
    }

    TInsertWriteId GetInsertWriteId() const {
        return InsertWriteId;
    }

    void Commit(const TSnapshot& snapshot) {
        YDB_LOG_ENSURE(GetState() == EState::Uncommitted && snapshot.Valid(), {"snapshot", snapshot});
        CommitSnapshot = snapshot;
        State.store(EState::Committed, std::memory_order_release);
    }

    void Abort(const TSnapshot& snapshot) {
        YDB_LOG_ENSURE(GetState() == EState::Uncommitted && snapshot.Valid(), {"snapshot", snapshot});
        CommitSnapshot = snapshot;
        RemoveSnapshot = snapshot;
        State.store(EState::Aborted, std::memory_order_release);
    }

    void SetRemoveSnapshot(const TSnapshot& snapshot) override {
        YDB_LOG_ENSURE(GetState() == EState::Committed && snapshot.Valid() && snapshot != CommitSnapshot,
            {"snapshot", snapshot}, {"commit", CommitSnapshot});
        RemoveSnapshot = snapshot;
        State.store(EState::Removed, std::memory_order_release);
    }

    const TSnapshot& RecordSnapshotMin(const std::optional<TSnapshot>& snapshotDefault = std::nullopt) const override {
        if (HasCommitSnapshot()) {
            return CommitSnapshot;
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
        }
        YDB_LOG_ENSURE(snapshotDefault, {"portionId", GetPortionId()});
        return *snapshotDefault;
    }

<<<<<<< HEAD
    virtual const TSnapshot& RecordSnapshotMax(const std::optional<TSnapshot>& snapshotDefault = std::nullopt) const override {
        if (CommitSnapshot.Has()) {
            return CommitSnapshot.Get();
        } else {
            AFL_VERIFY(snapshotDefault);
            return *snapshotDefault;
=======
    const TSnapshot& RecordSnapshotMax(const std::optional<TSnapshot>& snapshotDefault = std::nullopt) const override {
        return RecordSnapshotMin(snapshotDefault);
    }

    bool MayGetForScanAt(const TSnapshot& snapshot) const override {
        // A scan may need a portion invisible at its snapshot to detect conflicts or read its own writes.
        const auto state = GetState();
        if (state == EState::Aborted) {
            return false;
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
        }
        return state != EState::Removed || snapshot < RemoveSnapshot;
    }
};

/// Ensure that TWrittenPortionInfo can be effectively assigned by moving the value.
static_assert(std::is_nothrow_move_assignable<TWrittenPortionInfo>::value);

/// Ensure that TWrittenPortionInfo can be effectively constructed by moving the value.
static_assert(std::is_nothrow_move_constructible<TWrittenPortionInfo>::value);

}   // namespace NKikimr::NOlap
