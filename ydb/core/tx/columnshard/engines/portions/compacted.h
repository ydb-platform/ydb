#pragma once
#include "portion_info.h"

#include <ydb/core/tx/columnshard/common/thread_safe_optional.h>

namespace NKikimr::NOlap {

class TCompactedPortionInfo: public TPortionInfo {
private:
    TSnapshot AppearanceSnapshot;
    TThreadSafeOptional<TSnapshot> RemoveSnapshot;
    using TBase = TPortionInfo;
    friend class TCompactedPortionInfoConstructor;
    virtual void DoSaveMetaToDatabase(const std::vector<TUnifiedBlobId>& blobIds, NIceDb::TNiceDb& db) const override;

    size_t GetFixedSize() const override {
        return sizeof(*this);
    }

    const TSnapshot* GetRemoveSnapshot() const override {
        return RemoveSnapshot.Has() ? &RemoveSnapshot.Get() : nullptr;
    }

    bool DoIsVisible(const TSnapshot& snapshot) const override {
        return AppearanceSnapshot <= snapshot && !IsRemovedFor(snapshot) && RecordSnapshotMin(std::nullopt) <= snapshot;
    }

    virtual EPortionType GetPortionType() const override {
        return EPortionType::Compacted;
    }

    virtual std::shared_ptr<TPortionInfo> MakeCopy() const override {
        return std::make_shared<TCompactedPortionInfo>(*this);
    }

    virtual bool IsCommitted() const override {
        return true;
    }

    virtual bool IsAborted() const override {
        return false;
    }

public:
    explicit TCompactedPortionInfo(TPortionMeta&& meta, const TSnapshot& appearanceSnapshot = TSnapshot::Zero())
        : TBase(std::move(meta))
        , AppearanceSnapshot(appearanceSnapshot)
    {
    }

    void SetRemoveSnapshot(const TSnapshot& snapshot) override {
        YDB_LOG_ENSURE(!RemoveSnapshot.Has() && snapshot.Valid(), {"snapshot", snapshot});
        RemoveSnapshot.Set(snapshot);
    }

    virtual void FillDefaultColumn(
        NAssembling::TColumnAssemblingInfo& /*column*/, const std::optional<TSnapshot>& /*defaultSnapshot*/) const override {
        //        YDB_LOG_VERIFY(false);
    }

    virtual NSplitter::TEntityGroups GetEntityGroupsByStorageId(
        const TString& specialTier, const IStoragesManager& storages, const TIndexInfo& indexInfo) const override;
    virtual const TString& GetColumnStorageId(const ui32 columnId, const TIndexInfo& indexInfo) const override;
    virtual const TString& GetEntityStorageId(const ui32 columnId, const TIndexInfo& indexInfo) const override;
    virtual const TString& GetIndexStorageId(const ui32 indexId, const TIndexInfo& indexInfo) const override;
    virtual std::unique_ptr<TPortionInfoConstructor> BuildConstructor(const bool withMetadata) const override;
    virtual const TSnapshot& RecordSnapshotMin(const std::optional<TSnapshot>& /*snapshotDefault*/) const override;
    virtual const TSnapshot& RecordSnapshotMax(const std::optional<TSnapshot>& /*snapshotDefault*/) const override;

    const TSnapshot& GetAppearanceSnapshotVerified() const override {
        return AppearanceSnapshot;
    }
};

/// Ensure that TPortionInfo can be effectively assigned by moving the value.
static_assert(std::is_nothrow_move_assignable<TCompactedPortionInfo>::value);

/// Ensure that TPortionInfo can be effectively constructed by moving the value.
static_assert(std::is_nothrow_move_constructible<TCompactedPortionInfo>::value);

}   // namespace NKikimr::NOlap
