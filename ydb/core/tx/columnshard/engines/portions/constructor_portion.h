#pragma once
#include "compacted.h"
#include "constructor_meta.h"
#include "written.h"

#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>

#include <ydb/library/accessor/accessor.h>

namespace NKikimr::NOlap {

class TColumnChunkLoadContextV1;
class TIndexChunkLoadContext;
class TPortionAccessorConstructor;

class TPortionInfoConstructor {
protected:
    bool Constructed = false;
    YDB_ACCESSOR_DEF(TInternalPathId, PathId);
    std::optional<ui64> PortionId;

    TPortionMetaConstructor MetaConstructor;

protected:
    std::optional<TSnapshot> RemoveSnapshot;

private:
    std::optional<ui64> SchemaVersion;
    std::optional<ui64> ShardingVersion;

    TPortionInfoConstructor(const TPortionInfoConstructor&) = default;
    TPortionInfoConstructor& operator=(const TPortionInfoConstructor&) = default;

    TPortionInfoConstructor(TPortionInfo&& portion)
        : PathId(portion.GetPathId())
        , PortionId(portion.GetPortionId())
        , RemoveSnapshot(portion.GetRemoveSnapshotOptional())
        , SchemaVersion(portion.GetSchemaVersionVerified())
        , ShardingVersion(portion.GetShardingVersionOptional())
    {
        MetaConstructor = TPortionMetaConstructor(std::move(portion.Meta));
    }

    virtual std::shared_ptr<TPortionInfo> BuildPortionImpl(TPortionMeta&& meta) = 0;

    friend class TPortionAccessorConstructor;

public:
    TPortionInfoConstructor(TPortionInfoConstructor&&) noexcept = default;
    TPortionInfoConstructor& operator=(TPortionInfoConstructor&&) noexcept = default;

    virtual ~TPortionInfoConstructor() = default;

    virtual EPortionType GetType() const = 0;

    TPortionInfoConstructor(const TPortionInfo& portion, const bool withMetadata)
        : PathId(portion.GetPathId())
        , PortionId(portion.GetPortionId())
        , SchemaVersion(portion.GetSchemaVersionVerified())
        , ShardingVersion(portion.GetShardingVersionOptional())
    {
        if (withMetadata) {
            MetaConstructor = TPortionMetaConstructor(portion.Meta);
        }
    }

    void SetPortionId(const ui64 value) {
        YDB_LOG_VERIFY(value);
        PortionId = value;
    }

    void AddMetadata(const ISnapshotSchema& snapshotSchema, const ui32 deletionsCount, const NArrow::TFirstLastSpecialKeys& firstLastRecords,
        const std::optional<NArrow::TMinMaxSpecialKeys>& minMaxSpecial) {
        MetaConstructor.FillMetaInfo(firstLastRecords, deletionsCount, minMaxSpecial, snapshotSchema.GetIndexInfo());
    }

    ui64 GetPortionIdVerified() const {
        YDB_LOG_VERIFY(PortionId);
        YDB_LOG_VERIFY(*PortionId);
        return *PortionId;
    }

    TPortionMetaConstructor& MutableMeta() {
        return MetaConstructor;
    }

    const TPortionMetaConstructor& GetMeta() const {
        return MetaConstructor;
    }

    TPortionAddress GetAddress() const {
        return TPortionAddress(PathId, GetPortionIdVerified());
    }

    bool HasRemoveSnapshot() const {
        return !!RemoveSnapshot;
    }

    TPortionInfoConstructor(const TInternalPathId pathId, const ui64 portionId)
        : PathId(pathId)
        , PortionId(portionId)
    {
        YDB_LOG_VERIFY(PathId);
        YDB_LOG_VERIFY(PortionId);
    }

    TPortionInfoConstructor(const TInternalPathId pathId)
        : PathId(pathId)
    {
        YDB_LOG_VERIFY(PathId);
    }

    std::shared_ptr<ISnapshotSchema> GetSchema(const TVersionedIndex& index) const;

    void SetSchemaVersion(const ui64 version) {
        YDB_LOG_VERIFY(version);
        SchemaVersion = version;
    }

    ui64 GetSchemaVersionVerified() const {
        YDB_LOG_VERIFY(SchemaVersion);
        return *SchemaVersion;
    }

    void SetShardingVersion(const ui64 version) {
        //        YDB_LOG_VERIFY(version);
        ShardingVersion = version;
    }

    void SetRemoveSnapshot(const TSnapshot& snap) {
        YDB_LOG_VERIFY(!RemoveSnapshot);
        if (snap.Valid()) {
            RemoveSnapshot = snap;
        }
    }

    void SetRemoveSnapshot(const ui64 planStep, const ui64 txId) {
        SetRemoveSnapshot(TSnapshot(planStep, txId));
    }

    TString DebugString() const {
        TStringBuilder sb;
        sb << (PortionId ? *PortionId : 0) << ";";
        return sb;
    }

    std::shared_ptr<TPortionInfo> Build();
};

class TCompactedPortionInfoConstructor: public TPortionInfoConstructor {
private:
    using TBase = TPortionInfoConstructor;
    YDB_READONLY_DEF(std::optional<TSnapshot>, AppearanceSnapshot);

public:
    using TBase::TBase;

    void SetAppearanceSnapshot(const TSnapshot snapshot) {
        YDB_LOG_VERIFY(!AppearanceSnapshot);
        AppearanceSnapshot = snapshot;
    }

    TCompactedPortionInfoConstructor(const TCompactedPortionInfo& portion, const bool withMetadata)
        : TBase(portion, withMetadata)
        , AppearanceSnapshot(portion.GetAppeared())
    {
        RemoveSnapshot = portion.GetRemoveSnapshotOptional();
    }

    virtual EPortionType GetType() const override {
        return EPortionType::Compacted;
    }

    virtual std::shared_ptr<TPortionInfo> BuildPortionImpl(TPortionMeta&& meta) override;
};

class TWrittenPortionInfoConstructor: public TPortionInfoConstructor {
private:
    using TBase = TPortionInfoConstructor;
    std::optional<TSnapshot> CommitSnapshot;
    bool Aborted = false;
    std::optional<TInsertWriteId> InsertWriteId;

    virtual std::shared_ptr<TPortionInfo> BuildPortionImpl(TPortionMeta&& meta) override;

public:
    using TBase::TBase;

    virtual EPortionType GetType() const override {
        return EPortionType::Written;
    }

    TWrittenPortionInfoConstructor(const TWrittenPortionInfo& portion, const bool withMetadata)
        : TBase(portion, withMetadata)
        , InsertWriteId(portion.GetInsertWriteId())
    {
        using EState = TWrittenPortionInfo::EState;
        switch (portion.GetState()) {
            case EState::Uncommitted:
                break;
            case EState::Committed:
                CommitSnapshot = portion.CommitSnapshot;
                break;
            case EState::Removed:
                CommitSnapshot = portion.CommitSnapshot;
                RemoveSnapshot = portion.RemoveSnapshot;
                break;
            case EState::Aborted:
                CommitSnapshot = portion.CommitSnapshot;
                RemoveSnapshot = portion.RemoveSnapshot;
                Aborted = true;
                break;
        }
    }

    TInsertWriteId GetInsertWriteIdVerified() const {
        YDB_LOG_VERIFY(InsertWriteId);
        return *InsertWriteId;
    }

    bool HasCommitSnapshot() const {
        return CommitSnapshot.has_value();
    }

    void SetWriteResult(const TSnapshot& snapshot, bool aborted) {
        YDB_LOG_ENSURE(InsertWriteId && !CommitSnapshot && snapshot.Valid(), {"snapshot", snapshot});
        CommitSnapshot = snapshot;
        Aborted = aborted;
    }

    void SetInsertWriteId(const TInsertWriteId value) {
        YDB_LOG_VERIFY(!InsertWriteId);
        YDB_LOG_VERIFY((ui64)value);
        InsertWriteId = value;
    }
};

}   // namespace NKikimr::NOlap
