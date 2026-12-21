#include "column_record.h"
#include "constructor_portion.h"
#include "data_accessor.h"
#include "portion_info.h"

#include <ydb/core/tx/columnshard/data_sharing/protos/data.pb.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NOlap {

ui64 TPortionInfo::GetColumnRawBytes() const {
    return GetMeta().GetColumnRawBytes();
}

ui64 TPortionInfo::GetColumnBlobBytes() const {
    return GetMeta().GetColumnBlobBytes();
}

bool TPortionInfo::HasBlobsInBlobStorage(const TIndexInfo& indexInfo) const {
    using NBlobOperations::TGlobal;
    if (IsDefaultTier(TGlobal::DefaultStorageId)) {
        return true;
    }
    if (const auto& bsIndexBlobBytes = Meta.GetBsIndexBlobBytes(); bsIndexBlobBytes.has_value()) {
        return *bsIndexBlobBytes != 0;
    }
    return AnyOf(indexInfo.GetEntityIds(), [&](const auto entityId) {
        return GetEntityStorageId(entityId, indexInfo) == TGlobal::DefaultStorageId;
    });
}

ui64 TPortionInfo::GetSmallBlobBytesInBlobStorage(const ui64 smallBlobThresholdBytes) const {
    const TString& defaultStorageId = NBlobOperations::TGlobal::DefaultStorageId;

    const ui64 columnBsBytes = IsDefaultTier(defaultStorageId) ? GetColumnBlobBytes() : 0;

    ui64 indexBsBytes;
    if (const auto& bsBytes = GetMeta().GetBsIndexBlobBytes(); bsBytes.has_value()) {
        indexBsBytes = bsBytes.value();
    } else {
        // At the moment of introducing BsIndexBlobBytes, for all existing ydb installations, indices lived TOGETHER
        // with the columns. So, if columns are in blob storage, all the indices are there too.
        indexBsBytes = columnBsBytes ? GetIndexBlobBytes() : 0;
    }

    // The splitter guarantees that there can be only one small blob in blob storage for a portion.
    // If both columns and indices are in blob storage, and their total size is less than the threshold,
    // then they are packed into a single blob.
    const ui64 totalBsBytes = columnBsBytes + indexBsBytes;
    return totalBsBytes <= smallBlobThresholdBytes ? totalBsBytes : 0;
}

TString TPortionInfo::DebugString(const bool withDetails) const {
    TStringBuilder sb;
    sb << "(portion_id:" << PortionId << ";"
       << "path_id:" << PathId << ";records_count:" << GetRecordsCount()
       << ";"
          "schema_version:"
       << SchemaVersion
       << ";"
          "level:"
       << GetMeta().GetCompactionLevel() << ";";
    if (withDetails) {
        sb << "records_snapshot_min:(" << RecordSnapshotMin().DebugString() << ");"
           << "records_snapshot_max:(" << RecordSnapshotMax().DebugString() << ");"
           << "from:" << IndexKeyStart().DebugString() << ";"
           << "to:" << IndexKeyEnd().DebugString() << ";";
    }
    sb << DoDebugString(withDetails) << ";";
    sb << "column_size:" << GetColumnBlobBytes() << ";"
       << "index_size:" << GetIndexBlobBytes() << ";"
       << "meta:(" << Meta.DebugString() << ");";
    if (const auto* removed = GetRemoveSnapshot()) {
        sb << "remove_snapshot:(" << removed->DebugString() << ");";
    }
    return sb << ")";
}

ui64 TPortionInfo::GetMetadataMemorySize() const {
    return GetObjectSize() - sizeof(TPortionMeta) + Meta.GetMetadataMemorySize();
}

ui64 TPortionInfo::GetApproxChunksCount(const ui32 schemaColumnsCount) const {
    return schemaColumnsCount * (GetRecordsCount() / 10000 + 1);
}

void TPortionInfo::SerializeToProto(const std::vector<TUnifiedBlobId>& blobIds, NKikimrColumnShardDataSharingProto::TPortionInfo& proto) const {
    PathId.ToProto(proto);
    proto.SetPortionId(PortionId);
    proto.SetSchemaVersion(GetSchemaVersionVerified());
    if (const auto* removed = GetRemoveSnapshot()) {
        *proto.MutableRemoveSnapshot() = removed->SerializeToProto();
    }

    *proto.MutableMeta() = Meta.SerializeToProto(blobIds, GetProduced());
}

TConclusionStatus TPortionInfo::DeserializeFromProto(const NKikimrColumnShardDataSharingProto::TPortionInfo& proto) {
    PathId = TInternalPathId::FromProto(proto);
    PortionId = proto.GetPortionId();
    SchemaVersion = proto.GetSchemaVersion();
    if (!SchemaVersion) {
        return TConclusionStatus::Fail("portion's schema version cannot been equals to zero");
    }
    if (proto.HasRemoveSnapshot()) {
        TSnapshot tmp = TSnapshot::Zero();
        auto parse = tmp.DeserializeFromProto(proto.GetRemoveSnapshot());
        if (!parse) {
            return parse;
        }

        SetRemoveSnapshot(tmp);
    }

    return TConclusionStatus::Success();
}

ISnapshotSchema::TPtr TPortionInfo::GetSchema(const TVersionedIndex& index) const {
    YDB_LOG_VERIFY(SchemaVersion);
    auto schema = index.GetSchemaVerified(SchemaVersion);
    YDB_LOG_VERIFY(!!schema,
        {"details", TStringBuilder() << "cannot find schema for version " << SchemaVersion});
    return schema;
}

bool TPortionInfo::NeedSchemeActualization(const TVersionedIndex& index) const {
    const auto& threshold = index.GetSchemeActualizationThreshold();
    return threshold && GetSchemaVersionVerified() < *threshold;
}

ISnapshotSchema::TPtr TPortionInfo::GetRewriteSchema(const TVersionedIndex& index) const {
    return NeedSchemeActualization(index) ? index.GetLastSchema() : GetSchema(index);
}

bool TPortionInfo::NeedShardingFilter(const TGranuleShardingInfo& shardingInfo) const {
    if (ShardingVersion && shardingInfo.GetSnapshotVersion() <= *ShardingVersion) {
        return false;
    }
    return true;
}

}   // namespace NKikimr::NOlap
