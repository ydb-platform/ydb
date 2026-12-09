#include "kmeans_helper.h"

#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>

namespace NKikimr::NDataShard::NKMeans {

TTableRange CreateRangeFrom(const TUserTable& table, TClusterId parent, TCell& from, TCell& to) {
    if (parent == 0) {
        return table.GetTableRange();
    }
    from = TCell::Make(parent - 1);
    to = TCell::Make(parent);
    TTableRange range{{&from, 1}, false, {&to, 1}, true};
    return Intersect(table.KeyColumnTypes, range, table.GetTableRange());
}

NTable::TLead CreateLeadFrom(const TTableRange& range) {
    NTable::TLead lead;
    if (range.From) {
        lead.To(range.From, range.InclusiveFrom ? NTable::ESeek::Lower : NTable::ESeek::Upper);
    } else {
        lead.To({}, NTable::ESeek::Lower);
    }
    if (range.To) {
        lead.Until(range.To, range.InclusiveTo);
    }
    return lead;
}

namespace {
bool TryAddUploadRow(TBufferData& buffer, const TIndexBuildScanSettings& scanSettings,
    TConstArrayRef<TCell> pk, TConstArrayRef<TCell> data, TConstArrayRef<TCell> originalKey = {}) {
    // Keep an oversized row in a batch by itself.
    const auto rowBytes = TSerializedCellVec::SerializedSize(pk)
        + (data.empty() ? 0 : TSerializedCellVec::SerializedSize(data));
    if (!buffer.IsEmpty() && (buffer.GetRows() > scanSettings.GetMaxBatchRows()
            || buffer.GetBufferBytes() + rowBytes > scanSettings.GetMaxBatchBytes())) {
        return false;
    }
    buffer.AddRow(pk, data, originalKey);
    return true;
}

bool TryAddPosting(TBufferData& buffer, const TIndexBuildScanSettings& scanSettings,
    TClusterId parent, TConstArrayRef<TCell> sourceKey, TConstArrayRef<TCell> dataColumns,
    TConstArrayRef<TCell> originalKey, bool isPostingLevel, std::optional<bool> foreign, double distance) {
    if (isPostingLevel) {
        parent = SetPostingParentFlag(parent);
    } else {
        EnsureNoPostingParentFlag(parent);
    }

    TVector<TCell> pk(::Reserve(sourceKey.size() + 1));
    if (!foreign) {
        pk.push_back(TCell::Make(parent));
        pk.insert(pk.end(), sourceKey.begin(), sourceKey.end());
        return TryAddUploadRow(buffer, scanSettings, pk, dataColumns, originalKey);
    }

    // Put the cluster last so the filter scan can group postings by source key.
    pk.insert(pk.end(), sourceKey.begin(), sourceKey.end());
    pk.push_back(TCell::Make(parent));
    TVector<TCell> data(::Reserve(dataColumns.size() + 2));
    data.push_back(TCell::Make(*foreign));
    data.push_back(TCell::Make(distance));
    data.insert(data.end(), dataColumns.begin(), dataColumns.end());
    return TryAddUploadRow(buffer, scanSettings, pk, data, originalKey);
}
} // namespace

bool TryAddRowToLevel(TBufferData& buffer, const TIndexBuildScanSettings& scanSettings,
    TClusterId parent, TClusterId child, const TString& embedding, bool isPostingLevel) {
    if (isPostingLevel) {
        child = SetPostingParentFlag(child);
    } else {
        EnsureNoPostingParentFlag(child);
    }

    const std::array pk{TCell::Make(parent), TCell::Make(child)};
    const std::array data{TCell{embedding}};
    return TryAddUploadRow(buffer, scanSettings, pk, data);
}

size_t TPostingWriter::WriteMatches(TClusterId child, TConstArrayRef<TCell> sourceKey, TConstArrayRef<TCell> data,
    TConstArrayRef<TCell> originalKey, bool isPostingLevel, std::optional<bool> firstForeign, size_t next) {
    while (next < Matches.size()) {
        const auto& [pos, distance] = Matches[next];
        auto foreign = firstForeign;
        if (foreign && next != 0) {
            foreign = true;
        }
        if (TryAddPosting(*Output, Settings, child + pos, sourceKey, data, originalKey, isPostingLevel, foreign, distance)) {
            ++next;
        } else if (!Uploader.TryFlushRows(*Output)) {
            break;
        }
    }
    return next;
}

void TPostingWriter::WriteRow(TClusterId child, TConstArrayRef<TCell> sourceKey, TConstArrayRef<TCell> data,
    TConstArrayRef<TCell> originalKey, bool isPostingLevel, std::optional<bool> firstForeign) {
    Y_DEBUG_ABORT_UNLESS(!Pending);
    const auto next = WriteMatches(child, sourceKey, data, originalKey, isPostingLevel, firstForeign, 0);
    if (next < Matches.size()) {
        // The scan or replay row may release its cells before the upload acknowledges.
        Pending = TPendingRow{
            child, TOwnedCellVec(sourceKey), TOwnedCellVec(data), TOwnedCellVec(originalKey),
            isPostingLevel, firstForeign, next
        };
    }
}

bool TPostingWriter::Resume() {
    if (Pending) {
        auto& row = *Pending;
        row.Next = WriteMatches(row.Child, row.SourceKey, row.Data, row.OriginalKey,
            row.IsPostingLevel, row.FirstForeign, row.Next);
        if (row.Next < Matches.size()) {
            return false;
        }
        Pending.reset();
    }
    return true;
}

google::protobuf::RepeatedPtrField<TProtoStringType> MakeUploadDataColumns(const TUserTable& table,
    const TProtoStringType& embedding, const google::protobuf::RepeatedPtrField<TProtoStringType>& data,
    NKikimrSchemeOp::EIndexType indexType,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& pkColumns)
{
    auto result = data;
    if (indexType != NKikimrSchemeOp::EIndexTypeGlobalHnsw
            || std::find(data.begin(), data.end(), embedding) != data.end()) {
        return result;
    }
    // HNSW builds its graph from the posting-table vectors. Embeddings in the
    // original primary key already travel in key cells, including prefix scans
    // whose intermediate table has a different primary key.
    if (!pkColumns.empty()) {
        if (std::find(pkColumns.begin(), pkColumns.end(), embedding) != pkColumns.end()) {
            return result;
        }
    } else {
        for (const auto tag : table.KeyColumnIds) {
            if (table.Columns.at(tag).Name == embedding) {
                return result;
            }
        }
    }
    *result.Add() = embedding;
    return result;
}

TTags MakeScanTags(const TUserTable& table, const TProtoStringType& embedding,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& data, bool forBuild, NTable::TPos& embeddingPos,
    NTable::TPos& dataPos, NTable::TPos* isForeignPos)
{
    auto tags = GetAllTags(table);
    TTags result;
    result.reserve(1 + data.size() + (isForeignPos ? 1 : 0));
    auto embeddingTag = tags.at(embedding);
    if (isForeignPos) {
        auto foreignTag = tags.at(NTableIndex::NKMeans::IsForeignColumn);
        *isForeignPos = result.size();
        result.push_back(foreignTag);
    }
    if (auto it = std::find(data.begin(), data.end(), embedding); it != data.end()) {
        embeddingPos = result.size() + it - data.begin();
        dataPos = result.size();
    } else {
        embeddingPos = result.size();
        // The embedding is already emitted as part of sourcePk when it belongs
        // to the main table key. Keep scanning it for distance calculations,
        // but don't duplicate it among the output value cells.
        const bool embeddingIsKey = std::find(table.KeyColumnIds.begin(), table.KeyColumnIds.end(), embeddingTag)
            != table.KeyColumnIds.end();
        dataPos = result.size() + (!forBuild || embeddingIsKey);
        result.push_back(embeddingTag);
    }
    for (const auto& column : data) {
        result.push_back(tags.at(column));
    }
    return result;
}

std::shared_ptr<NTxProxy::TUploadTypes> MakeOutputTypes(const TUserTable& table, NKikimrTxDataShard::EKMeansState uploadState,
    const TProtoStringType& embedding, const google::protobuf::RepeatedPtrField<TProtoStringType>& data,
    const google::protobuf::RepeatedPtrField<TProtoStringType>& pkColumns, bool withForeignFlag)
{
    auto types = GetAllTypes(table);

    auto result = std::make_shared<NTxProxy::TUploadTypes>();

    Ydb::Type type;
    if (!withForeignFlag) {
        type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
        result->emplace_back(NTableIndex::NKMeans::ParentColumn, type);
    }

    auto addType = [&](const auto& column) {
        auto it = types.find(column);
        if (it != types.end()) {
            NScheme::ProtoFromTypeInfo(it->second, type);
            result->emplace_back(it->first, type);
            types.erase(it);
        }
    };
    if (pkColumns.size()) {
        for (const auto& column : pkColumns) {
            addType(column);
        }
    } else {
        for (const auto& column : table.KeyColumnIds) {
            addType(table.Columns.at(column).Name);
        }
    }

    if (withForeignFlag) {
        type.set_type_id(NTableIndex::NKMeans::ClusterIdType);
        result->emplace_back(NTableIndex::NKMeans::ParentColumn, type);
        type.set_type_id(NTableIndex::NKMeans::IsForeignType);
        result->emplace_back(NTableIndex::NKMeans::IsForeignColumn, type);
        type.set_type_id(NTableIndex::NKMeans::DistanceType);
        result->emplace_back(NTableIndex::NKMeans::DistanceColumn, type);
    }

    switch (uploadState) {
        case NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_BUILD:
        case NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_BUILD:
            if (auto it = std::find(data.begin(), data.end(), embedding); it == data.end()) {
                addType(embedding);
            }
            [[fallthrough]];
        case NKikimrTxDataShard::EKMeansState::UPLOAD_MAIN_TO_POSTING:
        case NKikimrTxDataShard::EKMeansState::UPLOAD_BUILD_TO_POSTING: {
            for (const auto& column : data) {
                addType(column);
            }
            break;
        }
        default:
            Y_ENSURE(false);

    }
    return result;
}

}
