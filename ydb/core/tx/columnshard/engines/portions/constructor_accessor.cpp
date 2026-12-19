#include "constructor_accessor.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NOlap {

ui64 TPortionAccessorConstructor::GetMemoryUsage() const {
    ui64 bytes = sizeof(*this) + TPortionMetaBase::GetMetadataMemorySize();
    bytes += PortionInfo->GetType() == EPortionType::Written ? sizeof(TWrittenPortionInfoConstructor) : sizeof(TCompactedPortionInfoConstructor);
    if (const auto& keys = PortionInfo->MetaConstructor.FirstAndLastPK) {
        bytes += keys->GetMemorySize();
    }
    bytes += Records.capacity() * sizeof(TColumnRecord);
    for (const auto& record : Records) {
        if (const auto& data = record.GetMeta().GetAdditionalAccessorData()) {
            bytes += data->GetMemoryUsage();
        }
    }
    bytes += BlobIdxs.capacity() * sizeof(TAddressBlobId);
    bytes += Indexes.capacity() * sizeof(TIndexChunk);
    for (const auto& index : Indexes) {
        if (const auto* data = index.GetBlobDataOptional()) {
            bytes += data->capacity();
        }
    }
    return bytes;
}

void TPortionAccessorConstructor::ChunksValidation() const {
    YDB_LOG_VERIFY(Records.size());
    CheckChunksOrder(Records);
    CheckChunksOrder(Indexes);
    std::set<ui32> blobIdxs;
    for (auto&& i : Records) {
        TBlobRange::Validate(GetBlobIds(), i.GetBlobRange()).Validate();
        blobIdxs.emplace(i.GetBlobRange().GetBlobIdxVerified());
    }
    for (auto&& i : Indexes) {
        if (i.HasBlobRange()) {
            TBlobRange::Validate(GetBlobIds(), i.GetBlobRangeVerified()).Validate();
            blobIdxs.emplace(i.GetBlobRangeVerified().GetBlobIdxVerified());
        }
    }
    if (GetBlobIdsCount()) {
        YDB_LOG_VERIFY(GetBlobIdsCount() == blobIdxs.size());
        YDB_LOG_VERIFY(GetBlobIdsCount() == *blobIdxs.rbegin() + 1);
    } else {
        YDB_LOG_VERIFY(blobIdxs.empty());
    }
}

std::shared_ptr<TPortionDataAccessor> TPortionAccessorConstructor::Build(const bool needChunksNormalization) {
    YDB_LOG_VERIFY(!Constructed);
    Constructed = true;

    YDB_LOG_VERIFY(Records.size());

    PortionInfo->MetaConstructor.ColumnRawBytes = GetColumnRawBytes();
    PortionInfo->MetaConstructor.ColumnBlobBytes = GetColumnBlobBytes();
    PortionInfo->MetaConstructor.IndexRawBytes = GetIndexRawBytes();
    PortionInfo->MetaConstructor.IndexBlobBytes = GetIndexBlobBytes();
    PortionInfo->MetaConstructor.NumSlices = CalcSliceBorderOffsets().size() + 1;

    PortionInfo->MetaConstructor.RecordsCount = CalcRecordsCount();

    std::shared_ptr<TPortionInfo> result = PortionInfo->Build();

    if (needChunksNormalization) {
        ReorderChunks();
    }
    YDB_LOG_CREATE_CONTEXT(
        {"portionId", PortionInfo->GetPortionIdVerified()});
    if (BlobIdxs.size()) {
        auto itRecord = Records.begin();
        auto itIndex = Indexes.begin();
        auto itBlobIdx = BlobIdxs.begin();
        while (itRecord != Records.end() && itIndex != Indexes.end() && itBlobIdx != BlobIdxs.end()) {
            if (itRecord->GetAddress() < itIndex->GetAddress()) {
                YDB_LOG_VERIFY(itRecord->GetAddress() == itBlobIdx->GetAddress());
                itRecord->RegisterBlobIdx(itBlobIdx->GetBlobIdx());
                ++itRecord;
                ++itBlobIdx;
            } else if (itIndex->GetAddress() < itRecord->GetAddress()) {
                if (itIndex->HasBlobData()) {
                    ++itIndex;
                    continue;
                }
                YDB_LOG_VERIFY(itIndex->GetAddress() == itBlobIdx->GetAddress());
                itIndex->RegisterBlobIdx(itBlobIdx->GetBlobIdx());
                ++itIndex;
                ++itBlobIdx;
            } else {
                YDB_LOG_VERIFY(false);
            }
        }
        for (; itRecord != Records.end() && itBlobIdx != BlobIdxs.end(); ++itRecord, ++itBlobIdx) {
            YDB_LOG_VERIFY(itRecord->GetAddress() == itBlobIdx->GetAddress());
            itRecord->RegisterBlobIdx(itBlobIdx->GetBlobIdx());
        }
        for (; itIndex != Indexes.end() && itBlobIdx != BlobIdxs.end(); ++itIndex) {
            if (itIndex->HasBlobData()) {
                continue;
            }
            YDB_LOG_VERIFY(itIndex->GetAddress() == itBlobIdx->GetAddress());
            itIndex->RegisterBlobIdx(itBlobIdx->GetBlobIdx());
            ++itBlobIdx;
        }
        YDB_LOG_VERIFY(itRecord == Records.end());
        YDB_LOG_VERIFY(itBlobIdx == BlobIdxs.end());
    } else {
        for (auto&& i : Records) {
            YDB_LOG_VERIFY(i.BlobRange.GetBlobIdxVerified() < GetBlobIdsCount());
        }
        for (auto&& i : Indexes) {
            if (auto* blobId = i.GetBlobRangeOptional()) {
                YDB_LOG_VERIFY(blobId->GetBlobIdxVerified() < GetBlobIdsCount());
            }
        }
    }
    ChunksValidation();
    return std::make_shared<TPortionDataAccessor>(result, ExtractBlobIds(), std::move(Records), std::move(Indexes), false);
}

void TPortionAccessorConstructor::AddBuildInfo(TColumnChunkLoadContextV2::TBuildInfo&& buildInfo) {
    YDB_LOG_VERIFY(BlobIds.empty());
    BlobIds = buildInfo.DetachBlobIds();
    for (auto&& rec : buildInfo.DetachRecords()) {
        YDB_LOG_VERIFY(rec.GetBlobRange().GetBlobIdxVerified() < GetBlobIdsCount());
        YDB_LOG_VERIFY(rec.GetBlobRange().CheckBlob(GetBlobId(rec.GetBlobRange().GetBlobIdxVerified())),
            {"blobs", JoinSeq(",", GetBlobIds())},
            {"range", rec.GetBlobRange()});
        Records.push_back(std::move(rec));
    }
}

void TPortionAccessorConstructor::LoadIndex(TIndexChunkLoadContext&& loadContext) {
    if (loadContext.GetBlobRangeAddress()) {
        const TBlobRangeLink16::TLinkId linkBlobId = GetBlobIdxVerified(loadContext.GetBlobRangeAddress()->GetBlobId());
        AddIndex(loadContext.BuildIndexChunk(linkBlobId));
    } else {
        AddIndex(loadContext.BuildIndexChunk());
    }
}

std::shared_ptr<TPortionDataAccessor> TPortionAccessorConstructor::BuildForLoading(
    const TPortionInfo::TConstPtr& portion, TColumnChunkLoadContextV2::TBuildInfo&& records, std::vector<TIndexChunkLoadContext>&& indexes) {
    YDB_LOG_VERIFY(portion);
    std::vector<TColumnRecord> recordChunks;
    {
        const auto pred = [](const TColumnRecord& l, const TColumnRecord& r) -> bool {
            return l.GetAddress() < r.GetAddress();
        };
        bool needSort = false;
        for (auto&& i : records.GetRecords()) {
            TColumnRecord chunk(i);
            if (recordChunks.size() && !pred(recordChunks.back(), chunk)) {
                needSort = true;
            }
            recordChunks.emplace_back(std::move(chunk));
        }
        if (needSort) {
            std::sort(recordChunks.begin(), recordChunks.end(), pred);
        }
    }
    std::vector<TIndexChunk> indexChunks;
    {
        const auto pred = [](const TIndexChunk& l, const TIndexChunk& r) -> bool {
            return l.GetAddress() < r.GetAddress();
        };
        bool needSort = false;
        for (auto&& i : indexes) {
            auto chunk = i.BuildIndexChunk(records.GetBlobIds());
            if (indexChunks.size() && !pred(indexChunks.back(), chunk)) {
                needSort = true;
            }
            indexChunks.emplace_back(std::move(chunk));
        }
        if (needSort) {
            std::sort(indexChunks.begin(), indexChunks.end(), pred);
        }
    }
    return std::make_shared<TPortionDataAccessor>(portion, records.DetachBlobIds(), std::move(recordChunks), std::move(indexChunks), true);
}

}   // namespace NKikimr::NOlap
