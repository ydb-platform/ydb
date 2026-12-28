#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NOlap::NReader::NCommon {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;

namespace {

using TPartialArray = NArrow::NAccessor::TSubColumnsPartialArray;
using IArray = NArrow::NAccessor::IChunkedArray;

}   // namespace

std::optional<NSubColumns::TResolvedPathMatch> TColumnChunkRestoreInfo::ResolvePath(const NSubColumns::TParsedJsonPath& path) const {
    const auto& header = PartialArray->GetHeader();
    return NSubColumns::ResolveBestPath(header.GetColumnStats(), header.GetOtherStats(), path).DetachResult();
}

TString TColumnChunkRestoreInfo::GetColumnName(const ui32 index) const {
    return PartialArray->GetHeader().GetColumnStats().GetColumnNameString(index);
}

ui64 TColumnChunkRestoreInfo::GetColumnRawBytes(const ui32 index) const {
    const auto& stats = PartialArray->GetHeader().GetColumnStats();
    return stats.HasStats(index) ? stats.GetColumnSize(index) : 0;
}

TConclusionStatus TColumnChunkRestoreInfo::InitMetadataReader() {
    auto metadata = std::dynamic_pointer_cast<const NArrow::NAccessor::TSubColumnsAccessorData>(ChunkExternalInfo.GetAdditionalAccessorData());
    if (PartialArray || !metadata) {
        return TConclusionStatus::Success();
    }
    auto header = NSubColumns::TSubColumnsHeader::BuildFromMetadata(std::move(metadata), FullChunkRange.GetSize());
    if (header.IsFail()) {
        return header;
    }
    PartialArray = std::make_shared<TPartialArray>(header.DetachResult(), GetRecordsCount(), ChunkExternalInfo.GetColumnType(), Settings);
    return TConclusionStatus::Success();
}

void TColumnChunkRestoreInfo::InitHeaderReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
    const std::vector<NSubColumns::TParsedJsonPath>& parsedPaths, const bool dictionaryOnly) {
    if (HasPendingHeaders()) {
        return;
    }
    if (!PartialArray) {
        HeaderRange = FullChunkRange.BuildSubset(0, std::min<ui32>(FullChunkRange.GetSize(), GetHeaderPrefetchBytes()));
        reading->AddRange(*HeaderRange);
        return;
    }
    const auto& header = PartialArray->GetHeader();
    if (!header.IsSubColumnsV2() || (!subColumns.empty() && !dictionaryOnly)) {
        return;
    }
    auto addHeader = [&](const bool isColumn, const ui32 index) {
        const auto range = header.GetPayloadRange(index, isColumn);
        const auto readRange = FullChunkRange.BuildSubset(range.GetOffset(), sizeof(ui32));
        PayloadHeaders.emplace(std::make_pair(isColumn, index), TPayloadHeaderRead{ { range.GetOffset(), range.GetSize() }, readRange, {} });
        reading->AddRange(readRange);
    };
    if (subColumns.empty()) {
        for (ui32 i = 0; i < header.GetColumnStats().GetColumnsCount(); ++i) {
            if (!header.GetColumnStats().HasStats(i)) {
                addHeader(true, i);
            }
        }
        if (header.GetPayloadRange(0, false).GetSize() && !header.GetAddressesProto().OtherColumnsSize()) {
            addHeader(false, 0);
        }
    } else {
        YDB_LOG_ENSURE(parsedPaths.size() == 1);
        if (const auto path = ResolvePath(parsedPaths.front());
            path && path->IsColumn && !header.GetColumnStats().HasStats(path->Path.ColumnIndex)) {
            addHeader(true, path->Path.ColumnIndex);
        }
    }
}

TConclusion<ui64> TColumnChunkRestoreInfo::ReadPayloadHeaders(
    const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    ui64 bytesRead = 0;
    auto header = PartialArray->GetHeader();
    bool changed = false;
    for (auto it = PayloadHeaders.begin(); it != PayloadHeaders.end();) {
        auto& state = it->second;
        const auto data = blobs.ExtractVerified(storageId, state.ReadRange);
        bytesRead += data.size();
        state.Prefix += data;
        if (data.size() != state.ReadRange.GetSize() || state.Prefix.size() < sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 payload header read is truncated");
        }
        const ui32 protoSize = LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (protoSize > static_cast<ui32>(Max<int>()) || sizeof(ui32) + ui64(protoSize) >= state.PayloadRange.Size) {
            return TConclusionStatus::Fail("SubColumns V2 payload header exceeds its range");
        }
        const ui32 headerSize = sizeof(ui32) + protoSize;
        if (state.Prefix.size() < headerSize) {
            state.ReadRange = FullChunkRange.BuildSubset(state.PayloadRange.Offset + state.Prefix.size(), headerSize - state.Prefix.size());
            reading->AddRange(state.ReadRange);
            ++it;
        } else {
            const auto status = header.ReadPayloadHeader(it->first.first, it->first.second, state.Prefix, GetRecordsCount());
            if (status.IsFail()) {
                return status;
            }
            changed = true;
            it = PayloadHeaders.erase(it);
        }
    }
    if (changed) {
        header.FinishPayloadHeaders();
        PartialArray = PartialArray->WithHeader(header);
    }
    return bytesRead;
}

bool TColumnChunkRestoreInfo::HasPendingHeaders() const {
    return HeaderRange || !PayloadHeaders.empty();
}

bool TColumnChunkRestoreInfo::HasPendingPayloadHeaders() const {
    return !PayloadHeaders.empty();
}

TConclusionStatus TColumnChunkRestoreInfo::RestoreBodies(
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const NColumnShard::TSubColumnCounters& counters, const bool deserialize) {
    YDB_LOG_ENSURE(PartialArray);
    if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
        return TConclusionStatus::Success();
    }
    if (!OthersBlobs && Chunks.empty()) {
        return TConclusionStatus::Success();
    }
    if (applyFilter) {
        if (const auto count = applyFilter->GetRecordsCount(); count && *count != GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns body filter does not match chunk rows count");
        }
    }
    const ui32 rows = applyFilter ? applyFilter->GetFilteredCount().value_or(GetRecordsCount()) : GetRecordsCount();
    if (rows != PartialArray->GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns body filter does not match accessor rows count");
    }
    auto header = PartialArray->GetHeader();
    if (header.IsSubColumnsV2()) {
        if (OthersBlobs) {
            if (OthersBlobs->size() != header.GetPayloadRange(0, false).GetSize()) {
                return TConclusionStatus::Fail("SubColumns V2 others payload is truncated");
            }
            const auto status = header.ReadPayloadHeader(false, 0, *OthersBlobs, GetRecordsCount());
            if (status.IsFail()) {
                return status;
            }
        }
        for (const auto& [index, chunk] : Chunks) {
            if (chunk.GetBlobDataVerified().size() != header.GetPayloadRange(index, true).GetSize()) {
                return TConclusionStatus::Fail("SubColumns V2 key payload is truncated");
            }
            const auto status = header.ReadPayloadHeader(true, index, chunk.GetBlobDataVerified(), GetRecordsCount());
            if (status.IsFail()) {
                return status;
            }
        }
        header.FinishPayloadHeaders();
        PartialArray = PartialArray->WithHeader(header);
    }
    if (OthersBlobs) {
        counters.GetOtherCounters().OnRead(OthersBlobs->size());
        const auto body = header.GetOthersReadRange();
        const ui32 prefix = body.GetOffset() - header.GetPayloadRange(0, false).GetOffset();
        PartialArray->InitOthers(OthersBlobs->substr(prefix, body.GetSize()), ChunkExternalInfo, applyFilter, !!applyFilter || deserialize);
        OthersBlobs.reset();
    }
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_ENSURE(!chunk.GetDictionaryOnly());
        const auto blob = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(blob.size());
        const auto body = header.GetColumnReadRange(index);
        const ui32 prefix = body.GetOffset() - header.GetPayloadRange(index, true).GetOffset();
        const TString columnBlob = blob.substr(prefix, body.GetSize());
        auto metadata =
            NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(index).GetAdditionalAccessorData());
        auto loader = std::make_shared<TColumnLoader>(ChunkExternalInfo.GetDefaultSerializer(),
            header.GetAccessorConstructor(index, Settings.GetEncodingParams()), header.GetField(index), nullptr, 0);
        const std::shared_ptr<IArray> array =
            deserialize ? loader->ApplyVerified(columnBlob, GetRecordsCount(), std::nullopt, metadata)
                        : std::make_shared<NArrow::NAccessor::TDeserializeChunkedArray>(GetRecordsCount(), loader, columnBlob, true, metadata);
        PartialArray->AddColumn(index, applyFilter ? applyFilter->Apply(array) : array);
    }
    Chunks.clear();
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<arrow::Array>> TColumnChunkRestoreInfo::BuildDictionaryOnlyValues(
    const ui32 columnIndex, const TString& blob) const {
    const auto& header = PartialArray->GetHeader();
    const auto metadata =
        NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(columnIndex).GetAdditionalAccessorData());
    const NArrow::NAccessor::TChunkConstructionData info(
        GetRecordsCount(), nullptr, header.GetField(columnIndex)->type(), ChunkExternalInfo.GetDefaultSerializer(), std::nullopt, metadata);
    return NSubColumns::BuildDictionaryOnlyValues(header.GetAccessorConstructor(columnIndex, Settings.GetEncodingParams()), blob, info);
}

ui32 TColumnChunkRestoreInfo::GetHeaderPrefetchBytes() {
    ui32 result = 4096;
    if (HasAppData() && AppData()->ColumnShardConfig.HasSubColumnsHeaderPrefetchBytes()) {
        result = AppData()->ColumnShardConfig.GetSubColumnsHeaderPrefetchBytes();
    }
    YDB_LOG_ENSURE(result >= sizeof(ui32), {"subColumnsHeaderPrefetchBytes", result});
    return result;
}

void TSubColumnsFetchLogic::InitNextReading(const std::shared_ptr<IBlobsReadingAction>& reading) {
    bool headersPending = false;
    for (auto& chunk : ColumnChunks) {
        if (chunk.GetFullChunkRange().GetSize()) {
            chunk.InitHeaderReading(reading, SubColumns, ParsedPaths, DictionaryOnly);
            headersPending |= chunk.HasPendingHeaders();
        }
    }
    if (headersPending) {
        return;
    }
    if (DictionaryOnly) {
        YDB_LOG_ENSURE(SubColumns.size() == 1);
        bool anyRealChunk = false;
        for (const auto& chunk : ColumnChunks) {
            if (!chunk.GetFullChunkRange().GetSize()) {
                continue;
            }
            anyRealChunk = true;
            const auto supported = chunk.CanRestoreDictionaryOnly(SubColumns.front(), ParsedPaths.front());
            YDB_LOG_ENSURE(supported);
            DictionaryOnly &= *supported;
        }
        DictionaryOnly &= anyRealChunk;
    }
    for (auto& chunk : ColumnChunks) {
        if (!chunk.GetReadingInitialized() && chunk.GetFullChunkRange().GetSize()) {
            chunk.InitReading(reading, SubColumns, ParsedPaths, DictionaryOnly);
        }
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
