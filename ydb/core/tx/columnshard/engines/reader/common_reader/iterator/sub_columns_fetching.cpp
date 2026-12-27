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
namespace NV2 = NSubColumns::NV2;

}   // namespace

TConclusionStatus TColumnChunkRestoreInfo::ReadPayloadHeader(const bool isColumn, const ui32 index, const TStringBuf prefix) {
    if (isColumn) {
        auto header = NV2::TSubColumnPayloadHeader::ReadHeader(prefix, Layout->GetColumnReadRange(index).Size, GetRecordsCount());
        if (header.IsFail()) {
            return header;
        }
        ColumnHeaders.insert_or_assign(index, header.DetachResult());
    } else {
        auto header = NV2::TOthersPayloadHeader::ReadHeader(
            prefix, Layout->GetOthersReadRange()->Size, GetRecordsCount(), Layout->GetPathNames().OtherPaths.size());
        if (header.IsFail()) {
            return header;
        }
        OthersHeader = header.DetachResult();
    }
    return TConclusionStatus::Success();
}

void TColumnChunkRestoreInfo::UpdateHeader() {
    const auto& current = PartialArray->GetHeader();
    const auto& currentStats = current.GetColumnStats();
    auto pending = std::make_shared<TPartialArray::TPendingPaths>(*PartialArray->GetPendingPaths());
    auto proto = current.GetAddressesProto();
    proto.ClearKeyColumns();
    ui32 headerSize = current.GetHeaderSize();
    std::map<TStringBuf, ui32> sorted;
    for (ui32 i = 0; i < currentStats.GetColumnsCount(); ++i) {
        const auto name = currentStats.GetColumnName(i);
        const TStringBuf path(name.data(), name.size());
        const auto index = Layout->FindColumnIndex(path);
        YDB_LOG_ENSURE(index);
        sorted.emplace(path, *index);
    }
    for (const auto& [index, header] : ColumnHeaders) {
        const auto& name = Layout->GetPathNames().KeyPaths[index];
        sorted[name] = index;
        if (pending->erase(name)) {
            headerSize += header.BodyRange.Offset;
        }
    }
    auto stats = NSubColumns::TDictStats::MakeBuilder();
    for (const auto& [name, index] : sorted) {
        if (const auto it = ColumnHeaders.find(index); it != ColumnHeaders.end()) {
            const auto& header = it->second;
            stats.Add(std::string_view(name.data(), name.size()), header.Proto.GetRecordsCount(), header.Proto.GetRawBytes(),
                header.Constructor->GetType(), static_cast<NSubColumns::EValueType>(header.Proto.GetValueType()));
            auto* key = proto.AddKeyColumns();
            key->SetSize(header.BodyRange.Size);
            if (const auto metadata = header.AdditionalData->SerializeToProto()) {
                *key->MutableAdditionalAccessorData() = *metadata;
            }
        } else {
            const ui32 localIndex = currentStats.GetExactKeyIndexVerified(std::string_view(name.data(), name.size()));
            stats.Add(std::string_view(name.data(), name.size()), currentStats.GetColumnRecordsCount(localIndex),
                currentStats.GetColumnSize(localIndex), currentStats.GetAccessorType(localIndex), currentStats.GetValueType(localIndex));
            *proto.AddKeyColumns() = current.GetAddressesProto().GetKeyColumns(localIndex);
        }
    }
    auto others = current.GetOtherStats();
    if (OthersHeader) {
        if (!proto.OtherColumnsSize()) {
            headerSize += OthersHeader->BodyRange.Offset;
        }
        const auto& paths = Layout->GetPathNames().OtherPaths;
        auto builder = NSubColumns::TDictStats::MakeBuilder();
        for (ui32 index = 0; index < paths.size(); ++index) {
            pending->erase(paths[index]);
            const auto& item = OthersHeader->Proto.GetPathStats(index);
            builder.Add(paths[index], item.GetRecordsCount(), item.GetRawBytes(), IArray::EType::Array, NSubColumns::EValueType::BinaryJson);
        }
        others = builder.Finish();
        const auto& header = OthersHeader->Proto;
        proto.SetOtherRecordsCount(header.GetRecordsCount());
        proto.ClearOtherColumns();
        proto.AddOtherColumns()->SetSize(header.GetRecordIndicesSize());
        proto.AddOtherColumns()->SetSize(header.GetKeysSize());
        proto.AddOtherColumns()->SetSize(header.GetValuesSize());
    }
    PartialArray = PartialArray->WithHeader(
        NSubColumns::TSubColumnsHeader(stats.Finish(), std::move(others), std::move(proto), headerSize), std::move(pending));
}

std::optional<TColumnChunkRestoreInfo::TPathAddress> TColumnChunkRestoreInfo::ResolvePath(
    const std::shared_ptr<TPartialArray>& array, const NSubColumns::TParsedJsonPath& path) const {
    const auto match = array->ResolvePath(path);
    if (!match) {
        return std::nullopt;
    }
    const auto index =
        Layout
            ? (match->IsColumn ? Layout->FindColumnIndex(match->Name) : Layout->FindOtherIndex(match->Name))
            : (match->IsColumn ? array->GetHeader().GetColumnStats() : array->GetHeader().GetOtherStats()).GetExactKeyIndexOptional(match->Name);
    YDB_LOG_ENSURE(index);
    return TPathAddress{ *index, match->IsColumn };
}

TString TColumnChunkRestoreInfo::GetColumnName(const ui32 index) const {
    return Layout ? Layout->GetPathNames().KeyPaths[index] : PartialArray->GetHeader().GetColumnStats().GetColumnNameString(index);
}

ui64 TColumnChunkRestoreInfo::GetColumnRawBytes(const ui32 index) const {
    const auto& stats = PartialArray->GetHeader().GetColumnStats();
    const auto localIndex = stats.GetExactKeyIndexOptional(GetColumnName(index));
    return localIndex ? stats.GetColumnSize(*localIndex) : 0;
}

std::optional<NV2::TPayloadRange> TColumnChunkRestoreInfo::GetReadRange(const ui32 index, const bool isColumn, const bool bodyOnly) const {
    if (Layout) {
        if (!isColumn) {
            return Layout->GetOthersReadRange();
        }
        auto range = Layout->GetColumnReadRange(index);
        if (bodyOnly) {
            const auto header = ColumnHeaders.find(index);
            if (header == ColumnHeaders.end()) {
                return std::nullopt;
            }
            const auto body = header->second.BodyRange;
            range = { range.Offset + body.Offset, body.Size };
        }
        return range;
    }
    const auto range = isColumn ? PartialArray->GetColumnReadRange(index) : PartialArray->GetHeader().GetOthersReadRange();
    return NV2::TPayloadRange{ range.GetOffset(), range.GetSize() };
}

TConclusionStatus TColumnChunkRestoreInfo::InitMetadataReader() {
    auto metadata = std::dynamic_pointer_cast<const NArrow::NAccessor::TSubColumnsAccessorData>(ChunkExternalInfo.GetAdditionalAccessorData());
    if (!metadata) {
        return TConclusionStatus::Success();
    }
    auto layout = NV2::TReadLayout::Build(std::move(metadata), FullChunkRange.GetSize());
    if (layout.IsFail()) {
        return layout;
    }
    Layout = layout.DetachResult();
    if (!PartialArray) {
        auto pending = std::make_shared<TPartialArray::TPendingPaths>();
        for (const auto& name : Layout->GetPathNames().KeyPaths) {
            pending->emplace(name, true);
        }
        for (const auto& name : Layout->GetPathNames().OtherPaths) {
            pending->emplace(name, false);
        }
        PartialArray = std::make_shared<TPartialArray>(NSubColumns::TSubColumnsHeader::BuildEmpty(), NArrow::NAccessor::TPartialColumnsData(),
            std::nullopt, ChunkExternalInfo.GetColumnType(), GetRecordsCount(), Settings, std::move(pending));
    }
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
    if (!Layout || (!subColumns.empty() && !dictionaryOnly)) {
        return;
    }
    auto addHeader = [&](const bool isColumn, const ui32 index, const NV2::TPayloadRange& range) {
        const auto readRange = FullChunkRange.BuildSubset(range.Offset, sizeof(ui32));
        PayloadHeaders.emplace(std::make_pair(isColumn, index), TPayloadHeaderRead{ range, readRange, {} });
        reading->AddRange(readRange);
    };
    if (subColumns.empty()) {
        for (ui32 i = 0; i < Layout->GetPathNames().KeyPaths.size(); ++i) {
            if (PartialArray->GetPendingPaths()->contains(Layout->GetPathNames().KeyPaths[i])) {
                addHeader(true, i, Layout->GetColumnReadRange(i));
            }
        }
        if (Layout->GetOthersReadRange() && !PartialArray->GetHeader().GetAddressesProto().OtherColumnsSize()) {
            addHeader(false, 0, *Layout->GetOthersReadRange());
        }
    } else {
        YDB_LOG_ENSURE(parsedPaths.size() == 1);
        if (const auto path = ResolvePath(PartialArray, parsedPaths.front()); path && path->IsColumn && !ColumnHeaders.contains(path->Index)) {
            addHeader(true, path->Index, Layout->GetColumnReadRange(path->Index));
        }
    }
}

TConclusion<ui64> TColumnChunkRestoreInfo::ReadPayloadHeaders(
    const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    ui64 bytesRead = 0;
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
            const auto status = ReadPayloadHeader(it->first.first, it->first.second, state.Prefix);
            if (status.IsFail()) {
                return status;
            }
            it = PayloadHeaders.erase(it);
        }
    }
    UpdateHeader();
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
    if (Layout) {
        if (OthersBlobs) {
            if (OthersBlobs->size() != Layout->GetOthersReadRange()->Size) {
                return TConclusionStatus::Fail("SubColumns V2 others payload is truncated");
            }
            const auto status = ReadPayloadHeader(false, 0, *OthersBlobs);
            if (status.IsFail()) {
                return status;
            }
        }
        for (const auto& [index, chunk] : Chunks) {
            const auto blob = chunk.GetBlobDataVerified();
            if (blob.size() != Layout->GetColumnReadRange(index).Size) {
                return TConclusionStatus::Fail("SubColumns V2 key payload is truncated");
            }
            const auto status = ReadPayloadHeader(true, index, blob);
            if (status.IsFail()) {
                return status;
            }
        }
        UpdateHeader();
    }
    if (OthersBlobs) {
        counters.GetOtherCounters().OnRead(OthersBlobs->size());
        const auto body = Layout ? OthersHeader->BodyRange : NV2::TPayloadRange{ 0, static_cast<ui32>(OthersBlobs->size()) };
        PartialArray->InitOthers(OthersBlobs->substr(body.Offset, body.Size), ChunkExternalInfo, applyFilter, !!applyFilter || deserialize);
        OthersBlobs.reset();
    }
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_ENSURE(!chunk.GetDictionaryOnly());
        auto blob = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(blob.size());
        const auto& header = PartialArray->GetHeader();
        const ui32 localIndex = header.GetColumnStats().GetExactKeyIndexVerified(GetColumnName(index));
        const auto constructor =
            Layout ? ColumnHeaders.at(index).Constructor : header.GetAccessorConstructor(index, Settings.GetEncodingParams());
        auto metadata =
            NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(localIndex).GetAdditionalAccessorData());
        if (Layout) {
            const auto& range = ColumnHeaders.at(index).BodyRange;
            blob = blob.substr(range.Offset, range.Size);
        }
        auto loader =
            std::make_shared<TColumnLoader>(ChunkExternalInfo.GetDefaultSerializer(), constructor, header.GetField(localIndex), nullptr, 0);
        const std::shared_ptr<IArray> array =
            deserialize ? loader->ApplyVerified(blob, GetRecordsCount(), std::nullopt, metadata)
                        : std::make_shared<NArrow::NAccessor::TDeserializeChunkedArray>(GetRecordsCount(), loader, blob, true, metadata);
        PartialArray->AddColumn(localIndex, applyFilter ? applyFilter->Apply(array) : array);
    }
    Chunks.clear();
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<arrow::Array>> TColumnChunkRestoreInfo::BuildDictionaryOnlyValues(
    const ui32 columnIndex, const ui32 localIndex, const TString& blob) const {
    const auto& header = PartialArray->GetHeader();
    const auto constructor =
        Layout ? ColumnHeaders.at(columnIndex).Constructor : header.GetAccessorConstructor(localIndex, Settings.GetEncodingParams());
    auto additionalData = Layout ? ColumnHeaders.at(columnIndex).AdditionalData
                                 : NArrow::NAccessor::BuildAdditionalAccessorData(
                                       header.GetAddressesProto().GetKeyColumns(localIndex).GetAdditionalAccessorData());
    const auto info = NArrow::NAccessor::TChunkConstructionData(
        GetRecordsCount(), nullptr, header.GetField(localIndex)->type(), ChunkExternalInfo.GetDefaultSerializer())
                          .WithAdditionalAccessorData(additionalData);
    return NSubColumns::BuildDictionaryOnlyValues(constructor, blob, info);
}

std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> TColumnChunkRestoreInfo::GetDictionaryAdditionalData(const ui32 colIndex) const {
    std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> additionalData;
    if (Layout) {
        const auto header = ColumnHeaders.find(colIndex);
        if (header == ColumnHeaders.end() || header->second.Constructor->GetType() != IArray::EType::Dictionary) {
            return nullptr;
        }
        additionalData = header->second.AdditionalData;
    } else {
        const auto& header = PartialArray->GetHeader();
        if (header.GetColumnStats().GetAccessorType(colIndex) != IArray::EType::Dictionary) {
            return nullptr;
        }
        additionalData =
            NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(colIndex).GetAdditionalAccessorData());
    }
    return additionalData;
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
