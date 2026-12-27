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
        const auto& name = *Layout->GetPathNames().KeyPaths[index];
        sorted[name] = index;
        if (pending->erase(name)) {
            headerSize += header.GetBodyRange().Offset;
        }
    }
    auto stats = NSubColumns::TDictStats::MakeBuilder();
    for (const auto& [name, index] : sorted) {
        if (const auto it = ColumnHeaders.find(index); it != ColumnHeaders.end()) {
            const auto& header = it->second;
            if (!header.GetProto().GetRecordsCount()) {
                continue;
            }
            stats.Add(std::string_view(name.data(), name.size()), header.GetProto().GetRecordsCount(), header.GetProto().GetRawBytes(),
                header.BuildAccessorConstructor()->GetType(), static_cast<NSubColumns::EValueType>(header.GetProto().GetValueType()));
            auto* key = proto.AddKeyColumns();
            key->SetSize(header.GetBodyRange().Size);
            if (const auto metadata = header.BuildAdditionalAccessorData()->SerializeToProto()) {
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
            headerSize += OthersHeader->GetBodyRange().Offset;
        }
        std::map<TStringBuf, ui32> sortedOthers;
        const auto& paths = Layout->GetPathNames().OtherPaths;
        for (ui32 index = 0; index < paths.size(); ++index) {
            sortedOthers.emplace(*paths[index], index);
            pending->erase(*paths[index]);
        }
        auto builder = NSubColumns::TDictStats::MakeBuilder();
        for (const auto& [name, index] : sortedOthers) {
            const auto& item = OthersHeader->GetProto().GetPathStats(index);
            if (item.GetRecordsCount()) {
                builder.Add(std::string_view(name.data(), name.size()), item.GetRecordsCount(), item.GetRawBytes(), IArray::EType::Array,
                    NSubColumns::EValueType::BinaryJson);
            }
        }
        others = builder.Finish();
        const auto& header = OthersHeader->GetProto();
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
    return Layout ? *Layout->GetPathNames().KeyPaths[index] : PartialArray->GetHeader().GetColumnStats().GetColumnNameString(index);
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
            const auto body = header->second.GetBodyRange();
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
            pending->emplace(*name, true);
        }
        for (const auto& name : Layout->GetPathNames().OtherPaths) {
            pending->emplace(*name, false);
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
            if (PartialArray->GetPendingPaths()->contains(*Layout->GetPathNames().KeyPaths[i])) {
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
    std::optional<TString> error;
    for (auto& [_, state] : PayloadHeaders) {
        const auto data = blobs.ExtractVerified(storageId, state.ReadRange);
        bytesRead += data.size();
        state.Prefix += data;
        if (data.size() != state.ReadRange.GetSize() || state.Prefix.size() < sizeof(ui32)) {
            error = "SubColumns V2 payload header read is truncated";
            continue;
        }
        const ui32 protoSize = LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (protoSize > static_cast<ui32>(Max<int>()) || sizeof(ui32) + ui64(protoSize) >= state.PayloadRange.Size) {
            error = "SubColumns V2 payload header exceeds its range";
        }
    }
    if (error) {
        return TConclusionStatus::Fail(*error);
    }
    for (auto it = PayloadHeaders.begin(); it != PayloadHeaders.end();) {
        auto& state = it->second;
        const ui32 headerSize = sizeof(ui32) + LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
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

void TColumnChunkRestoreInfo::SetBodyFilter(std::shared_ptr<NArrow::TColumnFilter> filter) {
    BodyFilter = std::move(filter);
}

void TColumnChunkRestoreInfo::SetPlanningFilter(std::shared_ptr<NArrow::TColumnFilter> filter) {
    PlanningFilter = std::move(filter);
}

std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray> TColumnChunkRestoreInfo::GetPlanningArray() const {
    if (PlanningFilter && !PlanningFilter->IsTotalAllowFilter()) {
        return std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(PlanningFilter->Apply(PartialArray));
    }
    return PartialArray;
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
        if (Layout) {
            const auto range = OthersHeader->GetBodyRange();
            auto others = NV2::DeserializeOthersBody(
                TStringBuf(OthersBlobs->data() + range.Offset, range.Size), *OthersHeader, Layout->GetPathNames().OtherPaths, ChunkExternalInfo);
            if (others.IsFail()) {
                return others;
            }
            PartialArray->SetOthers(applyFilter ? others->ApplyFilter(*applyFilter, Settings) : others.DetachResult());
        } else {
            PartialArray->InitOthers(*OthersBlobs, ChunkExternalInfo, applyFilter, !!applyFilter || deserialize);
        }
        OthersBlobs.reset();
    }
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_ENSURE(!chunk.GetDictionaryOnly());
        const auto blob = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(blob.size());
        if (Layout) {
            const auto& header = ColumnHeaders.at(index);
            const auto& range = header.GetBodyRange();
            auto array = NV2::DeserializeColumnBody(TString(blob.data() + range.Offset, range.Size), header, ChunkExternalInfo);
            if (array.IsFail()) {
                return array;
            }
            if (header.GetProto().GetRecordsCount()) {
                const ui32 localIndex = PartialArray->GetHeader().GetColumnStats().GetExactKeyIndexVerified(GetColumnName(index));
                PartialArray->AddColumn(localIndex, applyFilter ? applyFilter->Apply(*array) : array.DetachResult());
            }
        } else {
            const auto& header = PartialArray->GetHeader();
            auto loader = std::make_shared<TColumnLoader>(ChunkExternalInfo.GetDefaultSerializer(),
                header.GetAccessorConstructor(index, Settings.GetEncodingParams()), header.GetField(index), nullptr, 0);
            auto metadata =
                NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(index).GetAdditionalAccessorData());
            const std::shared_ptr<IArray> array =
                deserialize ? loader->ApplyVerified(blob, GetRecordsCount(), std::nullopt, metadata)
                            : std::make_shared<NArrow::NAccessor::TDeserializeChunkedArray>(GetRecordsCount(), loader, blob, true, metadata);
            PartialArray->AddColumn(index, applyFilter ? applyFilter->Apply(array) : array);
        }
    }
    Chunks.clear();
    ReadingInitialized = false;
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<arrow::Array>> TColumnChunkRestoreInfo::BuildDictionaryOnlyValues(
    const ui32 columnIndex, const ui32 localIndex, const TString& blob) const {
    const auto& header = PartialArray->GetHeader();
    const auto constructor = Layout ? ColumnHeaders.at(columnIndex).BuildAccessorConstructor()
                                    : header.GetAccessorConstructor(localIndex, Settings.GetEncodingParams());
    auto additionalData = Layout ? ColumnHeaders.at(columnIndex).BuildAdditionalAccessorData()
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
        if (header == ColumnHeaders.end() || header->second.BuildAccessorConstructor()->GetType() != IArray::EType::Dictionary) {
            return nullptr;
        }
        additionalData = header->second.BuildAdditionalAccessorData();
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

TSubColumnsReadPlanner::TSubColumnsReadPlanner(const bool dictionaryOnly)
    : DictionaryOnly(dictionaryOnly)
{
}

void TSubColumnsReadPlanner::DisableDictionaryOnly() {
    YDB_LOG_ENSURE(!BodyReadingStarted);
    DictionaryOnly = false;
}

bool TSubColumnsReadPlanner::IsDictionaryOnly() const {
    return DictionaryOnly;
}

void TSubColumnsReadPlanner::InitNextReading(std::vector<TColumnChunkRestoreInfo>& chunks, const std::shared_ptr<IBlobsReadingAction>& reading,
    const std::vector<TString>& subColumns, const std::vector<NSubColumns::TParsedJsonPath>& parsedPaths) {
    YDB_LOG_ENSURE(subColumns.size() == parsedPaths.size());
    bool dictionaryReady = true;
    if (!BodyReadingStarted && DictionaryOnly) {
        bool anyRealChunk = false;
        if (subColumns.size() != 1) {
            DictionaryOnly = false;
        } else {
            for (const auto& chunk : chunks) {
                if (!chunk.GetFullChunkRange().GetSize()) {
                    continue;
                }
                anyRealChunk = true;
                const auto supported = chunk.CanRestoreDictionaryOnly(subColumns.front(), parsedPaths.front());
                dictionaryReady &= supported.has_value();
                if (supported && !*supported) {
                    DictionaryOnly = false;
                }
            }
        }
        DictionaryOnly &= anyRealChunk;
    }
    bool headersPending = false;
    bool payloadHeadersPending = false;
    for (auto& chunk : chunks) {
        if (chunk.GetFullChunkRange().GetSize()) {
            chunk.InitHeaderReading(reading, subColumns, parsedPaths, DictionaryOnly);
            headersPending |= chunk.HasPendingHeaders();
            payloadHeadersPending |= chunk.HasPendingPayloadHeaders();
        }
    }
    if (payloadHeadersPending || (DictionaryOnly && (!dictionaryReady || headersPending))) {
        return;
    }
    BodyReadingStarted = true;
    for (auto& chunk : chunks) {
        if (!chunk.GetReadingInitialized() && chunk.GetFullChunkRange().GetSize() && !chunk.HasPendingHeaders()) {
            chunk.InitReading(reading, subColumns, parsedPaths, DictionaryOnly);
        }
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
