#include "constructor.h"
#include "header.h"
#include "read_layout.h"
#include "reader.h"
#include "settings.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <util/system/byteorder.h>

#include <initializer_list>
#include <limits>
#include <map>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

namespace {

template <class TProto>
TConclusion<ui32> AppendPayload(TString& result, const TProto& header, const std::initializer_list<TStringBuf> bodies) {
    const ui64 headerSize = header.ByteSizeLong();
    if (headerSize > static_cast<ui64>(std::numeric_limits<int>::max())) {
        return TConclusionStatus::Fail("SubColumns V2 payload header exceeds protobuf size limit");
    }
    ui64 size = sizeof(ui32) + headerSize;
    for (const auto body : bodies) {
        if (body.empty() || body.size() > std::numeric_limits<ui32>::max() - size) {
            return TConclusionStatus::Fail("SubColumns V2 payload body is empty or exceeds uint32 size limit");
        }
        size += body.size();
    }
    if (size > std::numeric_limits<ui32>::max() - result.size()) {
        return TConclusionStatus::Fail("SubColumns V2 chunk exceeds uint32 size limit");
    }
    const ui32 prefix = HostToLittle(static_cast<ui32>(headerSize));
    result.append(reinterpret_cast<const char*>(&prefix), sizeof(prefix));
    result.append(header.SerializeAsString());
    for (const auto body : bodies) {
        result.append(body.data(), body.size());
    }
    return static_cast<ui32>(size);
}

TBlobWithAdditionalAccessorData BuildSubColumnsBlobV1(const TDictStats& columnStats, const TDictStats& otherStats, const ui32 otherRecordsCount,
    const std::vector<TBlobWithAdditionalAccessorData>& keyBodies, const std::array<TString, 3>& otherBodies) {
    NKikimrArrowAccessorProto::TSubColumnsAccessor header;
    const TString columns = columnStats.GetColumnsCount() ? columnStats.SerializeAsString(nullptr) : TString();
    const TString others = otherStats.GetColumnsCount() ? otherStats.SerializeAsString(nullptr) : TString();
    header.SetColumnStatsSize(columns.size());
    header.SetOtherStatsSize(others.size());
    ui64 bodiesSize = static_cast<ui64>(columns.size()) + others.size();
    for (const auto& body : keyBodies) {
        auto* column = header.AddKeyColumns();
        column->SetSize(body.Blob.size());
        if (auto additional = body.Meta->SerializeToProto()) {
            *column->MutableAdditionalAccessorData() = std::move(*additional);
        }
        bodiesSize += body.Blob.size();
    }
    if (otherRecordsCount) {
        for (const auto& body : otherBodies) {
            header.AddOtherColumns()->SetSize(body.size());
            bodiesSize += body.size();
        }
    }
    header.SetOtherRecordsCount(otherRecordsCount);
    const TString proto = header.SerializeAsString();
    TString result;
    TStringOutput output(result);
    output.Reserve(sizeof(ui32) + proto.size() + bodiesSize);
    const ui32 protoSize = proto.size();
    output.Write(&protoSize, sizeof(protoSize));
    output.Write(proto.data(), proto.size());
    output.Write(columns.data(), columns.size());
    output.Write(others.data(), others.size());
    for (const auto& body : keyBodies) {
        output.Write(body.Blob.data(), body.Blob.size());
    }
    if (otherRecordsCount) {
        for (const auto& body : otherBodies) {
            output.Write(body.data(), body.size());
        }
    }
    output.Finish();
    return TBlobWithAdditionalAccessorData{ std::move(result), std::make_shared<TEmptyAdditionalData>() };
}

TConclusion<ui32> AppendKeyPayload(TString& result, const TDictStats& columnStats, const ui32 columnIndex, const TSettings& settings,
    const TBlobWithAdditionalAccessorData& body) {
    NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
    const auto type = columnStats.GetAccessorType(columnIndex);
    switch (type) {
        case IChunkedArray::EType::Array:
            header.MutablePlain();
            break;
        case IChunkedArray::EType::SparsedArray:
            header.MutableSparsed();
            break;
        case IChunkedArray::EType::Dictionary: {
            const auto* dictionary = dynamic_cast<const TDictionaryAccessorData*>(body.Meta.get());
            if (!dictionary) {
                return TConclusionStatus::Fail("SubColumns V2 dictionary payload has no size metadata");
            }
            header.MutableDictionary()->SetDictionaryBlobSize(dictionary->DictionaryBlobSize);
            header.MutableDictionary()->SetPositionsBlobSize(dictionary->PositionsBlobSize);
            break;
        }
        default:
            return TConclusionStatus::Fail("Unsupported SubColumns V2 key accessor type");
    }
    const auto valueType = columnStats.GetValueType(columnIndex);
    header.SetValueType(static_cast<ui32>(valueType));
    header.SetRecordsCount(columnStats.GetColumnRecordsCount(columnIndex));
    header.SetRawBytes(columnStats.GetColumnSize(columnIndex));
    if (settings.GetEncodingParams().IsEnabled() && type != IChunkedArray::EType::SparsedArray &&
        (valueType == EValueType::BinaryJson || valueType == EValueType::String)) {
        header.SetDenseEncodingVersion(settings.GetDenseEncodingVersionResolved());
    }
    return AppendPayload(result, header, { body.Blob });
}

TConclusion<ui32> AppendOthersPayload(
    TString& result, const TDictStats& otherStats, const ui32 otherRecordsCount, const std::array<TString, 3>& otherBodies) {
    NKikimrArrowAccessorProto::TOthersPayloadHeader header;
    header.SetRecordsCount(otherRecordsCount);
    for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
        auto* stats = header.AddPathStats();
        stats->SetRecordsCount(otherStats.GetColumnRecordsCount(i));
        stats->SetRawBytes(otherStats.GetColumnSize(i));
    }
    for (const auto& body : otherBodies) {
        if (body.size() > std::numeric_limits<ui32>::max()) {
            return TConclusionStatus::Fail("SubColumns V2 others array exceeds uint32 size limit");
        }
    }
    header.SetRecordIndicesSize(otherBodies[0].size());
    header.SetKeysSize(otherBodies[1].size());
    header.SetValuesSize(otherBodies[2].size());
    return AppendPayload(result, header, { otherBodies[0], otherBodies[1], otherBodies[2] });
}

}

TConclusion<TBlobWithAdditionalAccessorData> BuildSubColumnsBlob(const TDictStats& columnStats, const TDictStats& otherStats,
    const ui32 otherRecordsCount, const TSettings& settings, const std::vector<TBlobWithAdditionalAccessorData>& keyBodies,
    const std::array<TString, 3>& otherBodies) {
    if (keyBodies.size() != columnStats.GetColumnsCount()) {
        return TConclusionStatus::Fail("SubColumns key bodies do not match statistics");
    }
    if (settings.GetFormatVersionResolved() == 1) {
        return BuildSubColumnsBlobV1(columnStats, otherStats, otherRecordsCount, keyBodies, otherBodies);
    }
    if (settings.GetFormatVersionResolved() != 2) {
        return TConclusionStatus::Fail("Unsupported SubColumns format version");
    }
    NKikimrArrowAccessorProto::TSubColumnsAccessorData metadata;
    TSubColumnsAccessorData::TPathNames paths;
    TString result;
    for (ui32 i = 0; i < keyBodies.size(); ++i) {
        auto size = AppendKeyPayload(result, columnStats, i, settings, keyBodies[i]);
        if (size.IsFail()) {
            return size;
        }
        metadata.AddKeySubColumns()->SetSize(*size);
        paths.KeyPaths.emplace_back(std::make_shared<const TString>(columnStats.GetColumnNameString(i)));
    }
    for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
        metadata.AddOtherSubColumns();
        paths.OtherPaths.emplace_back(std::make_shared<const TString>(otherStats.GetColumnNameString(i)));
    }
    if (!paths.OtherPaths.empty() || paths.KeyPaths.empty()) {
        auto size = AppendOthersPayload(result, otherStats, otherRecordsCount, otherBodies);
        if (size.IsFail()) {
            return size;
        }
    }
    return TBlobWithAdditionalAccessorData{ std::move(result),
        std::make_shared<TSubColumnsAccessorData>(std::move(metadata), std::move(paths), true) };
}

TConstructorContainer TSubColumnsHeader::GetAccessorConstructor(const ui32 colIndex, const TEncodingParams& encodingParams) const {
    if (!ColumnConstructors.empty()) {
        YDB_LOG_ENSURE(colIndex < ColumnConstructors.size());
        return ColumnConstructors[colIndex];
    }
    return ColumnStats.GetAccessorConstructor(colIndex, encodingParams);
}

TReadRange TSubColumnsHeader::GetColumnReadRange(const ui32 idx) const {
    YDB_LOG_ENSURE(idx < static_cast<ui32>(AddressesProto.GetKeyColumns().size()));
    if (!ColumnRanges.empty()) {
        return ColumnRanges[idx];
    }
    ui32 offset = HeaderSize;
    for (ui32 i = 0; i < idx; ++i) {
        offset += AddressesProto.GetKeyColumns(i).GetSize();
    }
    return TReadRange(offset, AddressesProto.GetKeyColumns(idx).GetSize());
}

TReadRange TSubColumnsHeader::GetOthersReadRange() const {
    return OthersRange.value_or(TReadRange(HeaderSize + ColumnsSize, OthersSize));
}

TConclusion<TOthersData> TSubColumnsHeader::ReadOthers(
    const TString& body, const TChunkConstructionData& externalInfo, const bool deserialize) const {
    if (OthersPayloadHeader) {
        return NV2::DeserializeOthersBody(body, *OthersPayloadHeader, OtherPaths, externalInfo);
    }
    auto container = TConstructor::BuildOthersContainer(body, AddressesProto, externalInfo, deserialize);
    if (container.IsFail()) {
        return container;
    }
    return TOthersData(OtherStats, container.DetachResult());
}

TConclusion<TSubColumnsHeader> TSubColumnsHeader::BuildFromV2(const NV2::TReadLayout& layout,
    const std::vector<std::optional<NV2::TSubColumnPayloadHeader>>& columnHeaders,
    const std::optional<NV2::TOthersPayloadHeader>& othersHeader) {
    const auto& paths = layout.GetPathNames();
    if (columnHeaders.size() != paths.KeyPaths.size() || othersHeader.has_value() != layout.GetOthersReadRange().has_value()) {
        return TConclusionStatus::Fail("SubColumns V2 payload headers do not match metadata");
    }
    ui32 headersSize = 0;
    std::map<TStringBuf, ui32> columns;
    for (ui32 i = 0; i < columnHeaders.size(); ++i) {
        if (!columnHeaders[i]) {
            return TConclusionStatus::Fail("SubColumns V2 key payload header is not loaded");
        }
        const auto& header = *columnHeaders[i];
        const auto& body = header.GetBodyRange();
        if (ui64(body.Offset) + body.Size != layout.GetColumnReadRange(i).Size) {
            return TConclusionStatus::Fail("SubColumns V2 key payload header does not match its range");
        }
        headersSize += body.Offset;
        if (header.GetProto().GetRecordsCount()) {
            columns.emplace(*paths.KeyPaths[i], i);
        }
    }
    NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
    TDictStats::TBuilder columnStats;
    std::vector<TReadRange> columnRanges;
    std::vector<TConstructorContainer> columnConstructors;
    for (const auto& [name, sourceIndex] : columns) {
        const auto& header = *columnHeaders[sourceIndex];
        const auto& body = header.GetBodyRange();
        auto constructor = header.BuildAccessorConstructor();
        columnStats.Add(std::string_view(name.data(), name.size()), header.GetProto().GetRecordsCount(), header.GetProto().GetRawBytes(),
            constructor->GetType(), static_cast<EValueType>(header.GetProto().GetValueType()));
        auto* column = proto.AddKeyColumns();
        column->SetSize(body.Size);
        if (auto additional = header.BuildAdditionalAccessorData()->SerializeToProto()) {
            *column->MutableAdditionalAccessorData() = std::move(*additional);
        }
        columnRanges.emplace_back(layout.GetColumnReadRange(sourceIndex).Offset + body.Offset, body.Size);
        columnConstructors.emplace_back(std::move(constructor));
    }
    TDictStats::TBuilder otherStats;
    std::optional<TReadRange> othersRange;
    if (othersHeader) {
        const auto& body = othersHeader->GetBodyRange();
        const auto& header = othersHeader->GetProto();
        if (ui64(body.Offset) + body.Size != layout.GetOthersReadRange()->Size ||
            static_cast<size_t>(header.GetPathStats().size()) != paths.OtherPaths.size()) {
            return TConclusionStatus::Fail("SubColumns V2 others payload header does not match metadata");
        }
        headersSize += body.Offset;
        proto.SetOtherRecordsCount(header.GetRecordsCount());
        proto.AddOtherColumns()->SetSize(header.GetRecordIndicesSize());
        proto.AddOtherColumns()->SetSize(header.GetKeysSize());
        proto.AddOtherColumns()->SetSize(header.GetValuesSize());
        othersRange.emplace(layout.GetOthersReadRange()->Offset + body.Offset, body.Size);
        std::map<TStringBuf, ui32> others;
        for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
            if (header.GetPathStats(i).GetRecordsCount()) {
                others.emplace(*paths.OtherPaths[i], i);
            }
        }
        for (const auto& [name, sourceIndex] : others) {
            const auto& stats = header.GetPathStats(sourceIndex);
            otherStats.Add(std::string_view(name.data(), name.size()), stats.GetRecordsCount(), stats.GetRawBytes(), IChunkedArray::EType::Array,
                EValueType::BinaryJson);
        }
    }
    TSubColumnsHeader result(columnStats.Finish(), otherStats.Finish(), std::move(proto), headersSize);
    result.ColumnRanges = std::move(columnRanges);
    result.OthersRange = std::move(othersRange);
    result.ColumnConstructors = std::move(columnConstructors);
    result.OthersPayloadHeader = othersHeader;
    result.OtherPaths = paths.OtherPaths;
    return result;
}

TConclusion<TSubColumnsHeader> TSubColumnsHeader::ReadHeader(const TString& originalData, const TChunkConstructionData& /*externalInfo*/) {
    TStringInput si(originalData);
    ui32 protoSize;
    si.Read(&protoSize, sizeof(protoSize));
    ui32 currentIndex = sizeof(protoSize);
    NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
    if (!proto.ParseFromArray(originalData.data() + currentIndex, protoSize)) {
        return TConclusionStatus::Fail("cannot parse proto");
    }
    currentIndex += protoSize;
    TDictStats columnStats = [&]() {
        if (proto.GetColumnStatsSize()) {
            return TDictStats::DeserializeFromBlob(TString(originalData.data() + currentIndex, proto.GetColumnStatsSize()));
        } else {
            return TDictStats::BuildEmpty();
        }
    }();
    currentIndex += proto.GetColumnStatsSize();
    TDictStats otherStats = [&]() {
        if (proto.GetOtherStatsSize()) {
            return TDictStats::DeserializeFromBlob(TString(originalData.data() + currentIndex, proto.GetOtherStatsSize()));
        } else {
            return TDictStats::BuildEmpty();
        }
    }();
    currentIndex += proto.GetOtherStatsSize();
    return TSubColumnsHeader(std::move(columnStats), std::move(otherStats), std::move(proto), currentIndex);
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
