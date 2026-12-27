#include "constructor.h"
#include "header.h"
#include "read_layout.h"
#include "reader.h"
#include "settings.h"

#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>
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

TReadRange::TReadRange(const ui32 offset, const ui32 size)
    : Offset(offset)
    , Size(size)
{
}

TSubColumnsHeader::TSubColumnsHeader(
    TDictStats&& columnStats, TDictStats&& otherStats, NKikimrArrowAccessorProto::TSubColumnsAccessor&& proto, const ui32 headerSize)
    : ColumnStats(std::move(columnStats))
    , OtherStats(std::move(otherStats))
    , AddressesProto(std::move(proto))
    , HeaderSize(headerSize)
{
    for (const auto& column : AddressesProto.GetKeyColumns()) {
        ColumnsSize += column.GetSize();
    }
    for (const auto& column : AddressesProto.GetOtherColumns()) {
        OthersSize += column.GetSize();
    }
}

NJson::TJsonValue TSubColumnsHeader::DebugJson() const {
    NJson::TJsonValue columns = NJson::JSON_ARRAY;
    NJson::TJsonValue others = NJson::JSON_ARRAY;
    if (!ReadLayout) {
        for (const auto& column : AddressesProto.GetKeyColumns()) {
            columns.AppendValue(column.GetSize());
        }
    }
    if (ReadLayout) {
        if (OthersHeader) {
            others.AppendValue(OthersHeader->GetProto().GetRecordIndicesSize());
            others.AppendValue(OthersHeader->GetProto().GetKeysSize());
            others.AppendValue(OthersHeader->GetProto().GetValuesSize());
        }
    } else {
        for (const auto& column : AddressesProto.GetOtherColumns()) {
            others.AppendValue(column.GetSize());
        }
    }
    NJson::TJsonValue result = NJson::JSON_MAP;
    if (ReadLayout) {
        TDictStats::TBuilder columnStats;
        std::map<TStringBuf, ui32> sorted;
        for (const auto& [index, header] : ColumnHeaders) {
            if (header.GetProto().GetRecordsCount()) {
                sorted.emplace(*ReadLayout->GetPathNames().KeyPaths[index], index);
            }
        }
        for (const auto& [name, index] : sorted) {
            const auto& header = ColumnHeaders.at(index);
            columnStats.Add(std::string_view(name.data(), name.size()), header.GetProto().GetRecordsCount(), header.GetProto().GetRawBytes(),
                header.BuildAccessorConstructor()->GetType(), static_cast<EValueType>(header.GetProto().GetValueType()));
        }
        for (const auto& [_, index] : sorted) {
            columns.AppendValue(GetColumnBodyReadRange(index).GetSize());
        }
        NJson::TJsonValue pending = NJson::JSON_ARRAY;
        for (ui32 i = 0; i < GetColumnsCount(); ++i) {
            if (!IsColumnHeaderLoaded(i)) {
                pending.AppendValue(GetColumnName(i));
            }
        }
        result.InsertValue("pending_columns", pending);
        result.InsertValue("pending_others", !IsOthersHeaderLoaded());
        result.InsertValue("columns", columnStats.Finish().DebugJson());
        TDictStats::TBuilder otherStats;
        if (OthersHeader) {
            sorted.clear();
            for (ui32 i = 0; i < ReadLayout->GetPathNames().OtherPaths.size(); ++i) {
                if (OthersHeader->GetProto().GetPathStats(i).GetRecordsCount()) {
                    sorted.emplace(*ReadLayout->GetPathNames().OtherPaths[i], i);
                }
            }
            for (const auto& [name, index] : sorted) {
                const auto& stats = OthersHeader->GetProto().GetPathStats(index);
                otherStats.Add(std::string_view(name.data(), name.size()), stats.GetRecordsCount(), stats.GetRawBytes(),
                    IChunkedArray::EType::Array, EValueType::BinaryJson);
            }
        }
        result.InsertValue("others", otherStats.Finish().DebugJson());
    } else {
        result.InsertValue("columns", ColumnStats.DebugJson());
        result.InsertValue("others", OtherStats.DebugJson());
    }
    result.InsertValue("h_size", HeaderSize);
    result.InsertValue("c_size", ColumnsSize);
    result.InsertValue("o_size", OthersSize);
    result.InsertValue("blob_size_columns", columns);
    result.InsertValue("blob_size_others", others);
    return result;
}

bool TSubColumnsHeader::IsSubColumnsV2() const {
    return !!ReadLayout;
}

ui32 TSubColumnsHeader::GetColumnsCount() const {
    return ReadLayout ? ReadLayout->GetPathNames().KeyPaths.size() : ColumnStats.GetColumnsCount();
}

bool TSubColumnsHeader::HasOthers() const {
    return ReadLayout ? ReadLayout->GetOthersReadRange().has_value() : !AddressesProto.GetOtherColumns().empty();
}

bool TSubColumnsHeader::IsColumnHeaderLoaded(const ui32 index) const {
    YDB_LOG_ENSURE(index < GetColumnsCount());
    return !ReadLayout || ColumnHeaders.contains(index);
}

bool TSubColumnsHeader::IsOthersHeaderLoaded() const {
    return !ReadLayout || !HasOthers() || OthersHeader.has_value();
}

bool TSubColumnsHeader::IsColumnEmpty(const ui32 index) const {
    return IsColumnHeaderLoaded(index) && !GetColumnRecordsCount(index);
}

std::optional<ui32> TSubColumnsHeader::FindColumnIndex(const TStringBuf name) const {
    return ReadLayout ? ReadLayout->FindColumnIndex(name) : ColumnStats.GetExactKeyIndexOptional(std::string_view(name.data(), name.size()));
}

std::optional<ui32> TSubColumnsHeader::FindOtherIndex(const TStringBuf name) const {
    if (!ReadLayout) {
        return OtherStats.GetExactKeyIndexOptional(std::string_view(name.data(), name.size()));
    }
    const auto index = ReadLayout->FindOtherIndex(name);
    return index && (!OthersHeader || OthersHeader->GetProto().GetPathStats(*index).GetRecordsCount()) ? index : std::nullopt;
}

TString TSubColumnsHeader::GetColumnName(const ui32 index) const {
    YDB_LOG_ENSURE(index < GetColumnsCount());
    return ReadLayout ? *ReadLayout->GetPathNames().KeyPaths[index] : ColumnStats.GetColumnNameString(index);
}

ui32 TSubColumnsHeader::GetColumnRecordsCount(const ui32 index) const {
    YDB_LOG_ENSURE(IsColumnHeaderLoaded(index));
    return ReadLayout ? ColumnHeaders.at(index).GetProto().GetRecordsCount() : ColumnStats.GetColumnRecordsCount(index);
}

std::optional<ui64> TSubColumnsHeader::GetColumnRawBytes(const ui32 index) const {
    if (!IsColumnHeaderLoaded(index)) {
        return std::nullopt;
    }
    return ReadLayout ? ColumnHeaders.at(index).GetProto().GetRawBytes() : ColumnStats.GetColumnSize(index);
}

std::shared_ptr<IAdditionalAccessorData> TSubColumnsHeader::GetColumnAdditionalData(const ui32 index) const {
    YDB_LOG_ENSURE(IsColumnHeaderLoaded(index));
    return ReadLayout ? ColumnHeaders.at(index).BuildAdditionalAccessorData()
                      : BuildAdditionalAccessorData(AddressesProto.GetKeyColumns(index).GetAdditionalAccessorData());
}

TConstructorContainer TSubColumnsHeader::GetAccessorConstructor(const ui32 index, const TEncodingParams& encodingParams) const {
    YDB_LOG_ENSURE(IsColumnHeaderLoaded(index));
    return ReadLayout ? ColumnHeaders.at(index).BuildAccessorConstructor() : ColumnStats.GetAccessorConstructor(index, encodingParams);
}

std::shared_ptr<arrow::Field> TSubColumnsHeader::GetField(const ui32 index) const {
    YDB_LOG_ENSURE(IsColumnHeaderLoaded(index));
    if (!ReadLayout) {
        return ColumnStats.GetField(index);
    }
    const auto& name = *ReadLayout->GetPathNames().KeyPaths[index];
    return arrow::field(std::string(name.data(), name.size()),
        GetArrowTypeForValueType(static_cast<EValueType>(ColumnHeaders.at(index).GetProto().GetValueType())));
}

TReadRange TSubColumnsHeader::GetColumnReadRange(const ui32 index) const {
    YDB_LOG_ENSURE(index < GetColumnsCount());
    if (ReadLayout) {
        const auto& range = ReadLayout->GetColumnReadRange(index);
        return TReadRange(range.Offset, range.Size);
    }
    YDB_LOG_ENSURE(index < static_cast<ui32>(AddressesProto.GetKeyColumns().size()));
    ui32 offset = HeaderSize;
    for (ui32 i = 0; i < index; ++i) {
        offset += AddressesProto.GetKeyColumns(i).GetSize();
    }
    return TReadRange(offset, AddressesProto.GetKeyColumns(index).GetSize());
}

TReadRange TSubColumnsHeader::GetColumnBodyReadRange(const ui32 index) const {
    const auto range = GetColumnReadRange(index);
    if (!ReadLayout) {
        return range;
    }
    YDB_LOG_ENSURE(IsColumnHeaderLoaded(index));
    const auto& body = ColumnHeaders.at(index).GetBodyRange();
    return TReadRange(range.GetOffset() + body.Offset, body.Size);
}

TReadRange TSubColumnsHeader::GetOthersReadRange() const {
    if (ReadLayout && ReadLayout->GetOthersReadRange()) {
        const auto& range = *ReadLayout->GetOthersReadRange();
        return TReadRange(range.Offset, range.Size);
    }
    return TReadRange(HeaderSize + ColumnsSize, OthersSize);
}

TConclusionStatus TSubColumnsHeader::InitColumnHeader(const ui32 index, const TStringBuf prefix, const ui32 sourceRows) {
    if (index >= GetColumnsCount()) {
        return TConclusionStatus::Fail("SubColumns key index is out of bounds");
    }
    if (IsColumnHeaderLoaded(index)) {
        return TConclusionStatus::Success();
    }
    auto header = NV2::TSubColumnPayloadHeader::ReadHeader(prefix, GetColumnReadRange(index).GetSize(), sourceRows);
    if (header.IsFail()) {
        return header;
    }
    HeaderSize += header->GetBodyRange().Offset;
    ColumnsSize -= header->GetBodyRange().Offset;
    ColumnHeaders.emplace(index, header.DetachResult());
    return TConclusionStatus::Success();
}

TConclusionStatus TSubColumnsHeader::InitOthersHeader(const TStringBuf prefix, const ui32 sourceRows) {
    if (IsOthersHeaderLoaded()) {
        return TConclusionStatus::Success();
    }
    auto header =
        NV2::TOthersPayloadHeader::ReadHeader(prefix, GetOthersReadRange().GetSize(), sourceRows, ReadLayout->GetPathNames().OtherPaths.size());
    if (header.IsFail()) {
        return header;
    }
    HeaderSize += header->GetBodyRange().Offset;
    OthersSize -= header->GetBodyRange().Offset;
    OthersHeader = header.DetachResult();
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<IChunkedArray>> TSubColumnsHeader::ReadColumn(const ui32 index, const TString& blob,
    const TChunkConstructionData& externalInfo, const TEncodingParams& encodingParams, const bool deserialize) {
    if (index >= GetColumnsCount() || blob.size() != GetColumnReadRange(index).GetSize()) {
        return TConclusionStatus::Fail("SubColumns key payload size or index does not match header");
    }
    if (ReadLayout) {
        const auto status = InitColumnHeader(index, blob, externalInfo.GetRecordsCount());
        if (status.IsFail()) {
            return status;
        }
        const auto& header = ColumnHeaders.at(index);
        const auto& body = header.GetBodyRange();
        return NV2::DeserializeColumnBody(TString(blob.data() + body.Offset, body.Size), header, externalInfo);
    }
    auto loader = std::make_shared<TColumnLoader>(
        externalInfo.GetDefaultSerializer(), GetAccessorConstructor(index, encodingParams), GetField(index), nullptr, 0);
    if (deserialize) {
        return loader->ApplyConclusion(blob, externalInfo.GetRecordsCount(), std::nullopt, GetColumnAdditionalData(index));
    }
    return std::make_shared<TDeserializeChunkedArray>(externalInfo.GetRecordsCount(), loader, blob, true, GetColumnAdditionalData(index));
}

TConclusion<TOthersData> TSubColumnsHeader::ReadOthers(const TString& blob, const TChunkConstructionData& externalInfo, const bool deserialize) {
    if (!HasOthers() || blob.size() != GetOthersReadRange().GetSize()) {
        return TConclusionStatus::Fail("SubColumns others payload size does not match header");
    }
    if (ReadLayout) {
        const auto status = InitOthersHeader(blob, externalInfo.GetRecordsCount());
        if (status.IsFail()) {
            return status;
        }
        const auto body = OthersHeader->GetBodyRange();
        return NV2::DeserializeOthersBody(
            TStringBuf(blob.data() + body.Offset, body.Size), *OthersHeader, ReadLayout->GetPathNames().OtherPaths, externalInfo);
    }
    auto container = TConstructor::BuildOthersContainer(blob, AddressesProto, externalInfo, deserialize);
    if (container.IsFail()) {
        return container;
    }
    return TOthersData(OtherStats, container.DetachResult());
}

const TDictStats& TSubColumnsHeader::GetColumnStats() const {
    YDB_LOG_ENSURE(!ReadLayout);
    return ColumnStats;
}

const TDictStats& TSubColumnsHeader::GetOtherStats() const {
    YDB_LOG_ENSURE(!ReadLayout);
    return OtherStats;
}

const NKikimrArrowAccessorProto::TSubColumnsAccessor& TSubColumnsHeader::GetAddressesProto() const {
    YDB_LOG_ENSURE(!ReadLayout);
    return AddressesProto;
}

ui32 TSubColumnsHeader::GetHeaderSize() const {
    return HeaderSize;
}

ui32 TSubColumnsHeader::GetColumnsSize() const {
    return ColumnsSize;
}

ui32 TSubColumnsHeader::GetOthersSize() const {
    return OthersSize;
}

TSubColumnsHeader TSubColumnsHeader::BuildEmpty() {
    static const TSubColumnsHeader result(TDictStats::BuildEmpty(), TDictStats::BuildEmpty(), {}, 0);
    return result;
}

TSubColumnsHeader TSubColumnsHeader::BuildFromV2(NV2::TReadLayout layout) {
    auto result = BuildEmpty();
    result.ReadLayout = std::make_shared<const NV2::TReadLayout>(std::move(layout));
    for (ui32 i = 0; i < result.GetColumnsCount(); ++i) {
        result.ColumnsSize += result.ReadLayout->GetColumnReadRange(i).Size;
    }
    if (const auto& range = result.ReadLayout->GetOthersReadRange()) {
        result.OthersSize = range->Size;
    }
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
