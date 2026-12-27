#include "accessor.h"
#include "layout.h"
#include "settings.h"
#include "signals.h"

#include "dense_encoding/constructors.h"

#include <ydb/core/formats/arrow/accessor/common/value_type.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <util/generic/hash_set.h>
#include <util/stream/str.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <array>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#include <utility>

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

TConclusion<std::vector<TBlobWithAdditionalAccessorData>> SerializeKeyBodies(
    const TSubColumnsArray& array, const TChunkConstructionData& externalInfo, const TSettings& settings) {
    const auto& columnStats = array.GetColumnsData().GetStats();
    std::vector<TBlobWithAdditionalAccessorData> keyBodies;
    keyBodies.reserve(columnStats.GetColumnsCount());
    TMonotonic pred = TMonotonic::Now();
    for (ui32 i = 0; i < columnStats.GetColumnsCount(); ++i) {
        const auto& column = array.GetColumnsData().GetRecords()->GetColumnVerified(i);
        const auto type = columnStats.GetField(i)->type();
        if (columnStats.GetColumnRecordsCount(i) > array.GetRecordsCount() || column->GetRecordsCount() != array.GetRecordsCount() ||
            !column->GetDataType()->Equals(type)) {
            return TConclusionStatus::Fail("SubColumns key does not match serialization context");
        }
        const auto accessorType = columnStats.GetAccessorType(i);
        if (accessorType != IChunkedArray::EType::Array && accessorType != IChunkedArray::EType::SparsedArray &&
            accessorType != IChunkedArray::EType::Dictionary) {
            return TConclusionStatus::Fail("Unsupported SubColumns key accessor type");
        }
        const TChunkConstructionData context(array.GetRecordsCount(), nullptr, type, externalInfo.GetDefaultSerializer());
        const auto constructor = columnStats.GetAccessorConstructor(i, settings.GetEncodingParams());
        auto materialized = constructor->Construct(column, context);
        if (materialized.IsFail()) {
            return materialized;
        }
        keyBodies.emplace_back(constructor.SerializeToBlobAndMeta(*materialized, context));
        const TMonotonic next = TMonotonic::Now();
        TSignals::GetColumnSignals().OnBlobSize(columnStats.GetColumnSize(i), keyBodies.back().Blob.size(), next - pred);
        pred = next;
    }
    return keyBodies;
}

TConclusion<std::array<TString, 3>> SerializeOtherBodies(
    const TSubColumnsArray& array, const TChunkConstructionData& externalInfo, const TSettings& settings) {
    const auto& otherStats = array.GetOthersData().GetStats();
    const ui32 otherRecordsCount = array.GetOthersData().GetRecords()->GetRecordsCount();
    ui64 statsRecordsCount = 0;
    for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
        if (otherStats.GetColumnRecordsCount(i) > array.GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns others path records count exceeds chunk rows count");
        }
        statsRecordsCount += otherStats.GetColumnRecordsCount(i);
    }
    if (statsRecordsCount != otherRecordsCount) {
        return TConclusionStatus::Fail("SubColumns others statistics do not match triples count");
    }
    std::array<TString, 3> otherBodies;
    if (otherRecordsCount ||
        (settings.GetFormatVersionResolved() == 2 && (!array.GetColumnsData().GetStats().GetColumnsCount() || otherStats.GetColumnsCount()))) {
        TMonotonic pred = TMonotonic::Now();
        for (ui32 i = 0; i < otherBodies.size(); ++i) {
            const auto& column = array.GetOthersData().GetRecords()->GetColumnVerified(i);
            const auto& type = TOthersData::GetSchema()->field(i)->type();
            if (column->GetRecordsCount() != otherRecordsCount || !column->GetDataType()->Equals(type)) {
                return TConclusionStatus::Fail("SubColumns others array does not match serialization context");
            }
            if (!otherRecordsCount) {
                otherBodies[i] =
                    externalInfo.GetDefaultSerializer()->SerializePayload(NArrow::MakeEmptyBatch(arrow::schema({ arrow::field("val", type) })));
                continue;
            }
            const TChunkConstructionData context(otherRecordsCount, nullptr, type, externalInfo.GetDefaultSerializer());
            const NPlain::TConstructor constructor;
            auto materialized = constructor.Construct(column, context);
            if (materialized.IsFail()) {
                return materialized;
            }
            otherBodies[i] = constructor.SerializeToBlobAndMeta(*materialized, context).Blob;
            const TMonotonic next = TMonotonic::Now();
            TSignals::GetOtherSignals().OnBlobSize((*materialized)->GetRawSizeVerified(), otherBodies[i].size(), next - pred);
            pred = next;
        }
    }
    return otherBodies;
}

}

TConclusion<TBlobWithAdditionalAccessorData> Serialize(
    const TSubColumnsArray& array, const TChunkConstructionData& externalInfo, const TSettings& settings) {
    if (array.GetRecordsCount() != externalInfo.GetRecordsCount() || !array.GetDataType()->Equals(externalInfo.GetColumnType())) {
        return TConclusionStatus::Fail("SubColumns array does not match serialization context");
    }
    if (!settings.IsFormatVersionSupported() || !settings.IsDenseEncodingVersionSupported()) {
        return TConclusionStatus::Fail("Unsupported SubColumns format or dense encoding version");
    }
    auto keyBodies = SerializeKeyBodies(array, externalInfo, settings);
    if (keyBodies.IsFail()) {
        return keyBodies;
    }
    auto otherBodies = SerializeOtherBodies(array, externalInfo, settings);
    if (otherBodies.IsFail()) {
        return otherBodies;
    }
    return BuildSubColumnsBlob(array.GetColumnsData().GetStats(), array.GetOthersData().GetStats(),
        array.GetOthersData().GetRecords()->GetRecordsCount(), settings, *keyBodies, *otherBodies);
}

namespace NV2 {

namespace {

template <class TProto>
TConclusion<TPayloadRange> ReadPayloadHeader(const TStringBuf prefix, const ui32 payloadSize, TProto& proto) {
    if (prefix.size() < sizeof(ui32) || payloadSize < sizeof(ui32)) {
        return TConclusionStatus::Fail("SubColumns V2 payload size prefix is truncated");
    }
    const ui32 headerSize = LittleToHost(ReadUnaligned<ui32>(prefix.data()));
    const ui64 headerEnd = sizeof(ui32) + ui64(headerSize);
    if (headerEnd > payloadSize || headerEnd > prefix.size()) {
        return TConclusionStatus::Fail("SubColumns V2 payload header is truncated");
    }
    if (headerSize > static_cast<ui32>(std::numeric_limits<int>::max()) ||
        !proto.ParseFromArray(prefix.data() + sizeof(ui32), static_cast<int>(headerSize))) {
        return TConclusionStatus::Fail("Cannot parse SubColumns V2 payload header");
    }
    if (proto.GetFormatVersion() != 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 payload format version");
    }
    if (headerEnd == payloadSize) {
        return TConclusionStatus::Fail("SubColumns V2 payload body is empty");
    }
    return TPayloadRange{ static_cast<ui32>(headerEnd), static_cast<ui32>(payloadSize - headerEnd) };
}

}

TSubColumnPayloadHeader::TSubColumnPayloadHeader() = default;

TConclusion<TSubColumnPayloadHeader> TSubColumnPayloadHeader::ReadHeader(
    const TStringBuf prefix, const ui32 payloadSize, const ui32 recordsCount) {
    TSubColumnPayloadHeader result;
    auto bodyRange = ReadPayloadHeader(prefix, payloadSize, result.Proto);
    if (bodyRange.IsFail()) {
        return bodyRange;
    }
    result.BodyRange = bodyRange.DetachResult();
    const auto& proto = result.Proto;
    if (proto.GetValueType() > static_cast<ui32>(EValueType::String)) {
        return TConclusionStatus::Fail("Unknown SubColumns V2 value type");
    }
    if (proto.GetRecordsCount() > recordsCount) {
        return TConclusionStatus::Fail("SubColumns V2 path records count exceeds chunk rows count");
    }
    const ui32 denseVersion = proto.GetDenseEncodingVersion();
    if (denseVersion > 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 dense encoding version");
    }
    if (denseVersion && proto.GetValueType() != static_cast<ui32>(EValueType::BinaryJson) &&
        proto.GetValueType() != static_cast<ui32>(EValueType::String)) {
        return TConclusionStatus::Fail("SubColumns V2 dense encoding requires BinaryJson or String values");
    }
    if (proto.HasSparsed()) {
        if (denseVersion) {
            return TConclusionStatus::Fail("SubColumns V2 sparse encoding requires Arrow IPC");
        }
    } else if (proto.HasDictionary()) {
        const auto& dictionary = proto.GetDictionary();
        const ui32 dictionarySize = dictionary.GetDictionaryBlobSize();
        const ui32 positionsSize = dictionary.GetPositionsBlobSize();
        if (!dictionarySize || !positionsSize || ui64(dictionarySize) + positionsSize != result.BodyRange.Size) {
            return TConclusionStatus::Fail("SubColumns V2 dictionary sizes do not match payload body");
        }
        if (denseVersion && dictionarySize < sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 dense dictionary count prefix is truncated");
        }
    } else if (!proto.HasPlain()) {
        return TConclusionStatus::Fail("Unknown SubColumns V2 payload encoding");
    }
    return result;
}

TConstructorContainer TSubColumnPayloadHeader::BuildAccessorConstructor() const {
    if (Proto.HasSparsed()) {
        return std::make_shared<NSparsed::TConstructor>();
    }
    if (Proto.HasDictionary()) {
        if (Proto.GetDenseEncodingVersion()) {
            return std::make_shared<TDictionaryDenseConstructor>();
        }
        return std::make_shared<NDictionary::TConstructor>();
    }
    if (Proto.GetDenseEncodingVersion()) {
        return std::make_shared<TBinaryDenseConstructor>();
    }
    return std::make_shared<NPlain::TConstructor>();
}

std::shared_ptr<IAdditionalAccessorData> TSubColumnPayloadHeader::BuildAdditionalAccessorData() const {
    if (Proto.HasDictionary()) {
        return std::make_shared<TDictionaryAccessorData>(
            Proto.GetDictionary().GetDictionaryBlobSize(), Proto.GetDictionary().GetPositionsBlobSize());
    }
    return std::make_shared<TEmptyAdditionalData>();
}

TOthersPayloadHeader::TOthersPayloadHeader() = default;

TConclusion<TOthersPayloadHeader> TOthersPayloadHeader::ReadHeader(
    const TStringBuf prefix, const ui32 payloadSize, const ui32 recordsCount, const ui32 pathsCount) {
    TOthersPayloadHeader result;
    auto bodyRange = ReadPayloadHeader(prefix, payloadSize, result.Proto);
    if (bodyRange.IsFail()) {
        return bodyRange;
    }
    const auto& proto = result.Proto;
    const ui32 indicesSize = proto.GetRecordIndicesSize();
    const ui32 keysSize = proto.GetKeysSize();
    const ui32 valuesSize = proto.GetValuesSize();
    if (!indicesSize || !keysSize || !valuesSize || ui64(indicesSize) + keysSize + valuesSize != bodyRange->Size) {
        return TConclusionStatus::Fail("SubColumns V2 others sizes do not match payload body");
    }
    if (static_cast<ui32>(proto.GetPathStats().size()) != pathsCount) {
        return TConclusionStatus::Fail("SubColumns V2 others statistics count does not match paths count");
    }
    ui64 totalRecordsCount = 0;
    for (const auto& stats : proto.GetPathStats()) {
        if (stats.GetRecordsCount() > recordsCount) {
            return TConclusionStatus::Fail("SubColumns V2 others path records count exceeds chunk rows count");
        }
        totalRecordsCount += stats.GetRecordsCount();
    }
    if (totalRecordsCount != proto.GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns V2 others statistics do not match triples count");
    }
    result.RecordIndicesRange = { bodyRange->Offset, indicesSize };
    result.KeysRange = { result.RecordIndicesRange.Offset + indicesSize, keysSize };
    result.ValuesRange = { result.KeysRange.Offset + keysSize, valuesSize };
    return result;
}

const NKikimrArrowAccessorProto::TSubColumnPayloadHeader& TSubColumnPayloadHeader::GetProto() const {
    return Proto;
}

const TPayloadRange& TSubColumnPayloadHeader::GetBodyRange() const {
    return BodyRange;
}

const NKikimrArrowAccessorProto::TOthersPayloadHeader& TOthersPayloadHeader::GetProto() const {
    return Proto;
}

const TPayloadRange& TOthersPayloadHeader::GetRecordIndicesRange() const {
    return RecordIndicesRange;
}

const TPayloadRange& TOthersPayloadHeader::GetKeysRange() const {
    return KeysRange;
}

const TPayloadRange& TOthersPayloadHeader::GetValuesRange() const {
    return ValuesRange;
}

TPayloadRange TOthersPayloadHeader::GetBodyRange() const {
    return { RecordIndicesRange.Offset, ValuesRange.Offset - RecordIndicesRange.Offset + ValuesRange.Size };
}

TReadLayout::TReadLayout(std::shared_ptr<const TSubColumnsAccessorData> metadata)
    : Metadata(std::move(metadata))
{
}

const TSubColumnsAccessorData::TPathNames& TReadLayout::GetPathNames() const {
    return *Metadata->GetPathNames();
}

const TPayloadRange& TReadLayout::GetColumnReadRange(const ui32 index) const {
    YDB_LOG_ENSURE(index < KeyRanges.size());
    return KeyRanges[index];
}

const std::optional<TPayloadRange>& TReadLayout::GetOthersReadRange() const {
    return OthersRange;
}

std::optional<ui32> TReadLayout::FindColumnIndex(const TStringBuf name) const {
    const auto it = PathIndexes.find(std::string_view(name.data(), name.size()));
    return it != PathIndexes.end() && it->second < KeyRanges.size() ? std::optional<ui32>(it->second) : std::nullopt;
}

std::optional<ui32> TReadLayout::FindOtherIndex(const TStringBuf name) const {
    const auto it = PathIndexes.find(std::string_view(name.data(), name.size()));
    return it != PathIndexes.end() && it->second >= KeyRanges.size() ? std::optional<ui32>(it->second - KeyRanges.size()) : std::nullopt;
}

TConclusion<TReadLayout> TReadLayout::Build(std::shared_ptr<const TSubColumnsAccessorData> metadata, const ui64 payloadSize) {
    if (!metadata || !metadata->GetPathNames()) {
        return TConclusionStatus::Fail("SubColumns V2 path names must be loaded before planning reads");
    }
    const bool pending = metadata->IsDictionaryPending();
    const auto& proto = metadata->GetProto();
    if (proto.GetFormatVersion() != 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 metadata format version");
    }
    if (pending && proto.GetDictionaryId()) {
        return TConclusionStatus::Fail("SubColumns V2 pending metadata already has a dictionary ID");
    }
    if (payloadSize > std::numeric_limits<ui32>::max()) {
        return TConclusionStatus::Fail("SubColumns V2 chunk exceeds maximum blob range size");
    }
    TReadLayout result(std::move(metadata));
    const auto& paths = result.GetPathNames();
    const size_t pathsCount = paths.KeyPaths.size() + paths.OtherPaths.size();
    result.KeyRanges.reserve(paths.KeyPaths.size());
    THashSet<ui64> ids;
    ids.reserve(pathsCount);
    result.PathIndexes.reserve(pathsCount);
    auto addPath = [&](const ui64 id, const TString& name) {
        return (pending ? !id : proto.GetDictionaryId() && id && ids.emplace(id).second) &&
               result.PathIndexes.emplace(std::string_view(name.data(), name.size()), result.PathIndexes.size()).second;
    };
    ui64 offset = 0;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        if (!addPath(proto.GetKeySubColumns(i).GetGlobalPathId(), *paths.KeyPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 key paths have missing IDs or duplicate entries");
        }
        const ui32 size = proto.GetKeySubColumns(i).GetSize();
        if (size <= sizeof(ui32) || size > payloadSize - offset) {
            return TConclusionStatus::Fail("SubColumns V2 key payload size is invalid or exceeds chunk size");
        }
        result.KeyRanges.push_back({ static_cast<ui32>(offset), size });
        offset += size;
    }
    for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
        if (!addPath(proto.GetOtherSubColumns(i).GetGlobalPathId(), *paths.OtherPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 others paths have missing IDs or duplicate entries");
        }
    }
    if (!paths.OtherPaths.empty() || (!pathsCount && payloadSize)) {
        const ui32 othersSize = payloadSize - offset;
        if (othersSize <= sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 others payload is missing or truncated");
        }
        result.OthersRange = TPayloadRange{ static_cast<ui32>(offset), othersSize };
    } else if (offset != payloadSize) {
        return TConclusionStatus::Fail("SubColumns V2 chunk has trailing bytes without others paths");
    }
    return result;
}

TConclusion<std::shared_ptr<IChunkedArray>> DeserializeColumnBody(
    const TString& body, const TSubColumnPayloadHeader& header, const TChunkConstructionData& externalInfo) {
    if (body.size() != header.GetBodyRange().Size) {
        return TConclusionStatus::Fail("SubColumns V2 key body size does not match header");
    }
    if (header.GetProto().GetRecordsCount() > externalInfo.GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns V2 path records count exceeds chunk rows count");
    }
    const TChunkConstructionData context(externalInfo.GetRecordsCount(), nullptr,
        GetArrowTypeForValueType(static_cast<EValueType>(header.GetProto().GetValueType())), externalInfo.GetDefaultSerializer(), std::nullopt,
        header.BuildAdditionalAccessorData());
    auto array = header.BuildAccessorConstructor().DeserializeFromString(body, context);
    if (array.IsFail()) {
        return array;
    }
    if ((*array)->GetRecordsCount() != externalInfo.GetRecordsCount() ||
        (*array)->GetNullsCount() != externalInfo.GetRecordsCount() - header.GetProto().GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns V2 key values do not match records count");
    }
    return array;
}

TConclusion<TOthersData> DeserializeOthersBody(const TStringBuf body, const TOthersPayloadHeader& header,
    const std::vector<std::shared_ptr<const TString>>& paths, const TChunkConstructionData& externalInfo) {
    const auto bodyRange = header.GetBodyRange();
    if (body.size() != bodyRange.Size) {
        return TConclusionStatus::Fail("SubColumns V2 others body size does not match header");
    }
    const auto& proto = header.GetProto();
    if (paths.size() != static_cast<size_t>(proto.GetPathStats().size())) {
        return TConclusionStatus::Fail("SubColumns V2 others statistics count does not match paths count");
    }
    const TPayloadRange ranges[] = { header.GetRecordIndicesRange(), header.GetKeysRange(), header.GetValuesRange() };
    arrow::ArrayVector arrays;
    for (ui32 i = 0; i < std::size(ranges); ++i) {
        auto schema = arrow::schema({ arrow::field("val", TOthersData::GetSchema()->field(i)->type()) });
        auto batch = externalInfo.GetDefaultSerializer()->Deserialize(
            TString(body.data() + (ranges[i].Offset - bodyRange.Offset), ranges[i].Size), schema);
        if (!batch.ok()) {
            return TConclusionStatus::Fail(TStringBuilder() << "Cannot read SubColumns V2 others array: " << batch.status().ToString());
        }
        if (!*batch || (*batch)->num_columns() != 1 || (*batch)->num_rows() != proto.GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns V2 others array has unexpected length or column count");
        }
        auto array = (*batch)->column(0);
        if (!array->type()->Equals(schema->field(0)->type()) || !array->ValidateFull().ok() || array->null_count()) {
            return TConclusionStatus::Fail("SubColumns V2 others array has invalid values or type");
        }
        arrays.emplace_back(std::move(array));
    }
    const auto& indices = static_cast<const arrow::UInt32Array&>(*arrays[0]);
    const auto& keys = static_cast<const arrow::UInt32Array&>(*arrays[1]);
    const auto& values = static_cast<const arrow::BinaryArray&>(*arrays[2]);
    std::vector<ui32> counts(paths.size(), 0);
    std::vector<ui64> rawBytes(paths.size(), 0);
    for (ui32 i = 0; i < proto.GetRecordsCount(); ++i) {
        if (indices.Value(i) >= externalInfo.GetRecordsCount() || keys.Value(i) >= paths.size()) {
            return TConclusionStatus::Fail("SubColumns V2 others record index or key is out of bounds");
        }
        ++counts[keys.Value(i)];
        rawBytes[keys.Value(i)] += values.value_length(i);
    }
    std::map<TStringBuf, ui32> sortedPaths;
    for (ui32 i = 0; i < paths.size(); ++i) {
        if (counts[i] != proto.GetPathStats(i).GetRecordsCount() || rawBytes[i] != proto.GetPathStats(i).GetRawBytes()) {
            return TConclusionStatus::Fail("SubColumns V2 others values do not match path statistics");
        }
        if (counts[i]) {
            sortedPaths.emplace(*paths[i], i);
        }
    }
    if (!proto.GetRecordsCount()) {
        return TOthersData::BuildEmpty();
    }
    std::vector<ui32> remap(paths.size());
    TDictStats::TBuilder statsBuilder;
    ui32 nextKey = 0;
    bool keysUnchanged = true;
    for (const auto& [name, oldKey] : sortedPaths) {
        remap[oldKey] = nextKey++;
        keysUnchanged &= remap[oldKey] == oldKey;
        statsBuilder.Add(
            std::string_view(name.data(), name.size()), counts[oldKey], rawBytes[oldKey], IChunkedArray::EType::Array, EValueType::BinaryJson);
    }
    auto address = [&](const ui32 i) {
        return std::make_pair(indices.Value(i), remap[keys.Value(i)]);
    };
    bool ordered = true;
    for (ui32 i = 1; i < proto.GetRecordsCount(); ++i) {
        if (!(address(i - 1) < address(i))) {
            ordered = false;
            break;
        }
    }
    auto stats = statsBuilder.Finish();
    if (keysUnchanged && ordered) {
        return TOthersData(stats,
            std::make_shared<TGeneralContainer>(arrow::RecordBatch::Make(TOthersData::GetSchema(), proto.GetRecordsCount(), std::move(arrays))));
    }
    std::vector<ui32> order(proto.GetRecordsCount());
    std::iota(order.begin(), order.end(), ui32(0));
    if (!ordered) {
        std::sort(order.begin(), order.end(), [&](const ui32 left, const ui32 right) {
            return address(left) < address(right);
        });
    }
    TOthersData::TBuilderWithStats builder;
    for (ui32 i = 0; i < order.size(); ++i) {
        if (i && address(order[i - 1]) == address(order[i])) {
            return TConclusionStatus::Fail("SubColumns V2 others contains duplicate record and key");
        }
        const auto [recordIndex, key] = address(order[i]);
        const auto value = values.GetView(order[i]);
        builder.Add(recordIndex, key, std::string_view(value.data(), value.size()));
    }
    return builder.Finish(TOthersData::TFinishContext(stats));
}

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(const TString& data, const TChunkConstructionData& externalInfo,
    std::shared_ptr<const TSubColumnsAccessorData> metadata, const TSettings& settings) {
    auto layout = TReadLayout::Build(std::move(metadata), data.size());
    if (layout.IsFail()) {
        return layout;
    }
    const auto& paths = layout->GetPathNames();

    struct TKeyColumn {
        TSubColumnPayloadHeader Header;
        std::shared_ptr<IChunkedArray> Array;
    };

    std::map<TStringBuf, TKeyColumn> keys;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        const auto& range = layout->GetColumnReadRange(i);
        const TStringBuf payload(data.data() + range.Offset, range.Size);
        auto header = TSubColumnPayloadHeader::ReadHeader(payload, range.Size, externalInfo.GetRecordsCount());
        if (header.IsFail()) {
            return header;
        }
        const auto& body = header->GetBodyRange();
        auto array = DeserializeColumnBody(TString(payload.data() + body.Offset, body.Size), *header, externalInfo);
        if (array.IsFail()) {
            return array;
        }
        if (header->GetProto().GetRecordsCount()) {
            keys.emplace(*paths.KeyPaths[i], TKeyColumn{ header.DetachResult(), array.DetachResult() });
        }
    }
    TOthersData others = TOthersData::BuildEmpty();
    if (const auto& range = layout->GetOthersReadRange()) {
        const TStringBuf payload(data.data() + range->Offset, range->Size);
        auto header = TOthersPayloadHeader::ReadHeader(payload, range->Size, externalInfo.GetRecordsCount(), paths.OtherPaths.size());
        if (header.IsFail()) {
            return header;
        }
        const auto body = header->GetBodyRange();
        auto result = DeserializeOthersBody(TStringBuf(payload.data() + body.Offset, body.Size), *header, paths.OtherPaths, externalInfo);
        if (result.IsFail()) {
            return result;
        }
        others = result.DetachResult();
    }
    TColumnsData columns = TColumnsData::BuildEmpty(externalInfo.GetRecordsCount());
    if (!keys.empty()) {
        TDictStats::TBuilder statsBuilder;
        std::vector<std::shared_ptr<IChunkedArray>> arrays;
        for (auto& [name, column] : keys) {
            const auto& header = column.Header.GetProto();
            statsBuilder.Add(std::string_view(name.data(), name.size()), header.GetRecordsCount(), header.GetRawBytes(), column.Array->GetType(),
                static_cast<EValueType>(header.GetValueType()));
            arrays.emplace_back(std::move(column.Array));
        }
        auto stats = statsBuilder.Finish();
        columns = TColumnsData(stats, std::make_shared<TGeneralContainer>(stats.BuildColumnsSchema(), std::move(arrays)));
    }
    return std::make_shared<TSubColumnsArray>(
        std::move(columns), std::move(others), externalInfo.GetColumnType(), externalInfo.GetRecordsCount(), settings);
}

}

}
