#include "accessor.h"
#include "constructor.h"
#include "layout.h"
#include "settings.h"
#include "signals.h"

#include "dense_encoding/constructors.h"

#include <ydb/core/formats/arrow/accessor/common/value_type.h>
#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <util/generic/hash_set.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <array>
#include <initializer_list>
#include <limits>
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
    header.SetRecordIndicesSize(otherBodies[0].size());
    header.SetKeysSize(otherBodies[1].size());
    header.SetValuesSize(otherBodies[2].size());
    return AppendPayload(result, header, { otherBodies[0], otherBodies[1], otherBodies[2] });
}

}

TConclusion<TBlobWithAdditionalAccessorData> Serialize(
    const TSubColumnsArray& array, const TChunkConstructionData& externalInfo, const TSettings& settings) {
    YDB_LOG_ENSURE(array.GetRecordsCount() == externalInfo.GetRecordsCount());
    if (!settings.IsFormatVersionSupported() || !settings.IsDenseEncodingVersionSupported()) {
        return TConclusionStatus::Fail("Unsupported SubColumns format or dense encoding version");
    }
    const bool formatV2 = settings.GetFormatVersionResolved() == 2;
    const auto& columnStats = array.GetColumnsData().GetStats();
    const auto& otherStats = array.GetOthersData().GetStats();
    const ui32 otherRecordsCount = array.GetOthersData().GetRecords()->GetRecordsCount();
    NKikimrArrowAccessorProto::TSubColumnsAccessor header;
    NKikimrArrowAccessorProto::TSubColumnsAccessorData metadata;
    TSubColumnsAccessorData::TPathNames paths;
    TString data;
    std::vector<TString> bodies;
    ui64 bodiesSize = 0;
    TMonotonic pred = TMonotonic::Now();
    for (ui32 i = 0; i < columnStats.GetColumnsCount(); ++i) {
        const auto& column = array.GetColumnsData().GetRecords()->GetColumnVerified(i);
        const auto type = columnStats.GetField(i)->type();
        YDB_LOG_ENSURE(columnStats.GetColumnRecordsCount(i) <= array.GetRecordsCount());
        YDB_LOG_ENSURE(column->GetRecordsCount() == array.GetRecordsCount());
        const TChunkConstructionData context(array.GetRecordsCount(), nullptr, type, externalInfo.GetDefaultSerializer());
        const auto constructor = columnStats.GetAccessorConstructor(i, settings.GetEncodingParams());
        auto materialized = constructor->Construct(column, context);
        if (materialized.IsFail()) {
            return materialized;
        }
        auto body = constructor.SerializeToBlobAndMeta(*materialized, context);
        const TMonotonic next = TMonotonic::Now();
        TSignals::GetColumnSignals().OnBlobSize(columnStats.GetColumnSize(i), body.Blob.size(), next - pred);
        pred = next;
        if (formatV2) {
            auto size = AppendKeyPayload(data, columnStats, i, settings, body);
            if (size.IsFail()) {
                return size;
            }
            metadata.AddKeySubColumns()->SetSize(*size);
            paths.KeyPaths.emplace_back(columnStats.GetColumnNameString(i));
        } else {
            auto* key = header.AddKeyColumns();
            key->SetSize(body.Blob.size());
            if (auto additional = body.Meta->SerializeToProto()) {
                *key->MutableAdditionalAccessorData() = std::move(*additional);
            }
            bodiesSize += body.Blob.size();
            bodies.emplace_back(std::move(body.Blob));
        }
    }
    ui64 statsRecordsCount = 0;
    for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
        YDB_LOG_ENSURE(otherStats.GetColumnRecordsCount(i) <= array.GetRecordsCount());
        statsRecordsCount += otherStats.GetColumnRecordsCount(i);
        if (formatV2) {
            metadata.AddOtherSubColumns();
            paths.OtherPaths.emplace_back(otherStats.GetColumnNameString(i));
        }
    }
    YDB_LOG_ENSURE(statsRecordsCount == otherRecordsCount);
    if (otherRecordsCount || (formatV2 && (!columnStats.GetColumnsCount() || otherStats.GetColumnsCount()))) {
        std::array<TString, 3> otherBodies;
        pred = TMonotonic::Now();
        for (ui32 i = 0; i < otherBodies.size(); ++i) {
            const auto& column = array.GetOthersData().GetRecords()->GetColumnVerified(i);
            const auto& type = TOthersData::GetSchema()->field(i)->type();
            if (!otherRecordsCount) {
                otherBodies[i] =
                    externalInfo.GetDefaultSerializer()->SerializePayload(NArrow::MakeEmptyBatch(arrow::schema({ arrow::field("val", type) })));
            } else {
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
            if (!formatV2) {
                header.AddOtherColumns()->SetSize(otherBodies[i].size());
                bodiesSize += otherBodies[i].size();
                bodies.emplace_back(std::move(otherBodies[i]));
            }
        }
        if (formatV2) {
            auto size = AppendOthersPayload(data, otherStats, otherRecordsCount, otherBodies);
            if (size.IsFail()) {
                return size;
            }
        }
    }
    if (formatV2) {
        return TBlobWithAdditionalAccessorData{ std::move(data),
            std::make_shared<TSubColumnsAccessorData>(std::move(metadata), std::move(paths), true) };
    }
    const TString columns = columnStats.GetColumnsCount() ? columnStats.SerializeAsString(nullptr) : TString();
    const TString others = otherStats.GetColumnsCount() ? otherStats.SerializeAsString(nullptr) : TString();
    header.SetColumnStatsSize(columns.size());
    header.SetOtherStatsSize(others.size());
    header.SetOtherRecordsCount(otherRecordsCount);
    const TString proto = header.SerializeAsString();
    const ui32 protoSize = proto.size();
    data.reserve(sizeof(ui32) + proto.size() + columns.size() + others.size() + bodiesSize);
    data.append(reinterpret_cast<const char*>(&protoSize), sizeof(protoSize));
    data.append(proto);
    data.append(columns);
    data.append(others);
    for (const auto& body : bodies) {
        data.append(body);
    }
    return TBlobWithAdditionalAccessorData{ std::move(data), std::make_shared<TEmptyAdditionalData>() };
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
    if (!proto.GetRecordsCount() || proto.GetRecordsCount() > recordsCount) {
        return TConclusionStatus::Fail("SubColumns V2 path records count is empty or exceeds chunk rows count");
    }
    const ui32 denseVersion = proto.GetDenseEncodingVersion();
    if (denseVersion > 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 dense encoding version");
    }
    if (denseVersion && proto.GetValueType() != static_cast<ui32>(EValueType::BinaryJson) &&
        proto.GetValueType() != static_cast<ui32>(EValueType::String)) {
        return TConclusionStatus::Fail("SubColumns V2 dense encoding requires BinaryJson or String values");
    }
    result.AdditionalData = std::make_shared<TEmptyAdditionalData>();
    if (proto.HasSparsed()) {
        if (denseVersion) {
            return TConclusionStatus::Fail("SubColumns V2 sparse encoding requires Arrow IPC");
        }
        result.Constructor = std::make_shared<NSparsed::TConstructor>();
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
        result.Constructor = denseVersion ? TConstructorContainer(std::make_shared<TDictionaryDenseConstructor>())
                                         : TConstructorContainer(std::make_shared<NDictionary::TConstructor>());
        result.AdditionalData = std::make_shared<TDictionaryAccessorData>(dictionarySize, positionsSize);
    } else if (proto.HasPlain()) {
        result.Constructor = denseVersion ? TConstructorContainer(std::make_shared<TBinaryDenseConstructor>())
                                         : TConstructorContainer(std::make_shared<NPlain::TConstructor>());
    } else {
        return TConclusionStatus::Fail("Unknown SubColumns V2 payload encoding");
    }
    return result;
}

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
        if (!stats.GetRecordsCount() || stats.GetRecordsCount() > recordsCount) {
            return TConclusionStatus::Fail("SubColumns V2 others path records count is empty or exceeds chunk rows count");
        }
        totalRecordsCount += stats.GetRecordsCount();
    }
    if (totalRecordsCount != proto.GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns V2 others statistics do not match triples count");
    }
    result.BodyRange = *bodyRange;
    return result;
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
        if ((i && paths.KeyPaths[i - 1] >= paths.KeyPaths[i]) ||
            !addPath(proto.GetKeySubColumns(i).GetGlobalPathId(), paths.KeyPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 key paths have missing IDs, duplicate entries or noncanonical order");
        }
        const ui32 size = proto.GetKeySubColumns(i).GetSize();
        if (size <= sizeof(ui32) || size > payloadSize - offset) {
            return TConclusionStatus::Fail("SubColumns V2 key payload size is invalid or exceeds chunk size");
        }
        result.KeyRanges.push_back({ static_cast<ui32>(offset), size });
        offset += size;
    }
    for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
        if ((i && paths.OtherPaths[i - 1] >= paths.OtherPaths[i]) ||
            !addPath(proto.GetOtherSubColumns(i).GetGlobalPathId(), paths.OtherPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 others paths have missing IDs, duplicate entries or noncanonical order");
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

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(const TString& data, const TChunkConstructionData& externalInfo,
    std::shared_ptr<const TSubColumnsAccessorData> metadata, const TSettings& settings) {
    auto layout = TReadLayout::Build(std::move(metadata), data.size());
    if (layout.IsFail()) {
        return layout;
    }
    const auto& paths = layout->GetPathNames();

    TDictStats::TBuilder statsBuilder;
    std::vector<std::shared_ptr<IChunkedArray>> arrays;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        const auto& range = layout->GetColumnReadRange(i);
        const TStringBuf payload(data.data() + range.Offset, range.Size);
        auto header = TSubColumnPayloadHeader::ReadHeader(payload, range.Size, externalInfo.GetRecordsCount());
        if (header.IsFail()) {
            return header;
        }
        const auto& proto = header->Proto;
        const auto valueType = static_cast<EValueType>(proto.GetValueType());
        statsBuilder.Add(paths.KeyPaths[i], proto.GetRecordsCount(), proto.GetRawBytes(), header->Constructor->GetType(), valueType);
        auto loader = std::make_shared<TColumnLoader>(externalInfo.GetDefaultSerializer(), header->Constructor,
            arrow::field(std::string(paths.KeyPaths[i].data(), paths.KeyPaths[i].size()), GetArrowTypeForValueType(valueType)), nullptr, 0);
        arrays.emplace_back(std::make_shared<TDeserializeChunkedArray>(externalInfo.GetRecordsCount(), std::move(loader),
            TString(payload.data() + header->BodyRange.Offset, header->BodyRange.Size), true, header->AdditionalData));
    }
    TOthersData others = TOthersData::BuildEmpty();
    if (const auto& range = layout->GetOthersReadRange()) {
        const TStringBuf payload(data.data() + range->Offset, range->Size);
        auto header = TOthersPayloadHeader::ReadHeader(payload, range->Size, externalInfo.GetRecordsCount(), paths.OtherPaths.size());
        if (header.IsFail()) {
            return header;
        }
        TDictStats::TBuilder otherStats;
        for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
            const auto& stats = header->Proto.GetPathStats(i);
            otherStats.Add(paths.OtherPaths[i], stats.GetRecordsCount(), stats.GetRawBytes(), IChunkedArray::EType::Array, EValueType::BinaryJson);
        }
        NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
        proto.SetOtherRecordsCount(header->Proto.GetRecordsCount());
        proto.AddOtherColumns()->SetSize(header->Proto.GetRecordIndicesSize());
        proto.AddOtherColumns()->SetSize(header->Proto.GetKeysSize());
        proto.AddOtherColumns()->SetSize(header->Proto.GetValuesSize());
        const auto body = header->BodyRange;
        auto result = TConstructor::BuildOthersContainer(TStringBuf(payload.data() + body.Offset, body.Size), proto, externalInfo, false);
        if (result.IsFail()) {
            return result;
        }
        others = TOthersData(otherStats.Finish(), result.DetachResult());
    }
    TColumnsData columns = TColumnsData::BuildEmpty(externalInfo.GetRecordsCount());
    if (!arrays.empty()) {
        auto stats = statsBuilder.Finish();
        columns = TColumnsData(stats, std::make_shared<TGeneralContainer>(stats.BuildColumnsSchema(), std::move(arrays)));
    }
    return std::make_shared<TSubColumnsArray>(
        std::move(columns), std::move(others), externalInfo.GetColumnType(), externalInfo.GetRecordsCount(), settings);
}

}

}
