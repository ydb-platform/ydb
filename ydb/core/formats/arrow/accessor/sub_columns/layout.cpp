#include "accessor.h"
#include "constructor.h"
#include "layout.h"
#include "settings.h"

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

}

namespace NV2 {

TConclusion<TBlobWithAdditionalAccessorData> Serialize(const TSubColumnsArray& array, const TSettings& settings,
    const NKikimrArrowAccessorProto::TSubColumnsAccessor& proto, const std::vector<TString>& bodies) {
    const auto& columnStats = array.GetColumnsData().GetStats();
    const auto& otherStats = array.GetOthersData().GetStats();
    NKikimrArrowAccessorProto::TSubColumnsAccessorData metadata;
    TSubColumnsAccessorData::TPathNames paths;
    TString data;
    ui32 bodyIndex = 0;
    for (ui32 i = 0; i < columnStats.GetColumnsCount(); ++i) {
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
        const auto type = columnStats.GetAccessorType(i);
        switch (type) {
            case IChunkedArray::EType::Array:
                header.MutablePlain();
                break;
            case IChunkedArray::EType::SparsedArray:
                header.MutableSparsed();
                break;
            case IChunkedArray::EType::Dictionary: {
                const auto& dictionary = proto.GetKeyColumns(i).GetAdditionalAccessorData().GetDictionaryAccessorData();
                header.MutableDictionary()->SetDictionaryBlobSize(dictionary.GetDictionaryBlobSize());
                header.MutableDictionary()->SetPositionsBlobSize(dictionary.GetPositionsBlobSize());
                break;
            }
            default:
                return TConclusionStatus::Fail("Unsupported SubColumns V2 key accessor type");
        }
        const auto valueType = columnStats.GetValueType(i);
        header.SetValueType(static_cast<ui32>(valueType));
        header.SetRecordsCount(columnStats.GetColumnRecordsCount(i));
        header.SetRawBytes(columnStats.GetColumnSize(i));
        if (settings.GetEncodingParams().IsEnabled() && type != IChunkedArray::EType::SparsedArray &&
            (valueType == EValueType::BinaryJson || valueType == EValueType::String)) {
            header.SetDenseEncodingVersion(settings.GetDenseEncodingVersionResolved());
        }
        auto size = AppendPayload(data, header, { bodies[bodyIndex++] });
        if (size.IsFail()) {
            return size;
        }
        metadata.AddKeySubColumns()->SetSize(*size);
        paths.KeyPaths.emplace_back(columnStats.GetColumnNameString(i));
    }
    if (proto.OtherColumnsSize()) {
        NKikimrArrowAccessorProto::TOthersPayloadHeader header;
        header.SetRecordsCount(proto.GetOtherRecordsCount());
        for (ui32 i = 0; i < otherStats.GetColumnsCount(); ++i) {
            auto* stats = header.AddPathStats();
            stats->SetRecordsCount(otherStats.GetColumnRecordsCount(i));
            stats->SetRawBytes(otherStats.GetColumnSize(i));
            metadata.AddOtherSubColumns();
            paths.OtherPaths.emplace_back(otherStats.GetColumnNameString(i));
        }
        header.SetRecordIndicesSize(proto.GetOtherColumns(0).GetSize());
        header.SetKeysSize(proto.GetOtherColumns(1).GetSize());
        header.SetValuesSize(proto.GetOtherColumns(2).GetSize());
        auto size = AppendPayload(data, header, { bodies[bodyIndex], bodies[bodyIndex + 1], bodies[bodyIndex + 2] });
        if (size.IsFail()) {
            return size;
        }
    }
    return TBlobWithAdditionalAccessorData{ std::move(data),
        std::make_shared<TSubColumnsAccessorData>(std::move(metadata), std::move(paths), true) };
}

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
    THashSet<TString> names;
    names.reserve(pathsCount);
    auto addPath = [&](const ui64 id, const TString& name) {
        return (pending ? !id : proto.GetDictionaryId() && id && ids.emplace(id).second) &&
               names.emplace(name).second;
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

}

}
