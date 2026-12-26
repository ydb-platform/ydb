#include "payload.h"

#include "dense_encoding/constructors.h"

#include <ydb/core/formats/arrow/accessor/common/value_type.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {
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

}
