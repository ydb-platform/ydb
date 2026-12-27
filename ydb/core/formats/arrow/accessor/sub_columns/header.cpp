#include "header.h"
#include "settings.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <util/system/byteorder.h>

#include <initializer_list>
#include <limits>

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
