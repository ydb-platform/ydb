#include "accessor.h"
#include "payload.h"
#include "reader.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <algorithm>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#include <set>
#include <utility>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {
namespace {

TConclusion<TOthersData> ReadOthers(
    const TStringBuf data, const std::vector<std::shared_ptr<const TString>>& paths, const TChunkConstructionData& externalInfo) {
    if (data.size() > std::numeric_limits<ui32>::max()) {
        return TConclusionStatus::Fail("SubColumns V2 others payload exceeds maximum size");
    }
    auto header = TOthersPayloadHeader::ReadHeader(data, data.size(), externalInfo.GetRecordsCount(), paths.size());
    if (header.IsFail()) {
        return header;
    }
    const auto& proto = header->GetProto();
    const TPayloadRange ranges[] = { header->GetRecordIndicesRange(), header->GetKeysRange(), header->GetValuesRange() };
    arrow::ArrayVector arrays;
    for (ui32 i = 0; i < std::size(ranges); ++i) {
        auto schema = arrow::schema({ arrow::field("val", TOthersData::GetSchema()->field(i)->type()) });
        auto batch = externalInfo.GetDefaultSerializer()->Deserialize(TString(data.data() + ranges[i].Offset, ranges[i].Size), schema);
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

}

TConclusion<std::shared_ptr<IChunkedArray>> Deserialize(
    const TString& data, const TChunkConstructionData& externalInfo, const TSubColumnsAccessorData& metadata, const TSettings& settings) {
    const auto& proto = metadata.GetProto();
    if (proto.GetFormatVersion() != 1) {
        return TConclusionStatus::Fail("Unsupported SubColumns V2 metadata format version");
    }
    if (!metadata.GetPathNames()) {
        return TConclusionStatus::Fail("SubColumns V2 path names must be loaded before deserialization");
    }
    const auto& paths = *metadata.GetPathNames();
    std::set<TStringBuf> names;
    std::set<ui64> ids;
    auto addPath = [&](const ui64 id, const TString& name) {
        return proto.GetDictionaryId() && id && ids.emplace(id).second && names.emplace(name).second;
    };
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        if (!addPath(proto.GetKeySubColumns(i).GetGlobalPathId(), *paths.KeyPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 key paths have missing IDs or duplicate entries");
        }
    }
    for (ui32 i = 0; i < paths.OtherPaths.size(); ++i) {
        if (!addPath(proto.GetOtherSubColumns(i).GetGlobalPathId(), *paths.OtherPaths[i])) {
            return TConclusionStatus::Fail("SubColumns V2 others paths have missing IDs or duplicate entries");
        }
    }

    struct TKeyColumn {
        TSubColumnPayloadHeader Header;
        std::shared_ptr<IChunkedArray> Array;
    };

    std::map<TStringBuf, TKeyColumn> keys;
    size_t offset = 0;
    for (ui32 i = 0; i < paths.KeyPaths.size(); ++i) {
        const ui32 size = proto.GetKeySubColumns(i).GetSize();
        if (size > data.size() - offset) {
            return TConclusionStatus::Fail("SubColumns V2 key payload exceeds chunk size");
        }
        const TStringBuf payload(data.data() + offset, size);
        auto header = TSubColumnPayloadHeader::ReadHeader(payload, size, externalInfo.GetRecordsCount());
        if (header.IsFail()) {
            return header;
        }
        const auto& body = header->GetBodyRange();
        const TChunkConstructionData context(externalInfo.GetRecordsCount(), nullptr,
            GetArrowTypeForValueType(static_cast<EValueType>(header->GetProto().GetValueType())), externalInfo.GetDefaultSerializer(),
            std::nullopt, header->BuildAdditionalAccessorData());
        auto array = header->BuildAccessorConstructor().DeserializeFromString(TString(payload.data() + body.Offset, body.Size), context);
        if (array.IsFail()) {
            return array;
        }
        if ((*array)->GetRecordsCount() != externalInfo.GetRecordsCount() ||
            (*array)->GetNullsCount() != externalInfo.GetRecordsCount() - header->GetProto().GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns V2 key values do not match records count");
        }
        if (header->GetProto().GetRecordsCount()) {
            keys.emplace(*paths.KeyPaths[i], TKeyColumn{ header.DetachResult(), array.DetachResult() });
        }
        offset += size;
    }
    TOthersData others = TOthersData::BuildEmpty();
    if (!paths.OtherPaths.empty()) {
        auto result = ReadOthers(TStringBuf(data.data() + offset, data.size() - offset), paths.OtherPaths, externalInfo);
        if (result.IsFail()) {
            return result;
        }
        others = result.DetachResult();
    } else if (offset != data.size()) {
        return TConclusionStatus::Fail("SubColumns V2 chunk has trailing bytes without others paths");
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
