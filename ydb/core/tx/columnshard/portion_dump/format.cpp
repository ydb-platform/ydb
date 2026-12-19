#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

#include "format.h"

#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/tx/columnshard/engines/scheme/abstract/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/defaults/common/scalar.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NOlap::NPortionDump {

namespace {

void AppendUi32(TString& out, const ui32 value) {
    char bytes[4];
    bytes[0] = static_cast<char>(value & 0xff);
    bytes[1] = static_cast<char>((value >> 8) & 0xff);
    bytes[2] = static_cast<char>((value >> 16) & 0xff);
    bytes[3] = static_cast<char>((value >> 24) & 0xff);
    out.append(bytes, 4);
}

class TReader {
private:
    TStringBuf In;
    TString Error;

public:
    explicit TReader(const TString& bytes)
        : In(bytes)
    {
    }

    bool Ok() const {
        return !Error;
    }

    const TString& GetError() const {
        return Error;
    }

    bool Finished() const {
        return In.empty();
    }

    ui32 Ui32() {
        if (!Ok()) {
            return 0;
        }
        if (In.size() < 4) {
            Error = "truncated portion dump";
            return 0;
        }
        const auto* b = reinterpret_cast<const unsigned char*>(In.data());
        const ui32 value =
            static_cast<ui32>(b[0]) | (static_cast<ui32>(b[1]) << 8) | (static_cast<ui32>(b[2]) << 16) | (static_cast<ui32>(b[3]) << 24);
        In.Skip(4);
        return value;
    }

    TString Bytes(const ui32 size) {
        if (!Ok()) {
            return {};
        }
        if (In.size() < size) {
            Error = "truncated portion dump";
            return {};
        }
        TString result(In.data(), size);
        In.Skip(size);
        return result;
    }
};

TString RangeKey(const ui32 blobIdx, const ui32 offset, const ui32 size) {
    return TStringBuilder() << blobIdx << ":" << offset << ":" << size;
}

TConclusionStatus AddLink(const TBlobRangeLink16& link, const std::vector<TUnifiedBlobId>& blobIds, const THashMap<TBlobRange, TString>& blobs,
    std::vector<TDumpRange>& ranges, THashSet<TString>& seen) {
    if (!link.IsValid()) {
        return TConclusionStatus::Fail("column chunk has no blob index");
    }
    if (link.GetBlobIdxVerified() >= blobIds.size()) {
        return TConclusionStatus::Fail("blob index is outside the portion blob list");
    }
    const TBlobRange range = link.RestoreRange(blobIds[link.GetBlobIdxVerified()]);
    const auto it = blobs.find(range);
    if (it == blobs.end()) {
        return TConclusionStatus::Fail(TStringBuilder() << "blob range was not read: " << range.ToString());
    }
    if (it->second.size() != link.GetSize()) {
        return TConclusionStatus::Fail(
            TStringBuilder() << "blob read size " << it->second.size() << " does not match link size " << link.GetSize());
    }
    if (!seen.insert(RangeKey(link.GetBlobIdxVerified(), link.GetOffset(), link.GetSize())).second) {
        return TConclusionStatus::Success();
    }
    TDumpRange dumpRange;
    dumpRange.BlobIdx = link.GetBlobIdxVerified();
    dumpRange.Offset = link.GetOffset();
    dumpRange.Size = link.GetSize();
    dumpRange.Data = it->second;
    ranges.push_back(std::move(dumpRange));
    return TConclusionStatus::Success();
}

}   // namespace

TString BuildSchemaJson(const TIndexInfo& index) {
    NJson::TJsonValue root(NJson::JSON_MAP);
    root.InsertValue("indexVersion", index.GetVersion());

    NJson::TJsonValue columns(NJson::JSON_ARRAY);
    std::vector<std::shared_ptr<arrow::Field>> fields;
    for (const ui32 columnId : index.GetColumnIds(true)) {
        const auto& loader = index.GetColumnLoaderOptional(columnId);
        if (!loader) {
            continue;
        }
        const TColumnFeatures& features = index.GetColumnFeaturesVerified(columnId);
        fields.push_back(loader->GetField());

        NJson::TJsonValue column(NJson::JSON_MAP);
        column.InsertValue("id", columnId);
        column.InsertValue("name", loader->GetField()->name());
        column.InsertValue("special", IIndexInfo::IsSpecialColumn(columnId));
        column.InsertValue("serializer", Base64Encode(features.GetSerializer().SerializeToProto().SerializeAsString()));
        column.InsertValue("accessor", Base64Encode(features.GetDataAccessorConstructor().SerializeToProto().SerializeAsString()));
        column.InsertValue("default", Base64Encode(features.GetDefaultValue().SerializeToProto().SerializeAsString()));
        columns.AppendValue(std::move(column));
    }
    root.InsertValue("arrowSchema", Base64Encode(NArrow::SerializeSchema(*std::make_shared<arrow::Schema>(fields))));
    root.InsertValue("columns", std::move(columns));

    NJson::TJsonValue indexes(NJson::JSON_ARRAY);
    for (const auto& [indexId, meta] : index.GetIndexes()) {
        if (!meta.GetObjectPtr()) {
            continue;
        }
        NJson::TJsonValue item(NJson::JSON_MAP);
        item.InsertValue("id", indexId);
        item.InsertValue("name", meta->GetIndexName());
        item.InsertValue("class", meta->GetClassName());
        indexes.AppendValue(std::move(item));
    }
    root.InsertValue("indexes", std::move(indexes));

    TStringStream out;
    NJson::WriteJson(&out, &root, false);
    return out.Str();
}

TConclusion<TDumpPortion> BuildDumpPortion(
    const TPortionDataAccessor& accessor, const TIndexInfo& index, const THashMap<TBlobRange, TString>& blobs) {
    TDumpPortion portion;
    accessor.SerializeToProto(portion.Proto);
    portion.Proto.ClearBlobIds();
    for (const TUnifiedBlobId& blobId : accessor.GetBlobIds()) {
        *portion.Proto.AddBlobIds() = blobId.SerializeToProto();
    }
    portion.SchemaJson = BuildSchemaJson(index);

    const std::vector<TUnifiedBlobId> blobIds = accessor.GetBlobIds();
    THashSet<TString> seen;
    for (const TColumnRecord& record : accessor.GetRecordsVerified()) {
        auto added = AddLink(record.GetBlobRange(), blobIds, blobs, portion.Ranges, seen);
        if (!added) {
            return added;
        }
    }
    for (const TIndexChunk& indexChunk : accessor.GetIndexesVerified()) {
        if (!indexChunk.HasBlobRange()) {
            continue;
        }
        auto added = AddLink(indexChunk.GetBlobRangeVerified(), blobIds, blobs, portion.Ranges, seen);
        if (!added) {
            return added;
        }
    }
    return portion;
}

TString SerializeDump(const std::vector<TDumpPortion>& portions) {
    TString out;
    out.append(Magic, 8);
    AppendUi32(out, FormatVersion);
    AppendUi32(out, portions.size());
    for (const TDumpPortion& portion : portions) {
        const TString proto = portion.Proto.SerializeAsString();
        AppendUi32(out, proto.size());
        out.append(proto);
        AppendUi32(out, portion.SchemaJson.size());
        out.append(portion.SchemaJson);
        AppendUi32(out, portion.Ranges.size());
        for (const TDumpRange& range : portion.Ranges) {
            AppendUi32(out, range.BlobIdx);
            AppendUi32(out, range.Offset);
            AppendUi32(out, range.Size);
            AppendUi32(out, range.Data.size());
            out.append(range.Data);
        }
    }
    return out;
}

TConclusion<std::vector<TDumpPortion>> ParseDump(const TString& bytes) {
    TReader reader(bytes);
    const TString magic = reader.Bytes(8);
    if (!reader.Ok()) {
        return TConclusionStatus::Fail(reader.GetError());
    }
    if (magic != TStringBuf(Magic, 8)) {
        return TConclusionStatus::Fail("not a portion dump (magic YDBPRT01 is missing)");
    }
    const ui32 version = reader.Ui32();
    if (!reader.Ok()) {
        return TConclusionStatus::Fail(reader.GetError());
    }
    if (version != FormatVersion) {
        return TConclusionStatus::Fail(TStringBuilder() << "unsupported portion dump version " << version);
    }
    const ui32 portionCount = reader.Ui32();
    if (!reader.Ok()) {
        return TConclusionStatus::Fail(reader.GetError());
    }

    std::vector<TDumpPortion> portions;
    portions.reserve(portionCount);
    for (ui32 i = 0; i < portionCount; ++i) {
        TDumpPortion portion;
        const TString protoBytes = reader.Bytes(reader.Ui32());
        if (!reader.Ok()) {
            return TConclusionStatus::Fail(reader.GetError());
        }
        if (!portion.Proto.ParseFromArray(protoBytes.data(), protoBytes.size())) {
            return TConclusionStatus::Fail(TStringBuilder() << "cannot parse portion proto, index " << i);
        }
        portion.SchemaJson = reader.Bytes(reader.Ui32());
        if (!reader.Ok()) {
            return TConclusionStatus::Fail(reader.GetError());
        }
        const ui32 rangeCount = reader.Ui32();
        if (!reader.Ok()) {
            return TConclusionStatus::Fail(reader.GetError());
        }
        portion.Ranges.reserve(rangeCount);
        for (ui32 rangeIdx = 0; rangeIdx < rangeCount; ++rangeIdx) {
            TDumpRange range;
            range.BlobIdx = reader.Ui32();
            range.Offset = reader.Ui32();
            range.Size = reader.Ui32();
            const ui32 dataSize = reader.Ui32();
            range.Data = reader.Bytes(dataSize);
            if (!reader.Ok()) {
                return TConclusionStatus::Fail(reader.GetError());
            }
            portion.Ranges.push_back(std::move(range));
        }
        portions.push_back(std::move(portion));
    }
    if (!reader.Finished()) {
        return TConclusionStatus::Fail("trailing bytes after the portion dump");
    }
    return portions;
}

}   // namespace NKikimr::NOlap::NPortionDump
