#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

#include "decode.h"
#include "format.h"

#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/save_load/loader.h>
#include <ydb/core/formats/arrow/serializer/native.h>
#include <ydb/core/tx/columnshard/engines/portions/column_record.h>
#include <ydb/core/tx/columnshard/engines/portions/index_chunk.h>
#include <ydb/core/tx/columnshard/engines/scheme/defaults/common/scalar.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/io/file.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/io/memory.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/reader.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/writer.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <util/folder/path.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NKikimr::NOlap::NPortionDump {

namespace {

struct TSchemaColumn {
    ui32 Id = 0;
    TString Name;
    bool Special = false;
    std::shared_ptr<arrow::Field> Field;
    std::shared_ptr<NArrow::NAccessor::TColumnLoader> Loader;
};

struct TLoadedSchema {
    ui64 IndexVersion = 0;
    THashMap<ui32, TSchemaColumn> Columns;
    THashMap<ui32, std::pair<TString, TString>> IndexNames;
    std::vector<ui32> ColumnOrder;
    TString Error;
};

TString HexPreview(const TString& data, const size_t limit) {
    static const char digits[] = "0123456789abcdef";
    const size_t n = std::min(limit, data.size());
    TString out;
    out.reserve(n * 2);
    for (size_t i = 0; i < n; ++i) {
        const unsigned char byte = static_cast<unsigned char>(data[i]);
        out.push_back(digits[byte >> 4]);
        out.push_back(digits[byte & 0x0f]);
    }
    if (data.size() > n) {
        out.append("...");
    }
    return out;
}

std::shared_ptr<arrow::Schema> ReadArrowSchema(const TString& bytes, TString& error) {
    auto buffer = arrow::Buffer::FromString(std::string(bytes.data(), bytes.size()));
    arrow::io::BufferReader input(buffer);
    arrow::ipc::DictionaryMemo memo;
    auto schema = arrow::ipc::ReadSchema(&input, &memo);
    if (!schema.ok()) {
        error = schema.status().ToString();
        return nullptr;
    }
    return schema.ValueOrDie();
}

TConclusion<TString> DecodeBase64(const TString& value) {
    try {
        return Base64Decode(value);
    } catch (...) {
        return TConclusionStatus::Fail("invalid base64 in portion schema");
    }
}

TLoadedSchema LoadSchema(const TString& jsonText) {
    TLoadedSchema loaded;
    NJson::TJsonValue json;
    if (!NJson::ReadJsonTree(jsonText, &json) || !json.IsMap()) {
        loaded.Error = "portion schema json is not an object";
        return loaded;
    }
    loaded.IndexVersion = json["indexVersion"].GetUIntegerRobust();
    TString schemaError;
    const auto arrowBytes = DecodeBase64(json["arrowSchema"].GetStringRobust());
    if (!arrowBytes) {
        loaded.Error = arrowBytes.GetErrorMessage();
        return loaded;
    }
    auto arrowSchema = ReadArrowSchema(*arrowBytes, schemaError);
    if (!arrowSchema) {
        loaded.Error = "cannot read arrow schema: " + schemaError;
        return loaded;
    }
    if (!json["columns"].IsArray()) {
        loaded.Error = "portion schema has no columns";
        return loaded;
    }
    const auto& columns = json["columns"].GetArray();
    if (static_cast<int>(columns.size()) != arrowSchema->num_fields()) {
        loaded.Error = "arrow schema field count does not match schema columns";
        return loaded;
    }
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto& column = columns[i];
        TSchemaColumn parsed;
        parsed.Id = column["id"].GetUIntegerRobust();
        parsed.Name = column["name"].GetStringRobust();
        parsed.Special = column["special"].GetBooleanRobust();
        parsed.Field = arrowSchema->field(static_cast<int>(i));
        if (parsed.Field->name() != parsed.Name) {
            loaded.Error = TStringBuilder() << "schema field name mismatch for column " << parsed.Id;
            return loaded;
        }

        NArrow::NSerialization::TSerializerContainer serializer(NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer());
        const auto serializerBytes = DecodeBase64(column["serializer"].GetStringRobust());
        if (!serializerBytes) {
            loaded.Error = serializerBytes.GetErrorMessage();
            return loaded;
        }
        if (*serializerBytes) {
            NKikimrSchemeOp::TOlapColumn::TSerializer proto;
            if (!proto.ParseFromArray(serializerBytes->data(), serializerBytes->size()) || !serializer.DeserializeFromProto(proto)) {
                loaded.Error = TStringBuilder() << "cannot restore serializer of column " << parsed.Name;
                return loaded;
            }
        }

        NArrow::NAccessor::TConstructorContainer accessor = NArrow::NAccessor::TConstructorContainer::GetDefaultConstructor();
        const auto accessorBytes = DecodeBase64(column["accessor"].GetStringRobust());
        if (!accessorBytes) {
            loaded.Error = accessorBytes.GetErrorMessage();
            return loaded;
        }
        if (*accessorBytes) {
            NKikimrArrowAccessorProto::TConstructor proto;
            if (!proto.ParseFromArray(accessorBytes->data(), accessorBytes->size())) {
                loaded.Error = TStringBuilder() << "cannot parse accessor proto of column " << parsed.Name;
                return loaded;
            }
            if (proto.GetClassName() && proto.GetClassName() != "__UNDEFINED") {
                if (!accessor.DeserializeFromProto(proto)) {
                    loaded.Error = TStringBuilder() << "cannot restore accessor of column " << parsed.Name << " class " << proto.GetClassName();
                    return loaded;
                }
            }
        }

        TColumnDefaultScalarValue defaultValue;
        const auto defaultBytes = DecodeBase64(column["default"].GetStringRobust());
        if (!defaultBytes) {
            loaded.Error = defaultBytes.GetErrorMessage();
            return loaded;
        }
        if (*defaultBytes) {
            NKikimrColumnShardColumnDefaults::TColumnDefault proto;
            if (!proto.ParseFromArray(defaultBytes->data(), defaultBytes->size())) {
                loaded.Error = TStringBuilder() << "cannot parse default of column " << parsed.Name;
                return loaded;
            }
            auto parsedDefault = defaultValue.DeserializeFromProto(proto);
            if (!parsedDefault) {
                loaded.Error = TStringBuilder() << "cannot restore default of column " << parsed.Name << ": " << parsedDefault.GetErrorMessage();
                return loaded;
            }
        }

        parsed.Loader =
            std::make_shared<NArrow::NAccessor::TColumnLoader>(serializer, accessor, parsed.Field, defaultValue.GetValue(), parsed.Id);
        loaded.ColumnOrder.push_back(parsed.Id);
        loaded.Columns.emplace(parsed.Id, std::move(parsed));
    }

    if (json.Has("indexes") && json["indexes"].IsArray()) {
        for (const auto& item : json["indexes"].GetArray()) {
            loaded.IndexNames.emplace(
                item["id"].GetUIntegerRobust(), std::make_pair(item["name"].GetStringRobust(), item["class"].GetStringRobust()));
        }
    }
    return loaded;
}

TString RangeKey(const ui32 blobIdx, const ui32 offset, const ui32 size) {
    return TStringBuilder() << blobIdx << ":" << offset << ":" << size;
}

std::shared_ptr<arrow::Array> CombineChunks(const std::vector<std::shared_ptr<arrow::Array>>& parts, TString& error) {
    if (parts.empty()) {
        error = "column has no decoded chunks";
        return nullptr;
    }
    if (parts.size() == 1) {
        return parts.front();
    }
    auto combined = arrow::Concatenate(parts);
    if (!combined.ok()) {
        error = combined.status().ToString();
        return nullptr;
    }
    return combined.ValueOrDie();
}

std::shared_ptr<arrow::Array> Materialize(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& accessor, TString& error) {
    auto chunked = accessor->GetChunkedArray();
    std::vector<std::shared_ptr<arrow::Array>> parts;
    parts.reserve(chunked->num_chunks());
    for (int i = 0; i < chunked->num_chunks(); ++i) {
        parts.push_back(chunked->chunk(i));
    }
    return CombineChunks(parts, error);
}

NJson::TJsonValue ScalarToJson(const arrow::Scalar& scalar) {
    if (!scalar.is_valid) {
        return NJson::TJsonValue(NJson::JSON_NULL);
    }
    switch (scalar.type->id()) {
        case arrow::Type::BOOL:
            return NJson::TJsonValue(static_cast<const arrow::BooleanScalar&>(scalar).value);
        case arrow::Type::UINT8:
            return NJson::TJsonValue(static_cast<unsigned long long>(static_cast<const arrow::UInt8Scalar&>(scalar).value));
        case arrow::Type::UINT16:
            return NJson::TJsonValue(static_cast<unsigned long long>(static_cast<const arrow::UInt16Scalar&>(scalar).value));
        case arrow::Type::UINT32:
            return NJson::TJsonValue(static_cast<unsigned long long>(static_cast<const arrow::UInt32Scalar&>(scalar).value));
        case arrow::Type::UINT64:
            return NJson::TJsonValue(static_cast<unsigned long long>(static_cast<const arrow::UInt64Scalar&>(scalar).value));
        case arrow::Type::INT8:
            return NJson::TJsonValue(static_cast<long long>(static_cast<const arrow::Int8Scalar&>(scalar).value));
        case arrow::Type::INT16:
            return NJson::TJsonValue(static_cast<long long>(static_cast<const arrow::Int16Scalar&>(scalar).value));
        case arrow::Type::INT32:
            return NJson::TJsonValue(static_cast<long long>(static_cast<const arrow::Int32Scalar&>(scalar).value));
        case arrow::Type::INT64:
            return NJson::TJsonValue(static_cast<long long>(static_cast<const arrow::Int64Scalar&>(scalar).value));
        case arrow::Type::FLOAT:
            return NJson::TJsonValue(static_cast<double>(static_cast<const arrow::FloatScalar&>(scalar).value));
        case arrow::Type::DOUBLE:
            return NJson::TJsonValue(static_cast<const arrow::DoubleScalar&>(scalar).value);
        case arrow::Type::STRING: {
            const auto& buffer = static_cast<const arrow::StringScalar&>(scalar).value;
            return NJson::TJsonValue(TString(reinterpret_cast<const char*>(buffer->data()), buffer->size()));
        }
        case arrow::Type::BINARY: {
            const auto& buffer = static_cast<const arrow::BinaryScalar&>(scalar).value;
            return NJson::TJsonValue(Base64Encode(TString(reinterpret_cast<const char*>(buffer->data()), buffer->size())));
        }
        default:
            return NJson::TJsonValue(scalar.ToString());
    }
}

TString ScalarToText(const std::shared_ptr<arrow::Scalar>& scalar) {
    if (!scalar || !scalar->is_valid) {
        return "null";
    }
    if (scalar->type->id() == arrow::Type::STRING || scalar->type->id() == arrow::Type::BINARY) {
        return TStringBuilder() << '"' << scalar->ToString() << '"';
    }
    return scalar->ToString();
}

void AppendValues(IOutputStream& out, const std::shared_ptr<arrow::Array>& array, const ui32 rowLimit) {
    const ui32 rows = array ? array->length() : 0;
    const ui32 shown = rowLimit == 0 ? rows : std::min(rows, rowLimit);
    for (ui32 i = 0; i < shown; ++i) {
        if (i) {
            out << ", ";
        }
        if (array->IsNull(i)) {
            out << "null";
            continue;
        }
        auto scalar = array->GetScalar(i);
        if (!scalar.ok()) {
            out << "<" << scalar.status().ToString() << ">";
            continue;
        }
        out << ScalarToText(scalar.ValueOrDie());
    }
    if (shown < rows) {
        out << ", ... (" << (rows - shown) << " more)";
    }
}

TString CsvEscape(const TStringBuf value) {
    bool quote = false;
    for (char c : value) {
        if (c == ',' || c == '"' || c == '\n' || c == '\r') {
            quote = true;
            break;
        }
    }
    if (!quote) {
        return TString(value);
    }
    TString out;
    out.push_back('"');
    for (char c : value) {
        if (c == '"') {
            out.append("\"\"");
        } else {
            out.push_back(c);
        }
    }
    out.push_back('"');
    return out;
}

TDecodedPortion DecodeOne(const TDumpPortion& dump) {
    TDecodedPortion result;
    result.PortionId = dump.Proto.GetPortionId();
    result.PathId = dump.Proto.GetPathId();
    result.SchemaVersion = dump.Proto.GetSchemaVersion();
    result.RecordsCount = dump.Proto.GetMeta().GetRecordsCount();
    result.CompactionLevel = dump.Proto.GetMeta().GetCompactionLevel();
    result.Removed = dump.Proto.HasRemoveSnapshot();
    result.RangeCount = dump.Ranges.size();
    for (const TDumpRange& range : dump.Ranges) {
        result.RawBytes += range.Data.size();
    }

    const TLoadedSchema schema = LoadSchema(dump.SchemaJson);
    result.IndexVersion = schema.IndexVersion;
    if (schema.Error) {
        result.Errors.push_back(schema.Error);
        return result;
    }

    {
        TStringBuilder text;
        bool first = true;
        for (const ui32 columnId : schema.ColumnOrder) {
            const TSchemaColumn& column = schema.Columns.at(columnId);
            if (!first) {
                text << ", ";
            }
            first = false;
            text << column.Name << ": " << column.Field->type()->ToString();
            if (column.Special) {
                text << " (special)";
            }
        }
        result.SchemaText = text;
    }

    THashMap<TString, TString> rangeData;
    for (const TDumpRange& range : dump.Ranges) {
        if (range.Data.size() != range.Size) {
            result.Errors.push_back(TStringBuilder() << "range blobIdx=" << range.BlobIdx << " declares size " << range.Size << " but stores "
                                                     << range.Data.size() << " bytes");
        }
        rangeData.emplace(RangeKey(range.BlobIdx, range.Offset, range.Size), range.Data);
    }

    struct TPiece {
        ui32 ChunkIdx = 0;
        ui32 Records = 0;
        TString Data;
        std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> Additional;
    };

    THashMap<ui32, std::vector<TPiece>> pieces;
    for (const auto& recordProto : dump.Proto.GetRecords()) {
        auto record = TColumnRecord::BuildFromProto(recordProto);
        if (!record) {
            result.Errors.push_back(record.GetErrorMessage());
            continue;
        }
        const TColumnRecord& columnRecord = *record;
        if (!columnRecord.GetBlobRange().IsValid()) {
            result.Errors.push_back(
                TStringBuilder() << "column " << columnRecord.GetColumnId() << " chunk " << columnRecord.GetChunkIdx() << " has no blob index");
            continue;
        }
        const TBlobRangeLink16& link = columnRecord.GetBlobRange();
        const auto it = rangeData.find(RangeKey(link.GetBlobIdxVerified(), link.GetOffset(), link.GetSize()));
        if (it == rangeData.end()) {
            result.Errors.push_back(
                TStringBuilder() << "missing raw bytes for column " << columnRecord.GetColumnId() << " chunk " << columnRecord.GetChunkIdx());
            continue;
        }
        TPiece piece;
        piece.ChunkIdx = columnRecord.GetChunkIdx();
        piece.Records = columnRecord.GetMeta().GetRecordsCount();
        piece.Data = it->second;
        piece.Additional = columnRecord.GetMeta().GetAdditionalAccessorData();
        pieces[columnRecord.GetColumnId()].push_back(std::move(piece));
    }

    std::vector<std::shared_ptr<arrow::Field>> batchFields;
    std::vector<std::shared_ptr<arrow::Array>> batchColumns;
    for (const ui32 columnId : schema.ColumnOrder) {
        const TSchemaColumn& column = schema.Columns.at(columnId);
        TDecodedColumn decoded;
        decoded.Id = column.Id;
        decoded.Name = column.Name;
        decoded.TypeName = column.Field->type()->ToString();
        decoded.Special = column.Special;

        auto it = pieces.find(columnId);
        if (it == pieces.end()) {
            decoded.DefaultFilled = true;
            try {
                auto accessor = column.Loader->BuildDefaultAccessor(result.RecordsCount);
                TString error;
                decoded.Array = Materialize(accessor, error);
                if (!decoded.Array) {
                    decoded.Error = error ? error : "default accessor produced no array";
                }
            } catch (...) {
                decoded.Error = CurrentExceptionMessage();
            }
        } else {
            auto& chunks = it->second;
            std::sort(chunks.begin(), chunks.end(), [](const TPiece& left, const TPiece& right) {
                return left.ChunkIdx < right.ChunkIdx;
            });
            std::vector<std::shared_ptr<arrow::Array>> arrays;
            ui64 records = 0;
            for (const TPiece& piece : chunks) {
                auto accessor = column.Loader->ApplyConclusion(piece.Data, piece.Records, std::nullopt, piece.Additional);
                if (!accessor) {
                    decoded.Error = TStringBuilder() << "chunk " << piece.ChunkIdx << ": " << accessor.GetErrorMessage();
                    break;
                }
                TString error;
                auto array = Materialize(accessor.DetachResult(), error);
                if (!array) {
                    decoded.Error = TStringBuilder() << "chunk " << piece.ChunkIdx << ": " << error;
                    break;
                }
                if (static_cast<ui32>(array->length()) != piece.Records) {
                    decoded.Error = TStringBuilder() << "chunk " << piece.ChunkIdx << " decoded " << array->length()
                                                     << " rows, portion metadata says " << piece.Records;
                    break;
                }
                records += array->length();
                arrays.push_back(std::move(array));
            }
            if (!decoded.Error) {
                TString error;
                decoded.Array = CombineChunks(arrays, error);
                if (!decoded.Array) {
                    decoded.Error = error;
                } else if (result.RecordsCount && records != result.RecordsCount) {
                    decoded.Error = TStringBuilder() << "decoded " << records << " rows, portion has " << result.RecordsCount;
                    decoded.Array.reset();
                }
            }
        }

        if (decoded.Error) {
            result.Errors.push_back(column.Name + ": " + decoded.Error);
        } else if (decoded.Array) {
            batchFields.push_back(column.Field);
            batchColumns.push_back(decoded.Array);
        }
        result.Columns.push_back(std::move(decoded));
    }

    if (!batchFields.empty()) {
        auto batchSchema = std::make_shared<arrow::Schema>(batchFields);
        result.Batch = arrow::RecordBatch::Make(batchSchema, batchColumns.front()->length(), batchColumns);
    }

    for (const auto& indexProto : dump.Proto.GetIndexes()) {
        auto indexChunk = TIndexChunk::BuildFromProto(indexProto);
        TDecodedIndex decoded;
        if (!indexChunk) {
            decoded.Error = indexChunk.GetErrorMessage();
            result.Errors.push_back(decoded.Error);
            result.Indexes.push_back(std::move(decoded));
            continue;
        }
        decoded.Id = indexChunk->GetIndexId();
        decoded.ChunkIdx = indexChunk->GetChunkIdx();
        if (const auto* name = schema.IndexNames.FindPtr(decoded.Id)) {
            decoded.Name = name->first;
            decoded.ClassName = name->second;
        }
        if (indexChunk->HasBlobData()) {
            decoded.Inline = true;
            decoded.Data = indexChunk->GetBlobDataVerified();
        } else {
            const TBlobRangeLink16& link = indexChunk->GetBlobRangeVerified();
            const auto it = rangeData.find(RangeKey(link.GetBlobIdxVerified(), link.GetOffset(), link.GetSize()));
            if (it == rangeData.end()) {
                decoded.Error = "missing raw index bytes";
                result.Errors.push_back(TStringBuilder() << "index " << decoded.Id << ": " << decoded.Error);
            } else {
                decoded.Data = it->second;
            }
        }
        result.Indexes.push_back(std::move(decoded));
    }
    return result;
}

}   // namespace

TConclusion<std::vector<TDecodedPortion>> DecodePortions(const TString& bytes) {
    auto dump = ParseDump(bytes);
    if (!dump) {
        return TConclusionStatus::Fail(dump.GetErrorMessage());
    }
    std::vector<TDecodedPortion> result;
    result.reserve(dump->size());
    for (const TDumpPortion& portion : *dump) {
        result.push_back(DecodeOne(portion));
    }
    return result;
}

TString RenderSummary(const std::vector<TDecodedPortion>& portions, const ui32 rowLimit) {
    TStringStream out;
    out << portions.size() << " portion(s)\n";
    for (const TDecodedPortion& portion : portions) {
        out << "\nportionId=" << portion.PortionId << " pathId=" << portion.PathId << " schemaVersion=" << portion.SchemaVersion
            << " indexVersion=" << portion.IndexVersion << " rows=" << portion.RecordsCount << " compactionLevel=" << portion.CompactionLevel
            << " removed=" << (portion.Removed ? "yes" : "no") << " ranges=" << portion.RangeCount << " rawBlobBytes=" << portion.RawBytes
            << "\n";
        out << "schema: " << portion.SchemaText << "\n";
        if (!portion.Errors.empty()) {
            out << "errors:\n";
            for (const TString& error : portion.Errors) {
                out << "  " << error << "\n";
            }
        }
        TStringBuilder defaults;
        bool anyDefault = false;
        for (const TDecodedColumn& column : portion.Columns) {
            if (!column.DefaultFilled || column.Error) {
                continue;
            }
            if (anyDefault) {
                defaults << ", ";
            }
            anyDefault = true;
            defaults << column.Name;
        }
        if (anyDefault) {
            out << "default-filled (no blob chunks in this portion): " << defaults << "\n";
        }
        for (const TDecodedColumn& column : portion.Columns) {
            if (column.DefaultFilled && column.Special && !column.Error) {
                continue;
            }
            out << column.Name << " " << column.TypeName;
            if (column.DefaultFilled) {
                out << " [default]";
            }
            out << ": ";
            if (column.Error) {
                out << "ERROR " << column.Error;
            } else {
                AppendValues(out, column.Array, rowLimit);
            }
            out << "\n";
        }
        if (portion.Indexes.empty()) {
            out << "indexes: none\n";
        } else {
            out << "indexes:\n";
            for (const TDecodedIndex& index : portion.Indexes) {
                out << "  id=" << index.Id << " chunk=" << index.ChunkIdx;
                if (index.Name) {
                    out << " name=" << index.Name;
                }
                if (index.ClassName) {
                    out << " class=" << index.ClassName;
                }
                out << " bytes=" << index.Data.size() << (index.Inline ? " inline" : " blob") << " hex=" << HexPreview(index.Data, 24);
                if (index.Error) {
                    out << " ERROR " << index.Error;
                }
                out << "\n";
            }
        }
    }
    return out.Str();
}

TString RenderJson(const std::vector<TDecodedPortion>& portions, const ui32 rowLimit) {
    NJson::TJsonValue root(NJson::JSON_MAP);
    NJson::TJsonValue list(NJson::JSON_ARRAY);
    for (const TDecodedPortion& portion : portions) {
        NJson::TJsonValue item(NJson::JSON_MAP);
        item.InsertValue("portionId", portion.PortionId);
        item.InsertValue("pathId", portion.PathId);
        item.InsertValue("schemaVersion", portion.SchemaVersion);
        item.InsertValue("indexVersion", portion.IndexVersion);
        item.InsertValue("recordsCount", portion.RecordsCount);
        item.InsertValue("compactionLevel", portion.CompactionLevel);
        item.InsertValue("removed", portion.Removed);
        item.InsertValue("ranges", portion.RangeCount);
        item.InsertValue("rawBlobBytes", portion.RawBytes);
        item.InsertValue("schema", portion.SchemaText);
        NJson::TJsonValue errors(NJson::JSON_ARRAY);
        for (const TString& error : portion.Errors) {
            errors.AppendValue(error);
        }
        item.InsertValue("errors", std::move(errors));

        NJson::TJsonValue columns(NJson::JSON_MAP);
        for (const TDecodedColumn& column : portion.Columns) {
            NJson::TJsonValue columnJson(NJson::JSON_MAP);
            columnJson.InsertValue("id", column.Id);
            columnJson.InsertValue("type", column.TypeName);
            columnJson.InsertValue("special", column.Special);
            columnJson.InsertValue("defaultFilled", column.DefaultFilled);
            if (column.Error) {
                columnJson.InsertValue("error", column.Error);
            }
            NJson::TJsonValue values(NJson::JSON_ARRAY);
            if (column.Array) {
                const ui32 rows = column.Array->length();
                const ui32 shown = rowLimit == 0 ? rows : std::min(rows, rowLimit);
                for (ui32 i = 0; i < shown; ++i) {
                    if (column.Array->IsNull(i)) {
                        values.AppendValue(NJson::TJsonValue(NJson::JSON_NULL));
                        continue;
                    }
                    auto scalar = column.Array->GetScalar(i);
                    if (!scalar.ok()) {
                        values.AppendValue(scalar.status().ToString());
                        continue;
                    }
                    values.AppendValue(ScalarToJson(*scalar.ValueOrDie()));
                }
                if (shown < rows) {
                    columnJson.InsertValue("truncatedRows", rows - shown);
                }
            }
            columnJson.InsertValue("values", std::move(values));
            columns.InsertValue(column.Name, std::move(columnJson));
        }
        item.InsertValue("columns", std::move(columns));

        NJson::TJsonValue indexes(NJson::JSON_ARRAY);
        for (const TDecodedIndex& index : portion.Indexes) {
            NJson::TJsonValue indexJson(NJson::JSON_MAP);
            indexJson.InsertValue("id", index.Id);
            indexJson.InsertValue("chunkIdx", index.ChunkIdx);
            indexJson.InsertValue("name", index.Name);
            indexJson.InsertValue("class", index.ClassName);
            indexJson.InsertValue("inline", index.Inline);
            indexJson.InsertValue("bytes", index.Data.size());
            indexJson.InsertValue("hexPreview", HexPreview(index.Data, 64));
            if (index.Error) {
                indexJson.InsertValue("error", index.Error);
            }
            indexes.AppendValue(std::move(indexJson));
        }
        item.InsertValue("indexes", std::move(indexes));
        list.AppendValue(std::move(item));
    }
    root.InsertValue("portions", std::move(list));
    TStringStream out;
    NJson::WriteJson(&out, &root, true);
    return out.Str();
}

TConclusion<std::vector<TString>> WriteArrowFiles(const std::vector<TDecodedPortion>& portions, const TString& directory) {
    TFsPath dir(directory);
    dir.MkDirs();
    std::vector<TString> files;
    for (const TDecodedPortion& portion : portions) {
        if (!portion.Batch) {
            return TConclusionStatus::Fail(TStringBuilder() << "portion " << portion.PortionId << " has no decoded batch");
        }
        const TString path = (dir / (TStringBuilder() << "portion_" << portion.PortionId << ".arrow")).GetPath();
        auto output = arrow::io::FileOutputStream::Open(std::string(path.data(), path.size()));
        if (!output.ok()) {
            return TConclusionStatus::Fail(output.status().ToString());
        }
        auto file = output.ValueOrDie();
        auto writer = arrow::ipc::MakeStreamWriter(file.get(), portion.Batch->schema());
        if (!writer.ok()) {
            return TConclusionStatus::Fail(writer.status().ToString());
        }
        auto written = writer.ValueOrDie()->WriteRecordBatch(*portion.Batch);
        if (!written.ok()) {
            return TConclusionStatus::Fail(written.ToString());
        }
        auto closed = writer.ValueOrDie()->Close();
        if (!closed.ok()) {
            return TConclusionStatus::Fail(closed.ToString());
        }
        files.push_back(path);
    }
    return files;
}

TConclusion<std::vector<TString>> WriteCsvFiles(const std::vector<TDecodedPortion>& portions, const TString& directory) {
    TFsPath dir(directory);
    dir.MkDirs();
    std::vector<TString> files;
    for (const TDecodedPortion& portion : portions) {
        if (!portion.Batch) {
            return TConclusionStatus::Fail(TStringBuilder() << "portion " << portion.PortionId << " has no decoded batch");
        }
        const TString path = (dir / (TStringBuilder() << "portion_" << portion.PortionId << ".csv")).GetPath();
        TStringStream body;
        const auto& schema = portion.Batch->schema();
        for (int column = 0; column < schema->num_fields(); ++column) {
            if (column) {
                body << ",";
            }
            body << CsvEscape(schema->field(column)->name());
        }
        body << "\n";
        for (int row = 0; row < portion.Batch->num_rows(); ++row) {
            for (int column = 0; column < portion.Batch->num_columns(); ++column) {
                if (column) {
                    body << ",";
                }
                const auto& array = portion.Batch->column(column);
                if (array->IsNull(row)) {
                    continue;
                }
                auto scalar = array->GetScalar(row);
                if (!scalar.ok()) {
                    return TConclusionStatus::Fail(scalar.status().ToString());
                }
                body << CsvEscape(scalar.ValueOrDie()->ToString());
            }
            body << "\n";
        }
        TFileOutput output(path);
        output << body.Str();
        files.push_back(path);
    }
    return files;
}

}   // namespace NKikimr::NOlap::NPortionDump
