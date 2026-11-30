#include "create_table_formatter.h"
#include "formatters_common.h"

#include <ydb/core/base/path.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/formats/arrow/accessor/common/const.h>
#include <ydb/core/formats/arrow/serializer/parsing.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_defaults.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/helper/index_parameters.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/minikql/mkql_type_ops.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/protobuf/json/proto2json.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type_fwd.h>

#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/subst.h>

#include <algorithm>
#include <limits>

namespace NKikimr {
namespace NSysView {

using namespace NKikimrSchemeOp;
using namespace Ydb::Table;
using namespace NYdb;
namespace NIndexParameters = NKikimr::NOlap::NIndexes::NIndexParameters;

namespace {
    const ui64 defaultSizeToSplit = 2ul << 30; // 2048 Mb

    TString QuoteRawString(TStringBuf value) {
        TString escaped(value);
        SubstGlobal(escaped, "@@", "@@@@");
        return TStringBuilder() << "@@" << escaped << "@@";
    }

    void FormatStringLiteral(TStringBuf value, TStringStream& stream) {
        constexpr TStringBuf escapeChars = "'\\";
        if (value.find_first_of(escapeChars) == TStringBuf::npos) {
            stream << "'" << value << "'";
            return;
        }

        // A quoted span between two raw literals can add this much SQL syntax.
        constexpr size_t splitOverhead = TStringBuf("() || '' || @@@@").size();
        TVector<TString> parts;
        size_t rawStart = 0;
        for (size_t start = 0; start < value.size();) {
            const size_t end = std::min(value.find_first_of(escapeChars, start), value.size());
            const TStringBuf plain = value.SubStr(start, end - start);
            size_t extraBytes = 0;
            for (size_t pair = plain.find("@@"); pair != TStringBuf::npos && extraBytes <= splitOverhead;
                    pair = plain.find("@@", pair + 2)) {
                extraBytes += 2;
            }
            if (extraBytes > splitOverhead) {
                if (rawStart < start) {
                    parts.push_back(QuoteRawString(value.SubStr(rawStart, start - rawStart)));
                }
                parts.emplace_back(TStringBuilder() << "'" << plain << "'");
                rawStart = end;
            }
            start = value.find_first_not_of(escapeChars, end);
        }
        if (parts.empty()) {
            stream << QuoteRawString(value);
        } else {
            if (rawStart < value.size()) {
                parts.push_back(QuoteRawString(value.SubStr(rawStart)));
            }
            stream << "(" << JoinSeq(" || ", parts) << ")";
        }
    }

    ui32 ShardsToCreate(const NKikimrSchemeOp::TTableDescription& descr) {
        if (descr.HasUniformPartitionsCount()) {
            return descr.GetUniformPartitionsCount();
        }
        return descr.SplitBoundarySize() + 1;
    }

    bool IsGlobalIndex(const TableIndex& index) {
        switch (index.type_case()) {
            case TableIndex::kGlobalIndex:
            case TableIndex::kGlobalAsyncIndex:
            case TableIndex::kGlobalUniqueIndex:
            case TableIndex::kGlobalVectorKmeansTreeIndex:
            case TableIndex::kGlobalHnswIndex:
            case TableIndex::kGlobalFulltextPlainIndex:
            case TableIndex::kGlobalFulltextRelevanceIndex:
            case TableIndex::kGlobalJsonIndex:
                return true;
            case TableIndex::kLocalBloomFilterIndex:
            case TableIndex::kLocalBloomNgramFilterIndex:
            case TableIndex::kLocalMinMaxIndex:
            case TableIndex::TYPE_NOT_SET:
                return false;
        }
        Y_UNREACHABLE();
    }
}

void TCreateTableFormatter::FormatValue(NYdb::TValueParser& parser, bool isPartition, TString del) {
    TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);
    switch (parser.GetKind()) {
        case NYdb::TTypeParser::ETypeKind::Primitive: {
            Stream << del;
            FormatPrimitive(parser, isPartition);
            return;
        }
        case NYdb::TTypeParser::ETypeKind::Optional: {
            parser.OpenOptional();
            if (parser.IsNull()) {
                if (!isPartition) {
                    Stream << del << "NULL";
                }
            } else {
                FormatValue(parser, isPartition, del);
            }
            parser.CloseOptional();
            return;
        }
        case NYdb::TTypeParser::ETypeKind::Tuple: {
            parser.OpenTuple();
            bool first = true;
            Stream << "(";
            while (parser.TryNextElement()) {
                if (!first) {
                    FormatValue(parser, isPartition, ", ");
                } else {
                    FormatValue(parser, isPartition);
                }
                first = false;
            }
            Stream << ")";
            parser.CloseTuple();
            return;
        }
        case TTypeParser::ETypeKind::Decimal: {
            auto decimal = parser.GetDecimal();
            auto precision = decimal.DecimalType_.Precision;
            auto scale = decimal.DecimalType_.Scale;
            Stream << "CAST(";
            EscapeString(decimal.ToString(), Stream);
            Stream << " AS Decimal(" << ui32(precision) << "," << ui32(scale) << ")";
            Stream << ")";
            return;
        }
        default:
            ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Unsupported value type for SHOW CREATE TABLE");
    }
}
void TCreateTableFormatter::FormatPrimitive(NYdb::TValueParser& parser, bool isPartition) {
    switch (parser.GetPrimitiveType()) {
        case NYdb::EPrimitiveType::Bool: {
            if (parser.GetBool()) {
                Stream << "true";
            } else {
                Stream << "false";
            }
            break;
        }
        case NYdb::EPrimitiveType::Int8: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int8, NUdf::TUnboxedValuePod(parser.GetInt8()));
            Y_ENSURE(str.HasValue(), "Failed to convert Int8 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Uint8: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint8, NUdf::TUnboxedValuePod(parser.GetUint8()));
            Y_ENSURE(str.HasValue(), "Failed to convert Uint8 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Int16: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int16, NUdf::TUnboxedValuePod(parser.GetInt16()));
            Y_ENSURE(str.HasValue(), "Failed to convert Int16 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Uint16: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint16, NUdf::TUnboxedValuePod(parser.GetUint16()));
            Y_ENSURE(str.HasValue(), "Failed to convert Uint16 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Int32: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int32, NUdf::TUnboxedValuePod(parser.GetInt32()));
            Y_ENSURE(str.HasValue(), "Failed to convert Int32 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Uint32: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint32, NUdf::TUnboxedValuePod(parser.GetUint32()));
            Y_ENSURE(str.HasValue(), "Failed to convert Uint32 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Int64: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int64, NUdf::TUnboxedValuePod(static_cast<i64>(parser.GetInt64())));
            Y_ENSURE(str.HasValue(), "Failed to convert Int64 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Uint64: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint64, NUdf::TUnboxedValuePod(static_cast<ui64>(parser.GetUint64())));
            Y_ENSURE(str.HasValue(), "Failed to convert Uint64 value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Float: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Float, NUdf::TUnboxedValuePod(parser.GetFloat()));
            Y_ENSURE(str.HasValue(), "Failed to convert Float value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Double: {
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Double, NUdf::TUnboxedValuePod(parser.GetDouble()));
            Y_ENSURE(str.HasValue(), "Failed to convert Double value to string");
            Stream << TString(str.AsStringRef());
            break;
        }
        case NYdb::EPrimitiveType::Utf8: {
            EscapeString(TString(parser.GetUtf8()), Stream);
            break;
        }
        case NYdb::EPrimitiveType::Date: {
            Stream << "DATE(";
            EscapeString(parser.GetDate().FormatGmTime("%Y-%m-%d"), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Datetime: {
            Stream << "DATETIME(";
            EscapeString(parser.GetDatetime().ToStringUpToSeconds(), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Timestamp: {
            Stream << "TIMESTAMP(";
            EscapeString(parser.GetTimestamp().ToString(), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Interval: {
            Stream << "INTERVAL(";
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Interval, NUdf::TUnboxedValuePod(static_cast<i64>(parser.GetInterval())));
            Y_ENSURE(str.HasValue(), "Failed to convert Interval value to string");
            EscapeString(TString(str.AsStringRef()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Date32: {
            Stream << "DATE32(";
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Date32, NUdf::TUnboxedValuePod(parser.GetDate32().time_since_epoch().count()));
            Y_ENSURE(str.HasValue(), "Failed to convert Date32 value to string");
            EscapeString(TString(str.AsStringRef()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Datetime64: {
            Stream << "DATETIME64(";
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Datetime64, NUdf::TUnboxedValuePod(static_cast<i64>(parser.GetDatetime64().time_since_epoch().count())));
            Y_ENSURE(str.HasValue(), "Failed to convert Datetime64 value to string");
            EscapeString(TString(str.AsStringRef()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Timestamp64: {
            Stream << "TIMESTAMP64(";
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Timestamp64, NUdf::TUnboxedValuePod(static_cast<i64>(parser.GetTimestamp64().time_since_epoch().count())));
            Y_ENSURE(str.HasValue(), "Failed to convert Timestamp64 value to string");
            EscapeString(TString(str.AsStringRef()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Interval64: {
            Stream << "INTERVAL64(";
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Interval64, NUdf::TUnboxedValuePod(static_cast<i64>(parser.GetInterval64().count())));
            Y_ENSURE(str.HasValue(), "Failed to convert Interval64 value to string");
            EscapeString(TString(str.AsStringRef()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::String: {
            const auto& value = parser.GetString();
            if (isPartition) {
                EscapeString(TString(value), Stream);
                break;
            }

            const bool hasControlBytes = std::any_of(value.begin(), value.end(), [](unsigned char byte) {
                return (byte < ' ' && byte != '\t' && byte != '\r' && byte != '\n') || byte == 0x7f;
            });
            if (hasControlBytes || !NMiniKQL::IsValidStringValue(NUdf::EDataSlot::Utf8, value)) {
                TStringStream escaped;
                NYql::EscapeArbitraryAtom(value, '"', &escaped);
                Stream << "EvaluateExpr(String::UnescapeC(";
                FormatStringLiteral(TStringBuf(escaped.Str()).SubStr(1, escaped.Size() - 2), Stream);
                Stream << "))";
            } else {
                FormatStringLiteral(value, Stream);
            }
            break;
        }
        case NYdb::EPrimitiveType::Yson:
            EscapeString(TString(parser.GetYson()), Stream);
            break;
        case NYdb::EPrimitiveType::Json:
            EscapeString(TString(parser.GetJson()), Stream);
            break;
        case NYdb::EPrimitiveType::JsonDocument: {
            Stream << "JsonDocument(";
            NYql::EscapeArbitraryAtom(parser.GetJsonDocument(), '"', &Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::DyNumber: {
            Stream << "DyNumber(";
            EscapeString(TString(parser.GetDyNumber()), Stream);
            Stream << ")";
            break;
        }
        case NYdb::EPrimitiveType::Uuid: {
            Stream << "UUID(";
            EscapeString(TString(parser.GetUuid().ToString()), Stream);
            Stream << ")";
            break;
        }
        default:
            ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Unsupported primitive type for SHOW CREATE TABLE");
    }
}

void TCreateTableFormatter::Format(const Ydb::TypedValue& value, bool isPartition) {
    NYdb::TValueParser parser(NYdb::TValue(value.type(), value.value()));
    FormatValue(parser, isPartition);
}

class TStringStreamWrapper {
public:
    TStringStreamWrapper(TStringStream& stream)
        : Stream(stream)
    {}

    ~TStringStreamWrapper() {
        Stream.Clear();
    }

private:
    TStringStream& Stream;
};

TFormatResult TCreateTableFormatter::Format(const TString& tablePath, const TString& fullPath, const NKikimrSchemeOp::TTableDescription& tableDesc,
        bool temporary, const THashMap<TString, THolder<NKikimrSchemeOp::TPersQueueGroupDescription>>& persQueues,
        const THashMap<TPathId, THolder<NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult>>& sequences) {
    Stream.Clear();

    TStringStreamWrapper wrapper(Stream);

    Ydb::Table::CreateTableRequest createRequest;
    if (temporary) {
        Stream << "CREATE TEMPORARY TABLE ";
    } else {
        Stream << "CREATE TABLE ";
    }
    EscapeName(tablePath, Stream);
    Stream << " (\n";

    NKikimrMiniKQL::TType mkqlKeyType;
    try {
        FillColumnDescription(createRequest, mkqlKeyType, tableDesc);
    } catch (const yexception& e) {
        return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
    }

    Y_ENSURE(!tableDesc.GetColumns().empty(), "Table description has no columns (table may be in an intermediate schema state)");
    Y_ENSURE(tableDesc.GetColumns().size() == createRequest.columns().size(), "Column count mismatch between table description and create request");

    std::map<ui32, const TColumnDescription*> columns;

    for (const auto& column : tableDesc.GetColumns()) {
        columns[column.GetId()] = &column;
    }

    try {
        auto it = columns.cbegin();
        Format(*it->second);
        std::advance(it, 1);
        for (; it != columns.end(); ++it) {
            Stream << ",\n";
            Format(*it->second);
        }
    } catch (const TFormatFail& ex) {
        return TFormatResult(ex.Status, ex.Error);
    } catch (const yexception& e) {
        return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
    }

    try {
        FillTableBoundary(createRequest, tableDesc, mkqlKeyType);
        FillIndexDescription(createRequest, tableDesc);
        FillMultiColumnStatisticsDescription(createRequest, tableDesc);
    } catch (const yexception& e) {
        return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());;
    }

    if (!createRequest.indexes().empty()) {
        try {
            for (const auto& index : createRequest.indexes()) {
                if (SeparateGlobalIndexes && IsGlobalIndex(index)) {
                    continue;
                }
                Stream << ",\n\t";
                Format(index);
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    if (!createRequest.statistics().empty()) {
        try {
            for (const auto& statistics : createRequest.statistics()) {
                Stream << ",\n";
                Format(statistics);
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }
    Stream << ",\n";

    bool isFamilyPrinted = false;
    if (tableDesc.HasPartitionConfig()) {
        const auto partitionConfig = tableDesc.GetPartitionConfig();

        if (!partitionConfig.GetColumnFamilies().empty()) {
            try {
                isFamilyPrinted = Format(partitionConfig.GetColumnFamilies(0));
                for (int i = 1; i < partitionConfig.GetColumnFamilies().size(); i++) {
                    if (isFamilyPrinted) {
                        Stream << ",\n";
                    }
                    isFamilyPrinted = Format(partitionConfig.GetColumnFamilies(i));
                }
            } catch (const TFormatFail& ex) {
                return TFormatResult(ex.Status, ex.Error);
            } catch (const yexception& e) {
                return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
            }
        }
    }

    Y_ENSURE(!tableDesc.GetKeyColumnIds().empty(), "Table description has no key columns (table may be in an intermediate schema state)");
    if (isFamilyPrinted) {
        Stream << ",\n";
    }
    Stream << "\tPRIMARY KEY (";
    EscapeName(columns[tableDesc.GetKeyColumnIds(0)]->GetName(), Stream);
    for (int i = 1; i < tableDesc.GetKeyColumnIds().size(); i++) {
        Stream << ", ";
        EscapeName(columns[tableDesc.GetKeyColumnIds(i)]->GetName(), Stream);
    }
    Stream << ")\n";
    Stream << ")";

    TString del = "";
    bool printed = false;

    if (tableDesc.HasPartitionConfig()) {
        if (tableDesc.GetPartitionConfig().HasPartitioningPolicy()) {
            ui32 shardsToCreate = ShardsToCreate(tableDesc);
            printed |= Format(tableDesc.GetPartitionConfig().GetPartitioningPolicy(), shardsToCreate, del, !printed);
        }
    }

    if (createRequest.partitions_case() == Ydb::Table::CreateTableRequest::kPartitionAtKeys) {
        try {
            printed |= Format(createRequest.partition_at_keys(), del, !printed);
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    FillReadReplicasSettings(createRequest, tableDesc);

    if (createRequest.has_read_replicas_settings()) {
        printed |= Format(createRequest.read_replicas_settings(), del, !printed);
    }

    FillMetricsSettings(createRequest, tableDesc);

    if (createRequest.has_metrics_settings()) {
        printed |= Format(createRequest.metrics_settings(), del, !printed);
    }

    FillKeyBloomFilter(createRequest, tableDesc);

    if (createRequest.key_bloom_filter() == Ydb::FeatureFlag::ENABLED) {
        if (!printed) {
            Stream << " WITH (\n";
        }
        Stream << del << "\tKEY_BLOOM_FILTER = ENABLED";
        printed = true;
        del = ",\n";
    } else if (createRequest.key_bloom_filter() == Ydb::FeatureFlag::DISABLED) {
        if (!printed) {
            Stream << " WITH (\n";
        }
        Stream << del << "\tKEY_BLOOM_FILTER = DISABLED";
        printed = true;
        del = ",\n";
    }

    if (createRequest.has_ttl_settings()) {
        try {
            printed |= Format(createRequest.ttl_settings(), del, !printed);
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    if (printed) {
        Stream << "\n)";
    }

    Stream << ";";

    if (SeparateGlobalIndexes) {
        try {
            for (const auto& index : createRequest.indexes()) {
                if (!IsGlobalIndex(index)) {
                    continue;
                }
                Stream << "\nALTER TABLE ";
                EscapeName(tablePath, Stream);
                Stream << " ADD ";
                Format(index);
                Stream << ";";
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    if (!tableDesc.GetCdcStreams().empty()) {
        Y_ENSURE((ui32)tableDesc.GetCdcStreams().size() == persQueues.size(),
            "Number of CDC streams does not match the number of resolved changefeed topic descriptions");
        auto firstColumnTypeId = columns[tableDesc.GetKeyColumnIds(0)]->GetTypeId();
        try {
            for (int i = 0; i < tableDesc.GetCdcStreams().size(); i++) {
                Format(tablePath, tableDesc.GetCdcStreams(i), persQueues, firstColumnTypeId);
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    if (!tableDesc.GetSequences().empty()) {
        try {
            for (int i = 0; i < tableDesc.GetSequences().size(); i++) {
                Format(fullPath, tableDesc.GetSequences(i), sequences);
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::INTERNAL_ERROR, e.what());
        }
    }

    if (!tableDesc.GetTableIndexes().empty()) {
        try {
            for (const auto& indexDesc: tableDesc.GetTableIndexes()) {
                // Row-table local indexes represented as named scheme objects (e.g. prefix bloom
                // filter) have no impl table. (Column-table/OLAP local indexes use a separate path.)
                if (indexDesc.GetType() != NKikimrSchemeOp::EIndexType::EIndexTypeGlobalVectorKmeansTree
                    && indexDesc.IndexImplTableDescriptionsSize() > 0) {
                    FormatIndexImplTable(tablePath, indexDesc.GetName(), indexDesc.GetIndexImplTableDescriptions(0));
                }
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::INTERNAL_ERROR, e.what());
        }
    }

    TString createQuery = Stream.Str();
    TString formattedCreateQuery;
    NYql::TIssues issues;
    if (!NYdb::NDump::Format(createQuery, formattedCreateQuery, issues)) {
        return TFormatResult(Ydb::StatusIds::INTERNAL_ERROR, issues.ToString());
    }

    auto result = TFormatResult(std::move(formattedCreateQuery));

    return result;
}

void TCreateTableFormatter::Format(const NKikimrSchemeOp::TColumnDescription& columnDesc) {
    Stream << "\t";
    EscapeName(columnDesc.GetName(), Stream);
    Stream << " ";

    auto type = columnDesc.GetType();
    std::optional<Ydb::TypedValue> defaultFromLiteral;
    const NKikimrSchemeOp::TDefaultExpressionColumnDescription* generated = nullptr;
    switch (columnDesc.GetDefaultValueCase()) {
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromLiteral: {
            defaultFromLiteral = columnDesc.GetDefaultFromLiteral();
            break;
        }
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence: {
            auto lowerType = to_lower(type);
            if (lowerType == "int64") {
                type = "Serial8";
            } else if (lowerType == "int32") {
                type = "Serial4";
            } else if (lowerType == "int16") {
                type = "Serial2";
            }
            break;
        }
        case NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression: {
            generated = &columnDesc.GetDefaultFromExpression();
            break;
        }
        default: break;
    }

    Stream << type;

    if (columnDesc.HasFamilyName()) {
        Stream << " FAMILY ";
        EscapeName(columnDesc.GetFamilyName(), Stream);
    }
    if (columnDesc.GetNotNull()) {
        Stream << " NOT NULL";
    }
    if (defaultFromLiteral) {
        Stream << " DEFAULT ";
        Format(defaultFromLiteral.value());
    }
    if (generated) {
        Stream << " GENERATED ALWAYS AS (" << generated->GetExprText() << ")";
        Stream << (generated->GetStored() ? " STORED" : " VIRTUAL");
    }
}

void TCreateTableFormatter::Format(const TableIndex& index) {
    Stream << "INDEX ";
    EscapeName(index.name(), Stream);
    std::optional<KMeansTreeSettings> kMeansTreeSettings;
    std::optional<FulltextIndexSettings> fulltextIndexSettings;
    bool isLocalBloomFilter = false;
    bool isLocalBloomNgramFilter = false;
    switch (index.type_case()) {
        case TableIndex::kGlobalHnswIndex:
            ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "HNSW index implementation is not available yet");
        case TableIndex::kGlobalIndex: {
            Stream << " GLOBAL SYNC ON ";
            break;
        }
        case TableIndex::kGlobalAsyncIndex: {
            Stream << " GLOBAL ASYNC ON ";
            break;
        }
        case TableIndex::kGlobalUniqueIndex: {
            Stream << " GLOBAL UNIQUE SYNC ON ";
            break;
        }
        case TableIndex::kGlobalVectorKmeansTreeIndex: {
            Stream << " GLOBAL USING vector_kmeans_tree ON ";
            kMeansTreeSettings = index.global_vector_kmeans_tree_index().vector_settings();
            break;
        }
        case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex: {
            Stream << " GLOBAL USING fulltext_plain ON ";
            fulltextIndexSettings = index.global_fulltext_plain_index().fulltext_settings();
            break;
        }
        case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex: {
            Stream << " GLOBAL USING fulltext_relevance ON ";
            fulltextIndexSettings = index.global_fulltext_relevance_index().fulltext_settings();
            break;
        }
        case Ydb::Table::TableIndex::kGlobalJsonIndex: {
            Stream << " GLOBAL USING json ON ";
            break;
        }
        case Ydb::Table::TableIndex::kLocalBloomFilterIndex: {
            Stream << " LOCAL USING bloom_filter ON ";
            isLocalBloomFilter = true;
            break;
        }
        case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex: {
            Stream << " LOCAL USING bloom_ngram_filter ON ";
            isLocalBloomNgramFilter = true;
            break;
        }
        case Ydb::Table::TableIndex::kLocalMinMaxIndex: {
            Stream << " LOCAL USING min_max ON ";
            break;
        }
        case Ydb::Table::TableIndex::TYPE_NOT_SET:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected Ydb::Table::TableIndex::TYPE_NOT_SET");
    }

    Y_ENSURE(!index.index_columns().empty(), "Index has no columns");
    Stream << "(";
    EscapeName(index.index_columns(0), Stream);
    for (int i = 1; i < index.index_columns().size(); i++) {
        Stream << ", ";
        EscapeName(index.index_columns(i), Stream);
    }
    Stream << ")";

    if (!index.data_columns().empty()) {
        Stream << " COVER ";
        Stream << "(";
        EscapeName(index.data_columns(0), Stream);
        for (int i = 1; i < index.data_columns().size(); i++) {
            Stream << ", ";
            EscapeName(index.data_columns(i), Stream);
        }
        Stream << ")";
    }

    if (kMeansTreeSettings) {
        Stream << " WITH (";

        switch (kMeansTreeSettings->settings().metric()) {
            case Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT:
                Stream << "similarity=product";
                break;
            case Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE:
                Stream << "similarity=cosine";
                break;
            case Ydb::Table::VectorIndexSettings::DISTANCE_COSINE:
                Stream << "distance=cosine";
                break;
            case Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN:
                Stream << "distance=manhattan";
                break;
            case Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN:
                Stream << "distance=euclidean";
                break;
            default:
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected Ydb::Table::VectorIndexSettings");
        }

        TString del = "";
        if (kMeansTreeSettings->settings().metric() != Ydb::Table::VectorIndexSettings::METRIC_UNSPECIFIED) {
            del = ", ";
        }

        switch (kMeansTreeSettings->settings().vector_type()) {
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT:
                Stream << del << "vector_type=\"bit\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT8:
                Stream << del << "vector_type=\"int8\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT4:
                Stream << del << "vector_type=\"uint4\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT4:
                Stream << del << "vector_type=\"int4\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8:
                Stream << del << "vector_type=\"uint8\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT:
                Stream << del << "vector_type=\"float\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT16:
                Stream << del << "vector_type=\"float16\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BFLOAT16:
                Stream << del << "vector_type=\"bfloat16\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3:
                Stream << del << "vector_type=\"float8_e4m3\"";
                break;
            case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2:
                Stream << del << "vector_type=\"float8_e5m2\"";
                break;
            default:
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected Ydb::Table::VectorIndexSettings");
        }

        if (kMeansTreeSettings->settings().vector_type() != Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UNSPECIFIED) {
            del = ", ";
        }

        if (kMeansTreeSettings->settings().vector_dimension() != 0) {
            Stream << del << "vector_dimension=" << kMeansTreeSettings->settings().vector_dimension();
            del = ", ";
        }

        if (kMeansTreeSettings->clusters() != 0) {
            Stream << del << "clusters=" << kMeansTreeSettings->clusters();
            del = ", ";
        }

        if (kMeansTreeSettings->levels() != 0) {
            Stream << del << "levels=" << kMeansTreeSettings->levels();
            del = ", ";
        }

        if (kMeansTreeSettings->overlap_clusters() != 0) {
            Stream << del << "overlap_clusters=" << kMeansTreeSettings->overlap_clusters();
            del = ", ";
        }

        if (kMeansTreeSettings->overlap_ratio() != 0) {
            Stream << del << "overlap_ratio=\"" << kMeansTreeSettings->overlap_ratio() << "\"";
            del = ", ";
        }

        Stream << ")";
    }

    if (fulltextIndexSettings) {
        Stream << " WITH (";

        Y_ENSURE(fulltextIndexSettings->columns().size() == 1, "Fulltext index settings must have exactly one column");
        auto analyzers = fulltextIndexSettings->columns().at(0).analyzers();
        Y_ENSURE(analyzers.has_tokenizer(), "Fulltext index analyzer settings have no tokenizer");
        Stream << "tokenizer=";
        switch (analyzers.tokenizer()) {
            case Ydb::Table::FulltextIndexSettings_Tokenizer_WHITESPACE:
                Stream << "whitespace";
                break;
            case Ydb::Table::FulltextIndexSettings_Tokenizer_STANDARD:
                Stream << "standard";
                break;
            case Ydb::Table::FulltextIndexSettings_Tokenizer_KEYWORD:
                Stream << "keyword";
                break;
            case Ydb::Table::FulltextIndexSettings_Tokenizer_ALPHANUMERIC:
                Stream << "alphanumeric";
                break;
            default:
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected Ydb::Table::FulltextIndexSettings::Tokenizer");
        }
        if (analyzers.has_language()) {
            Stream << ", language=";
            if (analyzers.language().find(',') == TString::npos) {
                Stream << analyzers.language();
            } else {
                EscapeString(analyzers.language(), Stream);
            }
        }
        if (analyzers.has_use_filter_lowercase()) {
            Stream << ", use_filter_lowercase=" << (analyzers.use_filter_lowercase() ? "true" : "false");
        }
        if (analyzers.has_use_filter_stopwords()) {
            Stream << ", use_filter_stopwords=" << (analyzers.use_filter_stopwords() ? "true" : "false");
        }
        if (analyzers.has_use_filter_ngram()) {
            Stream << ", use_filter_ngram=" << (analyzers.use_filter_ngram() ? "true" : "false");
        }
        if (analyzers.has_use_filter_edge_ngram()) {
            Stream << ", use_filter_edge_ngram=" << (analyzers.use_filter_edge_ngram() ? "true" : "false");
        }
        if (analyzers.has_filter_ngram_min_length()) {
            Stream << ", filter_ngram_min_length=" << analyzers.filter_ngram_min_length();
        }
        if (analyzers.has_filter_ngram_max_length()) {
            Stream << ", filter_ngram_max_length=" << analyzers.filter_ngram_max_length();
        }
        if (analyzers.has_use_filter_length()) {
            Stream << ", use_filter_length=" << (analyzers.use_filter_length() ? "true" : "false");
        }
        if (analyzers.has_filter_length_min()) {
            Stream << ", filter_length_min=" << analyzers.filter_length_min();
        }
        if (analyzers.has_filter_length_max()) {
            Stream << ", filter_length_max=" << analyzers.filter_length_max();
        }
        if (analyzers.has_use_filter_snowball()) {
            Stream << ", use_filter_snowball=" << (analyzers.use_filter_snowball() ? "true" : "false");
        }
        if (analyzers.has_use_filter_superlemmer()) {
            Stream << ", use_filter_superlemmer=" << (analyzers.use_filter_superlemmer() ? "true" : "false");
        }

        Stream << ")";
    }

    if (isLocalBloomFilter) {
        const auto& settings = index.local_bloom_filter_index();
        if (settings.has_false_positive_probability()) {
            Stream << " WITH ("
                   << NIndexParameters::FalsePositiveProbability << "=" << settings.false_positive_probability()
                   << ")";
        }
    }

    if (isLocalBloomNgramFilter) {
        const auto& settings = index.local_bloom_ngram_filter_index();
        TStringBuilder with;
        const char* sep = "";
        if (settings.ngram_size()) {
            with << sep << "ngram_size" << "=" << settings.ngram_size();
            sep = ", ";
        }

        if (settings.has_false_positive_probability()) {
            with << sep << NIndexParameters::FalsePositiveProbability << "=" << settings.false_positive_probability();
            sep = ", ";
        }

        // case_sensitive has a default value of true, so we only output it when it's false
        bool caseSensitive = settings.has_case_sensitive() ? settings.case_sensitive() : true;
        if (!caseSensitive) {
            with << sep << NIndexParameters::CaseSensitive << "=FALSE";
        }

        if (!with.empty()) {
            Stream << " WITH (" << with << ")";
        }
    }
}

void TCreateTableFormatter::Format(const Ydb::Table::TableMultiColumnStatistics& statistics) {
    Stream << "\tSTATISTICS ";
    EscapeName(statistics.name(), Stream);

    Y_ENSURE(!statistics.columns().empty(), "MultiColumnStatistics has no columns");
    Stream << " ON (";
    EscapeName(statistics.columns(0), Stream);
    for (int i = 1; i < statistics.columns().size(); i++) {
        Stream << ", ";
        EscapeName(statistics.columns(i), Stream);
    }
    Stream << ")";

    if (!statistics.types().empty()) {
        Stream << " WITH (";
        for (int i = 0; i < statistics.types().size(); i++) {
            if (i > 0) {
                Stream << ", ";
            }
            switch (statistics.types(i)) {
                case Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH:
                    Stream << "COUNT_MIN_SKETCH";
                    break;
                case Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM:
                    Stream << "EQ_HEIGHT_HISTOGRAM";
                    break;
                default:
                    ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected Ydb::Table::TableMultiColumnStatistics statistic type");
            }
        }
        Stream << ")";
    }
}

void TCreateTableFormatter::Format(const NKikimrSchemeOp::TMultiColumnStatisticsDescription& statistics) {
    Stream << "\tSTATISTICS ";
    EscapeName(statistics.GetName(), Stream);

    Y_ENSURE(!statistics.GetColumnNames().empty(), "MultiColumnStatistics has no columns");
    Stream << " ON (";
    for (int i = 0; i < statistics.GetColumnNames().size(); i++) {
        if (i > 0) {
            Stream << ", ";
        }
        EscapeName(statistics.GetColumnNames(i), Stream);
    }
    Stream << ")";

    if (!statistics.GetTypes().empty()) {
        Stream << " WITH (";
        for (int i = 0; i < statistics.GetTypes().size(); i++) {
            if (i > 0) {
                Stream << ", ";
            }
            switch (statistics.GetTypes(i)) {
                case NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH:
                    Stream << "COUNT_MIN_SKETCH";
                    break;
                case NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM:
                    Stream << "EQ_HEIGHT_HISTOGRAM";
                    break;
                default:
                    ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected NKikimrSchemeOp::TMultiColumnStatisticsDescription statistic type");
            }
        }
        Stream << ")";
    }
}

bool TCreateTableFormatter::Format(const TFamilyDescription& familyDesc) {
    TString familyName;
    if (familyDesc.HasName() && !familyDesc.GetName().empty()) {
        familyName = familyDesc.GetName();
    } else if (familyDesc.HasId() && familyDesc.GetId() != 0) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Family by id is not supported");
    } else {
        familyName = "default";
    }

    TString dataName;
    if (familyDesc.HasStorageConfig() && familyDesc.GetStorageConfig().HasData()) {
        const auto& data = familyDesc.GetStorageConfig().GetData();
        if (!data.GetAllowOtherKinds()) {
            if (!data.GetPreferredPoolKind().empty()) {
                dataName = data.GetPreferredPoolKind();
            }
        }
    }

    TString compression;
    if (familyDesc.HasColumnCodec()) {
        switch (familyDesc.GetColumnCodec()) {
            case NKikimrSchemeOp::ColumnCodecPlain:
                compression = "off";
                break;
            case NKikimrSchemeOp::ColumnCodecLZ4:
                compression = "lz4";
                break;
            case NKikimrSchemeOp::ColumnCodecZSTD:
                compression = "zstd";
                break;
        }
    } else if (familyDesc.HasCodec()) {
        if (familyDesc.GetCodec() == 1) {
            compression  = "lz4";
        } else {
            compression = "off";
        }
    }

    TString cacheMode;
    if (familyDesc.HasColumnCacheMode()) {
        switch (familyDesc.GetColumnCacheMode()) {
            case NKikimrSchemeOp::ColumnCacheModeRegular:
                cacheMode = "regular";
                break;
            case NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory:
                cacheMode = "in_memory";
                break;
        }
    }

    if (familyName == "default") {
        if (!dataName && !compression && !cacheMode) {
            return false;
        }
    }

    Y_ENSURE(familyName, "Family name must not be empty");

    Stream << "\tFAMILY ";
    EscapeName(familyName, Stream);
    Stream << " (";

    TString del = "";
    if (dataName) {
        Stream << "DATA = " << "\"" << dataName << "\"";
        del = ", ";
    }

    if (compression) {
        Stream << del << "COMPRESSION = " << "\"" << compression << "\"";
        del = ", ";
    }

    if (familyDesc.HasColumnCodecLevel()) {
        Stream << del << "COMPRESSION_LEVEL = " << familyDesc.GetColumnCodecLevel();
        del = ", ";
    }

    if (cacheMode) {
        Stream << del << "CACHE_MODE = " << "\"" << cacheMode << "\"";
    }

    Stream << ")";
    return true;
}

bool TCreateTableFormatter::Format(const NKikimrSchemeOp::TPartitioningPolicy& policy, ui32 shardsToCreate, TString& del, bool needWith) {
    bool printed = false;
    if (policy.HasSizeToSplit()) {
        if (needWith) {
            Stream << " WITH (\n";
            needWith = false;
        }
        if (policy.GetSizeToSplit()) {
            Stream << del << "\tAUTO_PARTITIONING_BY_SIZE = ENABLED,\n";
            auto partitionBySize = policy.GetSizeToSplit() / (1 << 20);
            Stream << "\tAUTO_PARTITIONING_PARTITION_SIZE_MB = " << partitionBySize;
        } else {
            Stream << del << "\tAUTO_PARTITIONING_BY_SIZE = DISABLED";
        }
        del = ",\n";
        printed = true;
    }

    if (policy.HasSplitByLoadSettings()) {
        if (needWith) {
            Stream << " WITH (\n";
            needWith = false;
        }
        if (policy.GetSplitByLoadSettings().GetEnabled()) {
            Stream << del << "\tAUTO_PARTITIONING_BY_LOAD = ENABLED";
        } else {
            Stream << del << "\tAUTO_PARTITIONING_BY_LOAD = DISABLED";
        }
        del = ",\n";
        printed = true;
    }

    if (policy.HasMinPartitionsCount() && policy.GetMinPartitionsCount() && policy.GetMinPartitionsCount() != shardsToCreate) {
        if (needWith) {
            Stream << " WITH (\n";
            needWith = false;
        }
        Stream << del << "\tAUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << policy.GetMinPartitionsCount();
        del = ",\n";
        printed = true;
    }

    if (policy.HasMaxPartitionsCount() && policy.GetMaxPartitionsCount()) {
        if (needWith) {
            Stream << " WITH (\n";
        }
        Stream << del << "\tAUTO_PARTITIONING_MAX_PARTITIONS_COUNT = " << policy.GetMaxPartitionsCount();
        del = ",\n";
        printed = true;
    }
    return printed;
}

bool TCreateTableFormatter::Format(const Ydb::Table::ExplicitPartitions& explicitPartitions, TString& del, bool needWith) {
    if (explicitPartitions.split_points().empty()) {
        return false;
    }
    if (needWith) {
        Stream << " WITH (\n";
    }
    Stream << del << "\tPARTITION_AT_KEYS = (";
    del = ",\n";
    Format(explicitPartitions.split_points(0), true);
    for (int i = 1; i < explicitPartitions.split_points().size(); i++) {
        Stream << ", ";
        Format(explicitPartitions.split_points(i), true);
    }
    Stream << ")";
    return true;
}

bool TCreateTableFormatter::Format(const Ydb::Table::ReadReplicasSettings& readReplicasSettings, TString& del, bool needWith) {
    switch (readReplicasSettings.settings_case()) {
        case Ydb::Table::ReadReplicasSettings::kPerAzReadReplicasCount:
        {
            if (needWith) {
                Stream << " WITH (\n";
            }
            Stream << del << "\tREAD_REPLICAS_SETTINGS = \"PER_AZ:" << readReplicasSettings.per_az_read_replicas_count() << "\"";
            del = ",\n";
            return true;
        }
        case Ydb::Table::ReadReplicasSettings::kAnyAzReadReplicasCount:
        {
            if (needWith) {
                Stream << " WITH (\n";
            }
            Stream << del << "\tREAD_REPLICAS_SETTINGS = \"ANY_AZ:" << readReplicasSettings.any_az_read_replicas_count() << "\"";
            del = ",\n";
            return true;
        }
        default:
            break;
    }
    return false;
}

bool TCreateTableFormatter::Format(const Ydb::Table::MetricsSettings& metricsSettings, TString& del, bool needWith) {
    switch (metricsSettings.metrics_level()) {
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE:
        {
            if (needWith) {
                Stream << " WITH (\n";
            }
            Stream << del << "\tMETRICS_LEVEL = \"DATABASE\"";
            del = ",\n";
            return true;
        }
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE:
        {
            if (needWith) {
                Stream << " WITH (\n";
            }
            Stream << del << "\tMETRICS_LEVEL = \"TABLE\"";
            del = ",\n";
            return true;
        }
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION:
        {
            if (needWith) {
                Stream << " WITH (\n";
            }
            Stream << del << "\tMETRICS_LEVEL = \"PARTITION\"";
            del = ",\n";
            return true;
        }
        default:
            break;
    }
    return false;
}

void TCreateTableFormatter::Format(ui64 expireAfterSeconds, std::optional<TString> storage,
    std::optional<TString> objectKeyPrefix) {
    TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);
    Stream << "INTERVAL(";
    const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Interval, NUdf::TUnboxedValuePod(expireAfterSeconds * 1000000));
    Y_ENSURE(str.HasValue(), "Failed to convert TTL expiration interval to string");
    EscapeString(TString(str.AsStringRef()), Stream);
    Stream << ") ";
    if (storage) {
        Stream << "TO EXTERNAL DATA SOURCE ";
        EscapeName(*storage, Stream);
        if (objectKeyPrefix) {
            Stream << '.';
            EscapeName(*objectKeyPrefix, Stream);
        }
    } else {
        Stream << "DELETE";
    }
}

bool TCreateTableFormatter::Format(const Ydb::Table::TtlSettings& ttlSettings, TString& del, bool needWith) {
    if (needWith) {
        Stream << " WITH (\n";
    }
    Stream << del;
    Stream << "\tTTL =\n\t  ";
    del = ",\n";
    bool first = true;
    std::optional<TString> columnName;
    std::optional<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit> columnUnit;
    std::optional<Ydb::Table::TtlTier::ExpressionCase> expressionType;
    switch (ttlSettings.mode_case()) {
        case Ydb::Table::TtlSettings::kDateTypeColumn: {
            const auto& mode = ttlSettings.date_type_column();
            columnName = mode.column_name();
            Format(mode.expire_after_seconds());
            break;
        }
        case Ydb::Table::TtlSettings::kValueSinceUnixEpoch: {
            const auto& mode = ttlSettings.value_since_unix_epoch();
            columnName = mode.column_name();
            columnUnit = mode.column_unit();
            Format(mode.expire_after_seconds());
            break;
        }
        case Ydb::Table::TtlSettings::kTieredTtl: {
            if (!ttlSettings.tiered_ttl().tiers_size()) {
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "No tiers in TTL settings");
            }

            for (const auto& tier : ttlSettings.tiered_ttl().tiers()) {
                TString tierColumnName;
                ui32 expireAfterSeconds;
                switch (tier.expression_case()) {
                    case Ydb::Table::TtlTier::kDateTypeColumn: {
                        const auto& mode = tier.date_type_column();
                        expireAfterSeconds = mode.expire_after_seconds();
                        tierColumnName = mode.column_name();
                        break;
                    }
                    case Ydb::Table::TtlTier::kValueSinceUnixEpoch: {
                        const auto& mode = tier.value_since_unix_epoch();
                        tierColumnName = mode.column_name();
                        expireAfterSeconds = mode.expire_after_seconds();
                        if (columnUnit) {
                            if (*columnUnit != mode.column_unit()) {
                                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder()
                                    << "Unit of the TTL columns must be the same for all tiers: "
                                    << Ydb::Table::ValueSinceUnixEpochModeSettings::Unit_Name(*columnUnit)
                                    << " != " << Ydb::Table::ValueSinceUnixEpochModeSettings::Unit_Name(mode.column_unit()));
                            }
                        } else {
                            columnUnit = mode.column_unit();
                        }
                        break;
                    }
                    case Ydb::Table::TtlTier::EXPRESSION_NOT_SET:
                        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Tier expression is undefined");
                }

                if (columnName) {
                    if (*columnName != tierColumnName) {
                        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() << "TTL columns must be the same for all tiers: " << *columnName << " != " << tierColumnName);
                    }
                } else {
                    columnName = tierColumnName;
                }

                if (expressionType) {
                    if (*expressionType != tier.expression_case()) {
                        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Expression type must be the same for all tiers");
                    }
                } else {
                    expressionType = tier.expression_case();
                }

                if (!first) {
                    Stream << ", ";
                }

                switch (tier.action_case()) {
                    case Ydb::Table::TtlTier::kDelete:
                        Format(expireAfterSeconds);
                        break;
                    case Ydb::Table::TtlTier::kEvictToExternalStorage: {
                        const auto& settings = tier.evict_to_external_storage();
                        Format(expireAfterSeconds, settings.storage(),
                            settings.has_object_key_prefix() ? std::make_optional(TString(settings.object_key_prefix())) : std::nullopt);
                        break;
                    }
                    case Ydb::Table::TtlTier::ACTION_NOT_SET:
                        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Tier action is undefined");
                }
                first = false;
            }
        } break;

        case Ydb::Table::TtlSettings::MODE_NOT_SET:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "TTL mode is undefined");
    }

    Stream << "\n\t  ON " << columnName;
    if (columnUnit) {
        Stream << " AS ";
        switch (*columnUnit) {
            case Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_SECONDS:
                Stream << "SECONDS";
                break;
            case Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_MILLISECONDS:
                Stream << "MILLISECONDS";
                break;
            case Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_MICROSECONDS:
                Stream << "MICROSECONDS";
                break;
            case Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_NANOSECONDS:
                Stream << "NANOSECONDS";
                break;
            default:
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unsupported unit");
        }
    }
    return true;
}

void TCreateTableFormatter::Format(const TString& tablePath, const NKikimrSchemeOp::TCdcStreamDescription& cdcStream,
        const THashMap<TString, THolder<NKikimrSchemeOp::TPersQueueGroupDescription>>& persQueues, ui32 firstColumnTypeId) {
    Stream << "ALTER TABLE ";
    EscapeName(tablePath, Stream);
    Stream << "\n\t";
    auto persQueuePath = JoinPath({tablePath, cdcStream.GetName(), "streamImpl"});
    auto it = persQueues.find(persQueuePath);
    if (it == persQueues.end() || !it->second) {
        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected topic path");
    }
    const auto& persQueue = *it->second;

    Stream << "ADD CHANGEFEED ";
    EscapeName(cdcStream.GetName(), Stream);
    Stream << " WITH (";

    TString del = "";
    switch (cdcStream.GetMode()) {
        case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeKeysOnly: {
            Stream << "MODE = \'KEYS_ONLY\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeUpdate: {
            Stream << "MODE = \'UPDATES\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeNewImage: {
            Stream << "MODE = \'NEW_IMAGE\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeOldImage: {
            Stream << "MODE = \'OLD_IMAGE\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamMode::ECdcStreamModeNewAndOldImages: {
            Stream << "MODE = \'NEW_AND_OLD_IMAGES\'";
            del = ", ";
            break;
        }
        default:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected cdc stream mode");
    }

    switch (cdcStream.GetFormat()) {
        case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatJson: {
            Stream << del << "FORMAT = \'JSON\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDebeziumJson: {
            Stream << del << "FORMAT = \'DEBEZIUM_JSON\'";
            del = ", ";
            break;
        }
        case NKikimrSchemeOp::ECdcStreamFormat::ECdcStreamFormatDynamoDBStreamsJson: {
            Stream << del << "FORMAT = \'DYNAMODB_STREAMS_JSON\'";
            del = ", ";
            break;
        }
        default:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected cdc stream format");
    }

    if (cdcStream.GetVirtualTimestamps()) {
        Stream << del << "VIRTUAL_TIMESTAMPS = TRUE";
        del = ", ";
    }

    if (cdcStream.GetSchemaChanges()) {
        Stream << del << "SCHEMA_CHANGES = TRUE";
        del = ", ";
    }

    if (cdcStream.GetUserSIDs()) {
        Stream << del << "USER_SIDS = TRUE";
        del = ", ";
    }

    if (cdcStream.GetTraceIds()) {
        Stream << del << "TRACE_IDS = TRUE";
        del = ", ";
    }

    if (cdcStream.HasAwsRegion() && !cdcStream.GetAwsRegion().empty()) {
        Stream << del << "AWS_REGION = \'" << cdcStream.GetAwsRegion() << "\'";
        del = ", ";
    }

    const auto& pqConfig = persQueue.GetPQTabletConfig();
    const auto& partitionConfig = pqConfig.GetPartitionConfig();

    if (const ui64 resolvedTimestampsIntervalMs = cdcStream.GetResolvedTimestampsIntervalMs()) {
        Stream << del << "BARRIERS_INTERVAL = INTERVAL(";

        Y_ENSURE(resolvedTimestampsIntervalMs <= static_cast<ui64>(std::numeric_limits<i64>::max()) / 1000,
            "Resolved timestamps interval is too large");

        TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);

        const i64 resolvedTimestampsIntervalUs = static_cast<i64>(resolvedTimestampsIntervalMs) * 1000;
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(
            NUdf::EDataSlot::Interval, NUdf::TUnboxedValuePod(resolvedTimestampsIntervalUs));
        Y_ENSURE(str.HasValue(), "Failed to convert resolved timestamps interval to string");

        EscapeString(TString(str.AsStringRef()), Stream);
        Stream << ")";
        del = ", ";
    }

    if (partitionConfig.HasLifetimeSeconds()) {
        Stream << del << "RETENTION_PERIOD = ";
        TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);
        Stream << "INTERVAL(";
        ui64 retentionPeriod = partitionConfig.GetLifetimeSeconds();
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Interval, NUdf::TUnboxedValuePod(retentionPeriod * 1000000));
        Y_ENSURE(str.HasValue(), "Failed to convert retention period to string");
        EscapeString(TString(str.AsStringRef()), Stream);
        Stream << ")";
        del = ", ";
    }

    const auto& partitionStrategy = pqConfig.GetPartitionStrategy();
    bool autoPartitioning = false;
    const char* autoPartitioningStrategy = nullptr;
    switch (partitionStrategy.GetPartitionStrategyType()) {
        case NKikimrPQ::TPQTabletConfig::DISABLED:
            break;
        case NKikimrPQ::TPQTabletConfig::CAN_SPLIT:
            autoPartitioning = true;
            autoPartitioningStrategy = "scale_up";
            break;
        case NKikimrPQ::TPQTabletConfig::CAN_SPLIT_AND_MERGE:
            autoPartitioning = true;
            autoPartitioningStrategy = "scale_up_and_down";
            break;
        case NKikimrPQ::TPQTabletConfig::PAUSED:
            autoPartitioning = true;
            autoPartitioningStrategy = "paused";
            break;
    }

    if (autoPartitioning) {
        Stream << del << "TOPIC_AUTO_PARTITIONING = 'ENABLED'";
        del = ", ";
    }

    const bool canFormatExplicitPartitionCount = [&] {
        switch (firstColumnTypeId) {
            case NScheme::NTypeIds::Uint32:
            case NScheme::NTypeIds::Uint64:
            case NScheme::NTypeIds::Uuid:
                return true;
            default:
                return false;
        }
    }();

    if (canFormatExplicitPartitionCount && (autoPartitioning || persQueue.HasTotalGroupCount())) {
        Stream << del << "TOPIC_MIN_ACTIVE_PARTITIONS = ";
        Stream << (autoPartitioning ? partitionStrategy.GetMinPartitionCount() : persQueue.GetTotalGroupCount());
        del = ", ";
    }

    if (autoPartitioning) {
        Stream << del << "TOPIC_MAX_ACTIVE_PARTITIONS = ";
        Stream << partitionStrategy.GetMaxPartitionCount();
        del = ", ";
    }

    if (cdcStream.GetState() == NKikimrSchemeOp::ECdcStreamState::ECdcStreamStateScan || cdcStream.HasScanProgress()) {
        Stream << del << "INITIAL_SCAN = TRUE";
    }

    Stream << ");";

    if (autoPartitioning) {
        Y_ENSURE(autoPartitioningStrategy, "Unexpected auto partitioning strategy");

        Stream << "ALTER TOPIC ";
        EscapeName(JoinPath({tablePath, cdcStream.GetName()}), Stream);
        Stream << " SET (min_active_partitions = " << partitionStrategy.GetMinPartitionCount();
        Stream << ", max_active_partitions = " << partitionStrategy.GetMaxPartitionCount();
        Stream << ", auto_partitioning_strategy = ";
        EscapeString(autoPartitioningStrategy, Stream);
        Stream << ", auto_partitioning_stabilization_window = INTERVAL(";

        {
            TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);
            const i64 stabilizationWindowUs = static_cast<i64>(partitionStrategy.GetScaleThresholdSeconds()) * 1000000;
            const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(
                NUdf::EDataSlot::Interval, NUdf::TUnboxedValuePod(stabilizationWindowUs));
            Y_ENSURE(str.HasValue(), "Failed to convert auto partitioning stabilization window to string");
            EscapeString(TString(str.AsStringRef()), Stream);
        }

        Stream << ")";
        Stream << ", auto_partitioning_up_utilization_percent = "
            << partitionStrategy.GetScaleUpPartitionWriteSpeedThresholdPercent();
        Stream << ", auto_partitioning_down_utilization_percent = "
            << partitionStrategy.GetScaleDownPartitionWriteSpeedThresholdPercent();
        Stream << ");";
    }
}

void TCreateTableFormatter::Format(const TString& tablePath, const NKikimrSchemeOp::TSequenceDescription& sequence, const THashMap<TPathId, THolder<NSequenceProxy::TEvSequenceProxy::TEvGetSequenceResult>>& sequences) {
    auto it = sequences.find(TPathId::FromProto(sequence.GetPathId()));
    if (it == sequences.end() || !it->second) {
        ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected sequence path id");
    }
    const auto& getSequenceResult = *it->second;

    if (getSequenceResult.StartValue == 1 && getSequenceResult.Increment == 1
            && getSequenceResult.NextValue == 1) {
        return;
    }

    Stream << "ALTER SEQUENCE ";
    auto sequencePath = JoinPath({tablePath, sequence.GetName()});
    EscapeName(sequencePath, Stream);

    if (getSequenceResult.StartValue != 1) {
        Stream << " START WITH " << getSequenceResult.StartValue;
    }

    if (getSequenceResult.Increment != 1) {
        Stream << " INCREMENT BY " << getSequenceResult.Increment;
    }

    if (getSequenceResult.NextValue != 1) {
        if (getSequenceResult.NextValue == getSequenceResult.StartValue) {
            Stream << " RESTART";
        } else {
            Stream << " RESTART WITH " << getSequenceResult.NextValue;
        }
    }

    Stream << ";";
}

void TCreateTableFormatter::FormatIndexImplTable(const TString& tablePath, const TString& indexName, const NKikimrSchemeOp::TTableDescription& indexImplDesc) {
    if (!indexImplDesc.HasPartitionConfig() || !indexImplDesc.GetPartitionConfig().HasPartitioningPolicy()) {
        return;
    }

    const auto& policy = indexImplDesc.GetPartitionConfig().GetPartitioningPolicy();

    ui32 shardsToCreate = ShardsToCreate(indexImplDesc);

    bool printed = false;
    if ((policy.HasSizeToSplit() && (policy.GetSizeToSplit() != defaultSizeToSplit)) || policy.HasSplitByLoadSettings()
            || (policy.HasMinPartitionsCount() && policy.GetMinPartitionsCount() && policy.GetMinPartitionsCount() != shardsToCreate)
            || (policy.HasMaxPartitionsCount() && policy.GetMaxPartitionsCount())) {
        printed = true;
    }
    if (!printed) {
        return;
    }

    Stream << "ALTER TABLE ";
    EscapeName(tablePath, Stream);
    Stream << " ALTER INDEX ";
    EscapeName(indexName, Stream);

    Stream << " SET (\n";

    TString del = "";
    if (policy.HasSizeToSplit()) {
        if (policy.GetSizeToSplit()) {
            if (policy.GetSizeToSplit() != defaultSizeToSplit) {
                Stream << "\tAUTO_PARTITIONING_BY_SIZE = ENABLED,\n";
                auto partitionBySize = policy.GetSizeToSplit() / (1 << 20);
                Stream << "\tAUTO_PARTITIONING_PARTITION_SIZE_MB = " << partitionBySize;
                del = ",\n";
            }
        } else {
            Stream << "\tAUTO_PARTITIONING_BY_SIZE = DISABLED";
            del = ",\n";
        }
    }

    if (policy.HasSplitByLoadSettings()) {
        if (policy.GetSplitByLoadSettings().GetEnabled()) {
            Stream << del << "\tAUTO_PARTITIONING_BY_LOAD = ENABLED";
        } else {
            Stream << del << "\tAUTO_PARTITIONING_BY_LOAD = DISABLED";
        }
        del = ",\n";
    }

    if (policy.HasMinPartitionsCount() && policy.GetMinPartitionsCount() && policy.GetMinPartitionsCount() != shardsToCreate) {
        Stream << del << "\tAUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << policy.GetMinPartitionsCount();
        del = ",\n";
    }

    if (policy.HasMaxPartitionsCount() && policy.GetMaxPartitionsCount()) {
        Stream << del << "\tAUTO_PARTITIONING_MAX_PARTITIONS_COUNT = " << policy.GetMaxPartitionsCount();
    }

    Stream << "\n);";
}


TFormatResult TCreateTableFormatter::Format(const TString& tablePath, const TString& fullPath, const TColumnTableDescription& tableDesc, bool temporary,
    bool enableLocalIndexAsSchemeObject) {
    Stream.Clear();

    TStringStreamWrapper wrapper(Stream);

    Ydb::Table::CreateTableRequest createRequest;
    if (temporary) {
        Stream << "CREATE TEMPORARY TABLE ";
    } else {
        Stream << "CREATE TABLE ";
    }
    EscapeName(tablePath, Stream);
    Stream << " (\n";

    const auto& schema = tableDesc.GetSchema();

    std::map<ui32, const TOlapColumnDescription*> columns;
    for (const auto& column : schema.GetColumns()) {
        columns[column.GetId()] = &column;
    }

    try {
        auto it = columns.cbegin();
        Format(*it->second);
        std::advance(it, 1);
        for (; it != columns.end(); ++it) {
            Stream << ",\n";
            Format(*it->second);
        }
    } catch (const TFormatFail& ex) {
        return TFormatResult(ex.Status, ex.Error);
    } catch (const yexception& e) {
        return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
    }
    Stream << ",\n";

    std::map<ui32, const TFamilyDescription*> families;
    for (const auto& family : schema.GetColumnFamilies()) {
        families[family.GetId()] = &family;
    }

    bool isFamilyPrinted = false;
    if (!schema.GetColumnFamilies().empty()) {
        try {
            isFamilyPrinted = Format(schema.GetColumnFamilies(0));
            for (int i = 1; i < schema.GetColumnFamilies().size(); i++) {
                if (isFamilyPrinted) {
                    Stream << ",\n";
                }
                isFamilyPrinted = Format(schema.GetColumnFamilies(i));
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    bool hasInlineIndex = false;
    std::set<TString> inlineFormattedIndexes;
    if (enableLocalIndexAsSchemeObject && !schema.GetIndexes().empty()) {
        try {
            for (const auto& index : schema.GetIndexes()) {
                // Check if this is a bloom filter or bloom ngram filter that should be formatted inline
                if (index.HasBloomFilter() || index.HasBloomNGrammFilter() || index.HasMinMaxIndex()) {
                    if (isFamilyPrinted || hasInlineIndex) {
                        Stream << ",\n";
                        isFamilyPrinted = false;
                    }
                    hasInlineIndex = true;
                    inlineFormattedIndexes.insert(index.GetName());
                    if (index.HasBloomFilter()) {
                        FormatLocalBloomFilterIndexInline(index, columns);
                    } else if (index.HasBloomNGrammFilter()){
                        FormatLocalBloomNgramFilterIndexInline(index, columns);
                    } else {
                        FormatLocalMinMaxIndexInline(index, columns);
                    }
                }
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    bool statisticsPrinted = false;
    if (!tableDesc.GetMultiColumnStatistics().empty()) {
        try {
            for (const auto& statistics : tableDesc.GetMultiColumnStatistics()) {
                if (isFamilyPrinted || hasInlineIndex || statisticsPrinted) {
                    Stream << ",\n";
                }
                Format(statistics);
                statisticsPrinted = true;
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    Y_ENSURE(!schema.GetKeyColumnNames().empty(), "Table description has no key columns");
    if (isFamilyPrinted || hasInlineIndex || statisticsPrinted) {
        Stream << ",\n";
    }
    Stream << "\tPRIMARY KEY (";
    EscapeName(schema.GetKeyColumnNames(0), Stream);
    for (int i = 1; i < schema.GetKeyColumnNames().size(); i++) {
        Stream << ", ";
        EscapeName(schema.GetKeyColumnNames(i), Stream);
    }
    Stream << ")\n";
    Stream << ") ";

    if (tableDesc.HasSharding()) {
        Format(tableDesc.GetSharding());
    }

    Stream << "WITH (\n";
    Stream << "\tSTORE = COLUMN";

    if (tableDesc.HasColumnShardCount()) {
        Stream << ",\n";
        Stream << "\tAUTO_PARTITIONING_MIN_PARTITIONS_COUNT = " << tableDesc.GetColumnShardCount();
    }

    if (tableDesc.HasTtlSettings()) {
        Format(tableDesc.GetTtlSettings());
    }

    Stream << "\n);";

    try {
        for (const auto& column: columns) {
            FormatAlterColumn(fullPath, *column.second);
        }
    } catch (const TFormatFail& ex) {
        return TFormatResult(ex.Status, ex.Error);
    } catch (const yexception& e) {
        return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
    }

    if (!schema.GetIndexes().empty()) {
        try {
            for (const auto& index : schema.GetIndexes()) {
                if (enableLocalIndexAsSchemeObject && inlineFormattedIndexes.contains(index.GetName())) {
                    continue;
                }
                FormatUpsertIndex(tablePath, fullPath, index, columns, enableLocalIndexAsSchemeObject);
            }
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    if (schema.HasOptions()) {
        try {
            FormatUpsertOptions(fullPath, schema.GetOptions());
        } catch (const TFormatFail& ex) {
            return TFormatResult(ex.Status, ex.Error);
        } catch (const yexception& e) {
            return TFormatResult(Ydb::StatusIds::UNSUPPORTED, e.what());
        }
    }

    TString createQuery = Stream.Str();
    TString formattedCreateQuery;
    NYql::TIssues issues;
    if (!NYdb::NDump::Format(createQuery, formattedCreateQuery, issues)) {
        return TFormatResult(Ydb::StatusIds::INTERNAL_ERROR, issues.ToString());
    }

    auto result = TFormatResult(std::move(formattedCreateQuery));

    return result;
}

void TCreateTableFormatter::Format(const TOlapColumnDescription& olapColumnDesc) {
    Stream << "\t";
    EscapeName(olapColumnDesc.GetName(), Stream);
    Stream << " " << olapColumnDesc.GetType();

    if (olapColumnDesc.GetNotNull()) {
        Stream << " NOT NULL";
    }

    if (olapColumnDesc.HasStorageId() && !olapColumnDesc.GetStorageId().empty()) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Unsupported setting: STORAGE_ID");
    }

    if (olapColumnDesc.HasDataAccessorConstructor()) {
        const auto& dataAccessorConstructor = olapColumnDesc.GetDataAccessorConstructor();
        if (dataAccessorConstructor.GetClassName() == NArrow::NAccessor::TGlobalConst::DictionaryAccessorName) {
            Stream << " ENCODING (DICT)";
        } else if (dataAccessorConstructor.GetClassName() == NArrow::NAccessor::TGlobalConst::PlainDataAccessorName) {
            Stream << " ENCODING (OFF)";
        }
    }

    if (olapColumnDesc.HasSerializer()) {
        Stream << " COMPRESSION (";
        auto compression = olapColumnDesc.GetSerializer();
        if (compression.HasArrowCompression()) {
            if (compression.GetArrowCompression().HasCodec()) {
                Stream << "algorithm=";
                switch (compression.GetArrowCompression().GetCodec()) {
                    case NKikimrSchemeOp::ColumnCodecPlain:
                        Stream << "off";
                        break;
                    case NKikimrSchemeOp::ColumnCodecLZ4:
                        Stream << "lz4";
                        break;
                    case NKikimrSchemeOp::ColumnCodecZSTD:
                        Stream << "zstd";
                        break;
                }
            }
            if (compression.GetArrowCompression().HasLevel()) {
                Stream << ", level=" << compression.GetArrowCompression().GetLevel();
            }
        }
        Stream << ')';
    }
}

TString TCreateTableFormatter::ValueToString(const NKikimrColumnShardColumnDefaults::TColumnDefault& defaultValue) {
    TStringStream stream;
    if (!defaultValue.HasScalar()) {
        return "";
    }

    TGuard<NMiniKQL::TScopedAlloc> guard(Alloc);
    const auto& scalar = defaultValue.GetScalar();
    if (scalar.HasBool()) {
        if (scalar.GetBool() == true) {
            stream << "true";
        } else {
            stream << "false";
        }
    } else if (scalar.HasUint8()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint8, NUdf::TUnboxedValuePod(scalar.GetUint8()));
        Y_ENSURE(str.HasValue(), "Failed to convert Uint8 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasUint16()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint16, NUdf::TUnboxedValuePod(scalar.GetUint16()));
        Y_ENSURE(str.HasValue(), "Failed to convert Uint16 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasUint32()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint32, NUdf::TUnboxedValuePod(scalar.GetUint32()));
        Y_ENSURE(str.HasValue(), "Failed to convert Uint32 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasUint64()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Uint64, NUdf::TUnboxedValuePod(static_cast<ui64>(scalar.GetUint64())));
        Y_ENSURE(str.HasValue(), "Failed to convert Uint64 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasInt8()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int8, NUdf::TUnboxedValuePod(scalar.GetInt8()));
        Y_ENSURE(str.HasValue(), "Failed to convert Int8 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasInt16()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int16, NUdf::TUnboxedValuePod(scalar.GetInt16()));
        Y_ENSURE(str.HasValue(), "Failed to convert Int16 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasInt32()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int32, NUdf::TUnboxedValuePod(scalar.GetInt32()));
        Y_ENSURE(str.HasValue(), "Failed to convert Int32 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasInt64()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Int64, NUdf::TUnboxedValuePod(static_cast<i64>(scalar.GetInt64())));
        Y_ENSURE(str.HasValue(), "Failed to convert Int64 value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasDouble()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Double, NUdf::TUnboxedValuePod(scalar.GetDouble()));
        Y_ENSURE(str.HasValue(), "Failed to convert Double value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasFloat()) {
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Float, NUdf::TUnboxedValuePod(scalar.GetFloat()));
        Y_ENSURE(str.HasValue(), "Failed to convert Float value to string");
        stream << TString(str.AsStringRef());
    } else if (scalar.HasTimestamp()) {
        ui64 value = scalar.GetTimestamp().GetValue();
        arrow::TimeUnit::type unit = arrow::TimeUnit::type(scalar.GetTimestamp().GetUnit());
        switch (unit) {
            case arrow::TimeUnit::SECOND:
                value *= 1000000;
                break;
            case arrow::TimeUnit::MILLI:
                value *= 1000;
                break;
            case arrow::TimeUnit::MICRO:
                break;
            case arrow::TimeUnit::NANO:
                value /= 1000;
                break;
        }
        stream << "TIMESTAMP(";
        const NUdf::TUnboxedValue str = NMiniKQL::ValueToString(NUdf::EDataSlot::Timestamp, NUdf::TUnboxedValuePod(value));
        Y_ENSURE(str.HasValue(), "Failed to convert Timestamp value to string");
        EscapeString(TString(str.AsStringRef()), stream);
        stream << ")";
    } else if (scalar.HasString()) {
        EscapeString(TString(scalar.GetString()), stream);
    } else {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Unsupported type for default value");
    }

    return stream.Str();
}

void TCreateTableFormatter::Format(const NKikimrSchemeOp::TColumnTableSharding& sharding) {
    switch (sharding.GetMethodCase()) {
        case NKikimrSchemeOp::TColumnTableSharding::kHashSharding: {
            const auto& hashSharding = sharding.GetHashSharding();
            Y_ENSURE(!hashSharding.GetColumns().empty(), "Hash sharding has no columns");
            Stream << "PARTITION BY HASH(";
            EscapeName(hashSharding.GetColumns(0), Stream);
            for (int i = 1; i < hashSharding.GetColumns().size(); i++) {
                Stream << ", ";
                EscapeName(hashSharding.GetColumns(i), Stream);
            }
            Stream << ")\n";
            break;
        }
        case NKikimrSchemeOp::TColumnTableSharding::kRandomSharding:
            ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Random sharding is not supported yet.");
        default:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unsupported unit");
    }
}

void TCreateTableFormatter::Format(const NKikimrSchemeOp::TColumnDataLifeCycle& ttlSettings) {
    if (!ttlSettings.HasEnabled()) {
        return;
    }

    const auto& enabled = ttlSettings.GetEnabled();

    if (enabled.HasExpireAfterBytes()) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "TTL by size is not supported.");
    }

    Stream << ",\n";
    Stream << "\tTTL =\n\t  ";
    bool first = true;

    if (!enabled.TiersSize()) {
        Y_ENSURE(enabled.HasExpireAfterSeconds(), "TTL settings must specify ExpireAfterSeconds when no tiers are defined");
        Format(enabled.GetExpireAfterSeconds());
    } else {
        for (const auto& tier : enabled.GetTiers()) {
            if (!first) {
                Stream << ", ";
            }
            switch (tier.GetActionCase()) {
                case NKikimrSchemeOp::TTTLSettings::TTier::ActionCase::kDelete:
                    Format(tier.GetApplyAfterSeconds());
                    break;
                case NKikimrSchemeOp::TTTLSettings::TTier::ActionCase::kEvictToExternalStorage: {
                    const auto& settings = tier.GetEvictToExternalStorage();
                    Format(tier.GetApplyAfterSeconds(), settings.GetStorage(),
                        settings.HasObjectKeyPrefix() ? std::make_optional(settings.GetObjectKeyPrefix()) : std::nullopt);
                    break;
                }
                case NKikimrSchemeOp::TTTLSettings::TTier::ActionCase::ACTION_NOT_SET:
                    ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Undefined tier action");
            }
            first = false;
        }
    }

    Stream << "\n\t  ON " << enabled.GetColumnName();
    switch (enabled.GetColumnUnit()) {
        case NKikimrSchemeOp::TTTLSettings::UNIT_AUTO:
            break;
        case NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS:
            Stream << " AS SECONDS";
            break;
        case NKikimrSchemeOp::TTTLSettings::UNIT_MILLISECONDS:
            Stream << " AS MILLISECONDS";
            break;
        case NKikimrSchemeOp::TTTLSettings::UNIT_MICROSECONDS:
            Stream << " AS MICROSECONDS";
            break;
        case NKikimrSchemeOp::TTTLSettings::UNIT_NANOSECONDS:
            Stream << " AS NANOSECONDS";
            break;
        default:
            ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, "Unsupported unit");
    }
}

void TCreateTableFormatter::FormatAlterColumn(const TString& fullPath, const NKikimrSchemeOp::TOlapColumnDescription& columnDesc) {
    TStringStream paramsStr;
    TString del = "";

    if (columnDesc.HasDefaultValue()) {
        auto defaultValue = ValueToString(columnDesc.GetDefaultValue());
        if (defaultValue) {
            EscapeName("DEFAULT_VALUE", paramsStr);
            paramsStr << "=";
            EscapeValue(defaultValue, paramsStr);
            del = ", ";
        }
    }

    if (columnDesc.HasStorageId() && !columnDesc.GetStorageId().empty()) {
        paramsStr << del;
        EscapeName("STORAGE_ID", paramsStr);
        paramsStr << "=";
        EscapeValue(columnDesc.GetStorageId(), paramsStr);
        del = ", ";
    }

    if (columnDesc.HasDataAccessorConstructor()) {
        const auto& dataAccessorConstructor = columnDesc.GetDataAccessorConstructor();
        if (columnDesc.GetDataAccessorConstructor().HasClassName()
                && !columnDesc.GetDataAccessorConstructor().GetClassName().empty()
                && columnDesc.GetDataAccessorConstructor().GetClassName() == NArrow::NAccessor::TGlobalConst::SubColumnsDataAccessorName) {
            paramsStr << del;
            EscapeName("DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME", paramsStr);
            paramsStr << "=";
            EscapeValue(columnDesc.GetDataAccessorConstructor().GetClassName(), paramsStr);
            del = ", ";
            if (dataAccessorConstructor.HasSubColumns()) {
                const auto& subColumns = dataAccessorConstructor.GetSubColumns();
                if (subColumns.HasSettings()) {
                    const auto& settings = subColumns.GetSettings();
                    if (settings.HasSparsedDetectorKff() && settings.GetSparsedDetectorKff()) {
                        paramsStr << del;
                        EscapeName("SPARSED_DETECTOR_KFF", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetSparsedDetectorKff(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasColumnsLimit() && settings.GetColumnsLimit()) {
                        paramsStr << del;
                        EscapeName("COLUMNS_LIMIT", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetColumnsLimit(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasChunkMemoryLimit() && settings.GetChunkMemoryLimit()) {
                        paramsStr << del;
                        EscapeName("MEM_LIMIT_CHUNK", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetChunkMemoryLimit(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasOthersAllowedFraction() && settings.GetOthersAllowedFraction()) {
                        paramsStr << del;
                        EscapeName("OTHERS_ALLOWED_FRACTION", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetOthersAllowedFraction(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasDictionaryUniqueFraction()) {
                        paramsStr << del;
                        EscapeName("DICTIONARY_UNIQUE_FRACTION", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetDictionaryUniqueFraction(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasEnableNativeColumns()) {
                        paramsStr << del;
                        EscapeName("ENABLE_NATIVE_COLUMNS", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetEnableNativeColumns(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasDenseEncodingVersion()) {
                        paramsStr << del;
                        EscapeName("DENSE_ENCODING_VERSION", paramsStr);
                        paramsStr << "=";
                        EscapeValue(settings.GetDenseEncodingVersion(), paramsStr);
                        del = ", ";
                    }
                    if (settings.HasDataExtractor()) {
                        const auto& dataExtractor = settings.GetDataExtractor();
                        if (dataExtractor.HasClassName() && !dataExtractor.GetClassName().empty()) {
                            paramsStr << del;
                            EscapeName("DATA_EXTRACTOR_CLASS_NAME", paramsStr);
                            paramsStr << "=";
                            EscapeValue(dataExtractor.GetClassName(), paramsStr);
                            del = ", ";
                        }
                        if (dataExtractor.HasJsonScanner()) {
                            const auto& jsonScanner = dataExtractor.GetJsonScanner();
                            paramsStr << del;
                            EscapeName("SCAN_FIRST_LEVEL_ONLY", paramsStr);
                            paramsStr << "=";
                            EscapeValue(jsonScanner.GetFirstLevelOnly(), paramsStr);
                            del = ", ";
                            paramsStr << del;
                            EscapeName("FORCE_SIMD_PARSING", paramsStr);
                            paramsStr << "=";
                            EscapeValue(jsonScanner.GetForceSIMDJsonParsing(), paramsStr);
                            del = ", ";
                        }
                        if (dataExtractor.HasSIMDJsonScanner()) {
                            const auto& simdJsonScanner = dataExtractor.GetSIMDJsonScanner();
                            paramsStr << del;
                            EscapeName("SCAN_FIRST_LEVEL_ONLY", paramsStr);
                            paramsStr << "=";
                            EscapeValue(simdJsonScanner.GetFirstLevelOnly(), paramsStr);
                            del = ", ";
                        }
                    }
                }
            }
        }
    }

    TString params = paramsStr.Str();
    if (params.empty()) {
        return;
    }

    Stream << "ALTER OBJECT ";
    EscapeName(fullPath, Stream);
    Stream << " (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=";
    Stream << columnDesc.GetName();
    Stream << ", ";
    Stream << params;
    Stream << ");";
}

void TCreateTableFormatter::FormatUpsertIndex(const TString& tablePath, const TString& fullPath, const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns, bool enableLocalIndexAsSchemeObject) {

    // When EnableLocalIndexAsSchemeObject is true and the index is a bloom filter or bloom ngram filter,
    // format it inline in CREATE TABLE statement
    if (enableLocalIndexAsSchemeObject) {
        if (indexDesc.HasBloomFilter()) {
            FormatLocalBloomFilterIndex(tablePath, indexDesc, columns);
            return;
        }
        if (indexDesc.HasBloomNGrammFilter()) {
            FormatLocalBloomNgramFilterIndex(tablePath, indexDesc, columns);
            return;
        }
    }

    switch (indexDesc.GetImplementationCase()) {
        case NKikimrSchemeOp::TOlapIndexDescription::kBloomFilter: {
            const auto& bloomFilter = indexDesc.GetBloomFilter();
            Stream << "ALTER OBJECT ";
            EscapeName(fullPath, Stream);
            Stream << " (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=";
            Stream << indexDesc.GetName();
            Stream << ", TYPE=BLOOM_FILTER, ";
            Stream << "FEATURES=";

            NJson::TJsonValue json;

            if (bloomFilter.GetColumnIds().size() != 1) {
                ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
                    TStringBuilder() << "Unsupported number of columns for BLOOM_FILTER index: " << bloomFilter.GetColumnIds().size());
            }
            const auto& columnName = columns.at(bloomFilter.GetColumnIds(0))->GetName();
            json[NIndexParameters::ColumnName] = columnName;

            if (bloomFilter.HasDataExtractor()) {
                const auto& dataExtractor = bloomFilter.GetDataExtractor();
                NJson::TJsonValue jsonDataExtractor;
                jsonDataExtractor["class_name"] = dataExtractor.GetClassName();
                if (dataExtractor.HasSubColumn()) {
                    const auto& subColumn = dataExtractor.GetSubColumn();
                    if (subColumn.HasSubColumnName()) {
                        jsonDataExtractor["sub_column_name"] = subColumn.GetSubColumnName();
                    }
                }
                json["data_extractor"] = std::move(jsonDataExtractor);
            }

            if (bloomFilter.HasBitsStorage()) {
                const auto& bitsStorage = bloomFilter.GetBitsStorage();
                if (bitsStorage.HasClassName() && !bitsStorage.GetClassName().empty()) {
                    json["bits_storage_type"] = bitsStorage.GetClassName();
                }
            }

            if (bloomFilter.HasFalsePositiveProbability()) {
                json[NIndexParameters::FalsePositiveProbability] = bloomFilter.GetFalsePositiveProbability();
            }

            EscapeValue(NJson::WriteJson(json, /*formatOutput*/ false), Stream);
            Stream << ");";
            break;
        }
        case NKikimrSchemeOp::TOlapIndexDescription::kMaxIndex: {
            const auto& maxIndex = indexDesc.GetMaxIndex();
            Stream << "ALTER OBJECT ";
            EscapeName(fullPath, Stream);
            Stream << " (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=";
            Stream << indexDesc.GetName();
            Stream << ", TYPE=MAX, ";
            Stream << "FEATURES=";
            NJson::TJsonValue json;

            if (maxIndex.HasColumnId()) {
                const auto& columnName = columns.at(maxIndex.GetColumnId())->GetName();
                json[NIndexParameters::ColumnName] = columnName;
            } else {
                ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
                    TStringBuilder() << "ColumnId have to be in MAX index description");
            }

            EscapeValue(NJson::WriteJson(json, /*formatOutput*/ false), Stream);
            Stream << ");";
            break;
        }
        case NKikimrSchemeOp::TOlapIndexDescription::kCountMinSketch: {
            const auto& countMinSketch = indexDesc.GetCountMinSketch();
            Stream << "ALTER OBJECT ";
            EscapeName(fullPath, Stream);
            Stream << " (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=";
            Stream << indexDesc.GetName();
            Stream << ", TYPE=COUNT_MIN_SKETCH, ";
            Stream << "FEATURES=";
            NJson::TJsonValue json;
            NJson::TJsonArray jsonColumnNames;
            for (const auto& columnId : countMinSketch.GetColumnIds()) {
                jsonColumnNames.AppendValue(columns.at(columnId)->GetName());
            }
            json["column_names"] = std::move(jsonColumnNames);

            EscapeValue(NJson::WriteJson(json, /*formatOutput*/ false), Stream);
            Stream << ");";
            break;
        }
        case NKikimrSchemeOp::TOlapIndexDescription::kBloomNGrammFilter: {
            const auto& bloomNGrammFilter = indexDesc.GetBloomNGrammFilter();
            Stream << "ALTER OBJECT ";
            EscapeName(fullPath, Stream);
            Stream << " (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=";
            Stream << indexDesc.GetName();
            Stream << ", TYPE=BLOOM_NGRAMM_FILTER, ";
            Stream << "FEATURES=";

            NJson::TJsonValue json;

            if (bloomNGrammFilter.HasColumnId()) {
                const auto& columnName = columns.at(bloomNGrammFilter.GetColumnId())->GetName();
                json[NIndexParameters::ColumnName] = columnName;
            } else {
                ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
                    TStringBuilder() << "ColumnId have to be in BLOOM_NGRAMM_FILTER index description");
            }

            if (bloomNGrammFilter.HasDataExtractor()) {
                const auto& dataExtractor = bloomNGrammFilter.GetDataExtractor();
                NJson::TJsonValue jsonDataExtractor;
                jsonDataExtractor["class_name"] = dataExtractor.GetClassName();
                if (dataExtractor.HasSubColumn()) {
                    const auto& subColumn = dataExtractor.GetSubColumn();
                    if (subColumn.HasSubColumnName()) {
                        jsonDataExtractor["sub_column_name"] = subColumn.GetSubColumnName();
                    }
                }
                json["data_extractor"] = std::move(jsonDataExtractor);
            }

            if (bloomNGrammFilter.HasBitsStorage()) {
                const auto& bitsStorage = bloomNGrammFilter.GetBitsStorage();
                if (bitsStorage.HasClassName() && !bitsStorage.GetClassName().empty()) {
                    json["bits_storage_type"] = bitsStorage.GetClassName();
                }
            }

            if (bloomNGrammFilter.HasNGrammSize()) {
                json[NIndexParameters::NGrammSize] = bloomNGrammFilter.GetNGrammSize();
            }

            if (bloomNGrammFilter.HasFalsePositiveProbability()) {
                json[NIndexParameters::FalsePositiveProbability] = bloomNGrammFilter.GetFalsePositiveProbability();
            }

            if (bloomNGrammFilter.HasCaseSensitive()) {
                json[NIndexParameters::CaseSensitive] = bloomNGrammFilter.GetCaseSensitive();
            }

            EscapeValue(NJson::WriteJson(json, /*formatOutput*/ false), Stream);
            Stream << ");";
            break;
        }
        case NKikimrSchemeOp::TOlapIndexDescription::kMinMaxIndex: {
            const auto& minMaxIndex = indexDesc.GetMinMaxIndex();
            auto columnIdFieldName= minMaxIndex.GetDescriptor()->FindFieldByNumber(TMinMaxIndex::kColumnIdFieldNumber)->full_name();
            if (!minMaxIndex.HasColumnId()) {
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() << columnIdFieldName <<" must be filled in " << minMaxIndex.GetTypeName() << " proto");
            }
            auto columnNameIt = columns.find(minMaxIndex.GetColumnId());
            if (columnNameIt == columns.end()) {
                ythrow TFormatFail(Ydb::StatusIds::INTERNAL_ERROR, TStringBuilder() << "column id(" << minMaxIndex.GetDescriptor()->FindFieldByNumber(TMinMaxIndex::kColumnIdFieldNumber)->full_name() << ") is not present in table description ");
            }
            Stream << "ALTER TABLE ";
            EscapeName(fullPath, Stream);
            Stream << "\nADD INDEX ";
            EscapeName(indexDesc.GetName(), Stream);
            Stream << " LOCAL USING min_max ON (";
            EscapeName(columnNameIt->second->GetName(), Stream);
            Stream << ");";
            break;
        }
        default: {
            ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            TStringBuilder() << "Unsupported OLAP index implementation for index " << indexDesc.GetName());
        }
    }
}

void TCreateTableFormatter::FormatUpsertOptions(const TString& fullPath, const NKikimrSchemeOp::TColumnTableSchemeOptions& options) {
    TStringStream paramsStr;
    TString del = "";

    if (options.GetSchemeNeedActualization()) {
        paramsStr << del;
        EscapeName("SCHEME_NEED_ACTUALIZATION", paramsStr);
        paramsStr << "=";
        EscapeValue(options.GetSchemeNeedActualization(), paramsStr);
        del = ", ";
    }
    if (options.HasInsertOptions()) {
        const auto& insertOptions = options.GetInsertOptions();
        if (insertOptions.HasBuildIndexesEnabled()) {
            paramsStr << del;
            EscapeName("INSERT_OPTIONS.BUILD_INDEXES_ENABLED", paramsStr);
            paramsStr << "=";
            EscapeValue(insertOptions.GetBuildIndexesEnabled(), paramsStr);
            del = ", ";
        }
        if (insertOptions.HasBuildIndexesMinBlobBytes()) {
            paramsStr << del;
            EscapeName("INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES", paramsStr);
            paramsStr << "=";
            EscapeValue(insertOptions.GetBuildIndexesMinBlobBytes(), paramsStr);
            del = ", ";
        }
    }
    if (options.HasScanReaderPolicyName() && !options.GetScanReaderPolicyName().empty()) {
        paramsStr << del;
        EscapeName("SCAN_READER_POLICY_NAME", paramsStr);
        paramsStr << "=";
        EscapeString(options.GetScanReaderPolicyName(), paramsStr);
        del = ", ";
    }
    if (options.HasDeduplicationEnabled()) {
        paramsStr << del;
        EscapeName("DEDUPLICATION_ENABLED", paramsStr);
        paramsStr << "=";
        EscapeValue(options.GetDeduplicationEnabled(), paramsStr);
        del = ", ";
    }
    if (options.HasCacheBlobsAfterWrite()) {
        paramsStr << del;
        EscapeName("CACHE_BLOBS_AFTER_WRITE", paramsStr);
        paramsStr << "=";
        EscapeValue(options.GetCacheBlobsAfterWrite(), paramsStr);
        del = ", ";
    }
    if (options.HasCompactionPlannerConstructor()) {
        const auto& compactionPlannerConstructor = options.GetCompactionPlannerConstructor();
        if (compactionPlannerConstructor.HasClassName() && !compactionPlannerConstructor.GetClassName().empty()) {
            paramsStr << del;
            EscapeName("COMPACTION_PLANNER.CLASS_NAME", paramsStr);
            paramsStr << "=";
            EscapeString(compactionPlannerConstructor.GetClassName(), paramsStr);
            del = ", ";
            switch (compactionPlannerConstructor.GetImplementationCase()) {
                case NKikimrSchemeOp::TCompactionPlannerConstructorContainer::kLBuckets: {
                    break;
                }
                case NKikimrSchemeOp::TCompactionPlannerConstructorContainer::kSBuckets: {
                    ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED, "Unsupported setting for s-buckets: COMPACTION_PLANNER.FEATURES");
                }
                case NKikimrSchemeOp::TCompactionPlannerConstructorContainer::kLCBuckets: {
                    const auto& lcBuckets = compactionPlannerConstructor.GetLCBuckets();
                    if (lcBuckets.GetLevels().empty()) {
                        break;
                    }
                    paramsStr << del;
                    EscapeName("COMPACTION_PLANNER.FEATURES", paramsStr);
                    paramsStr << "=";
                    NJson::TJsonValue json;
                    json["levels"] = NJson::TJsonArray();
                    auto& levels = json["levels"];
                    for (const auto& level: lcBuckets.GetLevels()) {
                        NJson::TJsonValue jsonLevel;
                        jsonLevel["class_name"] = level.GetClassName();
                        switch (level.GetImplementationCase()) {
                            case NKikimrSchemeOp::TCompactionLevelConstructorContainer::kZeroLevel:{
                                const auto& zeroLevel = level.GetZeroLevel();
                                if (zeroLevel.HasPortionsCountAvailable()) {
                                    jsonLevel["portions_count_available"] = zeroLevel.GetPortionsCountAvailable();
                                }
                                if (zeroLevel.HasPortionsLiveDurationSeconds()) {
                                    jsonLevel["portions_live_duration"] = TDuration::Seconds(zeroLevel.GetPortionsLiveDurationSeconds()).ToString();
                                }
                                if (zeroLevel.HasExpectedBlobsSize()) {
                                    jsonLevel["expected_blobs_size"] = zeroLevel.GetExpectedBlobsSize();
                                }
                                if (zeroLevel.HasPortionsCountLimit()) {
                                    jsonLevel["portions_count_limit"] = zeroLevel.GetPortionsCountLimit();
                                }
                                if (zeroLevel.HasCompactAtLevel()) {
                                    jsonLevel["compact_at_level"] = zeroLevel.GetCompactAtLevel();
                                }
                                if (zeroLevel.HasSkipLevelMinBlobSize()) {
                                    jsonLevel["skip_level_min_blob_size"] = zeroLevel.GetSkipLevelMinBlobSize();
                                }
                                break;
                            }
                            case NKikimrSchemeOp::TCompactionLevelConstructorContainer::kOneLayer: {
                                const auto& oneLayer = level.GetOneLayer();
                                if (oneLayer.HasBytesLimitFraction()) {
                                    jsonLevel["bytes_limit_fraction"] = oneLayer.GetBytesLimitFraction();
                                }
                                if (oneLayer.HasExpectedPortionSize()) {
                                    jsonLevel["expected_portion_size"] = oneLayer.GetExpectedPortionSize();
                                }
                                break;
                            }
                            default:break;
                        }
                        levels.AppendValue(std::move(jsonLevel));
                    }
                    EscapeValue(NJson::WriteJson(json, /*formatOutput*/ false), paramsStr);
                    del = ", ";
                    break;
                }
                default: break;
            }
        }
    }
    if (options.HasMetadataManagerConstructor()) {
        const auto& metadataManagerConstructor = options.GetMetadataManagerConstructor();
        if (metadataManagerConstructor.HasClassName() && !metadataManagerConstructor.GetClassName().empty()) {
            paramsStr << del;
            EscapeName("METADATA_MEMORY_MANAGER.CLASS_NAME", paramsStr);
            paramsStr << "=";
            EscapeString(metadataManagerConstructor.GetClassName(), paramsStr);
            del = ", ";
        }
        if (metadataManagerConstructor.HasLocalDB()) {
            const auto& localDB = metadataManagerConstructor.GetLocalDB();
            NJson::TJsonValue jsonLocalDB;
            if (localDB.HasMemoryCacheSize()) {
                jsonLocalDB["memory_cache_size"] = localDB.GetMemoryCacheSize();
            }
            if (localDB.HasFetchOnStart()) {
                jsonLocalDB["fetch_on_start"] = localDB.GetFetchOnStart();
            }
            paramsStr << del;
            EscapeName("METADATA_MEMORY_MANAGER.FEATURES", paramsStr);
            paramsStr << "=";
            EscapeValue(NJson::WriteJson(jsonLocalDB, /*formatOutput*/ false), paramsStr);
            del = ", ";
        }
    }

    TString params = paramsStr.Str();
    if (params.empty()) {
        return;
    }

    Stream << "ALTER OBJECT ";
    EscapeName(fullPath, Stream);
    Stream << " (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, ";
    Stream << params;
    Stream << ");";
}

void TCreateTableFormatter::FormatLocalBloomFilterIndex(const TString& fullPath, const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns) {
    const auto& bloomFilter = indexDesc.GetBloomFilter();

    Stream << "\n\nALTER TABLE ";
    EscapeName(fullPath, Stream);
    Stream << " ADD INDEX ";
    EscapeName(indexDesc.GetName(), Stream);
    Stream << " LOCAL USING bloom_filter ON (";

    // ColumnTable bloom filters can only have a single column
    if (bloomFilter.GetColumnIds().size() != 1) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            TStringBuilder() << "Unsupported number of columns for BLOOM_FILTER index: " << bloomFilter.GetColumnIds().size());
    }

    const auto& columnName = columns.at(bloomFilter.GetColumnIds(0))->GetName();
    EscapeName(columnName, Stream);
    Stream << ")";

    // Add WITH clause for false_positive_probability if it's not the default
    if (bloomFilter.HasFalsePositiveProbability()) {
        double fpp = bloomFilter.GetFalsePositiveProbability();
        // Default is 0.1, only output if different
        if (fpp != 0.1) {
            Stream << " WITH (false_positive_probability=" << fpp << ")";
        }
    }

    Stream << ";";
}

void TCreateTableFormatter::FormatLocalBloomFilterIndexInline(const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns) {
    const auto& bloomFilter = indexDesc.GetBloomFilter();

    Stream << "\tINDEX ";
    EscapeName(indexDesc.GetName(), Stream);
    Stream << " LOCAL USING bloom_filter ON (";

    // ColumnTable bloom filters can only have a single column
    if (bloomFilter.GetColumnIds().size() != 1) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            TStringBuilder() << "Unsupported number of columns for BLOOM_FILTER index: " << bloomFilter.GetColumnIds().size());
    }

    const auto& columnName = columns.at(bloomFilter.GetColumnIds(0))->GetName();
    EscapeName(columnName, Stream);
    Stream << ")";

    // Add WITH clause for false_positive_probability if it's not the default
    if (bloomFilter.HasFalsePositiveProbability()) {
        double fpp = bloomFilter.GetFalsePositiveProbability();
        // Default is 0.1, only output if different
        if (fpp != 0.1) {
            Stream << " WITH (false_positive_probability=" << fpp << ")";
        }
    }
}

void TCreateTableFormatter::FormatLocalBloomNgramFilterIndex(const TString& tablePath, const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns) {
    const auto& bloomNGrammFilter = indexDesc.GetBloomNGrammFilter();

    Stream << "\n\nALTER TABLE ";
    EscapeName(tablePath, Stream);
    Stream << " ADD INDEX ";
    EscapeName(indexDesc.GetName(), Stream);
    Stream << " LOCAL USING bloom_ngram_filter ON (";

    if (!bloomNGrammFilter.HasColumnId()) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            "ColumnId have to be in BLOOM_NGRAMM_FILTER index description");
    }

    const auto& columnName = columns.at(bloomNGrammFilter.GetColumnId())->GetName();
    EscapeName(columnName, Stream);
    Stream << ")";

    // Build WITH clause parameters
    bool hasParams = false;
    TStringStream params;

    if (bloomNGrammFilter.HasNGrammSize()) {
        params << "ngram_size=" << bloomNGrammFilter.GetNGrammSize();
        hasParams = true;
    }

    if (bloomNGrammFilter.HasFalsePositiveProbability()) {
        if (hasParams) {
            params << ", ";
        }
        params << "false_positive_probability=" << bloomNGrammFilter.GetFalsePositiveProbability();
        hasParams = true;
    }

    if (bloomNGrammFilter.HasCaseSensitive() && !bloomNGrammFilter.GetCaseSensitive()) {
        if (hasParams) {
            params << ", ";
        }
        params << "case_sensitive=FALSE";
        hasParams = true;
    }

    if (hasParams) {
        Stream << " WITH (" << params.Str() << ")";
    }

    Stream << ";";
}

void TCreateTableFormatter::FormatLocalBloomNgramFilterIndexInline(const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns) {
    const auto& bloomNGrammFilter = indexDesc.GetBloomNGrammFilter();

    Stream << "\tINDEX ";
    EscapeName(indexDesc.GetName(), Stream);
    Stream << " LOCAL USING bloom_ngram_filter ON (";

    if (!bloomNGrammFilter.HasColumnId()) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            "ColumnId have to be in BLOOM_NGRAMM_FILTER index description");
    }

    const auto& columnName = columns.at(bloomNGrammFilter.GetColumnId())->GetName();
    EscapeName(columnName, Stream);
    Stream << ")";

    // Build WITH clause parameters
    bool hasParams = false;
    TStringStream params;

    if (bloomNGrammFilter.HasNGrammSize()) {
        params << "ngram_size=" << bloomNGrammFilter.GetNGrammSize();
        hasParams = true;
    }

    if (bloomNGrammFilter.HasFalsePositiveProbability()) {
        if (hasParams) {
            params << ", ";
        }
        params << "false_positive_probability=" << bloomNGrammFilter.GetFalsePositiveProbability();
        hasParams = true;
    }

    if (bloomNGrammFilter.HasCaseSensitive() && !bloomNGrammFilter.GetCaseSensitive()) {
        if (hasParams) {
            params << ", ";
        }
        params << "case_sensitive=FALSE";
        hasParams = true;
    }

    if (hasParams) {
        Stream << " WITH (" << params.Str() << ")";
    }
}

void TCreateTableFormatter::FormatLocalMinMaxIndexInline(const NKikimrSchemeOp::TOlapIndexDescription& indexDesc,
        const std::map<ui32, const TOlapColumnDescription*>& columns) {
    const auto& min_max = indexDesc.GetMinMaxIndex();

    Stream << "\tINDEX ";
    EscapeName(indexDesc.GetName(), Stream);
    Stream << " LOCAL USING min_max ON (";

    if (!min_max.HasColumnId()) {
        ythrow TFormatFail(Ydb::StatusIds::UNSUPPORTED,
            "ColumnId have to be in MIN_MAX index description");
    }

    const auto& columnName = columns.at(min_max.GetColumnId())->GetName();
    EscapeName(columnName, Stream);
    Stream << ")";
}

} // NSysView
} // NKikimr
