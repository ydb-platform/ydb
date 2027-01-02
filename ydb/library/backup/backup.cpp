#include "backup.h"
#include "backup_impl.h"
#include "db_iterator.h"
#include "util.h"

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/draft/ydb_view.pb.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/lib/ydb_cli/common/normalize_path.h>
#include <ydb/public/lib/ydb_cli/common/recursive_remove.h>
#include <ydb/public/lib/ydb_cli/common/retry_func.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_data_source_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/external_table_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/replication_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/streaming_query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/util.h>
#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_view.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/rate_limiter/rate_limiter.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <yql/essentials/sql/v1/format/sql_format.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/regex/pcre/regexp.h>
#include <library/cpp/string_utils/quote/quote.h>

#include <util/datetime/base.h>
#include <util/folder/dirut.h>
#include <util/folder/path.h>
#include <util/folder/pathsplit.h>
#include <util/generic/ptr.h>
#include <util/generic/scope.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/stream/format.h>
#include <util/stream/mem.h>
#include <util/stream/null.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/system/file.h>
#include <util/system/fs.h>

#include <algorithm>

namespace NYdb::NBackup {

static constexpr size_t IO_BUFFER_SIZE = 2 << 20; // 2 MiB
static constexpr i64 FILE_SPLIT_THRESHOLD = 128 << 20; // 128 MiB
static constexpr i64 READ_TABLE_RETRIES = 100;
static const std::string ATTR_ASYNC_REPLICATION = "__async_replication";
static const std::string ATTR_ASYNC_REPLICA = "__async_replica";
// Explicit backup exclusion for scheme objects; independent of the
// replication markers above. Directories do not support this attribute.
static const std::string ATTR_OMIT_BACKUP = "__omit_backup";

////////////////////////////////////////////////////////////////////////////////
//                               Util
////////////////////////////////////////////////////////////////////////////////

void TYdbErrorException::LogToStderr() const {
    Cerr << Status;
}

template <typename TAttributes>
static bool IsOmittedFromBackup(const TAttributes& attributes) {
    const auto it = attributes.find(ATTR_OMIT_BACKUP);
    return it != attributes.end() && it->second == "true";
}

static void VerifyStatus(TStatus status, const TString& explain = {}) {
    if (status.IsSuccess()) {
        if (status.GetIssues()) {
            LOG_D(status);
        }
    } else {
        if (explain) {
            LOG_E(explain << ": " << status.GetIssues().ToOneLineString());
        }
        throw TYdbErrorException(status) << explain;
    }
}

class TSkipException: public yexception {
};

static void VerifyStatusOrSkip(TStatus status, const TString& explain = {}) {
    if (status.GetStatus() == EStatus::CLIENT_CALL_UNIMPLEMENTED) {
        LOG_D(explain << '\n' << status);
        throw TSkipException() << explain;
    } else {
        VerifyStatus(status, explain);
    }
}

static TString JoinDatabasePath(const TString& basePath, const TString& path) {
    if (basePath.empty()) {
        return path;
    } else if (path == "/") {
        return basePath;
    } else if (basePath == "/") {
        return path.StartsWith('/') ? path : basePath + path;
    } else {
        TPathSplitUnix prefixPathSplit(basePath);
        prefixPathSplit.AppendComponent(path);

        return prefixPathSplit.Reconstruct();
    }
}

static TString CreateDataFileName(ui32 i) {
    return Sprintf("data_%02d.csv", i);
}

static TString CreateTemporalBackupName() {
    return "backup_" + TInstant::Now().FormatLocalTime("%Y%m%dT%H%M%S"); // YYYYMMDDThhmmss
}

////////////////////////////////////////////////////////////////////////////////
//                               Backup
////////////////////////////////////////////////////////////////////////////////

#define CASE_PRINT_PRIMITIVE_TYPE(out, type)        \
case EPrimitiveType::type:                          \
    out << parser.Get##type();                      \
    break;

#define CASE_PRINT_PRIMITIVE_STRING_TYPE(out, type) \
case EPrimitiveType::type: {                        \
        auto str = TString{parser.Get##type()};           \
        CGIEscape(str);                             \
        out << '"' << str << '"';                   \
    }                                               \
    break;

void PrintPrimitive(IOutputStream& out, const TValueParser& parser) {
    switch(parser.GetPrimitiveType()) {
        CASE_PRINT_PRIMITIVE_TYPE(out, Bool);
        case EPrimitiveType::Int8:
            out << (i32)parser.GetInt8();
            break;
        case EPrimitiveType::Uint8:
            out << (ui32)parser.GetUint8();
            break;
        CASE_PRINT_PRIMITIVE_TYPE(out, Int16);
        CASE_PRINT_PRIMITIVE_TYPE(out, Uint16);
        CASE_PRINT_PRIMITIVE_TYPE(out, Int32);
        CASE_PRINT_PRIMITIVE_TYPE(out, Uint32);
        CASE_PRINT_PRIMITIVE_TYPE(out, Int64);
        CASE_PRINT_PRIMITIVE_TYPE(out, Uint64);
        CASE_PRINT_PRIMITIVE_TYPE(out, Float);
        CASE_PRINT_PRIMITIVE_TYPE(out, Double);
        CASE_PRINT_PRIMITIVE_TYPE(out, DyNumber);
        CASE_PRINT_PRIMITIVE_TYPE(out, Date);
        CASE_PRINT_PRIMITIVE_TYPE(out, Datetime);
        CASE_PRINT_PRIMITIVE_TYPE(out, Timestamp);
        CASE_PRINT_PRIMITIVE_TYPE(out, Interval);
        case EPrimitiveType::Date32:
            out << parser.GetDate32().time_since_epoch().count();
            break;
        case EPrimitiveType::Datetime64:
            out << parser.GetDatetime64().time_since_epoch().count();
            break;
        case EPrimitiveType::Timestamp64:
            out << parser.GetTimestamp64().time_since_epoch().count();
            break;
        case EPrimitiveType::Interval64:
            out << parser.GetInterval64().count();
            break;
        CASE_PRINT_PRIMITIVE_TYPE(out, Uuid);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, TzDate);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, TzDatetime);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, TzTimestamp);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, String);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, Utf8);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, Yson);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, Json);
        CASE_PRINT_PRIMITIVE_STRING_TYPE(out, JsonDocument);
        default:
            Y_ABORT("Unsupported type");
    }
}
#undef CASE_PRINT_PRIMITIVE_STRING_TYPE
#undef CASE_PRINT_PRIMITIVE_TYPE

void PrintValue(IOutputStream& out, TValueParser& parser) {
    switch (parser.GetKind()) {
        case TTypeParser::ETypeKind::Primitive:
            PrintPrimitive(out, parser);
            break;

        case TTypeParser::ETypeKind::Decimal: {
            auto decimal = parser.GetDecimal();
            out << decimal.ToString();
            break;
        }

        case TTypeParser::ETypeKind::Optional:
            parser.OpenOptional();
            if (parser.IsNull()) {
                out << "null";
            } else {
                PrintValue(out, parser);
            }
            parser.CloseOptional();
            break;

        case TTypeParser::ETypeKind::Void:
            out << "Void"sv;
            break;

        case TTypeParser::ETypeKind::List:
            /* fallthrough */
        case TTypeParser::ETypeKind::Tuple:
            /* fallthrough */
        case TTypeParser::ETypeKind::Struct:
            /* fallthrough */
        case TTypeParser::ETypeKind::Dict:
            /* fallthrough */
        case TTypeParser::ETypeKind::Variant:
            Y_ENSURE(false, TStringBuilder() << "This typeKind is not supported for backup now,"
                    " kind: " << parser.GetKind());
            break;

        default:
            ThrowFatalError(TStringBuilder()
                << "Unexpected type kind: " << parser.GetKind());
    }
}

TMaybe<TValue> ProcessResultSet(TStringStream& ss,
        TResultSetParser& resultSetParser, TFile* dataFile, const NTable::TTableDescription* desc) {
    TMaybe<TValue> lastReadPK;

    TStackVec<TValueParser*, 32> colParsers;
    if (desc) {
        Y_ENSURE(resultSetParser.ColumnsCount() == desc->GetColumns().size(), "resultSet got from ReadTable has "
                "number of columns differing from DescribeTable");
        for (const auto& col : desc->GetColumns()) {
            colParsers.push_back(&resultSetParser.ColumnParser(col.Name));
        }
    } else {
        for (ui32 i = 0; i < resultSetParser.ColumnsCount(); ++i) {
            colParsers.push_back(&resultSetParser.ColumnParser(i));
        }
    }
    while (resultSetParser.TryNextRow()) {
        bool needsComma = false;
        for (auto* parser : colParsers) {
            if (needsComma) {
                ss << ",";
            } else {
                needsComma = true;
            }
            PrintValue(ss, *parser);
        }
        ss << "\n";
        if (dataFile && ss.Size() > IO_BUFFER_SIZE / 2) {
            dataFile->Write(ss.Data(), ss.Size());
            ss.Clear();
        }
        if (desc) {
            TValueBuilder value;
            value.BeginTuple();
            for (const auto& col : desc->GetPrimaryKeyColumns()) {
                value.AddElement(resultSetParser.GetValue(col));
            }
            value.EndTuple();
            lastReadPK = value.Build();
        }
    }
    return lastReadPK;
}

static void Flush(TFile& tmpFile, TStringStream& ss, TMaybe<TValue>& lastWrittenPK, const TMaybe<TValue>& lastReadPK) {
    tmpFile.Write(ss.Data(), ss.Size());
    ss.Clear();

    if (lastReadPK) {
        lastWrittenPK = *lastReadPK;
    }
}

static void CloseAndRename(TFile& tmpFile, const TFsPath& fileName) {
    tmpFile.Close();

    LOG_D("Write data into " << fileName.GetPath().Quote());
    TFsPath(tmpFile.GetName()).RenameTo(fileName);
}

TMaybe<TValue> TryReadTable(TDriver driver, const NTable::TTableDescription& desc, const TString& fullTablePath,
        const TFsPath& folderPath, TMaybe<TValue> lastWrittenPK, ui32 *fileCounter, bool ordered)
{
    TMaybe<NTable::TTablePartIterator> iter;
    auto readTableJob = [fullTablePath, &lastWrittenPK, &iter, &ordered](NTable::TSession session) -> TStatus {
        NTable::TReadTableSettings settings;
        if (lastWrittenPK) {
            settings.From(NTable::TKeyBound::Exclusive(*lastWrittenPK));
        }
        if (ordered) {
            settings.Ordered();
        }
        auto result = session.ReadTable(fullTablePath, settings).ExtractValueSync();
        if (result.IsSuccess()) {
            iter = result;
        }
        VerifyStatus(result, TStringBuilder() << "Read table " << fullTablePath.Quote() << " failed");
        return result;
    };

    NTable::TTableClient client(driver);
    TStatus status = client.RetryOperationSync(readTableJob, NTable::TRetryOperationSettings().MaxRetries(1));
    VerifyStatus(status);

    {
        auto resultSetStreamPart = iter->ReadNext().ExtractValueSync();
        if (!resultSetStreamPart.IsSuccess() && resultSetStreamPart.EOS()) {
            // Table is empty, so create empty data file
            TFile dataFile(folderPath.Child(CreateDataFileName((*fileCounter)++)), CreateAlways | WrOnly);
            return {};
        }
        VerifyStatus(resultSetStreamPart, TStringBuilder() << "Read next part of " << fullTablePath.Quote() << " failed");
        TResultSet resultSetCurrent = resultSetStreamPart.ExtractPart();

        auto tmpFile = TFile(folderPath.Child(NDump::NFiles::IncompleteData().FileName), CreateAlways | WrOnly);
        TStringStream ss;
        ss.Reserve(IO_BUFFER_SIZE);

        TMaybe<TValue> lastReadPK;

        while (true) {
            NTable::TAsyncSimpleStreamPart<TResultSet> nextResult;
            if (resultSetCurrent.Truncated()) {
                nextResult = iter->ReadNext();
            }
            auto resultSetParser = TResultSetParser(resultSetCurrent);
            lastReadPK = ProcessResultSet(ss, resultSetParser, &tmpFile, &desc);

            // Next
            if (resultSetCurrent.Truncated()) {
                auto resultSetStreamPart = nextResult.ExtractValueSync();
                if (!resultSetStreamPart.IsSuccess()) {
                    if (resultSetStreamPart.EOS()) {
                        break;
                    } else {
                        LOG_D("Stream was closed unexpectedly: " << resultSetStreamPart.GetIssues().ToOneLineString());
                        if (ss.Data()) {
                            Flush(tmpFile, ss, lastWrittenPK, lastReadPK);
                        }
                        CloseAndRename(tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
                        return lastWrittenPK;
                    }
                }
                resultSetCurrent = resultSetStreamPart.ExtractPart();
            } else {
                break;
            }
            if (ss.Size() > IO_BUFFER_SIZE) {
                Flush(tmpFile, ss, lastWrittenPK, lastReadPK);
            }
            if (tmpFile.GetLength() > FILE_SPLIT_THRESHOLD) {
                CloseAndRename(tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
                tmpFile = TFile(folderPath.Child(NDump::NFiles::IncompleteData().FileName), CreateAlways | WrOnly);
            }
        }
        Flush(tmpFile, ss, lastWrittenPK, lastReadPK);
        CloseAndRename(tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
    }

    return {};
}

void ReadTable(TDriver driver, const NTable::TTableDescription& desc, const TString& fullTablePath,
        const TFsPath& folderPath, bool ordered) {
    LOG_D("Read table " << fullTablePath.Quote());

    TMaybe<TValue> lastWrittenPK;

    i64 retries = READ_TABLE_RETRIES;
    ui32 fileCounter = 0;
    do {
        lastWrittenPK = TryReadTable(driver, desc, fullTablePath, folderPath, lastWrittenPK, &fileCounter, ordered);
        if (lastWrittenPK && retries) {
            LOG_D("Retry read table from key: " << TString{FormatValueYson(*lastWrittenPK)}.Quote());
        }
    } while (lastWrittenPK && retries--);

    Y_ENSURE(!lastWrittenPK, "For table " << fullTablePath.Quote() << " ReadTable hasn't finished successfully after "
            << READ_TABLE_RETRIES << " retries");
}

bool IsUnknownOlapSortedReadPragma(TStringBuf issues) {
    TString lower(issues);
    lower.to_lower();
    return lower.Contains("optenableolapsortedread") && lower.Contains("unknown setting");
}

namespace {

// Asks the server once whether column-table reads can use OptEnableOlapSortedRead.
// The answer is cached for the whole folder dump: one probe covers every column table.
bool EnableOlapSortedRead(const TDriver& driver, TMaybe<bool>& cached) {
    if (cached.Defined()) {
        return *cached;
    }

    NQuery::TQueryClient client(driver);
    const TString query = TString(OlapSortedReadPragmaSql) + "SELECT 1;";
    const auto tx = NQuery::TTxControl::BeginTx(NQuery::TTxSettings::SerializableRW()).CommitTx();
    const auto result = client.ExecuteQuery(
        query,
        tx,
        NQuery::TExecuteQuerySettings().Syntax(NQuery::ESyntax::YqlV1)
    ).GetValueSync();
    if (result.IsSuccess()) {
        LOG_I("Server supports PRAGMA kikimr.OptEnableOlapSortedRead; column tables will be read in primary key order");
        cached = true;
        return true;
    }

    const auto issues = result.GetIssues().ToOneLineString();
    if (IsUnknownOlapSortedReadPragma(TStringBuf(issues.data(), issues.size()))) {
        LOG_W("Server does not support PRAGMA kikimr.OptEnableOlapSortedRead; "
            "column table dump will order rows in memory and may fail on large tables");
        cached = false;
        return false;
    }

    VerifyStatus(result, "Check PRAGMA kikimr.OptEnableOlapSortedRead support");
    cached = false;
    return false;
}

// Column names come from DescribeTable, i.e. from the real schema, not from user input.
// SchemeShard's IsValidColumnName restricts them to [A-Za-z0-9_-], so they can never contain
// a backtick and this substitution is safe from injection.
TString BuildQuotedIdentifierList(const std::vector<std::string>& names) {
    TVector<TString> quoted;
    quoted.reserve(names.size());
    for (const auto& name : names) {
        quoted.push_back(TStringBuilder() << '`' << name << '`');
    }
    return JoinSeq(", ", quoted);
}

// Which cells of the saved key tuple are NULL.
std::vector<bool> NullCellsOf(const TValue& key) {
    std::vector<bool> result;
    TValueParser parser(key);
    parser.OpenTuple();
    while (parser.TryNextElement()) {
        bool isNull = false;
        if (parser.GetKind() == TTypeParser::ETypeKind::Optional) {
            parser.OpenOptional();
            isNull = parser.IsNull();
            parser.CloseOptional();
        }
        result.push_back(isNull);
    }
    parser.CloseTuple();
    return result;
}

// Builds the "key > $pk" condition for resuming a read after a saved key with NULL cells, where $pk is the saved
// key tuple. NULL is the smallest value, the same as in ORDER BY. A plain tuple comparison "(k0, k1) > $pk" evaluates
// to NULL as soon as a compared cell on either side is NULL, and WHERE drops such rows: a retry that resumed after
// such a key would silently skip the rest of the table. So the comparison is expanded by hand, and since the saved
// cells are known here, each one gets a plain comparison or a NULL test (KQP turns both into key ranges):
//   gt(k, p) = k > $pk.i      or, for a NULL cell,  k IS NOT NULL
//   eq(k, p) = k = $pk.i      or, for a NULL cell,  k IS NULL
//   key > $pk = gt(k0, p0) OR (eq(k0, p0) AND gt(k1, p1)) OR (eq(k0, p0) AND eq(k1, p1) AND gt(k2, p2)) ...
// A NULL cell of the row makes "k > p" and "k = p" NULL, which WHERE treats as false: correct, since NULL is neither
// greater than nor equal to a non-NULL saved cell.
TString BuildResumeCondition(const std::vector<std::string>& pkColumns, const std::vector<bool>& savedCellIsNull) {
    Y_ENSURE(pkColumns.size() == savedCellIsNull.size());
    TVector<TString> alternatives;
    TVector<TString> equalPrefix;
    for (size_t i = 0; i < pkColumns.size(); ++i) {
        const TString column = TStringBuilder() << '`' << pkColumns[i] << '`';
        const TString saved = TStringBuilder() << "$pk." << i;
        TVector<TString> conditions = equalPrefix;
        if (savedCellIsNull[i]) {
            conditions.push_back(TStringBuilder() << column << " IS NOT NULL");
            equalPrefix.push_back(TStringBuilder() << column << " IS NULL");
        } else {
            conditions.push_back(TStringBuilder() << column << " > " << saved);
            equalPrefix.push_back(TStringBuilder() << column << " = " << saved);
        }
        alternatives.push_back(TStringBuilder() << '(' << JoinSeq(" AND ", conditions) << ')');
    }
    return JoinSeq(" OR ", alternatives);
}

} // anonymous namespace

std::pair<TString, TParams> BuildSelectQueryAndParams(const NTable::TTableDescription& desc,
        const TString& fullTablePath, TMaybe<TValue> lastWrittenPK, bool enableOlapSortedRead)
{
    TParamsBuilder paramsBuilder;
    TStringStream query;

    // Sorted OLAP reads merge per-shard streams in PK order instead of buffering a full sort.
    const bool orderByPk = !desc.GetPrimaryKeyColumns().empty();
    if (enableOlapSortedRead && orderByPk) {
        query << OlapSortedReadPragmaSql;
    }

    if (lastWrittenPK) {
        query << "DECLARE $pk AS " << FormatType(lastWrittenPK->GetType()) << ";\n";
        paramsBuilder.AddParam("$pk", *lastWrittenPK);
    }

    std::vector<std::string> columnNames;
    columnNames.reserve(desc.GetColumns().size());
    for (const auto& col : desc.GetColumns()) {
        columnNames.push_back(col.Name);
    }

    const auto quotedPkList = BuildQuotedIdentifierList(desc.GetPrimaryKeyColumns());
    query << "SELECT " << BuildQuotedIdentifierList(columnNames)
        << " FROM `" << fullTablePath << '`';
    if (lastWrittenPK) {
        const auto& pkColumns = desc.GetPrimaryKeyColumns();
        const auto nullCells = NullCellsOf(*lastWrittenPK);
        Y_ENSURE(nullCells.size() == pkColumns.size());
        const bool hasNullCell = std::find(nullCells.begin(), nullCells.end(), true) != nullCells.end();
        if (pkColumns.size() > 1 && !hasNullCell) {
            // the usual case: a tuple comparison, which KQP turns into a key range
            query << " WHERE (" << quotedPkList << ") > $pk";
        } else {
            // A saved key with NULL cells needs the comparison expanded per column, see BuildResumeCondition.
            // A single-column key is expanded as well: in YQL "(a) > $pk" is the scalar a compared with a tuple,
            // which does not compile.
            query << " WHERE " << BuildResumeCondition(pkColumns, nullCells);
        }
    }
    // lastWrittenPK is only a valid resume point if every attempt, including the first,
    // returns rows in PK order - otherwise a retry can both skip and duplicate rows.
    if (!quotedPkList.empty()) {
        query << " ORDER BY " << quotedPkList;
    }
    query << ';';
    return {query.Str(), paramsBuilder.Build()};
}

namespace {

TMaybe<TValue> TryExecuteQueryRead(NQuery::TQueryClient& client, const NTable::TTableDescription& desc,
        const TString& fullTablePath, const TFsPath& folderPath, TMaybe<TValue> lastWrittenPK, ui32* fileCounter,
        bool enableOlapSortedRead)
{
    const auto [query, params] = BuildSelectQueryAndParams(desc, fullTablePath, lastWrittenPK, enableOlapSortedRead);
    LOG_D("Execute query for column table " << fullTablePath.Quote() << ": " << query.Quote());

    const auto tx = NQuery::TTxControl::BeginTx(NQuery::TTxSettings::SerializableRW()).CommitTx();
    const auto settings = NQuery::TExecuteQuerySettings()
        .StatsMode(NQuery::EStatsMode::None)
        .Syntax(NQuery::ESyntax::YqlV1);

    auto iter = client.StreamExecuteQuery(query, tx, params, settings).GetValueSync();
    VerifyStatus(iter, TStringBuilder() << "ExecuteQuery for column table " << fullTablePath.Quote() << " failed");
    Y_DEFER {
        iter.Cancel();
    };

    // Deferred until the first result set arrives, so that a table with no (more) rows
    // to read never creates an IncompleteData file, mirroring TryReadTable's behavior.
    TMaybe<TFile> tmpFile;
    TStringStream ss;
    ss.Reserve(IO_BUFFER_SIZE);

    TMaybe<TValue> lastReadPK;
    bool hasRows = false;

    auto nextPart = iter.ReadNext();
    while (true) {
        auto part = nextPart.GetValueSync();
        if (!part.IsSuccess()) {
            if (part.EOS()) {
                break;
            }
            // Permanent/non-resumable failure before any progress — do not pretend success with empty dump.
            if (!lastWrittenPK && !hasRows) {
                VerifyStatus(part, TStringBuilder() << "ExecuteQuery for column table " << fullTablePath.Quote() << " failed");
            }
            LOG_D("ExecuteQuery stream was closed unexpectedly: " << part.GetIssues().ToOneLineString());
            if (tmpFile) {
                if (ss.Data()) {
                    Flush(*tmpFile, ss, lastWrittenPK, lastReadPK);
                } else if (lastReadPK) {
                    lastWrittenPK = *lastReadPK;
                }
                CloseAndRename(*tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
            }
            return lastWrittenPK;
        }

        // Overlap receiving the next part with serializing this one, as in TryReadTable.
        // Keep only one read in flight and handle its status after writing the current part.
        nextPart = iter.ReadNext();

        if (!part.HasResultSet()) {
            continue;
        }

        hasRows = true;
        if (!tmpFile) {
            tmpFile = TFile(folderPath.Child(NDump::NFiles::IncompleteData().FileName), CreateAlways | WrOnly);
        }
        auto resultSet = part.ExtractResultSet();
        auto resultSetParser = TResultSetParser(resultSet);
        lastReadPK = ProcessResultSet(ss, resultSetParser, &*tmpFile, &desc);

        if (ss.Size() > IO_BUFFER_SIZE) {
            Flush(*tmpFile, ss, lastWrittenPK, lastReadPK);
        }
        if (tmpFile->GetLength() > FILE_SPLIT_THRESHOLD) {
            CloseAndRename(*tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
            tmpFile = TFile(folderPath.Child(NDump::NFiles::IncompleteData().FileName), CreateAlways | WrOnly);
        }
    }

    if (!hasRows && !lastWrittenPK) {
        TFile dataFile(folderPath.Child(CreateDataFileName((*fileCounter)++)), CreateAlways | WrOnly);
        return {};
    }

    if (tmpFile) {
        Flush(*tmpFile, ss, lastWrittenPK, lastReadPK);
        CloseAndRename(*tmpFile, folderPath.Child(CreateDataFileName((*fileCounter)++)));
    }
    return {};
}

} // anonymous namespace

void ReadColumnTable(TDriver driver, const NTable::TTableDescription& desc, const TString& fullTablePath,
        const TFsPath& folderPath, bool enableOlapSortedRead) {
    LOG_D("Read column table via ExecuteQuery " << fullTablePath.Quote()
        << (enableOlapSortedRead ? " with OptEnableOlapSortedRead" : ""));

    NQuery::TQueryClient client(driver);
    TMaybe<TValue> lastWrittenPK;

    i64 retries = READ_TABLE_RETRIES;
    ui32 fileCounter = 0;
    do {
        lastWrittenPK = TryExecuteQueryRead(client, desc, fullTablePath, folderPath, lastWrittenPK, &fileCounter,
            enableOlapSortedRead);
        if (lastWrittenPK && retries) {
            LOG_D("Retry ExecuteQuery read from key: " << TString{FormatValueYson(*lastWrittenPK)}.Quote());
        }
    } while (lastWrittenPK && retries--);

    Y_ENSURE(!lastWrittenPK, "For column table " << fullTablePath.Quote() << " ExecuteQuery hasn't finished successfully after "
            << READ_TABLE_RETRIES << " retries");
}

NTable::TTableDescription DescribeTable(TDriver driver, const TString& fullTablePath, bool forDump = false,
        bool fullDescription = true) {
    LOG_D("Describe table " << fullTablePath.Quote());

    TMaybe<NTable::TTableDescription> desc;

    NTable::TTableClient client(driver);
    TStatus status = client.RetryOperationSync([fullTablePath, &desc, forDump, fullDescription](NTable::TSession session) {
        auto settings = NTable::TDescribeTableSettings().WithKeyShardBoundary(fullDescription).WithSetVal(fullDescription);
        if (forDump) {
            settings.RequestType("dump");
        }
        auto result = session.DescribeTable(fullTablePath, settings).GetValueSync();

        VerifyStatus(result);
        desc = result.GetTableDescription();
        return result;
    });
    VerifyStatus(status);

    return *desc;
}

Ydb::Table::CreateTableRequest ProtoFromTableDescription(const NTable::TTableDescription& desc, bool preservePoolKinds) {
    Ydb::Table::CreateTableRequest proto;
    desc.SerializeTo(proto);

    if (preservePoolKinds) {
        return proto;
    }

    if (proto.has_profile()) {
        auto& profile = *proto.mutable_profile();

        if (profile.has_storage_policy()) {
            auto& policy = *profile.mutable_storage_policy();

            policy.clear_syslog();
            policy.clear_log();
            policy.clear_data();
            policy.clear_external();

            for (auto& family : *policy.mutable_column_families()) {
                family.clear_data();
                family.clear_external();
            }
        }
    }

    if (proto.has_storage_settings()) {
        auto& settings = *proto.mutable_storage_settings();

        settings.clear_tablet_commit_log0();
        settings.clear_tablet_commit_log1();
        settings.clear_external();
    }

    for (auto& family : *proto.mutable_column_families()) {
        family.clear_data();
    }

    return proto;
}

NScheme::TSchemeEntry DescribePath(TDriver driver, const TString& fullPath) {
    NScheme::TSchemeClient client(driver);

    auto status = NDump::DescribePath(client, fullPath);
    VerifyStatus(status);

    return status.GetEntry();
}

static bool IsPathOmittedFromBackup(TDriver driver, const TString& path, NScheme::ESchemeEntryType type, bool checkTopicParent) {
    if (type == NScheme::ESchemeEntryType::Table || type == NScheme::ESchemeEntryType::ColumnTable) {
        const auto description = DescribeTable(driver, path);
        const auto& attributes = description.GetAttributes();
        const auto replica = attributes.find(ATTR_ASYNC_REPLICA);
        return IsOmittedFromBackup(attributes)
            || (replica != attributes.end() && replica->second == "true");
    }
    if (type == NScheme::ESchemeEntryType::Topic && checkTopicParent) {
        // A directly requested changefeed is exposed as a topic. Its attributes
        // belong to the parent table's changefeed description, not DescribeTopic.
        const TString parentPath(TStringBuf(path).RBefore('/'));
        try {
            const auto parent = DescribePath(driver, parentPath);
            if (parent.Type == NScheme::ESchemeEntryType::Table) {
                const auto description = DescribeTable(driver, parentPath);
                for (const auto& feed : description.GetChangefeedDescriptions()) {
                    if (TStringBuf(feed.GetName()) == TStringBuf(path).RAfter('/')) {
                        return IsOmittedFromBackup(feed.GetAttributes())
                            || feed.GetAttributes().contains(ATTR_ASYNC_REPLICATION);
                    }
                }
            }
        } catch (const TYdbErrorException& e) {
            if (e.Status.GetStatus() != EStatus::UNAUTHORIZED) {
                throw;
            }
            LOG_W("Cannot check changefeed backup exclusions for " << path.Quote()
                << ": access to parent " << parentPath.Quote() << " is denied; dumping the topic");
        }
    }
    // Other object types do not expose scheme user attributes through the
    // existing public API. Their exclusion is supported by server-side export.
    return false;
}

TAsyncStatus CopyTableAsyncStart(TDriver driver, const TString& src, const TString& dst) {
    LOG_I("Copy table " << src.Quote() << " to " << dst.Quote());

    NTable::TTableClient client(driver);
    return client.RetryOperation([src, dst](NTable::TSession session) {
        auto result = session.CopyTable(src, dst);
        return result;
    });
}

TStatus CopyTableAsyncFinish(const TAsyncStatus& status, const TString& src, bool allowFailure = false) {
    auto result = status.GetValueSync();
    if (allowFailure && !result.IsSuccess()) {
        return result;
    }
    VerifyStatus(result, TStringBuilder() << "Copy table " << src.Quote() << " failed");
    return result;
}

TStatus CopyTables(TDriver driver, const TVector<NTable::TCopyItem>& tablesToCopy, bool allowFailure = false) {
    LOG_I("Copy tables: " << JoinSeq(", ", tablesToCopy));

    NTable::TTableClient client(driver);
    TStatus status = client.RetryOperationSync([&tablesToCopy](NTable::TSession session) {
        auto result = session.CopyTables(tablesToCopy).GetValueSync();
        return result;
    });

    if (allowFailure && !status.IsSuccess()) {
        return status;
    }
    VerifyStatus(status, "Copy tables failed");
    return status;
}

void DropTable(TDriver driver, const TString& path) {
    LOG_D("Drop table " << path.Quote());

    NTable::TTableClient client(driver);
    TStatus status = client.RetryOperationSync([path](NTable::TSession session) {
        auto result = session.DropTable(path).GetValueSync();
        return result;
    });

    VerifyStatus(status, TStringBuilder() << "Drop table " << path.Quote() << " failed");
}

TFsPath CreateDirectory(const TFsPath& folderPath, const TString& name) {
    TFsPath childFolderPath = folderPath.Child(name);
    LOG_D("Process " << childFolderPath.GetPath().Quote());
    childFolderPath.MkDir();
    return childFolderPath;
}

void WriteProtoToFile(const google::protobuf::Message& proto, const TFsPath& folderPath, const NDump::NFiles::TFileInfo& fileInfo) {
    const auto protoStr = ProtoToString(proto);
    LOG_D("Write " << fileInfo.LogObjectType << " into " << folderPath.Child(fileInfo.FileName).GetPath().Quote());
    TFile outFile(folderPath.Child(fileInfo.FileName), CreateAlways | WrOnly);
    outFile.Write(protoStr.data(), protoStr.size());
}

void WriteCreationQueryToFile(const TString& creationQuery, const TFsPath& folderPath, const NDump::NFiles::TFileInfo& fileInfo) {
    LOG_D("Write " << fileInfo.LogObjectType << " into " << folderPath.Child(fileInfo.FileName).GetPath().Quote());
    TFile outFile(folderPath.Child(fileInfo.FileName), CreateAlways | WrOnly);
    outFile.Write(creationQuery.data(), creationQuery.size());
}

void BackupPermissions(TDriver driver, const TString& dbPath, const TFsPath& folderPath) {
    auto entry = DescribePath(driver, dbPath);
    Ydb::Scheme::ModifyPermissionsRequest proto;
    entry.SerializeTo(proto);
    WriteProtoToFile(proto, folderPath, NDump::NFiles::Permissions());
}

void BackupPermissions(TDriver driver, const TString& dbPrefix, const TString& path, const TFsPath& folderPath) {
    BackupPermissions(driver, JoinDatabasePath(dbPrefix, path), folderPath);
}

Ydb::Table::ChangefeedDescription ProtoFromChangefeedDesc(const NTable::TChangefeedDescription& changefeedDesc) {
    Ydb::Table::ChangefeedDescription protoChangeFeedDesc;
    changefeedDesc.SerializeTo(protoChangeFeedDesc);
    return protoChangeFeedDesc;
}

NTopic::TTopicDescription DescribeTopic(TDriver driver, const TString& path) {
    NTopic::TTopicClient client(driver);
    const auto result = NConsoleClient::RetryFunction([&]() {
        return client.DescribeTopic(path).ExtractValueSync();
    });
    VerifyStatusOrSkip(result, "error describing topic");
    return result.GetTopicDescription();
}

void BackupChangefeeds(TDriver driver, const TString& tablePath, const TFsPath& folderPath, const NTable::TTableDescription& desc) {
    for (const auto& changefeedDesc : desc.GetChangefeedDescriptions()) {
        if (IsOmittedFromBackup(changefeedDesc.GetAttributes())
            || changefeedDesc.GetAttributes().contains(ATTR_ASYNC_REPLICATION))
        {
            // Replication feeds remain excluded even if __omit_backup is removed.
            continue;
        }
        TFsPath changefeedDirPath = CreateDirectory(folderPath, TString{changefeedDesc.GetName()});

        auto protoChangeFeedDesc = ProtoFromChangefeedDesc(changefeedDesc);
        const auto topicDescription = DescribeTopic(driver, JoinDatabasePath(tablePath, TString{changefeedDesc.GetName()}));
        auto protoTopicDescription = NYdb::TProtoAccessor::GetProto(topicDescription);
        // Unnecessary fields
        protoTopicDescription.clear_self();
        protoTopicDescription.clear_topic_stats();

        WriteProtoToFile(protoChangeFeedDesc, changefeedDirPath, NDump::NFiles::Changefeed());
        WriteProtoToFile(protoTopicDescription, changefeedDirPath, NDump::NFiles::TopicDescription());
    }
}

void BackupTable(TDriver driver, const TString& dbPrefix, const TString& backupPrefix, const TString& path,
        const TFsPath& folderPath, bool schemaOnly, bool preservePoolKinds, bool ordered, bool isColumnTable,
        TMaybe<bool>& olapSortedRead, TMaybe<NTable::TTableDescription> originalTableDesc = {}) {
    Y_ENSURE(!path.empty());
    Y_ENSURE(path.back() != '/', path.Quote() << " path contains / in the end");

    const auto originalTablePath = JoinDatabasePath(dbPrefix, path);
    if (!originalTableDesc) {
        originalTableDesc = DescribeTable(driver, originalTablePath, /* forDump */ schemaOnly);
    }
    if (auto replicaAttribute = originalTableDesc->GetAttributes().find(ATTR_ASYNC_REPLICA);
        (replicaAttribute != originalTableDesc->GetAttributes().end() && replicaAttribute->second == "true")
        || IsOmittedFromBackup(originalTableDesc->GetAttributes())
    ) {
        LOG_D("Skip table " << originalTablePath.Quote() << ", because it is a replica table or is marked with " << ATTR_OMIT_BACKUP);
        // remove the backup folder
        TVector<TString> children;
        folderPath.ListNames(children);
        if (children.size() == 1 && children.front() == NDump::NFiles::Incomplete().FileName) {
            // to do: stop blindly creating the folder path in the first place
            folderPath.ForceDelete();
        }
        return;
    }

    const auto copyTablePath = JoinDatabasePath(backupPrefix, path);
    TMaybe<NTable::TTableDescription> copyTableDesc;
    if (!schemaOnly) {
        copyTableDesc = DescribeTable(driver, copyTablePath, /* forDump */ true);
    }

    const auto& fullPath = schemaOnly ? originalTablePath : copyTablePath;
    const auto& desc = schemaOnly ? *originalTableDesc : *copyTableDesc;

    LOG_I("Backup " << (isColumnTable ? "column table " : "table ") << fullPath.Quote() << " to " << folderPath.GetPath().Quote());

    auto proto = ProtoFromTableDescription(desc, preservePoolKinds);
    WriteProtoToFile(proto, folderPath, NDump::NFiles::TableScheme());

    BackupChangefeeds(driver, originalTablePath, folderPath, *originalTableDesc);
    BackupPermissions(driver, originalTablePath, folderPath);

    if (!schemaOnly) {
        if (isColumnTable) {
            ReadColumnTable(driver, desc, fullPath, folderPath, EnableOlapSortedRead(driver, olapSortedRead));
        } else {
            ReadTable(driver, desc, fullPath, folderPath, ordered);
        }
    }
}

namespace {

TString DescribeViewQuery(TDriver driver, const TString& path) {
    TString query;
    auto status = NDump::DescribeViewQuery(driver, path, query);
    VerifyStatusOrSkip(status, "error describing view");
    return query;
}

}

/*!
The BackupView function retrieves the view's description from the database,
constructs a corresponding CREATE VIEW statement,
and writes it to the backup folder designated for this view.

\param dbBackupRoot the root of the backup in the database
\param dbPathRelativeToBackupRoot the path to the view in the database relative to the backup root
\param fsBackupFolder the path on the file system to write the file with the CREATE VIEW statement to
\param issues the accumulated backup issues container
*/
void BackupView(TDriver driver, const TString& db, const TString& dbBackupRoot, const TString& dbPathRelativeToBackupRoot,
    const TFsPath& fsBackupFolder, NYql::TIssues& issues
) {
    Y_ENSURE(!dbPathRelativeToBackupRoot.empty());
    const auto dbPath = JoinDatabasePath(dbBackupRoot, dbPathRelativeToBackupRoot);

    LOG_I("Backup view " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    const auto query = DescribeViewQuery(driver, dbPath);

    const auto creationQuery = NDump::BuildCreateViewQuery(
        TString(TPathSplitUnix(dbPathRelativeToBackupRoot).back()),
        dbPath,
        query,
        db,
        dbBackupRoot,
        issues
    );
    Y_ENSURE(creationQuery, issues.ToString());

    WriteCreationQueryToFile(creationQuery, fsBackupFolder, NDump::NFiles::CreateView());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

bool IsShowCreateStreamingQueryUnsupported(const TStatus& status) {
    switch (status.GetStatus()) {
        case EStatus::CLIENT_CALL_UNIMPLEMENTED:
        case EStatus::UNSUPPORTED:
            return true;
        case EStatus::GENERIC_ERROR:
        case EStatus::BAD_REQUEST:
            break;
        default:
            return false;
    }

    // Older SQL grammars reject STREAMING immediately after SHOW CREATE.
    bool rejectedKeyword = false;
    for (const auto& issue : status.GetIssues()) {
        NIssue::WalkThroughIssues(issue, /* leafOnly */ true, [&](const NIssue::TIssue& detail, ui16) {
            const auto& message = detail.GetMessage();
            rejectedKeyword |= message.starts_with("Unexpected token 'STREAMING' : ") ||
                               message.starts_with("mismatched input 'STREAMING' expecting ") ||
                               (message.starts_with("missing ") && message.ends_with(" at 'STREAMING'"));
        });
    }

    return rejectedKeyword;
}

void BackupStreamingQuery(
    TDriver driver, TString database, const TString& backupRoot, const TString& path, const TFsPath& folder, NYql::TIssues& issues)
{
    NQuery::TQueryClient client(driver);
    const TString show = TStringBuilder() << "SHOW CREATE STREAMING QUERY " << NKikimr::QuoteYqlIdentifier(path);
    const auto result = NConsoleClient::RetryFunction([&] {
        return client.ExecuteQuery(show, NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    if (IsShowCreateStreamingQueryUnsupported(result)) {
        throw TSkipException() << "server does not support SHOW CREATE STREAMING QUERY";
    }

    VerifyStatus(result, show);
    Y_ENSURE(result.GetResultSets().size() == 1, "Expected one result set for " << show);
    auto parser = result.GetResultSetParser(/* resultIndex */ 0);
    Y_ENSURE(parser.RowsCount() == 1 && parser.TryNextRow(), "Expected one row for " << show);
    const auto ddl = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
    Y_ENSURE(ddl && !ddl->empty(), "Empty CreateQuery for " << path.Quote());

    const TString queryName(TPathSplitUnix(path).back());
    TString archiveRoot = backupRoot;
    const TString driverDatabase(driver.GetConfig().GetDatabase());
    if (!archiveRoot.StartsWith('/') && driverDatabase.StartsWith('/')) {
        TPathSplitUnix root(driverDatabase);
        root.AppendComponent(archiveRoot);
        archiveRoot = root.Reconstruct();
    }

    // Relative topic names still need a database when the dump source is absolute.
    if (database.empty() && driverDatabase.StartsWith('/')) {
        const auto normalized = NConsoleClient::NormalizePath(driverDatabase);
        if (archiveRoot == normalized || archiveRoot.StartsWith(normalized + '/')) {
            database = normalized;
        }
    }

    const auto query = NDump::BuildCreateStreamingQuery(queryName, path, TString(*ddl), database, archiveRoot, issues);
    Y_ENSURE(query, issues.ToString());
    WriteCreationQueryToFile(query, folder, NDump::NFiles::CreateStreamingQuery());
    BackupPermissions(driver, path, folder);
}

void BackupTopic(TDriver driver, const TString& dbPath, const TFsPath& fsBackupFolder) {
    Y_ENSURE(!dbPath.empty());
    LOG_I("Backup topic " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    const auto topicDescription = DescribeTopic(driver, dbPath);

    Ydb::Topic::CreateTopicRequest creationRequest;
    topicDescription.SerializeTo(creationRequest);

    WriteProtoToFile(creationRequest, fsBackupFolder, NDump::NFiles::CreateTopic());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

namespace {

NCoordination::TNodeDescription DescribeCoordinationNode(TDriver driver, const TString& path) {
    NCoordination::TClient client(driver);
    auto status = NConsoleClient::RetryFunction([&]() {
        return client.DescribeNode(path).ExtractValueSync();
    });
    VerifyStatusOrSkip(status, "error describing coordination node");
    return status.ExtractResult();
}

std::vector<std::string> ListRateLimiters(NRateLimiter::TRateLimiterClient& client, const std::string& coordinationNodePath) {
    const auto settings = NRateLimiter::TListResourcesSettings().Recursive(true);
    const std::string AllRootResourcesTag = "";
    auto status = NConsoleClient::RetryFunction([&]() {
        return client.ListResources(coordinationNodePath, AllRootResourcesTag, settings).ExtractValueSync();
    });
    VerifyStatusOrSkip(status, "error listing rate limiters");
    return status.GetResourcePaths();
}

NRateLimiter::TDescribeResourceResult DescribeRateLimiter(
    NRateLimiter::TRateLimiterClient& client, const std::string& coordinationNodePath, const std::string& rateLimiterPath)
{
    auto status = NConsoleClient::RetryFunction([&]() {
        return client.DescribeResource(coordinationNodePath, rateLimiterPath).ExtractValueSync();
    });
    VerifyStatusOrSkip(status, "error describing rate limiter");
    return status;
}

void BackupDependentResources(TDriver driver, const std::string& coordinationNodePath, const TFsPath& fsBackupFolder) {
    NRateLimiter::TRateLimiterClient client(driver);
    const auto rateLimiters = ListRateLimiters(client, coordinationNodePath);

    for (const auto& rateLimiterPath : rateLimiters) {
        const auto desc = DescribeRateLimiter(client, coordinationNodePath, rateLimiterPath);
        Ydb::RateLimiter::CreateResourceRequest request;
        desc.GetHierarchicalDrrProps().SerializeTo(*request.mutable_resource()->mutable_hierarchical_drr());
        if (const auto& meteringConfig = desc.GetMeteringConfig()) {
            meteringConfig->SerializeTo(*request.mutable_resource()->mutable_metering_config());
        }

        TFsPath childFolderPath = fsBackupFolder.Child(TString{rateLimiterPath});
        childFolderPath.MkDirs();
        WriteProtoToFile(request, childFolderPath, NDump::NFiles::CreateRateLimiter());
    }
}

}

void BackupCoordinationNode(TDriver driver, const TString& dbPath, const TFsPath& fsBackupFolder) {
    Y_ENSURE(!dbPath.empty());
    LOG_I("Backup coordination node " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    const auto nodeDescription = DescribeCoordinationNode(driver, dbPath);

    Ydb::Coordination::CreateNodeRequest creationRequest;
    nodeDescription.SerializeTo(creationRequest);

    WriteProtoToFile(creationRequest, fsBackupFolder, NDump::NFiles::CreateCoordinationNode());
    BackupDependentResources(driver, dbPath, fsBackupFolder);
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

void BackupReplication(
    TDriver driver,
    const TString& db,
    const TString& dbBackupRoot,
    const TString& dbPathRelativeToBackupRoot,
    const TFsPath& fsBackupFolder)
{
    Y_ENSURE(!dbPathRelativeToBackupRoot.empty());
    const auto dbPath = JoinDatabasePath(dbBackupRoot, dbPathRelativeToBackupRoot);

    LOG_I("Backup async replication " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    NReplication::TReplicationClient replicationClient(driver);
    TMaybe<NReplication::TReplicationDescription> desc;
    VerifyStatusOrSkip(NDump::DescribeReplication(replicationClient, dbPath, desc), "error describing replication");
    const auto creationQuery = NDump::BuildCreateReplicationQuery(db, dbBackupRoot, fsBackupFolder.GetName(), *desc);

    WriteCreationQueryToFile(creationQuery, fsBackupFolder, NDump::NFiles::CreateAsyncReplication());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

void BackupTransfer(
    TDriver driver,
    const TString& db,
    const TString& dbBackupRoot,
    const TString& dbPathRelativeToBackupRoot,
    const TFsPath& fsBackupFolder)
{
    Y_ENSURE(!dbPathRelativeToBackupRoot.empty());
    const auto dbPath = JoinDatabasePath(dbBackupRoot, dbPathRelativeToBackupRoot);

    LOG_I("Backup transfer " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    NReplication::TReplicationClient client(driver);
    TMaybe<NReplication::TTransferDescription> desc;
    VerifyStatus(NDump::DescribeTransfer(client, dbPath, desc), "describe transfer");
    const auto creationTransferQuery = NDump::BuildCreateTransferQuery(db, dbBackupRoot, fsBackupFolder.GetName(), *desc);

    WriteCreationQueryToFile(creationTransferQuery, fsBackupFolder, NDump::NFiles::CreateTransfer());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

namespace {

void CanonizeForBackup(Ydb::Table::DescribeExternalDataSourceResult& desc) {
    desc.mutable_properties()->erase("REFERENCES");
}

}

void BackupExternalDataSource(TDriver driver, const TString& db, const TString& dbPath, const TFsPath& fsBackupFolder) {
    Y_ENSURE(!dbPath.empty());
    LOG_I("Backup external data source " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    Ydb::Table::DescribeExternalDataSourceResult description;
    NTable::TTableClient client(driver);
    VerifyStatusOrSkip(NDump::DescribeExternalDataSource(client, dbPath, description), "error describing external data source");
    CanonizeForBackup(description);
    const auto creationQuery = NDump::BuildCreateExternalDataSourceQuery(description, db);

    WriteCreationQueryToFile(creationQuery, fsBackupFolder, NDump::NFiles::CreateExternalDataSource());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

namespace {

Ydb::Table::DescribeExternalTableResult DescribeExternalTable(TDriver driver, const TString& path) {
    NTable::TTableClient client(driver);
    Ydb::Table::DescribeExternalTableResult description;
    auto status = client.RetryOperationSync([&](NTable::TSession session) {
        auto result = session.DescribeExternalTable(path).ExtractValueSync();
        if (result.IsSuccess()) {
            description = TProtoAccessor::GetProto(result.GetExternalTableDescription());
        }
        return result;
    });
    VerifyStatusOrSkip(status, "error describing external table");
    return description;
}

Ydb::Table::DescribeSystemViewResult DescribeSystemView(TDriver driver, const TString& path) {
    NTable::TTableClient client(driver);
    Ydb::Table::DescribeSystemViewResult description;
    auto status = NDump::DescribeSystemView(client, path, description);
    VerifyStatusOrSkip(status, "error describing system view");
    description.clear_self();
    return description;
}

}

void BackupExternalTable(
    TDriver driver,
    const TString& db,
    const TString& dbBackupRoot,
    const TString& dbPathRelativeToBackupRoot,
    const TFsPath& fsBackupFolder)
{
    Y_ENSURE(!dbPathRelativeToBackupRoot.empty());
    const auto dbPath = JoinDatabasePath(dbBackupRoot, dbPathRelativeToBackupRoot);

    LOG_I("Backup external table " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    const auto description = DescribeExternalTable(driver, dbPath);
    const auto creationQuery = NDump::BuildCreateExternalTableQuery(db, dbBackupRoot, description);

    WriteCreationQueryToFile(creationQuery, fsBackupFolder, NDump::NFiles::CreateExternalTable());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

void BackupSystemView(TDriver driver, const TString& dbPath, const TFsPath& fsBackupFolder) {
    Y_ENSURE(!dbPath.empty());
    LOG_I("Backup system view " << dbPath.Quote() << " to " << fsBackupFolder.GetPath().Quote());

    const auto description = DescribeSystemView(driver, dbPath);

    WriteProtoToFile(description, fsBackupFolder, NDump::NFiles::SystemView());
    BackupPermissions(driver, dbPath, fsBackupFolder);
}

void CreateClusterDirectory(const TDriver& driver, const TString& path, bool rootBackupDir = false) {
    if (rootBackupDir) {
        LOG_I("Create temporary directory " << path.Quote() << " in database");
    } else {
        LOG_D("Create directory " << path.Quote() << " in database");
    }
    NScheme::TSchemeClient client(driver);
    TStatus status = client.MakeDirectory(path).GetValueSync();
    VerifyStatus(status, TStringBuilder() << "Create directory " << path.Quote() << " failed");
}

void RemoveClusterDirectory(const TDriver& driver, const TString& path) {
    LOG_D("Remove directory " << path.Quote());
    NScheme::TSchemeClient client(driver);
    TStatus status = client.RemoveDirectory(path).GetValueSync();
    VerifyStatus(status, TStringBuilder() << "Remove directory " << path.Quote() << " failed");
}

void RemoveClusterDirectoryRecursive(const TDriver& driver, const TString& path) {
    LOG_I("Remove temporary directory " << path.Quote() << " in database");
    TStatus status = NConsoleClient::RemoveDirectoryRecursive(driver, path);
    VerifyStatus(status, TStringBuilder() << "Remove temporary directory " << path.Quote() << " failed");
}

template<ETraverseType Ordering>
static bool IsExcluded(const TDbIterator<Ordering>& dbIt, const TVector<TRegExMatch>& exclusionPatterns) {
    if (exclusionPatterns.empty()) {
        return false;
    }
    const TString path = dbIt.GetExclusionPath();
    for (const auto& pattern : exclusionPatterns) {
        if (pattern.Match(path.c_str())) {
            return true;
        }
    }

    return false;
}

static void MaybeCreateEmptyFile(const TFsPath& folderPath) {
    TVector<TString> children;
    folderPath.ListNames(children);
    if (children.empty() || (children.size() == 1 && children[0] == NDump::NFiles::Incomplete().FileName)) {
        TFile(folderPath.Child(NDump::NFiles::Empty().FileName), CreateAlways);
    }
}

bool SkipItem(const TVector<TRegExMatch>& exclusionPatterns, const THashSet<TString>& seenItems,
        TDbIterator<ETraverseType::Postordering>& dbIt
) {
    if (IsExcluded(dbIt, exclusionPatterns)) {
        LOG_D("Skip " << dbIt.GetFullPath().Quote());
        dbIt.Next();
        return true;
    }
    if (!seenItems.contains(dbIt.GetFullPath())) {
        LOG_W("Skip " << dbIt.GetFullPath().Quote() << ": it was created after the dumping had started");
        dbIt.Next();
        return true;
    }
    return false;
}

void BackupFolderImpl(TDriver driver, const TString& database, const TString& dbPrefix, const TString& exclusionPrefix, const TString& backupPrefix,
        const TFsPath folderPath, const TVector<TRegExMatch>& exclusionPatterns,
        bool schemaOnly, bool useConsistentCopyTable, bool avoidCopy, bool preservePoolKinds, bool ordered,
        NYql::TIssues& issues
) {
    TFile(folderPath.Child(NDump::NFiles::Incomplete().FileName), CreateAlways).Close();

    TMap<TString, TAsyncStatus> copiedTablesStatuses;
    // Track items seen during first iteration to skip the new ones created after
    THashSet<TString> seenItems;
    TVector<NTable::TCopyItem> tablesToCopy;
    THashSet<TString> columnTablePaths;
    // Column tables that could not be copied — fall back to pre-ColumnTable dump behavior (skip them).
    THashSet<TString> skippedColumnTables;
    // Probed on the first column-table read and reused for the rest of this dump.
    TMaybe<bool> olapSortedRead;

    auto skipColumnTable = [&](const TString& path, const TString& reason) {
        LOG_W("Skipping column table " << path.Quote() << ": " << reason
                << "; dumping column tables requires CopyTable support or --avoid-copy");
        skippedColumnTables.insert(path);
    };

    // Validate all tables before starting copies, and back up other scheme objects along the way.
    {
        TDbIterator<ETraverseType::Preordering> dbIt(driver, dbPrefix, exclusionPrefix);
        while (dbIt) {
            // Only directly requested topics are already listed. Topics found
            // while traversing directories have directory parents, not tables.
            if (IsExcluded(dbIt, exclusionPatterns)
                || IsPathOmittedFromBackup(driver, dbIt.GetFullPath(), dbIt.GetCurrentNode()->Type, dbIt.IsListed()))
            {
                LOG_D("Skip " << dbIt.GetFullPath().Quote());
                dbIt.Next();
                continue;
            }
            TMaybe<NTable::TTableDescription> tableDesc;
            if (dbIt.IsTable() && (schemaOnly || !avoidCopy)) {
                tableDesc = DescribeTable(driver, dbIt.GetFullPath(), /* forDump */ true, /* fullDescription */ schemaOnly);
            }
            seenItems.insert(dbIt.GetFullPath());

            auto childFolderPath = CreateDirectory(folderPath, dbIt.GetRelPath());
            TFile(childFolderPath.Child(NDump::NFiles::Incomplete().FileName), CreateAlways).Close();
            if (schemaOnly) {
                if (dbIt.IsTable()) {
                    BackupTable(driver, dbIt.GetTraverseRoot(), backupPrefix, dbIt.GetRelPath(),
                            childFolderPath, schemaOnly, preservePoolKinds, ordered, dbIt.IsColumnTable(),
                            olapSortedRead, std::move(tableDesc));
                    childFolderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
                }
            } else if (!avoidCopy) {
                if (dbIt.IsTable()) {
                    const TString tmpTablePath = JoinDatabasePath(backupPrefix, dbIt.GetRelPath());
                    if (dbIt.IsColumnTable()) {
                        columnTablePaths.insert(dbIt.GetFullPath());
                    }
                    tablesToCopy.emplace_back(dbIt.GetFullPath(), tmpTablePath);
                } else if (dbIt.IsDir() && !dbIt.IsInternalDir()) {
                    CreateClusterDirectory(driver, JoinDatabasePath(backupPrefix, dbIt.GetRelPath()));
                }
            }

            try {
                if (dbIt.IsStreamingQuery()) {
                    BackupStreamingQuery(driver, database, dbIt.GetTraverseRoot(), dbIt.GetFullPath(), childFolderPath, issues);
                } else if (dbIt.IsView()) {
                    BackupView(driver, database, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath, issues);
                } else if (dbIt.IsTopic()) {
                    BackupTopic(driver, dbIt.GetFullPath(), childFolderPath);
                } else if (dbIt.IsCoordinationNode()) {
                    BackupCoordinationNode(driver, dbIt.GetFullPath(), childFolderPath);
                } else if (dbIt.IsReplication()) {
                    BackupReplication(driver, database, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath);
                } else if (dbIt.IsExternalDataSource()) {
                    BackupExternalDataSource(driver, database, dbIt.GetFullPath(), childFolderPath);
                } else if (dbIt.IsExternalTable()) {
                    BackupExternalTable(driver, database, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath);
                } else if (dbIt.IsSystemView()) {
                    BackupSystemView(driver, dbIt.GetFullPath(), childFolderPath);
                } else if (dbIt.IsTransfer()) {
                    BackupTransfer(driver, database, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath);
                } else if (!dbIt.IsTable() && !dbIt.IsDir()) {
                    throw TSkipException() << "dumping objects of type " << dbIt.GetCurrentNode()->Type << " is not supported";
                }
            } catch (const TSkipException& ex) {
                LOG_W("Skipping " << dbIt.GetFullPath().Quote() << ": " << ex.what());
                childFolderPath.ForceDelete();
            }

            dbIt.Next();
        }
    }

    if (schemaOnly) {
        TDbIterator<ETraverseType::Postordering> dbIt(driver, dbPrefix, exclusionPrefix);
        while (dbIt) {
            if (SkipItem(exclusionPatterns, seenItems, dbIt)) {
                continue;
            }

            TFsPath childFolderPath = folderPath.Child(dbIt.GetRelPath());
            if (dbIt.IsTable()) {
                // If table backup was not successful exception should be thrown,
                // so control flow can't reach this line. Check it just to be sure
                Y_ENSURE(!childFolderPath.Child(NDump::NFiles::Incomplete().FileName).Exists());
            } else if (dbIt.IsDir()) {
                MaybeCreateEmptyFile(childFolderPath);
                BackupPermissions(driver, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath);
            }

            childFolderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
            dbIt.Next();
        }
        folderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
        return;
    }

    if (!useConsistentCopyTable && !avoidCopy) {
        for (const auto& item : tablesToCopy) {
            const TString src{item.SourcePath()};
            auto status = CopyTableAsyncStart(driver, src, TString{item.DestinationPath()});
            copiedTablesStatuses.emplace(src, std::move(status));
        }
    }

    if (useConsistentCopyTable && !avoidCopy && tablesToCopy) {
        auto status = CopyTables(driver, tablesToCopy, /* allowFailure */ !columnTablePaths.empty());
        if (!status.IsSuccess()) {
            // CopyTables failed — likely because column tables are not supported for copy on this cluster.
            // Retry without column tables (legacy dump behavior) and skip them.
            TVector<NTable::TCopyItem> rowTablesOnly;
            rowTablesOnly.reserve(tablesToCopy.size());
            for (const auto& item : tablesToCopy) {
                const TString src{item.SourcePath()};
                if (columnTablePaths.contains(src)) {
                    skipColumnTable(src, status.GetIssues().ToOneLineString());
                } else {
                    rowTablesOnly.push_back(item);
                }
            }
            if (rowTablesOnly) {
                CopyTables(driver, rowTablesOnly);
            }
        }
    }
    // Read all tables from temporal folder and delete them
    {
        TDbIterator<ETraverseType::Postordering> dbIt(driver, dbPrefix, exclusionPrefix);
        while (dbIt) {
            if (SkipItem(exclusionPatterns, seenItems, dbIt)) {
                continue;
            }

            TFsPath childFolderPath = folderPath.Child(dbIt.GetRelPath());
            const TString tmpTablePath = JoinDatabasePath(backupPrefix, dbIt.GetRelPath());

            if (dbIt.IsTable()) {
                if (skippedColumnTables.contains(dbIt.GetFullPath())) {
                    childFolderPath.ForceDelete();
                    dbIt.Next();
                    continue;
                }

                bool tableWasCopied = !avoidCopy;
                if (!useConsistentCopyTable && !avoidCopy) {
                    Y_ENSURE(copiedTablesStatuses.contains(dbIt.GetFullPath()),
                            "Table was not copied but going to be backuped, path# " << dbIt.GetFullPath().Quote());
                    const bool isColumnTable = dbIt.IsColumnTable();
                    auto copyStatus = CopyTableAsyncFinish(
                        copiedTablesStatuses[dbIt.GetFullPath()],
                        dbIt.GetFullPath(),
                        /* allowFailure */ isColumnTable
                    );
                    copiedTablesStatuses.erase(dbIt.GetFullPath());
                    if (isColumnTable && !copyStatus.IsSuccess()) {
                        skipColumnTable(dbIt.GetFullPath(), copyStatus.GetIssues().ToOneLineString());
                        childFolderPath.ForceDelete();
                        dbIt.Next();
                        continue;
                    }
                }
                BackupTable(driver, dbIt.GetTraverseRoot(), avoidCopy ? dbIt.GetTraverseRoot() : backupPrefix, dbIt.GetRelPath(),
                        childFolderPath, schemaOnly, preservePoolKinds, ordered, dbIt.IsColumnTable(),
                        olapSortedRead);
                if (tableWasCopied) {
                    DropTable(driver, tmpTablePath);
                }
            } else if (dbIt.IsDir()) {
                MaybeCreateEmptyFile(childFolderPath);
                BackupPermissions(driver, dbIt.GetTraverseRoot(), dbIt.GetRelPath(), childFolderPath);
                if (!avoidCopy && !dbIt.IsInternalDir()) {
                    RemoveClusterDirectory(driver, tmpTablePath);
                }
            }

            childFolderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
            dbIt.Next();
        }
    }
    Y_ENSURE(copiedTablesStatuses.empty(), "Some tables was copied but not backuped, example of such table, path# "
            << copiedTablesStatuses.begin()->first.Quote());
    folderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
}

namespace {

NCms::TListDatabasesResult ListDatabases(TDriver driver) {
    NCms::TCmsClient client(driver);

    auto status = NDump::ListDatabases(client);
    VerifyStatus(status);

    return status;
}

NCms::TGetDatabaseStatusResult GetDatabaseStatus(TDriver driver, const std::string& path) {
    NCms::TCmsClient client(driver);

    auto status = NDump::GetDatabaseStatus(client, path);
    VerifyStatus(status);

    return status;
}

bool IsNotLowerAlphaNum(char c) {
    if (isalnum(c)) {
        if (isalpha(c)) {
            return !islower(c);
        }

        return false;
    }

    return true;
}

bool IsValidSid(const std::string& sid) {
    return std::find_if(sid.begin(), sid.end(), IsNotLowerAlphaNum) == sid.end();
}

struct TAdmins {
    TString GroupSid;
    THashSet<TString> UserSids;
};

TAdmins FindAdmins(TDriver driver, const TString& dbPath) {
    THashSet<TString> adminUserSids;

    auto entry = DescribePath(driver, dbPath);

    NYdb::NTable::TTableClient client(driver);
    auto query = Sprintf("SELECT * FROM `%s/.sys/auth_group_members`", dbPath.c_str());
    auto settings = NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx();

    std::vector<TResultSet> resultSets;
    TStatus status = client.RetryOperationSync([&](NTable::TSession session) {
        auto result = session.ExecuteDataQuery(query, settings).ExtractValueSync();
        VerifyStatus(result);
        resultSets = result.GetResultSets();
        return result;
    });
    VerifyStatus(status);

    TStringStream alterGroupQuery;
    for (const auto& resultSet : resultSets) {
        TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto groupSidValue = parser.GetValue("GroupSid");
            auto memberSidValue = parser.GetValue("MemberSid");

            const auto& groupSid = groupSidValue.GetProto().text_value();
            const auto& memberSid = memberSidValue.GetProto().text_value();

            if (groupSid == entry.Owner) {
                adminUserSids.insert(memberSid);
            }
        }
    }

    return { TString(entry.Owner), adminUserSids };
}

struct TBackupDatabaseSettings {
    bool WithRegularUsers = false;
    bool WithContent = false;
    TString TemporalBackupPostfix = "";
};

void BackupUsers(TDriver driver, const TString& dbPath, const TFsPath& folderPath, const THashSet<TString>& filter = {}) {
    NYdb::NTable::TTableClient client(driver);
    auto query = Sprintf("SELECT * FROM `%s/.sys/auth_users`", dbPath.c_str());
    auto settings = NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx();

    std::vector<TResultSet> resultSets;
    TStatus status = client.RetryOperationSync([&](NTable::TSession session) {
        auto result = session.ExecuteDataQuery(query, settings).ExtractValueSync();
        VerifyStatus(result);
        resultSets = result.GetResultSets();
        return result;
    });
    VerifyStatus(status);

    TStringStream createUserQuery;
    for (const auto& resultSet : resultSets) {
        TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto sidValue = parser.GetValue("Sid");
            auto passwordValue = parser.GetValue("PasswordHash");
            auto isEnabledValue = parser.GetValue("IsEnabled");

            const auto& sid = sidValue.GetProto().text_value();
            const auto& password = passwordValue.GetProto().text_value();
            bool isEnabled = isEnabledValue.GetProto().bool_value();

            if (!filter.empty() && !filter.contains(sid)) {
                continue;
            }

            // Some SIDs may be created through configuration that bypasses this checks
            if (IsValidSid(sid)) {
                createUserQuery << Sprintf("CREATE USER `%s` HASH '%s';\n", sid.c_str(), password.c_str());
            }

            if (!isEnabled) {
                createUserQuery << Sprintf("ALTER USER `%s` NOLOGIN;\n", sid.c_str());
            }
        }
    }

    WriteCreationQueryToFile(createUserQuery.Str(), folderPath, NDump::NFiles::CreateUser());
}

void BackupGroups(TDriver driver, const TString& dbPath, const TFsPath& folderPath, const THashSet<TString>& filter = {}) {
    NYdb::NTable::TTableClient client(driver);
    auto query = Sprintf("SELECT * FROM `%s/.sys/auth_groups`", dbPath.c_str());
    auto settings = NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx();

    std::vector<TResultSet> resultSets;
    TStatus status = client.RetryOperationSync([&](NTable::TSession session) {
        auto result = session.ExecuteDataQuery(query, settings).ExtractValueSync();
        VerifyStatus(result);
        resultSets = result.GetResultSets();
        return result;
    });
    VerifyStatus(status);

    TStringStream createGroupQuery;
    for (const auto& resultSet : resultSets) {
        TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto sidValue = parser.GetValue("Sid");
            const auto& sid = sidValue.GetProto().text_value();

            if (!filter.empty() && !filter.contains(sid)) {
                continue;
            }

            // Some SIDs may be created through configuration that bypasses this checks
            if (IsValidSid(sid)) {
                createGroupQuery << Sprintf("CREATE GROUP `%s`;\n", sid.c_str());
            }
        }
    }

    WriteCreationQueryToFile(createGroupQuery.Str(), folderPath, NDump::NFiles::CreateGroup());
}

void BackupGroupMembers(TDriver driver, const TString& dbPath, const TFsPath& folderPath, const THashSet<TString>& filterGroups = {}) {
    NYdb::NTable::TTableClient client(driver);
    auto query = Sprintf("SELECT * FROM `%s/.sys/auth_group_members`", dbPath.c_str());
    auto settings = NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx();

    std::vector<TResultSet> resultSets;
    TStatus status = client.RetryOperationSync([&](NTable::TSession session) {
        auto result = session.ExecuteDataQuery(query, settings).ExtractValueSync();
        VerifyStatus(result);
        resultSets = result.GetResultSets();
        return result;
    });
    VerifyStatus(status);

    TStringStream alterGroupQuery;
    for (const auto& resultSet : resultSets) {
        TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto groupSidValue = parser.GetValue("GroupSid");
            auto memberSidValue = parser.GetValue("MemberSid");

            const auto& groupSid = groupSidValue.GetProto().text_value();
            const auto& memberSid = memberSidValue.GetProto().text_value();

            if (!filterGroups.empty() && !filterGroups.contains(groupSid)) {
                continue;
            }

            alterGroupQuery << Sprintf("ALTER GROUP `%s` ADD USER `%s`;\n", groupSid.c_str(), memberSid.c_str());
        }
    }

    WriteCreationQueryToFile(alterGroupQuery.Str(), folderPath, NDump::NFiles::AlterGroup());
}

void BackupDatabaseImpl(TDriver driver, TString dbPath, const TFsPath& folderPath, TBackupDatabaseSettings settings) {
    LOG_I("Backup database " << dbPath.Quote() << " to " << folderPath.GetPath().Quote());
    folderPath.MkDirs();

    auto status = GetDatabaseStatus(driver, dbPath);
    dbPath = TString(status.GetPath());
    Ydb::Cms::CreateDatabaseRequest proto;
    status.SerializeTo(proto);
    WriteProtoToFile(proto, folderPath, NDump::NFiles::Database());

    if (!settings.WithRegularUsers) {
        TAdmins admins = FindAdmins(driver, dbPath);
        BackupUsers(driver, dbPath, folderPath, admins.UserSids);
        BackupGroups(driver, dbPath, folderPath, { admins.GroupSid });
        BackupGroupMembers(driver, dbPath, folderPath, { admins.GroupSid });
    } else {
        BackupUsers(driver, dbPath, folderPath);
        BackupGroups(driver, dbPath, folderPath);
        BackupGroupMembers(driver, dbPath, folderPath);
    }

    BackupPermissions(driver, dbPath, "", folderPath);
    if (settings.WithContent) {
        // full path to temporal directory in database
        TString tmpDbFolder;
        try {
            tmpDbFolder = JoinDatabasePath(dbPath, "~" + settings.TemporalBackupPostfix);
            CreateClusterDirectory(driver, tmpDbFolder, true);

            NYql::TIssues issues;
            BackupFolderImpl(
                driver,
                dbPath,
                dbPath,
                dbPath,
                tmpDbFolder,
                folderPath,
                /* exclusionPatterns */ {},
                /* schemaOnly */ false,
                /* useConsistentCopyTable */ true,
                /* avoidCopy */ false,
                /* preservePoolKinds */ false,
                /* ordered */ false,
                issues
            );

            if (issues) {
                Cerr << issues.ToString();
            }
        } catch (...) {
            RemoveClusterDirectoryRecursive(driver, tmpDbFolder);
            folderPath.ForceDelete();
            throw;
        }
        RemoveClusterDirectoryRecursive(driver, tmpDbFolder);
    }
}

TString FindClusterRootPath(TDriver driver) {
    NScheme::TSchemeClient client(driver);
    auto status = NDump::ListDirectory(client, "/");
    VerifyStatus(status);

    Y_ENSURE(status.GetChildren().size() == 1, "Exactly one cluster root expected, found: " << JoinSeq(", ", status.GetChildren()));
    return "/" + status.GetChildren().begin()->Name;
}

void BackupClusterRoot(TDriver driver, const TFsPath& folderPath) {
    TString rootPath = FindClusterRootPath(driver);

    LOG_I("Backup cluster root " << rootPath.Quote() << " to " << folderPath);

    BackupUsers(driver, rootPath, folderPath);
    BackupGroups(driver, rootPath, folderPath);
    BackupGroupMembers(driver, rootPath, folderPath);
    BackupPermissions(driver, rootPath, "", folderPath);
}

} // anonymous namespace

void CheckedCreateBackupFolder(const TFsPath& folderPath) {
    const bool exists = folderPath.Exists();
    if (exists) {
        TVector<TString> children;
        folderPath.ListNames(children);
        Y_ENSURE(children.empty(), "backup folder: " << folderPath.GetPath().Quote()
                << " should either not exists or be empty");
    } else {
        folderPath.MkDir();
    }
}

// relDbPath - database-relative or absolute path to directory/table to be backed up
// folderPath - relative path to folder in local filesystem where backup will be stored
void BackupFolder(const TDriver& driver, const TString& database, const TString& relDbPath, TFsPath folderPath,
        const TVector<TRegExMatch>& exclusionPatterns,
        bool schemaOnly, bool useConsistentCopyTable, bool avoidCopy, bool savePartialResult, bool preservePoolKinds, bool ordered) {
    NPrivate::BackupFolder(driver, database, relDbPath, Nothing(), folderPath, exclusionPatterns,
        schemaOnly, useConsistentCopyTable, avoidCopy, savePartialResult, preservePoolKinds, ordered);
}

void NPrivate::BackupFolder(const TDriver& driver, const TString& database, const TString& relDbPath,
        const TMaybe<TString>& exclusionSource, TFsPath folderPath, const TVector<TRegExMatch>& exclusionPatterns,
        bool schemaOnly, bool useConsistentCopyTable, bool avoidCopy, bool savePartialResult, bool preservePoolKinds, bool ordered) {
    // Resolve an explicitly specified relative database against the actual
    // cluster root for backup metadata and SQL references.
    const TString canonicalDatabase = database.empty() || database.StartsWith('/')
        ? database
        : JoinDatabasePath(FindClusterRootPath(driver), database);
    const TString pathBase = canonicalDatabase == "/" ? TString() : canonicalDatabase;
    TString dbPrefix = JoinDatabasePath(pathBase,
        !canonicalDatabase.empty() && relDbPath.StartsWith('/') && relDbPath != "/"
            ? RelPathFromAbsolute(canonicalDatabase, relDbPath)
            : relDbPath);
    const TString normalizedPrefix = NConsoleClient::NormalizePath(dbPrefix);
    dbPrefix = normalizedPrefix.empty() && dbPrefix.StartsWith('/') ? "/" : normalizedPrefix;
    const TString exclusionPrefix = exclusionSource ? *exclusionSource : dbPrefix;
    if (canonicalDatabase == "/" && relDbPath.StartsWith('/') && !dbPrefix.StartsWith('/') && dbPrefix != ".") {
        // Keep absolute lookup without changing the historical exclusion spelling.
        dbPrefix = NConsoleClient::NormalizePath(relDbPath);
    }

    TString temporalBackupPostfix = CreateTemporalBackupName();
    if (!folderPath) {
        folderPath = temporalBackupPostfix;
    }
    CheckedCreateBackupFolder(folderPath);

    LOG_I("Backup " << dbPrefix.Quote() << " to " << folderPath.GetPath().Quote());

    // full path to temporal directory in database
    TString tmpDbFolder;
    try {
        if (!schemaOnly && !avoidCopy) {
            // Create temporal folder in database's root directory
            tmpDbFolder = JoinDatabasePath(pathBase, "~" + temporalBackupPostfix);
            CreateClusterDirectory(driver, tmpDbFolder, true);
        }

        NYql::TIssues issues;
        BackupFolderImpl(driver, canonicalDatabase, dbPrefix, exclusionPrefix, tmpDbFolder, folderPath, exclusionPatterns,
            schemaOnly, useConsistentCopyTable, avoidCopy, preservePoolKinds, ordered, issues
        );

        if (issues) {
            Cerr << issues.ToString();
        }
    } catch (...) {
        if (!schemaOnly && !avoidCopy) {
            RemoveClusterDirectoryRecursive(driver, tmpDbFolder);
        }

        LOG_E("Backup failed");
        // delete partial backup (or save)
        if (!savePartialResult) {
            folderPath.ForceDelete();
        } else {
            LOG_I("Partial result saved");
        }

        throw;
    }
    if (!schemaOnly && !avoidCopy) {
        RemoveClusterDirectoryRecursive(driver, tmpDbFolder);
    }
    LOG_I("Backup completed successfully");
}

void BackupDatabase(const TDriver& driver, const TString& database, TFsPath folderPath) {
    TString temporalBackupPostfix = CreateTemporalBackupName();
    if (!folderPath) {
        folderPath = temporalBackupPostfix;
    }
    CheckedCreateBackupFolder(folderPath);

    try {
        NYql::TIssues issues;
        TFile(folderPath.Child(NDump::NFiles::Incomplete().FileName), CreateAlways).Close();

        BackupDatabaseImpl(driver, database, folderPath, {
            .WithRegularUsers = true,
            .WithContent = true,
            .TemporalBackupPostfix = temporalBackupPostfix,
        });

        folderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
        if (issues) {
            Cerr << issues.ToString();
        }
    } catch (...) {
        LOG_E("Backup failed");
        folderPath.ForceDelete();
        throw;
    }
    LOG_I("Backup database " << database.Quote() << " is completed successfully");
}

void BackupCluster(const TDriver& driver, TFsPath folderPath) {
    TString temporalBackupPostfix = CreateTemporalBackupName();
    if (!folderPath) {
        folderPath = temporalBackupPostfix;
    }
    CheckedCreateBackupFolder(folderPath);

    LOG_I("Backup cluster to " << folderPath.GetPath().Quote());

    try {
        NYql::TIssues issues;
        TFile(folderPath.Child(NDump::NFiles::Incomplete().FileName), CreateAlways).Close();

        BackupClusterRoot(driver, folderPath);
        auto databases = ListDatabases(driver);
        TDriverConfig dbDriverCfg = driver.GetConfig();
        for (const auto& database : databases.GetPaths()) {
            dbDriverCfg.SetDatabase(database);
            TDriver dbDriver(dbDriverCfg);

            BackupDatabaseImpl(dbDriver, TString(database), folderPath.Child("." + database), {
                .WithRegularUsers = false,
                .WithContent = false,
            });
        }

        folderPath.Child(NDump::NFiles::Incomplete().FileName).DeleteIfExists();
        if (issues) {
            Cerr << issues.ToString();
        }
    } catch (...) {
        LOG_E("Backup failed");
        folderPath.ForceDelete();
        throw;
    }
    LOG_I("Backup cluster is completed successfully");
}

} //  NYdb::NBackup
