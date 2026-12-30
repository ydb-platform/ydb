#include "query_utils.h"
#include "replication_utils.h"

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_replication.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/join.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <format>
#include <optional>

namespace NYdb::NDump {

using namespace NSQLv1Generated;
using namespace NSQLTranslationV1;

namespace {

TString BuildConnectionString(const NReplication::TConnectionParams& params) {
    return TStringBuilder()
        << (params.GetEnableSsl() ? "grpcs://" : "grpc://")
        << params.GetDiscoveryEndpoint()
        << "/?database=" << params.GetDatabase();
}

inline TString BuildTarget(const char* src, const char* dst) {
    return TStringBuilder() << "  `" << src << "` AS `" << dst << "`";
}

inline TString Quote(const char* value) {
    return TStringBuilder() << "'" << value << "'";
}

template <typename StringType>
inline TString Quote(const StringType& value) {
    return Quote(value.c_str());
}

inline TString BuildOption(const char* key, const TString& value) {
    return TStringBuilder() << "  " << key << " = " << value << "";
}

inline TString Interval(const TDuration& value) {
    return TStringBuilder() << "Interval('PT" << value.Seconds() << "S')";
}

std::optional<TString> AvailabilityPeriodOption(const NReplication::TReplicationDescription& desc) {
    using EKind = NReplication::TReplicationDescription::EAvailabilityPeriodKind;
    switch (desc.GetAvailabilityPeriodKind()) {
    case EKind::Unlimited:
        return BuildOption("AVAILABILITY_PERIOD", Quote("UNLIMITED"));
    case EKind::Finite: {
        const auto value = *desc.GetAvailabilityPeriod();
        if (value.MicroSeconds() >= NYql::NUdf::MAX_TIMESTAMP) {
            return std::nullopt;
        }

        const auto interval = value.MilliSecondsOfSecond()
            ? TString(std::format("Interval('PT{}.{:03}S')", value.Seconds(), value.MilliSecondsOfSecond()))
            : Interval(value);
        return BuildOption("AVAILABILITY_PERIOD", interval);
    }
    case EKind::Unknown:
    case EKind::Invalid:
        return std::nullopt;
    }
    return std::nullopt;
}

TString GetSecretSettingName(TStringBuf secretName, const TString& secretSettingPrefix) {
    return secretName.StartsWith('/') ? secretSettingPrefix + "_PATH" : secretSettingPrefix + "_NAME";
}

void AddSecretSettingIfNotEmpty(const std::string& secretName, const TString& secretSettingName, TVector<TString>& options) {
    if (!secretName.empty()) {
        options.push_back(BuildOption(GetSecretSettingName(secretName, secretSettingName).c_str(), Quote(secretName)));
    }
}

void AddConnectionOptions(const NReplication::TConnectionParams& connectionParams, TVector<TString>& options) {
    options.push_back(BuildOption("CONNECTION_STRING", Quote(BuildConnectionString(connectionParams))));
    switch (connectionParams.GetCredentials()) {
        case NReplication::TConnectionParams::ECredentials::Static:
            options.push_back(BuildOption("USER", Quote(connectionParams.GetStaticCredentials().User)));
            AddSecretSettingIfNotEmpty(connectionParams.GetStaticCredentials().PasswordSecretName,
                "PASSWORD_SECRET", options);
            break;
        case NReplication::TConnectionParams::ECredentials::OAuth:
            AddSecretSettingIfNotEmpty(connectionParams.GetOAuthCredentials().TokenSecretName,
                "TOKEN_SECRET", options);
            break;
    }
}

TString ExtractTransformationLambdaName(const TString& lambdaCreateQuery) {
    const TString lambdaNameStartPattern = TStringBuilder() << TRANSFER_LAMBDA_DEFAULT_NAME << " = ";
    const TString lambdaNameEndPattern = ";";

    size_t startPos = lambdaCreateQuery.find(lambdaNameStartPattern);
    if (startPos == TString::npos) {
        return "";
    }

    startPos += lambdaNameStartPattern.length();

    size_t endPos = lambdaCreateQuery.rfind(lambdaNameEndPattern);
    if (endPos == TString::npos) {
        return "";
    }

    if (startPos >= endPos) {
        return "";
    }

    return lambdaCreateQuery.substr(startPos, endPos - startPos);
}

void CleanQuery(TString& query, const TString& patternToRemove) {
    if (patternToRemove.empty()) {
        return;
    }

    size_t patternLength = patternToRemove.length();
    size_t position;
    while ((position = query.find(patternToRemove)) != TString::npos) {
        query.erase(position, patternLength);
    }
}

bool RewriteReplicationOrTransfer(
    TString& query, TStringBuf restoreRoot, TStringBuf dbPath, TRule_sql_stmt_core::AltCase expected, NYql::TIssues& issues) {
    // Archive metadata preceding a transfer lambda would otherwise become part of its stored SQL.
    const auto sql = StripBackupHeaders(query);
    TRule_sql_query ast;
    TQueryTokens parsed;
    if (!parsed.Parse(sql, ast, issues)) {
        return false;
    }

    const auto createStatement = [expected](const TRule_sql_stmt& stmt) {
        const auto& core = stmt.GetRule_sql_stmt_core2();
        return !stmt.HasBlock1() && core.GetAltCase() == expected ? &core : nullptr;
    };
    const auto& list = ast.GetAlt_sql_query1().GetRule_sql_stmt_list1().GetBlock2();
    const auto* stmt = createStatement(list.GetRule_sql_stmt1());
    for (const auto& next : list.GetBlock2()) {
        if (stmt) {
            break;
        }

        stmt = createStatement(next.GetRule_sql_stmt2());
    }

    if (!stmt) {
        issues.AddIssue("Expected a CREATE statement for the object being restored");
        return false;
    }

    const TString databasePrefix = GetDatabase(query) + '/';
    const auto backupRoot = GetBackupRoot(query);
    const auto nameToken = [&](const TRule_object_ref& ref) -> TString& {
        return parsed.Tokens.at(ref.GetRule_id_or_at2().GetRule_an_id_or_type2().GetStartTokenIndex()).Content;
    };

    // Keep relocating both source and destination for compatibility. A remote source can have the same database path.
    bool valid = true;
    const auto rewritePath = [&](const TRule_object_ref& ref) {
        auto& token = nameToken(ref);

        if (!token.StartsWith('`')) {
            return;
        }

        const auto path = NKikimr::UnquoteYqlIdentifier(token);
        if (!path) {
            issues.AddIssue(TStringBuilder() << "Invalid quoted identifier: " << token);
            valid = false;
        } else if (path->StartsWith('/') && path->StartsWith(databasePrefix)) {
            const auto relocated = RewriteAbsolutePath(*path, backupRoot, restoreRoot);
            if (relocated != *path) {
                token = NKikimr::QuoteYqlIdentifier(relocated);
            }
        }
    };

    if (stmt->HasAlt_sql_stmt_core33()) {
        const auto& create = stmt->GetAlt_sql_stmt_core33().GetRule_create_replication_stmt1();
        nameToken(create.GetRule_object_ref4()) = NKikimr::QuoteYqlIdentifier(dbPath);

        const auto rewriteTarget = [&](const TRule_replication_target& target) {
            rewritePath(target.GetRule_object_ref1());
            rewritePath(target.GetRule_object_ref3());
        };
        rewriteTarget(create.GetRule_replication_target6());

        for (const auto& next : create.GetBlock7()) {
            rewriteTarget(next.GetRule_replication_target2());
        }
    } else {
        const auto& create = stmt->GetAlt_sql_stmt_core58().GetRule_create_transfer_stmt1();
        nameToken(create.GetRule_object_ref3()) = NKikimr::QuoteYqlIdentifier(dbPath);
        rewritePath(create.GetRule_object_ref5());
        rewritePath(create.GetRule_object_ref7());
    }

    if (!valid) {
        return false;
    }

    query = QueryText(parsed.Tokens, GetTokenIndexRange(ast), { .IsSurroundingTriviaIncluded = true });
    return true;
}

} // anonymous namespace

TString BuildCreateReplicationQuery(
    const TString& db,
    const TString& backupRoot,
    const TString& name,
    const NReplication::TReplicationDescription& desc)
{
    TVector<TString> targets(::Reserve(desc.GetItems().size()));
    for (const auto& item : desc.GetItems()) {
        if (!item.DstPath.ends_with("/indexImplTable")) { // TODO(ilnaz): get rid of this hack
            targets.push_back(BuildTarget(item.SrcPath.c_str(), item.DstPath.c_str()));
        }
    }

    TVector<TString> opts(::Reserve(6 /* max options */));

    const auto& params = desc.GetConnectionParams();
    AddConnectionOptions(params, opts);

    if (auto option = AvailabilityPeriodOption(desc)) {
        opts.push_back(std::move(*option));
    }
    opts.push_back(BuildOption("CONSISTENCY_LEVEL", Quote(ToString(desc.GetConsistencyLevel()))));
    if (desc.GetConsistencyLevel() == NReplication::TReplicationDescription::EConsistencyLevel::Global) {
        opts.push_back(BuildOption("COMMIT_INTERVAL", Interval(desc.GetGlobalConsistency().GetCommitInterval())));
    }

    return std::format(
        "-- database: \"{}\"\n"
        "-- backup root: \"{}\"\n"
        "CREATE ASYNC REPLICATION `{}`\n"
        "FOR\n"
        "{}\n"
        "WITH (\n"
        "{}\n"
        ");",
        db.c_str(),
        backupRoot.c_str(),
        name.c_str(),
        JoinSeq(",\n", targets).c_str(),
        JoinSeq(",\n", opts).c_str()
    );
}

TString BuildCreateTransferQuery(
    const TString& db,
    const TString& backupRoot,
    const TString& name,
    const NReplication::TTransferDescription& desc)
{
    TVector<TString> options(::Reserve(7));

    const auto& connectionParams = desc.GetConnectionParams();
    AddConnectionOptions(connectionParams, options);
    if (!desc.GetConsumerName().empty()) {
        options.push_back(BuildOption("CONSUMER", Quote(desc.GetConsumerName())));
    }

    const auto& batchingSettings = desc.GetBatchingSettings();
    options.push_back(BuildOption("BATCH_SIZE_BYTES", ToString(batchingSettings.SizeBytes)));
    options.push_back(BuildOption("FLUSH_INTERVAL", Interval(batchingSettings.FlushInterval)));

    TString lambdaCreateQuery = desc.GetTransformationLambda().c_str();
    TString lambdaName = ExtractTransformationLambdaName(lambdaCreateQuery);

    TString cleanedLambdaCreateQuery = lambdaCreateQuery;
    CleanQuery(cleanedLambdaCreateQuery, "PRAGMA OrderedColumns;");
    CleanQuery(cleanedLambdaCreateQuery, TStringBuilder() << TRANSFER_LAMBDA_DEFAULT_NAME << " = " << lambdaName << ";");

    return std::format(
        "-- database: \"{}\"\n"
        "-- backup root: \"{}\"\n"
        "{}\n\n"
        "CREATE TRANSFER `{}`\n"
        "FROM `{}` TO `{}` USING {}\n"
        "WITH (\n"
        "{}\n"
        ");",
        db.c_str(),
        backupRoot.c_str(),
        cleanedLambdaCreateQuery.c_str(),
        name.c_str(),
        desc.GetSrcPath().c_str(), desc.GetDstPath().c_str(), lambdaName.c_str(),
        JoinSeq(",\n", options).c_str()
    );
}

bool RewriteCreateAsyncReplicationQueryNoSecrets(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    return RewriteReplicationOrTransfer(query, dbRestoreRoot, dbPath, TRule_sql_stmt_core::kAltSqlStmtCore33, issues);
}

bool RewriteCreateTransferQueryNoSecrets(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    return RewriteReplicationOrTransfer(query, dbRestoreRoot, dbPath, TRule_sql_stmt_core::kAltSqlStmtCore58, issues);
}

bool RewriteCreateAsyncReplicationQuery(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    if (!RewriteQuerySecretsNoCheck(query, dbRestoreRoot, issues)) {
        return false;
    }
    return RewriteCreateAsyncReplicationQueryNoSecrets(query, dbRestoreRoot, dbPath, issues);
}

bool RewriteCreateTransferQuery(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    if (!RewriteQuerySecretsNoCheck(query, dbRestoreRoot, issues)) {
        return false;
    }
    return RewriteCreateTransferQueryNoSecrets(query, dbRestoreRoot, dbPath, issues);
}

} // namespace NYdb::NDump
