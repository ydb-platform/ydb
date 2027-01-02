#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <yql/essentials/parser/lexer_common/lexer.h>

#include <string>
#include <string_view>

namespace NYql {
    class TIssues;
}

namespace NSQLv1Generated {
    class TRule_sql_query;
}

namespace NYdb::NDump {

struct TSecretSetting {
    TString Name;
    TString Value;
};

bool SqlToProtoAst(const TString& queryStr, NSQLv1Generated::TRule_sql_query& queryProto, NYql::TIssues& issues);
bool Format(const TString& query, TString& formattedQuery, NYql::TIssues& issues);

struct TQueryTokens {
    NSQLTranslation::TParsedTokenList Tokens;

    bool Parse(const TString& sql, NSQLv1Generated::TRule_sql_query& ast, NYql::TIssues& issues);
};

bool ValidateTableRefs(const NSQLv1Generated::TRule_sql_query& query, NYql::TIssues& issues);

TString RewriteAbsolutePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot);
bool RewriteTableRefs(TString& query, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix, NYql::TIssues& issues);
bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues);

TString StripBackupHeaders(TStringBuf query);
TString GetBackupRoot(const TString& query);
TString GetDatabase(const TString& query);
TVector<TSecretSetting> GetSecretSettings(const TString& query);

std::string KeyValueToString(std::string_view key, std::string_view value);

bool IsSchemaSecret(TStringBuf secretName);

void RewriteSecretSettings(
    TVector<TSecretSetting>& secretSettings,
    const TString& database,
    const TString& dbRestoreRoot);

bool RewriteQuerySecrets(
    TString& query,
    TVector<TSecretSetting>& secretSettings,
    NYql::TIssues issues);

bool RewriteQuerySecretsNoCheck(
    TString& query,
    const TString& dbRestoreRoot,
    NYql::TIssues& issues);

} // NYdb::NDump
