#pragma once

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <string>
#include <string_view>

namespace NYql {
    class TIssues;
}

namespace NSQLv1Generated {
    class TRule_sql_query;
}

namespace NYdb::NDump {

struct TQueryStringSetting {
    TString Name;
    TString Value;
    size_t Offset = 0;
    size_t Length = 0;
};

bool SqlToProtoAst(const TString& queryStr, NSQLv1Generated::TRule_sql_query& queryProto, NYql::TIssues& issues);
bool Format(const TString& query, TString& formattedQuery, NYql::TIssues& issues);

bool ValidateTableRefs(const NSQLv1Generated::TRule_sql_query& query, NYql::TIssues& issues);

TString RewriteAbsolutePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot);
bool RewriteTableRefs(TString& query, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix, NYql::TIssues& issues);
bool RewriteObjectRefs(TString& query, TStringBuf restoreRoot, NYql::TIssues& issues);
bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues);

TString GetBackupRoot(const TString& query);
TString GetDatabase(const TString& query);
const TVector<TString>& GetSecretSettingNames();
TVector<TQueryStringSetting> GetSecretSettings(const TString& query);

bool RewriteExternalObjectName(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues);

// Locate string assignments in external object dumps and retain their byte ranges.
TVector<TQueryStringSetting> GetQueryStringSettings(
    const TString& query,
    const TVector<TString>& names,
    NYql::TIssues& issues);

// Escape the contents of a single-quoted SQL literal, without the surrounding quotes.
TString EscapeSqlString(TStringBuf value);

std::string KeyValueToString(std::string_view key, std::string_view value);

bool IsSchemaSecret(TStringBuf secretName);

void RewriteSecretSettings(
    TVector<TQueryStringSetting>& secretSettings,
    const TString& database,
    const TString& dbRestoreRoot);

bool RewriteQuerySettings(
    TString& query,
    const TVector<TQueryStringSetting>& settings,
    NYql::TIssues& issues);

bool RewriteQuerySecrets(
    TString& query,
    TVector<TQueryStringSetting>& secretSettings,
    NYql::TIssues issues);

bool RewriteQuerySecretsNoCheck(
    TString& query,
    const TString& dbRestoreRoot,
    NYql::TIssues& issues);

} // NYdb::NDump
