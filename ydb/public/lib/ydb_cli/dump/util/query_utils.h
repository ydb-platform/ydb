#pragma once

#include <yql/essentials/parser/lexer_common/lexer.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>
#include <string>
#include <string_view>

namespace google::protobuf {
class Message;
}

namespace NYql {
class TIssues;
}

namespace NSQLTranslation {
struct TTranslationSettings;
}

namespace NSQLv1Generated {
class TRule_object_ref;
class TRule_sql_query;
class TRule_sql_stmt_core;
}

namespace NYdb::NDump {

struct TSecretSetting {
    TString Name;
    TString Value;
};

bool SqlToProtoAst(const TString& queryStr, NSQLv1Generated::TRule_sql_query& queryProto, NYql::TIssues& issues, NSQLTranslation::TTranslationSettings* parsedSettings = nullptr);
bool Format(const TString& query, TString& formattedQuery, NYql::TIssues& issues);

struct TQueryTokens {
    NSQLTranslation::TParsedTokenList Tokens;
    bool AnsiLexer = false;

    bool Parse(const TString& sql, NSQLv1Generated::TRule_sql_query& ast, NYql::TIssues& issues);
    TStringBuf LexerDirective() const;
};

struct TReferenceRewriteResult {
    TString ImplicitPrefixPragma;
    bool UsesExternalCluster = false;
};

// An empty restore root checks references for backup without changing the SQL.
std::optional<TReferenceRewriteResult> RewriteQueryReferences(TQueryTokens& query, const google::protobuf::Message& root,
    const TString& backupDatabase, TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf objectDescription,
    NYql::TIssues& issues);

TString RewriteAbsolutePath(const TString& path, TStringBuf backupRoot, TStringBuf restoreRoot);
using TCreateTargetSelector = const NSQLv1Generated::TRule_object_ref* (*)(const NSQLv1Generated::TRule_sql_stmt_core&);
bool RewriteObjectRefs(TString& query, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf dbPath,
    TCreateTargetSelector selectTarget, NYql::TIssues& issues);
bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues);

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
