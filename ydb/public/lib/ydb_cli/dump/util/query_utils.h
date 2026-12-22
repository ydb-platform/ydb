#pragma once

#include <yql/essentials/parser/lexer_common/lexer.h>

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <deque>
#include <memory>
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

namespace NSQLTranslationV1 {
struct TTokenIndexRange;
}

namespace NSQLv1Generated {
class TRule_bind_parameter;
class TRule_cluster_expr;
class TRule_expr;
class TRule_named_nodes_stmt;
class TRule_named_single_source;
class TRule_object_ref;
class TRule_pragma_stmt;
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

class TReferenceRewriterBase {
public:
    // An empty restore root checks references for backup without changing the SQL.
    TReferenceRewriterBase(TQueryTokens& query, const TString& backupDatabase, TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot, TString objectDescription, NYql::TIssues& issues);
    virtual ~TReferenceRewriterBase();

    bool Visit(const google::protobuf::Message& root);
    TString ImplicitPrefixPragma() const;
    bool UsesExternalCluster() const;

protected:
    virtual bool VisitSpecific(const google::protobuf::Message& message);
    void VisitTable(const NSQLv1Generated::TRule_cluster_expr* cluster, bool temporary, std::optional<ui32> pathToken,
        const NSQLTranslationV1::TTokenIndexRange& range, const NSQLv1Generated::TRule_named_single_source* source = nullptr);

private:
    class TPathRewriter;

    struct TPathPrefix {
        TString Backup;
        TString Restore;
    };

    struct TCteBinding {
        TString Name;
        const TCteBinding* Outer = nullptr;
    };

    struct TTableReference {
        ui32 TokenIndex = 0;
        TString Path;
        const TCteBinding* VisibleCte = nullptr;
        const NSQLv1Generated::TRule_named_single_source* Source = nullptr;
        TString RelocatedPath;
    };

    void BindCte(TString name);
    static bool IsVisibleCte(const TCteBinding* binding, const TString& name);
    TString BindingName(const NSQLv1Generated::TRule_bind_parameter& binding);
    bool IsSourceExpression(const NSQLv1Generated::TRule_expr& expr);
    void VisitAssignment(const NSQLv1Generated::TRule_named_nodes_stmt& stmt);
    void VisitScopedReferences(const google::protobuf::Message& root, const google::protobuf::Message* parameters = nullptr);
    void VisitReferences(const google::protobuf::Message& root);
    void RewriteTables();
    TString CommonTablePrefix() const;
    TString PragmaStringValue(TStringBuf token);
    TString QuotePrefix(TStringBuf path) const;
    TString IdentifierValue(TStringBuf token);
    const TPathPrefix& LocalPrefix() const;
    void UseImplicitPrefix();
    void Warn(const NSQLTranslationV1::TTokenIndexRange& range);
    bool RewriteCluster(const NSQLv1Generated::TRule_cluster_expr& cluster, bool allowBinding);
    void RewritePragma(const NSQLv1Generated::TRule_pragma_stmt& stmt);

    TPathPrefix GlobalPrefix;
    TPathPrefix ProviderPrefix;
    TPathPrefix ClusterPrefix;
    std::optional<ui32> GlobalPrefixReset;
    bool ExternalCluster = false;
    THashSet<TString> NamedSources;
    std::deque<TCteBinding> CteBindings;
    const TCteBinding* VisibleCte = nullptr;
    TVector<TTableReference> Tables;
    std::unique_ptr<TPathRewriter> Paths;
    NSQLTranslation::TParsedTokenList& Tokens;
    bool AnsiLexer;
    TString BackupDatabase;
    TStringBuf RestoreRoot;
    TString RestoreDatabase;
    TString ObjectDescription;
    NYql::TIssues& Issues;
    bool Failed = false;
    bool NeedsImplicitPrefix = false;
    bool HasPathPrefixPragma = false;
    TString LiteralTablePrefix;
};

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
