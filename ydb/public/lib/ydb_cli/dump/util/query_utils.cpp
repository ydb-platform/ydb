#include "query_utils.h"

#include <ydb/library/sql_identifier/ansi_quoted.h>
#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/public/lib/ydb_cli/common/ydb_path.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/format/sql_format.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/parse_tree.h>
#include <yql/essentials/sql/v1/proto_parser/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <library/cpp/protobuf/util/simple_reflection.h>

#include <re2/re2.h>

#include <util/folder/pathsplit.h>
#include <util/generic/hash_set.h>
#include <util/stream/str.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/strip.h>
#include <util/string/subst.h>

#include <deque>
#include <format>
#include <functional>
#include <optional>

namespace NYdb::NDump {

using namespace NSQLv1Generated;
using namespace NSQLTranslationV1;

namespace {

constexpr TStringBuf DatabaseHeader = R"(-- database: ")";
constexpr TStringBuf BackupRootHeader = R"(-- backup root: ")";

class TAbsolutePathRewriter {
public:
    TAbsolutePathRewriter(const TString& backupDatabase, const TString& restoreDatabase, TStringBuf backupRoot, TStringBuf restoreRoot, NYql::TIssues& issues)
        : BackupDatabase(NConsoleClient::CanonizeYdbPath(backupDatabase))
        , RestoreDatabase(NConsoleClient::CanonizeYdbPath(restoreDatabase))
        , BackupRoot(backupRoot)
        , RestoreRoot(restoreRoot)
        , Issues(issues)
    {
        SetupRootPath(BackupRoot, BackupDatabase, "backup", BackupRootSplit);
        SetupRootPath(RestoreRoot, RestoreDatabase, "restore", RestoreRootSplit);

        if (!InvalidPathsReason) {
            SameBackupRoots = JoinPathWithDatabase(BackupDatabase, BackupRootSplit) == JoinPathWithDatabase(RestoreDatabase, RestoreRootSplit);
        }
    }

    TString RelocateAbsolute(const TString& path) {
        return RelocateAbsolutePath(path).value_or(path);
    }

protected:
    static std::pair<TPathSplitUnix, size_t> AbsolutePathToRelative(const TPathSplitUnix& absolutePath, const TPathSplitUnix& relativeToPath) {
        size_t matchedParts = 0;
        while (matchedParts < absolutePath.size() && matchedParts < relativeToPath.size() && absolutePath[matchedParts] == relativeToPath[matchedParts]) {
            ++matchedParts;
        }

        TPathSplitUnix relativePathSplit;
        for (size_t unmatchedParts = matchedParts + 1; unmatchedParts <= relativeToPath.size(); ++unmatchedParts) {
            relativePathSplit.AppendComponent("..");
        }

        relativePathSplit.AppendMany(absolutePath.begin() + matchedParts, absolutePath.end());
        return {relativePathSplit, relativeToPath.size() - matchedParts};
    }

    std::optional<TString> RelocateAbsolutePath(const TString& path, bool pathCanonized = false) {
        if (InvalidPathsReason) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << ": " << InvalidPathsReason);
            return std::nullopt;
        }

        if (SameBackupRoots) {
            return path;
        }

        const auto& canonizedPath = pathCanonized ? path : NConsoleClient::CanonizeYdbPath(path);
        TStringBuf pathBuf(canonizedPath);
        if (!pathBuf.SkipPrefix(BackupDatabase) || (pathBuf && !pathBuf.StartsWith('/'))) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << " outside backup database " << BackupDatabase.Quote());
            return std::nullopt;
        }

        const TPathSplitUnix pathSplit(pathBuf);
        if (!IsPathCanonized(pathBuf, pathSplit)) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << " that contains dot segments");
            return std::nullopt;
        }

        auto [relativePath, unmatchedParts] = AbsolutePathToRelative(pathSplit, BackupRootSplit);
        if (unmatchedParts > RestoreRootSplit.size()) {
            unmatchedParts -= RestoreRootSplit.size();
            Warn(TStringBuilder() << "Path " << path.Quote() << " resolves outside restore database " << RestoreDatabase.Quote()
                                  << " from restore folder " << JoinPathWithDatabase(RestoreDatabase, RestoreRootSplit).Quote()
                                  << ", skipped " << unmatchedParts << (unmatchedParts == 1 ? " path segment" : " path segments"));
        } else {
            unmatchedParts = 0;
        }

        return JoinPathWithDatabase(RestoreDatabase, TPathSplitUnix(RestoreRootSplit).AppendMany(relativePath.begin() + unmatchedParts, relativePath.end()));
    }

    void Warn(const TString& message) {
        Issues.AddIssue(message);
        Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
    }

    const TString BackupDatabase;
    const TString RestoreDatabase;
    TPathSplitUnix BackupRootSplit;
    TPathSplitUnix RestoreRootSplit;
    bool SameBackupRoots = false;

private:
    static TString JoinPathWithDatabase(const TString& database, const TPathSplitUnix& path) {
        return NConsoleClient::CanonizeYdbPath(NConsoleClient::JoinYdbPath({database, path.Reconstruct()}));
    }

    static bool IsPathCanonized(TStringBuf path, const TPathSplitUnix& pathSplit) {
        if (path != pathSplit.Reconstruct()) {
            return false;
        }
        return pathSplit.empty() || pathSplit.front() != "..";
    }

    void SetupRootPath(TString& path, const TString& database, const TString& name, TPathSplitUnix& destination) {
        if (path && !path.StartsWith('/') && !database) {
            InvalidPathsReason = TStringBuilder() << "cannot resolve relative " << name << " root " << path.Quote() << " without a database";
            return;
        }

        path = NConsoleClient::CanonizeYdbPath(path);

        TStringBuf pathBuf(path);
        if (!pathBuf.SkipPrefix(database) || (pathBuf && !pathBuf.StartsWith('/'))) {
            InvalidPathsReason = TStringBuilder() << name << " root " << path.Quote() << " is outside " << name << " database " << database.Quote();
            return;
        }

        if (path = pathBuf) {
            destination = TPathSplitUnix(path);
            if (!IsPathCanonized(path, destination)) {
                InvalidPathsReason = TStringBuilder() << name << " root " << path.Quote() << " path contains dot only segments";
                return;
            }
        }
    }

    TString BackupRoot;
    TString RestoreRoot;
    TString InvalidPathsReason;
    NYql::TIssues& Issues;
};

std::optional<TString> DecodeIdentifier(TStringBuf token) {
    if (token.StartsWith('`')) {
        return NKikimr::UnquoteYqlIdentifier(token);
    }

    if (token.size() >= 2 && token.StartsWith('"') && token.EndsWith('"')) {
        return NKikimr::UnescapeAnsiQuoted(token);
    }

    return TString(token);
}

TString GetToken(TStringInput query, TStringBuf pattern) {
    TString line;
    while (query.ReadLine(line)) {
        StripInPlace(line);

        if (line.StartsWith(pattern)) {
            return TString(TStringBuf(line).Skip(pattern.size()).Chop(1 /* last " */));
        }
    }

    return "";
}

void VisitQueryFields(const NProtoBuf::Message& msg, const std::function<bool(const NProtoBuf::Message&)>& callback) {
    const auto* md = msg.GetDescriptor();
    for (int i = 0; i < md->field_count(); ++i) {
        const auto* fd = md->field(i);
        NProtoBuf::TConstField field(msg, fd);
        if (field.IsMessage()) {
            for (size_t j = 0; j < field.Size(); ++j) {
                const auto& message = *field.Get<NProtoBuf::Message>(j);
                if (callback(message)) {
                    VisitQueryFields(message, callback);
                }
            }
        }
    }
}

class TReferenceRewriter final {
public:
    TReferenceRewriter(TQueryTokens& query, const TString& backupDatabase, TStringBuf backupRoot, const TString& restoreDatabase,
        TStringBuf restoreRoot, TStringBuf objectDescription, NYql::TIssues& issues)
        : Paths(backupDatabase, restoreDatabase, backupRoot, restoreRoot, issues)
        , Tokens(query.Tokens)
        , AnsiLexer(query.AnsiLexer)
        , BackupDatabase(backupDatabase)
        , RestoreRoot(restoreRoot)
        , RestoreDatabase(restoreDatabase)
        , ObjectDescription(objectDescription)
        , Issues(issues)
    {
    }

    std::optional<TReferenceRewriteResult> Rewrite(const NProtoBuf::Message& root) {
        VisitQueryFields(root, [&](const NProtoBuf::Message& message) {
            const auto* stmt = dynamic_cast<const TRule_sql_stmt_core*>(&message);
            if (!stmt) {
                return true;
            }

            if (stmt->HasAlt_sql_stmt_core1()) {
                RewritePragma(stmt->GetAlt_sql_stmt_core1().GetRule_pragma_stmt1());
            }

            return false;
        });

        VisitReferences(root);
        RewriteTables();

        if (Failed) {
            return std::nullopt;
        }

        return TReferenceRewriteResult{ .ImplicitPrefixPragma = ImplicitPrefixPragma(), .UsesExternalCluster = ExternalCluster };
    }

private:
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
        TString RelocatedPath;
    };

    class TPathRewriter final: public TAbsolutePathRewriter {
    public:
        using TAbsolutePathRewriter::TAbsolutePathRewriter;

        void SetPathPrefix(const TString& backupPathPrefix, const TString& restorePathPrefix) {
            BackupPathPrefix = backupPathPrefix ? backupPathPrefix : BackupDatabase;
            RestorePathPrefix = restorePathPrefix ? restorePathPrefix : RestoreDatabase;
            BackupPathPrefixSplit = CanonizePrefix(BackupPathPrefix);
            RestorePathPrefixSplit = CanonizePrefix(RestorePathPrefix);
        }

        TString Relocate(const TString& path) {
            if (path.StartsWith('/')) {
                return RelocateAbsolute(path);
            }

            return RelocateRelativePath(path);
        }

        TString CommonTablePrefix(const TVector<TTableReference>& tables) const {
            TStringBuf relativePrefix;
            for (const auto& table : tables) {
                if (table.Path.StartsWith('/') || table.Path == table.RelocatedPath) {
                    continue;
                }

                TStringBuf prefix(table.RelocatedPath);
                const TPathSplitUnix path(table.Path);
                if (!path.empty() && prefix.ChopSuffix(path.Reconstruct()) && prefix.ChopSuffix("/") && prefix) {
                    relativePrefix = prefix;
                    // A leading ".." leaves the prefix ambiguous until we see a path below it.
                    if (path.front() != "..") {
                        break;
                    }
                }
            }

            if (!relativePrefix) {
                return {};
            }

            const auto common = TPathSplitUnix(RestorePathPrefixSplit).ParsePart(relativePrefix);
            for (const auto& table : tables) {
                if (!table.Path.StartsWith('/') &&
                    TPathSplitUnix(common).ParsePart(table.Path) != TPathSplitUnix(RestorePathPrefixSplit).ParsePart(table.RelocatedPath)) {
                    return {};
                }
            }

            return common.Reconstruct();
        }

    private:
        static TPathSplitUnix CanonizePrefix(TStringBuf prefix) {
            TPathSplitUnix split(prefix);
            split.IsAbsolute = !prefix.empty();
            return split;
        }

        TString RelocateRelativePath(const TString& path) {
            if (SameBackupRoots && BackupPathPrefixSplit.IsAbsolute == RestorePathPrefixSplit.IsAbsolute &&
                BackupPathPrefixSplit == RestorePathPrefixSplit) {
                return path;
            }

            const TPathSplitUnix pathSplit(path);
            const auto absolutePath = TPathSplitUnix(BackupPathPrefixSplit).AppendMany(pathSplit.begin(), pathSplit.end()).Reconstruct();
            const auto& relocatedPath = RelocateAbsolutePath(absolutePath, /* pathCanonized */ true);
            if (!relocatedPath) {
                return path;
            }

            return AbsolutePathToRelative(TPathSplitUnix(*relocatedPath), RestorePathPrefixSplit).first.Reconstruct();
        }

        TPathSplitUnix BackupPathPrefixSplit;
        TPathSplitUnix RestorePathPrefixSplit;
        TString BackupPathPrefix;
        TString RestorePathPrefix;
    };

    static TString AbsolutePath(TStringBuf path, TStringBuf prefix) {
        if (path.StartsWith('/')) {
            return TString(path);
        }

        TPathSplitUnix split(prefix);
        const TPathSplitUnix relative(path);
        split.AppendMany(relative.begin(), relative.end());
        return split.Reconstruct();
    }

    void BindCte(TString name) {
        // Queued table references keep their lexical scope until their paths are rewritten.
        VisibleCte = &CteBindings.emplace_back(TCteBinding{ std::move(name), VisibleCte });
    }

    static bool IsVisibleCte(const TCteBinding* binding, const TString& name) {
        for (; binding; binding = binding->Outer) {
            if (binding->Name == name) {
                return true;
            }
        }

        return false;
    }

    TString BindingName(const TRule_bind_parameter& binding) {
        return IdentifierValue(Tokens.at(binding.GetEndTokenIndex()).Content);
    }

    bool IsSourceExpression(const TRule_expr& expr) {
        auto range = GetTokenIndexRange(expr);
        bool isSource = false;
        VisitQueryFields(expr, [&](const NProtoBuf::Message& message) {
            if (const auto* binding = dynamic_cast<const TRule_bind_parameter*>(&message)) {
                if (GetTokenIndexRange(*binding) == range) {
                    isSource = NamedSources.contains(BindingName(*binding));
                }

                return false;
            }

            if (const auto* parens = dynamic_cast<const TRule_smart_parenthesis*>(&message)) {
                if (GetTokenIndexRange(*parens) != range || !parens->GetBlock2().HasAlt1()) {
                    return false;
                }

                const auto* tuple = GetTupleOrExpr(*parens);
                if (!tuple || !IsOnlySubExpr(parens->GetBlock2().GetAlt1().GetRule_select_subexpr1())) {
                    isSource = true;
                    return false;
                }

                if (tuple->HasBlock2() || !tuple->GetBlock3().empty() || tuple->HasBlock4()) {
                    return false;
                }

                // Parentheses around a single expression preserve its binding.
                range = GetTokenIndexRange(tuple->GetRule_expr1());
            }

            return !isSource;
        });
        return isSource;
    }

    void VisitAssignment(const TRule_named_nodes_stmt& stmt) {
        const auto& rhs = stmt.GetBlock3();
        const bool isSource = rhs.HasAlt2() || IsSourceExpression(rhs.GetAlt1().GetRule_expr1());
        VisitReferences(rhs);

        // The right-hand side can read the previous binding of the same name.
        VisitQueryFields(stmt.GetRule_bind_parameter_list1(), [&](const NProtoBuf::Message& message) {
            if (const auto* binding = dynamic_cast<const TRule_bind_parameter*>(&message)) {
                auto name = BindingName(*binding);
                if (isSource && name != "_") {
                    NamedSources.insert(std::move(name));
                } else {
                    NamedSources.erase(name);
                }

                return false;
            }

            return true;
        });
    }

    void VisitScopedReferences(const NProtoBuf::Message& root, const NProtoBuf::Message* parameters = nullptr) {
        auto outerSources = NamedSources;
        const bool outerCluster = ExternalCluster;

        if (const auto* binding = dynamic_cast<const TRule_bind_parameter*>(parameters)) {
            NamedSources.erase(BindingName(*binding));
        } else if (parameters) {
            VisitQueryFields(*parameters, [&](const NProtoBuf::Message& message) {
                if (const auto* binding = dynamic_cast<const TRule_bind_parameter*>(&message)) {
                    NamedSources.erase(BindingName(*binding));
                    return false;
                }

                return true;
            });
        }

        VisitReferences(root);
        NamedSources.swap(outerSources);
        ExternalCluster = outerCluster;
    }

    void VisitReferences(const NProtoBuf::Message& root) {
        VisitQueryFields(root, [&](const NProtoBuf::Message& message) {
            if (const auto* stmt = dynamic_cast<const TRule_named_nodes_stmt*>(&message)) {
                VisitAssignment(*stmt);
            } else if (const auto* def = dynamic_cast<const TRule_define_action_or_subquery_stmt*>(&message)) {
                VisitScopedReferences(def->GetRule_define_action_or_subquery_body8(), def->HasBlock5() ? &def->GetBlock5() : nullptr);
                NamedSources.erase(BindingName(def->GetRule_bind_parameter3()));
            } else if (const auto* body = dynamic_cast<const TRule_define_action_or_subquery_body*>(&message)) {
                VisitScopedReferences(*body);
            } else if (const auto* lambda = dynamic_cast<const TRule_lambda*>(&message); lambda && lambda->HasBlock2()) {
                VisitScopedReferences(lambda->GetBlock2(), &lambda->GetRule_smart_parenthesis1());
            } else if (const auto* loop = dynamic_cast<const TRule_for_stmt*>(&message)) {
                VisitReferences(loop->GetRule_expr6());
                VisitScopedReferences(loop->GetRule_do_stmt7(), &loop->GetRule_bind_parameter4());

                if (loop->HasBlock8()) {
                    VisitReferences(loop->GetBlock8());
                }
            } else if (const auto* decl = dynamic_cast<const TRule_declare_stmt*>(&message)) {
                NamedSources.erase(BindingName(decl->GetRule_bind_parameter2()));
            } else if (const auto* imported = dynamic_cast<const TRule_named_bind_parameter*>(&message)) {
                NamedSources.erase(
                    BindingName(imported->HasBlock2() ? imported->GetBlock2().GetRule_bind_parameter2() : imported->GetRule_bind_parameter1()));
            } else if (const auto* materialize = dynamic_cast<const TRule_materialize_stmt*>(&message)) {
                VisitReferences(*materialize);
                NamedSources.insert(BindingName(materialize->GetRule_bind_parameter4()));
            } else if (const auto* use = dynamic_cast<const TRule_use_stmt*>(&message)) {
                ExternalCluster = RewriteCluster(use->GetRule_cluster_expr2(), /* allowBinding */ false);
            } else if (dynamic_cast<const TRule_select_stmt*>(&message) || dynamic_cast<const TRule_select_subexpr*>(&message) ||
                       dynamic_cast<const TRule_select_unparenthesized_stmt*>(&message)) {
                const auto* outerCte = VisibleCte;
                VisitReferences(message);
                VisibleCte = outerCte;
            } else if (const auto* binding = dynamic_cast<const TRule_cte_binding*>(&message)) {
                const auto& key = binding->GetRule_cte_key2().GetRule_id_table_or_type1();
                auto name = IdentifierValue(Tokens.at(key.GetStartTokenIndex()).Content);

                // A recursive binding can reference itself. Other bindings become visible after their SELECT.
                if (binding->HasBlock1()) {
                    BindCte(std::move(name));
                }

                VisitReferences(binding->GetRule_cte_value5());

                if (!binding->HasBlock1()) {
                    BindCte(std::move(name));
                }
            } else if (const auto* read = dynamic_cast<const TRule_table_ref*>(&message)) {
                if (VisibleCte) {
                    const auto* name = GetCTERef(*read);
                    if (name && IsVisibleCte(VisibleCte, IdentifierValue(Tokens.at(name->GetStartTokenIndex()).Content))) {
                        return false;
                    }
                }

                const auto* cluster = read->HasBlock1() ? &read->GetBlock1().GetRule_cluster_expr1() : nullptr;
                const auto& key = read->GetBlock3();
                if (!cluster && key.HasAlt2()) {
                    const auto& call = key.GetAlt2();
                    auto name = DecodeIdentifier(Tokens.at(call.GetRule_an_id_expr1().GetStartTokenIndex()).Content);
                    if (call.HasBlock3() && call.GetBlock3().GetBlock2().empty() && name && !NYql::NormalizeName({}, *name) &&
                        *name == "astable") {
                        return true;   // AS_TABLE takes a row expression, which can contain nested reads.
                    }
                }

                if (key.HasAlt3() && !read->HasBlock2() && !key.GetAlt3().HasBlock2() && !key.GetAlt3().HasBlock3() &&
                    NamedSources.contains(BindingName(key.GetAlt3().GetRule_bind_parameter1()))) {
                    return false;
                }

                const auto* table = key.HasAlt1() ? &key.GetAlt1().GetRule_table_key1().GetRule_id_table_or_type1() : nullptr;
                VisitTable(
                    cluster, read->HasBlock2(), table ? std::optional(table->GetStartTokenIndex()) : std::nullopt, GetTokenIndexRange(*read));
                return !table;   // Table function arguments can contain subqueries.
            } else if (const auto* write = dynamic_cast<const TRule_simple_table_ref*>(&message)) {
                // CREATE VIEW uses the bare simple_table_ref_core for its destination.
                VisitWriteTarget(write->GetRule_simple_table_ref_core1());
                return write->HasBlock2();   // Table hints can contain subqueries.
            } else {
                return true;
            }

            return false;
        });
    }

    void UseImplicitPrefix() {
        if (!RestoreRoot || RestoreRoot == RestoreDatabase) {
            return;
        }

        NeedsImplicitPrefix = true;
    }

    TString ImplicitPrefixPragma() const {
        if (LiteralTablePrefix && !ClusterPrefixToken) {
            return TStringBuilder() << "PRAGMA TablePathPrefix('db', " << QuotePrefix(LiteralTablePrefix) << ");";
        }

        if (NeedsImplicitPrefix && !GlobalPrefixReset) {
            return TStringBuilder() << "PRAGMA TablePathPrefix = " << QuotePrefix(RestoreRoot) << ';';
        }

        return {};
    }

    TString QuotePrefix(TStringBuf path) const {
        if (AnsiLexer) {
            return NKikimr::QuoteAnsiStringLiteral(path);
        }

        return TStringBuilder() << '"' << EscapeC(path) << '"';
    }

    TString PragmaStringValue(TStringBuf token) {
        if (token.StartsWith("@@") && token.EndsWith("@@") && token.size() >= 4) {
            TString value(token.SubStr(/* beg */ 2, token.size() - 4));
            SubstGlobal(value, "@@@@", "@@");
            return value;
        }

        if (!token.StartsWith('\'') && !token.StartsWith('"')) {
            return TString(token);
        }

        if (AnsiLexer) {
            return NKikimr::UnescapeAnsiQuoted(token);
        }

        TString value;
        TStringOutput out(value);
        size_t consumed = 0;
        const auto quoted = token.SubStr(1);
        if (NYql::UnescapeArbitraryAtom(quoted, token.front(), &out, &consumed) != NYql::EUnescapeResult::OK || consumed != quoted.size()) {
            Issues.AddIssue(TStringBuilder() << "Invalid path prefix literal in " << ObjectDescription << ": " << token);
            Failed = true;
            return {};
        }

        return value;
    }

    TString IdentifierValue(TStringBuf token) {
        if (auto name = DecodeIdentifier(token)) {
            return std::move(*name);
        }

        Issues.AddIssue(TStringBuilder() << "Invalid quoted identifier in " << ObjectDescription << ": " << token);
        Failed = true;
        return {};
    }

    const TPathPrefix& LocalPrefix() const {
        if (ClusterPrefix.Backup) {
            return ClusterPrefix;
        }

        return ProviderPrefix.Backup ? ProviderPrefix : GlobalPrefix;
    }

    void Warn(const TTokenIndexRange& range) {
        Issues.AddIssue(TStringBuilder() << "Check computed reference " << QueryText(Tokens, range).Quote() << " in " << ObjectDescription
                                         << " before restoring to a different directory");
        Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
    }

    void VisitWriteTarget(const TRule_simple_table_ref_core& target) {
        if (target.HasAlt_simple_table_ref_core1()) {
            const auto& ref = target.GetAlt_simple_table_ref_core1().GetRule_object_ref1();
            const auto& key = ref.GetRule_id_or_at2();
            VisitTable(ref.HasBlock1() ? &ref.GetBlock1().GetRule_cluster_expr1() : nullptr, key.HasBlock1(),
                key.GetRule_an_id_or_type2().GetStartTokenIndex(), GetTokenIndexRange(target));
        } else {
            const auto& ref = target.GetAlt_simple_table_ref_core2();
            VisitTable(
                ref.HasBlock1() ? &ref.GetBlock1().GetRule_cluster_expr1() : nullptr, ref.HasBlock2(), std::nullopt, GetTokenIndexRange(target));
        }
    }

    void VisitTable(const TRule_cluster_expr* cluster, bool temporary, std::optional<ui32> pathToken, const TTokenIndexRange& range) {
        const bool external = cluster ? RewriteCluster(*cluster, /* allowBinding */ !temporary) : ExternalCluster;

        if (temporary) {
            return;
        }

        if (!pathToken) {
            Warn(range);

            if (!external) {
                HasComputedPath = true;

                if (!LocalPrefix().Backup) {
                    UseImplicitPrefix();
                }
            }

            return;
        }

        if (external || !RestoreRoot) {
            return;
        }

        auto path = IdentifierValue(Tokens.at(*pathToken).Content);
        if (!path.StartsWith('/') && !LocalPrefix().Backup && (!BackupDatabase || !RestoreDatabase)) {
            UseImplicitPrefix();

            if (!BackupDatabase) {
                Issues.AddIssue(TStringBuilder() << "The backup does not specify the source database for " << ObjectDescription
                                                 << ". Check that relative path " << path.Quote() << " resolves under "
                                                 << TString(RestoreRoot).Quote());
                Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
                return;
            }
        }

        Tables.push_back({ *pathToken, std::move(path), cluster ? nullptr : VisibleCte, {} });
    }

    void RewriteTables() {
        if (NeedsImplicitPrefix && GlobalPrefixReset) {
            Tokens.at(*GlobalPrefixReset).Content = QuotePrefix(RestoreRoot);
        }

        if (Tables.empty()) {
            return;
        }

        // A computed reference can require a query-wide prefix even after an earlier literal.
        const auto& prefix = LocalPrefix();
        if (prefix.Backup) {
            Paths.SetPathPrefix(prefix.Backup, prefix.Restore);
        } else {
            // Clearing the global prefix makes YDB look up names from the schema root.
            const TString base = GlobalPrefixReset ? "/" : "";
            Paths.SetPathPrefix(base, NeedsImplicitPrefix ? TString(RestoreRoot) : base);
        }

        for (auto& table : Tables) {
            table.RelocatedPath = Paths.Relocate(table.Path);
        }

        if (!HasComputedPath && !NeedsImplicitPrefix && RestoreDatabase) {
            // A later db pragma, even an empty one, overrides a prepended prefix. Reuse its final value.
            LiteralTablePrefix = Paths.CommonTablePrefix(Tables);
            if (LiteralTablePrefix && ClusterPrefixToken) {
                Tokens.at(*ClusterPrefixToken).Content = QuotePrefix(LiteralTablePrefix);
            }
        }

        for (const auto& table : Tables) {
            auto& token = Tokens.at(table.TokenIndex).Content;
            const auto& relocated = LiteralTablePrefix && !table.Path.StartsWith('/') ? table.Path : table.RelocatedPath;
            if (relocated != table.Path) {
                token = NKikimr::QuoteYqlIdentifier(relocated);
            }

            if (IsVisibleCte(table.VisibleCte, relocated)) {
                // Relocation can give a physical table the same name as a visible CTE.
                token.prepend("db.");
            }
        }
    }

    bool RewriteCluster(const TRule_cluster_expr& cluster, bool allowBinding) {
        const auto& key = cluster.GetBlock2();
        if (!key.HasAlt1()) {
            Warn(GetTokenIndexRange(cluster));
            return true;
        }

        const auto& nameNode = key.GetAlt1().GetRule_pure_column_or_named1();
        if (!nameNode.HasAlt_pure_column_or_named2()) {
            Warn(GetTokenIndexRange(cluster));
            return true;
        }

        if (cluster.HasBlock1()) {
            const auto& provider = cluster.GetBlock1().GetRule_an_id1();
            if (!AsciiEqualsIgnoreCase(IdentifierValue(Tokens.at(provider.GetStartTokenIndex()).Content), "kikimr")) {
                return true;
            }
        }

        auto& token = Tokens.at(nameNode.GetStartTokenIndex()).Content;
        const auto name = IdentifierValue(token);
        if (allowBinding && !cluster.HasBlock1() && AsciiEqualsIgnoreCase(name, "bindings")) {
            return ExternalCluster;
        }

        if (name == "db") {
            return false;
        }

        if (AsciiEqualsIgnoreCase(name, "pg_catalog") || AsciiEqualsIgnoreCase(name, "information_schema")) {
            return true;
        }

        if (name == "*") {
            Warn(GetTokenIndexRange(cluster));
        } else if (RestoreRoot) {
            const auto relocated = Paths.RelocateAbsolute(AbsolutePath(name, BackupDatabase));
            if (relocated != name) {
                token = NKikimr::QuoteYqlIdentifier(relocated);
            }
        }

        return true;
    }

    void RewritePragma(const TRule_pragma_stmt& stmt) {
        if (stmt.GetRule_opt_id_prefix_or_type2().HasBlock1()) {
            return;
        }

        auto& pragma = Tokens.at(stmt.GetRule_an_id3().GetStartTokenIndex()).Content;
        auto name = IdentifierValue(pragma);
        if (NYql::NormalizeName({}, name)) {
            return;
        }

        const bool relative = name == "relativepathprefix";
        if (!relative && name != "tablepathprefix") {
            return;
        }

        if (!stmt.HasBlock4()) {
            HasComputedPath = true;
            Warn(GetTokenIndexRange(stmt));
            return;
        }

        const auto& args = stmt.GetBlock4();
        const auto* value = args.HasAlt1() ? &args.GetAlt1().GetRule_pragma_value2() : &args.GetAlt2().GetRule_pragma_value2();
        auto* prefix = &GlobalPrefix;

        if (args.HasAlt2() && !args.GetAlt2().GetBlock3().empty()) {
            const auto scope = PragmaStringValue(Tokens.at(value->GetStartTokenIndex()).Content);
            if (scope == "db") {
                prefix = &ClusterPrefix;
            } else if (scope == "kikimr") {
                prefix = &ProviderPrefix;
            } else {
                return;
            }

            value = &args.GetAlt2().GetBlock3(0).GetRule_pragma_value2();
        }

        if (!value->HasAlt_pragma_value3()) {
            HasComputedPath = true;
            Warn(GetTokenIndexRange(stmt));
            return;
        }

        auto& token = Tokens.at(value->GetStartTokenIndex()).Content;
        const auto path = PragmaStringValue(token);
        const TStringBuf base = relative ? TStringBuf(BackupDatabase) : TStringBuf("/");
        prefix->Backup = relative || path ? TPathSplitUnix(base).ParsePart(path).Reconstruct() : TString();

        if (relative && RestoreRoot) {
            // The relocated prefix can be outside the target database. TablePathPrefix accepts an absolute path.
            pragma = "TablePathPrefix";
        }

        if (prefix == &GlobalPrefix) {
            GlobalPrefixReset = prefix->Backup ? std::nullopt : std::optional(value->GetStartTokenIndex());
        } else if (prefix == &ClusterPrefix) {
            ClusterPrefixToken = value->GetStartTokenIndex();
        }

        if (RestoreRoot && prefix->Backup) {
            prefix->Restore = Paths.RelocateAbsolute(prefix->Backup);
            token = QuotePrefix(prefix->Restore);
        } else {
            prefix->Restore.clear();
        }
    }

    TPathPrefix GlobalPrefix;
    TPathPrefix ProviderPrefix;
    TPathPrefix ClusterPrefix;
    std::optional<ui32> GlobalPrefixReset;
    std::optional<ui32> ClusterPrefixToken;
    bool ExternalCluster = false;
    THashSet<TString> NamedSources;
    std::deque<TCteBinding> CteBindings;
    const TCteBinding* VisibleCte = nullptr;
    TVector<TTableReference> Tables;
    TPathRewriter Paths;
    NSQLTranslation::TParsedTokenList& Tokens;
    bool AnsiLexer;
    TString BackupDatabase;
    TStringBuf RestoreRoot;
    TString RestoreDatabase;
    TStringBuf ObjectDescription;
    NYql::TIssues& Issues;
    bool Failed = false;
    bool NeedsImplicitPrefix = false;
    bool HasComputedPath = false;
    TString LiteralTablePrefix;
};

}   // namespace

std::optional<TReferenceRewriteResult> RewriteQueryReferences(TQueryTokens& query, const NProtoBuf::Message& root, const TString& backupDatabase,
    TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf objectDescription, NYql::TIssues& issues) {
    return TReferenceRewriter(query, backupDatabase, backupRoot, restoreDatabase, restoreRoot, objectDescription, issues).Rewrite(root);
}

TString RewriteAbsolutePath(const TString& path, TStringBuf backupRoot, TStringBuf restoreRoot) {
    NYql::TIssues issues;
    return TAbsolutePathRewriter("", "", backupRoot, restoreRoot, issues).RelocateAbsolute(path);
}

TString GetBackupRoot(const TString& query) {
    // Older C++ dumps stored absolute backup roots without the leading slash.
    auto root = GetToken(query, BackupRootHeader);
    if (root && !root.StartsWith('/')) {
        root.prepend('/');
    }

    return root;
}

TString GetDatabase(const TString& query) {
    return GetToken(query, DatabaseHeader);
}

TVector<TSecretSetting> GetSecretSettings(const TString& query) {
    static const TVector<TString> SECRET_SETTING_NAMES = [] {
        static const TVector<TString> settings = {
            "TOKEN_SECRET",
            "PASSWORD_SECRET",
            "SERVICE_ACCOUNT_SECRET",
            "AWS_ACCESS_KEY_ID_SECRET",
            "AWS_SECRET_ACCESS_KEY_SECRET",
        };
        TVector<TString> result;
        for (const auto& name : settings) {
            result.push_back(name + "_NAME");
            result.push_back(name + "_PATH");
        }

        return result;
    }();

    TVector<TSecretSetting> result;
    for (const auto& settingName : SECRET_SETTING_NAMES) {
        auto secretSettingValue = GetToken(query, settingName + " = '");
        if (!secretSettingValue) {
            continue;
        }
        if (secretSettingValue.EndsWith("'")) {
            secretSettingValue.resize(secretSettingValue.size() - 1);
        }
        result.push_back(TSecretSetting{
            .Name = settingName,
            .Value = secretSettingValue,
        });
    }

    return result;
}

bool SqlToProtoAst(const TString& queryStr, TRule_sql_query& queryProto, NYql::TIssues& issues, NSQLTranslation::TTranslationSettings* parsedSettings) {
    NSQLTranslation::TTranslationSettings settings;
    if (!NSQLTranslation::ParseTranslationSettings(queryStr, settings, issues)) {
        return false;
    }
    if (settings.SyntaxVersion == 0) {
        issues.AddIssue("cannot handle YQL syntax version 0");
        return false;
    }

    NSQLTranslationV1::TParsers parsers;
    parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory();
    parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();

    google::protobuf::Arena arena;
    const auto* parserProto = NSQLTranslationV1::SqlAST(
        parsers, queryStr, "query", issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS, settings.AnsiLexer, &arena
    );
    if (!parserProto) {
        return false;
    }

    queryProto = static_cast<const TSQLv1ParserAST&>(*parserProto).GetRule_sql_query();

    if (parsedSettings) {
        *parsedSettings = std::move(settings);
    }

    return true;
}

bool TQueryTokens::Parse(const TString& sql, TRule_sql_query& ast, NYql::TIssues& issues) {
    NSQLTranslation::TTranslationSettings settings;
    if (!SqlToProtoAst(sql, ast, issues, &settings)) {
        return false;
    }

    TLexers lexers;
    lexers.Antlr4 = MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = MakeAntlr4AnsiLexerFactory();
    AnsiLexer = settings.AnsiLexer;
    auto lexer = MakeLexer(lexers, AnsiLexer);
    Tokens.clear();
    return NSQLTranslation::Tokenize(*lexer, sql, "", Tokens, issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS);
}

TStringBuf TQueryTokens::LexerDirective() const {
    return AnsiLexer ? "--!ansi_lexer\n" : "";
}

bool Format(const TString& query, TString& formattedQuery, NYql::TIssues& issues) {
    google::protobuf::Arena arena;
    NSQLTranslation::TTranslationSettings settings;
    settings.Arena = &arena;

    NSQLTranslationV1::TLexers lexers;
    lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory();
    NSQLTranslationV1::TParsers parsers;
    parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory();
    parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();

    auto formatter = NSQLFormat::MakeSqlFormatter(lexers, parsers, settings);
    return formatter->Format(query, formattedQuery, issues);
}

bool RewriteObjectRefs(TString& query, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf dbPath,
    TCreateTargetSelector selectTarget, NYql::TIssues& issues) {
    // Archive metadata preceding a transfer lambda would otherwise become part of its stored SQL.
    TStringBuf body(query);
    for (const auto header : { DatabaseHeader, BackupRootHeader }) {
        if (body.StartsWith(header)) {
            body.NextTok('\n');
        }
    }

    // Removing the headers must not turn a comment into a translation directive.
    TString sql(body);
    const auto first = StripStringLeft(body);
    if (body.size() != query.size() && first.StartsWith("--!")) {
        sql.insert(body.size() - first.size() + 2, 1, ' ');
    }

    TRule_sql_query ast;
    TQueryTokens parsed;
    if (!parsed.Parse(sql, ast, issues)) {
        return false;
    }

    const auto targetOf = [&](const TRule_sql_stmt& stmt) {
        return stmt.HasBlock1() ? nullptr : selectTarget(stmt.GetRule_sql_stmt_core2());
    };
    const auto& list = ast.GetAlt_sql_query1().GetRule_sql_stmt_list1().GetBlock2();
    const auto* target = targetOf(list.GetRule_sql_stmt1());
    for (const auto& next : list.GetBlock2()) {
        if (target) {
            break;
        }

        target = targetOf(next.GetRule_sql_stmt2());
    }

    if (!target) {
        issues.AddIssue("Expected a CREATE statement for the object being restored");
        return false;
    }

    TAbsolutePathRewriter paths(GetDatabase(query), restoreDatabase, GetBackupRoot(query), restoreRoot, issues);
    bool valid = true;
    VisitQueryFields(ast, [&](const NProtoBuf::Message& message) {
        const auto* ref = dynamic_cast<const TRule_object_ref*>(&message);
        if (!ref) {
            return true;
        }

        const auto& name = ref->GetRule_id_or_at2().GetRule_an_id_or_type2();
        auto& token = parsed.Tokens.at(name.GetStartTokenIndex()).Content;
        if (ref == target) {
            token = NKikimr::QuoteYqlIdentifier(dbPath);
            return false;
        }

        const auto path = DecodeIdentifier(token);
        if (!path) {
            issues.AddIssue(TStringBuilder() << "Invalid quoted identifier: " << token);
            valid = false;
        } else if (path->StartsWith('/')) {
            const auto relocated = paths.RelocateAbsolute(*path);
            if (relocated != *path) {
                token = NKikimr::QuoteYqlIdentifier(relocated);
            }
        }

        return false;
    });

    if (!valid) {
        return false;
    }

    query = QueryText(parsed.Tokens, GetTokenIndexRange(ast), { .IsSurroundingTriviaIncluded = true });
    return true;
}

bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues) {
    const auto searchPattern = std::vformat(pattern, std::make_format_args("\\S+"));
    if (re2::RE2::Replace(&query, searchPattern, std::vformat(pattern, std::make_format_args(dbPath)))) {
        return true;
    }

    issues.AddIssue(TStringBuilder() << "Pattern: \"" << pattern << "\" was not found: " << query.Quote());
    return false;
}

std::string KeyValueToString(std::string_view key, std::string_view value) {
    // indented to follow the default YQL formatting
    return std::format("  {} = '{}'", key, value);
}

bool IsSchemaSecret(TStringBuf secretName) {
    return secretName.StartsWith('/');
}

void RewriteSecretSettings(
    TVector<TSecretSetting>& secretSettings,
    const TString& database,
    const TString& dbRestoreRoot)
{
    for (auto& secretSetting : secretSettings) {
        if (IsSchemaSecret(secretSetting.Value)) {
            secretSetting.Value = RewriteAbsolutePath(secretSetting.Value, database, dbRestoreRoot);
        }
    }
}

bool RewriteQuerySecrets(
    TString& query,
    TVector<TSecretSetting>& secretSettings,
    NYql::TIssues issues)
{
    for (auto& secretSetting : secretSettings) {
        if (!RewriteCreateQuery(query, secretSetting.Name + " = '{}'", secretSetting.Value, issues)) {
           return false;
        }
    }

    return true;
}

bool RewriteQuerySecretsNoCheck(
    TString& query,
    const TString& dbRestoreRoot,
    NYql::TIssues& issues)
{
    auto secretSettings = GetSecretSettings(query);
    RewriteSecretSettings(secretSettings, GetDatabase(query), dbRestoreRoot);
    if (!RewriteQuerySecrets(query, secretSettings, issues)) {
        return false;
    }

    return true;
}

} // NYdb::NDump
