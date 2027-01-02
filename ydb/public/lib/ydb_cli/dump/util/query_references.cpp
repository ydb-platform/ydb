#include "query_references.h"

#include <ydb/library/sql_identifier/ansi_quoted.h>
#include <ydb/library/sql_identifier/sql_identifier.h>

#include <library/cpp/protobuf/util/simple_reflection.h>
#include <util/generic/hash_set.h>
#include <util/stream/str.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/subst.h>
#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/proto_parser/parse_tree.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <functional>

namespace NYdb::NDump::NQueryReferences {

using namespace NSQLv1Generated;
using namespace NSQLTranslationV1;

bool TQueryReferences::IsVisibleCte(TCteScope scope, TStringBuf name) const {
    while (scope) {
        const auto& binding = CteBindings.at(*scope);
        if (binding.Name == name) {
            return true;
        }

        scope = binding.Outer;
    }

    return false;
}

namespace {

class TReferenceCollector {
public:
    TReferenceCollector(const TQueryTokens& query, bool collectPaths, TStringBuf objectDescription, NYql::TIssues& issues)
        : Tokens(query.Tokens)
        , AnsiLexer(query.AnsiLexer)
        , CollectPaths(collectPaths)
        , ObjectDescription(objectDescription)
        , Issues(issues)
    {
    }

    std::optional<TQueryReferences> Collect(const NProtoBuf::Message& root) {
        // Prefix pragmas apply to the whole query. USE and bindings take effect in statement order.
        VisitQueryFields(root, [&](const NProtoBuf::Message& message) {
            const auto* stmt = dynamic_cast<const TRule_sql_stmt_core*>(&message);
            if (!stmt) {
                return true;
            }

            if (stmt->HasAlt_sql_stmt_core1()) {
                VisitPragma(stmt->GetAlt_sql_stmt_core1().GetRule_pragma_stmt1());
            }

            return false;
        });

        VisitReferences(root);

        if (Failed) {
            return std::nullopt;
        }

        References.UsesExternalCluster = ExternalCluster;
        return std::move(References);
    }

private:
    static void VisitQueryFields(const NProtoBuf::Message& msg, const std::function<bool(const NProtoBuf::Message&)>& callback) {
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

    void BindCte(TString name) {
        References.CteBindings.push_back({ std::move(name), VisibleCte });
        VisibleCte = References.CteBindings.size() - 1;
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
                ExternalCluster = VisitCluster(use->GetRule_cluster_expr2(), /* allowBinding */ false);
            } else if (dynamic_cast<const TRule_select_stmt*>(&message) || dynamic_cast<const TRule_select_subexpr*>(&message) ||
                       dynamic_cast<const TRule_select_unparenthesized_stmt*>(&message)) {
                const auto outerCte = VisibleCte;
                VisitReferences(message);
                VisibleCte = outerCte;
            } else if (const auto* binding = dynamic_cast<const TRule_cte_binding*>(&message)) {
                VisitCte(*binding);
            } else if (const auto* read = dynamic_cast<const TRule_table_ref*>(&message)) {
                return VisitRead(*read);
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

    void VisitCte(const TRule_cte_binding& binding) {
        const auto& key = binding.GetRule_cte_key2().GetRule_id_table_or_type1();
        auto name = IdentifierValue(Tokens.at(key.GetStartTokenIndex()).Content);

        // A recursive binding can reference itself. Other bindings become visible after their SELECT.
        if (binding.HasBlock1()) {
            BindCte(std::move(name));
        }

        VisitReferences(binding.GetRule_cte_value5());

        if (!binding.HasBlock1()) {
            BindCte(std::move(name));
        }
    }

    bool VisitRead(const TRule_table_ref& read) {
        if (VisibleCte) {
            const auto* name = GetCTERef(read);
            if (name && References.IsVisibleCte(VisibleCte, IdentifierValue(Tokens.at(name->GetStartTokenIndex()).Content))) {
                return false;
            }
        }

        const auto* cluster = read.HasBlock1() ? &read.GetBlock1().GetRule_cluster_expr1() : nullptr;
        const auto& key = read.GetBlock3();
        if (!cluster && key.HasAlt2()) {
            const auto& call = key.GetAlt2();
            auto name = NKikimr::DecodeYqlIdentifier(Tokens.at(call.GetRule_an_id_expr1().GetStartTokenIndex()).Content);
            if (call.HasBlock3() && call.GetBlock3().GetBlock2().empty() && name && !NYql::NormalizeName({}, *name) && *name == "astable") {
                return true;   // AS_TABLE takes a row expression, which can contain nested reads.
            }
        }

        if (key.HasAlt3() && !read.HasBlock2() && !key.GetAlt3().HasBlock2() && !key.GetAlt3().HasBlock3() &&
            NamedSources.contains(BindingName(key.GetAlt3().GetRule_bind_parameter1()))) {
            return false;
        }

        const auto* table = key.HasAlt1() ? &key.GetAlt1().GetRule_table_key1().GetRule_id_table_or_type1() : nullptr;
        VisitTable(cluster, read.HasBlock2(), table ? std::optional(table->GetStartTokenIndex()) : std::nullopt, GetTokenIndexRange(read));
        return !table;   // Table function arguments can contain subqueries.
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
        if (auto name = NKikimr::DecodeYqlIdentifier(token)) {
            return std::move(*name);
        }

        Issues.AddIssue(TStringBuilder() << "Invalid quoted identifier in " << ObjectDescription << ": " << token);
        Failed = true;
        return {};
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
        const bool external = cluster ? VisitCluster(*cluster, /* allowBinding */ !temporary) : ExternalCluster;
        if (temporary) {
            return;
        }

        if (!pathToken) {
            Warn(range);

            if (!external) {
                References.HasComputedTable = true;
            }

            return;
        }

        if (CollectPaths && !external) {
            References.Tables.push_back({ *pathToken, IdentifierValue(Tokens.at(*pathToken).Content), cluster ? std::nullopt : VisibleCte });
        }
    }

    bool VisitCluster(const TRule_cluster_expr& cluster, bool allowBinding) {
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

        const auto token = nameNode.GetStartTokenIndex();
        auto name = IdentifierValue(Tokens.at(token).Content);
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
        } else if (CollectPaths) {
            References.Clusters.push_back({ token, std::move(name) });
        }

        return true;
    }

    void VisitPragma(const TRule_pragma_stmt& stmt) {
        if (stmt.GetRule_opt_id_prefix_or_type2().HasBlock1()) {
            return;
        }

        const auto nameToken = stmt.GetRule_an_id3().GetStartTokenIndex();
        auto name = IdentifierValue(Tokens.at(nameToken).Content);
        if (NYql::NormalizeName({}, name)) {
            return;
        }

        const bool relative = name == "relativepathprefix";
        if (!relative && name != "tablepathprefix") {
            return;
        }

        if (!stmt.HasBlock4()) {
            References.HasComputedPrefix = true;
            Warn(GetTokenIndexRange(stmt));
            return;
        }

        const auto& args = stmt.GetBlock4();
        const auto* value = args.HasAlt1() ? &args.GetAlt1().GetRule_pragma_value2() : &args.GetAlt2().GetRule_pragma_value2();
        auto scope = EPrefixScope::Global;

        if (args.HasAlt2() && !args.GetAlt2().GetBlock3().empty()) {
            const auto target = PragmaStringValue(Tokens.at(value->GetStartTokenIndex()).Content);
            if (target == "db") {
                scope = EPrefixScope::Cluster;
            } else if (target == "kikimr") {
                scope = EPrefixScope::Provider;
            } else {
                return;
            }

            value = &args.GetAlt2().GetBlock3(0).GetRule_pragma_value2();
        }

        if (!value->HasAlt_pragma_value3()) {
            References.HasComputedPrefix = true;
            Warn(GetTokenIndexRange(stmt));
            return;
        }

        const auto valueToken = value->GetStartTokenIndex();
        auto path = PragmaStringValue(Tokens.at(valueToken).Content);
        if (CollectPaths) {
            References.Prefixes.push_back({ scope, valueToken, std::move(path), relative ? std::optional(nameToken) : std::nullopt });
        }
    }

    const NSQLTranslation::TParsedTokenList& Tokens;
    const bool AnsiLexer;
    const bool CollectPaths;
    const TStringBuf ObjectDescription;
    NYql::TIssues& Issues;
    TQueryReferences References;
    THashSet<TString> NamedSources;
    TCteScope VisibleCte;
    bool ExternalCluster = false;
    bool Failed = false;
};

}   // namespace

std::optional<TQueryReferences> CollectReferences(
    const TQueryTokens& query, const NProtoBuf::Message& root, bool collectPaths, TStringBuf objectDescription, NYql::TIssues& issues) {
    return TReferenceCollector(query, collectPaths, objectDescription, issues).Collect(root);
}

TString ApplyReplacements(TQueryTokens& query, const TReferenceReplacements& replacements) {
    const auto quotePrefix = [&](TStringBuf path) -> TString {
        if (query.AnsiLexer) {
            return NKikimr::QuoteAnsiStringLiteral(path);
        }

        return TStringBuilder() << '"' << EscapeC(path) << '"';
    };

    for (const auto& prefix : replacements.Prefixes) {
        if (prefix.RelativeNameToken) {
            query.Tokens.at(*prefix.RelativeNameToken).Content = "TablePathPrefix";
        }

        if (prefix.Path) {
            query.Tokens.at(prefix.ValueToken).Content = quotePrefix(prefix.Path);
        }
    }

    for (const auto& replacement : replacements.Identifiers) {
        auto& token = query.Tokens.at(replacement.TokenIndex).Content;
        if (replacement.Path) {
            token = NKikimr::QuoteYqlIdentifier(*replacement.Path);
        }

        if (replacement.QualifyWithDb) {
            token.prepend("db.");
        }
    }

    if (!replacements.ImplicitPrefix) {
        return {};
    }

    const auto& prefix = *replacements.ImplicitPrefix;
    if (prefix.Scope == EPrefixScope::Cluster) {
        return TStringBuilder() << "PRAGMA TablePathPrefix('db', " << quotePrefix(prefix.Path) << ");";
    }

    return TStringBuilder() << "PRAGMA TablePathPrefix = " << quotePrefix(prefix.Path) << ';';
}

}   // namespace NYdb::NDump::NQueryReferences
