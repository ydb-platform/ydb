#include "query_utils.h"
#include "streaming_query_utils.h"

#include <ydb/library/sql_identifier/sql_identifier.h>

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <util/string/builder.h>
#include <util/string/join.h>

namespace NYdb::NDump {
namespace {

using namespace NSQLv1Generated;
using namespace NSQLTranslationV1;

struct TStreamingQuerySetting {
    TString Name;
    TString Sql;

    bool IsBackedUp() const {
        return IsIn({ "RESOURCE_POOL", "WATERMARK_LATE_EVENTS_POLICY", "CHECKPOINT_INTERVAL" }, Name);
    }
};

struct TParsedStreamingQuery {
    TQueryTokens Query;
    TRule_sql_query Ast;
    TVector<TStreamingQuerySetting> Settings;

    const TRule_define_action_or_subquery_body* Parse(const TString& sql, NYql::TIssues& issues) {
        if (!Query.Parse(sql, Ast, issues)) {
            return nullptr;
        }

        const auto& list = Ast.GetAlt_sql_query1().GetRule_sql_stmt_list1().GetBlock2();
        const auto& stmt = list.GetRule_sql_stmt1();
        const auto& core = stmt.GetRule_sql_stmt_core2();
        const auto* create = core.HasAlt_sql_stmt_core63() ? &core.GetAlt_sql_stmt_core63().GetRule_create_streaming_query_stmt1() : nullptr;
        if (!list.GetBlock2().empty() || stmt.HasBlock1() || !create || create->HasBlock2()) {
            issues.AddIssue("Expected a single CREATE STREAMING QUERY");
            return nullptr;
        }

        if (create->HasBlock7()) {
            const auto& options = create->GetBlock7().GetRule_create_streaming_query_features1().GetRule_streaming_query_settings2();
            Settings.reserve(1 + options.GetBlock3().size());
            AddSetting(options.GetRule_streaming_query_setting2());

            for (const auto& other : options.GetBlock3()) {
                AddSetting(other.GetRule_streaming_query_setting2());
            }
        }

        return &create->GetRule_streaming_query_definition8().GetRule_inline_action3().GetRule_define_action_or_subquery_body2();
    }

    void WriteCreateStatement(TStringBuilder& sql, const TString& queryPath, const TVector<TString>& options,
        const TRule_define_action_or_subquery_body& body, TStringBuf prefixPragma = {}) {
        sql << "CREATE STREAMING QUERY IF NOT EXISTS " << NKikimr::QuoteYqlIdentifier(queryPath);

        if (!options.empty()) {
            sql << " WITH (\n    " << JoinSeq(",\n    ", options) << "\n)";
        }

        sql << " AS DO BEGIN";

        if (prefixPragma) {
            const auto start = body.GetStartTokenIndex();
            auto& first = Query.Tokens.at(start).Content;
            first = TStringBuilder() << (Query.Tokens.at(start - 1).Name == "BEGIN" ? "\n" : "") << prefixPragma << '\n' << first;
        }

        sql << QueryText(Query.Tokens, GetTokenIndexRange(body), { .IsSurroundingTriviaIncluded = true }) << "END DO;";
    }

private:
    void AddSetting(const TRule_streaming_query_setting& setting) {
        Settings.push_back({
            to_upper(QueryText(Query.Tokens, GetTokenIndexRange(setting.GetRule_an_id_or_type1()))),
            QueryText(Query.Tokens, GetTokenIndexRange(setting)),
        });
    }
};

class TStreamingQueryReferenceRewriter final: public TReferenceRewriterBase {
public:
    using TReferenceRewriterBase::TReferenceRewriterBase;

private:
    bool VisitSpecific(const google::protobuf::Message& message) override {
        const auto* write = dynamic_cast<const TRule_simple_table_ref_core*>(&message);
        if (!write) {
            return true;
        }

        if (write->HasAlt_simple_table_ref_core1()) {
            const auto& ref = write->GetAlt_simple_table_ref_core1().GetRule_object_ref1();
            const auto& key = ref.GetRule_id_or_at2();
            VisitTable(ref.HasBlock1() ? &ref.GetBlock1().GetRule_cluster_expr1() : nullptr, key.HasBlock1(),
                key.GetRule_an_id_or_type2().GetStartTokenIndex(), GetTokenIndexRange(*write));
        } else {
            const auto& ref = write->GetAlt_simple_table_ref_core2();
            VisitTable(
                ref.HasBlock1() ? &ref.GetBlock1().GetRule_cluster_expr1() : nullptr, ref.HasBlock2(), std::nullopt, GetTokenIndexRange(*write));
        }

        return false;
    }
};

}   // namespace

TString BuildCreateStreamingQuery(
    const TString& queryName, const TString& dbPath, const TString& createDdlQuery, const TString& database, const TString& backupRoot, NYql::TIssues& issues)
{
    NYql::TIssues subIssues;
    TParsedStreamingQuery parsed;
    const auto* body = parsed.Parse(createDdlQuery, subIssues);
    if (!body) {
        issues.AddIssues(subIssues);
        return {};
    }

    TVector<TString> options;
    options.reserve(parsed.Settings.size());
    for (const auto& setting : parsed.Settings) {
        if (setting.IsBackedUp()) {
            options.push_back(setting.Sql);
        }
    }

    TStreamingQueryReferenceRewriter rewriter(parsed.Query, database, backupRoot, /* restoreDatabase */ {}, /* restoreRoot */ {},
        TStringBuilder() << "streaming query " << queryName.Quote(), subIssues);
    if (!rewriter.Visit(*body)) {
        issues.AddIssues(subIssues);
        return {};
    }

    if (!subIssues.Empty()) {
        NYql::TIssue warning(TStringBuilder()
            << "Restorability of the streaming query " << dbPath.Quote() << " cannot be guaranteed. "
            << "For more information, please refer to the 'ydb tools dump' documentation. "
            << "Stored streaming query definition:\n" << createDdlQuery);
        warning.Severity = NYql::TSeverityIds::S_WARNING;

        for (const auto& subIssue : subIssues) {
            warning.AddSubIssue(MakeIntrusive<NYql::TIssue>(subIssue));
        }

        issues.AddIssue(std::move(warning));
    }

    TStringBuilder sql;
    sql << parsed.Query.LexerDirective() << "-- database: \"" << database << "\"\n-- backup root: \"" << backupRoot << "\"\n";
    parsed.WriteCreateStatement(sql, queryName, options, *body);
    sql << '\n';
    return sql;
}

bool RewriteCreateStreamingQuery(TString& createDdlQuery, const TString& restoreDatabase, const TString& restoreRoot, const TString& destinationQueryPath, NYql::TIssues& issues) {
    const auto database = GetDatabase(createDdlQuery);
    const auto backupRoot = GetBackupRoot(createDdlQuery);
    if (!backupRoot) {
        issues.AddIssue("Expected a backup root in the streaming query archive");
        return false;
    }

    TParsedStreamingQuery parsed;
    const auto* body = parsed.Parse(createDdlQuery, issues);
    if (!body) {
        return false;
    }

    TVector<TString> options;
    options.reserve(1 + parsed.Settings.size());
    options.emplace_back("RUN = FALSE");

    for (const auto& setting : parsed.Settings) {
        if (!setting.IsBackedUp()) {
            issues.AddIssue(TStringBuilder() << "Unexpected archived streaming query setting " << setting.Name.Quote());
            return false;
        }

        options.push_back(setting.Sql);
    }

    TStreamingQueryReferenceRewriter rewriter(parsed.Query, database, backupRoot, restoreDatabase, restoreRoot,
        TStringBuilder() << "streaming query " << destinationQueryPath.Quote(), issues);
    if (!rewriter.Visit(*body)) {
        return false;
    }

    TStringBuilder sql;
    sql << parsed.Query.LexerDirective();
    parsed.WriteCreateStatement(sql, destinationQueryPath, options, *body, rewriter.ImplicitPrefixPragma());
    createDdlQuery = std::move(sql);
    return true;
}

}   // namespace NYdb::NDump
