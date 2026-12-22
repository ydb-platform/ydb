#include "sql.h"

#include <yql/essentials/core/issue/yql_issue.h>
#include <google/protobuf/arena.h>

#include <util/string/builder.h>

namespace NSQLTranslation {

namespace {

void AddDefaultTranslator(TTranslatorsRegistry& registry, TString syntax, TTranslatorPtr translator) {
    registry.try_emplace(std::move(syntax), [translator = std::move(translator)] { return translator; });
}

TTranslatorsRegistry MakeRegistry(TTranslatorsRegistry registry, const TTranslatorPtr& v0, const TTranslatorPtr& v1, const TTranslatorPtr& pg) {
    AddDefaultTranslator(registry, "v0", v0);
    AddDefaultTranslator(registry, "v1", v1);
    AddDefaultTranslator(registry, "pg", pg);
    return registry;
}

TTranslatorPtr FindCustomTranslator(const TTranslators& translators, const TString& syntax, NYql::TIssues& issues) {
    const auto* translatorFactory = translators.Registry.FindPtr(syntax);
    if (!translatorFactory) {
        issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                       TStringBuilder() << "Unknown syntax: " << syntax));
        return nullptr;
    }
    return (*translatorFactory)();
}

} // namespace

NYql::TAstParseResult SqlToYql(const TTranslators& translators, const TString& query, const TTranslationSettings& settings,
                               NYql::TWarningRules* warningRules, NYql::TStmtParseInfo* stmtParseInfo, TTranslationSettings* effectiveSettings)
{
    NYql::TAstParseResult result;
    TTranslationSettings parsedSettings(settings);

    if (!ParseTranslationSettings(query, parsedSettings, result.Issues)) {
        return result;
    }
    if (effectiveSettings) {
        *effectiveSettings = parsedSettings;
    }

    google::protobuf::Arena arena;
    if (!parsedSettings.Arena) {
        parsedSettings.Arena = &arena;
    }

    if (!parsedSettings.PgParser && parsedSettings.SyntaxVersion != 1 &&
        (!parsedSettings.DeclaredNamedExprs.empty() || !parsedSettings.ProjectSettings.Parameters.AsMap().empty())) {
        result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                              "Externally declared named expressions not supported in V0 syntax"));
        return result;
    }

    if (parsedSettings.PgParser && parsedSettings.PGDisable) {
        result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                              "PG syntax is disabled"));
        return result;
    }

    if (parsedSettings.Syntax) {
        auto translator = FindCustomTranslator(translators, *parsedSettings.Syntax, result.Issues);
        if (!translator) {
            return result;
        }
        return translator->TextToAst(query, parsedSettings, warningRules, stmtParseInfo);
    }

    if (parsedSettings.PgParser) {
        return translators.PG->TextToAst(query, parsedSettings, warningRules, stmtParseInfo);
    }

    switch (parsedSettings.SyntaxVersion) {
        case 0:
            if (settings.V0ForceDisable || parsedSettings.V0Behavior == EV0Behavior::Disable) {
                result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                      "V0 syntax is disabled"));
                return result;
            }

            if (parsedSettings.AnsiLexer) {
                result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                      "Ansi lexer is not supported in V0 syntax"));
                return result;
            }

            return translators.V0->TextToAst(query, parsedSettings, warningRules, /*stmtParseInfo=*/nullptr);
        case 1:
            return translators.V1->TextToAst(query, parsedSettings, warningRules, /*stmtParseInfo=*/nullptr);
        default:
            result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                  TStringBuilder() << "Unknown SQL syntax version: " << parsedSettings.SyntaxVersion));
            return result;
    }
}

google::protobuf::Message* SqlAST(const TTranslators& translators, const TString& query, const TString& queryName, NYql::TIssues& issues,
                                  size_t maxErrors, const TTranslationSettings& settings, ui16* actualSyntaxVersion)
{
    TTranslationSettings parsedSettings(settings);
    if (!ParseTranslationSettings(query, parsedSettings, issues)) {
        return nullptr;
    }

    if (actualSyntaxVersion) {
        *actualSyntaxVersion = parsedSettings.SyntaxVersion;
    }

    if (parsedSettings.Syntax) {
        auto translator = FindCustomTranslator(translators, *parsedSettings.Syntax, issues);
        return translator ? translator->TextToMessage(query, queryName, issues, maxErrors, parsedSettings) : nullptr;
    }

    switch (parsedSettings.SyntaxVersion) {
        case 0:
            if (settings.V0ForceDisable || settings.V0Behavior == EV0Behavior::Disable) {
                issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                               "V0 syntax is disabled"));
                return nullptr;
            }

            if (parsedSettings.AnsiLexer) {
                issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                               "Ansi lexer is not supported in V0 syntax"));
                return nullptr;
            }

            return translators.V0->TextToMessage(query, queryName, issues, maxErrors, settings);
        case 1:
            return translators.V1->TextToMessage(query, queryName, issues, maxErrors, parsedSettings);
        default:
            issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                           TStringBuilder() << "Unknown SQL syntax version: " << parsedSettings.SyntaxVersion));
            return nullptr;
    }
}

ILexer::TPtr SqlLexer(const TTranslators& translators, const TString& query, NYql::TIssues& issues, const TTranslationSettings& settings, ui16* actualSyntaxVersion)
{
    TTranslationSettings parsedSettings(settings);
    if (!ParseTranslationSettings(query, parsedSettings, issues)) {
        return {};
    }

    if (actualSyntaxVersion) {
        *actualSyntaxVersion = parsedSettings.SyntaxVersion;
    }

    if (parsedSettings.Syntax) {
        auto translator = FindCustomTranslator(translators, *parsedSettings.Syntax, issues);
        return translator ? translator->MakeLexer(parsedSettings) : nullptr;
    }

    switch (parsedSettings.SyntaxVersion) {
        case 0:
            if (settings.V0ForceDisable || settings.V0Behavior == EV0Behavior::Disable) {
                issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                               "V0 syntax is disabled"));
                return {};
            }

            if (parsedSettings.AnsiLexer) {
                issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                               "Ansi lexer is not supported in V0 syntax"));
                return {};
            }

            return translators.V0->MakeLexer(parsedSettings);
        case 1:
            return translators.V1->MakeLexer(parsedSettings);
        default:
            issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                           TStringBuilder() << "Unknown SQL syntax version: " << parsedSettings.SyntaxVersion));
            return {};
    }
}

NYql::TAstParseResult SqlASTToYql(const TTranslators& translators, const TString& query,
                                  const google::protobuf::Message& protoAst, const TParsedTokenList& tokens, const TTranslationSettings& settings) {
    NYql::TAstParseResult result;
    if (settings.Syntax) {
        auto translator = FindCustomTranslator(translators, *settings.Syntax, result.Issues);
        if (!translator) {
            return result;
        }
        return translator->TextAndMessageToAst(query, protoAst, tokens, settings);
    }

    switch (settings.SyntaxVersion) {
        case 0:
            if (settings.V0ForceDisable || settings.V0Behavior == EV0Behavior::Disable) {
                result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                      "V0 syntax is disabled"));
                return result;
            }

            if (settings.AnsiLexer) {
                result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                      "Ansi lexer is not supported in V0 syntax"));
                return result;
            }

            return translators.V0->TextAndMessageToAst(query, protoAst, tokens, settings);
        case 1:
            return translators.V1->TextAndMessageToAst(query, protoAst, tokens, settings);
        default:
            result.Issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                                  TStringBuilder() << "Unknown SQL syntax version: " << settings.SyntaxVersion));
            return result;
    }
}

TVector<NYql::TAstParseResult> SqlToAstStatements(const TTranslators& translators, const TString& query,
                                                  const TTranslationSettings& settings, NYql::TWarningRules* warningRules, ui16* actualSyntaxVersion,
                                                  TVector<NYql::TStmtParseInfo>* stmtParseInfo)
{
    TVector<NYql::TAstParseResult> result;
    NYql::TIssues issues;
    TTranslationSettings parsedSettings(settings);
    google::protobuf::Arena arena;
    if (!parsedSettings.Arena) {
        parsedSettings.Arena = &arena;
    }

    if (!ParseTranslationSettings(query, parsedSettings, issues)) {
        return {};
    }

    if (actualSyntaxVersion) {
        *actualSyntaxVersion = parsedSettings.SyntaxVersion;
    }

    if (!parsedSettings.PgParser && parsedSettings.SyntaxVersion != 1 &&
        (!parsedSettings.DeclaredNamedExprs.empty() || !parsedSettings.ProjectSettings.Parameters.AsMap().empty())) {
        issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                       "Externally declared named expressions not supported in V0 syntax"));
        return {};
    }

    if (parsedSettings.PgParser && parsedSettings.PGDisable) {
        issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                       "PG syntax is disabled"));
        return result;
    }

    if (parsedSettings.Syntax) {
        auto translator = FindCustomTranslator(translators, *parsedSettings.Syntax, issues);
        if (!translator) {
            return result;
        }
        return translator->TextToManyAst(query, parsedSettings, warningRules, stmtParseInfo);
    }

    if (parsedSettings.PgParser) {
        return translators.PG->TextToManyAst(query, parsedSettings, warningRules, stmtParseInfo);
    }

    switch (parsedSettings.SyntaxVersion) {
        case 0:
            issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                           "V0 syntax is disabled"));
            return translators.V0->TextToManyAst(query, parsedSettings, warningRules, stmtParseInfo);
        case 1:
            return translators.V1->TextToManyAst(query, parsedSettings, warningRules, stmtParseInfo);
        default:
            issues.AddIssue(NYql::YqlIssue(NYql::TPosition(), NYql::TIssuesIds::DEFAULT_ERROR,
                                           TStringBuilder() << "Unknown SQL syntax version: " << parsedSettings.SyntaxVersion));
            return {};
    }
}

TTranslators::TTranslators(TTranslatorPtr v0, TTranslatorPtr v1, TTranslatorPtr pg, TTranslatorsRegistry registry)
    : V0(v0 ? v0 : MakeDummyTranslator("v0"))
    , V1(v1 ? v1 : MakeDummyTranslator("v1"))
    , PG(pg ? pg : MakeDummyTranslator("pg"))
    , Registry(MakeRegistry(std::move(registry), V0, V1, PG))
{
}
} // namespace NSQLTranslation
