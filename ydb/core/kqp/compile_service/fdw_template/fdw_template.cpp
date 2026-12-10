#include "fdw_template.h"

#include <ydb/core/kqp/common/simple/fdw_plan.h>

#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/lexer.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NKqp {

namespace {

// Only backtick-quoted identifiers are renamed, and both lexers tokenize them the same way,
// so the default lexer serves ANSI texts as well. Tokenize keeps no state in the lexer object,
// so one instance serves all compile actors.
NSQLTranslation::ILexer& DefaultLexer() {
    static const NSQLTranslation::ILexer::TPtr lexer = [] {
        NSQLTranslationV1::TLexers lexers;
        lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
        return NSQLTranslationV1::MakeLexer(lexers, /*ansi=*/false);
    }();
    return *lexer;
}

} // namespace

TMaybe<TFdwQueryTemplate> MakeFdwQueryTemplate(const TString& text) {
    // Every pool path contains this substring. Ordinary queries stop here.
    if (!text.Contains("_temp/_pool_")) {
        return Nothing();
    }
    NSQLTranslation::TParsedTokenList tokens;
    NYql::TIssues issues;
    if (!NSQLTranslation::Tokenize(DefaultLexer(), text, "", tokens, issues, /*maxErrors=*/1)) {
        return Nothing();
    }

    TFdwQueryTemplate result;
    result.Text.reserve(text.size());
    THashMap<TString, size_t> slots;
    size_t consumed = 0;
    for (const auto& token : tokens) {
        if (token.Name == "EOF") {
            continue;
        }
        // The template is rebuilt from tokens, so they must cover the text exactly.
        if (TStringBuf(text).SubStr(consumed, token.Content.size()) != token.Content) {
            return Nothing();
        }
        consumed += token.Content.size();
        // Slot names must stay unique in the text.
        if (token.Content.Contains(FdwSlotPrefix)) {
            return Nothing();
        }
        // Scheme statements take the table name as is: CREATE TABLE would create the slot. Only DML is templated.
        static const THashSet<TStringBuf> schemeKeywords = {"CREATE", "DROP", "ALTER", "GRANT", "REVOKE", "ANALYZE", "BACKUP", "RESTORE", "TRUNCATE", "SHOW"};
        if (schemeKeywords.contains(TStringBuf(token.Name))) {
            return Nothing();
        }
        TStringBuf inner = token.Content;
        // Escaped names are left to the translator: the text does not say which table they name.
        if (token.Name != "ID_QUOTED" || !inner.SkipPrefix("`") || !inner.ChopSuffix("`")
            || inner.Contains('\\') || inner.Contains('`') || !IsFdwTablePath(inner)) {
            result.Text += token.Content;
            continue;
        }
        const auto [it, inserted] = slots.try_emplace(TString(inner), result.PoolNames.size());
        TStringBuf directory = inner;
        const auto name = directory.RNextTok('/');
        if (inserted) {
            result.PoolNames.emplace_back(name);
        }
        result.Text += '`';
        result.Text += directory;
        result.Text += '/';
        result.Text += FdwSlotName(it->second);
        result.Text += '`';
    }
    if (consumed != text.size() || result.PoolNames.empty()) {
        return Nothing();
    }
    return result;
}

} // namespace NKikimr::NKqp
