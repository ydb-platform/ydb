#include "ansi_quoted.h"
#include "sql_identifier.h"

#include <util/charset/utf8.h>
#include <util/stream/str.h>
#include <util/string/split.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name) {
    TString result;
    result.reserve(name.size() + 2);
    TStringOutput stream(result);

    // Adjacent quoted parts supply the two backticks for each embedded backtick.
    for (TStringBuf part : StringSplitter(name).Split('`')) {
        const bool endsWithBackslash = part.ChopSuffix("\\");
        NYql::EscapeArbitraryAtom(part, '`', &stream);

        if (endsWithBackslash) {
            // ANTLR3 would consume the following backtick as part of a backslash escape.
            result.insert(result.size() - 1, "\\x5C");
        }
    }

    return result;
}

std::optional<TString> UnquoteYqlIdentifier(TStringBuf quoted) {
    if (!quoted.SkipPrefix("`") || !quoted.EndsWith('`') || !IsUtf<StrictUTF8::Yes>(quoted)) {
        return std::nullopt;
    }

    TString name;
    TStringOutput out(name);
    size_t consumed = 0;
    if (NYql::UnescapeArbitraryAtom(quoted, '`', &out, &consumed) != NYql::EUnescapeResult::OK || consumed != quoted.size()) {
        return std::nullopt;
    }

    return name;
}

std::optional<TString> DecodeYqlIdentifier(TStringBuf token) {
    if (token.StartsWith('`')) {
        return UnquoteYqlIdentifier(token);
    }

    if (token.size() >= 2 && token.StartsWith('"') && token.EndsWith('"')) {
        return UnescapeAnsiQuoted(token);
    }

    return TString(token);
}

}   // namespace NKikimr
