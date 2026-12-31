#include "yql_string_literal.h"

#include <util/stream/str.h>
#include <util/string/subst.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

namespace NKikimr {

TString QuoteYqlStringLiteral(TStringBuf value) {
    TString result;
    result.reserve(value.size() + 2);
    TStringOutput out(result);

    // EscapeArbitraryAtom escapes double quotes regardless of the delimiter.
    NYql::EscapeArbitraryAtom(value, '"', &out);
    SubstGlobal(result, "'", "\\'");
    result.front() = '\'';
    result.back() = '\'';
    return result;
}

}   // namespace NKikimr
