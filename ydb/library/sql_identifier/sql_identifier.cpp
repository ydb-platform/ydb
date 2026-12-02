#include "sql_identifier.h"

#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/subst.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name) {
    TString result;
    TStringOutput stream(result);
    NYql::EscapeArbitraryAtom(SubstGlobalCopy(TString(name), "`", "``"), '`', &stream);
    return result;
}

TString QuoteYqlIdentifierEscapeC(TStringBuf name) {
    auto escaped = EscapeC(name);
    SubstGlobal(escaped, "`", "\\`");
    return TStringBuilder() << '`' << escaped << '`';
}

}   // namespace NKikimr
