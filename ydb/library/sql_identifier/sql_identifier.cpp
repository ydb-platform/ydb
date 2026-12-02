#include "sql_identifier.h"

#include <util/stream/str.h>
#include <util/string/subst.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name) {
    TString result;
    TStringOutput stream(result);
    NYql::EscapeArbitraryAtom(SubstGlobalCopy(TString(name), "`", "``"), '`', &stream);
    return result;
}

}   // namespace NKikimr
