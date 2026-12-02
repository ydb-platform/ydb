#include "sql_identifier.h"

#include <util/string/builder.h>
#include <util/string/escape.h>
#include <util/string/subst.h>

namespace NKikimr {

TString QuoteYqlIdentifierEscapeC(TStringBuf name) {
    auto escaped = EscapeC(name);
    SubstGlobal(escaped, "`", "\\`");
    return TStringBuilder() << '`' << escaped << '`';
}

}   // namespace NKikimr
