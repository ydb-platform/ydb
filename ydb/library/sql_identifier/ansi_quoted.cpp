#include "ansi_quoted.h"

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/string/builder.h>
#include <util/string/subst.h>

namespace NKikimr {

TString QuoteAnsiStringLiteral(TStringBuf value) {
    TString escaped(value);
    SubstGlobal(escaped, "'", "''");
    return TStringBuilder() << '\'' << escaped << '\'';
}

TString UnescapeAnsiQuoted(TStringBuf token) {
    const char quote = token.front();
    TString value(token.SubStr(1).RBefore(quote));
    SubstGlobal(value, TString(/* n */ 2, quote), TString(/* n */ 1, quote));
    return value;
}

}   // namespace NKikimr
