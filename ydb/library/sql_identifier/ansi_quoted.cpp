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
    TString value(token.SubStr(/* beg */ 1, token.size() - 2));
    SubstGlobal(value, TString(/* n */ 2, token.front()), TString(/* n */ 1, token.front()));
    return value;
}

}   // namespace NKikimr
