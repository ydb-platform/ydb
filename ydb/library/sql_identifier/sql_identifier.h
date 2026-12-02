#pragma once

#include <util/generic/fwd.h>

namespace NKikimr {

// Prefer this for YQL identifiers. It doubles embedded backticks and round-trips
// control bytes that YQL cannot decode from short C-style octal escapes.
TString QuoteYqlIdentifier(TStringBuf name);

// Legacy C-style spelling for compatibility with consumers that decode with UnescapeC.
// Use QuoteYqlIdentifier for new YQL.
TString QuoteYqlIdentifierEscapeC(TStringBuf name);

}   // namespace NKikimr
