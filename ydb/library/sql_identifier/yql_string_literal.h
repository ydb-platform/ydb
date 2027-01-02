#pragma once

#include <util/generic/fwd.h>

namespace NKikimr {

// Quotes arbitrary bytes as a single-quoted string literal for the default YQL lexer.
TString QuoteYqlStringLiteral(TStringBuf value);

}   // namespace NKikimr
