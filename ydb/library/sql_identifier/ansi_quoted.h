#pragma once

#include <util/generic/fwd.h>

namespace NKikimr {

TString QuoteAnsiStringLiteral(TStringBuf value);

// Expects a complete single-quoted ANSI string or double-quoted ANSI identifier from the lexer.
TString UnescapeAnsiQuoted(TStringBuf token);

}   // namespace NKikimr
