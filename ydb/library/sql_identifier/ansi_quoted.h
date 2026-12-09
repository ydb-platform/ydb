#pragma once

#include <util/generic/fwd.h>

namespace NKikimr {

// Requires valid UTF-8. YQL ANSI string literals escape single quotes by doubling them.
TString QuoteAnsiStringLiteral(TStringBuf value);

// Expects a complete single-quoted ANSI string or double-quoted ANSI identifier from the lexer.
// Returns the decoded content without the optional string literal type suffix.
TString UnescapeAnsiQuoted(TStringBuf token);

}   // namespace NKikimr
