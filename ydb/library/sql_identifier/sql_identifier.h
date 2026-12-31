#pragma once

#include <util/generic/fwd.h>

#include <optional>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name);

// Decodes one complete backtick-quoted YQL identifier from UTF-8 query text. Invalid input returns nullopt.
std::optional<TString> UnquoteYqlIdentifier(TStringBuf quoted);

// Decodes a plain, backtick-quoted or ANSI double-quoted identifier token from parsed YQL.
// Returns nullopt on invalid backtick escapes.
std::optional<TString> DecodeYqlIdentifier(TStringBuf token);

}   // namespace NKikimr
