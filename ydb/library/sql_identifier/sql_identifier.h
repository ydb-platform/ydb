#pragma once

#include <util/generic/fwd.h>

#include <optional>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name);

// Decodes one complete backtick-quoted YQL identifier from UTF-8 query text. Invalid input returns nullopt.
std::optional<TString> UnquoteYqlIdentifier(TStringBuf quoted);

}   // namespace NKikimr
