#pragma once

#include <util/generic/fwd.h>

#include <optional>

namespace NKikimr {

TString QuoteYqlIdentifier(TStringBuf name);

// Decodes one complete backtick-quoted YQL identifier. Invalid input returns nullopt.
std::optional<TString> UnquoteYqlIdentifier(TStringBuf quoted);

}   // namespace NKikimr
