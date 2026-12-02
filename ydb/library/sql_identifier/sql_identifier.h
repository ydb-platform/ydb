#pragma once

#include <util/generic/fwd.h>

namespace NKikimr {

// Preserves the legacy EscapeC spelling, including one-digit octal escapes for low control bytes.
TString QuoteYqlIdentifierEscapeC(TStringBuf name);

}   // namespace NKikimr
