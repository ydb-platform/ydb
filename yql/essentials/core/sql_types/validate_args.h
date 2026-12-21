#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <optional>

namespace NYql {

TString ValidateArgumentCount(TStringBuf name, size_t count, ui32 minArgs, std::optional<ui32> maxArgs);

} // namespace NYql
