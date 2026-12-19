#include "validate_args.h"

#include <util/string/builder.h>

namespace NYql {

TString ValidateArgumentCount(TStringBuf name, size_t count, ui32 minArgs, std::optional<ui32> maxArgs) {
    if (count >= minArgs && (!maxArgs || count <= *maxArgs)) {
        return {};
    }

    TStringBuilder error;
    error << "Expected ";
    if (maxArgs != minArgs) {
        error << (count < minArgs ? "at least " : "at most ");
    }
    const ui32 bound = count < minArgs ? minArgs : *maxArgs;
    return error << bound << (bound == 1 ? " argument for " : " arguments for ") << name << ", but got " << count;
}

} // namespace NYql
