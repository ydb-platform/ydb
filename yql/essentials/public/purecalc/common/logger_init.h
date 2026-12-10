#pragma once

#include "interface.h"
#include <library/cpp/logger/backend.h>

namespace NYql::NPureCalc {
void InitLogging(const TLoggingOptions& options);
void InitLogging(ELogPriority level, THolder<TLogBackend> backend);
void EnsureLoggingInitialized();
} // namespace NYql::NPureCalc
