#pragma once

namespace NYql {

void SetCurrentOperationId(const char* operationId);

long GetRunningThreadsCount();

} // namespace NYql
