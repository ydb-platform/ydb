#include "debug_info.h"

#include <util/system/thread.h>
#include <util/system/tls.h>

#include <cstring>

namespace NYql {

static const size_t OPERATION_ID_MAX_LENGTH = 24;
static const size_t THREAD_NAME_MAX_LENGTH = 16;

struct TDebugInfo {
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    char OperationId[OPERATION_ID_MAX_LENGTH + 1];
};

Y_POD_THREAD(TDebugInfo) TlsDebugInfo;

void SetCurrentOperationId(const char* operationId) {
    size_t len = strlcpy(
        (&TlsDebugInfo)->OperationId,
        operationId,
        OPERATION_ID_MAX_LENGTH);

    const char* threadName = nullptr;
    if (len > THREAD_NAME_MAX_LENGTH) {
        threadName = operationId + (len - THREAD_NAME_MAX_LENGTH + 1);
    } else {
        threadName = operationId;
    }
    TThread::SetCurrentThreadName(threadName);
}

} // namespace NYql
