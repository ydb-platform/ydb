#include "debug_info.h"

#include <libproc.h>
#include <unistd.h>

namespace NYql {

long GetRunningThreadsCount() {
    proc_taskinfo info{};
    const auto size = proc_pidinfo(getpid(), PROC_PIDTASKINFO, 0, &info, sizeof(info));
    return size == sizeof(info) ? info.pti_threadnum : -2;
}

} // namespace NYql
