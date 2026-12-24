#include "debug_info.h"

#include <util/generic/strbuf.h>
#include <util/string/cast.h>
#include <util/string/strip.h>

#include <fstream>
#include <string>

namespace NYql {

long GetRunningThreadsCount() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        TStringBuf value(line);
        long count;
        if (value.SkipPrefix("Threads:") && TryFromString(StripString(value), count)) {
            return count;
        }
    }
    return -2;
}

} // namespace NYql
