#pragma once

#if defined(__APPLE__) && (defined(__aarch64__) || defined(_M_ARM64))
#   include "buildinf-osx-arm64.h"
#else
#   include "buildinf-linux.h"
#endif
