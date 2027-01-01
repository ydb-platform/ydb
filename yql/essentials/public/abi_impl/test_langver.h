#pragma once

#include <yql/essentials/public/langver/yql_langver.h>

namespace NYql {

inline const TLangVersion TestLangVersion = GetMaxReleasedLangVersion();

} // namespace NYql
