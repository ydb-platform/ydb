#pragma once

#include <yql/essentials/public/langver/yql_langver.h>

namespace NYql {

// FIXME: Bump to 2026.03 after rebuilding the FastCheck, PureCalc and Embedded resources.
inline constexpr TLangVersion TestLangVersion = MakeLangVersion(2026, 2);

} // namespace NYql
