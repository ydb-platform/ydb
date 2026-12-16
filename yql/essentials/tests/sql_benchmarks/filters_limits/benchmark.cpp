#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

namespace NYql::NGBenchmark::NFiltersLimits {

YT_STATIC_INITIALIZER(RegisterSuite("filters_limits", SRC_("suites")));

} // namespace NYql::NGBenchmark::NFiltersLimits
