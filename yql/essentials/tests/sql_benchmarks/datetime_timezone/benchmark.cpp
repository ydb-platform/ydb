#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

namespace NYql::NGBenchmark::NDatetimeTimezone {

YT_STATIC_INITIALIZER(RegisterSuite("datetime_timezone", SRC_("suites")));

} // namespace NYql::NGBenchmark::NDatetimeTimezone
