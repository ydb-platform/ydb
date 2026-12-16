#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

namespace NYql::NGBenchmark::NValueConversion {

YT_STATIC_INITIALIZER(RegisterSuite("value_conversion", SRC_("suites")));

} // namespace NYql::NGBenchmark::NValueConversion
