#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

namespace NYql::NGBenchmark::NJoins {

YT_STATIC_INITIALIZER(RegisterSuite("joins", SRC_("suites")));

} // namespace NYql::NGBenchmark::NJoins
