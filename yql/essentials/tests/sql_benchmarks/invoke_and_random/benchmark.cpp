#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

namespace NYql::NGBenchmark::NInvokeAndRandom {

YT_STATIC_INITIALIZER(RegisterSuite("invoke_and_random", SRC_("suites")));

} // namespace NYql::NGBenchmark::NInvokeAndRandom
