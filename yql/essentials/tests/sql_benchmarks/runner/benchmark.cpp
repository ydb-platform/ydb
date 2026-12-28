#include <yql/essentials/tests/sql_benchmarks/suite.h>
#include <yql/essentials/tools/purebench/gbenchmark/register.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/yt/misc/static_initializer.h>

#include <util/generic/string.h>
#include <util/system/env.h>

namespace NYql::NGBenchmark {
namespace {

void RegisterSqlBenchmarks() {
    if (const auto suite = GetEnv(SuiteEnv); !suite.empty()) {
        RegisterSuite(suite, SRC_("../" + suite));
    }
}

YT_STATIC_INITIALIZER(RegisterSqlBenchmarks());

} // namespace
} // namespace NYql::NGBenchmark
