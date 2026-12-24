#include "suite.h"

#include <library/cpp/testing/common/env.h>

#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/system/compat.h>
#include <util/system/defaults.h>
#include <util/system/env.h>
#include <util/system/platform.h>

#include <cerrno>

namespace {

[[noreturn]] void Execv(TString path, char* const argv[]) {
#ifdef _win_
    path += ".exe";
    ::_execv(path.c_str(), argv);
#else
    ::execv(path.c_str(), argv);
#endif
    ythrow TSystemError(errno) << "Cannot execute " << path;
}

} // namespace

int main(int, char** argv) {
    // ya lists benchmarks separately before applying its own --benchmark_filter.
    SetEnv(NYql::NGBenchmark::SuiteEnv, Y_STRINGIZE(YQL_SQL_BENCHMARK_SUITE));
    Execv(BinaryPath("yql/essentials/tests/sql_benchmarks/runner/runner"), argv);
}
