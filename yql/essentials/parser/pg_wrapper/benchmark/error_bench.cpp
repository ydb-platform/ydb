#include "../pg_compat.h"

#include <benchmark/benchmark.h>
#include <util/system/types.h>

extern "C" {
#include <yql/essentials/parser/pg_wrapper/postgresql/src/include/postgres.h>
#include <yql/essentials/parser/pg_wrapper/postgresql/src/include/utils/elog.h>
}

namespace {

void TestPgTry(benchmark::State& state) {
    volatile ui32 x = 0;
    for (auto _ : state) {
        PG_TRY();
        {
            x += 1;
        }
        PG_CATCH();
        {
        }
        PG_END_TRY();
    }
}
BENCHMARK(TestPgTry);

void TestCppTry(benchmark::State& state) {
    volatile ui32 x = 0;
    for (auto _ : state) {
        try {
            x += 1;
        } catch (...) {
        }
    }
}
BENCHMARK(TestCppTry);

} // namespace
