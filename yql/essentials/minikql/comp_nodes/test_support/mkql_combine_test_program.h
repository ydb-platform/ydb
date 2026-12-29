#pragma once

#include <yql/essentials/minikql/mkql_node.h>

namespace NKikimr::NMiniKQL {
class TProgramBuilder;
} // namespace NKikimr::NMiniKQL

namespace NKikimr::NMiniKQL::NTest {

inline constexpr ui64 TpchLastIncludedShipDate = 9'124'596'000'000'000;

enum class ECombiner {
    Stream,
    Flow,
    Wide,
    WideLast,
};

enum class EAggregation {
    SumBySign,
    MinMaxSumBySign,
    SumByKey,
    MinMaxSumByKey,
    MinMaxSumByTuple,
    Tpch,
};

TRuntimeNode MakeCombineTestProgram(TProgramBuilder& builder, TRuntimeNode list, ECombiner combiner, EAggregation aggregation);

} // namespace NKikimr::NMiniKQL::NTest
