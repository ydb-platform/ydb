#pragma once

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <util/generic/vector.h>

namespace NKikimr::NMiniKQL::NTest {

inline constexpr ui64 Uint64FlowFilterDivisor = 128;

// Matches the literal values that CreateFlow embeds when there is no external list.
TVector<ui64> MakeCyclicUint64FlowInput(size_t count);

TComputationNodeFactory GetListTestFactory();
TRuntimeNode CreateFlow(TProgramBuilder& pb, size_t vecSize, TCallable* list);
template <bool Wide>
TRuntimeNode CreateFilter(TProgramBuilder& pb, size_t vecSize, TCallable* list);
template <>
TRuntimeNode CreateFilter<false>(TProgramBuilder& pb, size_t vecSize, TCallable* list);
template <>
TRuntimeNode CreateFilter<true>(TProgramBuilder& pb, size_t vecSize, TCallable* list);

} // namespace NKikimr::NMiniKQL::NTest
