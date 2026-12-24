#include "mkql_aggregation_test_data.h"

#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <library/cpp/yt/misc/static_initializer.h>

#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/random/mersenne.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <numeric>
#include <ranges>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

constexpr ui32 NestedListSize = 3'333;
constexpr size_t FoldRowCount = 3'333'333;

TRuntimeNode MakeFoldFoldProgram(TProgramBuilder& builder) {
    const auto one = NTest::ConvertValueToLiteralNode(builder, ui32(1));
    const auto count = NTest::ConvertValueToLiteralNode(builder, ui64(NestedListSize));
    const auto firstList = builder.Replicate(one, count, "", 0, 0);
    const auto secondList = builder.Replicate(firstList, count, "", 0, 0);
    return builder.Fold(secondList, NTest::ConvertValueToLiteralNode(builder, ui32(0)),
                        [&](TRuntimeNode item, TRuntimeNode state) {
                            const auto partialSum = builder.Fold(item, NTest::ConvertValueToLiteralNode(builder, ui32(0)),
                                                                 [&](TRuntimeNode innerItem, TRuntimeNode innerState) {
                                                                     return builder.AggrAdd(innerState, innerItem);
                                                                 });
                            return builder.AggrAdd(state, partialSum);
                        });
}

template <bool UseLLVM>
void FoldFoldExecute(benchmark::State& state) {
    TSetup<UseLLVM> setup;
    const auto program = MakeFoldFoldProgram(*setup.PgmBuilder);
    const auto graph = setup.BuildGraph(program);
    const auto& context = graph->GetContext();
    Y_ENSURE(context.ExecuteLLVM == UseLLVM, "Expected ExecuteLLVM=" << UseLLVM << ", got " << context.ExecuteLLVM);

    const auto sum = graph->GetValue().template Get<ui32>();
    Y_ENSURE(sum == NestedListSize * NestedListSize, "Unexpected nested fold sum: " << sum);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        graph->Invalidate();
        auto value = graph->GetValue().template Get<ui32>();
        benchmark::DoNotOptimize(value);
    }
}

BENCHMARK_TEMPLATE(FoldFoldExecute, false);
#if defined(MKQL_BENCHMARK_CODEGEN)
BENCHMARK_TEMPLATE(FoldFoldExecute, true);
#endif

enum class EFoldOperation {
    Sum,
    PositiveSum,
    MinMaxSum,
    NegativeMinMaxSum,
    TupleAverage,
    CollectAverage,
};

enum class EListKind {
    Array,
    Lazy,
};

struct TFoldCase {
    const char* Name = "";
    EFoldOperation Operation = EFoldOperation::Sum;
    EListKind List = EListKind::Array;
};

struct TFoldReference {
    double Sum = 0;
    double Min = 0;
    double Max = 0;
};

TVector<double> MakeSamples() {
    TMersenne<ui64> random(NTest::CombineAndFoldInputSeed);
    TVector<double> samples(FoldRowCount);
    std::generate(samples.begin(), samples.end(), [&] {
        return std::lerp(NTest::CombineAndFoldSampleLowerBound, NTest::CombineAndFoldSampleUpperBound, random.GenRandReal2());
    });
    return samples;
}

TFoldReference CalculateMinMaxSum(const TVector<double>& samples, bool negativeOnly) {
    TFoldReference result;
    result.Min = negativeOnly ? std::nan("") : samples.front();
    result.Max = result.Min;
    for (const double value : samples) {
        if (!negativeOnly || value < 0.0) {
            result.Min = std::fmin(result.Min, value);
            result.Max = std::fmax(result.Max, value);
            result.Sum += value;
        }
    }
    return result;
}

TFoldReference CalculateFoldReference(const TVector<double>& samples, EFoldOperation operation) {
    if (operation == EFoldOperation::MinMaxSum || operation == EFoldOperation::NegativeMinMaxSum) {
        return CalculateMinMaxSum(samples, operation == EFoldOperation::NegativeMinMaxSum);
    }
    const auto sum = operation == EFoldOperation::PositiveSum
                         ? std::accumulate(samples.cbegin(), samples.cend(), 0.0, [](double total, double value) {
                               return value > 0.0 ? total + value : total;
                           })
                         : std::accumulate(samples.cbegin(), samples.cend(), 0.0);
    if (operation == EFoldOperation::TupleAverage || operation == EFoldOperation::CollectAverage) {
        return {.Sum = sum / samples.size()};
    }
    return {.Sum = sum};
}

TRuntimeNode MakeFoldInput(TProgramBuilder& builder, TCallable* list, EListKind kind) {
    const TRuntimeNode source(list, /*isImmediate=*/false);
    return kind == EListKind::Array ? builder.Collect(source) : builder.LazyList(source);
}

TRuntimeNode MakeSumFold(TProgramBuilder& builder, TRuntimeNode source, bool positiveOnly) {
    if (positiveOnly) {
        source = builder.Filter(source, [&](TRuntimeNode item) {
            return builder.AggrGreater(item, NTest::ConvertValueToLiteralNode(builder, double(0.0)));
        });
    }
    return builder.Fold1(source, [&](TRuntimeNode item) { return item; },
                         [&](TRuntimeNode item, TRuntimeNode value) { return builder.AggrAdd(value, item); });
}

TRuntimeNode MakeMinMaxFold(TProgramBuilder& builder, TRuntimeNode source, bool negativeOnly) {
    if (negativeOnly) {
        source = builder.Filter(source, [&](TRuntimeNode item) {
            return builder.AggrLess(item, NTest::ConvertValueToLiteralNode(builder, double(0.0)));
        });
    }
    return builder.Fold1(source, [&](TRuntimeNode item) { return builder.NewTuple({item, item, item}); },
                         [&](TRuntimeNode item, TRuntimeNode value) { return builder.NewTuple({builder.AggrMin(builder.Nth(value, 0U), item),
                                                                                               builder.AggrMax(builder.Nth(value, 1U), item), builder.AggrAdd(builder.Nth(value, 2U), item)}); });
}

TRuntimeNode MakeAverageFold(TProgramBuilder& builder, TRuntimeNode source, bool collect) {
    if (collect) {
        const auto collected = builder.Collect(source);
        return builder.Div(builder.Fold(collected, NTest::ConvertValueToLiteralNode(builder, double(0.0)),
                                        [&](TRuntimeNode item, TRuntimeNode value) { return builder.AggrAdd(value, item); }), builder.Length(collected));
    }
    const auto fold = builder.Fold(source,
                                   NTest::ConvertValueToLiteralNode(builder, std::tuple<double, ui64>{double(0.0), ui64(0)}),
                                   [&](TRuntimeNode item, TRuntimeNode value) {
                                       return builder.NewTuple({builder.AggrAdd(builder.Nth(value, 0U), item), builder.Increment(builder.Nth(value, 1U))});
                                   });
    return builder.Div(builder.Nth(fold, 0U), builder.Nth(fold, 1U));
}

TRuntimeNode MakeFoldProgram(TProgramBuilder& builder, TCallable* list, EListKind kind, EFoldOperation operation) {
    const auto source = MakeFoldInput(builder, list, kind);
    switch (operation) {
        case EFoldOperation::Sum:
        case EFoldOperation::PositiveSum:
            return MakeSumFold(builder, source, operation == EFoldOperation::PositiveSum);
        case EFoldOperation::MinMaxSum:
        case EFoldOperation::NegativeMinMaxSum:
            return MakeMinMaxFold(builder, source, operation == EFoldOperation::NegativeMinMaxSum);
        case EFoldOperation::TupleAverage:
        case EFoldOperation::CollectAverage:
            return MakeAverageFold(builder, source, operation == EFoldOperation::CollectAverage);
    }
    Y_ENSURE(false, "Unknown fold operation");
}

void CheckFoldResult(const NUdf::TUnboxedValue& value, EFoldOperation operation, const TFoldReference& reference) {
    if (operation == EFoldOperation::MinMaxSum || operation == EFoldOperation::NegativeMinMaxSum) {
        Y_ENSURE(value.HasValue(), "Fold result must be present");
        auto tuple = value.GetOptionalValue();
        Y_ENSURE(tuple.GetElement(0).Get<double>() == reference.Min);
        Y_ENSURE(tuple.GetElement(1).Get<double>() == reference.Max);
        Y_ENSURE(tuple.GetElement(2).Get<double>() == reference.Sum);
    } else {
        Y_ENSURE(value.Get<double>() == reference.Sum);
    }
}

template <bool UseLLVM>
void FoldWorkload(benchmark::State& state, EFoldOperation operation, EListKind kind) {
    TSetup<UseLLVM> setup;
    auto& builder = *setup.PgmBuilder;
    const auto listType = NTest::ConvertToMinikqlType<TVector<double>>(builder);
    auto* list = TCallableBuilder(builder.GetTypeEnvironment(), "TestList", listType).Build();
    const auto program = MakeFoldProgram(builder, list, kind, operation);
    const auto graph = setup.BuildGraph(program, {list});
    auto& context = graph->GetContext();
    Y_ENSURE(context.ExecuteLLVM == UseLLVM, "Expected ExecuteLLVM=" << UseLLVM << ", got " << context.ExecuteLLVM);

    const auto samples = MakeSamples();
    const auto values = samples | std::views::transform(&ToValue<double>);
    const NUdf::TUnboxedValue input = graph->GetHolderFactory().RangeAsArray(values.begin(), values.end());
    auto* entry = graph->GetEntryPoint(0, /*require=*/true);
    entry->SetValue(context, NUdf::TUnboxedValue(input));
    CheckFoldResult(graph->GetValue(), operation, CalculateFoldReference(samples, operation));
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        entry->SetValue(context, NUdf::TUnboxedValue(input));
        auto value = graph->GetValue();
        benchmark::DoNotOptimize(value);
    }
}

void FoldCppBaseline(benchmark::State& state, EFoldOperation operation) {
    const auto samples = MakeSamples();
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = CalculateFoldReference(samples, operation);
        benchmark::DoNotOptimize(result);
    }
}

void RegisterFoldCase(const TFoldCase& entry) {
    const TString prefix(entry.Name);
    benchmark::RegisterBenchmark((prefix + "/Execute/Interpreter").c_str(), FoldWorkload<false>, entry.Operation, entry.List);
#if defined(MKQL_BENCHMARK_CODEGEN)
    benchmark::RegisterBenchmark((prefix + "/Execute/LLVM").c_str(), FoldWorkload<true>, entry.Operation, entry.List);
#endif
}

YT_STATIC_INITIALIZER({
    benchmark::RegisterBenchmark("Fold/SumDouble/Cpp", FoldCppBaseline, EFoldOperation::Sum);
    benchmark::RegisterBenchmark("Fold/SumDoubleFiltered/Cpp", FoldCppBaseline, EFoldOperation::PositiveSum);
    benchmark::RegisterBenchmark("Fold/MinMaxSumDouble/Cpp", FoldCppBaseline, EFoldOperation::MinMaxSum);
    benchmark::RegisterBenchmark("Fold/MinMaxSumDoubleFiltered/Cpp", FoldCppBaseline, EFoldOperation::NegativeMinMaxSum);
    benchmark::RegisterBenchmark("Fold/AvgDouble/Cpp", FoldCppBaseline, EFoldOperation::TupleAverage);

    constexpr std::array<TFoldCase, 11> cases = {{
        {.Name = "SumDoubleArrayList", .Operation = EFoldOperation::Sum, .List = EListKind::Array},
        {.Name = "SumDoubleLazyList", .Operation = EFoldOperation::Sum, .List = EListKind::Lazy},
        {.Name = "SumDoubleFilteredArrayList", .Operation = EFoldOperation::PositiveSum, .List = EListKind::Array},
        {.Name = "SumDoubleFilteredLazyList", .Operation = EFoldOperation::PositiveSum, .List = EListKind::Lazy},
        {.Name = "MinMaxSumDoubleArrayList", .Operation = EFoldOperation::MinMaxSum, .List = EListKind::Array},
        {.Name = "MinMaxSumDoubleLazyList", .Operation = EFoldOperation::MinMaxSum, .List = EListKind::Lazy},
        {.Name = "MinMaxSumDoubleFilteredArrayList", .Operation = EFoldOperation::NegativeMinMaxSum, .List = EListKind::Array},
        {.Name = "MinMaxSumDoubleFilteredLazyList", .Operation = EFoldOperation::NegativeMinMaxSum, .List = EListKind::Lazy},
        {.Name = "AvgDoubleByTupleFoldArrayList", .Operation = EFoldOperation::TupleAverage, .List = EListKind::Array},
        {.Name = "AvgDoubleByTupleFoldLazyList", .Operation = EFoldOperation::TupleAverage, .List = EListKind::Lazy},
        {.Name = "AvgDoubleByCollectFoldLazyList", .Operation = EFoldOperation::CollectAverage, .List = EListKind::Lazy},
    }};
    for (const auto& entry : cases) {
        RegisterFoldCase(entry);
    }
});

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
