#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/computation/test_support/mkql_pattern_test_utils.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <util/generic/vector.h>
#include <util/generic/yexception.h>

#include <functional>
#include <ranges>
#include <vector>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

constexpr ui64 AddLeft = 123'591'592;
constexpr ui64 AddRight = 323'591'592;
constexpr ui64 FilterSize = 100'000;
constexpr ui64 FilterExpectedSum = 136'480'896;
constexpr ui64 FilterExpectedCount = 782;
constexpr ui64 RandomSeed = 1;
constexpr ui64 TestTimestamp = 10'000'000;

class TPatternProgram {
public:
    TPatternProgram(TComputationNodeFactory factory, NUdf::EValidateMode validateMode)
        : Alloc_(__LOCATION__)
        , Environment_(Alloc_)
        , Registry_(CreateFunctionRegistry(CreateBuiltinRegistry())->Clone())
        , Builder_(Environment_, *Registry_)
        , Options_(Alloc_.Ref(), Environment_, std::move(factory), Registry_.Get(),
                   validateMode, NUdf::EValidatePolicy::Exception, "OFF", EGraphPerProcess::Multi)
        , RandomProvider_(CreateDeterministicRandomProvider(RandomSeed))
        , TimeProvider_(CreateDeterministicTimeProvider(TestTimestamp))
    {
    }

    TProgramBuilder& GetBuilder() {
        return Builder_;
    }

    THolder<IComputationGraph> BuildGraph(TRuntimeNode program, const std::vector<TNode*>& entryPoints) {
        TExploringNodeVisitor explorer;
        explorer.Walk(program.GetNode(), Environment_);
        const auto pattern = MakeComputationPattern(explorer, program, entryPoints, Options_);
        return pattern->Clone(Options_.ToComputationOptions(*RandomProvider_, *TimeProvider_));
    }

private:
    TScopedAlloc Alloc_;
    TTypeEnvironment Environment_;
    TIntrusivePtr<IFunctionRegistry> Registry_;
    TProgramBuilder Builder_;
    TComputationPatternOpts Options_;
    TIntrusivePtr<IRandomProvider> RandomProvider_;
    TIntrusivePtr<ITimeProvider> TimeProvider_;
};

using TAddFunction = std::function<ui64(ui64, ui64)>;
using TUnboxedAddFunction = std::function<NUdf::TUnboxedValue(NUdf::TUnboxedValue&, NUdf::TUnboxedValue&)>;

void CheckAddResult(ui64 result) {
    Y_ENSURE(result == AddLeft + AddRight, "Unexpected addition result: " << result);
}

void AddGraph(benchmark::State& state) {
    TPatternProgram program(GetBuiltinFactory(), NUdf::EValidateMode::Lazy);
    auto& builder = program.GetBuilder();
    const auto left = NTest::ConvertValueToLiteralNode(builder, AddLeft);
    const auto right = NTest::ConvertValueToLiteralNode(builder, AddRight);
    const auto graph = program.BuildGraph(builder.Add(left, right), {});
    CheckAddResult(graph->GetValue().Get<ui64>());
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = graph->GetValue().Get<ui64>();
        benchmark::DoNotOptimize(result);
    }
}

void AddLambda(benchmark::State& state) {
    TAddFunction add = [](ui64 left, ui64 right) { return left + right; };
    benchmark::DoNotOptimize(add);
    CheckAddResult(add(AddLeft, AddRight));
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = add(AddLeft, AddRight);
        benchmark::DoNotOptimize(result);
    }
}

void AddUnboxedLambda(benchmark::State& state) {
    TUnboxedAddFunction add = [](NUdf::TUnboxedValue& left, NUdf::TUnboxedValue& right) {
        return NUdf::TUnboxedValuePod(left.Get<ui64>() + right.Get<ui64>());
    };
    NUdf::TUnboxedValue left{NUdf::TUnboxedValuePod(AddLeft)};
    NUdf::TUnboxedValue right{NUdf::TUnboxedValuePod(AddRight)};
    benchmark::DoNotOptimize(add);
    CheckAddResult(add(left, right).Get<ui64>());
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = add(left, right).Get<ui64>();
        benchmark::DoNotOptimize(result);
    }
}

struct TFilterResult {
    ui64 Sum = 0;
    ui64 Count = 0;
};

void CheckFilterResult(const TFilterResult& result) {
    Y_ENSURE(result.Sum == FilterExpectedSum, "Unexpected filter sum: " << result.Sum);
    Y_ENSURE(result.Count == FilterExpectedCount, "Unexpected filter count: " << result.Count);
}

TFilterResult RunFilterGraph(IComputationGraph& graph) {
    TFilterResult result;
    for (auto value = graph.GetValue(); value.HasValue(); value = graph.GetValue()) {
        result.Sum += value.Get<ui64>();
        ++result.Count;
    }
    return result;
}

template <typename TPredicate>
TFilterResult RunFilterBaseline(const TVector<ui64>& data, const TPredicate& predicate) {
    TFilterResult result;
    for (const auto& value : data) {
        if (predicate(value)) {
            result.Sum += value;
            ++result.Count;
        }
    }
    return result;
}

template <bool Wide>
void FilterGraph(benchmark::State& state) {
    TPatternProgram program(NTest::GetListTestFactory(), NUdf::EValidateMode::Max);
    auto& builder = program.GetBuilder();
    const auto listType = NTest::ConvertToMinikqlType<TVector<ui64>>(builder);
    auto* list = TCallableBuilder(builder.GetTypeEnvironment(), "TestList", listType).Build();
    const auto graph = program.BuildGraph(NTest::CreateFilter<Wide>(builder, FilterSize, list), {list});
    const auto data = NTest::MakeCyclicUint64FlowInput(FilterSize);
    const auto values = data | std::views::transform(&ToValue<ui64>);
    const NUdf::TUnboxedValue input = graph->GetHolderFactory().RangeAsArray(values.begin(), values.end());
    auto* entry = graph->GetEntryPoint(0, /*require=*/true);
    auto& context = graph->GetContext();
    entry->SetValue(context, NUdf::TUnboxedValue(input));
    CheckFilterResult(RunFilterGraph(*graph));
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        entry->SetValue(context, NUdf::TUnboxedValue(input));
        auto result = RunFilterGraph(*graph);
        benchmark::DoNotOptimize(result);
    }
}

template <bool TypeErased>
void FilterBaseline(benchmark::State& state) {
    const auto data = NTest::MakeCyclicUint64FlowInput(FilterSize);
    const auto predicate = [](ui64 value) { return value % NTest::Uint64FlowFilterDivisor == 0; };
    auto selectedPredicate = [&] {
        if constexpr (TypeErased) {
            return std::function<bool(ui64)>(predicate);
        } else {
            return predicate;
        }
    }();
    benchmark::DoNotOptimize(selectedPredicate);
    CheckFilterResult(RunFilterBaseline(data, selectedPredicate));
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        auto result = RunFilterBaseline(data, selectedPredicate);
        benchmark::DoNotOptimize(result);
    }
}

BENCHMARK(AddGraph);
BENCHMARK(AddLambda);
BENCHMARK(AddUnboxedLambda);
BENCHMARK_TEMPLATE(FilterGraph, false);
BENCHMARK_TEMPLATE(FilterBaseline, false);
BENCHMARK_TEMPLATE(FilterBaseline, true);
#if defined(MKQL_BENCHMARK_WIDE_FILTER)
BENCHMARK_TEMPLATE(FilterGraph, true);
#endif

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
