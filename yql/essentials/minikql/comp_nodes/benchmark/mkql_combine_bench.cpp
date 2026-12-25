#include "mkql_aggregation_test_data.h"

#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_combine_test_program.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <library/cpp/yt/misc/static_initializer.h>

#include <util/digest/multi.h>
#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/yexception.h>

#include <algorithm>
#include <array>
#include <functional>
#include <limits>
#include <string_view>
#include <type_traits>
#include <unordered_map>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

using NTest::EAggregation;
using NTest::ECombiner;
using NTest::TKeyRows;
using NTest::TTpchLineItem;
using NTest::TTupleKey;
using NUdf::TUnboxedValue;
using NUdf::TUnboxedValuePod;

constexpr size_t BooleanGroupCount = 2;

struct TMinMaxSum {
    double Sum = 0;
    double Minimum = std::numeric_limits<double>::max();
    double Maximum = std::numeric_limits<double>::lowest();

    void Add(double value) {
        Sum += value;
        Minimum = std::min(Minimum, value);
        Maximum = std::max(Maximum, value);
    }

    bool operator==(const TMinMaxSum&) const = default;
};

template <typename TTotal>
struct TSignGroups {
    TTotal Positive{};
    TTotal NonPositive{};
};

template <typename TTotal>
TSignGroups<TTotal> AggregateBySign(const TKeyRows<i8>& rows) {
    TSignGroups<TTotal> groups;
    for (const auto& row : rows) {
        const double value = row.second;
        if constexpr (std::is_same_v<TTotal, double>) {
            (value > 0.0 ? groups.Positive : groups.NonPositive) += value;
        } else if (value > 0.0) {
            groups.Positive.Add(value);
        } else {
            groups.NonPositive.Add(value);
        }
    }
    return groups;
}

using TTpchKey = std::pair<std::string_view, std::string_view>;

struct TPairHash {
    size_t operator()(const TTupleKey& key) const {
        return CombineHashes(std::hash<ui32>{}(key.first), std::hash<std::string_view>{}(key.second));
    }

    size_t operator()(const TTpchKey& key) const {
        return CombineHashes(std::hash<std::string_view>{}(key.first), std::hash<std::string_view>{}(key.second));
    }
};

// The C++ baseline measures std::unordered_map::emplace, including construction on repeated keys.
template <typename TKey, typename TTotal, typename THasher = std::hash<TKey>>
auto AggregateByKey(const TKeyRows<TKey>& rows) {
    constexpr size_t InitialBuckets = std::is_same_v<TKey, TTupleKey> ? 0 : NTest::CombineSignedKeyRangeSize;
    std::unordered_map<TKey, TTotal, THasher> groups(InitialBuckets);
    for (const auto& [key, value] : rows) {
        auto& total = groups.emplace(key, TTotal{}).first->second;
        if constexpr (std::is_same_v<TTotal, double>) {
            total += value;
        } else {
            total.Add(value);
        }
    }
    return groups;
}

struct TTpchTotals {
    ui64 Count = 0;
    double Price = 0;
    double Discount = 0;
    double Quantity = 0;
    double DiscountedPrice = 0;
    double Charge = 0;

    bool operator==(const TTpchTotals&) const = default;
};

using TTpchGroups = std::unordered_map<TTpchKey, TTpchTotals, TPairHash>;

TTpchGroups AggregateTpch(const TVector<TTpchLineItem>& rows) {
    TTpchGroups groups;
    for (const auto& [date, returnFlag, status, price, tax, discount, quantity] : rows) {
        if (date > NTest::TpchLastIncludedShipDate) {
            continue;
        }
        auto& totals = groups.emplace(TTpchKey{returnFlag, status}, TTpchTotals{}).first->second;
        ++totals.Count;
        totals.Price += price;
        totals.Discount += discount;
        totals.Quantity += quantity;
        const double discounted = price * (1.0 - discount);
        totals.DiscountedPrice += discounted;
        totals.Charge += discounted * (1.0 + tax);
    }
    for (auto& [key, totals] : groups) {
        totals.Discount /= totals.Count;
    }
    return groups;
}

TUnboxedValue EncodeKey(const THolderFactory&, i8 key) {
    return TUnboxedValuePod(key);
}

TUnboxedValue EncodeKey(const THolderFactory&, const std::string& key) {
    return TUnboxedValuePod::Embedded(key);
}

TUnboxedValue EncodeKey(const THolderFactory& factory, const TTupleKey& key) {
    TUnboxedValue* fields = nullptr;
    TUnboxedValue tuple = factory.CreateDirectArrayHolder(2, fields);
    fields[0] = TUnboxedValuePod(key.first);
    fields[1] = TUnboxedValuePod::Embedded(key.second);
    return tuple;
}

template <typename TKey>
TUnboxedValue EncodeKeyedRow(const THolderFactory& factory, const std::pair<TKey, double>& row) {
    TUnboxedValue* fields = nullptr;
    TUnboxedValue tuple = factory.CreateDirectArrayHolder(2, fields);
    fields[0] = EncodeKey(factory, row.first);
    fields[1] = TUnboxedValuePod(row.second);
    return tuple;
}

TUnboxedValue EncodeTpchRow(const THolderFactory& factory, const TTpchLineItem& row) {
    const auto& [date, returnFlag, status, price, tax, discount, quantity] = row;
    TUnboxedValue* fields = nullptr;
    TUnboxedValue tuple = factory.CreateDirectArrayHolder(std::tuple_size_v<TTpchLineItem>, fields);
    fields[0] = TUnboxedValuePod(date);
    fields[1] = TUnboxedValuePod::Embedded(returnFlag);
    fields[2] = TUnboxedValuePod::Embedded(status);
    fields[3] = TUnboxedValuePod(price);
    fields[4] = TUnboxedValuePod(tax);
    fields[5] = TUnboxedValuePod(discount);
    fields[6] = TUnboxedValuePod(quantity);
    return tuple;
}

template <typename TRows, typename TEncode>
TUnboxedValue MakeInput(IComputationGraph& graph, const TRows& rows, TEncode encode) {
    const auto& factory = graph.GetHolderFactory();
    TUnboxedValue* items = nullptr;
    TUnboxedValue input = factory.CreateDirectArrayHolder(rows.size(), items);
    for (const auto& row : rows) {
        *items++ = encode(factory, row);
    }
    return input;
}

template <typename TTotal>
TTotal ReadTotal(const TUnboxedValue& row, ui32 offset) {
    if constexpr (std::is_same_v<TTotal, double>) {
        return row.GetElement(offset).Get<double>();
    } else {
        return {
            .Sum = row.GetElement(offset).Get<double>(),
            .Minimum = row.GetElement(offset + 1).Get<double>(),
            .Maximum = row.GetElement(offset + 2).Get<double>(),
        };
    }
}

template <typename TTotal>
TTotal ReadSignTotal(const TUnboxedValue& row) {
    if constexpr (std::is_same_v<TTotal, double>) {
        return row.Get<double>();
    } else {
        return ReadTotal<TTotal>(row, 0);
    }
}

using TSignResults = std::array<TUnboxedValue, BooleanGroupCount>;

void FetchSignGroups(const TUnboxedValue& stream, TSignResults& groups) {
    for (auto& group : groups) {
        Y_ENSURE(stream.Fetch(group) == NUdf::EFetchStatus::Ok, "Missing group by sign");
    }
}

template <typename TTotal>
void CheckGroups(const TUnboxedValue& value, const TSignGroups<TTotal>& expected, bool stream) {
    TSignResults groups;
    if (stream) {
        FetchSignGroups(value, groups);
        TUnboxedValue extra;
        Y_ENSURE(value.Fetch(extra) == NUdf::EFetchStatus::Finish, "Unexpected group by sign");
    } else {
        Y_ENSURE(value.GetListLength() == groups.size(), "Unexpected group count: " << value.GetListLength());
        const auto iterator = value.GetListIterator();
        for (auto& group : groups) {
            Y_ENSURE(iterator.Next(group), "Missing group by sign");
        }
    }
    const auto first = ReadSignTotal<TTotal>(groups[0]);
    const auto second = ReadSignTotal<TTotal>(groups[1]);
    Y_ENSURE((first == expected.Positive && second == expected.NonPositive) ||
                 (second == expected.Positive && first == expected.NonPositive), "Unexpected aggregation by sign");
}

template <typename TKey>
TKey ReadKey(const TUnboxedValue& value) {
    if constexpr (std::is_same_v<TKey, TTupleKey>) {
        const auto text = value.GetElement(1);
        return {value.GetElement(0).Get<ui32>(), std::string(text.AsStringRef())};
    } else if constexpr (std::is_same_v<TKey, std::string>) {
        return std::string(value.AsStringRef());
    } else {
        return value.Get<TKey>();
    }
}

template <typename TGroups>
void CheckGroup(TGroups& expected, const TUnboxedValue& row) {
    using TKey = typename TGroups::key_type;
    using TTotal = typename TGroups::mapped_type;
    const auto key = ReadKey<TKey>(row.GetElement(0));
    const auto found = expected.find(key);
    Y_ENSURE(found != expected.end(), "Unknown or duplicate aggregation key");
    Y_ENSURE(found->second == ReadTotal<TTotal>(row, 1), "Unexpected aggregate for key");
    expected.erase(found);
}

void CheckGroup(TTpchGroups& expected, const TUnboxedValue& row) {
    const auto returnFlag = row.GetElement(0);
    const auto status = row.GetElement(1);
    const TTpchKey key{returnFlag.AsStringRef(), status.AsStringRef()};
    const auto found = expected.find(key);
    Y_ENSURE(found != expected.end(), "Unknown or duplicate TPC-H group");
    const TTpchTotals actual{
        .Count = row.GetElement(2).Get<ui64>(),
        .Price = row.GetElement(3).Get<double>(),
        .Discount = row.GetElement(4).Get<double>(),
        .Quantity = row.GetElement(5).Get<double>(),
        .DiscountedPrice = row.GetElement(6).Get<double>(),
        .Charge = row.GetElement(7).Get<double>(),
    };
    Y_ENSURE(found->second == actual, "Unexpected TPC-H totals");
    expected.erase(found);
}

template <typename TKey, typename TTotal, typename THasher>
void CheckGroups(const TUnboxedValue& value, std::unordered_map<TKey, TTotal, THasher>& expected, bool) {
    Y_ENSURE(value.GetListLength() == expected.size(), "Expected " << expected.size() << " groups, got " << value.GetListLength());
    const auto iterator = value.GetListIterator();
    for (TUnboxedValue row; iterator.Next(row);) {
        CheckGroup(expected, row);
    }
    Y_ENSURE(expected.empty(), "Missing aggregation groups: " << expected.size());
}

struct TGraphMode {
    ECombiner Combiner = ECombiner::Flow;
    bool UseLLVM = false;
};

template <typename TItem, bool UseLLVM, typename TRows, typename TGroups, typename TEncode>
void RunGraph(benchmark::State& state, ECombiner combiner, EAggregation aggregation, const TRows& rows, TGroups expected, TEncode encode) {
    TSetup<UseLLVM> setup;
    auto& builder = *setup.PgmBuilder;
    const auto listType = NTest::ConvertToMinikqlType<TVector<TItem>>(builder);
    auto* list = TCallableBuilder(builder.GetTypeEnvironment(), "TestList", listType).Build();
    const auto program = NTest::MakeCombineTestProgram(builder, TRuntimeNode(list, /*isImmediate=*/false), combiner, aggregation);
    const bool stream = program.GetStaticType()->IsStream();
    const auto graph = setup.BuildGraph(program, {list});
    auto& context = graph->GetContext();
    Y_ENSURE(context.ExecuteLLVM == UseLLVM, "Expected ExecuteLLVM=" << UseLLVM << ", got " << context.ExecuteLLVM);

    const auto input = MakeInput(*graph, rows, encode);
    auto* entry = graph->GetEntryPoint(0, /*require=*/true);
    entry->SetValue(context, TUnboxedValue(input));
    CheckGroups(graph->GetValue(), expected, stream);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        entry->SetValue(context, TUnboxedValue(input));
        auto value = graph->GetValue();
        if (stream) {
            TSignResults groups;
            FetchSignGroups(value, groups);
            benchmark::DoNotOptimize(groups);
        } else {
            // Collect has already materialized every group.
            benchmark::DoNotOptimize(value);
        }
    }
}

template <typename TItem, typename TRows, typename TCalculate, typename TEncode>
void RunAggregation(benchmark::State& state, TMaybe<TGraphMode> graphMode, EAggregation aggregation, const TRows& rows, TCalculate calculate, TEncode encode) {
    if (!graphMode) {
        for (auto ignored : state) {
            Y_UNUSED(ignored);
            auto result = calculate(rows);
            benchmark::DoNotOptimize(result);
        }
        return;
    }
#if defined(MKQL_BENCHMARK_CODEGEN)
    if (graphMode->UseLLVM) {
        RunGraph<TItem, true>(state, graphMode->Combiner, aggregation, rows, calculate(rows), encode);
        return;
    }
#endif
    RunGraph<TItem, false>(state, graphMode->Combiner, aggregation, rows, calculate(rows), encode);
}

template <typename TTotal>
void BySign(benchmark::State& state, TMaybe<TGraphMode> graphMode) {
    constexpr bool SumOnly = std::is_same_v<TTotal, double>;
    const auto rows = NTest::MakeSignedKeyAggregationRows();
    const auto encode = [](const THolderFactory&, const auto& row) { return TUnboxedValuePod(row.second); };
    RunAggregation<double>(state, graphMode, SumOnly ? EAggregation::SumBySign : EAggregation::MinMaxSumBySign,
                           rows, AggregateBySign<TTotal>, encode);
}

template <typename TTotal>
void BySmallKey(benchmark::State& state, TMaybe<TGraphMode> graphMode) {
    constexpr auto Operation = std::is_same_v<TTotal, double> ? EAggregation::SumByKey : EAggregation::MinMaxSumByKey;
    RunAggregation<std::tuple<i8, double>>(state, graphMode, Operation, NTest::MakeSignedKeyAggregationRows(),
                                           AggregateByKey<i8, TTotal>, EncodeKeyedRow<i8>);
}

template <typename TTotal>
void ByStringKey(benchmark::State& state, TMaybe<TGraphMode> graphMode) {
    constexpr auto Operation = std::is_same_v<TTotal, double> ? EAggregation::SumByKey : EAggregation::MinMaxSumByKey;
    RunAggregation<std::tuple<TStringBuf, double>>(state, graphMode, Operation, NTest::MakeStringKeyAggregationRows(),
                                                   AggregateByKey<std::string, TTotal>, EncodeKeyedRow<std::string>);
}

void ByTupleKey(benchmark::State& state, TMaybe<TGraphMode> graphMode) {
    using TItem = std::tuple<std::tuple<ui32, TStringBuf>, double>;
    RunAggregation<TItem>(state, graphMode, EAggregation::MinMaxSumByTuple, NTest::MakeTupleKeyAggregationRows(),
                          AggregateByKey<TTupleKey, TMinMaxSum, TPairHash>, EncodeKeyedRow<TTupleKey>);
}

void Tpch(benchmark::State& state, TMaybe<TGraphMode> graphMode) {
    using TItem = std::tuple<ui64, TStringBuf, TStringBuf, double, double, double, double>;
    RunAggregation<TItem>(state, graphMode, EAggregation::Tpch, NTest::MakeTpchLineItemRows(), AggregateTpch, EncodeTpchRow);
}

using TWorkload = void (*)(benchmark::State&, TMaybe<TGraphMode>);

void RegisterWorkload(const TString& name, TWorkload workload, bool includeStream = true) {
    benchmark::RegisterBenchmark(("Combine/" + name + "/Cpp").c_str(), workload, TMaybe<TGraphMode>{});
    const auto registerGraph = [&](const char* prefix, ECombiner combiner) {
        const auto path = prefix + name;
        const bool wide = combiner == ECombiner::Wide || combiner == ECombiner::WideLast;
        benchmark::RegisterBenchmark((path + (wide ? "/MiniKQL-LLVM" : "/Interpreter")).c_str(), workload,
                                     TGraphMode{.Combiner = combiner, .UseLLVM = false});
#if defined(MKQL_BENCHMARK_CODEGEN)
        benchmark::RegisterBenchmark((path + (wide ? "/MiniKQL+LLVM" : "/LLVM")).c_str(), workload,
                                     TGraphMode{.Combiner = combiner, .UseLLVM = true});
#endif
    };
    if (includeStream) {
        registerGraph("Stream/", ECombiner::Stream);
    }
    registerGraph("Flow/", ECombiner::Flow);
    registerGraph("WideCombiner/", ECombiner::Wide);
    registerGraph("WideLastCombiner/", ECombiner::WideLast);
}

YT_STATIC_INITIALIZER({
    RegisterWorkload("TestSumDoubleBooleanKeys", BySign<double>);
    RegisterWorkload("TestMinMaxSumDoubleBooleanKeys", BySign<TMinMaxSum>);
    RegisterWorkload("TestSumDoubleSmallKey", BySmallKey<double>);
    RegisterWorkload("TestMinMaxSumDoubleSmallKey", BySmallKey<TMinMaxSum>);
    RegisterWorkload("TestSumDoubleStringKey", ByStringKey<double>);
    RegisterWorkload("TestMinMaxSumDoubleStringKey", ByStringKey<TMinMaxSum>);
    RegisterWorkload("TestMinMaxSumTupleKey", ByTupleKey);
    RegisterWorkload("TestTpch", Tpch, /*includeStream=*/false);
});

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
