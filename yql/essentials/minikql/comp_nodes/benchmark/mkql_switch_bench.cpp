#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>

namespace NKikimr::NMiniKQL {
namespace {

// Alternative 0 is consumed by an identity handler. Each handler for alternative 1
// either emits a constant marker or maps each matching row to a marker.
template <bool Flow, bool MapInput, bool UseLLVM = false>
void SwitchFirstMatch(benchmark::State& state) {
    const ui32 rows = state.range(0);        // Total input rows across both alternatives.
    const auto firstMatch = state.range(1);  // Zero-based index of the first row tagged 1, or -1 if absent.
    const ui32 probes = state.range(2);      // Number of handlers for alternative 1, excluding the identity handler.
    const bool fixed = state.range(3);       // 0 selects legacy behavior, 1 enables FixedSwitchBehavior.
    const ui64 bufferBytes = state.range(4); // Switch buffer limit in bytes, with 0 meaning unlimited.

    TSetup<UseLLVM> setup;
    setup.RuntimeSettings->FixedSwitchBehavior.Set(fixed);
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto number = pb.NewDataType(NUdf::TDataType<ui32>::Id);
    const auto variant = pb.NewVariantType(pb.NewTupleType({number, number}));
    const auto one = pb.NewDataLiteral<ui32>(1);
    TVector<TRuntimeNode> values(rows, pb.NewVariant(one, 0U, variant));
    ui32 matchingRows = 0;
    if (firstMatch >= 0) {
        const auto match = pb.NewVariant(one, 1U, variant);
        // Map cases supply match_stride, the distance in rows between successive matches.
        // A stride of 2 selects every other row starting at firstMatch. A stride of rows selects one.
        const ui32 stride = MapInput ? state.range(5) : rows;
        for (ui32 i = firstMatch; i < rows; i += stride) {
            values[i] = match;
            ++matchingRows;
        }
    }
    const auto sequence = [&](TRuntimeNode list) { return Flow ? pb.ToFlow(list, {}) : pb.Iterator(list, {}); };
    const auto input = sequence(pb.NewList(variant, values));
    const auto handlerType = Flow ? pb.NewFlowType(number) : pb.NewStreamType(number);
    TVector<TSwitchInput> handlers(probes + 1, {.Indicies = {1U}, .InputType = handlerType, .ResultVariantOffset = std::nullopt});
    handlers.front().Indicies = {0U};
    const auto switched = pb.Switch(input, handlers, [&](ui32 index, TRuntimeNode items) {
        if (index == 0) {
            return items;
        }
        if constexpr (MapInput) {
            return pb.Map(items, [&](TRuntimeNode item) { return pb.Add(item, pb.NewDataLiteral<ui32>(index)); });
        }
        return sequence(pb.NewList(number, {pb.NewDataLiteral<ui32>(index + 1)}));
    }, bufferBytes, handlerType);
    const auto graph = setup.BuildGraph(Flow ? pb.FromFlow(switched) : switched);
    graph->Prepare();
    Y_ENSURE(graph->GetContext().ExecuteLLVM == UseLLVM, "Unexpected Switch execution mode");

    const ui32 identityRows = rows - matchingRows;
    const ui32 outputsPerProbe = MapInput ? matchingRows : ui32(!fixed || matchingRows);
    const ui64 expectedSum = identityRows + ui64(outputsPerProbe) * probes * (probes + 3) / 2;
    for (auto _ : state) {
        graph->Invalidate();
        const auto output = graph->GetValue();
        NUdf::TUnboxedValue item;
        ui32 count = 0;
        ui64 sum = 0;
        while (true) {
            const auto status = output.Fetch(item);
            if (status == NUdf::EFetchStatus::Finish) {
                break;
            }
            if (status == NUdf::EFetchStatus::Ok) {
                ++count;
                sum += item.Get<ui32>();
            }
        }
        Y_ENSURE(count == identityRows + outputsPerProbe * probes && sum == expectedSum, "Unexpected Switch output");
    }
    setup.StatsRegistry->ForEachStat([&](const TStatKey& key, i64 value) {
        if (key.GetName() == "Switch_FlushesCount") {
            state.counters["flushes_per_run"] = double(value) / state.iterations();
        } else if (key.GetName() == "Switch_MaxRowsCount") {
            state.counters["peak_buffer_rows"] = value;
        }
    });
}

template <bool MapInput>
void Cases(benchmark::Benchmark* benchmark) {
    constexpr int rows = 16384;
    std::vector<std::string> names{"rows", "first_match", "probes", "fixed", "buffer_bytes"};
    if constexpr (MapInput) {
        names.emplace_back("match_stride");
    }
    benchmark->ArgNames(names);
    const auto add = [&](std::vector<int64_t> args, int stride) {
        if constexpr (MapInput) {
            args.push_back(stride);
        }
        benchmark->Args(args);
    };
    for (const int fixed : {0, 1}) {
        add({0, -1, 1, fixed, 0}, rows);
        for (const int probes : {1, 8}) {
            for (const int firstMatch : {0, rows - 1, -1}) {
                for (const int bufferBytes : {0, 128 << 10, 256 << 10, 1 << 20}) {
                    add({rows, firstMatch, probes, fixed, bufferBytes}, rows);
                    if constexpr (MapInput) {
                        if (firstMatch == 0) {
                            add({rows, firstMatch, probes, fixed, bufferBytes}, 2);
                        }
                    }
                }
            }
        }
    }
}

BENCHMARK_TEMPLATE(SwitchFirstMatch, false, false)->Name("SwitchStream")->Apply(Cases<false>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, false, true)->Name("SwitchStreamMap")->Apply(Cases<true>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, true, false)->Name("SwitchFlow")->Apply(Cases<false>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, true, true)->Name("SwitchFlowMap")->Apply(Cases<true>);

#if defined(MKQL_BENCHMARK_CODEGEN)
BENCHMARK_TEMPLATE(SwitchFirstMatch, false, false, true)->Name("SwitchStreamLLVM")->Apply(Cases<false>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, false, true, true)->Name("SwitchStreamMapLLVM")->Apply(Cases<true>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, true, false, true)->Name("SwitchFlowLLVM")->Apply(Cases<false>);
BENCHMARK_TEMPLATE(SwitchFirstMatch, true, true, true)->Name("SwitchFlowMapLLVM")->Apply(Cases<true>);
#endif

} // namespace
} // namespace NKikimr::NMiniKQL
