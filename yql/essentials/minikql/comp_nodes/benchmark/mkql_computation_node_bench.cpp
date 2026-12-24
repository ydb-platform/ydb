#include <benchmark/benchmark.h>

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>

#include <array>
#include <cstring>

namespace NKikimr::NMiniKQL::NBenchmarks {
namespace {

constexpr ui32 RowCount = 10'000;
constexpr TStringBuf GrepNeedle = "ABCDE";
constexpr TStringBuf GrepText = "ABCDF";
constexpr size_t KeyField = 0;
constexpr size_t ValueField = 1;
constexpr size_t FieldCount = 2;

struct TTestProgram {
    TRuntimeNode Program;
    TNode* Input = nullptr;
};

TType* MakeKeyValueRowType(TProgramBuilder& builder) {
    const auto keyType = builder.NewDataType(NUdf::TDataType<ui32>::Id);
    const auto stringType = builder.NewDataType(NUdf::TDataType<char*>::Id);
    return builder.NewStructType({{"key", keyType}, {"value", stringType}});
}

TTestProgram MakeHoldersProgram(TProgramBuilder& builder) {
    const auto structType = MakeKeyValueRowType(builder);
    const auto mark = builder.NewDataLiteral<NUdf::EDataSlot::String>("!");
    auto* list = TCallableBuilder(builder.GetTypeEnvironment(), "TestList", builder.NewListType(structType)).Build();
    auto program = builder.Map(builder.LazyList(TRuntimeNode(list, /*isImmediate=*/false)), [&](TRuntimeNode item) {
        return builder.NewStruct({{"key", builder.Member(item, "key")},
                                  {"value", builder.AggrConcat(mark, builder.Member(item, "value"))}});
    });
    return {.Program = program, .Input = list};
}

TTestProgram MakeGrepProgram(TProgramBuilder& builder) {
    const auto row = builder.Arg(MakeKeyValueRowType(builder));
    const auto needle = builder.NewDataLiteral<NUdf::EDataSlot::String>(GrepNeedle);
    return {.Program = builder.Equals(builder.Member(row, "value"), needle), .Input = row.GetNode()};
}

NUdf::TUnboxedValue MakeHoldersInput(const THolderFactory& factory) {
    NUdf::TUnboxedValue* items = nullptr;
    NUdf::TUnboxedValue rows = factory.CreateDirectArrayHolder(RowCount, items);
    for (ui32 index = 0; index < RowCount; ++index) {
        NUdf::TUnboxedValue* members = nullptr;
        items[index] = factory.CreateDirectArrayHolder(FieldCount, members);
        members[KeyField] = NUdf::TUnboxedValuePod(index);
        members[ValueField] = MakeString("ABCDEFGHIJKL");
    }
    return rows;
}

template <typename TConsumer>
void ForEachHolder(IComputationGraph& graph, TConsumer consume) {
    const auto iterator = graph.GetValue().GetListIterator();
    for (NUdf::TUnboxedValue current; iterator.Next(current);) {
        consume(current);
    }
}

void CheckHoldersOutput(IComputationGraph& graph) {
    ui32 index = 0;
    ForEachHolder(graph, [&](const NUdf::TUnboxedValue& current) {
        Y_ENSURE(current.GetElement(KeyField).Get<ui32>() == index, "Unexpected holder key at " << index);
        const auto value = current.GetElement(ValueField);
        Y_ENSURE(value.AsStringRef() == "!ABCDEFGHIJKL", "Unexpected holder value at " << index);
        ++index;
    });
    Y_ENSURE(index == RowCount, "Unexpected number of holder rows: " << index);
}

template <bool UseLLVM>
void Holders(benchmark::State& state) {
    TSetup<UseLLVM> setup;
    const auto program = MakeHoldersProgram(*setup.PgmBuilder);
    const auto graph = setup.BuildGraph(program.Program, {program.Input});
    auto& context = graph->GetContext();
    Y_ENSURE(context.ExecuteLLVM == UseLLVM, "Expected ExecuteLLVM=" << UseLLVM << ", got " << context.ExecuteLLVM);

    const auto input = MakeHoldersInput(graph->GetHolderFactory());
    auto* entry = graph->GetEntryPoint(0, /*require=*/true);
    entry->SetValue(context, NUdf::TUnboxedValue(input));
    CheckHoldersOutput(*graph);
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        entry->SetValue(context, NUdf::TUnboxedValue(input));
        ForEachHolder(*graph, [](NUdf::TUnboxedValue& row) { benchmark::DoNotOptimize(row); });
    }
}

template <typename TValue>
void SetGrepRow(TValue* fields, ui32 key, NUdf::TUnboxedValuePod text) {
    fields[KeyField] = NUdf::TUnboxedValuePod(key);
    fields[ValueField] = text;
}

// This scalar comparison has no code generation root, even in an LLVM-enabled build.
void Grep(benchmark::State& state) {
    TSetup<false> setup;
    const auto program = MakeGrepProgram(*setup.PgmBuilder);
    const auto graph = setup.BuildGraph(program.Program, {program.Input});
    NUdf::TUnboxedValue* fields = nullptr;
    const NUdf::TUnboxedValue row = graph->GetHolderFactory().CreateDirectArrayHolder(FieldCount, fields);
    const auto text = NUdf::TUnboxedValuePod::Embedded(GrepText);
    auto* entry = graph->GetEntryPoint(0, /*require=*/true);
    auto& context = graph->GetContext();
    SetGrepRow(fields, 0, text);
    entry->SetValue(context, NUdf::TUnboxedValue(row));
    Y_ENSURE(!graph->GetValue().Get<bool>(), "Unexpected grep match");
    ui32 key = 0;
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        SetGrepRow(fields, key++, text);
        entry->SetValue(context, NUdf::TUnboxedValue(row));
        auto keep = graph->GetValue().Get<bool>();
        benchmark::DoNotOptimize(keep);
    }
}

NUdf::TUnboxedValuePod SpecialFunc(const NUdf::TUnboxedValuePod* args) {
    const auto stringRef = args[ValueField].AsStringRef();
    return NUdf::TUnboxedValuePod(stringRef.Size() == GrepNeedle.size() && std::memcmp(stringRef.Data(), GrepNeedle.data(), GrepNeedle.size()) == 0);
}

void GrepSpecialFunc(benchmark::State& state) {
    std::array<NUdf::TUnboxedValuePod, FieldCount> fields;
    const auto text = NUdf::TUnboxedValuePod::Embedded(GrepText);
    SetGrepRow(fields.data(), 0, text);
    Y_ENSURE(!SpecialFunc(fields.data()).Get<bool>(), "Unexpected special-function match");
    ui32 key = 0;
    for (auto ignored : state) {
        Y_UNUSED(ignored);
        SetGrepRow(fields.data(), key++, text);
        benchmark::DoNotOptimize(fields);
        auto keep = SpecialFunc(fields.data()).Get<bool>();
        benchmark::DoNotOptimize(keep);
    }
}

BENCHMARK_TEMPLATE(Holders, false);
BENCHMARK(Grep);
BENCHMARK(GrepSpecialFunc);
#if defined(MKQL_BENCHMARK_CODEGEN)
BENCHMARK_TEMPLATE(Holders, true);
#endif

} // namespace
} // namespace NKikimr::NMiniKQL::NBenchmarks
