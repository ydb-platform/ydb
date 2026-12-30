#pragma once

#include "mkql_block_fuzzer.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_test_setup.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/udf_value_test_support/stream_view.h>
#include <yql/essentials/public/udf/udf_type_printer.h>

#include <util/generic/array_ref.h>

#include <array>
#include <tuple>
#include <type_traits>

namespace NKikimr::NMiniKQL {

template <class T>
struct TIsVector: std::false_type {};

template <class T>
struct TIsVector<TVector<T>>: std::true_type {};

template <class T>
constexpr bool TIsVectorV = TIsVector<std::remove_cvref_t<T>>::value;

template <class... Ts>
TVector<std::tuple<Ts...>> TupleZip(const TVector<Ts>&... vecs) {
    const auto& first = std::get<0>(std::tie(vecs...));
    const std::size_t n = first.size();
    MKQL_ENSURE(((vecs.size() == n) && ...), "Vectors must have same size.");
    TVector<std::tuple<Ts...>> out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        out.emplace_back(vecs[i]...);
    }
    return out;
}

class TBlockHelper {
public:
#if defined(_asan_enabled_) || defined(_msan_enabled_)
    constexpr static size_t ManyIterations = 100;
#else
    constexpr static size_t ManyIterations = 1000;
#endif

    explicit TBlockHelper(NYql::EDatumValidationMode validationMode = NYql::EDatumValidationMode::Expensive)
        : Setup_(GetNodeTestFactory())
        , Pb_(*Setup_.PgmBuilder)
    {
        Setup_.RuntimeSettings->DatumValidation.Set(validationMode);
    }

    TProgramBuilder& ProgramBuilder() {
        return Pb_;
    }

    void ValidateDatum(arrow::Datum datum, TMaybe<arrow::ValueDescr> expectedDescription, const TType* type) {
        ::NKikimr::NMiniKQL::ValidateDatum(datum, expectedDescription, type, Setup_.RuntimeSettings->DatumValidation.Get());
    }

    template <typename T>
        requires(!TIsVectorV<T>)
    TRuntimeNode ConvertNodeFuzzied(const T& node, bool) {
        return Pb_.AsScalar(NTest::ConvertValueToLiteralNode(Pb_, node));
    }

    template <typename T>
    TRuntimeNode ConvertNodeFuzzied(const TVector<T>& nodes, bool chunked) {
        ui64 fuzzId = FuzzerHolder_.ReserveFuzzer();
        auto convertedNode = ConvertLiteralListToDatum(NTest::ConvertValueToLiteralNode(Pb_, nodes), fuzzId);
        FuzzerHolder_.CreateFuzzers(fuzzId, convertedNode.GetStaticType(), Pb_.GetTypeEnvironment(),
                                    Setup_.RuntimeSettings->DatumValidation.Get(), chunked);
        return convertedNode;
    }

    template <typename T>
    std::tuple<THolder<IComputationGraph>, NUdf::TUnboxedValue, TType*, TType*> GetScalarBlock(const T& value) {
        auto node = ConvertNodeFuzzied(value, /*chunked=*/false);
        auto blockType = node.GetStaticType();
        auto itemType = AS_TYPE(TBlockType, blockType)->GetItemType();
        auto graph = Setup_.BuildGraph(node);
        auto returnValue = graph->GetValue();
        return std::make_tuple(std::move(graph), std::move(returnValue), itemType, blockType);
    }

    template <typename T>
    std::pair<THolder<IComputationGraph>, NUdf::TUnboxedValue> BuildAndRunListFuzzied(
        const TVector<T>& data)
    {
        auto blockNode = ConvertNodeFuzzied(data, /*chunked=*/false);
        auto blockList = Pb_.NewList(blockNode.GetStaticType(), {blockNode});
        auto pgmReturn = Pb_.Collect(Pb_.ForwardList(Pb_.FromBlocks(Pb_.ToFlow(blockList, {}))));
        auto graph = Setup_.BuildGraph(pgmReturn);
        auto value = graph->GetValue();
        return {std::move(graph), std::move(value)};
    }

    struct TBlockRunOptions {
        size_t Iterations = ManyIterations;
        bool CheckWholeBlocksAndScalars = true;
    };

    struct TStreamRunOptions {
        size_t Iterations = ManyIterations;
        bool Unordered = false;
    };

    /// blockOp(setup, block1, ..., blockN) takes one block per input and returns a single block.
    template <typename TExpected, typename TBlockOp, typename... TInputs>
        requires(sizeof...(TInputs) > 0)
    void TestBlockOperation(const TExpected& expected, const TBlockOp& blockOp, const TInputs&... inputs) {
        TestBlockOperation(TBlockRunOptions{}, expected, blockOp, inputs...);
    }

    template <typename TExpected, typename TBlockOp, typename... TInputs>
        requires(sizeof...(TInputs) > 0)
    void TestBlockOperation(const TBlockRunOptions& options, const TExpected& expected, const TBlockOp& blockOp, const TInputs&... inputs) {
        MKQL_ENSURE(options.Iterations > 0, "At least one iteration is required");
        const auto fuzzerScope = FuzzerHolder_.MakeScope();
        if constexpr ((TIsVectorV<TInputs> || ...)) {
            static_assert(TIsVectorV<TExpected>, "Vector inputs require a vector of expected results");
            (CheckRowCount(inputs, expected.size()), ...);
            const auto resolved = ResolveBlockOpInputs(inputs...);
            auto checkBlocks = [&](bool chunked) {
                auto column = BuildBlockOpStream(resolved, blockOp, chunked);
                RunAndCheckStreamOutput(column, MakeArrayRef(expected), options.Iterations);
            };

            checkBlocks(/*chunked=*/true);
            if (options.CheckWholeBlocksAndScalars) {
                checkBlocks(/*chunked=*/false);
                for (size_t row = 0; row < expected.size(); ++row) {
                    CheckScalar(expected[row], blockOp, ScalarAt(inputs, row)...);
                }
            }
        } else {
            CheckScalar(expected, blockOp, inputs...);
        }
    }

    /// generate() returns a fresh (expected, inputs...) tuple for blockOp on each iteration.
    template <typename TGenerate, typename TBlockOp>
    void TestBlockOperation(const TGenerate& generate, const TBlockOp& blockOp) {
        TestBlockOperation(TBlockRunOptions{}, generate, blockOp);
    }

    template <typename TGenerate, typename TBlockOp>
    void TestBlockOperation(const TBlockRunOptions& options, const TGenerate& generate, const TBlockOp& blockOp) {
        const TBlockRunOptions perSampleOptions{
            .Iterations = 1,
            .CheckWholeBlocksAndScalars = options.CheckWholeBlocksAndScalars,
        };
        WithScopedFuzzers([&] {
            std::apply([&](const auto& expected, const auto&... inputs) {
                TestBlockOperation(perSampleOptions, expected, blockOp, inputs...);
            }, generate());
        }, options.Iterations);
    }

    /// streamOp(setup, wideBlockStream) returns a wide stream of blocks or rows.
    template <typename... TExpected, typename TStreamOp, typename... TInputs>
    void TestBlockStreamOperation(const std::tuple<TVector<TExpected>...>& expected,
                                  const TStreamOp& streamOp, const std::tuple<TInputs...>& inputs) {
        TestBlockStreamOperation(TStreamRunOptions{}, expected, streamOp, inputs);
    }

    // A stream operator can change row counts and order, so only compare the complete result.
    template <typename... TExpected, typename TStreamOp, typename... TInputs>
    void TestBlockStreamOperation(const TStreamRunOptions& options, const std::tuple<TVector<TExpected>...>& expected,
                                  const TStreamOp& streamOp, const std::tuple<TInputs...>& inputs) {
        static_assert(sizeof...(TInputs) > 0, "At least one input column is required");
        MKQL_ENSURE(options.Iterations > 0, "At least one iteration is required");
        const auto fuzzerScope = FuzzerHolder_.MakeScope();
        const auto resolved = std::apply([this](const TInputs&... cols) { return ResolveBlockOpInputs(cols...); }, inputs);
        auto stream = streamOp(Setup_, BuildWideStreamInput(resolved));
        auto rows = ReadWideStreamColumnsAsTuples(stream);
        const auto expectedRows = std::apply([](const auto&... cols) { return TupleZip(cols...); }, expected);
        if (options.Unordered) {
            RunAndCheckStreamOutput<true>(rows, MakeArrayRef(expectedRows), options.Iterations);
        } else {
            RunAndCheckStreamOutput(rows, MakeArrayRef(expectedRows), options.Iterations);
        }
    }

    template <typename T>
    std::tuple<THolder<IComputationGraph>, NUdf::TUnboxedValue, TType*, TType*> GetArrowBlock(const T& value) {
        auto node = ConvertNodeFuzzied(value, /*chunked=*/false);
        auto blockType = node.GetStaticType();
        auto itemType = AS_TYPE(TBlockType, blockType)->GetItemType();
        auto graph = Setup_.BuildGraph(node);
        auto returnValue = graph->GetValue();
        return std::make_tuple(std::move(graph), std::move(returnValue), itemType, blockType);
    }

    template <typename F>
    void WithScopedFuzzers(F&& f, size_t iterations = ManyIterations) {
        MKQL_ENSURE(iterations > 0, "At least one iteration is required");
        for (size_t i = 0; i < iterations; i++) {
            const auto fuzzerScope = FuzzerHolder_.MakeScope();
            f();
        }
    }

private:
    template <typename T>
    static void CheckRowCount(const T& input, size_t expected) {
        if constexpr (TIsVectorV<T>) {
            MKQL_ENSURE(input.size() == expected, "Row count mismatch: expected " << expected << ", got " << input.size());
        }
    }

    template <typename T>
    static decltype(auto) ScalarAt(const T& input, size_t row) {
        if constexpr (TIsVectorV<T>) {
            return input[row];
        } else {
            return input;
        }
    }

    TRuntimeNode ConvertLiteralListToDatum(TRuntimeNode list, ui64 fuzzId);

    TRuntimeNode BlockWideMap(TRuntimeNode flowOrStream, const TProgramBuilder::TWideLambda& handler);

    template <size_t N>
    struct TResolvedBlockOpInputs {
        TVector<TRuntimeNode> VectorLists;
        std::array<TRuntimeNode, N> ScalarNodes{};
        std::array<int, N> ColumnIndex{};
    };

    template <typename... TInputs>
    TResolvedBlockOpInputs<sizeof...(TInputs)> ResolveBlockOpInputs(const TInputs&... inputs) {
        TResolvedBlockOpInputs<sizeof...(TInputs)> resolved;
        int nextColumn = 0;
        [&]<size_t... Is>(std::index_sequence<Is...>) {
            ([&] {
                if constexpr (TIsVectorV<TInputs>) {
                    resolved.ColumnIndex[Is] = nextColumn++;
                    resolved.VectorLists.push_back(NTest::ConvertValueToLiteralNode(Pb_, inputs));
                } else {
                    resolved.ColumnIndex[Is] = -1;
                    resolved.ScalarNodes[Is] = Pb_.AsScalar(NTest::ConvertValueToLiteralNode(Pb_, inputs));
                }
            }(), ...);
        }(std::index_sequence_for<TInputs...>{});
        return resolved;
    }

    template <size_t N>
    TRuntimeNode BuildWideStreamInput(const TResolvedBlockOpInputs<N>& resolved) {
        auto fuzzed = BuildFuzzedWideStream(resolved.VectorLists, /*chunked=*/true);
        return BlockWideMap(fuzzed, [&](TRuntimeNode::TList columns) -> TRuntimeNode::TList {
            const auto args = AssembleBlockOpArguments(columns, resolved.ScalarNodes, resolved.ColumnIndex);
            TRuntimeNode::TList result(args.begin(), args.end());
            result.push_back(columns.back());
            return result;
        });
    }

    template <size_t N, typename TOp>
    TRuntimeNode BuildBlockOpStream(const TResolvedBlockOpInputs<N>& resolved, const TOp& blockOp, bool chunked) {
        const auto expectedShape = resolved.VectorLists.empty() ? TBlockType::EShape::Scalar : TBlockType::EShape::Many;
        auto fuzzed = BuildFuzzedWideStream(resolved.VectorLists, chunked);
        auto applied = BlockWideMap(fuzzed, [&](TRuntimeNode::TList columns) -> TRuntimeNode::TList {
            const auto args = AssembleBlockOpArguments(columns, resolved.ScalarNodes, resolved.ColumnIndex);
            const auto result = std::apply([&](auto... nodes) { return blockOp(Setup_, nodes...); }, args);
            UNIT_ASSERT_EQUAL(AS_TYPE(TBlockType, result.GetStaticType())->GetShape(), expectedShape);
            return {result, columns.back()};
        });
        return ReadSingleWideStreamColumn(applied);
    }

    template <typename TExpected, typename TOp, typename... TInputs>
    void CheckScalar(const TExpected& expected, const TOp& blockOp, const TInputs&... inputs) {
        auto column = BuildBlockOpStream(ResolveBlockOpInputs(inputs...), blockOp, /*chunked=*/false);
        RunAndCheckStreamOutput(column, MakeArrayRef(&expected, 1), 1);
    }

    template <bool Unordered = false, typename T>
    void RunAndCheckStreamOutput(TRuntimeNode column, TArrayRef<const T> expected, size_t iterations) {
        const auto expectedType = NTest::ConvertToMinikqlType<T>(Pb_);
        const auto itemType = AS_TYPE(TStreamType, column.GetStaticType())->GetItemType();
        UNIT_ASSERT_C(expectedType->IsSameType(*itemType),
                      "Expected " << TypeToString(expectedType) << ", got " << TypeToString(itemType));

        const NYql::NUdf::TUnboxedValueComparatorStreamView<T> expectedRows(expected);
        for (size_t iteration = 0; iteration < iterations; ++iteration) {
            const auto graph = Setup_.BuildGraph(column);
            if constexpr (Unordered) {
                NYql::NUdf::AssertUnboxedValueElementEqualUnordered(graph->GetValue(), expectedRows);
            } else {
                NYql::NUdf::AssertUnboxedValueElementEqual(graph->GetValue(), expectedRows);
            }
        }
    }

    template <size_t N>
    static std::array<TRuntimeNode, N> AssembleBlockOpArguments(const TRuntimeNode::TList& columns,
                                                                const std::array<TRuntimeNode, N>& scalarNodes,
                                                                const std::array<int, N>& columnIndex) {
        std::array<TRuntimeNode, N> args;
        for (size_t i = 0; i < N; ++i) {
            args[i] = columnIndex[i] >= 0 ? columns[static_cast<size_t>(columnIndex[i])] : scalarNodes[i];
        }
        return args;
    }

    TRuntimeNode ReadWideStreamColumnsAsTuples(TRuntimeNode wideStream) {
        auto multiType = AS_TYPE(TMultiType, AS_TYPE(TStreamType, wideStream.GetStaticType())->GetItemType());
        MKQL_ENSURE(multiType->GetElementsCount() >= 1, "Expected at least one column");
        TRuntimeNode narrowFlow;
        if (multiType->GetElementType(0)->IsBlock()) {
            MKQL_ENSURE(multiType->GetElementsCount() >= 2,
                        "Expected at least one data column plus the trailing block-length scalar");
            narrowFlow = Pb_.ToFlow(Pb_.WideFromBlocks(wideStream), {});
        } else {
            narrowFlow = Pb_.ToFlow(wideStream, {});
        }
        auto narrow = Pb_.NarrowMap(narrowFlow, [&](TRuntimeNode::TList items) -> TRuntimeNode {
            return Pb_.NewTuple(items);
        });
        return Pb_.FromFlow(narrow);
    }

    IComputationNode* WrapFuzzStream(TCallable& callable, const TComputationNodeFactoryContext& ctx);

    IComputationNode* WrapWideFuzzStream(TCallable& callable, const TComputationNodeFactoryContext& ctx);

    TComputationNodeFactory GetNodeTestFactory();

    TString TypeToString(TType* type);

    TRuntimeNode FuzzStream(TProgramBuilder& pgmBuilder, TRuntimeNode stream, ui64 fuzzId, const TStreamFuzzOptions& streamFuzzOptions);

    TRuntimeNode WideFuzzStream(TProgramBuilder& pgmBuilder, TRuntimeNode wideStream, const TVector<ui64>& fuzzIds, const TStreamFuzzOptions& streamFuzzOptions);

    TRuntimeNode MaterializeBlockStream(TProgramBuilder& pgmBuilder, TRuntimeNode stream);

    TRuntimeNode BuildFuzzedWideStream(const TVector<TRuntimeNode>& vectorLists, bool chunked);

    TRuntimeNode BuildScalarOnlyWideBlockStream();

    TVector<ui64> MakeWideStreamColumnsFuzzers(TMultiType* multiType, bool chunked);

    TRuntimeNode ReadSingleWideStreamColumn(TRuntimeNode wideBlocks);

    TSetup<false> Setup_;
    TProgramBuilder& Pb_;
    TFuzzerHolder FuzzerHolder_;
};

template <NTest::ETag Tag, typename T>
TVector<NTest::TTagged<T, Tag>> TagVector(const TVector<T>& values) {
    TVector<NTest::TTagged<T, Tag>> result;
    result.reserve(values.size());
    for (const auto& v : values) {
        result.emplace_back(v);
    }
    return result;
}

} // namespace NKikimr::NMiniKQL
