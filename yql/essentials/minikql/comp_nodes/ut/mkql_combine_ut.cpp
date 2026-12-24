#include "mkql_computation_node_ut.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_combine_test_program.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/udf_value_test_support/udf_value_comparator_utils.h>
#include <yql/essentials/minikql/mkql_runtime_version.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <cstring>
#include <algorithm>
#include <array>
#include <tuple>

namespace NKikimr::NMiniKQL {

namespace {

ui64 g_Yield = Max<ui64>();
std::array<ui64, 12> g_TestStreamData = {0, 1, 2, 0, 1, 2, 0, 1, 2, 0, 1, 2};
std::array<ui64, 15> g_TestYieldStreamData = {0, 1, 2, g_Yield, 0, g_Yield, 1, 2, 0, 1, 2, 0, g_Yield, 1, 2};

template <bool WithYields>
class TTestStreamWrapper: public TMutableComputationNode<TTestStreamWrapper<WithYields>> {
    using TBaseComputation = TMutableComputationNode<TTestStreamWrapper<WithYields>>;

public:
    class TStreamValue: public TComputationValue<TStreamValue> {
    public:
        using TBase = TComputationValue<TStreamValue>;

        TStreamValue(TMemoryUsageInfo* memInfo, TComputationContext& compCtx, const TTestStreamWrapper* parent)
            : TBase(memInfo)
            , CompCtx_(compCtx)
            , Parent_(parent)
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            constexpr auto size = WithYields ? g_TestYieldStreamData.size() : g_TestStreamData.size();
            if (Index_ == size) {
                return NUdf::EFetchStatus::Finish;
            }

            const auto val = WithYields ? g_TestYieldStreamData[Index_] : g_TestStreamData[Index_];
            if (g_Yield == val) {
                ++Index_;
                return NUdf::EFetchStatus::Yield;
            }

            NUdf::TUnboxedValue* items = nullptr;
            result = CompCtx_.HolderFactory.CreateDirectArrayHolder(2, items);
            items[0] = NUdf::TUnboxedValuePod(val);
            if (((Index_ + 1) % Parent_->PeakStep_) == 0) {
                auto str = MakeStringNotFilled(64UL << 20);
                const auto& buf = str.AsStringRef();
                memset(buf.Data(), ' ', buf.Size());
                items[1] = std::move(str);
            } else {
                items[1] = NUdf::TUnboxedValuePod::Zero();
            }

            ++Index_;
            return NUdf::EFetchStatus::Ok;
        }

        TComputationContext& CompCtx_;
        const TTestStreamWrapper* const Parent_;
        ui64 Index_ = 0;
    };

    TTestStreamWrapper(TComputationMutables& mutables, ui64 peakStep)
        : TBaseComputation(mutables)
        , PeakStep_(peakStep)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TStreamValue>(ctx, this);
    }

private:
    void RegisterDependencies() const final {
    }

    const ui64 PeakStep_;
};

template <bool WithYields>
IComputationNode* WrapTestStream(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    MKQL_ENSURE(callable.GetInputsCount() == 1, "Expected 1 args");
    const ui64 peakStep = AS_VALUE(TDataLiteral, callable.GetInput(0))->AsValue().Get<ui64>();
    return new TTestStreamWrapper<WithYields>(ctx.Mutables, peakStep);
}

TComputationNodeFactory GetNodeFactory() {
    return [](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        if (callable.GetType()->GetName() == "TestList") {
            return new TExternalComputationNode(ctx.Mutables);
        }
        if (callable.GetType()->GetName() == "TestStream") {
            return WrapTestStream<false>(callable, ctx);
        }
        if (callable.GetType()->GetName() == "TestYieldStream") {
            return WrapTestStream<true>(callable, ctx);
        }
        return GetBuiltinFactory()(callable, ctx);
    };
}

template <bool LLVM, bool WithYields = false>
TRuntimeNode MakeStream(TSetup<LLVM>& setup, ui64 peakStep) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    TCallableBuilder callableBuilder(*setup.Env, WithYields ? "TestYieldStream" : "TestStream",
                                     pb.NewStreamType(
                                         NTest::ConvertToMinikqlType<NTest::TStructType<NTest::TStructMember<"a", ui64>, NTest::TStructMember<"b", TStringBuf>>>(pb)));
    callableBuilder.Add(NTest::ConvertValueToLiteralNode(pb, peakStep));

    return TRuntimeNode(callableBuilder.Build(), /*isImmediate=*/false);
}

template <bool OverFlow>
TRuntimeNode Combine(TProgramBuilder& pb, TRuntimeNode stream, std::function<TRuntimeNode(TRuntimeNode, TRuntimeNode)> finishLambda) {
    const auto keyExtractor = [&](TRuntimeNode item) {
        return pb.Member(item, "a");
    };
    const auto init = [&](TRuntimeNode /*key*/, TRuntimeNode item) {
        return item;
    };
    const auto update = [&](TRuntimeNode /*key*/, TRuntimeNode item, TRuntimeNode state) {
        const auto a = pb.Add(pb.Member(item, "a"), pb.Member(state, "a"));
        const auto b = pb.Concat(pb.Member(item, "b"), pb.Member(state, "b"));
        return pb.NewStruct({
            {TStringBuf("a"), a},
            {TStringBuf("b"), b},
        });
    };

    return OverFlow ? pb.FromFlow(pb.CombineCore(pb.ToFlow(stream, {}), keyExtractor, init, update, finishLambda, 64UL << 20)) : pb.CombineCore(stream, keyExtractor, init, update, finishLambda, 64UL << 20);
}

TRuntimeNode Reduce(TProgramBuilder& pb, TRuntimeNode stream) {
    return pb.Condense(stream, NTest::ConvertValueToLiteralNode(pb, ui64(0)),
                       [&](TRuntimeNode, TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, bool(false)); },
                       [&](TRuntimeNode item, TRuntimeNode state) { return pb.Add(state, item); });
}

TRuntimeNode StreamToString(TProgramBuilder& pb, TRuntimeNode stream) {
    const auto sorted = pb.Sort(stream, NTest::ConvertValueToLiteralNode(pb, bool(true)),
                                [&](TRuntimeNode item) {
                                    return item;
                                });

    return pb.Condense(sorted, NTest::ConvertValueToLiteralNode(pb, TStringBuf("|")),
                       [&](TRuntimeNode, TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, bool(false)); },
                       [&](TRuntimeNode item, TRuntimeNode state) { return pb.Concat(pb.Concat(state, pb.ToString(item)), NTest::ConvertValueToLiteralNode(pb, TStringBuf("|"))); });
}

} // namespace

Y_UNIT_TEST_SUITE(TMiniKQLCombineStreamTest) {
Y_UNIT_TEST_LLVM(TestFullCombineWithOptOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|4|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithListOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return list;
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|4|4|8|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithStreamOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return pb.Iterator(list, MakeArrayRef(&state, 1));
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|4|4|8|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithOptOutAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|1|1|2|2|2|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestFullCombineWithListAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return list;
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|0|0|1|1|1|1|2|2|2|2|2|2|4|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestFullCombineWithStreamAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return pb.Iterator(list, MakeArrayRef(&state, 1));
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|0|0|1|1|1|1|2|2|2|2|2|2|4|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestPartialFlush) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, 6UL);
    const auto combine = Combine<false>(pb, stream, finish);
    {
        const auto pgm = Reduce(pb, combine);
        const auto graph = setup.BuildGraph(pgm);
        const auto streamVal = graph->GetValue();
        NUdf::TUnboxedValue result;
        UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

        AssertUnboxedValueElementEqual(result, ui64(12UL));
    }
    {
        const auto pgm = StreamToString(pb, combine);
        const auto graph = setup.BuildGraph(pgm);
        const auto streamVal = graph->GetValue();
        NUdf::TUnboxedValue result;
        UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

        AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|2|2|4|4|"));
    }
}

Y_UNIT_TEST_LLVM(TestCombineInSingleProc) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, 6UL);
    const auto pgm = Reduce(pb, Combine<false>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm, EGraphPerProcess::Single);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, ui64(12UL));
}

Y_UNIT_TEST_LLVM(TestCombineSwithYield) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    auto stream = MakeStream(setup, Max<ui64>());
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item) { return Combine<false>(pb, item, finish); },
                       1,
                       pb.NewStreamType(NTest::ConvertToMinikqlType<ui64>(pb)));

    const auto pgm = StreamToString(pb, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|1|1|1|1|2|2|2|2|"));
}
} // Y_UNIT_TEST_SUITE(TMiniKQLCombineStreamTest)

Y_UNIT_TEST_SUITE(TMiniKQLCombineFlowTest) {
Y_UNIT_TEST_LLVM(TestFullCombineWithOptOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|4|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithListOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return list;
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|4|4|8|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithStreamOut) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return pb.Iterator(list, MakeArrayRef(&state, 1));
    };

    const auto stream = MakeStream(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|4|4|8|8|"));
}

Y_UNIT_TEST_LLVM(TestFullCombineWithOptOutAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|1|1|2|2|2|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestFullCombineWithListAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return list;
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|0|0|1|1|1|1|2|2|2|2|2|2|4|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestFullCombineWithStreamAndYields) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        const auto item = pb.Member(state, "a");
        const auto itemType = item.GetStaticType();
        auto list = pb.NewEmptyList(itemType);
        list = pb.Append(list, item);
        list = pb.Append(list, item);
        return pb.Iterator(list, MakeArrayRef(&state, 1));
    };

    const auto stream = MakeStream<LLVM, true>(setup, Max<ui64>());
    const auto pgm = StreamToString(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Yield);
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);
    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|0|0|1|1|1|1|2|2|2|2|2|2|4|4|"));
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Finish);
}

Y_UNIT_TEST_LLVM(TestPartialFlush) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, 6UL);
    const auto combine = Combine<true>(pb, stream, finish);
    {
        const auto pgm = Reduce(pb, combine);
        const auto graph = setup.BuildGraph(pgm);
        const auto streamVal = graph->GetValue();
        NUdf::TUnboxedValue result;
        UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

        AssertUnboxedValueElementEqual(result, ui64(12UL));
    }
    {
        const auto pgm = StreamToString(pb, combine);
        const auto graph = setup.BuildGraph(pgm);
        const auto streamVal = graph->GetValue();
        NUdf::TUnboxedValue result;
        UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

        AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|2|2|4|4|"));
    }
}

Y_UNIT_TEST_LLVM(TestCombineInSingleProc) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    const auto stream = MakeStream(setup, 6UL);
    const auto pgm = Reduce(pb, Combine<true>(pb, stream, finish));
    const auto graph = setup.BuildGraph(pgm, EGraphPerProcess::Single);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, ui64(12UL));
}

Y_UNIT_TEST_LLVM(TestCombineSwithYield) {
    TSetup<LLVM> setup(GetNodeFactory());
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto finish = [&](TRuntimeNode /*key*/, TRuntimeNode state) {
        return pb.NewOptional(pb.Member(state, "a"));
    };

    auto stream = MakeStream(setup, Max<ui64>());
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item) { return Combine<true>(pb, item, finish); },
                       1,
                       pb.NewStreamType(NTest::ConvertToMinikqlType<ui64>(pb)));

    const auto pgm = StreamToString(pb, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    AssertUnboxedValueElementEqual(result, TStringBuf("|0|0|0|0|1|1|1|1|2|2|2|2|"));
}
} // Y_UNIT_TEST_SUITE(TMiniKQLCombineFlowTest)

Y_UNIT_TEST_SUITE(TMiniKQLAggregationTest) {

using NTest::EAggregation;
using NTest::ECombiner;

template <bool UseLLVM, typename TInput, typename TOutput>
void CheckAggregation(ECombiner combiner, EAggregation aggregation, const TVector<TInput>& rows, const TVector<TOutput>& expected) {
    TSetup<UseLLVM> setup;
    auto& builder = *setup.PgmBuilder;
    const auto list = NTest::ConvertValueToLiteralNode(builder, rows);
    const auto program = NTest::MakeCombineTestProgram(builder, list, combiner, aggregation);
    const auto graph = setup.BuildGraph(program);
    NUdf::AssertUnboxedValueElementEqualUnordered(graph->GetValue(), expected);
}

Y_UNIT_TEST_LLVM(MinMaxSumByKey) {
    using TRow = std::tuple<i8, double>;
    using TTotals = std::tuple<i8, double, double, double>;
    const TVector<TRow> rows = {{-1, -3.0}, {0, 0.0}, {-1, -2.0}, {1, 4.0}, {1, 2.0}};
    const TVector<TTotals> expected = {{-1, -5.0, -3.0, -2.0}, {0, 0.0, 0.0, 0.0}, {1, 6.0, 2.0, 4.0}};
    for (const auto combiner : {ECombiner::Stream, ECombiner::Flow, ECombiner::Wide, ECombiner::WideLast}) {
        CheckAggregation<LLVM>(combiner, EAggregation::MinMaxSumByKey, rows, expected);
    }
}

Y_UNIT_TEST_LLVM(TpchShipDateBoundary) {
    using TLineItem = std::tuple<ui64, TStringBuf, TStringBuf, double, double, double, double>;
    using TTotals = std::tuple<TStringBuf, TStringBuf, ui64, double, double, double, double, double>;
    constexpr auto Cutoff = NTest::TpchLastIncludedShipDate;
    // Ship date, return flag, status, price, tax, discount, quantity.
    const TVector<TLineItem> rows = {
        {Cutoff - 1, "N", "O", 1024.0, 0.0625, 0.0625, 4.0},
        {Cutoff, "N", "O", 2048.0, 0.0, 0.0, 2.0},
        {Cutoff + 1, "N", "O", 4096.0, 0.0, 0.0, 1.0},
        {Cutoff, "N", "F", 1500.0, 0.0, 0.0, 3.0},
        {Cutoff, "R", "F", 1200.0, 0.0, 0.0, 5.0},
    };
    // Return flag, status, count, price, average discount, quantity, discounted price, charge.
    const TVector<TTotals> expected = {
        {"N", "O", 2, 3072.0, 0.03125, 6.0, 3008.0, 3068.0},
        {"N", "F", 1, 1500.0, 0.0, 3.0, 1500.0, 1500.0},
        {"R", "F", 1, 1200.0, 0.0, 5.0, 1200.0, 1200.0},
    };
    for (const auto combiner : {ECombiner::Flow, ECombiner::Wide, ECombiner::WideLast}) {
        CheckAggregation<LLVM>(combiner, EAggregation::Tpch, rows, expected);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLAggregationTest)

} // namespace NKikimr::NMiniKQL
