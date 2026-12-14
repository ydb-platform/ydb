#include "mkql_computation_node_ut.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/defs.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/udf_value_test_support/udf_value_comparator_utils.h>

namespace NKikimr::NMiniKQL {

namespace {

class TFetchAfterFinishWrapper: public TMutableComputationNode<TFetchAfterFinishWrapper> {
    using TBase = TMutableComputationNode<TFetchAfterFinishWrapper>;

public:
    class TValue: public TComputationValue<TValue> {
    public:
        TValue(TMemoryUsageInfo* memInfo, NUdf::TUnboxedValue source)
            : TComputationValue<TValue>(memInfo)
            , Source_(std::move(source))
        {
        }

    private:
        NUdf::EFetchStatus Fetch(NUdf::TUnboxedValue& result) override {
            const auto status = Source_.Fetch(result);
            if (status == NUdf::EFetchStatus::Finish) {
                NUdf::TUnboxedValue extra;
                MKQL_ENSURE(Source_.Fetch(extra) == NUdf::EFetchStatus::Finish, "Expected Finish on repeated call after Finish");
            }
            return status;
        }
        NUdf::TUnboxedValue Source_;
    };

    TFetchAfterFinishWrapper(TComputationMutables& mutables, IComputationNode* source)
        : TBase(mutables)
        , Source_(source)
    {
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        return ctx.HolderFactory.Create<TValue>(Source_->GetValue(ctx));
    }

private:
    void RegisterDependencies() const final {
        DependsOn(Source_);
    }
    IComputationNode* Source_;
};

TComputationNodeFactory GetFetchAfterFinishFactory() {
    return [](TCallable& callable, const TComputationNodeFactoryContext& ctx) -> IComputationNode* {
        if (callable.GetType()->GetName() == "FetchAfterFinish") {
            MKQL_ENSURE(callable.GetInputsCount() == 1U, "Expected 1 arg");
            return new TFetchAfterFinishWrapper(ctx.Mutables, LocateNode(ctx.NodeLocator, callable, 0));
        }
        return nullptr;
    };
}

TRuntimeNode WrapWithFetchAfterFinish(TProgramBuilder& pb, TRuntimeNode stream) {
    TCallableBuilder b(pb.GetTypeEnvironment(), "FetchAfterFinish", stream.GetStaticType());
    b.Add(stream);
    return TRuntimeNode(b.Build(), /*isImmediate=*/false);
}

template <bool UseLLVM>
TRuntimeNode MakeStream(TSetup<UseLLVM>& setup, ui64 count = 9U) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    TCallableBuilder callableBuilder(*setup.Env, "TestStream",
                                     pb.NewStreamType(
                                         pb.NewDataType(NUdf::EDataSlot::Uint64)));

    callableBuilder.Add(pb.NewDataLiteral(count));

    return TRuntimeNode(callableBuilder.Build(), /*isImmediate=*/false);
}

template <bool UseLLVM>
TRuntimeNode MakeFlow(TSetup<UseLLVM>& setup, ui64 count = 9U) {
    TProgramBuilder& pb = *setup.PgmBuilder;
    return pb.ToFlow(MakeStream<UseLLVM>(setup, count), {});
}

template <bool UseLLVM>
TRuntimeNode GroupWithBomb(TSetup<UseLLVM>& setup, TRuntimeNode stream) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto keyExtractor = [&](TRuntimeNode item) { return item; };
    const auto groupSwitch = [&](TRuntimeNode, TRuntimeNode) { return pb.NewDataLiteral<bool>(false); };

    return pb.Chopper(stream, keyExtractor, groupSwitch, [&](TRuntimeNode, TRuntimeNode group) {
        const auto bomb = pb.NewDataLiteral<NUdf::EDataSlot::String>("BOMB");
        return pb.Ensure(pb.Map(group, [&](TRuntimeNode) { return bomb; }), pb.NewDataLiteral<bool>(false), bomb, "", 0, 0);
    });
}

template <bool UseLLVM>
TRuntimeNode Group(TSetup<UseLLVM>& setup, TRuntimeNode stream, const std::function<TRuntimeNode(TRuntimeNode, TRuntimeNode)>& groupSwitch) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto keyExtractor = [&](TRuntimeNode item) { return item; };

    return pb.Chopper(stream, keyExtractor, groupSwitch, [&](TRuntimeNode key, TRuntimeNode grpItem) {
        return pb.Condense(grpItem, pb.NewDataLiteral<NUdf::EDataSlot::String>("*"),
                           [&](TRuntimeNode, TRuntimeNode) { return pb.NewDataLiteral<bool>(false); },
                           [&](TRuntimeNode item, TRuntimeNode state) {
                auto res = pb.Concat(pb.ToString(key), pb.ToString(item));
                res = pb.Concat(state, res);
                return pb.Concat(res, pb.NewDataLiteral<NUdf::EDataSlot::String>("*")); });
    });
}

template <bool UseLLVM>
TRuntimeNode GroupGetKeysFirst(TSetup<UseLLVM>& setup, TRuntimeNode stream, const std::function<TRuntimeNode(TRuntimeNode, TRuntimeNode)>& groupSwitch) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto keyExtractor = [&](TRuntimeNode item) { return item; };

    const bool isFlow = stream.GetStaticType()->IsFlow();

    return pb.Chopper(stream, keyExtractor, groupSwitch, [&](TRuntimeNode key, TRuntimeNode grpItem) {
        auto list = pb.ToList(pb.AggrConcat(
            pb.NewOptional(pb.Concat(pb.ToString(key), pb.NewDataLiteral<NUdf::EDataSlot::String>(":"))),
            pb.ToOptional(pb.Collect(pb.Condense1(grpItem,
                                                  [&](TRuntimeNode item) { return pb.ToString(item); },
                                                  [&](TRuntimeNode, TRuntimeNode) { return pb.NewDataLiteral<bool>(false); },
                                                  [&](TRuntimeNode item, TRuntimeNode state) { return pb.Concat(state, pb.ToString(item)); })))));
        return isFlow ? pb.ToFlow(list, {}) : pb.Iterator(list, {});
    });
}

template <bool UseLLVM>
TRuntimeNode GroupKeys(TSetup<UseLLVM>& setup, TRuntimeNode stream, const std::function<TRuntimeNode(TRuntimeNode, TRuntimeNode)>& groupSwitch) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto keyExtractor = [&](TRuntimeNode item) { return item; };

    return pb.Chopper(stream, keyExtractor, groupSwitch,
                      [&](TRuntimeNode key, TRuntimeNode group) {
                          return pb.Map(pb.Take(group, pb.NewDataLiteral<ui64>(1ULL)), [&](TRuntimeNode) { return pb.ToString(key); });
                      });
}

template <bool UseLLVM>
TRuntimeNode StreamToString(TSetup<UseLLVM>& setup, TRuntimeNode stream) {
    TProgramBuilder& pb = *setup.PgmBuilder;

    stream = pb.Condense(stream, pb.NewDataLiteral<NUdf::EDataSlot::String>("|"),
                         [&](TRuntimeNode, TRuntimeNode) { return pb.NewDataLiteral(false); },
                         [&](TRuntimeNode item, TRuntimeNode state) { return pb.Concat(pb.Concat(state, item), pb.NewDataLiteral<NUdf::EDataSlot::String>("|")); });
    if (stream.GetStaticType()->IsFlow()) {
        stream = pb.FromFlow(stream);
    }
    return stream;
}

} // namespace

Y_UNIT_TEST_SUITE(TMiniKQLChopperStreamTest) {

Y_UNIT_TEST_LLVM(TestSubStreamFetchAfterFinish) {
    TSetup<LLVM> setup(GetTestFactory(GetFetchAfterFinishFactory()));
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto list = pb.NewList(pb.NewDataType(NUdf::EDataSlot::Uint64), {
                                                                        pb.NewDataLiteral<ui64>(1),
                                                                        pb.NewDataLiteral<ui64>(1),
                                                                        pb.NewDataLiteral<ui64>(2),
                                                                        pb.NewDataLiteral<ui64>(2),
                                                                    });
    auto stream = pb.Iterator(list, {});

    stream = pb.Collect(pb.Chopper(stream,
                                   [&](TRuntimeNode item) { return item; },
                                   [&](TRuntimeNode key, TRuntimeNode item) { return pb.NotEquals(item, key); },
                                   [&](TRuntimeNode, TRuntimeNode group) { return WrapWithFetchAfterFinish(pb, group); }));

    const auto graph = setup.BuildGraph(stream);
    AssertUnboxedValueElementEqual(graph->GetValue(), TVector{1U, 1U, 2U, 2U});
}

Y_UNIT_TEST_LLVM(TestEmpty) {
    TSetup<LLVM> setup;

    const auto stream = GroupWithBomb(setup, MakeStream(setup, 0U));
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|");
}

Y_UNIT_TEST_LLVM(TestGrouping) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*|*00*01*|*00*|*00*|*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingGetKeysFirst) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    stream = GroupGetKeysFirst(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0:0|0:01|0:0|0:0|0:0123|");
}

Y_UNIT_TEST_LLVM(TestGroupingKeyNotEquals) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        return pb.NotEquals(item, key);
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*00*|*11*|*00*00*00*|*11*|*22*|*33*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithEmptyInput) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup, 0);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|");
}

Y_UNIT_TEST_LLVM(TestSingleGroup) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        Y_UNUSED(item);
        return pb.NewDataLiteral<bool>(false);
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*00*01*00*00*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithYield) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item1) {
                           return Group(setup, item1, [&](TRuntimeNode key, TRuntimeNode item2) {
                               Y_UNUSED(key);
                               return pb.Equals(item2, pb.NewDataLiteral<ui64>(0));
                           });
                       },
                       1,
                       pb.NewStreamType(pb.NewDataType(NUdf::EDataSlot::String)));

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*|*00*01*|*00*|*00*|*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithCutSubStreams) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);

    stream = GroupKeys(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0|0|0|0|0|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithYieldAndCutSubStreams) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeStream(setup);
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item1) {
                           return GroupKeys(setup, item1, [&](TRuntimeNode key, TRuntimeNode item2) {
                               Y_UNUSED(key);
                               return pb.Equals(item2, pb.NewDataLiteral<ui64>(0));
                           });
                       },
                       1,
                       pb.NewStreamType(pb.NewDataType(NUdf::EDataSlot::String)));

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0|0|0|0|0|");
}
} // Y_UNIT_TEST_SUITE(TMiniKQLChopperStreamTest)

Y_UNIT_TEST_SUITE(TMiniKQLChopperFlowTest) {
Y_UNIT_TEST_LLVM(TestMatchRecognizeStateInvalidation) {
    using TRow = NTest::TStructType<NTest::TStructMember<"key", ui32>>;
    for (const bool streaming : {false, true}) {
        for (const bool empty : {false, true}) {
            TSetup<LLVM> setup;
            auto& pb = *setup.PgmBuilder;
            const TVector<TRow> rows = empty ? TVector<TRow>{} : TVector<TRow>{{{{1U}}}, {{{2U}}}};
            const auto flow = pb.ToFlow(NTest::ConvertValueToLiteralNode(pb, rows), {});
            const auto handler = [&](TRuntimeNode, TRuntimeNode group) {
                return pb.MatchRecognizeCore(group,
                                             [&](TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, std::tuple<>{}); },
                                             {}, {"key"sv},
                                             {[&](TRuntimeNode, TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, ui32(56)); }},
                                             {{NYql::NMatchRecognize::TRowPatternFactor{.Primary = "A", .QuantityMin = 1, .QuantityMax = 1,
                                                                                        .Greedy = false,
                                                                                        .Output = false,
                                                                                        .Unused = false}}},
                                             {"A"sv},
                                             {[&](TRuntimeNode, TRuntimeNode, TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, /*simpleNode=*/true); }},
                                             streaming,
                                             {.To = NYql::NMatchRecognize::EAfterMatchSkipTo::NextRow, .Var = ""},
                                             NYql::NMatchRecognize::ERowsPerMatch::OneRow);
            };
            const auto result = pb.Chopper(flow,
                                           [&](TRuntimeNode item) { return pb.Member(item, "key"); },
                                           [&](TRuntimeNode key, TRuntimeNode item) { return pb.AggrNotEquals(key, pb.Member(item, "key")); },
                                           handler);
            const auto graph = setup.BuildGraph(pb.Collect(result));
            const TVector<TRow> expected = empty ? TVector<TRow>{} : TVector<TRow>{{{{56U}}}, {{{56U}}}};
            AssertUnboxedValueElementEqual(graph->GetValue(), expected);
        }
    }
}

Y_UNIT_TEST_LLVM(TestListHandlerAfterInputYield) {
    for (const bool empty : {false, true}) {
        TSetup<LLVM> setup;
        auto& pb = *setup.PgmBuilder;
        const auto row = NTest::ConvertValueToLiteralNode(pb, ui64(0));
        TCallableBuilder source(*setup.Env, "TestYieldStream", pb.NewStreamType(NTest::ConvertToMinikqlType<std::tuple<ui64, TString>>(pb)));
        const auto input = pb.Skip(TRuntimeNode(source.Build(), /*isImmediate=*/false), NTest::ConvertValueToLiteralNode(pb, ui64(3)));
        const auto filtered = pb.Filter(input, [&](TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, !empty); });
        const auto result = pb.Chopper(pb.ToFlow(filtered, {}),
                                       [&](TRuntimeNode) { return row; },
                                       [&](TRuntimeNode, TRuntimeNode) { return NTest::ConvertValueToLiteralNode(pb, /*simpleNode=*/false); },
                                       [&](TRuntimeNode, TRuntimeNode) { return pb.ToFlow(NTest::ConvertValueToLiteralNode(pb, TVector<ui64>{42}), {}); });
        const auto graph = setup.BuildGraph(pb.FromFlow(result));
        const auto stream = graph->GetValue();
        NUdf::TUnboxedValue value;
        UNIT_ASSERT_VALUES_EQUAL(stream.Fetch(value), NUdf::EFetchStatus::Yield);
        UNIT_ASSERT(!value.HasValue());
        AssertUnboxedValueElementEqual(stream, NUdf::TUnboxedValueComparatorStreamView<ui64>{empty ? TVector<ui64>{} : TVector<ui64>{42}});
    }
}

Y_UNIT_TEST_LLVM(TestEmpty) {
    TSetup<LLVM> setup;

    const auto stream = GroupWithBomb(setup, MakeFlow(setup, 0U));
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|");
}

Y_UNIT_TEST_LLVM(TestGrouping) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*|*00*01*|*00*|*00*|*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingGetKeysFirst) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    stream = GroupGetKeysFirst(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0:0|0:01|0:0|0:0|0:0123|");
}

Y_UNIT_TEST_LLVM(TestGroupingKeyNotEquals) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        return pb.NotEquals(item, key);
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*00*|*11*|*00*00*00*|*11*|*22*|*33*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithEmptyInput) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup, 0);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|");
}

Y_UNIT_TEST_LLVM(TestSingleGroup) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    stream = Group(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        Y_UNUSED(item);
        return pb.NewDataLiteral<bool>(false);
    });
    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*00*01*00*00*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithYield) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item1) {
                           return Group(setup, item1, [&](TRuntimeNode key, TRuntimeNode item2) {
                               Y_UNUSED(key);
                               return pb.Equals(item2, pb.NewDataLiteral<ui64>(0));
                           });
                       },
                       1,
                       pb.NewFlowType(pb.NewDataType(NUdf::EDataSlot::String)));

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|*00*|*00*01*|*00*|*00*|*00*01*02*03*|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithCutSubStreams) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);

    stream = GroupKeys(setup, stream, [&](TRuntimeNode key, TRuntimeNode item) {
        Y_UNUSED(key);
        return pb.Equals(item, pb.NewDataLiteral<ui64>(0));
    });

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0|0|0|0|0|");
}

Y_UNIT_TEST_LLVM(TestGroupingWithYieldAndCutSubStreams) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    auto stream = MakeFlow(setup);
    TSwitchInput switchInput;
    switchInput.Indicies.push_back(0);
    switchInput.InputType = stream.GetStaticType();

    stream = pb.Switch(stream,
                       MakeArrayRef(&switchInput, 1),
                       [&](ui32 /*index*/, TRuntimeNode item1) {
                           return GroupKeys(setup, item1, [&](TRuntimeNode key, TRuntimeNode item2) {
                               Y_UNUSED(key);
                               return pb.Equals(item2, pb.NewDataLiteral<ui64>(0));
                           });
                       },
                       1,
                       pb.NewFlowType(pb.NewDataType(NUdf::EDataSlot::String)));

    const auto pgm = StreamToString(setup, stream);
    const auto graph = setup.BuildGraph(pgm);
    const auto streamVal = graph->GetValue();
    NUdf::TUnboxedValue result;
    UNIT_ASSERT_EQUAL(streamVal.Fetch(result), NUdf::EFetchStatus::Ok);

    UNIT_ASSERT_VALUES_EQUAL(TStringBuf(result.AsStringRef()), "|0|0|0|0|0|");
}
} // Y_UNIT_TEST_SUITE(TMiniKQLChopperFlowTest)

} // namespace NKikimr::NMiniKQL
