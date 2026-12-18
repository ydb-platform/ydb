#include "mkql_computation_node_ut.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/udf_value_test_support/udf_value_comparator_utils.h>

namespace NKikimr::NMiniKQL {

namespace {

TCallableType* MakeComparatorCallableType(TProgramBuilder& pb) {
    const auto returnType = NTest::ConvertToMinikqlType<bool>(pb);
    const auto argType = NTest::ConvertToMinikqlType<i32>(pb);
    return TCallableTypeBuilder(pb.GetTypeEnvironment(), "", returnType)
        .Add(argType)
        .Build();
}

template <bool LLVM>
void TestSimpleClosure(bool WithCollect) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    constexpr i32 from = 0;
    constexpr i32 to = 3;
    constexpr i32 arg = 1;

    const auto upvalues = pb.ListFromRange(NTest::ConvertValueToLiteralNode(pb, from),
                                           NTest::ConvertValueToLiteralNode(pb, to),
                                           NTest::ConvertValueToLiteralNode(pb, i32(1)));
    const auto fnew = [&pb](const TRuntimeNode upvalue) {
        const auto closure = pb.Callable(MakeComparatorCallableType(pb),
                                         [&pb, upvalue](const TArrayRef<const TRuntimeNode>& args) {
                                             return pb.Equals(args[0], upvalue);
                                         });
        return pb.NewOptional(closure);
    };
    auto callables = pb.OrderedFlatMap(upvalues, fnew);
    if (WithCollect) {
        callables = pb.Collect(callables);
    }
    const auto pgmReturn = pb.OrderedFlatMap(callables, [&pb](const TRuntimeNode callable) {
        return pb.NewOptional(pb.Apply(callable, {NTest::ConvertValueToLiteralNode(pb, arg)}));
    });

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), TVector<bool>{false, true, false});
}

template <bool LLVM>
void TestNestedClosure(bool WithCollect) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    constexpr i32 infFrom = 0;
    constexpr i32 supFrom = 2;
    constexpr i32 infTo = 3;
    constexpr i32 supTo = 5;
    constexpr i32 arg = 2;

    const auto infValues = pb.ListFromRange(NTest::ConvertValueToLiteralNode(pb, infFrom),
                                            NTest::ConvertValueToLiteralNode(pb, infTo),
                                            NTest::ConvertValueToLiteralNode(pb, i32(1)));
    const auto supValues = pb.ListFromRange(NTest::ConvertValueToLiteralNode(pb, supFrom),
                                            NTest::ConvertValueToLiteralNode(pb, supTo),
                                            NTest::ConvertValueToLiteralNode(pb, i32(1)));
    const auto boundaries = pb.Zip({infValues, supValues});

    const auto ltnew = [&pb](const TRuntimeNode sup) {
        return pb.Callable(MakeComparatorCallableType(pb),
                           [&pb, sup](const TArrayRef<const TRuntimeNode>& args) {
                               return pb.Less(args[0], sup);
                           });
    };
    const auto innew = [&pb, &ltnew](const TRuntimeNode boundaries) {
        const auto closure = pb.Callable(MakeComparatorCallableType(pb),
                                         [&pb, &ltnew, &boundaries](const TArrayRef<const TRuntimeNode>& args) {
                                             return pb.And({pb.Greater(args[0], pb.Nth(boundaries, 0)),
                                                            pb.Apply(ltnew(pb.Nth(boundaries, 1)), {args[0]})});
                                         });
        return pb.NewOptional(closure);
    };

    auto callables = pb.OrderedFlatMap(boundaries, innew);
    if (WithCollect) {
        callables = pb.Collect(callables);
    }
    const auto pgmReturn = pb.OrderedFlatMap(callables, [&pb](const TRuntimeNode callable) {
        return pb.NewOptional(pb.Apply(callable, {NTest::ConvertValueToLiteralNode(pb, arg)}));
    });

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), TVector<bool>{false, true, false});
}

template <bool LLVM>
void TestChildClosure(bool WithCollect) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    constexpr i32 infFrom = 0;
    constexpr i32 supFrom = 2;
    constexpr i32 infTo = 3;
    constexpr i32 supTo = 5;
    constexpr i32 arg = 2;

    const auto infValues = pb.ListFromRange(NTest::ConvertValueToLiteralNode(pb, infFrom),
                                            NTest::ConvertValueToLiteralNode(pb, infTo),
                                            NTest::ConvertValueToLiteralNode(pb, i32(1)));
    const auto supValues = pb.ListFromRange(NTest::ConvertValueToLiteralNode(pb, supFrom),
                                            NTest::ConvertValueToLiteralNode(pb, supTo),
                                            NTest::ConvertValueToLiteralNode(pb, i32(1)));
    const auto boundaries = pb.Zip({infValues, supValues});

    const auto ltnew = [&pb](const TRuntimeNode sup) {
        return pb.Callable(MakeComparatorCallableType(pb),
                           [&pb, sup](const TArrayRef<const TRuntimeNode>& args) {
                               return pb.Less(args[0], sup);
                           });
    };
    const auto gtnew = [&pb](const TRuntimeNode inf) {
        return pb.Callable(MakeComparatorCallableType(pb),
                           [&pb, inf](const TArrayRef<const TRuntimeNode>& args) {
                               return pb.Greater(args[0], inf);
                           });
    };
    const auto innew = [&pb, &ltnew, &gtnew](const TRuntimeNode boundaries) {
        const auto closure = pb.Callable(MakeComparatorCallableType(pb),
                                         [&pb, &ltnew, &gtnew, &boundaries](const TArrayRef<const TRuntimeNode>& args) {
                                             return pb.And({pb.Apply(gtnew(pb.Nth(boundaries, 0)), {args[0]}),
                                                            pb.Apply(ltnew(pb.Nth(boundaries, 1)), {args[0]})});
                                         });
        return pb.NewOptional(closure);
    };

    auto callables = pb.OrderedFlatMap(boundaries, innew);
    if (WithCollect) {
        callables = pb.Collect(callables);
    }
    const auto pgmReturn = pb.OrderedFlatMap(callables, [&pb](const TRuntimeNode callable) {
        return pb.NewOptional(pb.Apply(callable, {NTest::ConvertValueToLiteralNode(pb, arg)}));
    });

    const auto graph = setup.BuildGraph(pgmReturn);
    // infFrom=0..infTo=3, supFrom=2..supTo=5, arg=2: (0<2&&2<2)=F, (1<2&&2<3)=T, (2<2&&2<4)=F
    AssertUnboxedValueElementEqual(graph->GetValue(), TVector<bool>{false, true, false});
}

template <bool LLVM>
void TestRecursiveCallablePreservesArgs(i64 n, i64 expected) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto unwrap = [&pb](TRuntimeNode x) {
        return pb.Unwrap(x, NTest::ConvertValueToLiteralNode(pb, TStringBuf("")), "", 0, 0);
    };

    const auto erasedType = pb.AsErased(pb.NewNull()).GetStaticType();
    const auto int64Type = NTest::ConvertValueToLiteralNode(pb, i64(0)).GetStaticType();

    const auto callableType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", int64Type)
                                  .Add(erasedType)
                                  .Add(int64Type)
                                  .Build();

    const auto one = NTest::ConvertValueToLiteralNode(pb, i64(1));
    const auto two = NTest::ConvertValueToLiteralNode(pb, i64(2));

    const auto fibImpl = pb.Callable(callableType, [&](const TArrayRef<const TRuntimeNode>& args) {
        const auto self = args[0];
        const auto n = args[1];
        const auto impl = unwrap(pb.PeekErased(self, callableType));
        const auto rec1 = pb.Apply(impl, {self, pb.Sub(n, one)});
        const auto rec2 = pb.Apply(impl, {self, pb.Sub(n, two)});
        return pb.If(pb.LessOrEqual(n, one), one, pb.Add(rec1, rec2));
    });

    const auto self = pb.AsErased(fibImpl);
    const auto implTop = unwrap(pb.PeekErased(self, callableType));
    const auto pgmReturn = pb.Apply(implTop, {self, NTest::ConvertValueToLiteralNode(pb, n)});

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), expected);
}

template <bool LLVM>
void TestThunkCapturesFactoryArg() {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;

    const auto unwrap = [&pb](TRuntimeNode x) {
        return pb.Unwrap(x, NTest::ConvertValueToLiteralNode(pb, TStringBuf("")), "", 0, 0);
    };

    const auto erasedType = pb.AsErased(pb.NewNull()).GetStaticType();
    const auto optInt32Type = pb.NewOptionalType(NTest::ConvertValueToLiteralNode(pb, i32(0)).GetStaticType());

    const auto thunkType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", optInt32Type).Build();
    const auto factoryType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", erasedType)
                                 .Add(optInt32Type)
                                 .Build();

    const auto factory = pb.Callable(factoryType, [&](const TArrayRef<const TRuntimeNode>& args) {
        const auto n = args[0];
        const auto thunk = pb.Callable(thunkType, [&](const TArrayRef<const TRuntimeNode>&) {
            return n;
        });
        return pb.AsErased(thunk);
    });

    const auto erasedThunk = pb.Apply(factory, {pb.NewEmptyOptional(optInt32Type)});
    const auto thunk = unwrap(pb.PeekErased(erasedThunk, thunkType));
    const auto thunkResult = pb.Apply(thunk, {});

    const auto pgmReturn = pb.Exists(thunkResult);

    const auto graph = setup.BuildGraph(pgmReturn);
    AssertUnboxedValueElementEqual(graph->GetValue(), false);
}

}; // namespace

Y_UNIT_TEST_SUITE(TMiniKQLCallableThunkCaptureTest) {
Y_UNIT_TEST_LLVM(ThunkCapturesFactoryArg) {
    TestThunkCapturesFactoryArg<LLVM>();
}
} // Y_UNIT_TEST_SUITE(TMiniKQLCallableThunkCaptureTest)

Y_UNIT_TEST_SUITE(TMiniKQLCallableRecursionArgTest) {
Y_UNIT_TEST_LLVM(RecursiveCallablePreservesTupleElements) {
    for (const ui64 depth : {0ULL, 1ULL, 2ULL, 8ULL}) {
        TSetup<LLVM> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;
        const auto zero = NTest::ConvertValueToLiteralNode(pb, ui64(0));
        const auto one = NTest::ConvertValueToLiteralNode(pb, ui64(1));
        const auto base = NTest::ConvertValueToLiteralNode(pb, std::tuple<ui64, ui64>{0, 0});
        const auto erasedType = pb.AsErased(pb.NewNull()).GetStaticType();
        const auto callableType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", base.GetStaticType())
                                      .Add(erasedType)
                                      .Add(zero.GetStaticType())
                                      .Build();
        const auto unwrap = [&pb](TRuntimeNode value) {
            return pb.Unwrap(value, NTest::ConvertValueToLiteralNode(pb, TStringBuf("")), "", 0, 0);
        };
        const auto callable = pb.Callable(callableType, [&](const TArrayRef<const TRuntimeNode>& args) {
            const auto self = unwrap(pb.PeekErased(args[0], callableType));
            const auto nested = pb.Apply(self, {args[0], pb.Sub(args[1], one)});
            return pb.If(pb.Equals(args[1], zero), base,
                         pb.NewTuple({args[1], pb.Nth(nested, 0)}));
        });
        const TVector<ui64> depths = {0, depth, depth, 0, depth};
        const auto calls = pb.Map(NTest::ConvertValueToLiteralNode(pb, depths), [&](TRuntimeNode value) {
            return pb.Apply(callable, {pb.AsErased(callable), value});
        });
        const auto graph = setup.BuildGraph(calls);
        TVector<std::tuple<ui64, ui64>> expected;
        for (const auto value : depths) {
            expected.emplace_back(value, value ? value - 1 : 0);
        }
        AssertUnboxedValueElementEqual(graph->GetValue(),
                                       expected);
    }
}

Y_UNIT_TEST_LLVM(ReentrantClosuresPreserveTupleElements) {
    TSetup<LLVM> setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    const auto zero = NTest::ConvertValueToLiteralNode(pb, ui64(0));
    const auto one = NTest::ConvertValueToLiteralNode(pb, ui64(1));
    const auto base = NTest::ConvertValueToLiteralNode(pb, std::tuple<ui64, ui64>{0, 0});
    const auto erasedType = pb.AsErased(pb.NewNull()).GetStaticType();
    const auto thunkType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", base.GetStaticType()).Build();
    const auto factoryType = TCallableTypeBuilder(pb.GetTypeEnvironment(), "", erasedType)
                                 .Add(erasedType)
                                 .Add(zero.GetStaticType())
                                 .Build();
    const auto unwrap = [&pb](TRuntimeNode value) {
        return pb.Unwrap(value, NTest::ConvertValueToLiteralNode(pb, TStringBuf("")), "", 0, 0);
    };
    const auto factory = pb.Callable(factoryType, [&](const TArrayRef<const TRuntimeNode>& args) {
        const auto self = args[0];
        const auto depth = args[1];
        // Each recursive step creates a distinct closure sharing the same body.
        const auto thunk = pb.Callable(thunkType, [&](const TArrayRef<const TRuntimeNode>&) {
            const auto create = unwrap(pb.PeekErased(self, factoryType));
            const auto next = pb.Apply(create, {self, pb.Sub(depth, one)});
            const auto nested = pb.Apply(unwrap(pb.PeekErased(next, thunkType)), {});
            return pb.If(pb.Equals(depth, zero), base, pb.NewTuple({depth, pb.Nth(nested, 0)}));
        });
        return pb.AsErased(thunk);
    });
    const TVector<ui64> depths = {0, 1, 2, 8, 2, 0, 8};
    const auto calls = pb.Map(NTest::ConvertValueToLiteralNode(pb, depths), [&](TRuntimeNode depth) {
        const auto thunk = pb.Apply(factory, {pb.AsErased(factory), depth});
        return pb.Apply(unwrap(pb.PeekErased(thunk, thunkType)), {});
    });
    const auto graph = setup.BuildGraph(calls);
    AssertUnboxedValueElementEqual(graph->GetValue(),
                                   TVector<std::tuple<ui64, ui64>>{{0, 0}, {1, 0}, {2, 1}, {8, 7}, {2, 1}, {0, 0}, {8, 7}});
}

Y_UNIT_TEST_LLVM(RecursiveCallablePreservesArgsShallow) {
    TestRecursiveCallablePreservesArgs<LLVM>(5, 8);
}

Y_UNIT_TEST_LLVM(RecursiveCallablePreservesArgsDeep) {
    TestRecursiveCallablePreservesArgs<LLVM>(10, 89);
}
} // Y_UNIT_TEST_SUITE(TMiniKQLCallableRecursionArgTest)

Y_UNIT_TEST_SUITE(TMiniKQLCallableTest) {
Y_UNIT_TEST_LLVM(SimpleClosureWithoutCollect) {
    TestSimpleClosure<LLVM>(false);
}

Y_UNIT_TEST_LLVM(SimpleClosureWithCollect) {
    TestSimpleClosure<LLVM>(true);
}

Y_UNIT_TEST_LLVM(NestedClosureWithoutCollect) {
    TestNestedClosure<LLVM>(false);
}

Y_UNIT_TEST_LLVM(NestedClosureWithCollect) {
    TestNestedClosure<LLVM>(true);
}

Y_UNIT_TEST_LLVM(ChildClosureWithoutCollect) {
    TestChildClosure<LLVM>(false);
}

Y_UNIT_TEST_LLVM(ChildClosureWithCollect) {
    TestChildClosure<LLVM>(true);
}
} // Y_UNIT_TEST_SUITE(TMiniKQLCallableTest)

} // namespace NKikimr::NMiniKQL
