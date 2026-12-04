#include "mkql_opt_literal.h"
#include "mkql_program_builder.h"
#include "mkql_node_printer.h"
#include "mkql_function_registry.h"
#include "mkql_node_serialization.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NMiniKQL {

TRuntimeNode MakeVoidCallable(TProgramBuilder& pgmBuilder) {
    TCallableBuilder callableBuilder(pgmBuilder.GetTypeEnvironment(), "Effect", pgmBuilder.NewVoid().GetStaticType());
    return TRuntimeNode(callableBuilder.Build(), /*isImmediate=*/false);
}

Y_UNIT_TEST_SUITE(TMiniKQLLPOTest) {
Y_UNIT_TEST(TestVoidListValues) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    for (bool voidWithEffects : {false, true}) {
        TTypeEnvironment env(alloc, voidWithEffects);
        TProgramBuilder builder(env, *functionRegistry, voidWithEffects);
        for (ui32 count : {0U, 1U, 3U}) {
            TRuntimeNode::TList items(count, builder.NewVoid());
            const auto node = builder.NewList(builder.NewVoid().GetStaticType(), items);
            const auto& list = static_cast<const TListLiteral&>(*node.GetNode());
            UNIT_ASSERT_VALUES_EQUAL(list.GetItemsCount(), voidWithEffects ? 0 : count);
            TTypeEnvironment restoredEnv(alloc, voidWithEffects);
            const auto restored = DeserializeRuntimeNode(SerializeRuntimeNode(node, env), restoredEnv);
            const auto& restoredList = static_cast<const TListLiteral&>(*restored.GetNode());
            UNIT_ASSERT_VALUES_EQUAL(restoredList.GetItemsCount(), list.GetItemsCount());
            if (count) {
                const auto asList = builder.AsList(items);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<const TListLiteral&>(*asList.GetNode()).GetItemsCount(), voidWithEffects ? 0 : count);
            }
        }
        const auto singleton = builder.AsList(builder.NewVoid());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<const TListLiteral&>(*singleton.GetNode()).GetItemsCount(), voidWithEffects ? 0 : 1);
        const auto empty = builder.NewEmptyList(builder.NewVoid().GetStaticType());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<const TListLiteral&>(*empty.GetNode()).GetItemsCount(), 0);
    }
}

Y_UNIT_TEST(TestVoidListFreezeAfterCloneAndSerialization) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    for (bool voidWithEffects : {false, true}) {
        TTypeEnvironment env(alloc, voidWithEffects);
        TProgramBuilder builder(env, *functionRegistry, voidWithEffects);
        auto node = builder.AsList(MakeVoidCallable(builder));
        auto* list = static_cast<TListLiteral*>(node.GetNode());
        auto* type = list->GetType();
        type->SetCookie(reinterpret_cast<ui64>(TListType::Create(type->GetItemType(), env)));
        auto* cloned = static_cast<TListLiteral*>(list->CloneOnCallableWrite(env));
        type->SetCookie(0);
        UNIT_ASSERT(cloned != list);
        UNIT_ASSERT_VALUES_EQUAL(cloned->GetItemsCount(), 1);

        TTypeEnvironment restoredEnv(alloc, voidWithEffects);
        auto restored = DeserializeRuntimeNode(SerializeRuntimeNode(TRuntimeNode(cloned, /*isImmediate=*/true), env), restoredEnv);
        auto* restoredList = static_cast<TListLiteral*>(restored.GetNode());
        auto* callable = static_cast<TCallable*>(restoredList->GetItems()[0].GetNode());
        callable->SetResult(TRuntimeNode(restoredEnv.GetVoidLazy(), /*isImmediate=*/true), restoredEnv);
        restoredList->Freeze(restoredEnv);
        UNIT_ASSERT_VALUES_EQUAL(restoredList->GetItemsCount(), voidWithEffects ? 0 : 1);
        if (!voidWithEffects) {
            UNIT_ASSERT(restoredList->GetItems()[0].IsImmediate());
            UNIT_ASSERT(restoredList->GetItems()[0].GetValue()->GetType()->IsVoid());
        }
    }
}

Y_UNIT_TEST(TestIfPredicateTrue) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.AsList(pgmBuilder.If(pgmBuilder.NewDataLiteral(true), MakeVoidCallable(pgmBuilder), pgmBuilder.NewVoid()));

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    const auto& list = static_cast<const TListLiteral&>(*pgm);
    UNIT_ASSERT_EQUAL(list.GetItemsCount(), 1);
    auto item = list.GetItems()[0];
    UNIT_ASSERT(!item.IsImmediate());
    UNIT_ASSERT_EQUAL(item.GetNode()->GetType()->GetKind(), TType::EKind::Callable);
    UNIT_ASSERT_EQUAL(static_cast<TCallableType&>(*item.GetNode()->GetType()).GetName(), "Effect");
}

Y_UNIT_TEST(TestIfPredicateSame) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.AsList(pgmBuilder.If(pgmBuilder.NewDataLiteral(true), MakeVoidCallable(pgmBuilder), MakeVoidCallable(pgmBuilder)));

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    const auto& list = static_cast<const TListLiteral&>(*pgm);
    UNIT_ASSERT_EQUAL(list.GetItemsCount(), 1);
    auto item = list.GetItems()[0];
    UNIT_ASSERT(!item.IsImmediate());
    UNIT_ASSERT_EQUAL(item.GetNode()->GetType()->GetKind(), TType::EKind::Callable);
    UNIT_ASSERT_EQUAL(static_cast<TCallableType&>(*item.GetNode()->GetType()).GetName(), "Effect");
}

Y_UNIT_TEST(TestIfPredicateFalse) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.AsList(pgmBuilder.If(pgmBuilder.NewDataLiteral(false), pgmBuilder.NewVoid(), MakeVoidCallable(pgmBuilder)));

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    const auto& list = static_cast<const TListLiteral&>(*pgm);
    UNIT_ASSERT_EQUAL(list.GetItemsCount(), 1);
    auto item = list.GetItems()[0];
    UNIT_ASSERT(!item.IsImmediate());
    UNIT_ASSERT_EQUAL(item.GetNode()->GetType()->GetKind(), TType::EKind::Callable);
    UNIT_ASSERT_EQUAL(static_cast<TCallableType&>(*item.GetNode()->GetType()).GetName(), "Effect");
}

Y_UNIT_TEST(TestSize) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.Size(pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataType&>(*pgm->GetType()).GetSchemeType(), NUdf::TDataType<ui32>::Id);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<ui32>(), 3);
}

Y_UNIT_TEST(TestLength) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto list = pgmBuilder.AsList(pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    auto pgmReturn = pgmBuilder.Length(list);
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataType&>(*pgm->GetType()).GetSchemeType(), NUdf::TDataType<ui64>::Id);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<ui64>(), 1);
}

Y_UNIT_TEST(TestAddMember) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto struct1 = pgmBuilder.NewEmptyStruct();
    struct1 = pgmBuilder.AddMember(struct1, "x", pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    auto pgm = LiteralPropagationOptimization(struct1, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Struct);
    UNIT_ASSERT_EQUAL(static_cast<TStructLiteral&>(*pgm).GetValuesCount(), 1);

    auto struct2 = pgmBuilder.NewEmptyStruct();
    struct2 = pgmBuilder.AddMember(struct2, "x", pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    struct2 = pgmBuilder.AddMember(struct2, "z", pgmBuilder.NewDataLiteral<ui32>(11));
    pgm = LiteralPropagationOptimization(struct2, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Struct);
    UNIT_ASSERT_EQUAL(static_cast<TStructLiteral&>(*pgm).GetValuesCount(), 2);

    auto struct3 = pgmBuilder.NewEmptyStruct();
    struct3 = pgmBuilder.AddMember(struct3, "x", pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    struct3 = pgmBuilder.AddMember(struct3, "z", pgmBuilder.NewDataLiteral<ui32>(11));
    struct3 = pgmBuilder.AddMember(struct3, "y", pgmBuilder.NewDataLiteral<ui64>(777));
    pgm = LiteralPropagationOptimization(struct3, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Struct);
    UNIT_ASSERT_EQUAL(static_cast<TStructLiteral&>(*pgm).GetValuesCount(), 3);
}

Y_UNIT_TEST(TestMember) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto struct1 = pgmBuilder.NewEmptyStruct();
    struct1 = pgmBuilder.AddMember(struct1, "x", pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("abc"));
    struct1 = pgmBuilder.AddMember(struct1, "z", MakeVoidCallable(pgmBuilder));
    struct1 = pgmBuilder.AddMember(struct1, "y", pgmBuilder.NewVoid());
    auto pgm = LiteralPropagationOptimization(pgmBuilder.Member(struct1, "y"), env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Void);
}

Y_UNIT_TEST(TestFilterPredicateTrue) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    TVector<TRuntimeNode> items;
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(1));
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(2));
    auto list = pgmBuilder.AsList(items);

    auto pgmReturn = pgmBuilder.Filter(list,
                                       [&](TRuntimeNode item) {
                                           Y_UNUSED(item);
                                           return pgmBuilder.NewDataLiteral(true);
                                       });

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    UNIT_ASSERT_EQUAL(static_cast<TListLiteral&>(*pgm).GetItemsCount(), 2);
}

Y_UNIT_TEST(TestFilterPredicateFalse) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    TVector<TRuntimeNode> items;
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(1));
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(2));
    auto list = pgmBuilder.AsList(items);

    auto pgmReturn = pgmBuilder.Filter(list,
                                       [&](TRuntimeNode item) {
                                           Y_UNUSED(item);
                                           return pgmBuilder.NewDataLiteral(false);
                                       });

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    UNIT_ASSERT_EQUAL(static_cast<TListLiteral&>(*pgm).GetItemsCount(), 0);
}

Y_UNIT_TEST(TestMapToVoid) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    for (bool voidWithEffects : {false, true}) {
        TTypeEnvironment env(alloc, voidWithEffects);
        TProgramBuilder builder(env, *functionRegistry, voidWithEffects);
        for (ui32 count : {2U, 1U, 0U}) {
            TRuntimeNode::TList items(count, builder.NewDataLiteral<ui32>(1));
            auto list = builder.NewList(builder.NewDataType(NUdf::TDataType<ui32>::Id), items);
            auto mapped = builder.Map(list, [&](TRuntimeNode) { return builder.NewVoid(); });
            auto optimized = LiteralPropagationOptimization(mapped, env, /*inPlace=*/true);
            if (voidWithEffects) {
                UNIT_ASSERT(optimized.HasValue());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<TListLiteral*>(optimized.GetValue())->GetItemsCount(), 0);
            } else {
                UNIT_ASSERT(optimized == mapped);
            }
        }
    }
}

Y_UNIT_TEST(TestFlatMapVoidValues) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    for (bool voidWithEffects : {false, true}) {
        TTypeEnvironment env(alloc, voidWithEffects);
        TProgramBuilder builder(env, *functionRegistry, voidWithEffects);
        for (ui32 count : {0U, 1U, 2U}) {
            TRuntimeNode::TList items(count, builder.NewVoid());
            auto list = builder.NewList(builder.NewVoid().GetStaticType(), items);
            auto input = builder.AsList(builder.NewDataLiteral<ui32>(1));
            auto mapped = builder.FlatMap(input, [&](TRuntimeNode) { return list; });
            auto optimized = LiteralPropagationOptimization(mapped, env, /*inPlace=*/true);
            if (voidWithEffects || count == 0) {
                UNIT_ASSERT(optimized.HasValue());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<TListLiteral*>(optimized.GetValue())->GetItemsCount(), 0);
            } else {
                UNIT_ASSERT(optimized == mapped);
            }
        }
        auto input = builder.AsList(builder.NewDataLiteral<ui32>(1));
        auto mapped = builder.FlatMap(input, [&](TRuntimeNode) { return builder.NewOptional(builder.NewVoid()); });
        UNIT_ASSERT(LiteralPropagationOptimization(mapped, env, /*inPlace=*/true) == mapped);
    }
}

Y_UNIT_TEST(TestExtendVoidValues) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    for (bool voidWithEffects : {false, true}) {
        TTypeEnvironment env(alloc, voidWithEffects);
        TProgramBuilder builder(env, *functionRegistry, voidWithEffects);
        for (ui32 count : {0U, 1U, 2U}) {
            TRuntimeNode::TList items(count, builder.NewVoid());
            auto list = builder.NewList(builder.NewVoid().GetStaticType(), items);
            auto extended = builder.Extend({builder.NewEmptyListOfVoid(), list, list});
            auto optimized = LiteralPropagationOptimization(extended, env, /*inPlace=*/true);
            if (voidWithEffects || count == 0) {
                UNIT_ASSERT(optimized.HasValue());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<TListLiteral*>(optimized.GetValue())->GetItemsCount(), 0);
            } else {
                UNIT_ASSERT(optimized == extended);
            }
        }
    }
}

Y_UNIT_TEST(TestFlatMapToLiteralListOfVoid) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    TVector<TRuntimeNode> items;
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(1));
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(2));
    auto list = pgmBuilder.AsList(items);

    auto pgmReturn = pgmBuilder.FlatMap(list,
                                        [&](TRuntimeNode item) {
                                            Y_UNUSED(item);
                                            return pgmBuilder.NewEmptyListOfVoid();
                                        });

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    UNIT_ASSERT_EQUAL(static_cast<TListLiteral&>(*pgm).GetItemsCount(), 0);
}

Y_UNIT_TEST(TestFlatMapToLiteralListOfVoid_Optional) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    TVector<TRuntimeNode> items;
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(1));
    items.push_back(pgmBuilder.NewDataLiteral<ui32>(2));
    auto list = pgmBuilder.AsList(items);

    auto pgmReturn = pgmBuilder.FlatMap(list,
                                        [&](TRuntimeNode item) {
                                            Y_UNUSED(item);
                                            return pgmBuilder.NewEmptyOptional(pgmBuilder.NewOptionalType(env.GetTypeOfVoidLazy()));
                                        });

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    UNIT_ASSERT_EQUAL(static_cast<TListLiteral&>(*pgm).GetItemsCount(), 0);
}

Y_UNIT_TEST(TestLiteralCoalesceExist) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.Coalesce(pgmBuilder.NewOptional(pgmBuilder.NewDataLiteral<ui32>(1)),
                                         pgmBuilder.NewDataLiteral<ui32>(2));
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<ui32>(), 1);
}

Y_UNIT_TEST(TestLiteralCoalesceNotExist) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.Coalesce(pgmBuilder.NewEmptyOptionalDataLiteral(NUdf::TDataType<ui32>::Id),
                                         pgmBuilder.NewDataLiteral<ui32>(2));
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<ui32>(), 2);
}

Y_UNIT_TEST(TestLiteralExists) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.Exists(pgmBuilder.NewOptional(pgmBuilder.NewDataLiteral<ui32>(1)));
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<bool>(), true);
}

Y_UNIT_TEST(TestNth) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    TVector<TRuntimeNode> elements(2);
    elements[0] = pgmBuilder.NewDataLiteral<NUdf::EDataSlot::String>("34");
    elements[1] = pgmBuilder.NewDataLiteral<ui32>(56);
    auto tuple = pgmBuilder.NewTuple(elements);
    auto pgmReturn = pgmBuilder.Nth(tuple, 1);
    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Data);
    UNIT_ASSERT_EQUAL(static_cast<TDataType&>(*pgm->GetType()).GetSchemeType(), NUdf::TDataType<ui32>::Id);
    UNIT_ASSERT_EQUAL(static_cast<TDataLiteral&>(*pgm).AsValue().Get<ui32>(), 56);
}

Y_UNIT_TEST(TestExtend) {
    auto functionRegistry = CreateFunctionRegistry(IBuiltinFunctionRegistry::TPtr());
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TProgramBuilder pgmBuilder(env, *functionRegistry);

    auto pgmReturn = pgmBuilder.Extend({pgmBuilder.NewEmptyListOfVoid(),
                                        pgmBuilder.NewEmptyListOfVoid(),
                                        pgmBuilder.NewEmptyListOfVoid()});

    auto pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    const auto& result1 = static_cast<const TListLiteral&>(*pgm);
    UNIT_ASSERT_EQUAL(result1.GetItemsCount(), 0);

    pgmReturn = pgmBuilder.Extend({pgmBuilder.NewEmptyListOfVoid(),
                                   pgmBuilder.Extend({
                                       pgmBuilder.NewEmptyListOfVoid(),
                                       pgmBuilder.NewEmptyListOfVoid(),
                                   }),
                                   pgmBuilder.NewEmptyListOfVoid()});

    pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::List);
    const auto& result2 = static_cast<const TListLiteral&>(*pgm);
    UNIT_ASSERT_EQUAL(result2.GetItemsCount(), 0);

    pgmReturn = pgmBuilder.Extend({pgmBuilder.NewEmptyListOfVoid(),
                                   pgmBuilder.AsList(MakeVoidCallable(pgmBuilder)),
                                   pgmBuilder.NewEmptyListOfVoid()});

    pgm = LiteralPropagationOptimization(pgmReturn, env, /*inPlace=*/true).GetNode();
    UNIT_ASSERT_EQUAL(pgm->GetType()->GetKind(), TType::EKind::Callable);
}
} // Y_UNIT_TEST_SUITE(TMiniKQLLPOTest)

} // namespace NKikimr::NMiniKQL
