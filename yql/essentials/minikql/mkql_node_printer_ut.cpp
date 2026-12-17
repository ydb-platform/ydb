#include "mkql_node_printer.h"
#include "mkql_node_builder.h"
#include "mkql_node_serialization.h"
#include "pack_num.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NMiniKQL {

namespace {
// The stream begins with the system Begin command followed by the name count.
TString StartNodeStream() {
    return TString("\x1f\x00", 2);
}

void AppendArity(TString& stream, char nodeCode, ui32 count) {
    stream.push_back(nodeCode);
    char packed[MAX_PACKED32_SIZE];
    const auto size = Pack32(count, packed);
    stream.append(packed, size);
}

TNode* BuildGraph(const TTypeEnvironment& env) {
    TStructLiteralBuilder structBuilder(env);
    TDataType* dtype1 = TDataType::Create(NUdf::TDataType<ui32>::Id, env);
    TDataType* dtype2 = TDataType::Create(NUdf::TDataType<char*>::Id, env);
    TVector<TType*> callableTypes;
    callableTypes.push_back(env.GetVoidLazy()->GetGenericType());
    TCallableType* ctype1 = TCallableType::Create("ret data", dtype1, callableTypes.size(), callableTypes.data(), /*payload=*/nullptr, env);
    TListType* ltype1 = TListType::Create(dtype1, env);
    TOptionalType* otype1 = TOptionalType::Create(dtype1, env);
    structBuilder.Add("01", TRuntimeNode(env.GetTypeOfTypeLazy(), /*isImmediate=*/true));
    structBuilder.Add("02", TRuntimeNode(env.GetTypeOfVoidLazy(), /*isImmediate=*/true));
    structBuilder.Add("03", TRuntimeNode(dtype1, /*isImmediate=*/true));
    structBuilder.Add("04", TRuntimeNode(TDataType::Create(NUdf::TDataType<ui32>::Id, env), /*isImmediate=*/true));
    structBuilder.Add("12", TRuntimeNode(env.GetEmptyStructLazy()->GetType(), /*isImmediate=*/true));
    TVector<std::pair<TString, TType*>> smallMembers;
    smallMembers.push_back(std::make_pair("Embedded member", env.GetVoidLazy()->GetGenericType()));
    structBuilder.Add("13", TRuntimeNode(TStructType::Create(smallMembers.data(), smallMembers.size(), env), /*isImmediate=*/true));
    structBuilder.Add("14", TRuntimeNode(TListType::Create(dtype1, env), /*isImmediate=*/true));
    structBuilder.Add("15", TRuntimeNode(TOptionalType::Create(dtype2, env), /*isImmediate=*/true));
    structBuilder.Add("16", TRuntimeNode(TDictType::Create(dtype1, dtype2, env), /*isImmediate=*/true));
    TVector<TType*> smallTypes;
    smallTypes.push_back(dtype1);
    structBuilder.Add("17", TRuntimeNode(TCallableType::Create("My callable",
                                                               dtype2, smallTypes.size(), smallTypes.data(), /*payload=*/nullptr, env), /*isImmediate=*/true));
    structBuilder.Add("18", TRuntimeNode(env.GetVoidLazy(), /*isImmediate=*/true));
    ui32 u = 345;
    structBuilder.Add("19", TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod(u), dtype1, env), /*isImmediate=*/true));
    auto v = TRuntimeNode(env.GetVoidLazy(), /*isImmediate=*/true);
    structBuilder.Add("26", TRuntimeNode(TListLiteral::Create(/*items=*/nullptr, 0, ltype1, env), /*isImmediate=*/true));
    TVector<TRuntimeNode> litems;
    litems.push_back(TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod(u), dtype1, env), /*isImmediate=*/true));
    u = 789;
    litems.push_back(TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod(u), dtype1, env), /*isImmediate=*/true));
    structBuilder.Add("27", TRuntimeNode(TListLiteral::Create(litems.data(), litems.size(), ltype1, env), /*isImmediate=*/true));
    structBuilder.Add("28", TRuntimeNode(TOptionalLiteral::Create(otype1, env), /*isImmediate=*/true));
    structBuilder.Add("29", TRuntimeNode(TOptionalLiteral::Create(litems[0], otype1, env), /*isImmediate=*/true));

    auto ditype1 = TDictType::Create(dtype1, dtype2, env);
    TVector<std::pair<TRuntimeNode, TRuntimeNode>> ditems;
    ditems.push_back(std::make_pair(TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod((ui32)456), dtype1, env), /*isImmediate=*/true),
                                    TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod::Embedded("aaaa"), dtype2, env), /*isImmediate=*/true)));
    structBuilder.Add("30", TRuntimeNode(TDictLiteral::Create(ditems.size(), ditems.data(), ditype1, env), /*isImmediate=*/true));
    TVector<TRuntimeNode> callableArgs;
    callableArgs.push_back(TRuntimeNode(env.GetVoidLazy(), /*isImmediate=*/true));
    TCallable* callable = TCallable::Create(callableArgs.size(), callableArgs.data(), ctype1, env);
    callable->SetResult(TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod(u), dtype1, env), /*isImmediate=*/true), env);
    structBuilder.Add("31", TRuntimeNode(callable, /*isImmediate=*/true));
    structBuilder.Add("32", TRuntimeNode(env.GetAnyTypeLazy(), /*isImmediate=*/true));
    structBuilder.Add("33", TRuntimeNode(TAny::Create(env), /*isImmediate=*/true));
    auto anyWithData = TAny::Create(env);
    anyWithData->SetItem(TRuntimeNode(env.GetVoidLazy(), /*isImmediate=*/true));
    structBuilder.Add("34", TRuntimeNode(anyWithData, /*isImmediate=*/true));
    structBuilder.Add("35", TRuntimeNode(TCallableType::Create("My callable 2",
                                                               dtype2, callableArgs.size(), smallTypes.data(), env.GetVoidLazy(), env), /*isImmediate=*/true));

    TVector<TType*> tupleTypes;
    tupleTypes.push_back(dtype1);
    TVector<TRuntimeNode> tupleValues;
    tupleValues.push_back(TRuntimeNode(TDataLiteral::Create(NUdf::TUnboxedValuePod((ui32)456), dtype1, env), /*isImmediate=*/true));
    auto tupleType = TTupleType::Create(tupleTypes.size(), tupleTypes.data(), env);
    structBuilder.Add("36", TRuntimeNode(tupleType, /*isImmediate=*/true));
    structBuilder.Add("37", TRuntimeNode(TTupleLiteral::Create(tupleValues.size(), tupleValues.data(), tupleType, env), /*isImmediate=*/true));
    structBuilder.Add("38", TRuntimeNode(TResourceType::Create("myres", env), /*isImmediate=*/true));
    structBuilder.Add("39", TRuntimeNode(TStreamType::Create(dtype1, env), /*isImmediate=*/true));
    structBuilder.Add("40", TRuntimeNode(env.GetNullLazy(), /*isImmediate=*/true));
    structBuilder.Add("41", TRuntimeNode(env.GetEmptyListLazy(), /*isImmediate=*/true));
    structBuilder.Add("42", TRuntimeNode(env.GetEmptyDictLazy(), /*isImmediate=*/true));
    structBuilder.Add("43", TRuntimeNode(TTaggedType::Create(dtype1, "mytag", env), /*isImmediate=*/true));
    structBuilder.Add("44", TRuntimeNode(TBlockType::Create(dtype1, TBlockType::EShape::Scalar, env), /*isImmediate=*/true));
    structBuilder.Add("45", TRuntimeNode(TBlockType::Create(dtype2, TBlockType::EShape::Many, env), /*isImmediate=*/true));
    structBuilder.Add("46", TRuntimeNode(TPgType::Create(23, env), /*isImmediate=*/true)); // int4 type
    structBuilder.Add("47", TRuntimeNode(TLinearType::Create(dtype1, /*isDynamic=*/false, env), /*isImmediate=*/true));
    structBuilder.Add("48", TRuntimeNode(TLinearType::Create(dtype1, /*isDynamic=*/true, env), /*isImmediate=*/true));
    return structBuilder.Build();
}
} // namespace

Y_UNIT_TEST_SUITE(TMiniKQLNodePrinterTest) {
Y_UNIT_TEST(TestPrintWithoutSchema) {
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    auto node = BuildGraph(env);
    TString s = PrintNode(node);
    // Cout << s << Endl;

    auto serialized = SerializeNode(node, env);
    TNode* node2 = DeserializeNode(serialized, env);
    TString s2 = PrintNode(node2, /*singleLine=*/false);
    UNIT_ASSERT_EQUAL(s2, s);
}

Y_UNIT_TEST(RuntimeNodeSerialization) {
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TDataType* dtype1 = TDataType::Create(NUdf::TDataType<ui32>::Id, env);
    TCallableType* ctype1 = TCallableType::Create("ctype1", dtype1, 0, /*arguments=*/nullptr, /*payload=*/nullptr, env);
    TCallable* c1 = TCallable::Create(0, /*inputs=*/nullptr, ctype1, env);
    TRuntimeNode r1(c1, /*isImmediate=*/false);
    auto s1 = SerializeRuntimeNode(r1, env.GetNodeStack());
    TRuntimeNode r2 = DeserializeRuntimeNode(s1, env);
    UNIT_ASSERT(r1 == r2);

    TRuntimeNode r3(c1, /*isImmediate=*/true);
    auto s2 = SerializeRuntimeNode(r3, env.GetNodeStack());
    TRuntimeNode r4 = DeserializeRuntimeNode(s2, env);
    UNIT_ASSERT(r3 == r4);

    UNIT_ASSERT(r1 != r3);
}
Y_UNIT_TEST(RejectsOverflowingSerializedArity) {
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    // List arity adds its type child. A dictionary also has two children per item.
    for (const auto& [kind, count] : {
            std::pair{TType::EKind::List, Max<ui32>()},
            std::pair{TType::EKind::Dict, Max<ui32>() / 2 + 1}}) {
        auto stream = StartNodeStream();
        AppendArity(stream, char(kind), count);
        stream.push_back('\x2f'); // End
        UNIT_ASSERT_EXCEPTION_CONTAINS(DeserializeNode(stream, env), yexception, "Serialized node arity exceeds the input");
    }
}

Y_UNIT_TEST(RejectsOversizedNestedContextStack) {
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    auto stream = StartNodeStream();
    const char tupleType = char(0x80 | ui8(TType::EKind::Tuple));
    AppendArity(stream, tupleType, 8);
    AppendArity(stream, tupleType, 8);
    stream.append(8, char(0x80 | ui8(TType::EKind::Void)));
    stream.push_back('\x2f'); // End
    // Each tuple's immediate arity fits in the remaining input. Scheduling both
    // sets of children together would exceed the total stream length.
    UNIT_ASSERT_EXCEPTION_CONTAINS(DeserializeNode(stream, env), yexception, "Serialized node context stack exceeds the input");
}

Y_UNIT_TEST(WideTupleWithSharedTypesRoundTrips) {
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TVector<TType*> types(1024, env.GetUi32Lazy());
    auto* tuple = TTupleType::Create(types.size(), types.data(), env);
    const auto serialized = SerializeNode(tuple, env);
    const auto* decoded = static_cast<TTupleType*>(DeserializeNode(serialized, env));
    UNIT_ASSERT_VALUES_EQUAL(decoded->GetElementsCount(), types.size());
    const auto* first = decoded->GetElementType(0);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<const TDataType*>(first)->GetSchemeType(), NUdf::TDataType<ui32>::Id);
    for (ui32 i = 1; i < decoded->GetElementsCount(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(decoded->GetElementType(i), first);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLNodePrinterTest)

} // namespace NKikimr::NMiniKQL
