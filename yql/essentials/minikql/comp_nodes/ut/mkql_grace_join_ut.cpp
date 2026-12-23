#include "mkql_computation_node_ut.h"
#include <yql/essentials/minikql/mkql_runtime_version.h>
#include <yql/essentials/minikql/comp_nodes/mkql_grace_join_imp.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_grace_join_empty_input.h>
#include <yql/essentials/minikql/comp_nodes/test_support/mkql_program_builder_test_utils.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <yql/essentials/minikql/computation/mock_spiller_factory_ut.h>

#include <array>
#include <cstring>
#include <exception>
#include <vector>
#include <cassert>
#include <cstdlib>

#include <util/random/mersenne.h>
#include <util/system/compiler.h>
#include <util/stream/null.h>
#include <util/system/mem_info.h>

namespace NKikimr::NMiniKQL {

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinImpTest) {
constexpr ui64 BigTableTuples = 600000;
constexpr ui64 SmallTableTuples = 150000;

Y_UNIT_TEST_TWIN(TestTryToPreallocateMemoryForJoin, EXCEPTION) {
    TSetup<false> setup;
    std::array<ui64, 11> tuple = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::array<ui32, 2> strSizes = {4, 4};
    std::array<char*, 2> strVals = {(char*)"aaaaa", (char*)"bbbb"};

    std::array<char*, 2> bigStrVal = {(char*)"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                      (char*)"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"};
    std::array<ui32, 2> bigStrSize = {151, 151};

    NGraceJoin::TTable bigTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable smallTable(nullptr, 0, 1, 1, 1, 1);
    NGraceJoin::TTable joinTable(nullptr, 0, 1, 1, 1, 1);

    TMersenne<ui64> random;
    smallTable.AddTuple(tuple.data(), bigStrVal.data(), bigStrSize.data());

    for (ui64 i = 0; i < SmallTableTuples + 1; i++) {
        tuple[1] = random.Uniform(SmallTableTuples);
        tuple[2] = tuple[1];
        smallTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    for (ui64 i = 0; i < BigTableTuples; i++) {
        tuple[1] = random.Uniform(SmallTableTuples);
        tuple[2] = tuple[1];
        bigTable.AddTuple(tuple.data(), strVals.data(), strSizes.data());
    }

    ui64 allocationsCount = 0;
    if (EXCEPTION) {
        TlsAllocState->SetLimit(1);
        TlsAllocState->SetIncreaseMemoryLimitCallback([&allocationsCount](ui64, ui64 required) {
            // Preallocate memory for some buckets before fail
            if (allocationsCount++ > 5) {
                // NOLINTNEXTLINE(hicpp-exception-baseclass)
                throw TMemoryLimitExceededException();
            }
            TlsAllocState->SetLimit(required);
        });
    }

    bool preallocationResult = joinTable.TryToPreallocateMemoryForJoin(smallTable, bigTable, EJoinKind::Inner, /*hasMoreLeftTuples=*/true, /*hasMoreRightTuples=*/true);
    UNIT_ASSERT_EQUAL(preallocationResult, !EXCEPTION);
}

} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinImpTest)

Y_UNIT_TEST_SUITE(TMiniKQLSelfJoinTest) {

Y_UNIT_TEST_LLVM_SPILLING(TestInner1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                    {ui32(4), TStringBuf("X")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceSelfJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceSelfJoin", "GraceSelfJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("B"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("A"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 6);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestDiffKeys) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, ui32, TStringBuf>>{
                                                                    {ui32(1), ui32(1), TStringBuf("A")},
                                                                    {ui32(2), ui32(1), TStringBuf("B")},
                                                                    {ui32(4), ui32(2), TStringBuf("C")},
                                                                    {ui32(4), ui32(3), TStringBuf("X")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceSelfJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U}, {1U}, {2U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceSelfJoin", "GraceSelfJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("A"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString("B"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("C"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLSelfJoinTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinTest) {

Y_UNIT_TEST_LLVM_SPILLING(TestInner1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(4), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerDoubleCondition1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(4), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, ui32, TStringBuf>>{
                                                                    {ui32(2), ui32(2), TStringBuf("X")},
                                                                    {ui32(4), ui32(2), TStringBuf("Y")},
                                                                    {ui32(4), ui32(1), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 0U}, {0U, 1U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 1);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerManyKeyStrings) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("A1"), TStringBuf("B1"), TStringBuf("A")},
                                                                    {TStringBuf("A2"), TStringBuf("B2"), TStringBuf("B")},
                                                                    {TStringBuf("A3"), TStringBuf("B3"), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("B1"), TStringBuf("A1"), TStringBuf("X")},
                                                                    {TStringBuf("B2"), TStringBuf("A2"), TStringBuf("Y")},
                                                                    {TStringBuf("B3"), TStringBuf("B3"), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 1U}, {1U, 0U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B2"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B1"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerManyKeyUuid) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto key1 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A1A1A1A1A1A1A1A1");
        const auto key2 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A2A2A2A2A2A2A2A2");
        const auto key3 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("A3A3A3A3A3A3A3A3");
        const auto key4 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B1B1B1B1B1B1B1B1");
        const auto key5 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B2B2B2B2B2B2B2B2");
        const auto key6 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("B3B3B3B3B3B3B3B3");

        const auto payload1 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("AAAAAAAAAAAAAAAA");
        const auto payload2 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("BBBBBBBBBBBBBBBB");
        const auto payload3 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("CCCCCCCCCCCCCCCC");
        const auto payload4 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("XXXXXXXXXXXXXXXX");
        const auto payload5 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("YYYYYYYYYYYYYYYY");
        const auto payload6 = pb.NewDataLiteral<NUdf::EDataSlot::Uuid>("ZZZZZZZZZZZZZZZZ");

        const auto tupleType1 = pb.NewTupleType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)});

        const auto tupleType2 = pb.NewTupleType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                 pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)});

        const auto list1 = pb.NewList(tupleType1, {pb.NewTuple({key1, key4, payload1}),
                                                   pb.NewTuple({key2, key5, payload2}),
                                                   pb.NewTuple({key3, key6, payload3})});

        const auto list2 = pb.NewList(tupleType2, {pb.NewTuple({key4, key1, payload4}),
                                                   pb.NewTuple({key5, key2, payload5}),
                                                   pb.NewTuple({key6, key6, payload6})});

        const auto resultType = pb.NewFlowType(pb.NewMultiType({pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id),
                                                                pb.NewDataType(NUdf::TDataType<NUdf::TUuid>::Id)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U), pb.Nth(item, 2U)}; }),
                                                           EJoinKind::Inner, {0U, 1U}, {1U, 0U}, {1U, 0U}, {2U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(
                              TString("B2B2B2B2B2B2B2B2"),
                              TString("YYYYYYYYYYYYYYYY"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(
                              TString("B1B1B1B1B1B1B1B1"),
                              TString("XXXXXXXXXXXXXXXX"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestInnerStringKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("1"), TStringBuf("A")},
                                                                    {TStringBuf("2"), TStringBuf("B")},
                                                                    {TStringBuf("4"), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TStringBuf, TStringBuf>>{
                                                                    {TStringBuf("2"), TStringBuf("X")},
                                                                    {TStringBuf("4"), TStringBuf("Y")},
                                                                    {TStringBuf("4"), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();

        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TMiniKQLGraceJoinTestInnerMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Inner, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), TString(t1.AsStringRef()))];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 4);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeft1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(3), TStringBuf("C")},
                                                                });
        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(3), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Left, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;
        // use empty TString as replacement for NULL

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Left, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 5);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftSemi1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftSemi, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftOnly1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                    {ui32(3), TStringBuf("D")},
                                                                    {ui32(4), TStringBuf("D")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftOnly, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("D"), 4)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), 1)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftSemiWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftSemi, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;

        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestLeftOnlyWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::LeftOnly, {0U}, {0U}, {1U, 0U, 0U, 1U}, {}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui64>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1 ? t1.Get<ui32>() : Max<ui64>())];
            // replace NULL with <ui64>::max()
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), 1)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), Max<ui64>())], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRight1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(3), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(3), TStringBuf("Y")},
                                                                    {ui32(4), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Right, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 3);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightOnly1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightOnly, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Z"), 3)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 1);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightSemi1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightSemi, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Y"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightMulti1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Right, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 5);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightSemiWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightSemi, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui32>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1.Get<ui32>())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("X"), 2)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Y"), 2)], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestRightOnlyWithNullKey1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("X")},
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<TMaybe<ui32>, TStringBuf>>{
                                                                    {TMaybe<ui32>{}, TStringBuf("C")},
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<ui32>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::RightOnly, {0U}, {0U}, {}, {1U, 0U, 0U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, ui64>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            ++u[std::make_pair(TString(t0.AsStringRef()), t1 ? t1.Get<ui32>() : Max<ui64>())];
            // replace NULL with <ui64>::max()
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("Z"), 3)], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), Max<ui64>())], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestFull1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Full, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("B"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("X"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("C"), TString("Y"))], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 6);
    }
}

Y_UNIT_TEST_LLVM_SPILLING(TestExclusion1) {
    for (ui32 pass = 0; pass < 1; ++pass) {
        TSetup<LLVM, SPILLING> setup;
        TProgramBuilder& pb = *setup.PgmBuilder;

        const auto list1 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(1), TStringBuf("A")},
                                                                    {ui32(2), TStringBuf("B")},
                                                                    {ui32(2), TStringBuf("C")},
                                                                });

        const auto list2 = NTest::ConvertValueToLiteralNode(pb, TVector<std::tuple<ui32, TStringBuf>>{
                                                                    {ui32(2), TStringBuf("X")},
                                                                    {ui32(2), TStringBuf("Y")},
                                                                    {ui32(3), TStringBuf("Z")},
                                                                });

        const auto resultType = pb.NewFlowType(pb.NewMultiType({NTest::ConvertToMinikqlType<TStringBuf>(pb),
                                                                NTest::ConvertToMinikqlType<TStringBuf>(pb)}));

        const auto pgmReturn = pb.Collect(pb.NarrowMap(pb.GraceJoin(
                                                           pb.ExpandMap(pb.ToFlow(list1, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           pb.ExpandMap(pb.ToFlow(list2, {}), [&](TRuntimeNode item) -> TRuntimeNode::TList { return {pb.Nth(item, 0U), pb.Nth(item, 1U)}; }),
                                                           EJoinKind::Exclusion, {0U}, {0U}, {1U, 0U}, {1U, 1U}, resultType),
                                                       [&](TRuntimeNode::TList items) -> TRuntimeNode { return pb.NewTuple(items); }));
        if (SPILLING) {
            setup.RenameCallable(pgmReturn, "GraceJoin", "GraceJoinWithSpilling");
        }

        const auto graph = setup.BuildGraph(pgmReturn);
        if (SPILLING) {
            graph->GetContext().SpillerFactory = std::make_shared<TMockSpillerFactory>();
        }

        const auto iterator = graph->GetValue().GetListIterator();
        NUdf::TUnboxedValue tuple;
        std::map<std::pair<TString, TString>, ui32> u;

        while (iterator.Next(tuple)) {
            auto t0 = tuple.GetElement(0);
            auto t1 = tuple.GetElement(1);
            UNIT_ASSERT(!t0 || !t0.AsStringRef().Empty()); // ensure no empty strings
            UNIT_ASSERT(!t1 || !t1.AsStringRef().Empty());
            ++u[std::make_pair(t0 ? TString(t0.AsStringRef()) : TString(), t1 ? TString(t1.AsStringRef()) : TString())];
        }
        UNIT_ASSERT(!iterator.Next(tuple));

        UNIT_ASSERT_EQUAL(u[std::make_pair(TString("A"), TString())], 1);
        UNIT_ASSERT_EQUAL(u[std::make_pair(TString(), TString("Z"))], 1);
        UNIT_ASSERT_EQUAL(u.size(), 2);
    }
}

} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinTest)

Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinEmptyInputTest) {

using NTest::EEmptySide;

enum class EExpectedResult {
    SkipOtherInput,
    Empty,
    ReturnOtherInput,
};

void RunGraceJoinEmptyCaseTest(EJoinKind joinKind, EEmptySide emptySide, EExpectedResult expected) {
    constexpr ui64 FullFetchLimit = NTest::GraceJoinNonEmptyInputRowCount + 1;
    const ui64 maxFetches = expected == EExpectedResult::SkipOtherInput ? 1 : FullFetchLimit;
    const auto expectedRows = expected == EExpectedResult::ReturnOtherInput ? NTest::GraceJoinNonEmptyInputRowCount : 0;
    NTest::TCountingGraceJoin join(joinKind, emptySide);
    const auto check = [&](const NTest::TCountedJoinResult& result) {
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.GetListLength(), expectedRows);
        const auto emptyFetches = emptySide == EEmptySide::Left ? result.LeftFetches : result.RightFetches;
        UNIT_ASSERT(emptyFetches > 0);
        UNIT_ASSERT_LE(result.LeftFetches, maxFetches);
        UNIT_ASSERT_LE(result.RightFetches, maxFetches);
    };
    const auto first = join.Run();
    check(first);
    const auto repeated = join.Run();
    check(repeated);
    UNIT_ASSERT_VALUES_EQUAL(repeated.LeftFetches, first.LeftFetches);
    UNIT_ASSERT_VALUES_EQUAL(repeated.RightFetches, first.RightFetches);
}

#define ADD_JOIN_TESTS_FOR_KIND(Kind, EmptyLeftResult, EmptyRightResult)                                  \
    Y_UNIT_TEST(Kind##_EmptyLeft) {                                                                       \
        RunGraceJoinEmptyCaseTest(EJoinKind::Kind, EEmptySide::Left, EExpectedResult::EmptyLeftResult);   \
    }                                                                                                     \
    Y_UNIT_TEST(Kind##_EmptyRight) {                                                                      \
        RunGraceJoinEmptyCaseTest(EJoinKind::Kind, EEmptySide::Right, EExpectedResult::EmptyRightResult); \
    }

ADD_JOIN_TESTS_FOR_KIND(Inner, SkipOtherInput, SkipOtherInput)
ADD_JOIN_TESTS_FOR_KIND(Left, Empty, ReturnOtherInput)
ADD_JOIN_TESTS_FOR_KIND(LeftOnly, SkipOtherInput, ReturnOtherInput)
ADD_JOIN_TESTS_FOR_KIND(LeftSemi, SkipOtherInput, SkipOtherInput)
ADD_JOIN_TESTS_FOR_KIND(Right, ReturnOtherInput, Empty)
ADD_JOIN_TESTS_FOR_KIND(RightOnly, ReturnOtherInput, SkipOtherInput)
ADD_JOIN_TESTS_FOR_KIND(RightSemi, SkipOtherInput, SkipOtherInput)
ADD_JOIN_TESTS_FOR_KIND(Full, ReturnOtherInput, ReturnOtherInput)
ADD_JOIN_TESTS_FOR_KIND(Exclusion, ReturnOtherInput, ReturnOtherInput)

#undef ADD_JOIN_TESTS_FOR_KIND
} // Y_UNIT_TEST_SUITE(TMiniKQLGraceJoinEmptyInputTest)
} // namespace NKikimr::NMiniKQL
