#include "utils/controlled_spiller.h"
#include "utils/dq_factories.h"
#include "utils/dq_setup.h"
#include "utils/preallocated_spiller.h"
#include "utils/utils.h"
#include <type_utils.h>
#include <ydb/library/yql/dq/comp_nodes/ut/join_perf/construct_join_graph.h>
#include <ydb/library/yql/dq/comp_nodes/dq_block_hash_join.h>
#include <ydb/library/yql/dq/comp_nodes/dq_join_common.h>
#include <yql/essentials/minikql/codegen/codegen.h>
#include <yql/essentials/minikql/comp_nodes/ut/mkql_computation_node_ut.h>
#include <yql/essentials/minikql/computation/mock_spiller_factory_ut.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_terminator.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

// BlockJoin is not an LLVM toggle; register both twins under sanitizers.
#undef Y_UNIT_TEST_TWIN
#undef Y_UNIT_TEST_QUAD
#include <ydb/library/testlib/helpers.h>

#include <arrow/util/bit_util.h>

#include <bit>
#include <limits>
#include <map>
#include <numeric>

namespace NKikimr::NMiniKQL {

namespace {
struct TJoinTestData {
    TJoinTestData() {
        Setup->Alloc.SetLimit(1);
        // The allocator stays in place when TJoinTestData is moved into Test().
        Setup->Alloc.Ref().SetIncreaseMemoryLimitCallback([&alloc = Setup->Alloc](ui64 limit, ui64 required) {
            alloc.SetLimit(std::max(required, limit));
        });
    }

    auto MakeHardLimitIncreaseMemCallback(ui64 hardLimit) {
        return [hardLimit, this](ui64 limit, ui64 required) {
            auto newLimit = std::min(std::max(limit, required), hardLimit);
            Cout << std::format("hard limit: {}, limit: {}, required: {}, alloc limit {} -> {}, TotalAllocated_: {}",
                                hardLimit, limit, required, Setup->Alloc.GetLimit(), newLimit,
                                Setup->Alloc.GetAllocated())
                 << Endl;
            Setup->Alloc.SetLimit(std::min(std::max(limit, required), hardLimit));
        };
    }

    void SetHardLimitIncreaseMemCallback(ui64 hardLimit) {
        Setup->Alloc.SetMaximumLimitValueReached(true);
        Cout << std::format("finished sides prep. allocated: {}, used: {}, new limit: {}", Setup->Alloc.GetAllocated(),
                            Setup->Alloc.GetUsed(), hardLimit)
             << Endl;

        Setup->Alloc.Ref().SetIncreaseMemoryLimitCallback(MakeHardLimitIncreaseMemCallback(hardLimit));
    }

    std::unique_ptr<TDqSetup<false, true>> Setup = std::make_unique<TDqSetup<false, true>>();
    EJoinKind Kind;
    TypeAndValue Left;
    TVector<ui32> LeftKeyColmns = {0};
    TypeAndValue Right;
    TVector<ui32> RightKeyColmns = {0};
    TDqUserRenames Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight},
                              {1, EJoinSide::kRight}};
    TypeAndValue Result;
    std::optional<ui64> JoinMemoryConstraint = std::nullopt;
    // Checked after the join is done: a spilling test that stops spilling would still pass otherwise
    bool ExpectsSpilling = false;
    int BlockSize = 128;
    bool SliceBlocks = false;
    TVector<int> ScalarizeLeftColumns;
    TVector<int> ScalarizeRightColumns;
    TBlockHashJoinSettings JoinSettings;
    TDqProgramBuilder::TJoinFilterLambda LeftFilter;
    TDqProgramBuilder::TJoinFilterLambda RightFilter;
    TDqProgramBuilder::TJoinCommonFilterLambda CommonFilter;
};

void FilterRenamesForSemiAndOnlyJoins(TJoinTestData& td) {
    std::erase_if(td.Renames, [&](const auto& indexAndSide) {
        return RightSemiOrOnly(td.Kind) && indexAndSide.Side == EJoinSide::kLeft ||
               LeftSemiOrOnly(td.Kind) && !td.JoinSettings.Mark && indexAndSide.Side == EJoinSide::kRight;
    });
}

TJoinTestData BasicInnerJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<TString> leftValues = {"a1", "b1", "c1", "d1", "e1"};

    TVector<ui64> rightKeys = {2, 3, 4, 5, 6};
    TVector<TString> rightValues = {"b2", "c2", "d2", "e2", "f2"};

    TVector<ui64> expectedKeysLeft = {2, 3, 4, 5};
    TVector<TString> expectedValuesLeft = {"b1", "c1", "d1", "e1"};
    TVector<ui64> expectedKeysRight = {2, 3, 4, 5};
    TVector<TString> expectedValuesRight = {"b2", "c2", "d2", "e2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData EmptyInnerJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> emptyKeys = {};
    TVector<TString> emptyValues = {};

    td.Left = ConvertVectorsToTuples(setup, emptyKeys, emptyValues);
    td.Right = ConvertVectorsToTuples(setup, emptyKeys, emptyValues);
    td.Result = ConvertVectorsToTuples(setup, emptyKeys, emptyValues, emptyKeys, emptyValues);

    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData CrossJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 1, 1, 1, 1};
    TVector<TString> leftValues = {"a1", "b1", "c1", "d1", "e1"};

    TVector<ui64> rightKeys = {1, 1, 1, 1, 1};
    TVector<TString> rightValues = {"a2", "b2", "c2", "d2", "e2"};

    TVector<ui64> expectedKeysLeft(25, ui64{1});

    TVector<TString> expectedValuesLeft = {"a1", "b1", "c1", "d1", "e1", "a1", "b1", "c1", "d1", "e1", "a1", "b1", "c1",
                                           "d1", "e1", "a1", "b1", "c1", "d1", "e1", "a1", "b1", "c1", "d1", "e1"};
    TVector<ui64> expectedKeysRight(25, ui64{1});

    TVector<TString> expectedValuesRight = {"a2", "a2", "a2", "a2", "a2", "b2", "b2", "b2", "b2",
                                            "b2", "c2", "c2", "c2", "c2", "c2", "d2", "d2", "d2",
                                            "d2", "d2", "e2", "e2", "e2", "e2", "e2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData MixedKeysInnerTestData() {

    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 1, 2, 3, 4};
    TVector<TString> leftValues = {"a1", "b1", "c1", "d1", "e1"};

    TVector<ui64> rightKeys = {1, 2, 2, 4, 5};
    TVector<TString> rightValues = {"a2", "b2", "c2", "d2", "e2"};

    TVector<ui64> expectedKeysLeft = {1, 1, 2, 2, 4};
    TVector<TString> expectedValuesLeft = {
        "a1",
        "b1",
        "c1",
        "c1",
        "e1",
    };
    TVector<ui64> expectedKeysRight = {1, 1, 2, 2, 4};
    TVector<TString> expectedValuesRight = {
        "a2",
        "a2",
        "b2",
        "c2",
        "d2",
    };

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData EmptyLeftInnerTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys;
    TVector<TString> leftValues;

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"x", "y", "z"};

    TVector<ui64> expectedKeysLeft;
    TVector<TString> expectedValuesLeft;
    TVector<ui64> expectedKeysRight;
    TVector<TString> expectedValuesRight;

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData EmptyRightInnerTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<TString> leftValues = {"a", "b", "c"};

    TVector<ui64> rightKeys;
    TVector<TString> rightValues;

    TVector<ui64> expectedKeysLeft;
    TVector<TString> expectedValuesLeft;
    TVector<ui64> expectedKeysRight;
    TVector<TString> expectedValuesRight;

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Inner;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<TString> leftValues = {"a", "b", "c"};

    TVector<ui64> rightKeys;
    TVector<TString> rightValues;

    TVector<ui64> expectedKeysLeft = leftKeys;
    TVector<TString> expectedValuesLeft = leftValues;
    TVector<std::optional<ui64>> expectedKeysRight(3, std::nullopt);
    TVector<std::optional<TString>> expectedValuesRight(3, std::nullopt);

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinWithMatchesTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<TString> leftValues = {"a1", "b1", "c1", "d1", "e1"};

    TVector<ui64> rightKeys = {2, 3, 4, 5, 6};
    TVector<TString> rightValues = {"b2", "c2", "d2", "e2", "f2"};

    TVector<ui64> expectedKeysLeft = {1, 2, 3, 4, 5};
    TVector<TString> expectedValuesLeft = {"a1", "b1", "c1", "d1", "e1"};
    TVector<std::optional<ui64>> expectedKeysRight = {std::nullopt, 2, 3, 4, 5};
    TVector<std::optional<TString>> expectedValuesRight = {std::nullopt, "b2", "c2", "d2", "e2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinNullColumnTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    TType* keyType = pb.NewDataType(NUdf::TDataType<ui64>::Id);
    TType* nullType = pb.NewNullType();
    TType* optKeyType = pb.NewOptionalType(keyType);

    const auto key = [&](ui64 value) { return pb.NewDataLiteral<ui64>(value); };
    const auto optKey = [&](std::optional<ui64> value) {
        return value ? pb.NewOptional(key(*value)) : pb.NewEmptyOptional(optKeyType);
    };
    const auto makeList = [&](TType* rowType, TRuntimeNode::TList items) {
        const auto list = pb.NewList(rowType, items);
        return TypeAndValue{list.GetStaticType(), setup.BuildGraph(list)->GetValue()};
    };

    td.Left = makeList(pb.NewTupleType({keyType, keyType}), {
        pb.NewTuple({key(1), key(10)}),
        pb.NewTuple({key(2), key(20)}),
    });
    td.Right = makeList(pb.NewTupleType({keyType, nullType}), {
        pb.NewTuple({key(1), pb.NewNull()}),
        pb.NewTuple({key(1), pb.NewNull()}),
    });
    td.Result = makeList(pb.NewTupleType({keyType, keyType, optKeyType, nullType}), {
        pb.NewTuple({key(1), key(10), optKey(1), pb.NewNull()}),
        pb.NewTuple({key(1), key(10), optKey(1), pb.NewNull()}),
        pb.NewTuple({key(2), key(20), optKey(std::nullopt), pb.NewNull()}),
    });
    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinTestDataLeftIsBuild() {
    auto td = LeftJoinTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinWithMatchesTestDataLeftIsBuild() {
    auto td = LeftJoinWithMatchesTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinInplaceBuildRowLeftIsBuildTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};

    TVector<ui64> rightKeys = {2, 3, 3, 6};
    TVector<ui64> rightValues = {20, 30, 31, 60};

    TVector<ui64> expectedKeysLeft = {1, 2, 3, 3, 4, 5};
    TVector<std::optional<ui64>> expectedKeysRight = {std::nullopt, 2, 3, 3, std::nullopt, std::nullopt};
    TVector<std::optional<ui64>> expectedValuesRight = {std::nullopt, 20, 30, 31, std::nullopt, std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeysLeft, expectedKeysRight, expectedValuesRight);
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Left;
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<ui64> leftValues = {13, 14, 15, 16, 17};

    constexpr int rightSize = 200000;
    TVector<ui64> rightKeys(rightSize);
    TVector<ui64> rightValues(rightSize);
    for (int index = 0; index < rightSize; ++index) {
        rightKeys[index] = 2 * index + 3;
        rightValues[index] = index;
    }

    TVector<ui64> expectedKeysLeft = {1, 2, 3, 4, 5};
    TVector<ui64> expectedValuesLeft = {13, 14, 15, 16, 17};
    TVector<std::optional<ui64>> expectedKeysRight = {std::nullopt, std::nullopt, 3, std::nullopt, 5};
    TVector<std::optional<ui64>> expectedValuesRight = {std::nullopt, std::nullopt, 0, std::nullopt, 1};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * (0.5 * rightSize);
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Left;
    return td;
}

TJoinTestData SerializedListKeySpillingTestData() {
    auto td = LeftJoinSpillingTestData();
    auto& setup = *td.Setup;
    auto& pb = *setup.PgmBuilder;
    auto dummy = setup.BuildGraph(pb.NewDataLiteral<ui64>(0));
    const auto& factory = dummy->GetContext().HolderFactory;
    auto* type = pb.NewDataType(NUdf::EDataSlot::Uint64);
    auto* rowType = pb.NewTupleType({pb.NewListType(type), type});
    const auto wrapKey = [&](TypeAndValue& source) {
        TUnboxedValueVector rows;
        auto iter = source.Value.GetListIterator();
        NUdf::TUnboxedValue row;
        while (iter.Next(row)) {
            NUdf::TUnboxedValue* keyItem = nullptr;
            NUdf::TUnboxedValue key = factory.CreateDirectArrayHolder(1, keyItem);
            keyItem[0] = row.GetElement(0);
            NUdf::TUnboxedValue* items = nullptr;
            NUdf::TUnboxedValue wrapped = factory.CreateDirectArrayHolder(2, items);
            items[0] = std::move(key);
            items[1] = row.GetElement(1);
            rows.push_back(std::move(wrapped));
        }
        source.Type = pb.NewListType(rowType);
        source.Value = factory.VectorAsArray(rows);
    };
    wrapKey(td.Left);
    wrapKey(td.Right);
    td.Renames = {{1, EJoinSide::kLeft}, {1, EJoinSide::kRight}};
    td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{13, 14, 15, 16, 17},
        TVector<std::optional<ui64>>{std::nullopt, std::nullopt, 0, std::nullopt, 1});
    td.ExpectsSpilling = true;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingMultiKeyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftCol0 = {100, 200, 300, 400, 500};                              
    TVector<std::optional<ui64>> leftCol1 = {10, std::nullopt, 30, std::nullopt, 50};
    TVector<ui64> leftCol2 = {1, 2, 3, 4, 5};                                        
    TVector<ui64> leftCol3 = {11, 22, 33, 44, 55};                                   
    TVector<ui64> leftCol4 = {1000, 2000, 3000, 4000, 5000};                         

    constexpr int rightSize = 200000;
    TVector<ui64> rightCol0(rightSize);
    TVector<ui64> rightCol1(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightCol0[i] = 2 * i + 3;
        rightCol1[i] = 20 * i + 33;
    }
    // expected: left row 2 matches, rest dont
    TVector<ui64> expLeftCol0 = {100, 200, 300, 400, 500};
    TVector<std::optional<ui64>> expLeftCol1 = {10, std::nullopt, 30, std::nullopt, 50};
    TVector<ui64> expLeftCol2 = {1, 2, 3, 4, 5};
    TVector<ui64> expLeftCol3 = {11, 22, 33, 44, 55};
    TVector<ui64> expLeftCol4 = {1000, 2000, 3000, 4000, 5000};
    TVector<std::optional<ui64>> expRightCol0 = {std::nullopt, std::nullopt, 3, std::nullopt, std::nullopt};
    TVector<std::optional<ui64>> expRightCol1 = {std::nullopt, std::nullopt, 33, std::nullopt, std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftCol0, leftCol1, leftCol2, leftCol3, leftCol4);
    td.Right = ConvertVectorsToTuples(setup, rightCol0, rightCol1);
    td.Result = ConvertVectorsToTuples(setup, expLeftCol0, expLeftCol1, expLeftCol2, expLeftCol3, expLeftCol4,
                                       expRightCol0, expRightCol1);

    td.LeftKeyColmns = {2, 3};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                  {3, EJoinSide::kLeft}, {4, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * (0.5 * rightSize);
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingTwoKeysTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKey1 = {1, 2, 3, 4, 5};
    TVector<ui64> leftKey2 = {10, 20, 30, 40, 50};

    constexpr int rightSize = 200000;
    TVector<ui64> rightKey1(rightSize);
    TVector<ui64> rightKey2(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightKey1[i] = 2 * i + 3;
        rightKey2[i] = 20 * i + 30;
    }

    TVector<ui64> expLeftKey1 = {1, 2, 3, 4, 5};
    TVector<ui64> expLeftKey2 = {10, 20, 30, 40, 50};
    TVector<std::optional<ui64>> expRightKey1 = {std::nullopt, std::nullopt, 3, std::nullopt, 5};
    TVector<std::optional<ui64>> expRightKey2 = {std::nullopt, std::nullopt, 30, std::nullopt, 50};

    td.Left = ConvertVectorsToTuples(setup, leftKey1, leftKey2);
    td.Right = ConvertVectorsToTuples(setup, rightKey1, rightKey2);
    td.Result = ConvertVectorsToTuples(setup, expLeftKey1, expLeftKey2, expRightKey1, expRightKey2);

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * (0.5 * rightSize);
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingTestDataLeftIsBuild() {
    auto td = LeftJoinSpillingTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingTwoKeysTestDataLeftIsBuild() {
    auto td = LeftJoinSpillingTwoKeysTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftJoinSpillingMultiKeyTestDataLeftIsBuild() {
    auto td = LeftJoinSpillingMultiKeyTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LargeBothSidesInnerSpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 200000;
    constexpr int rightSize = 200000;
    constexpr int keyOffset = 100000;

    TVector<ui64> leftCol0(leftSize);
    TVector<ui64> leftCol1(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        leftCol0[i] = i;
        leftCol1[i] = i * 10;
    }

    TVector<ui64> rightCol0(rightSize);
    TVector<std::optional<ui64>> rightCol1(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightCol0[i] = i + keyOffset;
        rightCol1[i] = (i % 5 == 0) ? std::nullopt : std::optional<ui64>(i * 7);
    }

    constexpr int matchCount = leftSize - keyOffset;
    TVector<ui64> expLeftCol0(matchCount);
    TVector<ui64> expLeftCol1(matchCount);
    TVector<ui64> expRightCol0(matchCount);
    TVector<std::optional<ui64>> expRightCol1(matchCount);
    for (int i = 0; i < matchCount; ++i) {
        int leftKey = i + keyOffset;
        int rightIdx = i;
        expLeftCol0[i] = leftKey;
        expLeftCol1[i] = leftKey * 10;
        expRightCol0[i] = leftKey;
        expRightCol1[i] = (rightIdx % 5 == 0) ? std::nullopt : std::optional<ui64>(rightIdx * 7);
    }

    td.Left = ConvertVectorsToTuples(setup, leftCol0, leftCol1);
    td.Right = ConvertVectorsToTuples(setup, rightCol0, rightCol1);
    td.Result = ConvertVectorsToTuples(setup, expLeftCol0, expLeftCol1, expRightCol0, expRightCol1);

    td.LeftKeyColmns = {0};
    td.RightKeyColmns = {0};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * static_cast<ui64>(0.3 * rightSize);
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Inner;
    return td;
}

[[maybe_unused]] TJoinTestData LargeBothSidesLeftSpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 200000;
    constexpr int rightSize = 200000;
    constexpr int keyOffset = 100000;

    TVector<ui64> leftCol0(leftSize);
    TVector<ui64> leftCol1(leftSize);
    TVector<std::optional<ui64>> leftCol2(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        leftCol0[i] = i;
        leftCol1[i] = i * 3;
        leftCol2[i] = (i % 4 == 0) ? std::nullopt : std::optional<ui64>(i * 100);
    }

    TVector<ui64> rightCol0(rightSize);
    TVector<ui64> rightCol1(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightCol0[i] = i + keyOffset;
        rightCol1[i] = (i + keyOffset) * 3;
    }

    TVector<ui64> expLeftCol0(leftSize);
    TVector<ui64> expLeftCol1(leftSize);
    TVector<std::optional<ui64>> expLeftCol2(leftSize);
    TVector<std::optional<ui64>> expRightCol0(leftSize);
    TVector<std::optional<ui64>> expRightCol1(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        expLeftCol0[i] = i;
        expLeftCol1[i] = i * 3;
        expLeftCol2[i] = (i % 4 == 0) ? std::nullopt : std::optional<ui64>(i * 100);
        if (i >= keyOffset) {
            expRightCol0[i] = static_cast<ui64>(i);
            expRightCol1[i] = static_cast<ui64>(i * 3);
        }
    }

    td.Left = ConvertVectorsToTuples(setup, leftCol0, leftCol1, leftCol2);
    td.Right = ConvertVectorsToTuples(setup, rightCol0, rightCol1);
    td.Result = ConvertVectorsToTuples(setup, expLeftCol0, expLeftCol1, expLeftCol2,
                                       expRightCol0, expRightCol1);

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * static_cast<ui64>(0.3 * rightSize);
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LargeBothSidesLeftSpillingTestDataLeftIsBuild() {
    auto td = LargeBothSidesLeftSpillingTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData SlicedBlocksInnerSpillingTestData() {
    auto td = LargeBothSidesInnerSpillingTestData();
    td.SliceBlocks = true;
    return td;
}

[[maybe_unused]] TJoinTestData SlicedBlocksLeftSpillingTestData() {
    auto td = LargeBothSidesLeftSpillingTestData();
    td.SliceBlocks = true;
    return td;
}

[[maybe_unused]] TJoinTestData SlicedBlocksLeftSpillingTestDataLeftIsBuild() {
    auto td = LargeBothSidesLeftSpillingTestData();
    td.SliceBlocks = true;
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData FullBehavesAsLeftIfRightEmptyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<TString> leftValues = {"a", "b", "c"};

    TVector<ui64> rightKeys;
    TVector<TString> rightValues;

    TVector<std::optional<ui64>> expectedKeysLeft(leftKeys.begin(), leftKeys.end());
    TVector<std::optional<TString>> expectedValuesLeft(leftValues.begin(), leftValues.end());
    TVector<std::optional<ui64>> expectedKeysRight(3, std::nullopt);
    TVector<std::optional<TString>> expectedValuesRight(3, std::nullopt);

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Full;
    return td;
}

[[maybe_unused]] TJoinTestData RightJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys;
    TVector<TString> leftValues;

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a", "b", "c"};

    TVector<std::optional<ui64>> expectedKeysLeft(3, std::nullopt);
    TVector<std::optional<TString>> expectedValuesLeft(3, std::nullopt);
    TVector<ui64> expectedKeysRight = rightKeys;
    TVector<TString> expectedValuesRight = rightValues;

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Right;
    return td;
}

TJoinTestData FullBehavesAsRightIfLeftEmptyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys;
    TVector<TString> leftValues;

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a", "b", "c"};

    TVector<std::optional<ui64>> expectedKeysLeft(3, std::nullopt);
    TVector<std::optional<TString>> expectedValuesLeft(3, std::nullopt);
    TVector<std::optional<ui64>> expectedKeysRight(rightKeys.begin(), rightKeys.end());
    TVector<std::optional<TString>> expectedValuesRight(rightValues.begin(), rightValues.end());

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Full;
    return td;
}

TJoinTestData FullBothEmptyTestData() {
    TJoinTestData td;
    td.Kind = EJoinKind::Full;
    td.Left = ConvertVectorsToTuples(*td.Setup, TVector<ui64>{}, TVector<TString>{});
    td.Right = ConvertVectorsToTuples(*td.Setup, TVector<ui64>{}, TVector<TString>{});
    const TVector<std::optional<ui64>> keys;
    const TVector<std::optional<TString>> values;
    td.Result = ConvertVectorsToTuples(*td.Setup, keys, values, keys, values);
    return td;
}

TJoinTestData FullTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<std::optional<ui64>> expectedKeysLeft = {std::nullopt, 2, 3, 4};
    TVector<std::optional<TString>> expectedValuesLeft = {std::nullopt, "b1", "c1", "d1"};
    TVector<std::optional<ui64>> expectedKeysRight = {1, 2, 3, std::nullopt};
    TVector<std::optional<TString>> expectedValuesRight = {"a2", "b2", "c2", std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Full;
    return td;
}

[[maybe_unused]] TJoinTestData ExclusionTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<std::optional<ui64>> expectedKeysLeft = {std::nullopt, 4};
    TVector<std::optional<TString>> expectedValuesLeft = {std::nullopt, "d1"};
    TVector<std::optional<ui64>> expectedKeysRight = {1, std::nullopt};
    TVector<std::optional<TString>> expectedValuesRight = {"a2", std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    td.Kind = EJoinKind::Exclusion;
    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<ui64> expectedKeys = {2, 3};
    TVector<TString> expectedValues = {"b1", "c1"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = EJoinKind::LeftSemi;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft} };
    return td;
}

[[maybe_unused]] TJoinTestData RightSemiTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<ui64> expectedKeys = {2, 3};
    TVector<TString> expectedValues = {"b2", "c2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = EJoinKind::RightSemi;
    td.Renames = TDqUserRenames{{0, EJoinSide::kRight}, {1, EJoinSide::kRight} };
    return td;
}

[[maybe_unused]] TJoinTestData LeftOnlyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<ui64> expectedKeys = {4};
    TVector<TString> expectedValues = {"d1"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = EJoinKind::LeftOnly;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft} };

    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiTestDataLeftIsBuild() {
    auto td = LeftSemiTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftOnlyTestDataLeftIsBuild() {
    auto td = LeftOnlyTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiDuplicateKeysTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 2, 3, 4, 4};
    TVector<TString> leftValues = {"a", "b", "b2", "c", "d", "d2"};

    TVector<ui64> rightKeys = {2, 2, 4, 5};
    TVector<TString> rightValues = {"x", "y", "z", "w"};

    TVector<ui64> expectedKeys = {2, 2, 4, 4};
    TVector<TString> expectedValues = {"b", "b2", "d", "d2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = EJoinKind::LeftSemi;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiDuplicateKeysTestDataLeftIsBuild() {
    auto td = LeftSemiDuplicateKeysTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiOrOnlySpillingTestData(EJoinKind kind) {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 200000;
    TVector<ui64> leftKeys(leftSize);
    TVector<ui64> leftValues(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        leftKeys[i] = i;
        leftValues[i] = i * 3;
    }

    constexpr int rightSize = 100000;
    TVector<ui64> rightKeys(rightSize);
    TVector<ui64> rightValues(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightKeys[i] = 2 * i;
        rightValues[i] = i;
    }
    const ui64 maxRightKey = 2 * (rightSize - 1);

    TVector<ui64> expectedKeys;
    TVector<ui64> expectedValues;
    for (int i = 0; i < leftSize; ++i) {
        bool matched = (leftKeys[i] % 2 == 0) && (leftKeys[i] <= maxRightKey);
        bool emit = (kind == EJoinKind::LeftSemi) ? matched : !matched;
        if (emit) {
            expectedKeys.push_back(leftKeys[i]);
            expectedValues.push_back(leftValues[i]);
        }
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = kind;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * static_cast<ui64>(0.3 * leftSize);
    td.JoinMemoryConstraint = joinMemory;
    return td;
}

[[maybe_unused]] TJoinTestData LeftSemiSpillingTestDataLeftIsBuild() {
    auto td = LeftSemiOrOnlySpillingTestData(EJoinKind::LeftSemi);
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

[[maybe_unused]] TJoinTestData LeftOnlySpillingTestDataLeftIsBuild() {
    auto td = LeftSemiOrOnlySpillingTestData(EJoinKind::LeftOnly);
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

void AsMarkJoin(TJoinTestData& td, TVector<ui32> markKeys) {
    td.Kind = EJoinKind::LeftSemi;
    td.JoinSettings.Mark = true;
    td.JoinSettings.MarkKeys = std::move(markKeys);
}

TJoinTestData MarkJoinTwoValuedTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4, 4};
    TVector<TString> leftValues = {"a", "b", "c", "d", "e"};
    TVector<ui64> rightKeys = {2, 4, 4, 6};

    TVector<std::optional<bool>> expectedMarks = {false, true, false, true, true};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftKeys, leftValues, expectedMarks);
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {});
    return td;
}

TJoinTestData MarkJoinThreeValuedTestData(bool rightHasNull) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<std::optional<ui64>> leftKeys = {1, 2, std::nullopt, 5, 2};
    TVector<ui64> leftIds = {1, 2, 3, 4, 5};
    TVector<std::optional<ui64>> rightKeys = {2, 7};
    if (rightHasNull) {
        rightKeys.push_back(std::nullopt);
    }

    const std::optional<bool> unknown = std::nullopt;
    const std::optional<bool> missing = rightHasNull ? unknown : std::optional<bool>(false);
    TVector<std::optional<bool>> expectedMarks = {missing, true, unknown, missing, true};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftIds, leftKeys, expectedMarks);
    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {0};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});
    return td;
}

TJoinTestData MarkJoinTaggedKeyTestData() {
    auto td = MarkJoinThreeValuedTestData(false);
    TProgramBuilder& pb = *td.Setup->PgmBuilder;
    const auto tagColumn = [&](TType* listType, ui32 column) {
        const auto elements = AS_TYPE(TTupleType, AS_TYPE(TListType, listType)->GetItemType())->GetElements();
        TVector<TType*> types(elements.begin(), elements.end());
        types[column] = pb.NewTaggedType(types[column], "key");
        return pb.NewListType(pb.NewTupleType(types));
    };
    td.Left.Type = tagColumn(td.Left.Type, 1);
    td.Right.Type = tagColumn(td.Right.Type, 0);
    td.Result.Type = tagColumn(td.Result.Type, 1);
    return td;
}

TJoinTestData MarkJoinEmptyRightTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<std::optional<ui64>> leftKeys = {1, std::nullopt};
    TVector<std::optional<ui64>> rightKeys;

    TVector<std::optional<bool>> expectedMarks = {false, false};

    td.Left = ConvertVectorsToTuples(setup, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftKeys, expectedMarks);
    td.Renames = {{0, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});
    return td;
}

TJoinTestData MarkJoinCorrelatedTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<TString> leftValues = {"a", "b", "c", "d", "e", "f", "g", "h"};
    TVector<ui64> leftGroups = {1, 1, 1, 2, 2, 2, 3, 3};
    TVector<std::optional<ui64>> leftKeys = {10, 20, std::nullopt, 20, 30, std::nullopt, std::nullopt, 10};

    TVector<ui64> rightGroups = {1, 2, 2};
    TVector<std::optional<ui64>> rightKeys = {10, 20, std::nullopt};

    const std::optional<bool> unknown = std::nullopt;
    TVector<std::optional<bool>> expectedMarks = {true, false, unknown, true, unknown, unknown, false, false};

    td.Left = ConvertVectorsToTuples(setup, leftValues, leftGroups, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightGroups);
    td.Result = ConvertVectorsToTuples(setup, leftValues, leftGroups, leftKeys, expectedMarks);
    td.LeftKeyColmns = {2, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});
    return td;
}

TJoinTestData MarkJoinCorrelatedRequiredProbeTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftGroups = {1, 1, 2, 2, 3};
    TVector<ui64> leftKeys = {10, 20, 10, 30, 10};

    TVector<ui64> rightGroups = {1, 1, 2};
    TVector<std::optional<ui64>> rightKeys = {10, std::nullopt, 30};

    TVector<std::optional<bool>> expectedMarks = {true, std::nullopt, false, true, false};

    td.Left = ConvertVectorsToTuples(setup, leftGroups, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightGroups);
    td.Result = ConvertVectorsToTuples(setup, leftGroups, leftKeys, expectedMarks);
    td.LeftKeyColmns = {1, 0};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});
    return td;
}

TJoinTestData MarkJoinCorrelatedEqualNullsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<std::optional<ui64>> leftGroups = {std::nullopt, std::nullopt, 1, std::nullopt, 2};
    TVector<std::optional<TString>> leftKeys = {"x", "y", "z", std::nullopt, std::nullopt};

    TVector<std::optional<ui64>> rightGroups = {std::nullopt, 1};
    TVector<std::optional<TString>> rightKeys = {"x", std::nullopt};

    const std::optional<bool> unknown = std::nullopt;
    TVector<std::optional<bool>> expectedMarks = {true, false, unknown, unknown, false};

    td.Left = ConvertVectorsToTuples(setup, leftGroups, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightGroups, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftGroups, leftKeys, expectedMarks);
    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    td.JoinSettings.EqualNullsKeys = {0};
    AsMarkJoin(td, {1});
    return td;
}

TJoinTestData MarkJoinBigStringGroupsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    const TString longPrefix(300, 'p');
    TVector<TString> leftGroups = {longPrefix + "a", longPrefix + "a", longPrefix + "b", longPrefix + "c"};
    TVector<std::optional<ui64>> leftKeys = {1, 2, 2, 3};

    TVector<TString> rightGroups = {longPrefix + "a", longPrefix + "b", longPrefix + "b"};
    TVector<std::optional<ui64>> rightKeys = {1, 5, std::nullopt};

    const std::optional<bool> unknown = std::nullopt;
    TVector<std::optional<bool>> expectedMarks = {true, false, unknown, false};

    td.Left = ConvertVectorsToTuples(setup, leftGroups, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightGroups, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftGroups, leftKeys, expectedMarks);
    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {1});
    return td;
}

TJoinTestData MarkJoinSpillingTestData(bool rightHasNull = false) {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 200000;
    TVector<std::optional<ui64>> leftKeys(leftSize);
    TVector<ui64> leftValues(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        if (i % 10 != 9) {
            leftKeys[i] = i;
        }
        leftValues[i] = i * 3;
    }

    constexpr int rightSize = 100000;
    TVector<std::optional<ui64>> rightKeys(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightKeys[i] = 2 * i;
    }
    const ui64 maxRightKey = 2 * (rightSize - 1);
    if (rightHasNull) {
        rightKeys.push_back(std::nullopt);
    }

    TVector<std::optional<bool>> expectedMarks(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        if (leftKeys[i]) {
            const bool found = *leftKeys[i] % 2 == 0 && *leftKeys[i] <= maxRightKey;
            if (found || !rightHasNull) {
                expectedMarks[i] = found;
            }
        }
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, leftKeys, leftValues, expectedMarks);
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * static_cast<ui64>(0.3 * leftSize);
    td.JoinMemoryConstraint = joinMemory;
    return td;
}

TJoinTestData MarkJoinCorrelatedSpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr ui64 leftGroupsNum = 4000;
    constexpr ui64 rightGroupsNum = 3000;
    constexpr int rightSize = 100000;
    const auto groupHasNull = [](ui64 group) {
        return group < rightGroupsNum && group % 5 == 0;
    };

    TVector<std::optional<ui64>> rightKeys;
    TVector<ui64> rightGroups;
    for (int i = 0; i < rightSize; ++i) {
        rightKeys.push_back(i);
        rightGroups.push_back(i % rightGroupsNum);
    }
    for (ui64 group = 0; group < rightGroupsNum; ++group) {
        if (groupHasNull(group)) {
            rightKeys.push_back(std::nullopt);
            rightGroups.push_back(group);
        }
    }

    constexpr int leftSize = 200000;
    TVector<ui64> leftValues(leftSize);
    TVector<ui64> leftGroups(leftSize);
    TVector<std::optional<ui64>> leftKeys(leftSize);
    TVector<std::optional<bool>> expectedMarks(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        const ui64 group = i % leftGroupsNum;
        leftValues[i] = i * 3;
        leftGroups[i] = group;
        if (i % 10 != 9) {
            leftKeys[i] = i;
        }
        const bool groupExists = group < rightGroupsNum;
        if (leftKeys[i] && *leftKeys[i] < rightSize && *leftKeys[i] % rightGroupsNum == group) {
            expectedMarks[i] = true;
        } else if (groupExists && (!leftKeys[i] || groupHasNull(group))) {
            expectedMarks[i] = std::nullopt;
        } else {
            expectedMarks[i] = false;
        }
    }

    td.Left = ConvertVectorsToTuples(setup, leftValues, leftGroups, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightGroups);
    td.Result = ConvertVectorsToTuples(setup, leftValues, leftGroups, leftKeys, expectedMarks);
    td.LeftKeyColmns = {2, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0});

    constexpr int packedTupleSize = 3 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * static_cast<ui64>(0.3 * leftSize);
    td.JoinMemoryConstraint = joinMemory;
    return td;
}

using TMarkKeyRow = TVector<std::optional<ui64>>;

std::optional<bool> ReferenceMark(const TMarkKeyRow& probe, const TVector<const TMarkKeyRow*>& group,
                                  const TVector<ui32>& markKeys) {
    bool unknown = false;
    for (const TMarkKeyRow* build : group) {
        bool rowFalse = false;
        bool rowUnknown = false;
        for (ui32 key : markKeys) {
            if (!probe[key] || !(*build)[key]) {
                rowUnknown = true;
            } else if (*probe[key] != *(*build)[key]) {
                rowFalse = true;
            }
        }
        if (rowFalse) {
            continue;
        }
        if (!rowUnknown) {
            return true;
        }
        unknown = true;
    }
    return unknown ? std::nullopt : std::optional<bool>(false);
}

TVector<std::optional<bool>> ReferenceMarks(const TVector<TMarkKeyRow>& probe, const TVector<TMarkKeyRow>& build,
                                            const TVector<ui32>& markKeys, const TVector<ui32>& equalNullsKeys) {
    const auto isMark = [&](ui32 key) {
        return std::find(markKeys.begin(), markKeys.end(), key) != markKeys.end();
    };
    const auto isEqualNulls = [&](ui32 key) {
        return std::find(equalNullsKeys.begin(), equalNullsKeys.end(), key) != equalNullsKeys.end();
    };
    const auto groupOf = [&](const TMarkKeyRow& row) -> std::optional<TMarkKeyRow> {
        TMarkKeyRow group;
        for (ui32 key = 0; key < row.size(); ++key) {
            if (isMark(key)) {
                continue;
            }
            if (!row[key] && !isEqualNulls(key)) {
                return std::nullopt;
            }
            group.push_back(row[key]);
        }
        return group;
    };
    std::map<TMarkKeyRow, TVector<const TMarkKeyRow*>> groups;
    for (const auto& row : build) {
        if (auto group = groupOf(row)) {
            groups[*group].push_back(&row);
        }
    }
    TVector<std::optional<bool>> marks;
    for (const auto& row : probe) {
        const auto group = groupOf(row);
        const auto it = group ? groups.find(*group) : groups.end();
        marks.push_back(it == groups.end() ? std::optional<bool>(false) : ReferenceMark(row, it->second, markKeys));
    }
    return marks;
}

TJoinTestData MarkJoinMultiKeyTestData(bool rightHasNull) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftIds = {1, 2, 3, 4, 5, 6, 7};
    TVector<std::optional<ui64>> leftA = {1, 1, std::nullopt, 9, 1, std::nullopt, 3};
    TVector<std::optional<ui64>> leftB = {2, std::nullopt, 7, std::nullopt, 7, std::nullopt, 9};
    TVector<std::optional<ui64>> rightC = {1, 5};
    TVector<std::optional<ui64>> rightD = {2, 7};
    if (rightHasNull) {
        rightC.push_back(3);
        rightD.push_back(std::nullopt);
    }

    const std::optional<bool> unknown = std::nullopt;
    TVector<std::optional<bool>> expectedMarks = {true, unknown, unknown, false, false, unknown,
                                                  rightHasNull ? unknown : std::optional<bool>(false)};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftA, leftB);
    td.Right = ConvertVectorsToTuples(setup, rightC, rightD);
    td.Result = ConvertVectorsToTuples(setup, leftIds, leftA, leftB, expectedMarks);
    td.LeftKeyColmns = {1, 2};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    AsMarkJoin(td, {0, 1});
    return td;
}

struct TMarkJoinRandomCase {
    int LeftRows = 0;
    int RightRows = 0;
    ui64 Groups = 0;
    ui64 Values = 0;
    int NullPercent = 0;
    bool EqualNullsGroup = false;
    bool TwoMarks = false;
    bool Spilling = false;
};

TJoinTestData MarkJoinRandomTestData(const TMarkJoinRandomCase& testCase) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    ui64 state = 0x9E3779B97F4A7C15ull;
    const auto next = [&]() {
        state = state * 6364136223846793005ull + 1442695040888963407ull;
        return state >> 33;
    };
    const auto value = [&](ui64 range) -> std::optional<ui64> {
        if (static_cast<int>(next() % 100) < testCase.NullPercent) {
            return std::nullopt;
        }
        return next() % range;
    };
    const bool correlated = testCase.Groups > 0;
    const bool twoMarks = !correlated || testCase.TwoMarks;
    const auto makeRows = [&](int count) {
        TVector<TMarkKeyRow> rows;
        for (int i = 0; i < count; ++i) {
            TMarkKeyRow row;
            row.push_back(correlated ? value(testCase.Groups) : value(testCase.Values));
            row.push_back(value(testCase.Values));
            if (correlated && twoMarks) {
                row.push_back(value(testCase.Values));
            }
            rows.push_back(std::move(row));
        }
        return rows;
    };
    const TVector<TMarkKeyRow> left = makeRows(testCase.LeftRows);
    const TVector<TMarkKeyRow> right = makeRows(testCase.RightRows);
    TVector<ui32> markKeys = correlated ? TVector<ui32>{1} : TVector<ui32>{0, 1};
    if (correlated && twoMarks) {
        markKeys = {1, 2};
    }
    const TVector<ui32> equalNullsKeys = testCase.EqualNullsGroup ? TVector<ui32>{0} : TVector<ui32>{};
    const auto expectedMarks = ReferenceMarks(left, right, markKeys, equalNullsKeys);

    const auto column = [](const TVector<TMarkKeyRow>& rows, ui32 index) {
        TVector<std::optional<ui64>> values;
        for (const auto& row : rows) {
            values.push_back(row[index]);
        }
        return values;
    };
    TVector<ui64> leftIds(testCase.LeftRows);
    std::iota(leftIds.begin(), leftIds.end(), 0);
    if (correlated && twoMarks) {
        td.Left = ConvertVectorsToTuples(setup, leftIds, column(left, 0), column(left, 1), column(left, 2));
        td.Right = ConvertVectorsToTuples(setup, column(right, 0), column(right, 1), column(right, 2));
        td.Result = ConvertVectorsToTuples(setup, leftIds, column(left, 0), column(left, 1), column(left, 2),
                                           expectedMarks);
        td.LeftKeyColmns = {1, 2, 3};
        td.RightKeyColmns = {0, 1, 2};
        td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                      {3, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    } else {
        td.Left = ConvertVectorsToTuples(setup, leftIds, column(left, 0), column(left, 1));
        td.Right = ConvertVectorsToTuples(setup, column(right, 0), column(right, 1));
        td.Result = ConvertVectorsToTuples(setup, leftIds, column(left, 0), column(left, 1), expectedMarks);
        td.LeftKeyColmns = {1, 2};
        td.RightKeyColmns = {0, 1};
        td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    }
    td.JoinSettings.EqualNullsKeys = equalNullsKeys;
    AsMarkJoin(td, markKeys);
    if (testCase.Spilling) {
        td.JoinMemoryConstraint = 1_MB;
        td.ExpectsSpilling = true;
    }
    return td;
}

TMarkJoinRandomCase MarkJoinCorrelatedCase(bool spilling, bool twoMarks = false) {
    return {.LeftRows = 20000, .RightRows = 8000, .Groups = 500, .Values = 40, .NullPercent = 15,
            .TwoMarks = twoMarks, .Spilling = spilling};
}

TMarkJoinRandomCase MarkJoinBigGroupsCase(bool spilling, bool twoMarks = false) {
    return {.LeftRows = 20000, .RightRows = 8000, .Groups = 3, .Values = 3000, .NullPercent = 5,
            .TwoMarks = twoMarks, .Spilling = spilling};
}

TMarkJoinRandomCase MarkJoinEqualNullsGroupCase(bool spilling, bool twoMarks = false) {
    return {.LeftRows = 10000, .RightRows = 4000, .Groups = 50, .Values = 30, .NullPercent = 20,
            .EqualNullsGroup = true, .TwoMarks = twoMarks, .Spilling = spilling};
}

TMarkJoinRandomCase MarkJoinUncorrelatedCase(bool spilling) {
    return {.LeftRows = 5000, .RightRows = 1500, .Values = 200, .NullPercent = 10, .Spilling = spilling};
}

TMarkJoinRandomCase MarkJoinBigUncorrelatedCase() {
    return {.LeftRows = 6000, .RightRows = 6000, .Values = 3000, .NullPercent = 10, .Spilling = true};
}

[[maybe_unused]] TJoinTestData RightOnlyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {2, 3, 4};
    TVector<TString> leftValues = {"b1", "c1", "d1"};

    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"a2", "b2", "c2"};

    TVector<ui64> expectedKeys = {1};
    TVector<TString> expectedValues = {"a2"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Kind = EJoinKind::RightOnly;
    td.Renames = TDqUserRenames{{0, EJoinSide::kRight}, {1, EJoinSide::kRight} };
    return td;
}

TJoinTestData InnerJoinRenamesTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<TString> leftValues = {"a1", "b1", "c1", "d1", "e1"};

    TVector<ui64> rightKeys = {2, 3, 4, 5, 6};
    TVector<TString> rightValues = {"b2", "c2", "d2", "e2", "f2"};

    TVector<ui64> expectedKeysLeft = {2, 3, 4, 5};
    TVector<TString> expectedValuesLeft = {"b1", "c1", "d1", "e1"};
    TVector<ui64> expectedKeysRight = {2, 3, 4, 5};
    TVector<TString> expectedValuesRight = {"b2", "c2", "d2", "e2"};
    td.Renames = {{1, EJoinSide::kRight}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {0, EJoinSide::kLeft},
                  {0, EJoinSide::kLeft}};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedValuesRight, expectedValuesLeft, expectedKeysRight,
                                       expectedKeysLeft, expectedKeysLeft);
    td.Kind = EJoinKind::Inner;
    return td;
}

// INNER on join column: left key is Uint64, right key is Optional<Uint64>. A NULL on the right must not match
// a non-null left key (same row position does not imply match).
TJoinTestData InnerJoinIntAndOptionalIntKeyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2, 3};
    TVector<ui64> leftKeys = {10, 20, 30};

    TVector<ui64> rightIds = {1, 2, 3};
    TVector<std::optional<ui64>> rightKeys = {10, std::nullopt, 30};

    TVector<ui64> expLeftIds = {1, 3};
    TVector<ui64> expLeftKeys = {10, 30};
    TVector<ui64> expRightIds = {1, 3};
    TVector<std::optional<ui64>> expRightKeys = {10, 30};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    return td;
}

// INNER with EqualNulls: NULL keys match each other (IS NOT DISTINCT FROM).
TJoinTestData InnerJoinEqualNullsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2, 3};
    TVector<std::optional<ui64>> leftKeys = {10, std::nullopt, 30};

    TVector<ui64> rightIds = {1, 2, 3};
    TVector<std::optional<ui64>> rightKeys = {10, std::nullopt, 40};

    TVector<ui64> expLeftIds = {1, 2};
    TVector<std::optional<ui64>> expLeftKeys = {10, std::nullopt};
    TVector<ui64> expRightIds = {1, 2};
    TVector<std::optional<ui64>> expRightKeys = {10, std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.EqualNullsKeys = {0};
    return td;
}

TJoinTestData InnerJoinEqualNullsAfterTupleKeyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    TType* ui64Type = pb.NewDataType(NUdf::TDataType<ui64>::Id);
    TType* tupleType = pb.NewTupleType({ui64Type, ui64Type});
    TType* optionalType = pb.NewOptionalType(ui64Type);

    const auto tuple = [&](ui64 first, ui64 second) {
        return pb.NewTuple({pb.NewDataLiteral<ui64>(first), pb.NewDataLiteral<ui64>(second)});
    };
    const auto opt = [&](std::optional<ui64> key) {
        return key ? pb.NewOptional(pb.NewDataLiteral<ui64>(*key)) : pb.NewEmptyOptional(optionalType);
    };
    const auto makeList = [&](TType* rowType, TRuntimeNode::TList items) {
        const auto list = pb.NewList(rowType, items);
        return TypeAndValue{list.GetStaticType(), setup.BuildGraph(list)->GetValue()};
    };

    const auto rowType = pb.NewTupleType({tupleType, optionalType});
    td.Left = makeList(rowType, {
        pb.NewTuple({tuple(1, 2), opt(std::nullopt)}),
        pb.NewTuple({tuple(1, 2), opt(5)}),
        pb.NewTuple({tuple(3, 4), opt(7)}),
    });
    td.Right = makeList(rowType, {
        pb.NewTuple({tuple(1, 2), opt(std::nullopt)}),
        pb.NewTuple({tuple(1, 3), opt(std::nullopt)}),
        pb.NewTuple({tuple(3, 4), opt(7)}),
    });
    td.Result = makeList(pb.NewTupleType({tupleType, optionalType, tupleType, optionalType}), {
        pb.NewTuple({tuple(1, 2), opt(std::nullopt), tuple(1, 2), opt(std::nullopt)}),
        pb.NewTuple({tuple(3, 4), opt(7), tuple(3, 4), opt(7)}),
    });

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.EqualNullsKeys = {1};
    return td;
}
TJoinTestData InnerJoinEqualNullsNullVsZeroTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2};
    TVector<std::optional<ui64>> leftKeys = {std::nullopt, 0};

    TVector<ui64> rightIds = {1, 2};
    TVector<std::optional<ui64>> rightKeys = {0, std::nullopt};

    TVector<ui64> expLeftIds = {1, 2};
    TVector<std::optional<ui64>> expLeftKeys = {std::nullopt, 0};
    TVector<ui64> expRightIds = {2, 1};
    TVector<std::optional<ui64>> expRightKeys = {std::nullopt, 0};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.EqualNullsKeys = {0};
    return td;
}

// Composite key: (1, NULL) matches (1, NULL) and does not match (1, 0).
TJoinTestData InnerJoinEqualNullsCompositeKeyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2, 3};
    TVector<ui64> leftKey0 = {1, 1, 2};
    TVector<std::optional<ui64>> leftKey1 = {std::nullopt, 0, std::nullopt};

    TVector<ui64> rightIds = {1, 2, 3};
    TVector<ui64> rightKey0 = {1, 1, 2};
    TVector<std::optional<ui64>> rightKey1 = {std::nullopt, 0, 0};

    TVector<ui64> expLeftIds = {1, 2};
    TVector<ui64> expLeftKey0 = {1, 1};
    TVector<std::optional<ui64>> expLeftKey1 = {std::nullopt, 0};
    TVector<ui64> expRightIds = {1, 2};
    TVector<ui64> expRightKey0 = {1, 1};
    TVector<std::optional<ui64>> expRightKey1 = {std::nullopt, 0};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKey0, leftKey1);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKey0, rightKey1);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKey0, expLeftKey1,
                                       expRightIds, expRightKey0, expRightKey1);

    td.LeftKeyColmns = {1, 2};
    td.RightKeyColmns = {1, 2};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}, {2, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.EqualNullsKeys = {0, 1};
    return td;
}

TJoinTestData LeftJoinEqualNullsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2};
    TVector<std::optional<ui64>> leftKeys = {10, std::nullopt};

    TVector<ui64> rightIds = {1, 2};
    TVector<std::optional<ui64>> rightKeys = {std::nullopt, 20};

    TVector<ui64> expLeftIds = {1, 2};
    TVector<std::optional<ui64>> expLeftKeys = {10, std::nullopt};
    TVector<std::optional<ui64>> expRightIds = {std::nullopt, 1};
    TVector<std::optional<ui64>> expRightKeys = {std::nullopt, std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Left;
    td.JoinSettings.EqualNullsKeys = {0};
    return td;
}

// Only the second join key allows NULL == NULL. (NULL, 1) must not match (NULL, 1).
TJoinTestData InnerJoinEqualNullsSecondKeyOnlyTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<std::optional<ui64>> leftKey0 = {1, std::nullopt, 2};
    TVector<std::optional<ui64>> leftKey1 = {std::nullopt, 1, 2};
    TVector<std::optional<ui64>> rightKey0 = {1, std::nullopt, 3};
    TVector<std::optional<ui64>> rightKey1 = {std::nullopt, 1, 3};

    TVector<std::optional<ui64>> expLeftKey0 = {1};
    TVector<std::optional<ui64>> expLeftKey1 = {std::nullopt};
    TVector<std::optional<ui64>> expRightKey0 = {1};
    TVector<std::optional<ui64>> expRightKey1 = {std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftKey0, leftKey1);
    td.Right = ConvertVectorsToTuples(setup, rightKey0, rightKey1);
    td.Result = ConvertVectorsToTuples(setup, expLeftKey0, expLeftKey1, expRightKey0, expRightKey1);

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {0, 1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.EqualNullsKeys = {1};
    return td;
}

TJoinTestData InnerJoinEqualNullsSecondKeyOnlyLeftIsBuildTestData() {
    auto td = InnerJoinEqualNullsSecondKeyOnlyTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData InnerJoinEqualNullsAfterTupleKeyLeftIsBuildTestData() {
    auto td = InnerJoinEqualNullsAfterTupleKeyTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

// Without EqualNullsKeys, NULL keys are allowed in the input but never match.
TJoinTestData NarrowNullBuildKeysTestData(EJoinKind kind, NMiniKQL::EBuildSide buildSide, bool allNullBuild) {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<std::optional<ui32>> leftKeys = {1, std::nullopt, 2, std::nullopt};
    TVector<std::optional<ui32>> rightKeys = allNullBuild
        ? TVector<std::optional<ui32>>{std::nullopt, std::nullopt}
        : TVector<std::optional<ui32>>{std::nullopt, 1, std::nullopt, 3};

    if (buildSide == NMiniKQL::EBuildSide::Left && allNullBuild) {
        std::swap(leftKeys, rightKeys);
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightKeys);
    td.LeftKeyColmns = {0};
    td.RightKeyColmns = {0};
    td.Kind = kind;
    td.JoinSettings.BuildSide = buildSide;

    if (kind == EJoinKind::LeftSemi || kind == EJoinKind::LeftOnly) {
        TVector<std::optional<ui32>> exp;
        for (const auto& lk : leftKeys) {
            bool matched = lk.has_value() && std::find(rightKeys.begin(), rightKeys.end(), lk) != rightKeys.end();
            if ((kind == EJoinKind::LeftSemi) == matched) {
                exp.push_back(lk);
            }
        }
        td.Result = ConvertVectorsToTuples(setup, exp);
        td.Renames = {{0, EJoinSide::kLeft}};
    } else {
        TVector<std::optional<ui32>> expL;
        TVector<std::optional<ui32>> expR;
        for (const auto& lk : leftKeys) {
            bool matched = false;
            for (const auto& rk : rightKeys) {
                if (lk.has_value() && rk.has_value() && *lk == *rk) {
                    expL.push_back(lk);
                    expR.push_back(rk);
                    matched = true;
                }
            }
            if (!matched && kind == EJoinKind::Left) {
                expL.push_back(lk);
                expR.push_back(std::nullopt);
            }
        }
        td.Result = ConvertVectorsToTuples(setup, expL, expR);
        td.Renames = {{0, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    }
    return td;
}

TJoinTestData InnerJoinNullKeysDoNotMatchByDefaultTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftIds = {1, 2};
    TVector<std::optional<ui64>> leftKeys = {10, std::nullopt};
    TVector<ui64> rightIds = {1, 2};
    TVector<std::optional<ui64>> rightKeys = {10, std::nullopt};

    TVector<ui64> expLeftIds = {1};
    TVector<std::optional<ui64>> expLeftKeys = {10};
    TVector<ui64> expRightIds = {1};
    TVector<std::optional<ui64>> expRightKeys = {10};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData CompositeNullTupleKeyTestData(EJoinKind kind, bool optionalOuter, bool leftIsBuild, bool equalNulls = false) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    TType* idType = pb.NewDataType(NUdf::TDataType<i32>::Id);
    TType* optInt = pb.NewOptionalType(idType);
    TType* tupleType = pb.NewTupleType({optInt, optInt});
    TType* keyType = optionalOuter ? pb.NewOptionalType(tupleType) : tupleType;
    const auto optI32 = [&](std::optional<i32> v) {
        return v ? pb.NewOptional(pb.NewDataLiteral<i32>(*v)) : pb.NewEmptyOptional(optInt);
    };
    const auto key = [&](std::optional<i32> x, std::optional<i32> y) {
        auto tuple = pb.NewTuple({optI32(x), optI32(y)});
        return optionalOuter ? pb.NewOptional(tuple) : tuple;
    };
    const auto makeList = [&](TType* rowType, TRuntimeNode::TList items) {
        const auto list = pb.NewList(rowType, items);
        return TypeAndValue{list.GetStaticType(), setup.BuildGraph(list)->GetValue()};
    };

    TRuntimeNode::TList leftRows = {
        pb.NewTuple({optI32(std::nullopt), key(10, 0)}),
        pb.NewTuple({optI32(2), key(std::nullopt, 2)}),
        pb.NewTuple({optI32(3), key(30, 3)}),
    };
    TRuntimeNode::TList rightRows = {
        pb.NewTuple({pb.NewDataLiteral<i32>(-1), key(10, 0)}),
        pb.NewTuple({pb.NewDataLiteral<i32>(-2), key(std::nullopt, 2)}),
        pb.NewTuple({pb.NewDataLiteral<i32>(-3), key(10, std::nullopt)}),
        pb.NewTuple({pb.NewDataLiteral<i32>(-5), key(std::nullopt, 3)}),
    };
    if (optionalOuter) {
        leftRows.push_back(pb.NewTuple({optI32(4), pb.NewEmptyOptional(keyType)}));
        rightRows.push_back(pb.NewTuple({pb.NewDataLiteral<i32>(-4), pb.NewEmptyOptional(keyType)}));
    }

    td.Left = makeList(pb.NewTupleType({optInt, keyType}), std::move(leftRows));
    td.Right = makeList(pb.NewTupleType({idType, keyType}), std::move(rightRows));

    if (kind == EJoinKind::Inner) {
        TRuntimeNode::TList rows = {
            pb.NewTuple({optI32(std::nullopt), key(10, 0), pb.NewDataLiteral<i32>(-1), key(10, 0)}),
        };
        if (equalNulls) {
            td.JoinSettings.EqualNullsKeys = {0};
            rows.push_back(pb.NewTuple({optI32(2), key(std::nullopt, 2), pb.NewDataLiteral<i32>(-2), key(std::nullopt, 2)}));
            if (optionalOuter) {
                const auto nullKey = pb.NewEmptyOptional(keyType);
                rows.push_back(pb.NewTuple({optI32(4), nullKey, pb.NewDataLiteral<i32>(-4), nullKey}));
            }
        }
        td.Result = makeList(pb.NewTupleType({optInt, keyType, idType, keyType}), std::move(rows));
    } else {
        auto* rightKeyType = pb.NewOptionalType(tupleType);
        const auto rightKey = optionalOuter ? key(10, 0) : pb.NewOptional(key(10, 0));
        const auto nullKey = pb.NewEmptyOptional(rightKeyType);
        TRuntimeNode::TList rows = {
            pb.NewTuple({optI32(std::nullopt), key(10, 0), optI32(-1), rightKey}),
            pb.NewTuple({optI32(2), key(std::nullopt, 2), optI32(std::nullopt), nullKey}),
            pb.NewTuple({optI32(3), key(30, 3), optI32(std::nullopt), nullKey}),
        };
        if (optionalOuter) {
            rows.push_back(pb.NewTuple({optI32(4), nullKey, optI32(std::nullopt), nullKey}));
        }
        td.Result = makeList(pb.NewTupleType({optInt, keyType, optInt, rightKeyType}), std::move(rows));
    }

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = kind;
    td.JoinSettings.BuildSide = leftIsBuild ? NMiniKQL::EBuildSide::Left : NMiniKQL::EBuildSide::Right;
    return td;
}

// -0.0 matches +0.0 and any NaN matches any NaN, as EquateFloats does; -inf still differs from +inf.
TJoinTestData InnerJoinDoubleKeysTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    const double nanWithPayload = std::bit_cast<double>(ui64{0x7ff8000000000001ull});
    const double negativeNan = std::bit_cast<double>(ui64{0xfff8000000001234ull});
    const double inf = std::numeric_limits<double>::infinity();

    TVector<ui64> leftIds = {1, 2, 3, 4, 5};
    TVector<double> leftKeys = {-0.0, nanWithPayload, 1.5, -inf, 2.5};
    TVector<ui64> rightIds = {10, 20, 30, 40, 50};
    TVector<double> rightKeys = {0.0, negativeNan, 1.5, inf, -2.5};

    TVector<ui64> expLeftIds = {1, 2, 3};
    TVector<double> expLeftKeys = {-0.0, nanWithPayload, 1.5};
    TVector<ui64> expRightIds = {10, 20, 30};
    TVector<double> expRightKeys = {0.0, negativeNan, 1.5};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftKeys, expRightIds, expRightKeys);

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    return td;
}

// Float key next to an integer key, so the key is compared by memcmp rather than as a single word
TJoinTestData InnerJoinOptionalFloatAndIntKeysTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    const float nan = std::numeric_limits<float>::quiet_NaN();
    const float negativeNan = std::bit_cast<float>(ui32{0xffc01234u});

    TVector<ui64> leftIds = {1, 2, 3, 4};
    TVector<std::optional<float>> leftFloatKeys = {-0.0f, nan, std::nullopt, 0.0f};
    TVector<ui64> leftIntKeys = {7, 7, 7, 8};
    TVector<ui64> rightIds = {1, 2, 3, 4};
    TVector<std::optional<float>> rightFloatKeys = {0.0f, negativeNan, std::nullopt, -0.0f};
    TVector<ui64> rightIntKeys = {7, 7, 7, 7};

    TVector<ui64> expLeftIds = {1, 1, 2};
    TVector<std::optional<float>> expLeftFloatKeys = {-0.0f, -0.0f, nan};
    TVector<ui64> expLeftIntKeys = {7, 7, 7};
    TVector<ui64> expRightIds = {1, 4, 2};
    TVector<std::optional<float>> expRightFloatKeys = {0.0f, -0.0f, negativeNan};
    TVector<ui64> expRightIntKeys = {7, 7, 7};

    td.Left = ConvertVectorsToTuples(setup, leftIds, leftFloatKeys, leftIntKeys);
    td.Right = ConvertVectorsToTuples(setup, rightIds, rightFloatKeys, rightIntKeys);
    td.Result = ConvertVectorsToTuples(setup, expLeftIds, expLeftFloatKeys, expLeftIntKeys,
                                       expRightIds, expRightFloatKeys, expRightIntKeys);

    td.LeftKeyColmns = {1, 2};
    td.RightKeyColmns = {1, 2};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}, {2, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData SwappedKeyColumnsInnerTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftCol0 = {10, 20, 30};
    TVector<ui64> leftCol1 = {100, 200, 300};
    TVector<TString> leftCol2 = {"a", "b", "c"};

    TVector<ui64> rightCol0 = {100, 200, 999};
    TVector<ui64> rightCol1 = {10, 20, 99};
    TVector<TString> rightCol2 = {"x", "y", "z"};

    TVector<ui64> expLeftCol0 = {10, 20};
    TVector<ui64> expLeftCol1 = {100, 200};
    TVector<TString> expLeftCol2 = {"a", "b"};
    TVector<ui64> expRightCol0 = {100, 200};
    TVector<ui64> expRightCol1 = {10, 20};
    TVector<TString> expRightCol2 = {"x", "y"};

    td.Left = ConvertVectorsToTuples(setup, leftCol0, leftCol1, leftCol2);
    td.Right = ConvertVectorsToTuples(setup, rightCol0, rightCol1, rightCol2);
    td.Result = ConvertVectorsToTuples(setup, expLeftCol0, expLeftCol1, expLeftCol2,
                                       expRightCol0, expRightCol1, expRightCol2);

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {1, 0};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                  {0, EJoinSide::kRight}, {1, EJoinSide::kRight}, {2, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData SwappedKeyColumnsLeftSemiTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftCol0 = {10, 20, 30};
    TVector<ui64> leftCol1 = {100, 200, 300};
    TVector<TString> leftCol2 = {"a", "b", "c"};

    TVector<ui64> rightCol0 = {100, 200, 999};
    TVector<ui64> rightCol1 = {10, 20, 99};

    TVector<ui64> expLeftCol0 = {10, 20};
    TVector<ui64> expLeftCol1 = {100, 200};
    TVector<TString> expLeftCol2 = {"a", "b"};

    td.Left = ConvertVectorsToTuples(setup, leftCol0, leftCol1, leftCol2);
    td.Right = ConvertVectorsToTuples(setup, rightCol0, rightCol1);
    td.Result = ConvertVectorsToTuples(setup, expLeftCol0, expLeftCol1, expLeftCol2);

    td.LeftKeyColmns = {0, 1};
    td.RightKeyColmns = {1, 0};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft}};
    td.Kind = EJoinKind::LeftSemi;
    return td;
}

[[maybe_unused]] TJoinTestData SwappedKeyColumnsLeftSemiTestDataLeftIsBuild() {
    auto td = SwappedKeyColumnsLeftSemiTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData SpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<ui64> leftValues = {13, 14, 15, 16, 17};
    constexpr int rightSize = 200000;
    TVector<ui64> rightKeys(rightSize);
    TVector<ui64> rightValues(rightSize);
    for (int index = 0; index < rightSize; ++index) {
        rightKeys[index] = 2 * index + 3;
        rightValues[index] = index;
    }

    TVector<ui64> expectedKeysLeft = {3, 5};
    TVector<ui64> expectedValuesLeft = {15, 17};
    TVector<ui64> expectedKeysRight = {3, 5};
    TVector<ui64> expectedValuesRight = {0, 1};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    constexpr int packedTupleSize = 2 * 8 + 5;
    constexpr ui64 joinMemory = packedTupleSize * (0.5 * rightSize);
    [[maybe_unused]] constexpr ui64 rightSizeBytes = rightSize * packedTupleSize;
    td.JoinMemoryConstraint = joinMemory;
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData FinalDumpSpillingTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int rows = 50000;
    TVector<ui64> leftKeys(rows, 1);
    TVector<ui64> leftValues(rows);
    TVector<ui64> rightKeys(rows, 1);
    TVector<ui64> rightValues(rows);
    std::iota(leftValues.begin(), leftValues.end(), 0);
    std::iota(rightValues.begin(), rightValues.end(), 0);

    TVector<ui64> empty;
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, empty, empty);
    td.Kind = EJoinKind::LeftOnly;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    return td;
}

TJoinTestData SmallStringsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<TString> leftKeys{"foobarbazfoobarbazfoobarbaz", "foobarbazfoobarbazfoobarbazfoo", "foobarbazfoobarbazfoobarbazfoobar"};
    TVector<TString> leftValues{"a1", "b1", "c1"};

    TVector<TString> rightKeys{"foobarbazfoobarbazfoobarbaz", "foobarbazfoobarbazfoobarbazfoo", "foobarbazfoobarbazfoobarbazfoobar"};
    TVector<TString> rightValues{"a2", "b2", "c2"};

    TVector<TString> expectedKeysLeft = leftKeys;
    TVector<TString> expectedValuesLeft = leftValues;
    TVector<TString> expectedKeysRight = rightKeys;
    TVector<TString> expectedValuesRight = rightValues;
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData BigStringsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 2000;
    TVector<ui64> leftKeys(leftSize);
    TVector<TString> leftValues(leftSize);
    for (int index = 0; index < leftSize; ++index) {
        leftKeys[index] = 2 * index + 3;
        leftValues[index] = TString(std::min(400 + index / 1000, index+1), static_cast<char>((index+1)%10+'a'));
    }
    constexpr int rightSize = 200;
    TVector<ui64> rightKeys(rightSize);
    TVector<TString> rightValues(rightSize);
    for (int index = 0; index < rightSize; ++index) {
        rightKeys[index] = 2 * index + 3;
        rightValues[index] = TString(std::min(400 + index / 1000, index+1), static_cast<char>((index+1)%10+'a'));
    }

    TVector<ui64> expectedKeysLeft = rightKeys;
    TVector<TString> expectedValuesLeft = rightValues;
    TVector<ui64> expectedKeysRight = rightKeys;
    TVector<TString> expectedValuesRight = rightValues;
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    td.Kind = EJoinKind::Inner;
    return td;
}

constexpr int HighFanoutBuildRows = 25000;
constexpr int HighFanoutValueSize = 512;

TJoinTestData HighFanoutInnerJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1};
    TVector<TString> leftValues = {TString(HighFanoutValueSize, 'P')};
    TVector<ui64> rightKeys(HighFanoutBuildRows, 1);
    TVector<TString> rightValues(HighFanoutBuildRows);
    for (int i = 0; i < HighFanoutBuildRows; ++i) {
        rightValues[i] = TString(HighFanoutValueSize, 'a' + (i % 26));
    }

    TVector<ui64> expectedKeysLeft(HighFanoutBuildRows, 1);
    TVector<TString> expectedValuesLeft(HighFanoutBuildRows, leftValues[0]);

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, rightKeys, rightValues);
    td.Kind = EJoinKind::Inner;
    return td;
}

// The next two share the same shape - one probe row matching every build row - and differ only in
// how wide a row is, so the byte budget is the only thing deciding how many rows a block holds.
constexpr int NarrowRowsFanout = 40000;

TJoinTestData NarrowRowsHighFanoutTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1};
    TVector<ui64> leftValues = {7};
    TVector<ui64> rightKeys(NarrowRowsFanout, 1);
    TVector<ui64> rightValues(NarrowRowsFanout);
    for (int i = 0; i < NarrowRowsFanout; ++i) {
        rightValues[i] = i;
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Kind = EJoinKind::Inner;
    return td;
}

constexpr int WideRowsFanout = 300;
constexpr int WideRowsValueSize = 4096;

TJoinTestData WideRowsHighFanoutTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1};
    TVector<TString> leftValues = {TString(WideRowsValueSize, 'P')};
    TVector<ui64> rightKeys(WideRowsFanout, 1);
    TVector<TString> rightValues(WideRowsFanout);
    for (int i = 0; i < WideRowsFanout; ++i) {
        rightValues[i] = TString(WideRowsValueSize, 'a' + (i % 26));
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData OutputBufferBoundedTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = 200;
    constexpr int rightSize = 200;
    constexpr int valueSize = 512;

    TVector<ui64> leftKeys(leftSize, 1);
    TVector<TString> leftValues(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        leftValues[i] = TString(valueSize, 'A' + (i % 26));
    }

    TVector<ui64> rightKeys(rightSize, 1);
    TVector<TString> rightValues(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightValues[i] = TString(valueSize, 'a' + (i % 26));
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Kind = EJoinKind::Inner;
    return td;
}

constexpr int OutputBufferBoundedLeftIsBuildRows = 50000;

// Left is hashed, so every preserved row is emitted by the post-probe scan of the build table
// rather than by the probe loop. That scan has its own batching, which this data exercises.
TJoinTestData OutputBufferBoundedLeftIsBuildTestData(EJoinKind kind) {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int leftSize = OutputBufferBoundedLeftIsBuildRows;
    TVector<ui64> leftKeys(leftSize);
    TVector<ui64> leftValues(leftSize);
    for (int i = 0; i < leftSize; ++i) {
        leftKeys[i] = i;
        leftValues[i] = i * 3;
    }

    // LeftSemi keeps matched rows and LeftOnly keeps unmatched ones, so the right side either
    // matches everything or nothing; both cases must preserve all left rows
    const bool matchEverything = kind == EJoinKind::LeftSemi;
    const int rightSize = matchEverything ? leftSize : 100;
    TVector<ui64> rightKeys(rightSize);
    TVector<ui64> rightValues(rightSize);
    for (int i = 0; i < rightSize; ++i) {
        rightKeys[i] = matchEverything ? i : leftSize + i;
        rightValues[i] = i;
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Kind = kind;
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData ScalarPayloadInnerJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys = {1, 2, 3, 4, 5};
    TVector<ui64> leftValues = {100, 100, 100, 100, 100};

    TVector<ui64> rightKeys = {2, 3, 4, 5, 6};
    TVector<ui64> rightValues = {20, 30, 40, 50, 60};

    TVector<ui64> expectedKeysLeft = {2, 3, 4, 5};
    TVector<ui64> expectedValuesLeft = {100, 100, 100, 100};
    TVector<ui64> expectedKeysRight = {2, 3, 4, 5};
    TVector<ui64> expectedValuesRight = {20, 30, 40, 50};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);

    td.Kind = EJoinKind::Inner;
    td.ScalarizeLeftColumns = {1};
    return td;
}

TDqProgramBuilder::TJoinFilterLambda GreaterThanConstFilter(TDqSetup<false, true>* setup, ui32 column,
                                                                  ui64 value) {
    return [setup, column, value](TRuntimeNode::TList row) -> TRuntimeNode {
        auto& pb = setup->GetDqProgramBuilder();
        return pb.Coalesce(pb.Greater(row[column], pb.NewDataLiteral<ui64>(value)), pb.NewDataLiteral<bool>(false));
    };
}

TDqProgramBuilder::TJoinFilterLambda LessThanConstFilter(TDqSetup<false, true>* setup, ui32 column, ui64 value) {
    return [setup, column, value](TRuntimeNode::TList row) -> TRuntimeNode {
        auto& pb = setup->GetDqProgramBuilder();
        return pb.Coalesce(pb.Less(row[column], pb.NewDataLiteral<ui64>(value)), pb.NewDataLiteral<bool>(false));
    };
}

// right[column] > left[column]
TDqProgramBuilder::TJoinCommonFilterLambda RightGreaterThanLeftFilter(TDqSetup<false, true>* setup, ui32 column) {
    return [setup, column](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = setup->GetDqProgramBuilder();
        return pb.Coalesce(pb.Greater(right[column], left[column]), pb.NewDataLiteral<bool>(false));
    };
}

// left[column] > right[column]
TDqProgramBuilder::TJoinCommonFilterLambda LeftGreaterThanRightFilter(TDqSetup<false, true>* setup, ui32 column) {
    return [setup, column](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = setup->GetDqProgramBuilder();
        return pb.Coalesce(pb.Greater(left[column], right[column]), pb.NewDataLiteral<bool>(false));
    };
}

TJoinTestData FilterBaseInnerData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 30};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData LeftFilterInnerTestData() {
    auto td = FilterBaseInnerData();
    auto& setup = *td.Setup;
    TVector<ui64> expLeftKeys = {2, 3};
    TVector<ui64> expLeftVals = {20, 30};
    TVector<ui64> expRightKeys = {2, 3};
    TVector<ui64> expRightVals = {50, 60};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    // left[1] > 10 (drop 5)
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    return td;
}

TJoinTestData RightFilterInnerTestData() {
    auto td = FilterBaseInnerData();
    auto& setup = *td.Setup;
    TVector<ui64> expLeftKeys = {2, 3};
    TVector<ui64> expLeftVals = {20, 30};
    TVector<ui64> expRightKeys = {2, 3};
    TVector<ui64> expRightVals = {50, 60};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    // right[1] < 80 (drop 100)
    td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, 80);
    return td;
}

TJoinTestData CommonFilterInnerTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 60, 30};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    TVector<ui64> expLeftKeys = {1, 3};
    TVector<ui64> expLeftVals = {5, 30};
    TVector<ui64> expRightKeys = {1, 3};
    TVector<ui64> expRightVals = {100, 60};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    // right[1] > left[1]
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    return td;
}

TJoinTestData CommonFilterReversedInnerTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 60, 30};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    TVector<ui64> expLeftKeys = {2};
    TVector<ui64> expLeftVals = {60};
    TVector<ui64> expRightKeys = {2};
    TVector<ui64> expRightVals = {50};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    // left[1] > right[1]
    td.CommonFilter = LeftGreaterThanRightFilter(td.Setup.get(), 1);
    return td;
}

TJoinTestData AllFiltersInnerTestData() {
    auto td = FilterBaseInnerData();
    auto& setup = *td.Setup;
    TVector<ui64> expLeftKeys = {2, 3};
    TVector<ui64> expLeftVals = {20, 30};
    TVector<ui64> expRightKeys = {2, 3};
    TVector<ui64> expRightVals = {50, 60};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    // left[1] > 10
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    // right[1] < 80
    td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, 80);
    // right[1] > left[1]
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    return td;
}

TJoinTestData LeftJoinLeftFilterTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 30};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    TVector<ui64> expLeftKeys = {1, 2, 3};
    TVector<ui64> expLeftVals = {5, 20, 30};
    TVector<std::optional<ui64>> expRightKeys = {std::nullopt, 2, 3};
    TVector<std::optional<ui64>> expRightVals = {std::nullopt, 50, 60};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);

    td.Kind = EJoinKind::Left;
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    return td;
}

TJoinTestData LeftJoinCommonFilterTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<ui64> leftVals = {5, 60, 30, 7};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    TVector<ui64> expLeftKeys = {1, 2, 3, 4};
    TVector<ui64> expLeftVals = {5, 60, 30, 7};
    TVector<std::optional<ui64>> expRightKeys = {1, std::nullopt, 3, std::nullopt};
    TVector<std::optional<ui64>> expRightVals = {100, std::nullopt, 60, std::nullopt};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);

    td.Kind = EJoinKind::Left;
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    return td;
}

// The same inputs as LeftJoinCommonFilterTestData: keys 1 and 3 have a match that passes
// right[1] > left[1], key 2 has a match that the filter rejects, key 4 has no match at all.
TJoinTestData SemiOrOnlyCommonFilterBaseData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<ui64> leftVals = {5, 60, 30, 7};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    return td;
}

TJoinTestData LeftSemiCommonFilterTestData() {
    auto td = SemiOrOnlyCommonFilterBaseData();
    auto& setup = *td.Setup;
    TVector<ui64> expKeys = {1, 3};
    TVector<ui64> expVals = {5, 30};
    td.Result = ConvertVectorsToTuples(setup, expKeys, expVals);
    td.Kind = EJoinKind::LeftSemi;
    return td;
}

TJoinTestData LeftOnlyCommonFilterTestData() {
    auto td = SemiOrOnlyCommonFilterBaseData();
    auto& setup = *td.Setup;
    // Key 2 is emitted even though it has a match on the key: the filter rejects the only pair it
    // takes part in, so the row counts as unmatched.
    TVector<ui64> expKeys = {2, 4};
    TVector<ui64> expVals = {60, 7};
    td.Result = ConvertVectorsToTuples(setup, expKeys, expVals);
    td.Kind = EJoinKind::LeftOnly;
    return td;
}

// Key 1 has a match on the key, but the left row itself does not pass left[1] > 10.
TJoinTestData SemiOrOnlyLeftFilterBaseData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<ui64> leftVals = {5, 20, 30, 40};
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<ui64> rightVals = {100, 50, 60};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    return td;
}

TJoinTestData LeftSemiLeftFilterTestData() {
    auto td = SemiOrOnlyLeftFilterBaseData();
    auto& setup = *td.Setup;
    TVector<ui64> expKeys = {2, 3};
    TVector<ui64> expVals = {20, 30};
    td.Result = ConvertVectorsToTuples(setup, expKeys, expVals);
    td.Kind = EJoinKind::LeftSemi;
    return td;
}

TJoinTestData LeftOnlyLeftFilterTestData() {
    auto td = SemiOrOnlyLeftFilterBaseData();
    auto& setup = *td.Setup;
    TVector<ui64> expKeys = {1, 4};
    TVector<ui64> expVals = {5, 40};
    td.Result = ConvertVectorsToTuples(setup, expKeys, expVals);
    td.Kind = EJoinKind::LeftOnly;
    return td;
}

TJoinTestData LeftJoinLeftFilterTestDataLeftIsBuild() {
    auto td = LeftJoinLeftFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData LeftJoinCommonFilterTestDataLeftIsBuild() {
    auto td = LeftJoinCommonFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData LeftSemiLeftFilterTestDataLeftIsBuild() {
    auto td = LeftSemiLeftFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData LeftSemiCommonFilterTestDataLeftIsBuild() {
    auto td = LeftSemiCommonFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData LeftOnlyLeftFilterTestDataLeftIsBuild() {
    auto td = LeftOnlyLeftFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

TJoinTestData LeftOnlyCommonFilterTestDataLeftIsBuild() {
    auto td = LeftOnlyCommonFilterTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

void AsKeylessJoin(TJoinTestData& td, EJoinKind kind) {
    td.Kind = kind;
    td.LeftKeyColmns = {};
    td.RightKeyColmns = {};
}

void AsCrossJoin(TJoinTestData& td) {
    AsKeylessJoin(td, EJoinKind::Cross);
}

TJoinTestData KeylessJoinCommonFilterTestData(EJoinKind kind) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 100};
    TVector<ui64> rightKeys = {10, 20};
    TVector<ui64> rightVals = {10, 50};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    td.JoinSettings.BuildSide = EBuildSide::Right;
    AsKeylessJoin(td, kind);

    if (kind == EJoinKind::Inner) {
        TVector<ui64> expLeftKeys = {1, 1, 2};
        TVector<ui64> expLeftVals = {5, 5, 20};
        TVector<ui64> expRightKeys = {10, 20, 20};
        TVector<ui64> expRightVals = {10, 50, 50};
        td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    } else if (kind == EJoinKind::Left) {
        TVector<ui64> expLeftKeys = {1, 1, 2, 3};
        TVector<ui64> expLeftVals = {5, 5, 20, 100};
        TVector<std::optional<ui64>> expRightKeys = {10, 20, 20, std::nullopt};
        TVector<std::optional<ui64>> expRightVals = {10, 50, 50, std::nullopt};
        td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    } else {
        td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
        if (kind == EJoinKind::LeftSemi) {
            TVector<ui64> expLeftKeys = {1, 2};
            TVector<ui64> expLeftVals = {5, 20};
            td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals);
        } else {
            UNIT_ASSERT(kind == EJoinKind::LeftOnly);
            TVector<ui64> expLeftKeys = {3};
            TVector<ui64> expLeftVals = {100};
            td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals);
        }
    }
    return td;
}

TJoinTestData KeylessLeftJoinCommonFilterTestDataLeftIsBuild() {
    auto td = KeylessJoinCommonFilterTestData(EJoinKind::Left);
    td.JoinSettings.BuildSide = EBuildSide::Left;
    return td;
}

TJoinTestData KeylessLeftJoinEmptyRightTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2};
    TVector<ui64> leftVals = {5, 20};
    TVector<ui64> empty;
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, empty, empty);
    TVector<std::optional<ui64>> nulls(2, std::nullopt);
    td.Result = ConvertVectorsToTuples(setup, leftKeys, leftVals, nulls, nulls);
    AsKeylessJoin(td, EJoinKind::Left);
    return td;
}

TJoinTestData TrueCrossJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2};
    TVector<TString> leftValues = {"a", "b"};
    TVector<ui64> rightKeys = {10, 20, 30};
    TVector<TString> rightValues = {"x", "y", "z"};

    TVector<ui64> expectedKeysLeft = {1, 1, 1, 2, 2, 2};
    TVector<TString> expectedValuesLeft = {"a", "a", "a", "b", "b", "b"};
    TVector<ui64> expectedKeysRight = {10, 20, 30, 10, 20, 30};
    TVector<TString> expectedValuesRight = {"x", "y", "z", "x", "y", "z"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result =
        ConvertVectorsToTuples(setup, expectedKeysLeft, expectedValuesLeft, expectedKeysRight, expectedValuesRight);
    AsCrossJoin(td);
    return td;
}

TJoinTestData TrueKeylessInnerJoinTestData() {
    auto td = TrueCrossJoinTestData();
    td.Kind = EJoinKind::Inner;
    return td;
}

TJoinTestData EmptyLeftCrossJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> emptyKeys;
    TVector<TString> emptyValues;
    TVector<ui64> rightKeys = {1, 2, 3};
    TVector<TString> rightValues = {"x", "y", "z"};

    td.Left = ConvertVectorsToTuples(setup, emptyKeys, emptyValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, emptyKeys, emptyValues, emptyKeys, emptyValues);
    AsCrossJoin(td);
    return td;
}

TJoinTestData EmptyRightCrossJoinTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<TString> leftValues = {"a", "b", "c"};
    TVector<ui64> emptyKeys;
    TVector<TString> emptyValues;

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, emptyKeys, emptyValues);
    td.Result = ConvertVectorsToTuples(setup, emptyKeys, emptyValues, emptyKeys, emptyValues);
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinCommonFilterTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 30};
    TVector<ui64> rightKeys = {10, 20, 30};
    TVector<ui64> rightVals = {100, 50, 15};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    // Cartesian 3x3, keep pairs where right[1] > left[1]:
    // (1,5)x(10,100), (1,5)x(20,50), (1,5)x(30,15),
    // (2,20)x(10,100), (2,20)x(20,50),
    // (3,30)x(10,100), (3,30)x(20,50)
    TVector<ui64> expLeftKeys = {1, 1, 1, 2, 2, 3, 3};
    TVector<ui64> expLeftVals = {5, 5, 5, 20, 20, 30, 30};
    TVector<ui64> expRightKeys = {10, 20, 30, 10, 20, 10, 20};
    TVector<ui64> expRightVals = {100, 50, 15, 100, 50, 100, 50};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinLeftFilterTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 30};
    TVector<ui64> rightKeys = {10, 20};
    TVector<ui64> rightVals = {100, 50};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    // left[1] > 10 drops (1,5); remaining 2x2 cartesian
    TVector<ui64> expLeftKeys = {2, 2, 3, 3};
    TVector<ui64> expLeftVals = {20, 20, 30, 30};
    TVector<ui64> expRightKeys = {10, 20, 10, 20};
    TVector<ui64> expRightVals = {100, 50, 100, 50};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinRightFilterTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2};
    TVector<ui64> leftVals = {5, 20};
    TVector<ui64> rightKeys = {10, 20, 30};
    TVector<ui64> rightVals = {100, 50, 15};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    // right[1] < 80 drops (10,100); remaining 2x2 cartesian
    TVector<ui64> expLeftKeys = {1, 1, 2, 2};
    TVector<ui64> expLeftVals = {5, 5, 20, 20};
    TVector<ui64> expRightKeys = {20, 30, 20, 30};
    TVector<ui64> expRightVals = {50, 15, 50, 15};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, 80);
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinFilterRejectsAllTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {100, 200, 300};
    TVector<ui64> rightKeys = {10, 20};
    TVector<ui64> rightVals = {1, 2};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    TVector<ui64> empty;
    td.Result = ConvertVectorsToTuples(setup, empty, empty, empty, empty);
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinAllFiltersTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<ui64> leftVals = {5, 20, 30};
    TVector<ui64> rightKeys = {10, 20, 30};
    TVector<ui64> rightVals = {100, 50, 15};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);

    // left[1] > 10 drops (1,5); right[1] < 80 drops (10,100);
    // remaining pairs: (2,20)x(20,50), (2,20)x(30,15), (3,30)x(20,50), (3,30)x(30,15)
    // common right[1] > left[1] keeps only (2,20)x(20,50) and (3,30)x(20,50)
    TVector<ui64> expLeftKeys = {2, 3};
    TVector<ui64> expLeftVals = {20, 30};
    TVector<ui64> expRightKeys = {20, 20};
    TVector<ui64> expRightVals = {50, 50};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
    td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, 80);
    td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
    AsCrossJoin(td);
    return td;
}

TJoinTestData TrueCrossJoinTestDataLeftIsBuild() {
    auto td = TrueCrossJoinTestData();
    td.JoinSettings.BuildSide = NMiniKQL::EBuildSide::Left;
    return td;
}

constexpr int CrossJoinOutputBufferBoundedRows = 30000;

TJoinTestData CrossJoinOutputBufferBoundedTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    constexpr int rightSize = CrossJoinOutputBufferBoundedRows;
    TVector<ui64> leftKeys = {1};
    TVector<ui64> leftValues = {2};
    TVector<ui64> rightKeys(rightSize);
    TVector<ui64> rightValues(rightSize);
    for (int index = 0; index < rightSize; ++index) {
        rightKeys[index] = index;
        rightValues[index] = 2 * index;
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    AsCrossJoin(td);
    return td;
}

// Rows are (key, value) pairs and the expected result is the cartesian product of the pairs the
// filters keep, so a case states its filters twice: as runtime nodes and as a predicate.
struct TCrossSpillSpec {
    int LeftSize = 0;
    int RightSize = 0;
    EBuildSide BuildSide = EBuildSide::Right;
    std::function<ui64(int index)> LeftValue = [](int index) { return 10 * index; };
    std::function<ui64(int index)> RightKey = [](int index) { return 2 * index + 3; };
    std::function<ui64(int index)> RightValue = [](int index) { return index; };
    std::function<void(TJoinTestData&)> AddFilters = {};
    std::function<bool(ui64 leftValue, ui64 rightValue)> PairPasses = {};
    // Tests that only count output rows do not need the expected list
    bool WithExpectedResult = true;
};

TJoinTestData MakeCrossJoinSpillingTestData(const TCrossSpillSpec& spec) {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui64> leftKeys(spec.LeftSize);
    TVector<ui64> leftValues(spec.LeftSize);
    for (int index = 0; index < spec.LeftSize; ++index) {
        leftKeys[index] = index;
        leftValues[index] = spec.LeftValue(index);
    }
    TVector<ui64> rightKeys(spec.RightSize);
    TVector<ui64> rightValues(spec.RightSize);
    for (int index = 0; index < spec.RightSize; ++index) {
        rightKeys[index] = spec.RightKey(index);
        rightValues[index] = spec.RightValue(index);
    }

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);

    if (spec.WithExpectedResult) {
        TVector<ui64> expLeftKeys;
        TVector<ui64> expLeftValues;
        TVector<ui64> expRightKeys;
        TVector<ui64> expRightValues;
        for (int left = 0; left < spec.LeftSize; ++left) {
            for (int right = 0; right < spec.RightSize; ++right) {
                if (spec.PairPasses && !spec.PairPasses(leftValues[left], rightValues[right])) {
                    continue;
                }
                expLeftKeys.push_back(leftKeys[left]);
                expLeftValues.push_back(leftValues[left]);
                expRightKeys.push_back(rightKeys[right]);
                expRightValues.push_back(rightValues[right]);
            }
        }
        td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftValues, expRightKeys, expRightValues);
    }
    if (spec.AddFilters) {
        spec.AddFilters(td);
    }

    // Only half of the build side fits in memory, the rest has to spill
    constexpr int packedTupleSize = 2 * 8 + 5;
    const int buildSize = spec.BuildSide == EBuildSide::Left ? spec.LeftSize : spec.RightSize;
    td.JoinMemoryConstraint = static_cast<ui64>(packedTupleSize * buildSize / 2);
    // A single build row lands in one bucket, which becomes the in-memory table instead of spilling
    td.ExpectsSpilling = buildSize > 1;
    td.JoinSettings.BuildSide = spec.BuildSide;
    AsCrossJoin(td);
    return td;
}

TJoinTestData FullSpillingTestData(bool grid, EBuildSide buildSide) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    td.Kind = EJoinKind::Full;
    td.JoinSettings.BuildSide = buildSide;
    if (grid) {
        AsKeylessJoin(td, td.Kind);
        td.CommonFilter = buildSide == EBuildSide::Left ? LeftGreaterThanRightFilter(&setup, 0)
                                                       : RightGreaterThanLeftFilter(&setup, 0);
    }

    // One-column rows are stored inline. In grid mode one probe row matches many
    // partitions, one matches just a single row, and one never matches.
    constexpr ui64 count = 20000;
    TVector<ui64> build(count);
    std::iota(build.begin(), build.end(), 0);
    td.Left = ConvertVectorsToTuples(setup, TVector<ui64>{2, count - 2, count});
    td.Right = ConvertVectorsToTuples(setup, build);
    td.Renames = {{0, EJoinSide::kLeft}, {0, EJoinSide::kRight}};
    TVector<std::optional<ui64>> expectedProbe(count + 1);
    TVector<std::optional<ui64>> expectedBuild(count + 1);
    for (ui64 i = 0; i < count; ++i) {
        expectedBuild[i] = i;
        if (grid ? i > 2 : (i == 2 || i == count - 2)) {
            expectedProbe[i] = grid ? 2 : i;
        }
    }
    expectedProbe.back() = count;
    if (grid) {
        expectedProbe.push_back(count - 2);
        expectedBuild.push_back(count - 1);
    }
    if (buildSide == EBuildSide::Left) {
        std::swap(td.Left, td.Right);
        td.Result = ConvertVectorsToTuples(setup, expectedBuild, expectedProbe);
    } else {
        td.Result = ConvertVectorsToTuples(setup, expectedProbe, expectedBuild);
    }
    td.JoinMemoryConstraint = 64_KB;
    td.ExpectsSpilling = true;
    return td;
}

TJoinTestData KeylessPreservedProbeSpillingTestData(EJoinKind kind) {
    constexpr int rightSize = 20000;
    auto td = MakeCrossJoinSpillingTestData({
        .LeftSize = 3,
        .RightSize = rightSize,
        .LeftValue = [](int index) {
            // The first row has exactly one match, while the other two have none.
            return index == 0 ? rightSize - 2 : rightSize + index;
        },
        .AddFilters = [](TJoinTestData& td) {
            td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
        },
        .WithExpectedResult = false,
    });

    auto& setup = *td.Setup;
    if (kind == EJoinKind::Left) {
        TVector<ui64> expLeftKeys = {0, 1, 2};
        TVector<ui64> expLeftValues = {rightSize - 2, rightSize + 1, rightSize + 2};
        TVector<std::optional<ui64>> expRightKeys = {2 * (rightSize - 1) + 3, std::nullopt, std::nullopt};
        TVector<std::optional<ui64>> expRightValues = {rightSize - 1, std::nullopt, std::nullopt};
        td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftValues, expRightKeys, expRightValues);
    } else {
        td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
        if (kind == EJoinKind::LeftSemi) {
            TVector<ui64> expLeftKeys = {0};
            TVector<ui64> expLeftValues = {rightSize - 2};
            td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftValues);
        } else {
            UNIT_ASSERT(kind == EJoinKind::LeftOnly);
            TVector<ui64> expLeftKeys = {1, 2};
            TVector<ui64> expLeftValues = {rightSize + 1, rightSize + 2};
            td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftValues);
        }
    }
    AsKeylessJoin(td, kind);
    return td;
}

TJoinTestData KeylessLeftJoinSpillingLeftIsBuildTestData() {
    constexpr int leftSize = 5000;
    auto td = MakeCrossJoinSpillingTestData({
        .LeftSize = leftSize,
        .RightSize = 1,
        .BuildSide = EBuildSide::Left,
        .LeftValue = [](int index) { return index; },
        .RightValue = [](int) { return 1; },
        .AddFilters = [](TJoinTestData& td) {
            td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
        },
        .WithExpectedResult = false,
    });

    TVector<ui64> expLeftKeys(leftSize);
    TVector<ui64> expLeftValues(leftSize);
    TVector<std::optional<ui64>> expRightKeys(leftSize, std::nullopt);
    TVector<std::optional<ui64>> expRightValues(leftSize, std::nullopt);
    std::iota(expLeftKeys.begin(), expLeftKeys.end(), 0);
    std::iota(expLeftValues.begin(), expLeftValues.end(), 0);
    expRightKeys[0] = 3;
    expRightValues[0] = 1;
    td.Result = ConvertVectorsToTuples(*td.Setup, expLeftKeys, expLeftValues, expRightKeys, expRightValues);
    AsKeylessJoin(td, EJoinKind::Left);
    return td;
}

TJoinTestData CrossJoinSpillingTestData() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 3, .RightSize = 15000});
}

TJoinTestData CrossJoinSpillingTestDataLeftIsBuild() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 15000, .RightSize = 3, .BuildSide = EBuildSide::Left});
}

// The build side spills into every bucket, so the probe stream is replayed for each of them
TJoinTestData CrossJoinManyBucketsSpillingTestData() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 2, .RightSize = 200000});
}

TJoinTestData CrossJoinManyBucketsSpillingTestDataLeftIsBuild() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 200000, .RightSize = 2, .BuildSide = EBuildSide::Left});
}

TJoinTestData CrossJoinEmptyProbeSpillingTestData() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 0, .RightSize = 200000});
}

TJoinTestData CrossJoinEmptyBuildSpillingTestData() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 3, .RightSize = 0});
}

TJoinTestData CrossJoinEmptyProbeSpillingTestDataLeftIsBuild() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 200000, .RightSize = 0, .BuildSide = EBuildSide::Left});
}

TJoinTestData CrossJoinEmptyBuildSpillingTestDataLeftIsBuild() {
    return MakeCrossJoinSpillingTestData({.LeftSize = 0, .RightSize = 3, .BuildSide = EBuildSide::Left});
}

// The filter keeps the output small while the build side spills into every bucket, so a probe row is
// filtered while its scan is resumed across buckets and across spilled partitions.
TJoinTestData CrossJoinCommonFilterSpillingTestData() {
    constexpr int rightSize = 200000;
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 2,
        .RightSize = rightSize,
        // close to the largest right value, so only a few pairs pass the filter
        .LeftValue = [](int index) { return rightSize - 10 + 5 * index; },
        .AddFilters = [](TJoinTestData& td) { td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1); },
        .PairPasses = [](ui64 leftValue, ui64 rightValue) { return rightValue > leftValue; },
    });
}

// Both sides are big enough to spill
TJoinTestData CrossJoinBothSidesSpillingTestData(EBuildSide buildSide = EBuildSide::Right) {
    constexpr ui64 rightKeepAfter = 20000 - 4;
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 4000,
        .RightSize = 20000,
        .BuildSide = buildSide,
        .AddFilters = [](TJoinTestData& td) {
            td.RightFilter = GreaterThanConstFilter(td.Setup.get(), 1, rightKeepAfter);
        },
        .PairPasses = [](ui64, ui64 rightValue) { return rightValue > rightKeepAfter; },
    });
}

TJoinTestData CrossJoinBothSidesSpillingTestDataLeftIsBuild() {
    return CrossJoinBothSidesSpillingTestData(EBuildSide::Left);
}

TJoinTestData CrossJoinLeftFilterSpillingTestData() {
    constexpr ui64 leftKeepAfter = 10 * (20 - 4);
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 20,
        .RightSize = 20000,
        .AddFilters = [](TJoinTestData& td) {
            td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, leftKeepAfter);
        },
        .PairPasses = [](ui64 leftValue, ui64) { return leftValue > leftKeepAfter; },
    });
}

TJoinTestData CrossJoinRightFilterSpillingTestData() {
    constexpr ui64 rightKeepBefore = 4;
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 8,
        .RightSize = 20000,
        .AddFilters = [](TJoinTestData& td) {
            td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, rightKeepBefore);
        },
        .PairPasses = [](ui64, ui64 rightValue) { return rightValue < rightKeepBefore; },
    });
}

TJoinTestData CrossJoinAllFiltersSpillingTestData() {
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 20,
        .RightSize = 20000,
        .LeftValue = [](int index) { return index; },
        .AddFilters = [](TJoinTestData& td) {
            td.LeftFilter = GreaterThanConstFilter(td.Setup.get(), 1, 10);
            td.RightFilter = LessThanConstFilter(td.Setup.get(), 1, 80);
            td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1);
        },
        .PairPasses = [](ui64 leftValue, ui64 rightValue) {
            return leftValue > 10 && rightValue < 80 && rightValue > leftValue;
        },
    });
}

// Nothing passes the filter, so the whole grid is walked with an empty output
TJoinTestData CrossJoinFilterRejectsAllSpillingTestData() {
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 8,
        .RightSize = 20000,
        .LeftValue = [](int) { return 100000; },
        .AddFilters = [](TJoinTestData& td) { td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 1); },
        .PairPasses = [](ui64 leftValue, ui64 rightValue) { return rightValue > leftValue; },
    });
}

TJoinTestData CrossJoinOutputBufferBoundedSpillingTestData() {
    return MakeCrossJoinSpillingTestData({
        .LeftSize = 8,
        .RightSize = 20000,
        .RightKey = [](int index) { return index; },
        .RightValue = [](int index) { return 2 * index; },
        .WithExpectedResult = false,
    });
}

TJoinTestData CrossJoinZeroWidthRightTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2};
    TVector<TString> leftValues = {"a", "b"};

    TVector<ui64> expectedKeys = {1, 1, 1, 2, 2, 2};
    TVector<TString> expectedValues = {"a", "a", "a", "b", "b", "b"};

    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
    td.Right = MakeZeroWidthRows(setup, 3);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}};
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinZeroWidthLeftTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> rightKeys = {10, 20, 30};
    TVector<TString> rightValues = {"x", "y", "z"};

    TVector<ui64> expectedKeys = {10, 20, 30, 10, 20, 30};
    TVector<TString> expectedValues = {"x", "y", "z", "x", "y", "z"};

    td.Left = MakeZeroWidthRows(setup, 2);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedValues);
    td.Renames = TDqUserRenames{{0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    AsCrossJoin(td);
    return td;
}

TJoinTestData CrossJoinZeroWidthBothEmptyOutputTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    td.Left = MakeZeroWidthRows(setup, 2);
    td.Right = MakeZeroWidthRows(setup, 3);
    td.Result = MakeZeroWidthRows(setup, 6);
    td.Renames = {};
    AsCrossJoin(td);
    return td;
}

// Shape of a probe side produced by a chain of LEFT JOINs in the new optimizer:
// several 4-byte payload columns interleaved with 1-byte flag columns, with the
// join key sitting in the middle. Such a row is short enough for the small-tuple
// SIMD packing path and has more packable columns than it can dispatch.
TJoinTestData LeftJoinNarrowRowWithFlagsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;

    TVector<ui32> leftFirst = {10, 11, 12, 13};
    TVector<bool> leftFlag0 = {true, false, true, false};
    TVector<ui32> leftSecond = {20, 21, 22, 23};
    TVector<bool> leftFlag1 = {false, true, false, true};
    TVector<ui32> leftKeys = {1, 2, 3, 4};
    TVector<bool> leftFlag2 = {true, true, false, false};

    TVector<ui32> rightKeys = {2, 3, 5};
    TVector<ui32> rightVals = {200, 300, 500};

    TVector<std::optional<ui32>> expRightKeys = {std::nullopt, 2, 3, std::nullopt};
    TVector<std::optional<ui32>> expRightVals = {std::nullopt, 200, 300, std::nullopt};

    td.Left = ConvertVectorsToTuples(setup, leftFirst, leftFlag0, leftSecond, leftFlag1, leftKeys, leftFlag2);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Result = ConvertVectorsToTuples(setup, leftFirst, leftFlag0, leftSecond, leftFlag1, leftKeys, leftFlag2,
                                       expRightKeys, expRightVals);

    td.LeftKeyColmns = {4};
    td.RightKeyColmns = {0};
    td.Renames = TDqUserRenames{{0, EJoinSide::kLeft},  {1, EJoinSide::kLeft}, {2, EJoinSide::kLeft},
                                {3, EJoinSide::kLeft},  {4, EJoinSide::kLeft}, {5, EJoinSide::kLeft},
                                {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Left;
    return td;
}

TJoinDescription MakeJoinDescription(TJoinTestData& td) {
    FilterRenamesForSemiAndOnlyJoins(td);
    TJoinDescription descr;
    descr.CustomRenames = td.Renames;
    descr.Setup = td.Setup.get();
    descr.LeftSource.KeyColumnIndexes = td.LeftKeyColmns;
    descr.LeftSource.ColumnTypes =
        AS_TYPE(TTupleType, AS_TYPE(TListType, td.Left.Type)->GetItemType())->GetElements();
    descr.LeftSource.ValuesList = td.Left.Value;
    descr.RightSource.KeyColumnIndexes = td.RightKeyColmns;
    descr.RightSource.ColumnTypes =
        AS_TYPE(TTupleType, AS_TYPE(TListType, td.Right.Type)->GetItemType())->GetElements();
    descr.RightSource.ValuesList = td.Right.Value;
    descr.BlockSize = td.BlockSize;
    descr.SliceBlocks = td.SliceBlocks;
    descr.ScalarizeLeftColumns = td.ScalarizeLeftColumns;
    descr.ScalarizeRightColumns = td.ScalarizeRightColumns;
    descr.LeftFilter = td.LeftFilter;
    descr.RightFilter = td.RightFilter;
    descr.CommonFilter = td.CommonFilter;
    return descr;
}

void AssertSpilled(IComputationGraph& graph) {
    auto factory = std::dynamic_pointer_cast<TMockSpillerFactory>(graph.GetContext().SpillerFactory);
    UNIT_ASSERT_C(factory, "Expected the graph to use TMockSpillerFactory");
    ui64 spilled = 0;
    for (const auto& spiller : factory->GetCreatedSpillers()) {
        auto mock = std::dynamic_pointer_cast<TMockSpiller>(spiller);
        UNIT_ASSERT_C(mock, "Expected TMockSpiller");
        spilled += mock->GetTotalSpilled();
    }
    UNIT_ASSERT_C(spilled > 0, "Expected the join to spill data");
}

struct TOutputBlockStats {
    i64 TotalRows = 0;
    i64 MaxBlockRows = 0;
    i64 MaxBlockBytes = 0;
    int BlockCount = 0;
};

i64 ArrayDataBytes(const arrow::ArrayData& data) {
    i64 bytes = 0;
    for (const auto& buffer : data.buffers) {
        if (buffer) {
            bytes += buffer->size();
        }
    }
    for (const auto& child : data.child_data) {
        if (child) {
            bytes += ArrayDataBytes(*child);
        }
    }
    return bytes;
}

TOutputBlockStats MeasureOutputBlocks(TJoinTestData& td) {
    auto descr = MakeJoinDescription(td);
    descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(td.JoinMemoryConstraint.has_value());
    THolder<IComputationGraph> graph =
        ConstructJoinGraphStream(td.Kind, ETestedJoinAlgo::kBlockHash, descr, true, td.JoinSettings);
    if (td.JoinMemoryConstraint) {
        td.SetHardLimitIncreaseMemCallback(*td.JoinMemoryConstraint + 3000_MB + td.Setup->Alloc.GetUsed());
    }

    const size_t tupleWidth = td.Renames.size() + 1;
    std::vector<NUdf::TUnboxedValue> buff(tupleWidth);
    auto stream = graph->GetValue();

    TOutputBlockStats stats;
    while (true) {
        auto status = stream.WideFetch(buff.data(), tupleWidth);
        if (status == NYql::NUdf::EFetchStatus::Finish) {
            break;
        }
        if (status == NYql::NUdf::EFetchStatus::Yield) {
            continue;
        }
        const i64 rows = ArrowScalarAsInt(TArrowBlock::From(buff[tupleWidth - 1]));
        stats.TotalRows += rows;
        stats.MaxBlockRows = std::max(stats.MaxBlockRows, rows);

        i64 blockBytes = 0;
        for (size_t column = 0; column + 1 < tupleWidth; ++column) {
            const arrow::Datum& datum = TArrowBlock::From(buff[column]).GetDatum();
            if (datum.is_array()) {
                blockBytes += ArrayDataBytes(*datum.array());
            }
        }
        stats.MaxBlockBytes = std::max(stats.MaxBlockBytes, blockBytes);
        ++stats.BlockCount;
    }
    if (td.ExpectsSpilling) {
        AssertSpilled(*graph);
    }
    return stats;
}

void AssertOutputBufferBounded(const TOutputBlockStats& stats, i64 expectedTotal) {
    UNIT_ASSERT_VALUES_EQUAL(stats.TotalRows, expectedTotal);
    UNIT_ASSERT_C(stats.BlockCount > 1,
        TStringBuilder() << "Expected multiple output blocks but got " << stats.BlockCount
                         << " (all " << stats.TotalRows << " rows in one block)");
    // The join checks the budget after appending a row, so a block may overshoot it by one row.
    // Rows are uniform in these tests, so the block average stands in for that last row.
    const i64 rowBytes = stats.MaxBlockBytes / std::max<i64>(stats.MaxBlockRows, 1);
    const i64 maxBlockBytes = MaxBlockSizeInBytes + rowBytes;
    UNIT_ASSERT_C(stats.MaxBlockBytes <= maxBlockBytes,
        TStringBuilder() << "Max block size " << stats.MaxBlockBytes << " bytes ("
                         << stats.MaxBlockRows << " rows) should be at most " << maxBlockBytes);
}

void PoisonNullUi64Slots(const NUdf::TUnboxedValue& blockList, ui32 column, ui64 leftover) {
    NUdf::TUnboxedValue row;
    auto iter = blockList.GetListIterator();
    ui32 poisoned = 0;
    while (iter.Next(row)) {
        const auto col = row.GetElement(column);
        const auto arr = TArrowBlock::From(col).GetDatum().array();
        UNIT_ASSERT(arr);
        UNIT_ASSERT(arr->buffers.size() >= 2 && arr->buffers[1]);
        ui8* raw = arr->buffers[1]->mutable_data();
        UNIT_ASSERT_C(raw, "null-slot leftover test needs a mutable values buffer");
        auto* values = reinterpret_cast<ui64*>(raw) + arr->offset;
        const ui8* bits = arr->buffers[0] ? arr->buffers[0]->data() : nullptr;
        for (int64_t i = 0; i < arr->length; ++i) {
            const bool isNull = bits && !arrow::BitUtil::GetBit(bits, arr->offset + i);
            if (isNull) {
                values[i] = leftover;
                ++poisoned;
            }
        }
    }
    UNIT_ASSERT_GT(poisoned, 0);
}

void Test(TJoinTestData testData, bool blockJoin, bool withSpiller = true) {
    auto descr = MakeJoinDescription(testData);
    if (testData.JoinMemoryConstraint){
        descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(true);
    } else {
        descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(false);
    }
    THolder<IComputationGraph> got = ConstructJoinGraphStream(
        testData.Kind, blockJoin ? ETestedJoinAlgo::kBlockHash : ETestedJoinAlgo::kScalarHash, descr, withSpiller,
        testData.JoinSettings);
    if (testData.JoinMemoryConstraint) {
        testData.SetHardLimitIncreaseMemCallback(*testData.JoinMemoryConstraint + 3000_MB +
                                                 testData.Setup->Alloc.GetUsed());
    }

    if (blockJoin) {
        CompareListAndBlockStreamIgnoringOrder(testData.Result, *got);
    } else {
        CompareListAndStreamIgnoringOrder(testData.Result, *got);
    }
    if (testData.ExpectsSpilling && withSpiller) {
        AssertSpilled(*got);
    }
}

void RunFinalDumpSpillingIsBatchedTest() {
    auto testData = FinalDumpSpillingTestData();
    auto descr = MakeJoinDescription(testData);
    descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(true);
    THolder<IComputationGraph> graph = ConstructJoinGraphStream(
        testData.Kind, ETestedJoinAlgo::kBlockHash, descr, true, testData.JoinSettings);
    auto spillerFactory = std::make_shared<TControlledWriteSpillerFactory>(
        std::make_shared<TPreallocatedSpillerFactory>(32_MB));
    graph->GetContext().SpillerFactory = spillerFactory;

    const size_t tupleWidth = testData.Renames.size() + 1;
    std::vector<NUdf::TUnboxedValue> output(tupleWidth);
    auto stream = graph->GetValue();
    i64 outputRows = 0;
    bool stoppedRegularSpilling = false;
    constexpr size_t MaxWritesPerPage = 2; // tuple page and optional probe match bitmap
    constexpr size_t MaxPendingPuts = TestStorageSettings.SpillingPagesAtTime * MaxWritesPerPage;

    while (true) {
        const auto status = stream.WideFetch(output.data(), tupleWidth);
        if (status == NYql::NUdf::EFetchStatus::Finish) {
            break;
        }
        if (status == NYql::NUdf::EFetchStatus::Ok) {
            outputRows += ArrowScalarAsInt(TArrowBlock::From(output.back()));
            continue;
        }

        UNIT_ASSERT_VALUES_EQUAL(status, NYql::NUdf::EFetchStatus::Yield);
        const size_t pendingPuts = spillerFactory->PendingPuts();
        if (pendingPuts == 0) {
            continue;
        }
        UNIT_ASSERT_LE(pendingPuts, MaxPendingPuts);
        if (!stoppedRegularSpilling) {
            // Leave enough pages in memory for the end-of-input dump. Before the batching fix that dump
            // submitted all of them at once instead of limiting the batch to SpillingPagesAtTime pages.
            descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(false);
            stoppedRegularSpilling = true;
        }
        spillerFactory->CompletePendingPuts();
    }

    UNIT_ASSERT(stoppedRegularSpilling);
    UNIT_ASSERT_VALUES_EQUAL(outputRows, 0);
    UNIT_ASSERT_GT(spillerFactory->TotalPuts(), static_cast<size_t>(TestStorageSettings.SpillingPagesAtTime * 2));
    UNIT_ASSERT_LE(spillerFactory->MaxPendingPuts(), MaxPendingPuts);
}

// The mock spiller resolves every future at once, so the states that wait for spilling are only
// reached with a spiller that completes its operations later.
void TestWithSlowSpiller(TJoinTestData testData, bool blockJoin) {
    auto descr = MakeJoinDescription(testData);
    descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(testData.JoinMemoryConstraint.has_value());
    THolder<IComputationGraph> got = ConstructJoinGraphStream(
        testData.Kind, blockJoin ? ETestedJoinAlgo::kBlockHash : ETestedJoinAlgo::kScalarHash, descr, true,
        testData.JoinSettings);
    got->GetContext().SpillerFactory =
        std::make_shared<TSlowSpillerFactory>(std::make_shared<TPreallocatedSpillerFactory>(100_MB));
    if (testData.JoinMemoryConstraint) {
        testData.SetHardLimitIncreaseMemCallback(*testData.JoinMemoryConstraint + 3000_MB +
                                                 testData.Setup->Alloc.GetUsed());
    }

    if (blockJoin) {
        CompareListAndBlockStreamIgnoringOrder(testData.Result, *got);
    } else {
        CompareListAndStreamIgnoringOrder(testData.Result, *got);
    }
}

struct TDispatchedPhysicalJoin {
    virtual ~TDispatchedPhysicalJoin() = default;
    virtual TPhysicalJoin GetPhysicalJoin() const = 0;
};

template <TPhysicalJoin Join>
struct TDispatchedPhysicalJoinImpl : TDispatchedPhysicalJoin {
    TPhysicalJoin GetPhysicalJoin() const override {
        return Join;
    }
};

TPhysicalJoin DispatchPhysicalJoin(EJoinKind kind, ESide preservedSide, bool isGrid) {
    std::unique_ptr<TDispatchedPhysicalJoin> dispatched(
        DispatchHashJoinByKind<TDispatchedPhysicalJoinImpl, TDispatchedPhysicalJoin>(
            kind, preservedSide, isGrid, "unsupported test join kind"));
    return dispatched->GetPhysicalJoin();
}

// Records the OutputRows counter the join registers with the task counters provider.
class TJoinOutputRowsCounters: public NYql::NUdf::ICountersProvider {
public:
    NYql::NUdf::TCounter GetCounter(const NYql::NUdf::TStringRef& module, const NYql::NUdf::TStringRef& name, bool) override {
        Module = TString(module);
        Name = TString(name);
        ++Requests;
        return NYql::NUdf::TCounter(&Rows);
    }

    NYql::NUdf::TScopedProbe GetScopedProbe(const NYql::NUdf::TStringRef&, const NYql::NUdf::TStringRef&) override {
        return NYql::NUdf::TScopedProbe();
    }

    i64 Rows = 0;
    int Requests = 0;
    TString Module;
    TString Name;
};

void TestOutputRowsOperatorStat(TJoinTestData td, bool blockJoin) {
    const i64 expectedRows = static_cast<i64>(td.Result.Value.GetListLength());
    TJoinOutputRowsCounters counters;
    td.Setup->CountersProvider = &counters;

    // Keep td in place: its memory-limit callback captures this.
    auto descr = MakeJoinDescription(td);
    descr.Setup->Alloc.Ref().ForcefullySetMemoryYellowZone(false);
    THolder<IComputationGraph> got = ConstructJoinGraphStream(
        td.Kind, blockJoin ? ETestedJoinAlgo::kBlockHash : ETestedJoinAlgo::kScalarHash, descr, true, td.JoinSettings);
    if (blockJoin) {
        CompareListAndBlockStreamIgnoringOrder(td.Result, *got);
    } else {
        CompareListAndStreamIgnoringOrder(td.Result, *got);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters.Requests, 1);
    UNIT_ASSERT_VALUES_EQUAL(counters.Rows, expectedRows);
    UNIT_ASSERT_VALUES_EQUAL(counters.Module, TString(Operator_Join) + "0");
    UNIT_ASSERT_VALUES_EQUAL(counters.Name, TString(Counter_OutputRows));
}

} // namespace

Y_UNIT_TEST_SUITE(TDqHashJoinPgTypesTest) {
    Y_UNIT_TEST_TWIN(RejectPgType, BlockJoin) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        auto* intType = pb.NewDataType(NUdf::EDataSlot::Int64);
        auto* pgType = pb.NewPgType(23); // int4
        auto source = [&](TVector<TType*> columns) {
            if constexpr (BlockJoin) {
                for (auto*& type : columns) {
                    type = pb.NewBlockType(type, TBlockType::EShape::Many);
                }
                columns.push_back(pb.LastScalarIndexBlock());
            }
            auto* multi = pb.NewMultiType(columns);
            auto* inputType = BlockJoin ? pb.NewStreamType(multi) : pb.NewFlowType(multi);
            TCallableBuilder builder(*setup.Env, "ExternalNode", inputType);
            return TRuntimeNode(builder.Build(), false);
        };
        auto* returnType = BlockJoin
            ? pb.NewStreamType(pb.NewMultiType({pb.NewBlockType(intType, TBlockType::EShape::Many),
                                                pb.LastScalarIndexBlock()}))
            : pb.NewFlowType(pb.NewMultiType({intType}));
        const auto lhs = source({pgType, intType});
        const auto rhs = source({intType, intType});
        const auto join = BlockJoin
            ? pb.DqBlockHashJoin(lhs, rhs, EJoinKind::Inner, {0}, {0}, {0, 0}, {}, returnType)
            : pb.DqScalarHashJoin(lhs, rhs, EJoinKind::Inner, {0}, {0}, {0, 0}, {}, returnType);
        UNIT_ASSERT_EXCEPTION_CONTAINS(setup.BuildGraph(join), yexception,
            "PG types are not supported in hash join");
    }
}

Y_UNIT_TEST_SUITE(TDqHashJoinResourceKeyTest) {
    template <bool BlockJoin>
    TRuntimeNode MakeHashJoin(TDqSetup<false>& setup, TVector<TType*> leftColumns, TVector<TType*> rightColumns,
                              const TVector<ui32>& leftKeys, const TVector<ui32>& rightKeys, TType* returnItemType) {
        auto& pb = setup.GetDqProgramBuilder();
        auto source = [&](TVector<TType*> columns) {
            if constexpr (BlockJoin) {
                for (auto*& type : columns) {
                    type = pb.NewBlockType(type, TBlockType::EShape::Many);
                }
                columns.push_back(pb.LastScalarIndexBlock());
            }
            auto* multi = pb.NewMultiType(columns);
            // ExternalNode is a stream node. Scalar hash join needs a wide flow, which ToFlow
            // produces from a wide stream. A flow-typed ExternalNode is not IComputationWideFlowNode.
            TCallableBuilder builder(*setup.Env, "ExternalNode", pb.NewStreamType(multi));
            TRuntimeNode stream(builder.Build(), false);
            if constexpr (BlockJoin) {
                return stream;
            }
            return pb.ToFlow(stream, {});
        };
        auto* returnType = BlockJoin
            ? pb.NewStreamType(pb.NewMultiType({pb.NewBlockType(returnItemType, TBlockType::EShape::Many),
                                                pb.LastScalarIndexBlock()}))
            : pb.NewFlowType(pb.NewMultiType({returnItemType}));
        const auto lhs = source(std::move(leftColumns));
        const auto rhs = source(std::move(rightColumns));
        if constexpr (BlockJoin) {
            return pb.DqBlockHashJoin(lhs, rhs, EJoinKind::Inner, leftKeys, rightKeys, {0, 0}, {}, returnType);
        } else {
            return pb.DqScalarHashJoin(lhs, rhs, EJoinKind::Inner, leftKeys, rightKeys, {0, 0}, {}, returnType);
        }
    }

    Y_UNIT_TEST_TWIN(RejectResourceKey, BlockJoin) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        auto* intType = pb.NewDataType(NUdf::EDataSlot::Int64);
        auto* resourceType = pb.NewResourceType("Test.Resource");
        const auto join = MakeHashJoin<BlockJoin>(setup, {resourceType, intType}, {resourceType, intType}, {0}, {0}, intType);
        UNIT_ASSERT_EXCEPTION_CONTAINS(setup.BuildGraph(join), yexception,
            "Resource types are not supported as hash join keys");
    }

    Y_UNIT_TEST_TWIN(AllowResourcePayload, BlockJoin) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        auto* intType = pb.NewDataType(NUdf::EDataSlot::Int64);
        auto* resourceType = pb.NewResourceType("Test.Resource");
        const auto join = MakeHashJoin<BlockJoin>(setup, {intType, resourceType}, {intType, resourceType}, {0}, {0}, intType);
        auto graph = setup.BuildGraph(join);
        UNIT_ASSERT(graph.Get() != nullptr);
    }
}

Y_UNIT_TEST_SUITE(TDqHashJoinDispatchTest) {
    Y_UNIT_TEST(NullBuildKeyDetection) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        auto* key = pb.NewDataType(NUdf::EDataSlot::Uint64);
        auto* optional = pb.NewOptionalType(key);
        auto* tuple = pb.NewTupleType({key, optional});
        const TVector<TType*> types{optional, key, tuple, pb.NewTaggedType(key, "id")};

        UNIT_ASSERT(!NeedsBuildKeyNullCheck(types, {}, {}));
        UNIT_ASSERT(!NeedsBuildKeyNullCheck(types, {1}, {}));
        UNIT_ASSERT(NeedsBuildKeyNullCheck(types, {1, 0}, {0}));
        UNIT_ASSERT(!NeedsBuildKeyNullCheck(types, {1, 0}, {1}));
        UNIT_ASSERT(NeedsBuildKeyNullCheck(types, {2}, {}));
        UNIT_ASSERT(!NeedsBuildKeyNullCheck(types, {2}, {0}));
        UNIT_ASSERT(!NeedsBuildKeyNullCheck(types, {3}, {}));
    }

    Y_UNIT_TEST(InnerAndCrossKeepPreservedSide) {
        const auto inner = DispatchPhysicalJoin(EJoinKind::Inner, ESide::Build, false);
        UNIT_ASSERT(inner.Kind == EJoinKind::Inner);
        UNIT_ASSERT(inner.Preserved == ESide::Build);
        UNIT_ASSERT(!inner.IsGrid);

        const auto cross = DispatchPhysicalJoin(EJoinKind::Cross, ESide::Build, true);
        UNIT_ASSERT(cross.Kind == EJoinKind::Cross);
        UNIT_ASSERT(cross.Preserved == ESide::Build);
        UNIT_ASSERT(cross.IsGrid);
    }
}

Y_UNIT_TEST_SUITE(TDqHashJoinBasicTest) {
    Y_UNIT_TEST_TWIN(TestAnyJoinSides, BlockJoin) {
        for (const auto side : {EBuildSide::Right, EBuildSide::Left}) {
            for (const auto any : {EAnyJoinSettings::Left, EAnyJoinSettings::Right, EAnyJoinSettings::Both}) {
                TJoinTestData td;
                auto& setup = *td.Setup;
                td.Kind = EJoinKind::Inner;
                td.JoinSettings.BuildSide = side;
                td.JoinSettings.Any = any;
                td.BlockSize = 1;
                td.Left = ConvertVectorsToTuples(setup, TVector<ui64>{1, 2, 1}, TVector<ui64>{10, 20, 11});
                td.Right = ConvertVectorsToTuples(setup, TVector<ui64>{1, 1, 2, 1}, TVector<ui64>{30, 31, 40, 32});

                TVector<ui64> keys = {2}, left = {20}, right = {40};
                for (ui64 l = 10; l <= (IsAnyJoinLeft(any) ? 10 : 11); ++l) {
                    for (ui64 r = 30; r <= (IsAnyJoinRight(any) ? 30 : 32); ++r) {
                        keys.push_back(1);
                        left.push_back(l);
                        right.push_back(r);
                    }
                }
                td.Result = ConvertVectorsToTuples(setup, keys, left, keys, right);
                Test(std::move(td), BlockJoin);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestAnyJoinPreservedRows, BlockJoin) {
        using TKeys = TVector<std::optional<ui64>>;
        for (const auto side : {EBuildSide::Right, EBuildSide::Left}) {
            for (const auto kind : {EJoinKind::Left, EJoinKind::LeftSemi, EJoinKind::LeftOnly}) {
                for (const bool equalNulls : {false, true}) {
                    TJoinTestData td;
                    auto& setup = *td.Setup;
                    td.Kind = kind;
                    td.JoinSettings.BuildSide = side;
                    td.JoinSettings.Any = EAnyJoinSettings::Both;
                    if (equalNulls) {
                        td.JoinSettings.EqualNullsKeys = {0};
                    }
                    const auto null = std::nullopt;
                    td.Left = ConvertVectorsToTuples(setup, TKeys{1, 2, null, 2, 1, null}, TVector<ui64>{1, 2, 3, 4, 5, 6});
                    td.Right = ConvertVectorsToTuples(setup, TKeys{1, null, 1, null}, TVector<ui64>{7, 8, 9, 10});
                    if (kind == EJoinKind::Left) {
                        td.Result = equalNulls
                            ? ConvertVectorsToTuples(setup, TKeys{1, 2, null}, TVector<ui64>{1, 2, 3},
                                                     TKeys{1, null, null}, TKeys{7, null, 8})
                            : ConvertVectorsToTuples(setup, TKeys{1, 2, null, null}, TVector<ui64>{1, 2, 3, 6},
                                                     TKeys{1, null, null, null}, TKeys{7, null, null, null});
                    } else if (kind == EJoinKind::LeftSemi) {
                        td.Result = equalNulls
                            ? ConvertVectorsToTuples(setup, TKeys{1, null}, TVector<ui64>{1, 3})
                            : ConvertVectorsToTuples(setup, TKeys{1}, TVector<ui64>{1});
                    } else {
                        td.Result = equalNulls
                            ? ConvertVectorsToTuples(setup, TKeys{2}, TVector<ui64>{2})
                            : ConvertVectorsToTuples(setup, TKeys{2, null, null}, TVector<ui64>{2, 3, 6});
                    }
                    Test(std::move(td), BlockJoin);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestAnyJoinVariableKeys, BlockJoin) {
        for (const bool spill : {false, true}) {
            TJoinTestData td;
            auto& setup = *td.Setup;
            td.Kind = EJoinKind::Inner;
            td.JoinSettings.Any = EAnyJoinSettings::Both;
            td.LeftKeyColmns = td.RightKeyColmns = {0, 1};
            const TString prefix(100, 'x');
            TVector<TString> first, second;
            constexpr int keyCount = 32 * 63;
            for (int i = 0; i < keyCount * 4; ++i) {
                first.push_back(prefix + ToString(i % 32));
                second.push_back(prefix + ToString(i % 63));
            }
            td.Left = ConvertVectorsToTuples(setup, first, second);
            td.Right = ConvertVectorsToTuples(setup, first, second);
            first.resize(keyCount);
            second.resize(keyCount);
            td.Result = ConvertVectorsToTuples(setup, first, second, first, second);
            if (spill) {
                td.JoinMemoryConstraint = 1_MB;
                td.ExpectsSpilling = true;
            }
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST_QUAD(TestAnyJoinSpillsProbeWithTinyBuild, BlockJoin, SlowSpiller) {
        TJoinTestData td;
        td.Kind = EJoinKind::LeftOnly;
        td.JoinSettings.Any = EAnyJoinSettings::Left;
        td.JoinMemoryConstraint = 1_MB;
        td.ExpectsSpilling = true;
        // A single build row cannot trigger regular join spilling. Every other
        // key is unmatched and appears twice, with a different payload. The probe
        // side has to fill whole spilling pages in every bucket.
        constexpr ui64 keyCount = 1 << 17;
        TVector<ui64> keys, values;
        for (ui64 i = 0; i < 2 * keyCount; ++i) {
            keys.push_back(i % keyCount);
            values.push_back(i);
        }
        td.Left = ConvertVectorsToTuples(*td.Setup, keys, values);
        td.Right = ConvertVectorsToTuples(*td.Setup, TVector<ui64>{0}, TVector<ui64>{0});
        keys.resize(keyCount);
        keys.erase(keys.begin());
        td.Result = ConvertVectorsToTuples(*td.Setup, keys, keys);
        if (SlowSpiller) {
            TestWithSlowSpiller(std::move(td), BlockJoin);
        } else {
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST(TestBucketReleasesPagesInOrder) {
        TScopedAlloc alloc(__LOCATION__);
        TBucket bucket;
        auto addPage = [](TBucket& dst, ui8 value) {
            dst.BuildingPage.PackedTuples.push_back(value);
            dst.BuildingPage.NTuples = 1;
            UNIT_ASSERT(dst.DetatchBuildingPage());
        };
        auto checkNextPage = [](TBucket& src, ui8 expected) {
            auto page = src.ReleaseAtMostOnePage();
            UNIT_ASSERT(page);
            UNIT_ASSERT_VALUES_EQUAL(page->PackedTuples.front(), expected);
        };

        for (ui8 value = 0; value < 6; ++value) {
            addPage(bucket, value);
        }
        checkNextPage(bucket, 0);
        checkNextPage(bucket, 1);
        checkNextPage(bucket, 2);
        checkNextPage(bucket, 3);
        addPage(bucket, 6);

        auto remaining = bucket.ReleaseInMemoryPages();
        UNIT_ASSERT_VALUES_EQUAL(remaining.size(), 3);
        for (size_t i = 0; i < remaining.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(remaining[i].PackedTuples.front(), static_cast<ui8>(i + 4));
        }
        UNIT_ASSERT(bucket.Empty());
        UNIT_ASSERT(!bucket.ReleaseAtMostOnePage());
    }

    TVector<ui64> FirstKeys(ui64 count) {
        TVector<ui64> keys(count);
        std::iota(keys.begin(), keys.end(), 0);
        return keys;
    }

    struct TAnyJoinTestSource {
        const NPackedTuple::TTupleLayout* Layout;
        TMKQLDeque<TPackResult> Pages{};
        size_t* PagesRead = nullptr;

        void AddKeys(ui32 count, bool collide = false) {
            const TVector<ui64> keys = FirstKeys(count);
            const TVector<ui64> payload(Layout->PayloadColumns.empty() ? 0 : count, Pages.size());
            const ui8* columns[] = {
                reinterpret_cast<const ui8*>(keys.data()), reinterpret_cast<const ui8*>(payload.data())};
            const ui8* valid[] = {nullptr, nullptr};
            auto& page = Pages.emplace_back();
            page.NTuples = count;
            page.PackedTuples.resize(count * Layout->TotalRowSize);
            Layout->Pack(columns, valid, page.PackedTuples.data(), page.Overflow, 0, count);
            if (collide) {
                for (ui32 i = 0; i < count; ++i) {
                    WriteUnaligned<ui32>(page.PackedTuples.data() + i * Layout->TotalRowSize, 0);
                }
            }
        }

        FetchResult<TPackResult> FetchRow() {
            if (auto page = GetFrontOrNull(Pages)) {
                if (PagesRead) {
                    ++*PagesRead;
                }
                return One<TPackResult>{std::move(*page)};
            }
            return Finish{};
        }

        bool Finished() const {
            return Pages.empty();
        }
    };

    template <TSpillerSettings Settings, TPhysicalJoin Join>
    size_t RunAnyJoin(TDqSetup<false, true>& setup, TSides<TAnyJoinTestSource> sources, TSides<bool> any,
                      auto consume, bool canSpill = true) {
        auto graph = setup.BuildGraph(setup.PgmBuilder->NewDataLiteral<ui64>(0));
        auto& ctx = graph->GetContext();
        auto spiller = std::make_shared<TControlledWriteSpillerFactory>(std::make_shared<TMockSpillerFactory>());
        ctx.SpillerFactory = canSpill ? spiller : nullptr;
        const TSides<const NPackedTuple::TTupleLayout*> layouts{sources.Build.Layout, sources.Probe.Layout};
        NJoinPackedTuples::THybridHashJoin<TAnyJoinTestSource, Settings, Join> join(
            std::move(sources), ctx, "AnyJoin", layouts, any, true);
        for (;;) {
            auto status = join.MatchRows(ctx, consume, [] { return false; });
            if (status == EFetchResult::Finish) {
                break;
            }
            if (status == EFetchResult::Yield) {
                UNIT_ASSERT_GT(spiller->PendingPuts(), 0u);
                spiller->CompletePendingPuts();
            }
        }
        UNIT_ASSERT_LE(spiller->MaxPendingPuts(), static_cast<size_t>(Settings.SpillingPagesAtTime));
        return spiller->TotalPuts();
    }

    void CheckAnyJoinKeys(bool spill, bool canSpill = true) {
        TDqSetup<false, true> setup;
        setup.Alloc.Ref().ForcefullySetMemoryYellowZone(spill);
        constexpr TSpillerSettings settings{.Buckets = 8, .BucketSizeBytes = 200, .SpillingPagesAtTime = 2};
        constexpr TPhysicalJoin join{.Kind = EJoinKind::Inner, .Preserved = ESide::Probe, .IsGrid = false};
        auto layout = NPackedTuple::TTupleLayout::Create({
            {.Role = NPackedTuple::EColumnRole::Key, .DataSize = sizeof(ui64)},
            {.Role = NPackedTuple::EColumnRole::Payload, .DataSize = sizeof(ui64)}});
        TSides<TAnyJoinTestSource> sources{{layout.Get()}, {layout.Get()}};
        const ui32 count = spill ? 64 : 5000;
        const ui32 firstPageRows = count / 2;
        size_t probePagesRead = 0;
        sources.Probe.PagesRead = &probePagesRead;
        for (ESide side : EachSide) {
            auto& source = sources.SelectSide(side);
            source.AddKeys(firstPageRows, spill);
            source.AddKeys(count, spill);
        }
        TVector<ui64> keys;
        auto consume = [&](TSides<TSingleTuple> pair) {
            if (!spill && keys.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(probePagesRead, 1u);
            }
            const ui64 build = ReadUnaligned<ui64>(pair.Build.PackedData + layout->KeyColumnsOffset);
            const ui64 probe = ReadUnaligned<ui64>(pair.Probe.PackedData + layout->KeyColumnsOffset);
            UNIT_ASSERT_VALUES_EQUAL(build, probe);
            for (ESide side : EachSide) {
                const auto* payload = pair.SelectSide(side).PackedData + layout->PayloadOffset;
                UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui64>(payload), probe < firstPageRows ? 0u : 1u);
            }
            keys.push_back(probe);
        };
        const auto writes = RunAnyJoin<settings, join>(
            setup, std::move(sources), {.Build = true, .Probe = true}, consume, canSpill);
        Sort(keys);
        UNIT_ASSERT_VALUES_EQUAL(keys, FirstKeys(count));
        UNIT_ASSERT_VALUES_EQUAL(writes, spill ? 20u : 0u);
    }

    Y_UNIT_TEST_TWIN(TestNullBuildRowsDoNotSpill, AnyBuild) {
        TDqSetup<false, true> setup;
        setup.Alloc.Ref().ForcefullySetMemoryYellowZone(true);
        constexpr TSpillerSettings settings{.Buckets = 8, .BucketSizeBytes = 200, .SpillingPagesAtTime = 2};
        constexpr TPhysicalJoin join{.Kind = EJoinKind::Inner, .Preserved = ESide::Probe, .IsGrid = false};
        auto layout = NPackedTuple::TTupleLayout::Create({
            {.Role = NPackedTuple::EColumnRole::Key, .DataSize = sizeof(ui64)}});
        TSides<TAnyJoinTestSource> sources{{layout.Get()}, {layout.Get()}};
        sources.Build.AddKeys(128, true);
        auto& page = sources.Build.Pages.front();
        for (i64 i = 0; i < page.NTuples; ++i) {
            page.PackedTuples[i * layout->TotalRowSize + layout->BitmaskOffset] = 0;
        }
        const auto writes = RunAnyJoin<settings, join>(
            setup, std::move(sources), {.Build = AnyBuild, .Probe = false},
            [](TSides<TSingleTuple>) { UNIT_FAIL("Unexpected match for a NULL key"); });
        UNIT_ASSERT_VALUES_EQUAL(writes, 0u);
    }

    Y_UNIT_TEST(TestAnyRowsSpillCollidingKeys) {
        CheckAnyJoinKeys(true);
    }

    Y_UNIT_TEST_TWIN(TestAnyRowsDedupInMemory, CanSpill) {
        CheckAnyJoinKeys(false, CanSpill);
    }

    Y_UNIT_TEST(TestAnyProbeKeepsSmallFilterForWideDuplicates) {
        TDqSetup<false, true> setup;
        setup.Alloc.Ref().ForcefullySetMemoryYellowZone(true);
        constexpr ui32 payloadSize = 4_KB;
        auto layout = NPackedTuple::TTupleLayout::Create({
            {.Role = NPackedTuple::EColumnRole::Key, .DataSize = sizeof(ui64)},
            {.Role = NPackedTuple::EColumnRole::Payload,
             .SizeType = NPackedTuple::EColumnSizeType::Variable,
             .DataSize = 16}});
        TSides<TAnyJoinTestSource> sources{{layout.Get()}, {layout.Get()}};
        for (ui32 count : {1u, 1024u}) {
            const TVector<ui64> keys(count, 7);
            TVector<ui32> offsets(count + 1);
            for (ui32 i = 0; i <= count; ++i) {
                offsets[i] = i * payloadSize;
            }
            const TVector<ui8> payload(offsets.back(), static_cast<ui8>(sources.Probe.Pages.size()));
            const ui8* columns[] = {
                reinterpret_cast<const ui8*>(keys.data()), reinterpret_cast<const ui8*>(offsets.data()), payload.data()};
            const ui8* valid[] = {nullptr, nullptr, nullptr};
            auto& page = sources.Probe.Pages.emplace_back();
            page.NTuples = count;
            page.PackedTuples.resize(count * layout->TotalRowSize);
            layout->Pack(columns, valid, page.PackedTuples.data(), page.Overflow, 0, count);
        }

        // The input is already allocated. There is no room for a second copy of the 4 MiB duplicate page.
        setup.Alloc.SetLimit(setup.Alloc.GetAllocated() + 3_MB);
        constexpr TPhysicalJoin join{.Kind = EJoinKind::LeftOnly, .Preserved = ESide::Probe, .IsGrid = false};
        ui32 rows = 0;
        const auto writes = RunAnyJoin<TestStorageSettings, join>(
            setup, std::move(sources), {.Build = false, .Probe = true}, [&](TSingleTuple row, ESide) {
                UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui64>(row.PackedData + layout->KeyColumnsOffset), 7u);
                UNIT_ASSERT_VALUES_EQUAL(row.OverflowBegin[0], 0u);
                ++rows;
            });
        UNIT_ASSERT_VALUES_EQUAL(rows, 1u);
        UNIT_ASSERT_VALUES_EQUAL(writes, 0u);
    }

    Y_UNIT_TEST(TestAnyProbeSpillsKeysBeforeDeferredRows) {
        TDqSetup<false, true> setup;
        setup.Alloc.Ref().ForcefullySetMemoryYellowZone(true);
        constexpr TSpillerSettings settings{.Buckets = 8, .BucketSizeBytes = 200, .SpillingPagesAtTime = 2};
        constexpr TPhysicalJoin join{.Kind = EJoinKind::LeftOnly, .Preserved = ESide::Probe, .IsGrid = false};
        auto layout = NPackedTuple::TTupleLayout::Create({
            {.Role = NPackedTuple::EColumnRole::Key, .DataSize = sizeof(ui64)},
            {.Role = NPackedTuple::EColumnRole::Payload, .DataSize = sizeof(ui64)}});
        TSides<TAnyJoinTestSource> sources{{layout.Get()}, {layout.Get()}};
        size_t pagesRead = 0;
        sources.Probe.PagesRead = &pagesRead;
        sources.Probe.AddKeys(15, true);
        sources.Probe.AddKeys(64, true);
        TVector<ui64> keys;
        const auto writes = RunAnyJoin<settings, join>(setup, std::move(sources), {.Build = false, .Probe = true},
            [&](TSingleTuple row, ESide) {
                const ui64 key = ReadUnaligned<ui64>(row.PackedData + layout->KeyColumnsOffset);
                UNIT_ASSERT_VALUES_EQUAL(pagesRead, key < 15 ? 1u : 2u);
                UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui64>(row.PackedData + layout->PayloadOffset), pagesRead - 1);
                keys.push_back(key);
            });
        UNIT_ASSERT_VALUES_EQUAL(writes, 8u);
        UNIT_ASSERT_VALUES_EQUAL(keys, FirstKeys(64));
    }

    Y_UNIT_TEST(TestAnyProbeReplayReleasesOtherPartitions) {
        TDqSetup<false, true> setup;
        setup.Alloc.Ref().ForcefullySetMemoryYellowZone(false);
        setup.Alloc.SetLimit(setup.Alloc.GetAllocated() + 30_MB);
        auto layout = NPackedTuple::TTupleLayout::Create({
            {.Role = NPackedTuple::EColumnRole::Key, .DataSize = sizeof(ui64)}});
        TSides<TAnyJoinTestSource> sources{{layout.Get()}, {layout.Get()}};
        constexpr ui32 keyCount = 1u << 17;
        for (ui32 bucket = 0; bucket < 3; ++bucket) {
            const ui32 count = bucket == 2 ? keyCount : keyCount - 1;
            sources.Probe.AddKeys(count);
            auto& page = sources.Probe.Pages.back();
            for (ui32 i = 0; i < count; ++i) {
                auto* row = page.PackedTuples.data() + i * layout->TotalRowSize;
                WriteUnaligned<ui64>(row + layout->KeyColumnsOffset, bucket * keyCount + i);
                WriteUnaligned<ui32>(row, (ReadUnaligned<ui32>(row) & ~(TestStorageSettings.Buckets - 1u)) | bucket);
            }
        }

        constexpr TPhysicalJoin join{.Kind = EJoinKind::LeftOnly, .Preserved = ESide::Probe, .IsGrid = false};
        ui32 rows = 0;
        const auto writes = RunAnyJoin<TestStorageSettings, join>(
            setup, std::move(sources), {.Build = false, .Probe = true}, [&](TSingleTuple, ESide) { ++rows; });
        UNIT_ASSERT_VALUES_EQUAL(rows, 3 * keyCount - 2);
        UNIT_ASSERT_GT(writes, 0u);
    }

    Y_UNIT_TEST_QUAD(TestAnyJoinResumeProbe, BlockJoin, WithSpilling) {
        auto td = HighFanoutInnerJoinTestData();
        if (WithSpilling) {
            td.JoinMemoryConstraint = 1_MB;
            td.ExpectsSpilling = true;
        }
        td.JoinSettings.Any = EAnyJoinSettings::Left;
        td.Left = ConvertVectorsToTuples(*td.Setup, TVector<ui64>{1, 1},
                                         TVector<TString>{TString(HighFanoutValueSize, 'P'), "duplicate"});
        Test(std::move(td), BlockJoin);
    }

    Y_UNIT_TEST_QUAD(TestAnyJoinEqualNulls, BlockJoin, WithSpilling) {
        using TKeys = TVector<std::optional<ui64>>;
        for (auto build : {EBuildSide::Left, EBuildSide::Right}) {
            TJoinTestData td;
            td.Kind = EJoinKind::Left;
            td.JoinSettings.BuildSide = build;
            td.JoinSettings.Any = EAnyJoinSettings::Both;
            td.JoinSettings.EqualNullsKeys = {0};
            const auto null = std::nullopt;
            const TKeys left = {null, 1, 2, 8192, 9000};
            const TVector<ui64> values = {10, 15, 20, 30, 5};
            td.Left = ConvertVectorsToTuples(*td.Setup, left, values);

            TKeys right = {null};
            TVector<ui64> payload = {30};
            for (ui64 i = 1; i <= 8192; ++i) {
                right.push_back(i);
                payload.push_back(40);
            }
            right.insert(right.end(), {null, 1, 2, 8192});
            payload.insert(payload.end(), {60, 60, 60, 60});
            td.Right = ConvertVectorsToTuples(*td.Setup, right, payload);
            td.Result = ConvertVectorsToTuples(*td.Setup, left, values,
                TKeys{null, 1, 2, 8192, null}, TKeys{30, 40, 40, 40, null});
            if (WithSpilling) {
                td.JoinMemoryConstraint = 1_MB;
                td.ExpectsSpilling = true;
            }
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(TestAnyJoinRejectsFilters, BlockJoin) {
        auto td = LeftFilterInnerTestData();
        td.JoinSettings.Any = EAnyJoinSettings::Right;
        UNIT_ASSERT_EXCEPTION_CONTAINS(Test(std::move(td), BlockJoin), yexception,
                                       "ANY join does not support join filters");
    }

    Y_UNIT_TEST_TWIN(TestAnyJoinRejectsMark, BlockJoin) {
        auto td = MarkJoinTwoValuedTestData();
        td.JoinSettings.Any = EAnyJoinSettings::Right;
        UNIT_ASSERT_EXCEPTION_CONTAINS(Test(std::move(td), BlockJoin), yexception, "mark join does not support ANY");
    }

    Y_UNIT_TEST(TestSerializedListKeySpilling) {
        Test(SerializedListKeySpillingTestData(), false);
    }

    Y_UNIT_TEST_TWIN(TestBasicPassthrough, BlockJoin) {
        Test(BasicInnerJoinTestData(), BlockJoin);
    }

    // FromFlow compiles its input. Without a codegen stub on the join this throws TNoCodegen.
    Y_UNIT_TEST_LLVM(ScalarHashJoinUnderCodegen) {
        TDqSetup<LLVM> setup;
        const TVector<ui64> leftKeys = {1, 2, 3};
        const TVector<TString> leftValues = {"a", "b", "c"};
        const TVector<ui64> rightKeys = {2, 3, 4};
        const TVector<TString> rightValues = {"B", "C", "D"};
        const TVector<ui64> expectedKeys = {2, 3};
        const TVector<TString> expectedLeft = {"b", "c"};
        const TVector<TString> expectedRight = {"B", "C"};

        const auto left = ConvertVectorsToTuples(setup, leftKeys, leftValues);
        const auto right = ConvertVectorsToTuples(setup, rightKeys, rightValues);
        const auto expected = ConvertVectorsToTuples(setup, expectedKeys, expectedLeft, expectedKeys, expectedRight);

        auto& pb = setup.GetDqProgramBuilder();
        const auto leftColumns = AS_TYPE(TTupleType, AS_TYPE(TListType, left.Type)->GetItemType())->GetElements();
        const auto rightColumns = AS_TYPE(TTupleType, AS_TYPE(TListType, right.Type)->GetItemType())->GetElements();
        const auto leftArg = pb.Arg(left.Type);
        const auto rightArg = pb.Arg(right.Type);
        const ui32 leftRenames[] = {0, 0, 1, 1};
        const ui32 rightRenames[] = {0, 2, 1, 3};
        const auto join = pb.FromFlow(pb.DqScalarHashJoin(
            ToWideFlow(pb, leftArg), ToWideFlow(pb, rightArg), EJoinKind::Inner, {0}, {0}, leftRenames, rightRenames,
            pb.NewFlowType(pb.NewMultiType({leftColumns[0], leftColumns[1], rightColumns[0], rightColumns[1]}))));

        auto graph = setup.BuildGraph(join, {leftArg.GetNode(), rightArg.GetNode()});
        if (NYql::NCodegen::ICodegen::IsCodegenAvailable()) {
            const auto expectedStatus = LLVM ? ECompileStatus::Compiled : ECompileStatus::NoCompilationStarted;
            UNIT_ASSERT_C(setup.Pattern->GetCompileStatus() == expectedStatus,
                static_cast<int>(setup.Pattern->GetCompileStatus()));
        }
        graph->GetEntryPoint(0, false)->SetValue(graph->GetContext(), NUdf::TUnboxedValue(left.Value));
        graph->GetEntryPoint(1, false)->SetValue(graph->GetContext(), NUdf::TUnboxedValue(right.Value));
        CompareListAndStreamIgnoringOrder(expected, *graph);
    }

    Y_UNIT_TEST_TWIN(TestOutputRowsOperatorStat, BlockJoin) {
        TestOutputRowsOperatorStat(BasicInnerJoinTestData(), BlockJoin);
        TestOutputRowsOperatorStat(EmptyInnerJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestCrossPassthrough, BlockJoin) {
        Test(CrossJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMixedKeysPassthrough, BlockJoin) {
        Test(MixedKeysInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinIntAndOptionalIntKey, BlockJoin) {
        Test(InnerJoinIntAndOptionalIntKeyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNulls, BlockJoin) {
        Test(InnerJoinEqualNullsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsAfterTupleKey, BlockJoin) {
        Test(InnerJoinEqualNullsAfterTupleKeyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsAfterTupleKeyLeftIsBuild, BlockJoin) {
        Test(InnerJoinEqualNullsAfterTupleKeyLeftIsBuildTestData(), BlockJoin);
    }

    // arrow builders zero null slotsPoison
    // poison leftover so hash/equality cannot
    // rely on that and must canonicalize EqualNulls NULLs
    Y_UNIT_TEST(TestInnerJoinEqualNullsDistinctNullSlotData) {
        TJoinTestData td = InnerJoinEqualNullsTestData();
        auto descr = MakeJoinDescription(td);
        auto dummy = td.Setup->BuildGraph(td.Setup->PgmBuilder->NewDataLiteral<ui64>(0));
        auto& ctx = dummy->GetContext();
        NUdf::TUnboxedValue leftBlocks = ToBlocks(ctx, td.BlockSize, descr.LeftSource.ColumnTypes, td.Left.Value);
        NUdf::TUnboxedValue rightBlocks = ToBlocks(ctx, td.BlockSize, descr.RightSource.ColumnTypes, td.Right.Value);
        PoisonNullUi64Slots(leftBlocks, td.LeftKeyColmns[0], 0x1111111111111111ull);
        PoisonNullUi64Slots(rightBlocks, td.RightKeyColmns[0], 0x2222222222222222ull);
        descr.InputsAreBlocks = true;
        descr.LeftSource.ValuesList = leftBlocks;
        descr.RightSource.ValuesList = rightBlocks;

        THolder<IComputationGraph> got = ConstructJoinGraphStream(
            td.Kind, ETestedJoinAlgo::kBlockHash, descr, true, td.JoinSettings);
        CompareListAndBlockStreamIgnoringOrder(td.Result, *got);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsNullVsZero, BlockJoin) {
        Test(InnerJoinEqualNullsNullVsZeroTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsCompositeKey, BlockJoin) {
        Test(InnerJoinEqualNullsCompositeKeyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinEqualNulls, BlockJoin) {
        Test(LeftJoinEqualNullsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsSecondKeyOnly, BlockJoin) {
        Test(InnerJoinEqualNullsSecondKeyOnlyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinEqualNullsSecondKeyOnlyLeftIsBuild, BlockJoin) {
        Test(InnerJoinEqualNullsSecondKeyOnlyLeftIsBuildTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinNullKeysDoNotMatchByDefault, BlockJoin) {
        Test(InnerJoinNullKeysDoNotMatchByDefaultTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestNarrowNullBuildKeysAllJoinKinds, BlockJoin) {
        for (EJoinKind kind : {EJoinKind::Inner, EJoinKind::Left, EJoinKind::LeftSemi, EJoinKind::LeftOnly}) {
            for (NMiniKQL::EBuildSide buildSide : {NMiniKQL::EBuildSide::Right, NMiniKQL::EBuildSide::Left}) {
                for (bool allNullBuild : {false, true}) {
                    Test(NarrowNullBuildKeysTestData(kind, buildSide, allNullBuild), BlockJoin);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinOptionalTupleWithInnerNull, BlockJoin) {
        Test(CompositeNullTupleKeyTestData(EJoinKind::Left, true, false), BlockJoin);
        Test(CompositeNullTupleKeyTestData(EJoinKind::Left, true, true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinOptionalTupleWithInnerNull, BlockJoin) {
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, true, false), BlockJoin);
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, true, true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinTupleWithInnerNull, BlockJoin) {
        Test(CompositeNullTupleKeyTestData(EJoinKind::Left, false, false), BlockJoin);
        Test(CompositeNullTupleKeyTestData(EJoinKind::Left, false, true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinTupleWithInnerNull, BlockJoin) {
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, false, false), BlockJoin);
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, false, true), BlockJoin);
    }

    Y_UNIT_TEST_QUAD(TestTupleKeyWithNullPayloadFilter, BlockJoin, LeftIsBuild) {
        auto td = CompositeNullTupleKeyTestData(EJoinKind::Inner, false, LeftIsBuild);
        td.LeftFilter = [setup = td.Setup.get()](TRuntimeNode::TList row) {
            auto& pb = setup->GetDqProgramBuilder();
            return pb.Not(pb.Exists(row[0]));
        };
        Test(std::move(td), BlockJoin);
    }

    Y_UNIT_TEST_QUAD(TestInnerJoinTupleEqualNulls, BlockJoin, LeftIsBuild) {
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, false, LeftIsBuild, true), BlockJoin);
        Test(CompositeNullTupleKeyTestData(EJoinKind::Inner, true, LeftIsBuild, true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinDoubleKeys, BlockJoin) {
        Test(InnerJoinDoubleKeysTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinOptionalFloatAndIntKeys, BlockJoin) {
        Test(InnerJoinOptionalFloatAndIntKeysTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestEmptyFlows, BlockJoin) {
        Test(EmptyInnerJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestEmptyLeft, BlockJoin) {
        Test(EmptyLeftInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestEmptyRight, BlockJoin) {
        Test(EmptyRightInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftKind, BlockJoin) {
        Test(LeftJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinNarrowRowWithFlags, BlockJoin) {
        Test(LeftJoinNarrowRowWithFlagsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinWithMatches, BlockJoin) {
        Test(LeftJoinWithMatchesTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinNullColumn, BlockJoin) {
        Test(LeftJoinNullColumnTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpilling, BlockJoin) {
        Test(LeftJoinSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpillingTwoKeys, BlockJoin) {
        Test(LeftJoinSpillingTwoKeysTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpillingMultiKey, BlockJoin) {
        Test(LeftJoinSpillingMultiKeyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftKindLeftIsBuild, BlockJoin) {
        Test(LeftJoinTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinWithMatchesLeftIsBuild, BlockJoin) {
        Test(LeftJoinWithMatchesTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinInplaceBuildRowLeftIsBuild, BlockJoin) {
        Test(LeftJoinInplaceBuildRowLeftIsBuildTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpillingLeftIsBuild, BlockJoin) {
        Test(LeftJoinSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpillingTwoKeysLeftIsBuild, BlockJoin) {
        Test(LeftJoinSpillingTwoKeysTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftJoinSpillingMultiKeyLeftIsBuild, BlockJoin) {
        Test(LeftJoinSpillingMultiKeyTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLargeBothSidesLeftSpillingLeftIsBuild, BlockJoin) {
        Test(LargeBothSidesLeftSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST(TestSlicedBlocksLeftSpillingLeftIsBuild) {
        Test(SlicedBlocksLeftSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLargeBothSidesInnerSpilling) {
        Test(LargeBothSidesInnerSpillingTestData(), true);
    }

    Y_UNIT_TEST_TWIN(TestLargeBothSidesLeftSpilling, BlockJoin) {
        Test(LargeBothSidesLeftSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestSlicedBlocksInnerSpilling) {
        Test(SlicedBlocksInnerSpillingTestData(), true);
    }

    Y_UNIT_TEST(TestSlicedBlocksLeftSpilling) {
        Test(SlicedBlocksLeftSpillingTestData(), true);
    }

    Y_UNIT_TEST_TWIN(TestFullKind, BlockJoin) {
        for (const auto side : {EBuildSide::Left, EBuildSide::Right}) {
            auto td = FullTestData();
            td.JoinSettings.BuildSide = side;
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(TestFullEmptySide, BlockJoin) {
        for (const bool grid : {false, true}) {
            for (const auto makeData : {FullBehavesAsLeftIfRightEmptyTestData, FullBehavesAsRightIfLeftEmptyTestData,
                                        FullBothEmptyTestData}) {
                auto td = makeData();
                if (grid) {
                    AsKeylessJoin(td, EJoinKind::Full);
                }
                Test(std::move(td), BlockJoin);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestFullFilters, BlockJoin) {
        using TColumn = TVector<std::optional<ui64>>;
        for (const auto side : {EBuildSide::Left, EBuildSide::Right}) {
            for (const bool grid : {false, true}) {
                TJoinTestData td;
                auto& setup = *td.Setup;
                td.Kind = EJoinKind::Full;
                td.JoinSettings.BuildSide = side;
                if (grid) {
                    AsKeylessJoin(td, td.Kind);
                }
                td.Left = ConvertVectorsToTuples(setup, TVector<ui64>{1, 1, 1, 2}, TVector<ui64>{5, 15, 25, 50});
                td.Right = ConvertVectorsToTuples(setup, TVector<ui64>{1, 1, 1, 3}, TVector<ui64>{10, 20, 20, 90});
                td.LeftFilter = GreaterThanConstFilter(&setup, 1, 5);
                td.RightFilter = LessThanConstFilter(&setup, 1, 90);
                td.CommonFilter = RightGreaterThanLeftFilter(&setup, 1);
                // Only 15 matches, twice. Each rejected row must survive exactly once.
                td.Result = ConvertVectorsToTuples(setup,
                    TColumn{1, 1, 1, 1, 2, {}, {}}, TColumn{15, 15, 5, 25, 50, {}, {}},
                    TColumn{1, 1, {}, {}, {}, 1, 3}, TColumn{20, 20, {}, {}, {}, 10, 90});
                Test(std::move(td), BlockJoin);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestFullNullKeys, BlockJoin) {
        using TColumn = TVector<std::optional<ui64>>;
        for (const bool equalNulls : {false, true}) {
            TJoinTestData td;
            td.Kind = EJoinKind::Full;
            auto& setup = *td.Setup;
            td.Left = ConvertVectorsToTuples(setup, TColumn{{}, 1}, TVector<ui64>{10, 11});
            td.Right = ConvertVectorsToTuples(setup, TColumn{{}, 1}, TVector<ui64>{20, 21});
            if (equalNulls) {
                td.JoinSettings.EqualNullsKeys = {0};
                td.Result = ConvertVectorsToTuples(setup, TColumn{{}, 1}, TColumn{10, 11}, TColumn{{}, 1}, TColumn{20, 21});
            } else {
                td.Result = ConvertVectorsToTuples(setup, TColumn{{}, {}, 1}, TColumn{10, {}, 11},
                                                    TColumn{{}, {}, 1}, TColumn{{}, 20, 21});
            }
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(TestFullSpilling, BlockJoin) {
        for (const bool grid : {false, true}) {
            for (const auto side : {EBuildSide::Left, EBuildSide::Right}) {
                Test(FullSpillingTestData(grid, side), BlockJoin);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestFullGridSlowSpiller, BlockJoin) {
        for (const auto side : {EBuildSide::Left, EBuildSide::Right}) {
            TestWithSlowSpiller(FullSpillingTestData(true, side), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(TestFullGridZeroWidth, BlockJoin) {
        for (const auto rightSize : {0, 3}) {
            TJoinTestData td;
            AsKeylessJoin(td, EJoinKind::Full);
            td.Renames = {};
            td.Left = MakeZeroWidthRows(*td.Setup, 2);
            td.Right = MakeZeroWidthRows(*td.Setup, rightSize);
            td.Result = MakeZeroWidthRows(*td.Setup, rightSize ? 6 : 2);
            Test(std::move(td), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(TestHashZeroArgFilters, BlockJoin) {
        enum class EFilterSlot { Left, Right, Common };
        const TVector<std::optional<bool>> verdicts = {true, false, std::nullopt};
        for (const auto slot : {EFilterSlot::Left, EFilterSlot::Right, EFilterSlot::Common}) {
            for (const auto buildSide : {EBuildSide::Right, EBuildSide::Left}) {
                for (const auto verdict : verdicts) {
                    TJoinTestData td;
                    auto* setup = td.Setup.get();
                    AsKeylessJoin(td, EJoinKind::Full);
                    td.JoinSettings.BuildSide = buildSide;
                    td.Renames = {};
                    td.Left = MakeZeroWidthRows(*setup, 2);
                    td.Right = MakeZeroWidthRows(*setup, 3);
                    td.Result = MakeZeroWidthRows(*setup, verdict.value_or(false) ? 6 : 5);
                    auto makeConst = [setup, verdict]() -> TRuntimeNode {
                        auto& pb = setup->GetDqProgramBuilder();
                        if (!verdict) {
                            return pb.NewEmptyOptional(pb.NewOptionalType(pb.NewDataType(NUdf::EDataSlot::Bool)));
                        }
                        return pb.NewDataLiteral<bool>(*verdict);
                    };
                    if (slot == EFilterSlot::Left) {
                        td.LeftFilter = [makeConst](TRuntimeNode::TList) { return makeConst(); };
                    } else if (slot == EFilterSlot::Right) {
                        td.RightFilter = [makeConst](TRuntimeNode::TList) { return makeConst(); };
                    } else {
                        td.CommonFilter = [makeConst](TRuntimeNode::TList, TRuntimeNode::TList) { return makeConst(); };
                    }
                    Test(std::move(td), BlockJoin);
                }
            }
        }
        for (const auto verdict : verdicts) {
            TJoinTestData td;
            auto* setup = td.Setup.get();
            AsKeylessJoin(td, EJoinKind::Full);
            td.JoinSettings.BuildSide = EBuildSide::Right;
            td.Renames = {{0, EJoinSide::kRight}};
            td.Left = MakeZeroWidthRows(*setup, 2);
            td.Right = ConvertVectorsToTuples(*setup, TVector<ui64>{1, 2, 3});
            if (verdict.value_or(false)) {
                td.Result = ConvertVectorsToTuples(*setup, TVector<std::optional<ui64>>{1, 1, 2, 2, 3, 3});
            } else {
                td.Result = ConvertVectorsToTuples(*setup, TVector<std::optional<ui64>>{std::nullopt, std::nullopt, 1, 2, 3});
            }
            td.LeftFilter = [setup, verdict](TRuntimeNode::TList) -> TRuntimeNode {
                auto& pb = setup->GetDqProgramBuilder();
                if (!verdict) {
                    return pb.NewEmptyOptional(pb.NewOptionalType(pb.NewDataType(NUdf::EDataSlot::Bool)));
                }
                return pb.NewDataLiteral<bool>(*verdict);
            };
            Test(std::move(td), BlockJoin);
        }
    }

    // Y_UNIT_TEST_TWIN(TestRightKind, BlockJoin) {
    //     Test(RightJoinTestData(), BlockJoin);
    // }

    // Y_UNIT_TEST_TWIN(TestExclusionKind, BlockJoin) {
    //     Test(ExclusionTestData(), BlockJoin);
    // }

    Y_UNIT_TEST_TWIN(TestLeftSemiKind, BlockJoin) {
        Test(LeftSemiTestData(), BlockJoin);
    }

    // Y_UNIT_TEST_TWIN(TestRightSemiKind, BlockJoin) {
    //     Test(RightSemiTestData(), BlockJoin);
    // }

    Y_UNIT_TEST_TWIN(TestLeftOnlyKind, BlockJoin) {
        Test(LeftOnlyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftSemiKindLeftIsBuild, BlockJoin) {
        Test(LeftSemiTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftOnlyKindLeftIsBuild, BlockJoin) {
        Test(LeftOnlyTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftSemiDuplicateKeys, BlockJoin) {
        Test(LeftSemiDuplicateKeysTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftSemiDuplicateKeysLeftIsBuild, BlockJoin) {
        Test(LeftSemiDuplicateKeysTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestSwappedKeyColumnsLeftSemiLeftIsBuild, BlockJoin) {
        Test(SwappedKeyColumnsLeftSemiTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftSemiSpillingLeftIsBuild, BlockJoin) {
        Test(LeftSemiSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestLeftOnlySpillingLeftIsBuild, BlockJoin) {
        Test(LeftOnlySpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoValued, BlockJoin) {
        Test(MarkJoinTwoValuedTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinThreeValued, BlockJoin) {
        Test(MarkJoinThreeValuedTestData(false), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinThreeValuedRightHasNull, BlockJoin) {
        Test(MarkJoinThreeValuedTestData(true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTaggedKey, BlockJoin) {
        Test(MarkJoinTaggedKeyTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinEmptyRight, BlockJoin) {
        Test(MarkJoinEmptyRightTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinCorrelated, BlockJoin) {
        Test(MarkJoinCorrelatedTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinCorrelatedRequiredProbe, BlockJoin) {
        Test(MarkJoinCorrelatedRequiredProbeTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinCorrelatedEqualNulls, BlockJoin) {
        Test(MarkJoinCorrelatedEqualNullsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinBigStringGroups, BlockJoin) {
        Test(MarkJoinBigStringGroupsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinSpilling, BlockJoin) {
        Test(MarkJoinSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinSpillingSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinSpillingRightHasNull, BlockJoin) {
        Test(MarkJoinSpillingTestData(true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinSpillingRightHasNullSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinSpillingTestData(true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinCorrelatedSpilling, BlockJoin) {
        Test(MarkJoinCorrelatedSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinCorrelatedSpillingSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinCorrelatedSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKey, BlockJoin) {
        Test(MarkJoinMultiKeyTestData(false), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyRightHasNull, BlockJoin) {
        Test(MarkJoinMultiKeyTestData(true), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomCorrelated, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinCorrelatedCase(false)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomCorrelatedSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinCorrelatedCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomCorrelatedSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinRandomTestData(MarkJoinCorrelatedCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomBigGroupsSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinBigGroupsCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomEqualNullsGroup, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinEqualNullsGroupCase(false)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRandomEqualNullsGroupSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinEqualNullsGroupCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyUncorrelated, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinUncorrelatedCase(false)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyUncorrelatedSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinUncorrelatedCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyUncorrelatedSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinRandomTestData(MarkJoinUncorrelatedCase(true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinRejectsEqualNullsMarkKey, BlockJoin) {
        auto td = MarkJoinMultiKeyTestData(false);
        td.JoinSettings.EqualNullsKeys = {1};
        auto descr = MakeJoinDescription(td);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ConstructJoinGraphStream(td.Kind, BlockJoin ? ETestedJoinAlgo::kBlockHash : ETestedJoinAlgo::kScalarHash,
                                     descr, true, td.JoinSettings),
            yexception, "mark key must not use EqualNulls");
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksCorrelated, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinCorrelatedCase(false, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksCorrelatedSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinCorrelatedCase(true, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksCorrelatedSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinRandomTestData(MarkJoinCorrelatedCase(true, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksBigGroupsSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinBigGroupsCase(true, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksEqualNullsGroup, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinEqualNullsGroupCase(false, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinTwoMarksEqualNullsGroupSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinEqualNullsGroupCase(true, true)), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyBigUncorrelatedSpilling, BlockJoin) {
        Test(MarkJoinRandomTestData(MarkJoinBigUncorrelatedCase()), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestMarkJoinMultiKeyBigUncorrelatedSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(MarkJoinRandomTestData(MarkJoinBigUncorrelatedCase()), BlockJoin);
    }

    // Y_UNIT_TEST_TWIN(TestRightOnlyKind, BlockJoin) {
    //     Test(RightOnlyTestData(), BlockJoin);
    // }
    Y_UNIT_TEST_TWIN(TestInnerRenamesKind, BlockJoin) {
        Test(InnerJoinRenamesTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestSwappedKeyColumnsInner, BlockJoin) {
        Test(SwappedKeyColumnsInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestSwappedKeyColumnsLeftSemi, BlockJoin) {
        Test(SwappedKeyColumnsLeftSemiTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestBlockJoinScalarColumn) {
        Test(ScalarPayloadInnerJoinTestData(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftFilter, BlockJoin) {
        Test(LeftFilterInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashRightFilter, BlockJoin) {
        Test(RightFilterInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCommonFilter, BlockJoin) {
        Test(CommonFilterInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCommonFilterReversed, BlockJoin) {
        Test(CommonFilterReversedInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashAllFilters, BlockJoin) {
        Test(AllFiltersInnerTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftJoinLeftFilter, BlockJoin) {
        Test(LeftJoinLeftFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftJoinCommonFilter, BlockJoin) {
        Test(LeftJoinCommonFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftSemiJoinLeftFilter, BlockJoin) {
        Test(LeftSemiLeftFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftSemiJoinCommonFilter, BlockJoin) {
        Test(LeftSemiCommonFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftOnlyJoinLeftFilter, BlockJoin) {
        Test(LeftOnlyLeftFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftOnlyJoinCommonFilter, BlockJoin) {
        Test(LeftOnlyCommonFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftJoinLeftFilterLeftIsBuild, BlockJoin) {
        Test(LeftJoinLeftFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftJoinCommonFilterLeftIsBuild, BlockJoin) {
        Test(LeftJoinCommonFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftSemiJoinLeftFilterLeftIsBuild, BlockJoin) {
        Test(LeftSemiLeftFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftSemiJoinCommonFilterLeftIsBuild, BlockJoin) {
        Test(LeftSemiCommonFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftOnlyJoinLeftFilterLeftIsBuild, BlockJoin) {
        Test(LeftOnlyLeftFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashLeftOnlyJoinCommonFilterLeftIsBuild, BlockJoin) {
        Test(LeftOnlyCommonFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinCommonFilter, BlockJoin) {
        Test(KeylessJoinCommonFilterTestData(EJoinKind::Left), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinCommonFilterLeftIsBuild, BlockJoin) {
        Test(KeylessLeftJoinCommonFilterTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftSemiJoinCommonFilter, BlockJoin) {
        Test(KeylessJoinCommonFilterTestData(EJoinKind::LeftSemi), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftOnlyJoinCommonFilter, BlockJoin) {
        Test(KeylessJoinCommonFilterTestData(EJoinKind::LeftOnly), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinEmptyRight, BlockJoin) {
        Test(KeylessLeftJoinEmptyRightTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinSpillingRightIsBuild, BlockJoin) {
        Test(KeylessPreservedProbeSpillingTestData(EJoinKind::Left), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinSpillingSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(KeylessPreservedProbeSpillingTestData(EJoinKind::Left), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftSemiJoinSpillingRightIsBuild, BlockJoin) {
        Test(KeylessPreservedProbeSpillingTestData(EJoinKind::LeftSemi), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftOnlyJoinSpillingRightIsBuild, BlockJoin) {
        Test(KeylessPreservedProbeSpillingTestData(EJoinKind::LeftOnly), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinSpillingLeftIsBuild, BlockJoin) {
        Test(KeylessLeftJoinSpillingLeftIsBuildTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessInnerJoin, BlockJoin) {
        Test(TrueKeylessInnerJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessInnerJoinCommonFilter, BlockJoin) {
        Test(KeylessJoinCommonFilterTestData(EJoinKind::Inner), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoin, BlockJoin) {
        Test(TrueCrossJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyLeft, BlockJoin) {
        Test(EmptyLeftCrossJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyRight, BlockJoin) {
        Test(EmptyRightCrossJoinTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinCommonFilter, BlockJoin) {
        Test(CrossJoinCommonFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestHashCrossJoinSingletonBlocks) {
        for (bool leftBuild : {false, true}) {
            for (bool nullThreshold : {false, true}) {
                TJoinTestData td;
                auto& setup = *td.Setup;
                using TVals = TVector<std::optional<ui64>>;
                auto probe = ConvertVectorsToTuples(setup, TVector<ui64>{1, 2, 3, 4, 5},
                                                           TVals{1, std::nullopt, 3, 4, 0});
                auto build = ConvertVectorsToTuples(setup, TVector<ui64>{8},
                                                           nullThreshold ? TVals{std::nullopt} : TVals{3});
                td.Left = std::move(leftBuild ? build : probe);
                td.Right = std::move(leftBuild ? probe : build);
                td.JoinSettings.BuildSide = leftBuild ? EBuildSide::Left : EBuildSide::Right;
                td.BlockSize = 2;
                td.SliceBlocks = true;
                td.CommonFilter = leftBuild ? LeftGreaterThanRightFilter(td.Setup.get(), 1)
                                            : RightGreaterThanLeftFilter(td.Setup.get(), 1);
                AsCrossJoin(td);
                if (nullThreshold) {
                    td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{}, TVals{}, TVector<ui64>{}, TVals{});
                } else if (leftBuild) {
                    td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{8, 8}, TVals{3, 3},
                                                       TVector<ui64>{1, 5}, TVals{1, 0});
                } else {
                    td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{1, 5}, TVals{1, 0},
                                                       TVector<ui64>{8, 8}, TVals{3, 3});
                }
                Test(std::move(td), true);
            }
        }
    }

    Y_UNIT_TEST(TestHashCrossJoinSingletonScaled) {
        TJoinTestData td;
        auto& setup = *td.Setup;
        td.Left = ConvertVectorsToTuples(setup, TVector<TString>{"a", "b", "c"}, TVector<double>{1, 5, 6});
        td.Right = ConvertVectorsToTuples(setup, TVector<ui64>{9}, TVector<double>{10});
        td.Result = ConvertVectorsToTuples(setup, TVector<TString>{"c"}, TVector<double>{6},
                                           TVector<ui64>{9}, TVector<double>{10});
        td.CommonFilter = [setup = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) {
            auto& pb = setup->GetDqProgramBuilder();
            return pb.Greater(left[1], pb.Mul(pb.NewDataLiteral<double>(0.5), right[1]));
        };
        AsCrossJoin(td);
        Test(std::move(td), true);
    }

    Y_UNIT_TEST(TestHashCrossJoinSingletonReplay) {
        auto td = CrossJoinCommonFilterTestData();
        td.BlockSize = 1;
        Test(std::move(td), true);
    }

    Y_UNIT_TEST(TestHashCrossJoinSingletonEmpty) {
        auto td = EmptyRightCrossJoinTestData();
        td.CommonFilter = RightGreaterThanLeftFilter(td.Setup.get(), 0);
        Test(std::move(td), true);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinLeftFilter, BlockJoin) {
        Test(CrossJoinLeftFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinRightFilter, BlockJoin) {
        Test(CrossJoinRightFilterTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinFilterRejectsAll, BlockJoin) {
        Test(CrossJoinFilterRejectsAllTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinAllFilters, BlockJoin) {
        Test(CrossJoinAllFiltersTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinLeftIsBuild, BlockJoin) {
        Test(TrueCrossJoinTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinSpilling, BlockJoin) {
        Test(CrossJoinSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinZeroWidthRight, BlockJoin) {
        Test(CrossJoinZeroWidthRightTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinZeroWidthLeft, BlockJoin) {
        Test(CrossJoinZeroWidthLeftTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinZeroWidthBothEmptyOutput, BlockJoin) {
        Test(CrossJoinZeroWidthBothEmptyOutputTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinSpillingLeftIsBuild, BlockJoin) {
        Test(CrossJoinSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinManyBucketsSpilling, BlockJoin) {
        Test(CrossJoinManyBucketsSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinManyBucketsSpillingLeftIsBuild, BlockJoin) {
        Test(CrossJoinManyBucketsSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyProbeSpilling, BlockJoin) {
        Test(CrossJoinEmptyProbeSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyProbeSpillingLeftIsBuild, BlockJoin) {
        Test(CrossJoinEmptyProbeSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyBuildSpilling, BlockJoin) {
        Test(CrossJoinEmptyBuildSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyBuildSpillingLeftIsBuild, BlockJoin) {
        Test(CrossJoinEmptyBuildSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinCommonFilterSpilling, BlockJoin) {
        Test(CrossJoinCommonFilterSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinBothSidesSpilling, BlockJoin) {
        Test(CrossJoinBothSidesSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinBothSidesSpillingLeftIsBuild, BlockJoin) {
        Test(CrossJoinBothSidesSpillingTestDataLeftIsBuild(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinLeftFilterSpilling, BlockJoin) {
        Test(CrossJoinLeftFilterSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinRightFilterSpilling, BlockJoin) {
        Test(CrossJoinRightFilterSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinAllFiltersSpilling, BlockJoin) {
        Test(CrossJoinAllFiltersSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinFilterRejectsAllSpilling, BlockJoin) {
        Test(CrossJoinFilterRejectsAllSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinSpillingSlowSpiller, BlockJoin) {
        TestWithSlowSpiller(CrossJoinSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestBlockSpilling) {
        Test(SpillingTestData(), true);
    }
    Y_UNIT_TEST(TestFinalDumpSpillingIsBatched) {
        RunFinalDumpSpillingIsBatchedTest();
    }

    Y_UNIT_TEST(TestBlockJoinWithoutSpilling) {
        Test(BasicInnerJoinTestData(), true, false);
    }
    Y_UNIT_TEST(TestBigStrings) {
        Test(BigStringsTestData(), true);
    }
    Y_UNIT_TEST(TestSmallStrings) {
        Test(SmallStringsTestData(), true);
    }
    Y_UNIT_TEST(TestOutputBufferBounded) {
        auto td = OutputBufferBoundedTestData();
        AssertOutputBufferBounded(MeasureOutputBlocks(td), 200 * 200);
    }

    Y_UNIT_TEST(TestHighFanoutInnerJoin) {
        Test(HighFanoutInnerJoinTestData(), true);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedHighFanout) {
        auto td = HighFanoutInnerJoinTestData();
        AssertOutputBufferBounded(MeasureOutputBlocks(td), HighFanoutBuildRows);
    }

    // Thousands of narrow rows fit in one block, while a few dozen wide rows already fill it.
    // A row-based limit cannot do both: it would either fragment the narrow case or let the wide
    // case grow a block to tens of megabytes.
    Y_UNIT_TEST(TestOutputBufferBoundedNarrowRows) {
        auto td = NarrowRowsHighFanoutTestData();
        const auto stats = MeasureOutputBlocks(td);
        AssertOutputBufferBounded(stats, NarrowRowsFanout);
        UNIT_ASSERT_GT(stats.MaxBlockRows, 2000);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedWideRows) {
        auto td = WideRowsHighFanoutTestData();
        const auto stats = MeasureOutputBlocks(td);
        AssertOutputBufferBounded(stats, WideRowsFanout);
        UNIT_ASSERT_LT(stats.MaxBlockRows, 200);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedLeftSemiLeftIsBuild) {
        auto td = OutputBufferBoundedLeftIsBuildTestData(EJoinKind::LeftSemi);
        AssertOutputBufferBounded(MeasureOutputBlocks(td), OutputBufferBoundedLeftIsBuildRows);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedLeftOnlyLeftIsBuild) {
        auto td = OutputBufferBoundedLeftIsBuildTestData(EJoinKind::LeftOnly);
        AssertOutputBufferBounded(MeasureOutputBlocks(td), OutputBufferBoundedLeftIsBuildRows);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedLeftSemiSpillingLeftIsBuild) {
        auto td = LeftSemiSpillingTestDataLeftIsBuild();
        AssertOutputBufferBounded(MeasureOutputBlocks(td), 100000);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedCrossJoin) {
        auto td = CrossJoinOutputBufferBoundedTestData();
        AssertOutputBufferBounded(MeasureOutputBlocks(td), CrossJoinOutputBufferBoundedRows);
    }

    Y_UNIT_TEST(TestOutputBufferBoundedCrossJoinSpilling) {
        auto td = CrossJoinOutputBufferBoundedSpillingTestData();
        AssertOutputBufferBounded(MeasureOutputBlocks(td), 8 * 20000);
    }
}

Y_UNIT_TEST_SUITE(TDqHashJoinSettingsCompatibilityTest) {
    Y_UNIT_TEST(NewRuntimeReadsOldSettingsTuple) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        const auto oldSettings = pb.NewTuple({pb.NewDataLiteral(static_cast<ui32>(EBuildSide::Left))});

        const auto parsed = ParseHashJoinSettingsTuple(oldSettings);
        UNIT_ASSERT_EQUAL(parsed.BuildSide, EBuildSide::Left);
        UNIT_ASSERT(parsed.EqualNullsKeys.empty());
    }

    Y_UNIT_TEST(OldRuntimeIgnoresNewSettingsField) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        const TVector<ui32> keys = {0, 2};
        const auto newSettings = pb.NewTuple({
            pb.NewDataLiteral(static_cast<ui32>(EBuildSide::Left)),
            pb.AsTuple(keys),
        });
        const auto* tuple = AS_VALUE(TTupleLiteral, newSettings);

        // This is exactly how the pre-EqualNulls runtime parsed settings.
        const auto oldBuildSide =
            static_cast<EBuildSide>(AS_VALUE(TDataLiteral, tuple->GetValue(0))->AsValue().Get<ui32>());
        UNIT_ASSERT_EQUAL(oldBuildSide, EBuildSide::Left);

        const auto parsed = ParseHashJoinSettingsTuple(newSettings);
        UNIT_ASSERT_VALUES_EQUAL(parsed.EqualNullsKeys, keys);
    }

    Y_UNIT_TEST(RuntimeReadsMarkSettings) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        const TVector<ui32> keys = {0};
        const auto markSettings = pb.NewTuple({
            pb.NewDataLiteral(static_cast<ui32>(EBuildSide::Right)),
            pb.AsTuple(keys),
            pb.NewDataLiteral<bool>(true),
            pb.AsTuple(TVector<ui32>{1, 2}),
        });

        const auto parsed = ParseHashJoinSettingsTuple(markSettings);
        UNIT_ASSERT_EQUAL(parsed.BuildSide, EBuildSide::Right);
        UNIT_ASSERT_VALUES_EQUAL(parsed.EqualNullsKeys, keys);
        UNIT_ASSERT(parsed.Mark);
        UNIT_ASSERT_VALUES_EQUAL(parsed.MarkKeys, (TVector<ui32>{1, 2}));
    }
}

namespace {

TJoinTestData NativeFilterNullsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<std::optional<i64>> leftVals = {std::nullopt, 5, 20, -10};
    TVector<ui64> rightKeys = {1, 2, 3, 4};
    TVector<std::optional<i64>> rightVals = {10, std::nullopt, 15, -20};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        return pb.Coalesce(
            pb.Or({
                pb.And({pb.Exists(left[1]), pb.Greater(left[1], right[1])}),
                pb.Not(pb.Exists(left[1])),
            }),
            pb.NewDataLiteral<bool>(false));
    };
    TVector<ui64> expLeftKeys = {1, 3, 4};
    TVector<std::optional<i64>> expLeftVals = {std::nullopt, 20, -10};
    TVector<ui64> expRightKeys = {1, 3, 4};
    TVector<std::optional<i64>> expRightVals = {10, 15, -20};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    return td;
}

TJoinTestData NativeFilterArithmeticTestData(EBuildSide buildSide) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<double> leftVals = {1.0, 5.0, 5.1, 10.0};
    TVector<ui64> rightKeys = {1};
    TVector<double> rightVals = {10.0};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.JoinSettings.BuildSide = buildSide;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        auto scaled = pb.Mul(pb.NewDataLiteral<double>(0.5), right[1]);
        auto cond1 = pb.Greater(left[1], scaled);
        auto cond2 = pb.Less(pb.Sub(left[1], pb.NewDataLiteral<double>(1.0)), right[1]);
        return pb.Coalesce(pb.And({cond1, cond2}), pb.NewDataLiteral<bool>(false));
    };
    TVector<ui64> expLeftKeys = {3, 4};
    TVector<double> expLeftVals = {5.1, 10.0};
    TVector<ui64> expRightKeys = {1, 1};
    TVector<double> expRightVals = {10.0, 10.0};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    AsCrossJoin(td);
    return td;
}

TJoinTestData NativeFilterRangeTestData(EBuildSide buildSide, bool reverseSub) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> keys = {1, 2, 3, 4, 5, 6};
    TVector<std::optional<i64>> left = {std::nullopt, 12, 10, 11, 19, 20};
    TVector<std::optional<i64>> right = {10, std::nullopt, 10, 10, 10, 10};
    td.Left = ConvertVectorsToTuples(setup, keys, left);
    td.Right = ConvertVectorsToTuples(setup, keys, right);
    td.Kind = EJoinKind::Inner;
    td.JoinSettings.BuildSide = buildSide;
    td.CommonFilter = [s = td.Setup.get(), reverseSub](TRuntimeNode::TList a, TRuntimeNode::TList b) {
        auto& pb = s->GetDqProgramBuilder();
        // Both limits equal 20 on this input. Constant minus column must
        // fall back for the entire expression, including the first comparison.
        auto upper = reverseSub ? pb.Sub(pb.NewDataLiteral<i64>(30), b[1])
                                : pb.Add(b[1], pb.NewDataLiteral<i64>(10));
        return pb.Coalesce(pb.And({pb.Greater(a[1], b[1]), pb.Less(a[1], upper)}),
                           pb.NewDataLiteral<bool>(false));
    };
    TVector<ui64> expectedKeys = {4, 5};
    TVector<std::optional<i64>> expectedLeft = {11, 19};
    TVector<std::optional<i64>> expectedRight = {10, 10};
    td.Result = ConvertVectorsToTuples(setup, expectedKeys, expectedLeft, expectedKeys, expectedRight);
    return td;
}

TJoinTestData NativeFilterStringsTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    const TString longA = TString(300, 'a') + "1";
    const TString longB = TString(300, 'a') + "2";
    const TString longC = TString(300, 'b') + "0";
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<TString> leftVals = {"alpha", "zeta", longA, longC};
    TVector<ui64> rightKeys = {1, 2, 3, 4};
    TVector<TString> rightVals = {"beta", "beta", longB, longB};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        return pb.Coalesce(pb.Less(left[1], right[1]), pb.NewDataLiteral<bool>(false));
    };
    TVector<ui64> expLeftKeys = {1, 3};
    TVector<TString> expLeftVals = {"alpha", longA};
    TVector<ui64> expRightKeys = {1, 3};
    TVector<TString> expRightVals = {"beta", longB};
    td.Result = ConvertVectorsToTuples(setup, expLeftKeys, expLeftVals, expRightKeys, expRightVals);
    return td;
}

TJoinTestData NativeFilterKindTestData(EJoinKind kind, EBuildSide buildSide) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<i64> leftVals = {10, 20, 30};
    TVector<ui64> rightKeys = {1, 2, 4};
    TVector<i64> rightVals = {5, 25, 100};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = kind;
    td.JoinSettings.BuildSide = buildSide;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        return pb.Coalesce(pb.Greater(left[1], right[1]), pb.NewDataLiteral<bool>(false));
    };

    if (kind == EJoinKind::Inner) {
        td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{1}, TVector<i64>{10}, TVector<ui64>{1}, TVector<i64>{5});
    } else if (kind == EJoinKind::Left) {
        td.Result = ConvertVectorsToTuples(
            setup,
            TVector<ui64>{1, 2, 3}, TVector<i64>{10, 20, 30},
            TVector<std::optional<ui64>>{1, std::nullopt, std::nullopt},
            TVector<std::optional<i64>>{5, std::nullopt, std::nullopt});
    } else if (kind == EJoinKind::Cross) {
        td.Result = ConvertVectorsToTuples(
            setup,
            TVector<ui64>{1, 2, 3, 3}, TVector<i64>{10, 20, 30, 30},
            TVector<ui64>{1, 1, 1, 2}, TVector<i64>{5, 5, 5, 25});
        AsCrossJoin(td);
    } else if (kind == EJoinKind::LeftSemi) {
        td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{1}, TVector<i64>{10});
        FilterRenamesForSemiAndOnlyJoins(td);
    } else if (kind == EJoinKind::LeftOnly) {
        td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{2, 3}, TVector<i64>{20, 30});
        FilterRenamesForSemiAndOnlyJoins(td);
    } else if (kind == EJoinKind::Full) {
        td.Result = ConvertVectorsToTuples(
            setup,
            TVector<std::optional<ui64>>{1, 2, 3, std::nullopt, std::nullopt},
            TVector<std::optional<i64>>{10, 20, 30, std::nullopt, std::nullopt},
            TVector<std::optional<ui64>>{1, std::nullopt, std::nullopt, 2, 4},
            TVector<std::optional<i64>>{5, std::nullopt, std::nullopt, 25, 100});
    }
    return td;
}

TJoinTestData NativeFilterUnwrapTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3};
    TVector<i64> leftVals = {10, 20, 30};
    TVector<ui64> rightKeys = {1, 2};
    TVector<std::optional<i64>> rightVals = {5, 25};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Left;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        auto rhs = pb.Unwrap(right[1], pb.NewDataLiteral<NUdf::EDataSlot::String>("rhs"), "test", 1, 1);
        return pb.Coalesce(
            pb.And({pb.Greater(left[1], rhs), pb.Less(left[1], pb.Add(rhs, pb.NewDataLiteral<i64>(10)))}),
            pb.NewDataLiteral<bool>(false));
    };
    td.Result = ConvertVectorsToTuples(
        setup,
        TVector<ui64>{1, 2, 3}, TVector<i64>{10, 20, 30},
        TVector<std::optional<ui64>>{1, std::nullopt, std::nullopt},
        TVector<std::optional<i64>>{5, std::nullopt, std::nullopt});
    return td;
}

TJoinTestData NativeFilterUnwrapNullTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2};
    TVector<i64> leftVals = {10, 20};
    TVector<ui64> rightKeys = {1, 2};
    TVector<std::optional<i64>> rightVals = {5, std::nullopt};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    td.CommonFilter = [s = td.Setup.get()](TRuntimeNode::TList left, TRuntimeNode::TList right) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        auto rhs = pb.Unwrap(right[1], pb.NewDataLiteral<NUdf::EDataSlot::String>("rhs"), "test", 1, 1);
        return pb.Coalesce(pb.Greater(left[1], rhs), pb.NewDataLiteral<bool>(false));
    };
    td.Result = ConvertVectorsToTuples(setup, TVector<ui64>{1}, TVector<i64>{10}, TVector<ui64>{1}, TVector<i64>{5});
    return td;
}

TJoinTestData NativeFilterFallbackTestData() {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TVector<ui64> leftKeys = {1, 2, 3, 4};
    TVector<ui64> leftVals = {3, 4, 6, 7};
    TVector<ui64> rightKeys = {1, 2, 3, 4};
    TVector<ui64> rightVals = {10, 20, 30, 40};
    td.Left = ConvertVectorsToTuples(setup, leftKeys, leftVals);
    td.Right = ConvertVectorsToTuples(setup, rightKeys, rightVals);
    td.Kind = EJoinKind::Inner;
    td.LeftFilter = [s = td.Setup.get()](TRuntimeNode::TList left) -> TRuntimeNode {
        auto& pb = s->GetDqProgramBuilder();
        return pb.Coalesce(
            pb.Equals(pb.Mod(left[1], pb.NewDataLiteral<ui64>(3)), pb.NewDataLiteral<ui64>(0)),
            pb.NewDataLiteral<bool>(false));
    };
    td.Result = ConvertVectorsToTuples(
        setup,
        TVector<ui64>{1, 3}, TVector<ui64>{3, 6},
        TVector<ui64>{1, 3}, TVector<ui64>{10, 30});
    return td;
}

}

Y_UNIT_TEST_SUITE(TDqNativeJoinFilterTest) {
    Y_UNIT_TEST(NativeFilterCompilerMatchesAndDeclines) {
        TDqSetup<false> setup;
        auto& pb = setup.GetDqProgramBuilder();
        auto* i64Type = pb.NewDataType(NUdf::TDataType<i64>::Id);
        auto* optI64Type = pb.NewOptionalType(i64Type);
        auto* dblType = pb.NewDataType(NUdf::TDataType<double>::Id);
        auto* strType = pb.NewDataType(NUdf::TDataType<char*>::Id);

        auto probeI64 = pb.Arg(optI64Type);
        auto buildI64 = pb.Arg(i64Type);
        auto probeDbl = pb.Arg(dblType);
        auto buildDbl = pb.Arg(dblType);
        auto probeStr = pb.Arg(strType);
        auto buildStr = pb.Arg(strType);

        THashMap<const TNode*, NNativeJoinFilter::TColRef> argMap;
        argMap.emplace(probeI64.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Probe, .UserIdx = 0});
        argMap.emplace(buildI64.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Build, .UserIdx = 0});
        argMap.emplace(probeDbl.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Probe, .UserIdx = 1});
        argMap.emplace(buildDbl.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Build, .UserIdx = 1});
        argMap.emplace(probeStr.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Probe, .UserIdx = 2});
        argMap.emplace(buildStr.GetNode(), NNativeJoinFilter::TColRef{.Side = ESide::Build, .UserIdx = 2});

        const auto cmp1 = pb.Coalesce(pb.Greater(probeDbl, pb.Mul(pb.NewDataLiteral<double>(0.5), buildDbl)), pb.NewDataLiteral<bool>(false));
        UNIT_ASSERT(static_cast<bool>(NNativeJoinFilter::TCompiler::TryCompile(cmp1, argMap)));

        const auto cmp2 = pb.And({
            pb.Or({pb.Greater(probeI64, buildI64), pb.Not(pb.Exists(probeI64))}),
            pb.LessOrEqual(probeStr, buildStr),
        });
        UNIT_ASSERT(static_cast<bool>(NNativeJoinFilter::TCompiler::TryCompile(cmp2, argMap)));

        const auto unsupported = pb.Equals(pb.Mod(buildI64, pb.NewDataLiteral<i64>(3)), pb.NewDataLiteral<i64>(0));
        UNIT_ASSERT(!static_cast<bool>(NNativeJoinFilter::TCompiler::TryCompile(unsupported, argMap)));

        const auto unwrapped = pb.Unwrap(probeI64, pb.NewDataLiteral<NUdf::EDataSlot::String>("unwrap"), "test", 1, 1);
        const auto unwrapCmp = pb.Coalesce(pb.Greater(unwrapped, buildI64), pb.NewDataLiteral<bool>(false));
        UNIT_ASSERT(static_cast<bool>(NNativeJoinFilter::TCompiler::TryCompile(unwrapCmp, argMap)));
    }

    Y_UNIT_TEST_TWIN(NativeFilterNullsAndThreeValuedLogic, BlockJoin) {
        Test(NativeFilterNullsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(NativeFilterArithmeticAndScale, BlockJoin) {
        for (EBuildSide buildSide : {EBuildSide::Right, EBuildSide::Left}) {
            Test(NativeFilterArithmeticTestData(buildSide), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(NativeFilterRangeAndFallback, BlockJoin) {
        for (EBuildSide buildSide : {EBuildSide::Right, EBuildSide::Left}) {
            Test(NativeFilterRangeTestData(buildSide, false), BlockJoin);
            Test(NativeFilterRangeTestData(buildSide, true), BlockJoin);
        }
    }

    Y_UNIT_TEST_TWIN(NativeFilterStringsEmbeddedAndOverflow, BlockJoin) {
        Test(NativeFilterStringsTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(NativeFilterAllJoinKinds, BlockJoin) {
        for (EBuildSide buildSide : {EBuildSide::Right, EBuildSide::Left}) {
            for (EJoinKind kind : {EJoinKind::Inner, EJoinKind::Left, EJoinKind::LeftSemi, EJoinKind::LeftOnly, EJoinKind::Cross, EJoinKind::Full}) {
                Test(NativeFilterKindTestData(kind, buildSide), BlockJoin);
            }
        }
    }

    Y_UNIT_TEST_TWIN(NativeFilterFallbackForUnsupportedExpr, BlockJoin) {
        Test(NativeFilterFallbackTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(NativeFilterUnwrapPresentValues, BlockJoin) {
        Test(NativeFilterUnwrapTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(NativeFilterUnwrapNullThrows, BlockJoin) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(Test(NativeFilterUnwrapNullTestData(), BlockJoin), TTerminateException,
                                       "Failed to unwrap empty optional");
    }
}
} // namespace NKikimr::NMiniKQL
