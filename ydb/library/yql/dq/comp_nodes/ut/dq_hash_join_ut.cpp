#include "utils/controlled_spiller.h"
#include "utils/dq_factories.h"
#include "utils/dq_setup.h"
#include "utils/preallocated_spiller.h"
#include "utils/utils.h"
#include <type_utils.h>
#include <ydb/library/yql/dq/comp_nodes/ut/join_perf/construct_join_graph.h>
#include <ydb/library/yql/dq/comp_nodes/dq_block_hash_join.h>
#include <ydb/library/yql/dq/comp_nodes/dq_join_common.h>
#include <yql/essentials/minikql/comp_nodes/ut/mkql_computation_node_ut.h>
#include <yql/essentials/minikql/computation/mock_spiller_factory_ut.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <arrow/util/bit_util.h>

#include <bit>
#include <limits>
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
               LeftSemiOrOnly(td.Kind) && indexAndSide.Side == EJoinSide::kRight;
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

[[maybe_unused]] TJoinTestData FullBehavesAsLeftIfRightEmptyTestData() {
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

[[maybe_unused]] TJoinTestData FullBehavesAsRightIfLeftEmptyTestData() {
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
    td.Kind = EJoinKind::Full;
    return td;
}

[[maybe_unused]] TJoinTestData FullTestData() {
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

// EqualNulls still distinguishes NULL from a present value (including 0).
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

TJoinTestData CompositeNullTupleKeyTestData(bool leftIsBuild) {
    TJoinTestData td;
    auto& setup = *td.Setup;
    TProgramBuilder& pb = *setup.PgmBuilder;
    TType* idType = pb.NewDataType(NUdf::TDataType<i32>::Id);
    TType* optInt = pb.NewOptionalType(idType);
    TType* keyType = pb.NewTupleType({optInt, optInt});
    const auto optI32 = [&](std::optional<i32> v) {
        return v ? pb.NewOptional(pb.NewDataLiteral<i32>(*v)) : pb.NewEmptyOptional(optInt);
    };
    const auto key = [&](std::optional<i32> x, std::optional<i32> y) {
        return pb.NewTuple({optI32(x), optI32(y)});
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

    td.Left = makeList(pb.NewTupleType({optInt, keyType}), std::move(leftRows));
    td.Right = makeList(pb.NewTupleType({idType, keyType}), std::move(rightRows));

    td.Result = makeList(pb.NewTupleType({optInt, keyType, idType, keyType}), {
        pb.NewTuple({optI32(std::nullopt), key(10, 0), pb.NewDataLiteral<i32>(-1), key(10, 0)}),
    });

    td.LeftKeyColmns = {1};
    td.RightKeyColmns = {1};
    td.Renames = {{0, EJoinSide::kLeft}, {1, EJoinSide::kLeft}, {0, EJoinSide::kRight}, {1, EJoinSide::kRight}};
    td.Kind = EJoinKind::Inner;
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
            if (!BlockJoin && side == EBuildSide::Left) {
                continue;
            }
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
            if (!BlockJoin && side == EBuildSide::Left) {
                continue;
            }
            for (const auto kind : {EJoinKind::Left, EJoinKind::LeftSemi, EJoinKind::LeftOnly}) {
                for (const bool equalNulls : {false, true}) {
                    if (!BlockJoin && equalNulls) {
                        continue;
                    }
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
            setup, std::move(sources), {.Build = false, .Probe = true}, [&](TSingleTuple row) {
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
            [&](TSingleTuple row) {
                const ui64 key = ReadUnaligned<ui64>(row.PackedData + layout->KeyColumnsOffset);
                UNIT_ASSERT_VALUES_EQUAL(pagesRead, key < 15 ? 1u : 2u);
                UNIT_ASSERT_VALUES_EQUAL(ReadUnaligned<ui64>(row.PackedData + layout->PayloadOffset), pagesRead - 1);
                keys.push_back(key);
            });
        UNIT_ASSERT_VALUES_EQUAL(writes, 8u);
        UNIT_ASSERT_VALUES_EQUAL(keys, FirstKeys(64));
    }

    Y_UNIT_TEST(TestAnyProbeReplayReleasesOtherPartitions) {
        TDqSetup<false, true> setup(GetDqNodeFactory(), {}, /*supportsSizedAllocators=*/true);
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
            setup, std::move(sources), {.Build = false, .Probe = true}, [&](TSingleTuple) { ++rows; });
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

    Y_UNIT_TEST_TWIN(TestAnyJoinEqualNulls, WithSpilling) {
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
            Test(std::move(td), true);
        }
    }

    Y_UNIT_TEST_TWIN(TestAnyJoinRejectsFilters, BlockJoin) {
        auto td = LeftFilterInnerTestData();
        td.JoinSettings.Any = EAnyJoinSettings::Right;
        UNIT_ASSERT_EXCEPTION_CONTAINS(Test(std::move(td), BlockJoin), yexception,
                                       "ANY join does not support join filters");
    }

    Y_UNIT_TEST_TWIN(TestBasicPassthrough, BlockJoin) {
        Test(BasicInnerJoinTestData(), BlockJoin);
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

    Y_UNIT_TEST(TestInnerJoinEqualNulls) {
        Test(InnerJoinEqualNullsTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST(TestInnerJoinEqualNullsAfterTupleKey) {
        Test(InnerJoinEqualNullsAfterTupleKeyTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST(TestInnerJoinEqualNullsAfterTupleKeyLeftIsBuild) {
        Test(InnerJoinEqualNullsAfterTupleKeyLeftIsBuildTestData(), /*blockJoin=*/true);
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

    Y_UNIT_TEST(TestInnerJoinEqualNullsNullVsZero) {
        Test(InnerJoinEqualNullsNullVsZeroTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST(TestInnerJoinEqualNullsCompositeKey) {
        Test(InnerJoinEqualNullsCompositeKeyTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST(TestLeftJoinEqualNulls) {
        Test(LeftJoinEqualNullsTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST(TestInnerJoinEqualNullsSecondKeyOnly) {
        Test(InnerJoinEqualNullsSecondKeyOnlyTestData(), /*blockJoin=*/true);
    }

    Y_UNIT_TEST_TWIN(TestInnerJoinNullKeysDoNotMatchByDefault, BlockJoin) {
        Test(InnerJoinNullKeysDoNotMatchByDefaultTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestNarrowNullBuildKeysAllJoinKinds) {
        for (EJoinKind kind : {EJoinKind::Inner, EJoinKind::Left, EJoinKind::LeftSemi, EJoinKind::LeftOnly}) {
            for (NMiniKQL::EBuildSide buildSide : {NMiniKQL::EBuildSide::Right, NMiniKQL::EBuildSide::Left}) {
                for (bool allNullBuild : {false, true}) {
                    Test(NarrowNullBuildKeysTestData(kind, buildSide, allNullBuild), true);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(TestTupleKeyWithNullPayloadFilter, BlockJoin) {
        for (bool leftIsBuild : {false, true}) {
            if (leftIsBuild && !BlockJoin) {
                continue;
            }
            auto td = CompositeNullTupleKeyTestData(leftIsBuild);
            td.LeftFilter = [setup = td.Setup.get()](TRuntimeNode::TList row) {
                auto& pb = setup->GetDqProgramBuilder();
                return pb.Not(pb.Exists(row[0]));
            };
            Test(std::move(td), BlockJoin);
        }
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

    Y_UNIT_TEST(TestLeftKindLeftIsBuild) {
        Test(LeftJoinTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftJoinWithMatchesLeftIsBuild) {
        Test(LeftJoinWithMatchesTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftJoinInplaceBuildRowLeftIsBuild) {
        Test(LeftJoinInplaceBuildRowLeftIsBuildTestData(), true);
    }

    Y_UNIT_TEST(TestLeftJoinSpillingLeftIsBuild) {
        Test(LeftJoinSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftJoinSpillingTwoKeysLeftIsBuild) {
        Test(LeftJoinSpillingTwoKeysTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftJoinSpillingMultiKeyLeftIsBuild) {
        Test(LeftJoinSpillingMultiKeyTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLargeBothSidesLeftSpillingLeftIsBuild) {
        Test(LargeBothSidesLeftSpillingTestDataLeftIsBuild(), true);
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

    // Y_UNIT_TEST_TWIN(FullBehavesAsLeftIfRightEmpty, BlockJoin) {
    //     Test(FullBehavesAsLeftIfRightEmptyTestData(), BlockJoin);
    // }

    // Y_UNIT_TEST_TWIN(TestRightKind, BlockJoin) {
    //     Test(RightJoinTestData(), BlockJoin);
    // }

    // Y_UNIT_TEST_TWIN(TestFullKindBehavesAsRightIfLeftIsEmpty, BlockJoin) {
    //     Test(FullBehavesAsRightIfLeftEmptyTestData(), BlockJoin);
    // }

    // Y_UNIT_TEST_TWIN(TestFullKind, BlockJoin) {
    //     Test(FullTestData(), BlockJoin);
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

    Y_UNIT_TEST(TestLeftSemiKindLeftIsBuild) {
        Test(LeftSemiTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftOnlyKindLeftIsBuild) {
        Test(LeftOnlyTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftSemiDuplicateKeys) {
        Test(LeftSemiDuplicateKeysTestData(), true);
    }

    Y_UNIT_TEST(TestLeftSemiDuplicateKeysLeftIsBuild) {
        Test(LeftSemiDuplicateKeysTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestSwappedKeyColumnsLeftSemiLeftIsBuild) {
        Test(SwappedKeyColumnsLeftSemiTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftSemiSpillingLeftIsBuild) {
        Test(LeftSemiSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestLeftOnlySpillingLeftIsBuild) {
        Test(LeftOnlySpillingTestDataLeftIsBuild(), true);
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

    Y_UNIT_TEST(TestHashLeftJoinLeftFilterLeftIsBuild) {
        Test(LeftJoinLeftFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestHashLeftJoinCommonFilterLeftIsBuild) {
        Test(LeftJoinCommonFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestHashLeftSemiJoinLeftFilterLeftIsBuild) {
        Test(LeftSemiLeftFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestHashLeftSemiJoinCommonFilterLeftIsBuild) {
        Test(LeftSemiCommonFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestHashLeftOnlyJoinLeftFilterLeftIsBuild) {
        Test(LeftOnlyLeftFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST(TestHashLeftOnlyJoinCommonFilterLeftIsBuild) {
        Test(LeftOnlyCommonFilterTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashKeylessLeftJoinCommonFilter, BlockJoin) {
        Test(KeylessJoinCommonFilterTestData(EJoinKind::Left), BlockJoin);
    }

    Y_UNIT_TEST(TestHashKeylessLeftJoinCommonFilterLeftIsBuild) {
        Test(KeylessLeftJoinCommonFilterTestDataLeftIsBuild(), /*blockJoin=*/true);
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

    Y_UNIT_TEST(TestHashKeylessLeftJoinSpillingLeftIsBuild) {
        Test(KeylessLeftJoinSpillingLeftIsBuildTestData(), /*blockJoin=*/true);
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

    Y_UNIT_TEST(TestHashCrossJoinLeftIsBuild) {
        Test(TrueCrossJoinTestDataLeftIsBuild(), true);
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

    Y_UNIT_TEST(TestHashCrossJoinSpillingLeftIsBuild) {
        Test(CrossJoinSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinManyBucketsSpilling, BlockJoin) {
        Test(CrossJoinManyBucketsSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestHashCrossJoinManyBucketsSpillingLeftIsBuild) {
        Test(CrossJoinManyBucketsSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyProbeSpilling, BlockJoin) {
        Test(CrossJoinEmptyProbeSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestHashCrossJoinEmptyProbeSpillingLeftIsBuild) {
        Test(CrossJoinEmptyProbeSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinEmptyBuildSpilling, BlockJoin) {
        Test(CrossJoinEmptyBuildSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestHashCrossJoinEmptyBuildSpillingLeftIsBuild) {
        Test(CrossJoinEmptyBuildSpillingTestDataLeftIsBuild(), true);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinCommonFilterSpilling, BlockJoin) {
        Test(CrossJoinCommonFilterSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST_TWIN(TestHashCrossJoinBothSidesSpilling, BlockJoin) {
        Test(CrossJoinBothSidesSpillingTestData(), BlockJoin);
    }

    Y_UNIT_TEST(TestHashCrossJoinBothSidesSpillingLeftIsBuild) {
        Test(CrossJoinBothSidesSpillingTestDataLeftIsBuild(), true);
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
}
} // namespace NKikimr::NMiniKQL
