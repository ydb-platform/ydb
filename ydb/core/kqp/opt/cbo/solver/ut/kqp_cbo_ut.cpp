#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/hook/hook.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

#include "kqp_opt_join_cost_based.h"
#include "kqp_opt_stat.h"

using namespace NKikimr::NKqp;
using namespace NYql::NNodes;

namespace {

using TKqpOptimizerStatistics = NKikimr::NKqp::TOptimizerStatistics;
using TKqpJoinAlgoType = NKikimr::NKqp::EJoinAlgoType;
constexpr auto KqpBaseTable = NKikimr::NKqp::BaseTable;

std::unique_ptr<IOptimizerNew> MakeTestOptimizer(IProviderContext& provider, NYql::TExprContext& ctx, bool shuffleElimination = true) {
    return std::unique_ptr<IOptimizerNew>(
        MakeNativeOptimizerNew(provider, {}, ctx, shuffleElimination, MakeSimpleShared<TOrderingsStateMachine>()));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpCBO) {

Y_UNIT_TEST(Empty) {
    TBaseProviderContext pctx;
    NYql::TExprContext dummyCtx;

    auto optimizer = MakeTestOptimizer(pctx, dummyCtx);
}

Y_UNIT_TEST(JoinSearch2Rels) {
    TBaseProviderContext pctx;
    NYql::TExprContext dummyCtx;

    auto optimizer = MakeTestOptimizer(pctx, dummyCtx);

    auto rel1 = std::make_shared<TRelOptimizerNode>(
        "a",
        TKqpOptimizerStatistics(KqpBaseTable, 100000, 1, 0, 1000000)
    );
    auto rel2 = std::make_shared<TRelOptimizerNode>(
        "b",
        TKqpOptimizerStatistics(KqpBaseTable, 1000000, 1, 0, 9000009)
    );

    TVector<TJoinColumn> leftKeys = {TJoinColumn("a", "1")};
    TVector<TJoinColumn> rightKeys ={TJoinColumn("b", "1")};

    auto op = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(rel1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel2),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        true,
        false
        );

    auto res = optimizer->JoinSearch(op);
    std::stringstream ss;
    res->Print(ss);
    Cout << ss.str() << '\n';
}

Y_UNIT_TEST(JoinSearch3Rels) {
    TBaseProviderContext pctx;
    NYql::TExprContext dummyCtx;

    auto optimizer = MakeTestOptimizer(pctx, dummyCtx);

    auto rel1 = std::make_shared<TRelOptimizerNode>("a",
        TKqpOptimizerStatistics(KqpBaseTable, 100000, 1, 0, 1000000));
    auto rel2 = std::make_shared<TRelOptimizerNode>("b",
        TKqpOptimizerStatistics(KqpBaseTable, 1000000, 1, 0, 9000009));
    auto rel3 = std::make_shared<TRelOptimizerNode>("c",
        TKqpOptimizerStatistics(KqpBaseTable, 10000, 1, 0, 9009));

    TVector<TJoinColumn> leftKeys = {TJoinColumn("a", "1")};
    TVector<TJoinColumn> rightKeys ={TJoinColumn("b", "1")};

    auto op1 = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(rel1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel2),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        false,
        false
    );

    leftKeys.push_back(TJoinColumn("a", "1"));
    rightKeys.push_back(TJoinColumn("c", "1"));

    auto op2 = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(op1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel3),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        true,
        false
    );

    auto res = optimizer->JoinSearch(op2);
    std::stringstream ss;
    res->Print(ss);
    Cout << ss.str() << '\n';
}

Y_UNIT_TEST(JoinSearchYQL19363) {
    // Verify that JoinSearch() correctly handles dot and comma characters.
    TBaseProviderContext pctx;
    NYql::TExprContext dummyCtx;

    auto optimizer = MakeTestOptimizer(pctx, dummyCtx);

    TString relName1 = "a,b.c";
    TString colName1 = "a.x";
    TString relName2 = "b,d.e";
    TString colName2 = "b.y";

    auto rel1 = std::make_shared<TRelOptimizerNode>(relName1,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));
    auto rel2 = std::make_shared<TRelOptimizerNode>(relName2,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));

    TVector<TJoinColumn> leftKeys = {TJoinColumn(relName1, colName1)};
    TVector<TJoinColumn> rightKeys ={TJoinColumn(relName2, colName2)};

    auto op = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(rel1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel2),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        false,
        false
    );

    auto res = optimizer->JoinSearch(op);

    UNIT_ASSERT_STRINGS_EQUAL(res->LeftJoinKeys[0].RelName, relName1);
    UNIT_ASSERT_STRINGS_EQUAL(res->LeftJoinKeys[0].AttributeName, colName1);
    UNIT_ASSERT_STRINGS_EQUAL(res->RightJoinKeys[0].RelName, relName2);
    UNIT_ASSERT_STRINGS_EQUAL(res->RightJoinKeys[0].AttributeName, colName2);

    auto generateSpecialCharacters = []() -> TString {
        TString result;
        for (int i = 1; i <= 255; ++i) {
            result += char(i);
        }
        return result;
    };

    relName1 = generateSpecialCharacters() + ".a";
    relName2 = generateSpecialCharacters() + ".b";

    // Verify that arbitrary characters are correctly handled and preserved
    rel1 = std::make_shared<TRelOptimizerNode>(relName1,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));
    rel2 = std::make_shared<TRelOptimizerNode>(relName2,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));

    colName1 = colName2 = generateSpecialCharacters();

    leftKeys = TVector<TJoinColumn>{TJoinColumn(relName1, colName1)};
    rightKeys = TVector<TJoinColumn>{TJoinColumn(relName2, colName2)};

    op = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(rel1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel2),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        false,
        false
    );

    res = optimizer->JoinSearch(op);

    UNIT_ASSERT_STRINGS_EQUAL(res->LeftJoinKeys[0].RelName, relName1);
    UNIT_ASSERT_STRINGS_EQUAL(res->LeftJoinKeys[0].AttributeName, colName1);
    UNIT_ASSERT_STRINGS_EQUAL(res->RightJoinKeys[0].RelName, relName2);
    UNIT_ASSERT_STRINGS_EQUAL(res->RightJoinKeys[0].AttributeName, colName2);
}

struct TMockProviderContextYT24403 : public TBaseProviderContext {
    bool IsJoinApplicable(
        const std::shared_ptr<IBaseOptimizerNode>& left,
        const std::shared_ptr<IBaseOptimizerNode>&,
        const TJoinKeyList&,
        const TJoinKeyList&,
        TKqpJoinAlgoType joinAlgo,
        EJoinKind
    ) override {
        CalledIsJoinApplicable.emplace(joinAlgo, left->Labels().front());
        return true;
    }

    TKqpOptimizerStatistics ComputeJoinStats(
        const TKqpOptimizerStatistics& leftStats,
        const TKqpOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        TKqpJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint
    ) const override {
        CalledComputeJoinStats.insert(joinAlgo);
        return TBaseProviderContext::ComputeJoinStats(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint);
    }

    THashSet<std::pair<TKqpJoinAlgoType, TString>> CalledIsJoinApplicable;
    mutable THashSet<TKqpJoinAlgoType> CalledComputeJoinStats;
};

Y_UNIT_TEST(JoinSearchYT24403) {
    const TString relName1 = "a";
    const TString relName2 = "b";
    const TString colName1 = "x";
    const TString colName2 = "x";

    auto rel1 = std::make_shared<TRelOptimizerNode>(relName1,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));
    auto rel2 = std::make_shared<TRelOptimizerNode>(relName2,
        TKqpOptimizerStatistics(KqpBaseTable, 1, 1, 0, 1));

    TVector<TJoinColumn> leftKeys = {TJoinColumn(relName1, colName1)};
    TVector<TJoinColumn> rightKeys ={TJoinColumn(relName2, colName2)};

    auto op = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(rel1),
        std::static_pointer_cast<IBaseOptimizerNode>(rel2),
        leftKeys,
        rightKeys,
        InnerJoin,
        TKqpJoinAlgoType::GraceJoin,
        false,
        false
    );

    // Both modes must offer every algorithm in both legal orientations.
    for (bool shuffleElimination : {false, true}) {
        TMockProviderContextYT24403 pctx;
        NYql::TExprContext ctx;
        auto optimizer = MakeTestOptimizer(pctx, ctx, shuffleElimination);
        auto res = optimizer->JoinSearch(op);
        UNIT_ASSERT(res != op);
        for (auto algo : AllJoinAlgos) {
            UNIT_ASSERT(pctx.CalledIsJoinApplicable.contains(std::pair{algo, relName1}));
            UNIT_ASSERT(pctx.CalledIsJoinApplicable.contains(std::pair{algo, relName2}));
            UNIT_ASSERT(pctx.CalledComputeJoinStats.contains(algo));
        }
    }
}

Y_UNIT_TEST(ShuffleEliminationBothSides) {
    TBaseProviderContext provider;
    NYql::TExprContext ctx;
    const TVector<TJoinColumn> leftKeys{TJoinColumn("a", "key")};
    const TVector<TJoinColumn> rightKeys{TJoinColumn("b", "key")};
    TFDStorage storage;
    const auto lhs = storage.AddInterestingOrdering(leftKeys, TOrdering::EShuffle);
    const auto rhs = storage.AddInterestingOrdering(rightKeys, TOrdering::EShuffle);
    auto fsm = MakeSimpleShared<TOrderingsStateMachine>(std::move(storage), TOrdering::EShuffle);

    const auto cost = [&](TCBOSettings settings, bool reversedInput = false) {
        auto left = std::make_shared<TRelOptimizerNode>("a", TKqpOptimizerStatistics(KqpBaseTable, 100, 1, 800));
        auto right = std::make_shared<TRelOptimizerNode>("b", TKqpOptimizerStatistics(KqpBaseTable, 10, 1, 80));
        left->Stats.LogicalOrderings = fsm->CreateState(lhs);
        right->Stats.LogicalOrderings = fsm->CreateState(rhs);
        auto input = reversedInput
            ? std::make_shared<TJoinOptimizerNode>(right, left, rightKeys, leftKeys, InnerJoin, TKqpJoinAlgoType::Undefined, false, false)
            : std::make_shared<TJoinOptimizerNode>(left, right, leftKeys, rightKeys, EJoinKind::LeftJoin, TKqpJoinAlgoType::Undefined, false, false);
        std::unique_ptr<IOptimizerNew> optimizer(MakeNativeOptimizerNew(provider, settings, ctx, true, fsm));
        auto join = optimizer->JoinSearch(input, TOptimizerHints::Parse("JoinType(a b Shuffle)"));
        UNIT_ASSERT_VALUES_EQUAL(join->JoinAlgo, TKqpJoinAlgoType::GraceJoin);
        UNIT_ASSERT(join->ShuffleLeftSideBy.empty());
        UNIT_ASSERT_VALUES_EQUAL(join->ShuffleRightSideBy.empty(), settings.ShuffleEliminationBothSides);
        UNIT_ASSERT_VALUES_EQUAL(join->LeftJoinKeys.front().RelName, "a");
        UNIT_ASSERT(join->Stats.LogicalOrderings.ContainsShuffle(lhs));
        return join->Stats.Cost;
    };

    // The base provider charges one unit per shuffled row.
    const double oneShuffle = cost({});
    TCBOSettings settings{.ShuffleEliminationBothSides = true};
    UNIT_ASSERT_DOUBLES_EQUAL(cost(settings), oneShuffle - 10, 1e-9);
    // Costing swaps (b, a) to (a, b). Without an equivalence FD the output must still retain a's ordering.
    cost(settings, /*reversedInput=*/true);

    // Above the cutoff the same rule applies after join enumeration.
    settings.ShuffleEliminationJoinNumCutoff = 1;
    cost(settings);
    cost(settings, /*reversedInput=*/true);
    settings.ShuffleEliminationBothSides = false;
    cost(settings);
}

Y_UNIT_TEST(ReverseBlockJoinHint) {
    TBaseProviderContext pctx;
    NYql::TExprContext dummyCtx;
    auto optimizer = MakeTestOptimizer(pctx, dummyCtx);

    auto left = std::make_shared<TRelOptimizerNode>(
        "left",
        TKqpOptimizerStatistics(KqpBaseTable, 1000, 1, 0, 1000)
    );
    auto right = std::make_shared<TRelOptimizerNode>(
        "right",
        TKqpOptimizerStatistics(KqpBaseTable, 10, 1, 0, 10)
    );
    auto input = std::make_shared<TJoinOptimizerNode>(
        std::static_pointer_cast<IBaseOptimizerNode>(left),
        std::static_pointer_cast<IBaseOptimizerNode>(right),
        TVector<TJoinColumn>{TJoinColumn("left", "key")},
        TVector<TJoinColumn>{TJoinColumn("right", "key")},
        EJoinKind::LeftJoin,
        TKqpJoinAlgoType::Undefined,
        false,
        false
    );

    TOptimizerHints hints;
    hints.JoinAlgoHints->PushBack({"left", "right"}, TKqpJoinAlgoType::ReverseBlockJoin, "ReverseBlockJoin(left right)");

    auto join = optimizer->JoinSearch(input, hints);

    UNIT_ASSERT_VALUES_EQUAL(join->JoinAlgo, TKqpJoinAlgoType::ReverseBlockJoin);
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleLeftSideBy.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleRightSideBy.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleLeftSideBy[0].RelName, "left");
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleLeftSideBy[0].AttributeName, "key");
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleRightSideBy[0].RelName, "right");
    UNIT_ASSERT_VALUES_EQUAL(join->ShuffleRightSideBy[0].AttributeName, "key");
}

Y_UNIT_TEST(DqPhyMapJoinStatsUsesMapJoinAlgo) {
    TMockProviderContextYT24403 pctx;
    NYql::TExprContext ctx;
    auto pos = ctx.AppendPosition({});

    auto leftInput = Build<TCoAtomList>(ctx, pos)
        .Done();

    auto rightInput = Build<TCoAtomList>(ctx, pos)
        .Done();

    auto join = Build<TDqPhyMapJoin>(ctx, pos)
        .LeftInput(leftInput)
        .RightInput(rightInput)
        .LeftLabel<TCoAtom>()
            .Build("left")
        .RightLabel<TCoAtom>()
            .Build("right")
        .JoinType()
            .Build("Inner")
        .JoinKeys<TDqJoinKeyTupleList>()
            .Add<TDqJoinKeyTuple>()
                .LeftLabel()
                    .Build("left")
                .LeftColumn()
                    .Build("k")
                .RightLabel()
                    .Build("right")
                .RightColumn()
                    .Build("k")
                .Build()
            .Build()
        .LeftJoinKeyNames()
            .Add()
                .Build("left.k")
            .Build()
        .RightJoinKeyNames()
            .Add()
                .Build("right.k")
            .Build()
        .Done();

    TKqpStatsStore kqpStats;
    kqpStats.SetStats(leftInput.Raw(), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 100, 1, 1));
    kqpStats.SetStats(rightInput.Raw(), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 10, 1, 1));

    InferStatisticsForDqJoinBase(join.Ptr(), &kqpStats, pctx);

    UNIT_ASSERT(kqpStats.GetStats(join.Raw()));
    UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.count(TKqpJoinAlgoType::MapJoin), 1);
    UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.count(TKqpJoinAlgoType::Undefined), 0);
}

Y_UNIT_TEST(DqPhyHashJoinStatsMatchesBlockHashJoin) {
    for (const bool buildSideLeft : {false, true}) {
        TMockProviderContextYT24403 pctx;
        NYql::TExprContext ctx;
        auto pos = ctx.AppendPosition({});
        auto leftInput = Build<TCoAtomList>(ctx, pos).Done();
        auto rightInput = Build<TCoAtomList>(ctx, pos).Done();
        auto join = Build<TDqPhyHashJoin>(ctx, pos)
            .LeftInput(leftInput)
            .RightInput(rightInput)
            .LeftLabel<TCoAtom>().Build("left")
            .RightLabel<TCoAtom>().Build("right")
            .JoinType().Build("Inner")
            .JoinKeys()
                .Add<TDqJoinKeyTuple>()
                    .LeftLabel().Build("left")
                    .LeftColumn().Build("k")
                    .RightLabel().Build("right")
                    .RightColumn().Build("k")
                    .Build()
                .Build()
            .LeftJoinKeyNames().Add().Build("left.k").Build()
            .RightJoinKeyNames().Add().Build("right.k").Build()
            .Settings()
                .Add<TCoNameValueTuple>()
                    .Name().Build("BuildSide")
                    .Value<TCoAtom>().Build(buildSideLeft ? "Left" : "Right")
                    .Build()
                .Build()
            .Done();

        TKqpStatsStore kqpStats;
        kqpStats.SetStats(leftInput.Raw(), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 100, 1, 1));
        kqpStats.SetStats(rightInput.Raw(), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 10, 1, 1));
        auto blockJoin = ctx.RenameNode(join.Ref(), TDqPhyBlockHashJoin::CallableName());

        InferStatisticsForDqJoinBase(blockJoin, &kqpStats, pctx);
        InferStatisticsForDqJoinBase(join.Ptr(), &kqpStats, pctx);

        const auto expectedAlgo = buildSideLeft ? TKqpJoinAlgoType::ReverseBlockJoin : TKqpJoinAlgoType::GraceJoin;
        UNIT_ASSERT(kqpStats.GetStats(join.Raw()));
        UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.size(), 1);
        UNIT_ASSERT(pctx.CalledComputeJoinStats.contains(expectedAlgo));
        UNIT_ASSERT_VALUES_EQUAL(kqpStats.GetStats(join.Raw())->Nrows, kqpStats.GetStats(blockJoin.Get())->Nrows);
        UNIT_ASSERT_VALUES_EQUAL(kqpStats.GetStats(join.Raw())->Cost, kqpStats.GetStats(blockJoin.Get())->Cost);
    }
}

} // KqpCBO
