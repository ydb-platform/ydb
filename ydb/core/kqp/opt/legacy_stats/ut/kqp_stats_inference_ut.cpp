#include <ydb/core/kqp/opt/legacy_stats/kqp_stats_inference.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NKqp;
using namespace NYql::NNodes;

namespace {

struct TRecordingProviderContext : public TBaseProviderContext {
    TOptimizerStatistics ComputeJoinStats(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        const TJoinKeyList& leftJoinKeys,
        const TJoinKeyList& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind,
        TCardinalityHints::TCardinalityHint* maybeHint
    ) const override {
        CalledComputeJoinStats.insert(joinAlgo);
        return TBaseProviderContext::ComputeJoinStats(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint);
    }

    mutable THashSet<EJoinAlgoType> CalledComputeJoinStats;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpCBO) {

Y_UNIT_TEST(GraceJoinRestoresShufflingByInputLabels) {
    NYql::TExprContext ctx;
    const auto pos = ctx.AppendPosition({});
    auto a = Build<TCoAtomList>(ctx, pos).Done();
    auto b = Build<TCoAtomList>(ctx, pos).Done();
    const auto join = Build<TCoGraceJoinCore>(ctx, pos)
        .LeftInput(a)
        .RightInput(b)
        .JoinKind().Build("Inner")
        .LeftKeysColumns().Add().Build("0").Build()
        .RightKeysColumns().Add().Build("0").Build()
        .LeftRenames().Build()
        .RightRenames().Build()
        .LeftKeysColumnNames().Add().Build("a.k").Build()
        .RightKeysColumnNames().Add().Build("b.k").Build()
        .Flags().Build()
        .Done();

    TKqpStatsStore stats;
    stats.SetStats(a.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 100, 1, 800));
    stats.SetStats(b.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 10, 1, 80));

    TFDStorage storage;
    const auto id = storage.AddInterestingOrdering(TVector<TJoinColumn>{{"a", "k"}}, TOrdering::EShuffle);
    stats.ShufflingsFSM = MakeSimpleShared<TOrderingsStateMachine>(std::move(storage), TOrdering::EShuffle);
    stats.JoinShufflings.Add({"b", "a"}, stats.ShufflingsFSM->CreateState(id));
    UNIT_ASSERT(!stats.JoinShufflings.Find({"a", "c"}));

    InferStatisticsForGraceJoin(join.Ptr(), &stats, TBaseProviderContext{});
    const auto result = stats.GetStats(join.Raw());
    UNIT_ASSERT(result && result->LogicalOrderings.ContainsShuffle(id));
}

Y_UNIT_TEST(DqPhyMapJoinStatsUsesMapJoinAlgo) {
    TRecordingProviderContext pctx;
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
    kqpStats.SetStats(leftInput.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 100, 1, 1));
    kqpStats.SetStats(rightInput.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 10, 1, 1));

    InferStatisticsForDqJoinBase(join.Ptr(), &kqpStats, pctx);

    UNIT_ASSERT(kqpStats.GetStats(join.Raw()));
    UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.count(EJoinAlgoType::MapJoin), 1);
    UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.count(EJoinAlgoType::Undefined), 0);
}

Y_UNIT_TEST(DqPhyHashJoinStatsMatchesBlockHashJoin) {
    for (const bool buildSideLeft : {false, true}) {
        TRecordingProviderContext pctx;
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
        kqpStats.SetStats(leftInput.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 100, 1, 1));
        kqpStats.SetStats(rightInput.Raw(), std::make_shared<TOptimizerStatistics>(BaseTable, 10, 1, 1));
        auto blockJoin = ctx.RenameNode(join.Ref(), TDqPhyBlockHashJoin::CallableName());

        InferStatisticsForDqJoinBase(blockJoin, &kqpStats, pctx);
        InferStatisticsForDqJoinBase(join.Ptr(), &kqpStats, pctx);

        const auto expectedAlgo = buildSideLeft ? EJoinAlgoType::ReverseBlockJoin : EJoinAlgoType::GraceJoin;
        UNIT_ASSERT(kqpStats.GetStats(join.Raw()));
        UNIT_ASSERT_VALUES_EQUAL(pctx.CalledComputeJoinStats.size(), 1);
        UNIT_ASSERT(pctx.CalledComputeJoinStats.contains(expectedAlgo));
        UNIT_ASSERT_VALUES_EQUAL(kqpStats.GetStats(join.Raw())->Nrows, kqpStats.GetStats(blockJoin.Get())->Nrows);
        UNIT_ASSERT_VALUES_EQUAL(kqpStats.GetStats(join.Raw())->Cost, kqpStats.GetStats(blockJoin.Get())->Cost);
    }
}

} // KqpCBO
