#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/kqp/opt/logical/equijoin/kqp_opt_equi_join_cbo.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

using namespace NKikimr::NKqp;
using namespace NYql::NNodes;

namespace {

using TKqpOptimizerStatistics = NKikimr::NKqp::TOptimizerStatistics;
constexpr auto KqpBaseTable = NKikimr::NKqp::BaseTable;

std::shared_ptr<TRelOptimizerNode> MakeTestRelation(TStringBuf label, const NYql::TExprNode::TPtr&, const TKqpOptimizerStatistics& stats) {
    return std::make_shared<TRelOptimizerNode>(TString(label), stats);
}

NYql::TExprNode::TPtr MakeLabel(NYql::TExprContext& ctx, const std::vector<TStringBuf>& vars) {
    TVector<NYql::TExprNodePtr> label; label.reserve(vars.size());

    auto pos = ctx.AppendPosition({});
    for (auto var : vars) {
        label.emplace_back(ctx.NewAtom(pos, var));
    }

    return Build<TCoAtomList>(ctx, pos)
            .Add(label)
            .Done()
        .Ptr();
}

} // namespace

Y_UNIT_TEST_SUITE(KqpCBO) {

Y_UNIT_TEST(EquiJoinPropagatesAliasesWithoutReplacingEstimates) {
    NYql::TExprContext ctx;
    const auto pos = ctx.AppendPosition({});
    TKqpStatsStore stats;
    auto orders = Build<TCoEquiJoinInput>(ctx, pos)
        .List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "o")).Done();
    auto customers = Build<TCoEquiJoinInput>(ctx, pos)
        .List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "c")).Done();
    auto tree = Build<TCoEquiJoinTuple>(ctx, pos)
        .Type(ctx.NewAtom(pos, "Inner"))
        .LeftScope(ctx.NewAtom(pos, "o"))
        .RightScope(ctx.NewAtom(pos, "c"))
        .LeftKeys(MakeLabel(ctx, {"o", "customer_id"}))
        .RightKeys(MakeLabel(ctx, {"c", "id"}))
        .Options(MakeLabel(ctx, {}))
        .Done();
    auto settings = ctx.NewList(pos, {MakeLabel(ctx, {"rename", "o.customer_id", "customer"})});
    auto join = Build<TCoEquiJoin>(ctx, pos)
        .Add(orders).Add(customers).Add(tree).Add(settings).Done();

    auto left = std::make_shared<TOptimizerStatistics>();
    left->TableAliases = MakeIntrusive<TTableAliasMap>();
    left->TableAliases->AddMapping("orders", "o");
    stats.SetStats(orders.List().Raw(), left);

    auto right = std::make_shared<TOptimizerStatistics>();
    right->Aliases = MakeSimpleShared<THashSet<TString>>();
    stats.SetStats(customers.List().Raw(), right);

    PropagateEquiJoinAliases(join, stats);
    UNIT_ASSERT(right->Aliases->contains("c"));
    const auto output = stats.GetStats(join.Raw());
    UNIT_ASSERT(output && output->TableAliases);
    const auto key = output->TableAliases->GetBaseColumnByRename(TString("customer"));
    UNIT_ASSERT_STRINGS_EQUAL(key.Relation, "orders");
    UNIT_ASSERT_STRINGS_EQUAL(key.Column, "customer_id");

    // A later statistics pass must keep the estimate already supplied by CBO.
    output->Nrows = 42;
    PropagateEquiJoinAliases(join, stats);
    UNIT_ASSERT(stats.GetStats(join.Raw()) == output);
    UNIT_ASSERT_VALUES_EQUAL(output->Nrows, 42);
}

Y_UNIT_TEST(RelCollector) {
    NYql::TExprContext ctx;
    auto pos = ctx.AppendPosition({});
    TVector<NYql::NNodes::TExprBase> joinArgs;
    TVector<NYql::NNodes::TExprBase> tables;
    tables.emplace_back(Build<TCoEquiJoinInput>(ctx, pos).List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "orders")).Done());
    tables.emplace_back(Build<TCoEquiJoinInput>(ctx, pos).List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "customer")).Done());
    tables.emplace_back(Build<TCoEquiJoinInput>(ctx, pos).List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "nation")).Done());

    auto joinTree = Build<TCoAtomList>(ctx, pos).Done().Ptr();
    auto settings = Build<TCoAtomList>(ctx, pos).Done().Ptr();

    joinArgs.insert(joinArgs.end(), tables.begin(), tables.end());
    joinArgs.emplace_back(joinTree);
    joinArgs.emplace_back(settings);

    TCoEquiJoin equiJoin = Build<TCoEquiJoin>(ctx, pos)
        .Add(joinArgs)
        .Done();

    TKqpStatsStore kqpStats;
    TVector<std::shared_ptr<TRelOptimizerNode>> rels;
    UNIT_ASSERT(!KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, MakeTestRelation));

    kqpStats.SetStats(tables[1].Ptr()->Child(0), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 1, 1, 1));
    UNIT_ASSERT(!KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, MakeTestRelation));

    kqpStats.SetStats(tables[0].Ptr()->Child(0), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 1, 1, 1));
    kqpStats.SetStats(tables[2].Ptr()->Child(0), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 1, 1, 1));

    UNIT_ASSERT(KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, MakeTestRelation));
    UNIT_ASSERT_VALUES_EQUAL(rels.size(), 3);
    UNIT_ASSERT_STRINGS_EQUAL(rels[0]->Label, "orders");
    UNIT_ASSERT_STRINGS_EQUAL(rels[1]->Label, "customer");
    UNIT_ASSERT_STRINGS_EQUAL(rels[2]->Label, "nation");
}

Y_UNIT_TEST(RelCollectorBrokenEquiJoin) {
    NYql::TExprContext ctx;
    auto pos = ctx.AppendPosition({});
    TVector<NYql::NNodes::TExprBase> joinArgs;
    auto joinTree = Build<TCoAtomList>(ctx, pos).Done().Ptr();
    auto settings = Build<TCoAtomList>(ctx, pos).Done().Ptr();
    TCoEquiJoin equiJoin = Build<TCoEquiJoin>(ctx, pos)
        .Add(joinArgs)
        .Done();

    TKqpStatsStore kqpStats;
    TVector<std::shared_ptr<TRelOptimizerNode>> rels;
    UNIT_ASSERT(!KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, MakeTestRelation));
}

Y_UNIT_TEST(KqpOptimizeEquiJoinWithCostsNative) {
    NYql::TExprContext ctx;
    TBaseProviderContext pctx;
    NYql::TTypeAnnotationContext typeCtx;
    TKqpStatsStore kqpStats;
    auto pos = ctx.AppendPosition({});
    TVector<NYql::NNodes::TExprBase> joinArgs;
    TVector<NYql::NNodes::TExprBase> tables;
    tables.emplace_back(Build<TCoEquiJoinInput>(ctx, pos).List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "orders")).Done());
    tables.emplace_back(Build<TCoEquiJoinInput>(ctx, pos).List(Build<TCoAtomList>(ctx, pos).Done().Ptr()).Scope(ctx.NewAtom(pos, "customer")).Done());

    auto settings = Build<TCoAtomList>(ctx, pos).Done().Ptr();

    auto joinTree = Build<TCoEquiJoinTuple>(ctx, pos)
        .Type(ctx.NewAtom(pos, "Inner"))
        .LeftScope(ctx.NewAtom(pos, "orders"))
        .RightScope(ctx.NewAtom(pos, "customer"))
        .LeftKeys(MakeLabel(ctx, {"orders", "a"}))
        .RightKeys(MakeLabel(ctx, {"customer", "b"}))
        .Options(settings)
        .Done().Ptr();

    joinArgs.insert(joinArgs.end(), tables.begin(), tables.end());
    joinArgs.emplace_back(joinTree);
    joinArgs.emplace_back(settings);

    kqpStats.SetStats(tables[0].Ptr()->Child(0), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 1, 1, 1));
    kqpStats.SetStats(tables[1].Ptr()->Child(0), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 1, 1, 1));

    TCoEquiJoin equiJoin = Build<TCoEquiJoin>(ctx, pos)
        .Add(joinArgs)
        .Done();

    // One row-store input suffices to skip this EquiJoin at level 2.
    auto orders = kqpStats.GetStats(tables[0].Ptr()->Child(0));
    orders->StorageType = EStorageType::RowStorage;
    int count = 0;
    const auto skipped = KqpOptimizeEquiJoinWithCosts(equiJoin, ctx, typeCtx, kqpStats, pctx, MakeTestRelation,
        {.OptLevel = 2, .EnableShuffleElimination = true, .EquiJoinCounter = &count});
    UNIT_ASSERT(skipped.Ptr() == equiJoin.Ptr());
    UNIT_ASSERT_VALUES_EQUAL(count, 0);

    orders->StorageType = EStorageType::ColumnStorage;
    auto res = KqpOptimizeEquiJoinWithCosts(equiJoin, ctx, typeCtx, kqpStats, pctx, MakeTestRelation,
        {.OptLevel = 2, .EquiJoinCounter = &count});
    UNIT_ASSERT_VALUES_EQUAL(count, 1);
    UNIT_ASSERT(kqpStats.JoinShufflings.Find({"customer", "orders"}));
    UNIT_ASSERT(equiJoin.Ptr() != res.Ptr());
    UNIT_ASSERT(equiJoin.Ptr()->ChildrenSize() == res.Ptr()->ChildrenSize());
    UNIT_ASSERT(equiJoin.Maybe<TCoEquiJoin>());
    auto resStr = NYql::NCommon::ExprToPrettyString(ctx, *res.Ptr());
    auto expected = R"__((
(let $1 '('"Inner" '"orders" '"customer" '('"orders" '"a") '('"customer" '"b") '('('join_algo 'MapJoin))))
(return (EquiJoin '('() '"orders") '('() '"customer") $1 '()))
)
)__";
    UNIT_ASSERT_STRINGS_EQUAL(expected, resStr);
}

Y_UNIT_TEST(TransitiveClosureAcrossTypeConversion) {
    NYql::TExprContext ctx;
    NYql::TTypeAnnotationContext types;
    TKqpStatsStore stats;
    const auto pos = ctx.AppendPosition({});
    const NYql::TTypeAnnotationNode* int64Type = ctx.MakeType<NYql::TDataExprType>(NYql::NUdf::EDataSlot::Int64);
    const auto* doubleType = ctx.MakeType<NYql::TDataExprType>(NYql::NUdf::EDataSlot::Double);
    const auto* optionalInt64 = ctx.MakeType<NYql::TOptionalExprType>(int64Type);

    TVector<TExprBase> args;
    for (TStringBuf label : {"A", "B", "C"}) {
        TVector<const NYql::TItemExprType*> fields = {
            ctx.MakeType<NYql::TItemExprType>("k", label == "B" ? doubleType : int64Type),
            ctx.MakeType<NYql::TItemExprType>("id", label == "B" ? optionalInt64 : int64Type),
        };
        auto input = ctx.NewList(pos, {});
        input->SetTypeAnn(ctx.MakeType<NYql::TListExprType>(ctx.MakeType<NYql::TStructExprType>(fields)));
        stats.SetStats(input.Get(), std::make_shared<TKqpOptimizerStatistics>(KqpBaseTable, 100, 2, 1000));
        args.emplace_back(ctx.NewList(pos, {input, ctx.NewAtom(pos, label)}));
    }
    auto join = [&](NYql::TExprNode::TPtr left, TStringBuf lhs, TStringBuf rhs) {
        return ctx.NewList(pos, {ctx.NewAtom(pos, "Inner"), left, ctx.NewAtom(pos, rhs),
            MakeLabel(ctx, {lhs, "k", lhs, "id"}), MakeLabel(ctx, {rhs, "k", rhs, "id"}), ctx.NewList(pos, {})});
    };
    args.emplace_back(join(join(ctx.NewAtom(pos, "A"), "A", "B"), "B", "C"));
    args.emplace_back(ctx.NewList(pos, {}));

    TBaseProviderContext provider;
    auto result = KqpOptimizeEquiJoinWithCosts(Build<TCoEquiJoin>(ctx, pos).Add(args).Done(), ctx, types, stats, provider,
        MakeTestRelation, {.OptLevel = 4, .Hints = TOptimizerHints::Parse("JoinOrder((A C) B)")}).Cast<TCoEquiJoin>();

    const auto root = result.Arg(3).Cast<TCoEquiJoinTuple>();
    const auto ac = root.LeftScope().Cast<TCoEquiJoinTuple>();
    UNIT_ASSERT_VALUES_EQUAL(ac.LeftKeys().Size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(ac.RightKeys().Size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(ac.LeftKeys().Item(0).Value(), "A");
    UNIT_ASSERT_VALUES_EQUAL(ac.RightKeys().Item(0).Value(), "C");
    UNIT_ASSERT_VALUES_EQUAL(ac.LeftKeys().Item(1).Value(), "id");
    UNIT_ASSERT_VALUES_EQUAL(ac.RightKeys().Item(1).Value(), "id");
    // Both original comparisons with B.k still apply after joining A to C.
    THashSet<TString> kRelations;
    for (size_t i = 0; i < root.LeftKeys().Size(); i += 2) {
        if (root.LeftKeys().Item(i + 1).Value() == "k") {
            UNIT_ASSERT_VALUES_EQUAL(root.RightKeys().Item(i).Value(), "B");
            UNIT_ASSERT_VALUES_EQUAL(root.RightKeys().Item(i + 1).Value(), "k");
            kRelations.insert(root.LeftKeys().Item(i).StringValue());
        }
    }
    UNIT_ASSERT(kRelations.contains("A") && kRelations.contains("C"));
}

Y_UNIT_TEST(EquiJoinRebuildKeepsResidualAtItsJoin) {
    for (bool nested : {false, true}) {
        NYql::TExprContext ctx;
        NYql::TTypeAnnotationContext types;
        TKqpStatsStore stats;
        TBaseProviderContext pctx;
        const auto pos = ctx.AppendPosition({});
        TVector<TExprBase> inputs;
        for (const TStringBuf label : {"A", "B", "C", "F"}) {
            if (!nested && label == "F") {
                continue;
            }
            auto input = ctx.NewList(pos, {});
            stats.SetStats(input.Get(), std::make_shared<TOptimizerStatistics>(BaseTable, 100, 2, 1000));
            inputs.emplace_back(ctx.NewList(pos, {input, ctx.NewAtom(pos, label)}));
        }
        auto join = [&](TStringBuf kind, NYql::TExprNode::TPtr left, NYql::TExprNode::TPtr right,
                        const std::vector<TStringBuf>& lhs, const std::vector<TStringBuf>& rhs) {
            return ctx.NewList(pos, {ctx.NewAtom(pos, kind), left, right,
                MakeLabel(ctx, lhs), MakeLabel(ctx, rhs), ctx.NewList(pos, {})});
        };
        auto ab = join("Left", ctx.NewAtom(pos, "A"), ctx.NewAtom(pos, "B"), {"A", "id"}, {"B", "a"});
        auto tree = join("Inner", ab, ctx.NewAtom(pos, "C"), {"A", "id", "B", "x"}, {"C", "a", "C", "x"});
        if (nested) {
            tree = join("Left", ctx.NewAtom(pos, "F"), tree, {"F", "id"}, {"A", "id"});
        }
        inputs.emplace_back(tree);
        inputs.emplace_back(ctx.NewList(pos, {}));
        auto original = Build<TCoEquiJoin>(ctx, pos).Add(inputs).Done();
        auto result = KqpOptimizeEquiJoinWithCosts(original, ctx, types, stats, pctx, MakeTestRelation,
            {.OptLevel = 4, .Hints = TOptimizerHints::Parse(nested ? "JoinOrder(F ((A C) B))" : "JoinOrder((A C) B)")});
        if (nested) {
            auto outer = result.Cast<TCoEquiJoin>();
            UNIT_ASSERT_VALUES_EQUAL(outer.ArgCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(outer.Arg(2).Cast<TCoEquiJoinTuple>().Type().Value(), "Left");
            bool found = false;
            for (size_t i = 0; i < 2; ++i) {
                auto input = outer.Arg(i).Cast<TCoEquiJoinInput>();
                if (input.Scope().Maybe<TCoAtomList>()) {
                    UNIT_ASSERT_VALUES_EQUAL(input.Scope().Cast<TCoAtomList>().Size(), 3);
                    result = input.List();
                    found = true;
                }
            }
            UNIT_ASSERT(found);
        }
        UNIT_ASSERT(result.Ref().IsCallable("FlatMap"));
        auto filtered = TCoEquiJoin(result.Ref().ChildPtr(0));
        UNIT_ASSERT_VALUES_EQUAL(filtered.ArgCount(), 5);
        UNIT_ASSERT_VALUES_EQUAL(filtered.Arg(3).Cast<TCoEquiJoinTuple>().Type().Value(), "Left");
        UNIT_ASSERT(stats.GetStats(filtered.Raw())->CBOFired);
        const auto& filter = result.Ref().Child(1)->Tail();
        UNIT_ASSERT(filter.IsCallable("OptionalIf"));
        const auto& equality = filter.Head().Head();
        UNIT_ASSERT(equality.IsCallable("=="));
        UNIT_ASSERT_VALUES_EQUAL(equality.Head().Tail().Content(), "B.x");
        UNIT_ASSERT_VALUES_EQUAL(equality.Tail().Tail().Content(), "C.x");
    }
}

} // KqpCBO
