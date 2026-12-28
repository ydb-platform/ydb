#include <ydb/library/yql/dq/opt/dq_opt_phy.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>

namespace NYql::NDq {
namespace {

using namespace NNodes;

// Builds PartitionsByKeys(DqCnUnionAll(...), ($row) -> ($row.key), Void, Void,
//     ($stream) -> (Condense1($stream, init, ($row, $state) -> (false), ($row, $state) -> ($state))))
// over rows of Struct<key: Int32, other: String, payload: String>.
// Only the types read by DqNarrowPartitionsByKeysInput are annotated.
TExprNode::TPtr MakePartitionsByKeys(TExprContext& ctx, const std::function<TExprNode::TPtr(TExprNode::TPtr row)>& makeInit) {
    const auto pos = ctx.AppendPosition({});
    const auto* int32Type = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Int32);
    const auto* stringType = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::String);
    const auto* rowType = ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{
        ctx.MakeType<TItemExprType>("key", int32Type),
        ctx.MakeType<TItemExprType>("other", stringType),
        ctx.MakeType<TItemExprType>("payload", stringType),
    });

    const auto makeRow = [&]() {
        auto row = ctx.NewArgument(pos, "row");
        row->SetTypeAnn(rowType);
        return row;
    };
    const auto makeLambda = [&](TExprNode::TListType&& args, TExprNode::TPtr body) {
        return ctx.NewLambda(pos, ctx.NewArguments(pos, std::move(args)), std::move(body));
    };

    auto stageArg = ctx.NewArgument(pos, "input");
    const auto stage = Build<TDqStage>(ctx, pos)
        .Inputs().Build()
        .Program(makeLambda({stageArg}, stageArg))
        .Settings().Build()
        .Done();
    auto input = Build<TDqCnUnionAll>(ctx, pos)
        .Output()
            .Stage(stage)
            .Index().Build("0")
        .Build()
        .Done().Ptr();
    input->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));

    auto keyRow = makeRow();
    auto keySelector = makeLambda({keyRow}, ctx.NewCallable(pos, "Member", {keyRow, ctx.NewAtom(pos, "key")}));

    auto initRow = makeRow();
    auto init = makeLambda({initRow}, makeInit(initRow));

    auto switchRow = makeRow();
    auto switchState = ctx.NewArgument(pos, "state");
    auto switchHandler = makeLambda({switchRow, switchState},
        ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "false")}));

    auto updateRow = makeRow();
    auto updateState = ctx.NewArgument(pos, "state");
    auto updateHandler = makeLambda({updateRow, updateState}, updateState);

    auto stream = ctx.NewArgument(pos, "stream");
    auto condense = ctx.NewCallable(pos, "Condense1", {stream, init, switchHandler, updateHandler});
    auto listHandler = makeLambda({stream}, condense);

    return ctx.NewCallable(pos, "PartitionsByKeys", {
        input,
        keySelector,
        ctx.NewCallable(pos, "Void", {}),
        ctx.NewCallable(pos, "Void", {}),
        listHandler,
    });
}

TExprNode::TPtr Narrow(TExprContext& ctx, const TExprNode::TPtr& node) {
    TParentsMap parentsMap;
    GatherParents(*node, parentsMap);
    return DqNarrowPartitionsByKeysInput(TExprBase(node), ctx, parentsMap).Ptr();
}

TString ExtractedMembers(const TExprNode::TPtr& node) {
    const auto extract = TCoPartitionsByKeys(node).Input().Maybe<TCoExtractMembers>();
    UNIT_ASSERT(extract);
    TVector<TString> members;
    for (const auto& member : extract.Cast().Members()) {
        members.emplace_back(member.Value());
    }
    return JoinSeq(",", members);
}

} // namespace

Y_UNIT_TEST_SUITE(DqNarrowPartitionsByKeysInput) {
    Y_UNIT_TEST(DropsFieldsNotReadThroughMember) {
        TExprContext ctx;
        const auto node = MakePartitionsByKeys(ctx, [&](TExprNode::TPtr row) {
            return ctx.NewCallable(row->Pos(), "Member", {row, ctx.NewAtom(row->Pos(), "payload")});
        });
        const auto narrowed = Narrow(ctx, node);
        UNIT_ASSERT(narrowed != node);
        UNIT_ASSERT_VALUES_EQUAL(ExtractedMembers(narrowed), "key,payload");
    }

    // DependsOn(row) has the type and value of row, so Member(DependsOn(row), 'payload) reads payload.
    // Narrowing must not skip DependsOn and drop payload: the initializer would fail type annotation.
    Y_UNIT_TEST(KeepsInputWhenRowIsReadThroughDependsOn) {
        TExprContext ctx;
        const auto node = MakePartitionsByKeys(ctx, [&](TExprNode::TPtr row) {
            const auto pos = row->Pos();
            return ctx.NewCallable(pos, "Member", {
                ctx.NewCallable(pos, "DependsOn", {row}),
                ctx.NewAtom(pos, "payload"),
            });
        });
        UNIT_ASSERT(Narrow(ctx, node) == node);
    }

    // Any use of the whole row other than Member disables narrowing, including a pure dependency.
    Y_UNIT_TEST(KeepsInputWhenRowIsDependency) {
        TExprContext ctx;
        const auto node = MakePartitionsByKeys(ctx, [&](TExprNode::TPtr row) {
            const auto pos = row->Pos();
            return ctx.NewCallable(pos, "Random", {ctx.NewCallable(pos, "DependsOn", {row})});
        });
        UNIT_ASSERT(Narrow(ctx, node) == node);
    }
}

} // namespace NYql::NDq
