#include <ydb/library/testlib/helpers.h>

#include <ydb/library/yql/dq/opt/dq_opt_join.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NDq {
namespace {

TExprNode::TPtr MakeLeftJoin(TExprContext& ctx, TStringBuf callable,
    const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType)
{
    const auto pos = ctx.AppendPosition({});
    auto left = ctx.NewArgument(pos, "left");
    left->SetTypeAnn(leftType);
    auto right = ctx.NewArgument(pos, "right");
    right->SetTypeAnn(rightType);
    return ctx.NewCallable(pos, callable, {
        std::move(left),
        std::move(right),
        ctx.NewAtom(pos, "Left"),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "a.key")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "b.key")}),
        ctx.NewList(pos, {}),
    });
}

const TTypeAnnotationNode::TListType& AnnotateLeftJoin(TExprContext& ctx, TStringBuf callable,
    const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType)
{
    const auto join = MakeLeftJoin(ctx, callable, leftType, rightType);
    TExprNode::TPtr output;
    const auto status = CreateDqTypeAnnotationTransformer()->Transform(join, output, ctx);
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    return GetSeqItemType(*output->GetTypeAnn()).Cast<TMultiExprType>()->GetItems();
}

} // namespace

Y_UNIT_TEST_SUITE(DqHashJoinInterface) {
    Y_UNIT_TEST_TWIN(BlockJoinCastsKeepTableLabels, ShuffleElimination) {
        using namespace NNodes;

        // Both inputs have two labels. The first predicate widens b.k, the second widens c.k.
        auto ast = ParseAst(R"(
            (
                (let lhs (AsStruct '('a.k (Int64 '1)) '('b.k (Int32 '2))))
                (let rhs (AsStruct '('c.k (Int32 '1)) '('d.k (Int64 '2))))
                (let l (DqStage '() (lambda '() (ToFlow (AsList lhs))) '()))
                (let r (DqStage '() (lambda '() (ToFlow (AsList rhs))) '()))
                (return (DqJoin (DqCnUnionAll (TDqOutput l '0)) (DqCnUnionAll (TDqOutput r '0))
                    '('a 'b) '('c 'd) 'Inner '('('b 'k 'd 'k) '('a 'k 'c 'k))
                    '('b.k 'a.k) '('d.k 'c.k) 'GraceJoin
                    '('('b 'k) '('a 'k)) '('('d 'k) '('c 'k))))
            )
        )");
        UNIT_ASSERT_C(ast.IsOk(), ast.Issues.ToString());
        TExprContext ctx;
        TExprNode::TPtr join;
        UNIT_ASSERT_C(CompileExpr(*ast.Root, join, ctx, nullptr, nullptr), ctx.IssueManager.GetIssues().ToString());

        TTypeAnnotationContext types;
        auto core = CreateExtCallableTypeAnnotationTransformer(types);
        auto dq = CreateDqTypeAnnotationTransformer();
        auto callable = CreateFunctorTransformer([&](const TExprNode::TPtr& node, TExprNode::TPtr& output, TExprContext& ctx) {
            return dq->CanParse(*node) ? dq->Transform(node, output, ctx) : core->Transform(node, output, ctx);
        });
        auto annotator = CreateTypeAnnotationTransformer(TAutoPtr<IGraphTransformer>(callable.Release()), types);
        auto annotate = [&](TExprNode::TPtr& node) {
            UNIT_ASSERT_C(InstantTransform(*annotator, node, ctx) == IGraphTransformer::TStatus::Ok,
                ctx.IssueManager.GetIssues().ToString());
        };
        struct : IOptimizationContext {
            void RemapNode(const TExprNode&, const TExprNode::TPtr&) override {}
        } optCtx;
        auto build = [&](const TDqJoin& node) {
            return DqBuildHashJoin(node, EHashJoinMode::Grace, ctx, optCtx, types,
                ShuffleElimination, /*shuffleEliminationWithMap=*/true, /*useBlockHashJoin=*/true);
        };

        annotate(join);
        auto rewritten = build(TDqJoin(join)).Ptr();
        annotate(rewritten);
        UNIT_ASSERT(IsSameAnnotation(*join->GetTypeAnn(), *rewritten->GetTypeAnn()));

        auto physical = build(TCoExtractMembers(rewritten).Input().Cast<TDqJoin>()).Ptr();
        annotate(physical);
        const auto stage = TDqCnUnionAll(physical).Output().Stage();
        UNIT_ASSERT(stage.Program().Body().Maybe<TDqPhyBlockHashJoin>());
        const auto left = stage.Inputs().Item(0).Cast<TDqCnHashShuffle>().KeyColumns();
        const auto right = stage.Inputs().Item(1).Cast<TDqCnHashShuffle>().KeyColumns();
        UNIT_ASSERT_VALUES_EQUAL(left.Item(0).Value(), "b._yql_dq_key_left_0");
        UNIT_ASSERT_VALUES_EQUAL(left.Item(1).Value(), "a.k");
        UNIT_ASSERT_VALUES_EQUAL(right.Item(0).Value(), "d.k");
        UNIT_ASSERT_VALUES_EQUAL(right.Item(1).Value(), "c._yql_dq_key_right_1");
    }

    Y_UNIT_TEST(SettingsEntriesRequireValues) {
        for (const bool block : {false, true}) {
            for (const bool withValue : {false, true}) {
                TExprContext ctx;
                const auto pos = ctx.AppendPosition({});
                const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
                const TTypeAnnotationNode* inputType;
                if (block) {
                    inputType = ctx.MakeType<TStreamExprType>(ctx.MakeType<TMultiExprType>(TTypeAnnotationNode::TListType{
                        ctx.MakeType<TBlockExprType>(key), ctx.MakeType<TScalarExprType>(key)}));
                } else {
                    inputType = ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(TTypeAnnotationNode::TListType{key}));
                }
                const auto join = MakeLeftJoin(ctx, block ? "BlockHashJoinCore" : "ScalarHashJoinCore", inputType, inputType);
                TExprNode::TListType setting = {ctx.NewAtom(pos, "BuildSide")};
                if (withValue) {
                    setting.push_back(ctx.NewAtom(pos, "Left"));
                }
                join->ChildRef(7) = ctx.NewList(pos, {ctx.NewList(pos, std::move(setting))});
                TExprNode::TPtr output;
                const auto status = CreateDqTypeAnnotationTransformer()->Transform(join, output, ctx);
                UNIT_ASSERT_C(status == (withValue ? IGraphTransformer::TStatus::Ok : IGraphTransformer::TStatus::Error),
                    ctx.IssueManager.GetIssues().ToString());
                if (!withValue) {
                    UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected tuple size: 2, but got: 1");
                }
            }
        }
    }

    Y_UNIT_TEST(PhysicalScalarRequiresSettings) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto join = ctx.NewCallable(pos, "DqPhyScalarHashJoin",
            TExprNode::TListType(8, ctx.NewCallable(pos, "Void", {})));
        TExprNode::TPtr output;
        UNIT_ASSERT(CreateDqTypeAnnotationTransformer()->Transform(join, output, ctx) == IGraphTransformer::TStatus::Error);
        UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "Expected 9 argument(s), but got 8");
    }
}

Y_UNIT_TEST_SUITE(DqHashJoinNullColumnType) {
    Y_UNIT_TEST(ScalarLeftJoinKeepsNull) {
        TExprContext ctx;
        const auto* keyType = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto* nullType = ctx.MakeType<TNullExprType>();
        const auto flow = [&](TTypeAnnotationNode::TListType items) {
            return ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(items));
        };

        const auto& items = AnnotateLeftJoin(ctx, "ScalarHashJoinCore",
            flow({keyType}), flow({keyType, nullType}));

        UNIT_ASSERT_VALUES_EQUAL(items.size(), 3U);
        UNIT_ASSERT(items[1] == ctx.MakeType<TOptionalExprType>(keyType));
        UNIT_ASSERT(items[2] == nullType);
    }

    Y_UNIT_TEST(BlockLeftJoinKeepsNull) {
        TExprContext ctx;
        const auto* keyType = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto* nullType = ctx.MakeType<TNullExprType>();
        const auto stream = [&](TTypeAnnotationNode::TListType items) {
            for (auto& item : items) {
                item = ctx.MakeType<TBlockExprType>(item);
            }
            items.push_back(ctx.MakeType<TScalarExprType>(keyType));
            return ctx.MakeType<TStreamExprType>(ctx.MakeType<TMultiExprType>(items));
        };

        const auto& items = AnnotateLeftJoin(ctx, "BlockHashJoinCore",
            stream({keyType}), stream({keyType, nullType}));

        UNIT_ASSERT_VALUES_EQUAL(items.size(), 4U);
        UNIT_ASSERT(items[1] == ctx.MakeType<TBlockExprType>(ctx.MakeType<TOptionalExprType>(keyType)));
        UNIT_ASSERT(items[2] == ctx.MakeType<TBlockExprType>(nullType));
    }
}

} // namespace NYql::NDq
