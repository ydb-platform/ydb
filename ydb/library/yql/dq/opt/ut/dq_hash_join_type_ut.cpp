#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NDq {
namespace {

const TTypeAnnotationNode* MakeInputType(TExprContext& ctx, bool block) {
    const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
    if (block) {
        return ctx.MakeType<TStreamExprType>(ctx.MakeType<TMultiExprType>(TTypeAnnotationNode::TListType{
            ctx.MakeType<TBlockExprType>(key), ctx.MakeType<TScalarExprType>(key)}));
    }
    return ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(TTypeAnnotationNode::TListType{key}));
}

TExprNode::TPtr MakeHashJoin(TExprContext& ctx, TStringBuf callable,
    const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType, TStringBuf kind = "Left", bool grid = false)
{
    const auto pos = ctx.AppendPosition({});
    auto left = ctx.NewArgument(pos, "left");
    left->SetTypeAnn(leftType);
    auto right = ctx.NewArgument(pos, "right");
    right->SetTypeAnn(rightType);
    return ctx.NewCallable(pos, callable, {
        std::move(left),
        std::move(right),
        ctx.NewAtom(pos, kind),
        grid ? ctx.NewList(pos, {}) : ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        grid ? ctx.NewList(pos, {}) : ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        grid ? ctx.NewList(pos, {}) : ctx.NewList(pos, {ctx.NewAtom(pos, "a.key")}),
        grid ? ctx.NewList(pos, {}) : ctx.NewList(pos, {ctx.NewAtom(pos, "b.key")}),
        ctx.NewList(pos, {}),
    });
}

const TTypeAnnotationNode::TListType& AnnotateHashJoin(TExprContext& ctx, TStringBuf callable,
    const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType, TStringBuf kind = "Left", bool grid = false)
{
    const auto join = MakeHashJoin(ctx, callable, leftType, rightType, kind, grid);
    TExprNode::TPtr output;
    const auto status = CreateDqTypeAnnotationTransformer()->Transform(join, output, ctx);
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    return GetSeqItemType(*output->GetTypeAnn()).Cast<TMultiExprType>()->GetItems();
}

} // namespace

Y_UNIT_TEST_SUITE(DqHashJoinInterface) {
    Y_UNIT_TEST(SettingsEntriesRequireValues) {
        for (const bool block : {false, true}) {
            for (const bool withValue : {false, true}) {
                TExprContext ctx;
                const auto pos = ctx.AppendPosition({});
                const auto* inputType = MakeInputType(ctx, block);
                const auto join = MakeHashJoin(ctx, block ? "BlockHashJoinCore" : "ScalarHashJoinCore", inputType, inputType);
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

    Y_UNIT_TEST(EmptyKeysAllowedForOuterSemiAndOnlyButRejectedForInner) {
        for (const bool block : {false, true}) {
            TExprContext ctx;
            const auto* input = MakeInputType(ctx, block);
            const auto callable = block ? "BlockHashJoinCore" : "ScalarHashJoinCore";
            for (const auto kind : {"Full", "Left", "LeftSemi", "LeftOnly"}) {
                AnnotateHashJoin(ctx, callable, input, input, kind, true);
            }

            const auto inner = MakeHashJoin(ctx, callable, input, input, "Inner", true);
            TExprNode::TPtr output;
            const auto status = CreateDqTypeAnnotationTransformer()->Transform(inner, output, ctx);
            UNIT_ASSERT(status == IGraphTransformer::TStatus::Error);
            UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(), "At least one key column must be specified");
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
    Y_UNIT_TEST(FullJoinMakesBothSidesNullable) {
        for (const bool block : {false, true}) {
            TExprContext ctx;
            const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
            const auto* optional = ctx.MakeType<TOptionalExprType>(key);
            const auto* nullType = ctx.MakeType<TNullExprType>();
            const auto column = [&](const TTypeAnnotationNode* type) -> const TTypeAnnotationNode* {
                return block ? ctx.MakeType<TBlockExprType>(type) : type;
            };
            TTypeAnnotationNode::TListType columns{column(key), column(optional), column(nullType)};
            const TTypeAnnotationNode* input;
            if (block) {
                columns.push_back(ctx.MakeType<TScalarExprType>(key));
                input = ctx.MakeType<TStreamExprType>(ctx.MakeType<TMultiExprType>(columns));
            } else {
                input = ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(columns));
            }
            for (const bool grid : {false, true}) {
                const auto& items = AnnotateHashJoin(ctx, block ? "BlockHashJoinCore" : "ScalarHashJoinCore",
                                                     input, input, "Full", grid);
                UNIT_ASSERT_VALUES_EQUAL(items.size(), block ? 7U : 6U);
                for (const auto offset : {0, 3}) {
                    UNIT_ASSERT(items[offset] == column(optional));
                    UNIT_ASSERT(items[offset + 1] == column(optional));
                    UNIT_ASSERT(items[offset + 2] == column(nullType));
                }
            }
        }
    }

    Y_UNIT_TEST(ScalarLeftJoinKeepsNull) {
        TExprContext ctx;
        const auto* keyType = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto* nullType = ctx.MakeType<TNullExprType>();
        const auto flow = [&](TTypeAnnotationNode::TListType items) {
            return ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(items));
        };

        const auto& items = AnnotateHashJoin(ctx, "ScalarHashJoinCore",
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

        const auto& items = AnnotateHashJoin(ctx, "BlockHashJoinCore",
            stream({keyType}), stream({keyType, nullType}));

        UNIT_ASSERT_VALUES_EQUAL(items.size(), 4U);
        UNIT_ASSERT(items[1] == ctx.MakeType<TBlockExprType>(ctx.MakeType<TOptionalExprType>(keyType)));
        UNIT_ASSERT(items[2] == ctx.MakeType<TBlockExprType>(nullType));
    }
}

} // namespace NYql::NDq
