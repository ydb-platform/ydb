#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <library/cpp/testing/unittest/registar.h>

#include <optional>

namespace NYql::NDq {
namespace {

const TTypeAnnotationNode::TListType& AnnotateLeftJoin(TExprContext& ctx, TStringBuf callable,
    const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType)
{
    const auto pos = ctx.AppendPosition({});
    auto left = ctx.NewArgument(pos, "left");
    left->SetTypeAnn(leftType);
    auto right = ctx.NewArgument(pos, "right");
    right->SetTypeAnn(rightType);
    const auto join = ctx.NewCallable(pos, callable, {
        std::move(left),
        std::move(right),
        ctx.NewAtom(pos, "Left"),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "a.key")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "b.key")}),
        ctx.NewList(pos, {}),
    });

    TExprNode::TPtr output;
    const auto status = CreateDqTypeAnnotationTransformer()->Transform(join, output, ctx);
    UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    return GetSeqItemType(*output->GetTypeAnn()).Cast<TMultiExprType>()->GetItems();
}

struct THashJoinCoreInputs {
    TStringBuf Callable;
    const TTypeAnnotationNode* Left;
    const TTypeAnnotationNode* Right;
};

// Inputs with the same scalar columns for BlockHashJoinCore (wide block stream) and ScalarHashJoinCore (wide flow).
THashJoinCoreInputs MakeHashJoinCoreInputs(TExprContext& ctx, bool block, TTypeAnnotationNode::TListType left,
    TTypeAnnotationNode::TListType right)
{
    const auto wrap = [&](TTypeAnnotationNode::TListType items) -> const TTypeAnnotationNode* {
        if (!block) {
            return ctx.MakeType<TFlowExprType>(ctx.MakeType<TMultiExprType>(items));
        }
        for (auto& item : items) {
            item = ctx.MakeType<TBlockExprType>(item);
        }
        items.push_back(ctx.MakeType<TScalarExprType>(ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64)));
        return ctx.MakeType<TStreamExprType>(ctx.MakeType<TMultiExprType>(items));
    };
    return {block ? "BlockHashJoinCore" : "ScalarHashJoinCore", wrap(std::move(left)), wrap(std::move(right))};
}

// Builds a filter lambda whose arguments are already annotated with argTypes. Its body is the argument
// at bodyArg, or Void when bodyArg is not set. If the type annotation expects other argument types it
// rewrites the lambda, which is visible as a non-Ok status and new argument types.
TExprNode::TPtr MakeTypedFilter(TExprContext& ctx, TPositionHandle pos, const TTypeAnnotationNode::TListType& argTypes,
    std::optional<ui32> bodyArg)
{
    TExprNode::TListType args;
    for (ui32 i = 0; i < argTypes.size(); ++i) {
        auto arg = ctx.NewArgument(pos, TStringBuilder() << "arg" << i);
        arg->SetTypeAnn(argTypes[i]);
        args.push_back(std::move(arg));
    }
    TExprNode::TPtr body;
    if (bodyArg) {
        body = args.at(*bodyArg);
    } else {
        body = ctx.NewCallable(pos, "Void", {});
        body->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    }
    auto arguments = ctx.NewArguments(pos, std::move(args));
    arguments->SetTypeAnn(ctx.MakeType<TUnitExprType>());
    auto lambda = ctx.NewLambda(pos, std::move(arguments), TExprNode::TPtr(body));
    lambda->SetTypeAnn(body->GetTypeAnn());
    return lambda;
}

TExprNode::TPtr MakeHashJoinCore(TExprContext& ctx, const THashJoinCoreInputs& inputs, TStringBuf joinKind,
    TExprNode::TListType filters, bool withSettings = true)
{
    const auto pos = ctx.AppendPosition({});
    auto left = ctx.NewArgument(pos, "left");
    left->SetTypeAnn(inputs.Left);
    auto right = ctx.NewArgument(pos, "right");
    right->SetTypeAnn(inputs.Right);
    TExprNode::TListType children = {
        std::move(left),
        std::move(right),
        ctx.NewAtom(pos, joinKind),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "0")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "a.key")}),
        ctx.NewList(pos, {ctx.NewAtom(pos, "b.key")}),
    };
    if (withSettings) {
        children.push_back(ctx.NewList(pos, {}));
    }
    for (auto& filter : filters) {
        children.push_back(std::move(filter));
    }
    return ctx.NewCallable(pos, inputs.Callable, std::move(children));
}

IGraphTransformer::TStatus Annotate(const TExprNode::TPtr& node, TExprContext& ctx) {
    TExprNode::TPtr output;
    return CreateDqTypeAnnotationTransformer()->Transform(node, output, ctx);
}

const TTypeAnnotationNode* FilterArgType(const TExprNode& join, ui32 filterIndex, ui32 argIndex) {
    return join.Child(filterIndex)->Head().Child(argIndex)->GetTypeAnn();
}

} // namespace

// Runs the same test body for ScalarHashJoinCore (Block = false) and BlockHashJoinCore (Block = true).
#define Y_UNIT_TEST_HASH_JOIN_CORES(N)        \
    void N(bool Block);                       \
    Y_UNIT_TEST(N##Scalar) {                  \
        N(false);                             \
    }                                         \
    Y_UNIT_TEST(N##Block) {                   \
        N(true);                              \
    }                                         \
    void N(bool Block)

// BlockHashJoinCore and ScalarHashJoinCore must accept the same arguments, including the filter lambdas.
Y_UNIT_TEST_SUITE(DqHashJoinCoreFilters) {
    Y_UNIT_TEST_HASH_JOIN_CORES(AcceptsAllFilters) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto* flag = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Bool);
        const auto* optFlag = ctx.MakeType<TOptionalExprType>(flag);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key, flag}, {key, flag});

        // Inner join: the right side keeps its types in filters.
        auto join = MakeHashJoinCore(ctx, inputs, "Inner", {
            MakeTypedFilter(ctx, pos, {key, flag}, 1),
            MakeTypedFilter(ctx, pos, {key, flag}, 1),
            MakeTypedFilter(ctx, pos, {key, flag, key, flag}, 3),
        });
        UNIT_ASSERT_C(Annotate(join, ctx) == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetSeqItemType(*join->GetTypeAnn()).Cast<TMultiExprType>()->GetSize(), Block ? 5U : 4U);

        // Left join: right columns are optional in the right and common filters.
        join = MakeHashJoinCore(ctx, inputs, "Left", {
            MakeTypedFilter(ctx, pos, {key, flag}, 1),
            MakeTypedFilter(ctx, pos, {ctx.MakeType<TOptionalExprType>(key), optFlag}, 1),
            MakeTypedFilter(ctx, pos, {key, flag, ctx.MakeType<TOptionalExprType>(key), optFlag}, 3),
        });
        UNIT_ASSERT_C(Annotate(join, ctx) == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(LeftJoinRightFilterArgsBecomeOptional) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto* flag = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Bool);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key, flag}, {key, flag});

        auto join = MakeHashJoinCore(ctx, inputs, "Left", {
            MakeTypedFilter(ctx, pos, {key, flag}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key, flag}, 1),
        });
        UNIT_ASSERT(Annotate(join, ctx) == IGraphTransformer::TStatus::Repeat);
        UNIT_ASSERT(FilterArgType(*join, 8, 1) == flag);
        UNIT_ASSERT(FilterArgType(*join, 9, 0) == ctx.MakeType<TOptionalExprType>(key));
        UNIT_ASSERT(FilterArgType(*join, 9, 1) == ctx.MakeType<TOptionalExprType>(flag));
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(VoidFilterMeansNoFilter) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key}, {key});

        auto join = MakeHashJoinCore(ctx, inputs, "LeftSemi", {
            MakeTypedFilter(ctx, pos, {key}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key, key}, std::nullopt),
        });
        UNIT_ASSERT_C(Annotate(join, ctx) == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(RejectsNonBoolFilter) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key}, {key});

        auto join = MakeHashJoinCore(ctx, inputs, "Inner", {MakeTypedFilter(ctx, pos, {key}, 0)});
        UNIT_ASSERT(Annotate(join, ctx) == IGraphTransformer::TStatus::Error);
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(SettingsAreOptional) {
        TExprContext ctx;
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key}, {key});

        auto join = MakeHashJoinCore(ctx, inputs, "Inner", {}, /* withSettings */ false);
        UNIT_ASSERT_VALUES_EQUAL(join->ChildrenSize(), 7U);
        UNIT_ASSERT_C(Annotate(join, ctx) == IGraphTransformer::TStatus::Ok, ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetSeqItemType(*join->GetTypeAnn()).Cast<TMultiExprType>()->GetSize(), Block ? 3U : 2U);
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(RejectsNonTupleSettings) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key}, {key});

        auto join = MakeHashJoinCore(ctx, inputs, "Inner", {}, /* withSettings */ false);
        auto children = join->ChildrenList();
        children.push_back(ctx.NewAtom(pos, "settings"));
        join = ctx.ChangeChildren(*join, std::move(children));
        UNIT_ASSERT(Annotate(join, ctx) == IGraphTransformer::TStatus::Error);
    }

    Y_UNIT_TEST_HASH_JOIN_CORES(RejectsTooManyArgs) {
        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        const auto* key = ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto inputs = MakeHashJoinCoreInputs(ctx, Block, {key}, {key});

        auto join = MakeHashJoinCore(ctx, inputs, "Inner", {
            MakeTypedFilter(ctx, pos, {key}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key, key}, std::nullopt),
            MakeTypedFilter(ctx, pos, {key}, std::nullopt),
        });
        UNIT_ASSERT(Annotate(join, ctx) == IGraphTransformer::TStatus::Error);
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
