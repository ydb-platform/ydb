#include "type_ann_yql.h"

#include <yql/essentials/core/yql_module_helpers.h>
#include <yql/essentials/core/yql_sqlselect.h>

namespace NYql::NTypeAnnImpl {
namespace {

bool ValidateYqlTraitsFactoryArity(
    const TExprNode& input, const TExprNode& factory, size_t extractorCount, TExprContext& ctx)
{
    YQL_ENSURE(factory.IsLambda());
    const size_t expectedArgsCount = factory.Head().ChildrenSize();
    YQL_ENSURE(expectedArgsCount >= 2);
    const size_t actualArgsCount = input.ChildrenSize() + extractorCount;

    if (expectedArgsCount != actualArgsCount) {
        ctx.AddError(TIssue(
            input.Head().Pos(ctx),
            TStringBuilder() << "Expected " << expectedArgsCount << " arguments, "
                             << "but got " << actualArgsCount));
        return false;
    }

    return true;
}

IGraphTransformer::TStatus AnnotateYqlTraitsFactory(
    const TExprNode::TPtr& input, const TString& modulePath, TExtContext& ctx)
{
    if (!EnsureMinArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(input->Head(), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal || !ctx.Types.Modules) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    const auto* factory = ImportFreezed(
        input->Head().Pos(ctx.Expr), modulePath,
        TString(input->Head().Content()) + "_traits_factory", ctx.Expr, ctx.Types);
    if (!factory) {
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

} // namespace

bool ValidateYqlAggregationFactoryArity(const TExprNode& input, size_t extractorCount, TExtContext& ctx) {
    const TString modulePath = input.IsCallable("YqlAggFactory")
                                   ? "/lib/yql/aggregate.yqls"
                                   : "/lib/yql/window.yqls";
    const auto* factory = ImportFreezed(
        input.Head().Pos(ctx.Expr), modulePath,
        TString(input.Head().Content()) + "_traits_factory", ctx.Expr, ctx.Types);
    return factory && ValidateYqlTraitsFactoryArity(input, **factory, extractorCount, ctx.Expr);
}

TExprNode::TPtr ExpandYqlAggregationTraits(
    const TExprNode::TPtr& input, ui32 argumentsOffset, TExtContext& ctx)
{
    // clang-format off
    auto listType = ctx.Expr.Builder(input->Pos())
        .Callable("ListType")
            .Callable(0, "TypeOf")
                .Add(0, input->ChildPtr(argumentsOffset - 1))
            .Seal()
        .Seal()
        .Build();

    TExprNode::TListType extractors;
    for (ui32 index = argumentsOffset; index < input->ChildrenSize(); ++index) {
        extractors.push_back(ctx.Expr.Builder(input->Pos())
            .Lambda()
                .Param("row")
                .Set(input->ChildPtr(index))
            .Seal()
            .Build());
    }
    // clang-format on

    return ExpandYqlTraitsFactory(
        input->HeadPtr(), std::move(listType), std::move(extractors), ctx.Expr, ctx.Types);
}

IGraphTransformer::TStatus YqlAggFactoryWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx)
{
    Y_UNUSED(output);

    return AnnotateYqlTraitsFactory(input, "/lib/yql/aggregate.yqls", ctx);
}

IGraphTransformer::TStatus YqlWinFactoryWrapper(
    const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx)
{
    Y_UNUSED(output);

    return AnnotateYqlTraitsFactory(input, "/lib/yql/window.yqls", ctx);
}

} // namespace NYql::NTypeAnnImpl
