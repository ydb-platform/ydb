#include "yql_co_ifpresent.h"
#include "yql_co.h"

#include <yql/essentials/ast/yql_constraint.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>

#include <algorithm>
#include <iterator>

namespace NYql {

template <EIfPresentFinalRewrite FinalRewrite>
TExprNode::TPtr OptimizeIfPresent(const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& types, const TOptimizeContext* optCtx) {
    auto optionals = node->ChildrenList();
    optionals.resize(optionals.size() - 2U);
    const auto& lambda = *node->Child(optionals.size());
    bool requiresEvaluation = false;
    for (const auto& optional : optionals) {
        requiresEvaluation = requiresEvaluation || optional->HasSideEffects() || optional->GetWorldLinks();
        if (optional->GetConstraint<TEmptyConstraintNode>() || optional->IsCallable({"Nothing", "EmptyFrom"})) {
            // Inputs after the first empty optional are not evaluated.
            if (requiresEvaluation) {
                return node;
            }
            YQL_CLOG(DEBUG, Core) << node->Content() << " over " << optional->Content();
            return node->TailPtr();
        }
    }

    if (lambda.Tail().GetDependencyScope()->second != &lambda) {
        YQL_CLOG(DEBUG, Core) << node->Content() << " where then branch isn't depended on optional";
        if (1U == optionals.size()) {
            // clang-format off
            return ctx.Builder(node->Pos())
                .Callable("If")
                    .Callable(0, "Exists")
                        .Add(0, std::move(optionals.front()))
                    .Seal()
                    .Add(1, lambda.TailPtr())
                    .Add(2, node->TailPtr())
                .Seal().Build();
            // clang-format on
        }

        std::for_each(optionals.begin(), optionals.end(), [&ctx](TExprNode::TPtr& node) {
            const auto p = node->Pos();
            node = ctx.NewCallable(p, "Exists", {std::move(node)});
        });
        // clang-format off
        return ctx.Builder(node->Pos())
            .Callable("If")
                .Callable(0, "And")
                    .Add(std::move(optionals))
                .Seal()
                .Add(1, lambda.TailPtr())
                .Add(2, node->TailPtr())
            .Seal().Build();
        // clang-format on
    }

    if (std::any_of(optionals.cbegin(), optionals.cend(), [](const TExprNode::TPtr& node) { return node->IsCallable("Just"); })) {
        YQL_CLOG(DEBUG, Core) << node->Content() << " over Just.";
        TExprNode::TListType args;
        args.reserve(optionals.size());
        std::for_each(optionals.begin(), optionals.end(), [&args](TExprNode::TPtr& arg) {
            if (arg->IsCallable("Just")) {
                arg = arg->HeadPtr();
            } else {
                args.emplace_back(std::move(arg));
            }
        });

        if (args.empty()) {
            TNodeOnNodeOwnedMap replaces(optionals.size());
            for (ui32 i = 0U; i < optionals.size(); ++i) {
                replaces.emplace(lambda.Head().Child(i), std::move(optionals[i]));
            }
            return ctx.ReplaceNodes(lambda.TailPtr(), replaces);
        }

        // clang-format off
        auto simplify = ctx.Builder(node->Pos())
            .Lambda()
                .Params("items", args.size())
                .Apply(lambda)
                    .Do([&](TExprNodeReplaceBuilder& parent) -> TExprNodeReplaceBuilder& {
                        for (auto i = 0U, j = 0U; i < optionals.size(); ++i) {
                            if (auto opt = std::move(optionals[i])) {
                                parent.With(i, std::move(opt));
                            } else {
                                parent.With(i, "items", j++);
                            }
                        }
                        return parent;
                    })
                .Seal()
            .Seal().Build();
        // clang-format on

        args.emplace_back(std::move(simplify));
        args.emplace_back(node->TailPtr());
        return ctx.ChangeChildren(*node, std::move(args));
    }

    const bool hasSingleInput = 3U == node->ChildrenSize();
    const auto& input = node->Head();
    const bool isTransparentInput = hasSingleInput && IsTransparentIfPresent(input);
    // Coalesce can also inline this input. Pulling up independent inputs preserves sharing.
    const bool preserveSharedInput = isTransparentInput && IsIfPresentFixMultiusageEnabled(&types) && (!optCtx || !optCtx->IsSingleUsage(input));

    if (hasSingleInput && !preserveSharedInput) {
        if (&lambda.Tail() == &lambda.Head().Head()) {
            YQL_CLOG(DEBUG, Core) << "Simplify " << node->Content() << " as Coalesce";
            return ctx.NewCallable(node->Pos(), "Coalesce", {node->HeadPtr(), node->TailPtr()});
        }

        if (isTransparentInput) {
            YQL_CLOG(DEBUG, Core) << node->Content() << " over transparent " << input.Content();
            // clang-format off
            return ctx.Builder(node->Pos())
                .Callable(node->Content())
                    .Add(0, input.HeadPtr())
                    .Lambda(1)
                        .Param("item")
                        .Apply(*node->Child(1))
                            .With(0)
                                .ApplyPartial(input.Child(1)->HeadPtr(), input.Child(1)->Tail().HeadPtr())
                                    .With(0, "item")
                                .Seal()
                            .Done()
                        .Seal()
                    .Seal()
                    .Add(2, node->TailPtr())
                .Seal().Build();
            // clang-format on
        }

        if (lambda.Tail().IsCallable({"SafeCast", "StrictCast"}) && node->Tail().IsCallable({"Nothing", "EmptyFrom"}) && &lambda.Tail().Head() == &lambda.Head().Head() &&
            ETypeAnnotationKind::Optional != node->Head().GetTypeAnn()->Cast<TOptionalExprType>()->GetItemType()->GetKind()) {
            YQL_CLOG(DEBUG, Core) << "Drop " << node->Content() << " with " << lambda.Tail().Content() << " and " << node->Tail().Content();
            return ctx.ChangeChild(lambda.Tail(), 0U, node->HeadPtr());
        }

        if constexpr (FinalRewrite == EIfPresentFinalRewrite::ConvertToFlatMap) {
            if (node->Tail().IsCallable({"Nothing", "EmptyFrom"}) && node->Tail().GetTypeAnn()->GetKind() != ETypeAnnotationKind::Pg) {
                YQL_CLOG(DEBUG, Core) << node->Content() << " with else " << node->Tail().Content();
                return ctx.NewCallable(node->Pos(), "FlatMap", {node->HeadPtr(), node->ChildPtr(1)});
            }
        }
    }

    if constexpr (FinalRewrite == EIfPresentFinalRewrite::PullUpIndependentInputs) {
        if (lambda.Tail().IsCallable("IfPresent") && &node->Tail() == &lambda.Tail().Tail() && lambda.Tail().Head().GetDependencyScope()->second != &lambda) {
            auto innerOptionals = lambda.Tail().ChildrenList();
            innerOptionals.resize(innerOptionals.size() - 2U);
            const auto find = std::find_if(innerOptionals.cbegin(), innerOptionals.cend(), [l = &lambda](const TExprNode::TPtr& child) {
                return child->GetDependencyScope()->second == l;
            });
            const auto count = std::distance(innerOptionals.cbegin(), find);
            YQL_CLOG(DEBUG, Core) << node->Content() << " pull " << count << " arg(s) from inner " << lambda.Tail().Content();

            auto& innerLambda = *lambda.Tail().Child(innerOptionals.size());

            auto args = lambda.Head().ChildrenList();
            auto innerArgs = innerLambda.Head().ChildrenList();

            const auto splitter = [count](TExprNode::TListType& src, TExprNode::TListType& dst) {
                dst.reserve(dst.size() + count);
                auto it = src.begin();
                std::advance(it, count);
                std::move(src.begin(), it, std::back_inserter(dst));
                src.erase(src.cbegin(), it);
            };

            splitter(innerArgs, args);
            splitter(innerOptionals, optionals);

            auto body = innerLambda.TailPtr();
            if (!(innerArgs.empty() || innerOptionals.empty())) {
                innerOptionals.emplace_back(ctx.DeepCopyLambda(*ctx.NewLambda(innerLambda.Pos(), ctx.NewArguments(innerLambda.Head().Pos(), std::move(innerArgs)), std::move(body))));
                innerOptionals.emplace_back(lambda.Tail().TailPtr());
                body = ctx.ChangeChildren(lambda.Tail(), std::move(innerOptionals));
            }

            optionals.emplace_back(ctx.DeepCopyLambda(*ctx.NewLambda(lambda.Pos(), ctx.NewArguments(lambda.Head().Pos(), std::move(args)), std::move(body))));
            optionals.emplace_back(node->TailPtr());
            return ctx.ChangeChildren(*node, std::move(optionals));
        }
    }

    return node;
}

template TExprNode::TPtr OptimizeIfPresent<EIfPresentFinalRewrite::ConvertToFlatMap>(
    const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& types, const TOptimizeContext* optCtx);
template TExprNode::TPtr OptimizeIfPresent<EIfPresentFinalRewrite::PullUpIndependentInputs>(
    const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& types, const TOptimizeContext* optCtx);
template TExprNode::TPtr OptimizeIfPresent<EIfPresentFinalRewrite::None>(
    const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& types, const TOptimizeContext* optCtx);

} // namespace NYql
