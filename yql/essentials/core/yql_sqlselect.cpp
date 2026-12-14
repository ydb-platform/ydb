#include "yql_sqlselect.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_module_helpers.h>
#include <yql/essentials/core/yql_opt_utils.h>

namespace NYql {

TVector<TSqlStarItem> GetSqlStarItems(
    const TStructExprType& type,
    const TExprNode& columns,
    const TSqlStarSourceResolver& resolveSource,
    TColumnOrder* outputOrder)
{
    TVector<TSqlStarItem> items(Reserve(type.GetSize()));
    THashSet<ui32> used;
    TColumnOrder sourceOrder;
    for (const auto& entry : columns.Children()) {
        // An atom uses one name for both roles. A list carries (output name, source member).
        const bool hasExplicitOutputName = entry->IsList();
        const TStringBuf output = hasExplicitOutputName ? entry->Head().Content() : entry->Content();
        const TStringBuf source = hasExplicitOutputName ? entry->Tail().Content() : output;
        if (outputOrder) {
            outputOrder->AddColumn(TString(output));
        }

        // Repeated bound members can refer to separate physical row fields.
        TString sourceName = resolveSource
            ? resolveSource(source, hasExplicitOutputName ? TMaybe<TStringBuf>(output) : Nothing())
            : TString(source);
        const TString physicalName = sourceOrder.AddColumn(sourceName);
        if (const auto index = type.FindItem(physicalName); index && used.insert(*index).second) {
            items.push_back({type.GetItems()[*index], std::move(sourceName), output, hasExplicitOutputName});
        }
    }

    // Preserve all remaining members in struct order, with their own physical names.
    for (ui32 index = 0; index < type.GetSize(); ++index) {
        if (!used.contains(index)) {
            const auto* field = type.GetItems()[index];
            items.push_back({field, TString(field->GetName()), Nothing()});
        }
    }
    return items;
}

TExprNode::TPtr ExpandYqlTraitsFactory(
    const TExprNode::TPtr& factory,
    TExprNode::TPtr listType,
    TExprNode::TListType extractors,
    TExprContext& ctxExpr,
    TTypeAnnotationContext& ctxTypes)
{
    TString name(factory->Child(0)->Content());

    TString module;
    if (factory->IsCallable("YqlAggFactory")) {
        module = "aggregate";
    } else if (factory->IsCallable("YqlWinFactory")) {
        module = "window";
    } else {
        YQL_ENSURE(false, "Unexpected " << factory->Content());
    }

    TString path = "/lib/yql/" + module + ".yqls";
    TString binding = name + "_traits_factory";

    TExprNode::TPtr traitsFactory = ImportDeeplyCopied(
        factory->Child(0)->Pos(ctxExpr),
        path, binding, ctxExpr, ctxTypes);
    YQL_ENSURE(traitsFactory);

    // clang-format off
    TExprNode::TPtr traits = ctxExpr.Builder(factory->Pos())
        .Apply(traitsFactory)
            .With(0, std::move(listType))
            .Do([&](TExprNodeReplaceBuilder& parent) -> TExprNodeReplaceBuilder& {
                for (ui32 index = 0; index < extractors.size(); ++index) {
                    parent.With(index + 1, std::move(extractors[index]));
                }

                for (ui32 index = 1; index < factory->ChildrenSize(); ++index) {
                    parent.With(index + extractors.size(), factory->ChildPtr(index));
                }

                return parent;
            })
        .Seal()
        .Build();
    // clang-format on

    ctxExpr.Step.Repeat(TExprStep::ExpandApplyForLambdas);
    auto status = ExpandApplyNoRepeat(traits, traits, ctxExpr, ctxTypes);
    YQL_ENSURE(status == IGraphTransformer::TStatus::Ok);

    return traits;
}

size_t DefValIndex(const TExprNode::TPtr& traits) {
    if (traits->IsCallable("AggregationTraits")) {
        return 7;
    }

    if (traits->IsCallable("WindowTraits")) {
        return 5;
    }

    YQL_ENSURE(false, "unexpected " << traits->Content());
}

TExprNode::TPtr ExpandResultType(
    const TExprNode::TPtr& traits,
    const TExprNode::TPtr& body,
    TExprContext& ctxExpr)
{
    const size_t defValIndex = DefValIndex(traits);

    // clang-format off
    TExprNode::TPtr init = ctxExpr.Builder(traits->Pos())
        .Apply(traits->Child(1))
            .With(0, body)
            .Do([&](TExprNodeReplaceBuilder& parent) -> TExprNodeReplaceBuilder& {
                if (traits->Child(1)->Head().ChildrenSize() == 2) {
                    parent.With(1, ctxExpr.Builder(traits->Pos())
                        .Callable("InstanceOf")
                            .Callable(0, "DataType")
                                .Atom(0, "Uint32")
                            .Seal()
                        .Seal()
                        .Build());
                }

                return parent;
            })
        .Seal()
        .Build();
    // clang-format on

    TExprNode::TPtr defVal = traits->ChildPtr(defValIndex);
    const bool isDefault = !defVal->IsCallable("Null");

    // clang-format off
    TExprNode::TPtr finish = ctxExpr.Builder(traits->Pos())
        .Apply(traits->Child(defValIndex - 1))
            .With(0, std::move(init))
        .Seal()
        .Build();
    // clang-format on

    if (defVal->IsLambda()) {
        // clang-format off
        auto finishType = ctxExpr.Builder(traits->Pos())
            .Callable("TypeOf")
                .Add(0, finish)
            .Seal()
            .Build();
        // clang-format on
        defVal = ExpandTraitsDefaultLambda(*defVal, std::move(finishType), ctxExpr);
    }

    if (isDefault) {
        // clang-format off
        finish = ctxExpr.Builder(traits->Pos())
            .Callable("Coalesce")
                .Add(0, std::move(finish))
                .Add(1, std::move(defVal))
            .Seal()
            .Build();
        // clang-format on
    }

    // clang-format off
    return ctxExpr.Builder(traits->Pos())
        .Callable("TypeOf")
            .Add(0, std::move(finish))
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ExpandSqlWindowCall(
    const TExprNode::TPtr& call,
    TExprNode::TPtr listType,
    TExprNode::TPtr keyExtractor,
    TAggsRewriter rewrite,
    TExprContext& ctxExpr,
    TTypeAnnotationContext& ctxTypes)
{
    YQL_ENSURE(call->IsCallable({"PgWindowCall", "YqlWin"}));
    const bool isYql = call->IsCallable("YqlWin");

    TString name(call->Child(0)->Content());
    SubstGlobal(name, "_", "");

    const size_t argsOffset = isYql ? 4 : 3;
    YQL_ENSURE(argsOffset <= call->ChildrenSize());
    const size_t argsCount = call->ChildrenSize() - argsOffset;
    const auto argAt = [&](size_t index) -> TExprNode::TPtr {
        return call->Child(argsOffset + index);
    };

    if (name == "rownumber" && argsCount == 0) {
        // clang-format off
        return ctxExpr.Builder(call->Pos())
            .Callable("RowNumber")
                .Add(0, std::move(listType))
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "cumedist" && argsCount == 0) {
        TExprNode::TListType options;
        if (!isYql || HasSetting(*call->Child(2), "ansi")) {
            options.push_back(ctxExpr.NewList(call->Pos(), {ctxExpr.NewAtom(call->Pos(), "ansi")}));
        }
        // clang-format off
        return ctxExpr.Builder(call->Pos())
            .Callable("CumeDist")
                .Add(0, std::move(listType))
                .Add(1, ctxExpr.NewList(call->Pos(), std::move(options)))
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "ntile" && argsCount == 1) {
        TExprNode::TPtr arg = argAt(0);

        if (!isYql) {
            // clang-format off
            arg = ctxExpr.Builder(arg->Pos())
                .Callable("Unwrap")
                    .Callable(0, "FromPg")
                        .Add(0, std::move(arg))
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        // clang-format off
        return ctxExpr.Builder(call->Pos())
            .Callable("NTile")
                .Add(0, std::move(listType))
                .Add(1, std::move(arg))
            .Seal()
            .Build();
        // clang-format on
    }

    if ((name == "rank" || name == "denserank" || name == "percentrank") &&
        ((isYql && argsCount <= 1) || (!isYql && argsCount == 0)))
    {
        TStringBuf callable;
        if (name == "rank") {
            callable = "Rank";
        } else if (name == "denserank") {
            callable = "DenseRank";
        } else if (name == "percentrank") {
            callable = "PercentRank";
        } else {
            YQL_ENSURE(false, "unexpected " << name);
        }

        if (isYql && argsCount == 1) {
            // Unlike SQL rank(), YqlSelect Rank(expr) uses expr as the rank key,
            // which may differ from the window ORDER BY key in keyExtractor.
            // Build a fresh lambda so rewrite() can bind expr to its own row argument.
            // clang-format off
            keyExtractor = ctxExpr.Builder(call->Pos())
                .Lambda()
                    .Param("row")
                    .Callable("Void")
                    .Seal()
                .Seal()
                .Build();
            // clang-format on

            keyExtractor = ctxExpr.ChangeChild(
                *keyExtractor,
                1,
                rewrite(argAt(0), keyExtractor->Head().HeadPtr()));
        }

        TExprNode::TPtr options;
        if (isYql) {
            options = call->ChildPtr(2);
        } else {
            // clang-format off
            options = ctxExpr.Builder(call->Pos())
                .List()
                    .List(0)
                        .Atom(0, "ansi")
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        // clang-format off
        return ctxExpr.Builder(call->Pos())
            .Callable(callable)
                .Add(0, std::move(listType))
                .Add(1, keyExtractor)
                .Add(2, std::move(options))
            .Seal()
            .Build();
        // clang-format on
    }

    if ((name == "lead" || name == "lag") &&
        ((isYql && argsCount <= 2) || (!isYql && argsCount == 1)))
    {
        TExprNode::TPtr row = ctxExpr.NewArgument(call->Pos(), "row");

        TExprNode::TPtr arg = argAt(0);
        arg = rewrite(arg, row);

        TExprNode::TPtr offset = (argsCount == 2) ? argAt(1) : nullptr;

        TExprNode::TPtr extractor = ctxExpr.NewLambda(
            arg->Pos(), ctxExpr.NewArguments(call->Pos(), {row}), std::move(arg));

        if (offset) {
            // clang-format off
            return ctxExpr.Builder(call->Pos())
                .Callable(name == "lead" ? "Lead" : "Lag")
                    .Add(0, std::move(listType))
                    .Add(1, std::move(extractor))
                    .Add(2, std::move(offset))
                .Seal()
                .Build();
            // clang-format on
        }

        // clang-format off
        return ctxExpr.Builder(call->Pos())
            .Callable(name == "lead" ? "Lead" : "Lag")
                .Add(0, std::move(listType))
                .Add(1, std::move(extractor))
            .Seal()
            .Build();
        // clang-format on
    }

    const bool ignoreNulls = isYql && name.EndsWith("ignorenulls");
    TStringBuf valueFunction(name);
    if (ignoreNulls) {
        valueFunction.ChopSuffix("ignorenulls");
    }
    if (((valueFunction == "firstvalue" || valueFunction == "lastvalue") && argsCount == 1) ||
        (valueFunction == "nthvalue" && argsCount == 2))
    {
        TString traitName;
        if (valueFunction == "firstvalue") {
            traitName = "first_value";
        } else if (valueFunction == "lastvalue") {
            traitName = "last_value";
        } else if (valueFunction == "nthvalue") {
            traitName = "nth_value";
        } else {
            YQL_ENSURE(false, "unexpected " << name);
        }

        if (ignoreNulls) {
            traitName += "_ignore_nulls";
        }

        TString path = "/lib/yql/window.yqls";
        TString binding = traitName + "_traits_factory";

        TExprNode::TPtr factory = ImportDeeplyCopied(
            call->Pos(ctxExpr),
            path, binding, ctxExpr, ctxTypes);
        YQL_ENSURE(factory);

        TExprNode::TPtr row = ctxExpr.NewArgument(call->Pos(), "row");

        TExprNode::TPtr arg = argAt(0);
        arg = rewrite(arg, row);

        TExprNode::TPtr extractor = ctxExpr.NewLambda(
            arg->Pos(), ctxExpr.NewArguments(call->Pos(), {row}), std::move(arg));

        TExprNode::TPtr traits;
        if (argsCount == 2) {
            TExprNode::TPtr offset = argAt(1);

            if (!isYql) {
                // clang-format off
                offset = ctxExpr.Builder(offset->Pos())
                    .Callable("FromPg")
                        .Add(0, std::move(offset))
                    .Seal()
                    .Build();
                // clang-format on
            }

            // clang-format off
            traits = ctxExpr.Builder(factory->Pos())
                .Apply(factory)
                    .With(0, std::move(listType))
                    .With(1, std::move(extractor))
                    .With(2, std::move(offset))
                .Seal()
                .Build();
            // clang-format on
        } else {
            // clang-format off
            traits = ctxExpr.Builder(factory->Pos())
                .Apply(factory)
                    .With(0, std::move(listType))
                    .With(1, std::move(extractor))
                .Seal()
                .Build();
            // clang-format on
        }

        ctxExpr.Step.Repeat(TExprStep::ExpandApplyForLambdas);
        auto status = ExpandApplyNoRepeat(traits, traits, ctxExpr, ctxTypes);
        YQL_ENSURE(status == IGraphTransformer::TStatus::Ok);

        return traits;
    }

    ctxExpr.AddError(TIssue(
        call->Pos(ctxExpr),
        TStringBuilder()
            << "A window function " << name
            << "with " << argsCount << " arguments "
            << "is not yet supported"));
    return nullptr;
}

} // namespace NYql
