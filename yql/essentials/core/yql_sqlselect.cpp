#include "yql_sqlselect.h"

#include <util/string/ascii.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_module_helpers.h>
#include <yql/essentials/core/yql_opt_utils.h>

namespace NYql {

namespace {

struct TUnionByName {
    THashMap<TString, TString> Names;
    THashMap<TString, THolder<TUnionByName>> Nested;
    TColumnOrder Order;
    bool CaseInsensitive;
    bool AllowMissing;
    bool Initialized = false;

    bool CollectNames(const TExprNode& input, const TColumnOrder& order, const TStructExprType& type, TExprContext& ctx) {
        THashSet<TString> seen;
        for (const auto& [logical, physical] : order) {
            const TString key = CaseInsensitive ? to_lower(logical) : logical;
            if (!seen.insert(key).second) {
                ctx.AddError(TIssue(input.Pos(ctx), TStringBuilder() << "Duplicate UNION column: " << logical));
                return false;
            }
            if (Initialized && !AllowMissing && !Names.contains(key)) {
                ctx.AddError(TIssue(input.Pos(ctx), TStringBuilder() << "Unexpected UNION column: " << logical));
                return false;
            }
            if (Names.emplace(key, logical).second) {
                Order.AddColumn(logical);
            }
            if (!CollectNested(input, key, *type.GetItems()[*type.FindItem(physical)]->GetItemType(), ctx)) {
                return false;
            }
        }
        if (!AllowMissing && seen.size() != Names.size()) {
            ctx.AddError(TIssue(input.Pos(ctx), "UNION BY NAME inputs have different columns"));
            return false;
        }
        Initialized = true;
        return true;
    }

    bool CollectNested(const TExprNode& input, const TString& key, const TTypeAnnotationNode& type, TExprContext& ctx) {
        if (type.GetKind() == ETypeAnnotationKind::Optional) {
            return CollectNested(input, key, *type.Cast<TOptionalExprType>()->GetItemType(), ctx);
        }
        if (type.GetKind() == ETypeAnnotationKind::List) {
            return CollectNested(input, key, *type.Cast<TListExprType>()->GetItemType(), ctx);
        }
        if (type.GetKind() != ETypeAnnotationKind::Struct) {
            return true;
        }
        auto& nested = Nested[key];
        if (!nested) {
            nested = MakeHolder<TUnionByName>();
            nested->CaseInsensitive = CaseInsensitive;
            nested->AllowMissing = AllowMissing;
        }
        const auto& structure = *type.Cast<TStructExprType>();
        return nested->CollectNames(input, StructOrder(structure), structure, ctx);
    }

    static TColumnOrder StructOrder(const TStructExprType& type) {
        TColumnOrder order;
        for (const auto* field : type.GetItems()) {
            order.AddColumn(TString(field->GetName()));
        }
        return order;
    }

    TExprNode::TPtr RenameNested(const TExprNode::TPtr& value, const TString& key, const TTypeAnnotationNode& type, TExprContext& ctx) const {
        const auto* nested = Nested.FindPtr(key);
        if (!nested) {
            return value;
        }
        if (type.GetKind() == ETypeAnnotationKind::Optional || type.GetKind() == ETypeAnnotationKind::List) {
            const auto* itemType = type.GetKind() == ETypeAnnotationKind::Optional ? type.Cast<TOptionalExprType>()->GetItemType()
                                                                                   : type.Cast<TListExprType>()->GetItemType();
            auto item = ctx.NewArgument(value->Pos(), "item");
            auto lambda = ctx.NewLambda(value->Pos(), ctx.NewArguments(value->Pos(), {item}), RenameNested(item, key, *itemType, ctx));
            return ctx.NewCallable(value->Pos(), "Map", {value, std::move(lambda)});
        }
        if (type.GetKind() == ETypeAnnotationKind::Struct) {
            const auto& structure = *type.Cast<TStructExprType>();
            return (*nested)->RenameStruct(value, StructOrder(structure), structure, ctx);
        }
        return value;
    }

    TExprNode::TPtr RenameStruct(const TExprNode::TPtr& row, const TColumnOrder& order, const TStructExprType& type, TExprContext& ctx) const {
        TExprNode::TListType members;
        for (const auto& [logical, physical] : order) {
            const TString key = CaseInsensitive ? to_lower(logical) : logical;
            auto value = ctx.NewCallable(row->Pos(), "Member", {row, ctx.NewAtom(row->Pos(), physical)});
            value = RenameNested(value, key, *type.GetItems()[*type.FindItem(physical)]->GetItemType(), ctx);
            members.push_back(ctx.NewList(row->Pos(), {ctx.NewAtom(row->Pos(), Names.at(key)), std::move(value)}));
        }
        return ctx.NewCallable(row->Pos(), "AsStruct", std::move(members));
    }

    TExprNode::TPtr RenameLambda(const TExprNode::TPtr& input, const TColumnOrder& order, TExprContext& ctx) const {
        auto row = ctx.NewArgument(input->Pos(), "row");
        const auto& type = *input->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
        auto lambda = ctx.NewLambda(input->Pos(), ctx.NewArguments(input->Pos(), {row}),
                                    RenameStruct(row, order, type, ctx));
        return lambda;
    }

    const TTypeAnnotationNode* RenameNestedType(const TString& key, const TTypeAnnotationNode* type, TExprContext& ctx) const {
        const auto* nested = Nested.FindPtr(key);
        if (!nested) {
            return type;
        }
        if (type->GetKind() == ETypeAnnotationKind::Optional) {
            return ctx.MakeType<TOptionalExprType>(RenameNestedType(key, type->Cast<TOptionalExprType>()->GetItemType(), ctx));
        }
        if (type->GetKind() == ETypeAnnotationKind::List) {
            return ctx.MakeType<TListExprType>(RenameNestedType(key, type->Cast<TListExprType>()->GetItemType(), ctx));
        }
        if (type->GetKind() == ETypeAnnotationKind::Struct) {
            const auto& structure = *type->Cast<TStructExprType>();
            return (*nested)->RenameStructType(StructOrder(structure), structure, ctx);
        }
        return type;
    }

    const TStructExprType* RenameStructType(const TColumnOrder& order, const TStructExprType& type, TExprContext& ctx) const {
        TVector<const TItemExprType*> members;
        for (const auto& [logical, physical] : order) {
            const TString key = CaseInsensitive ? to_lower(logical) : logical;
            const auto* fieldType = type.GetItems()[*type.FindItem(physical)]->GetItemType();
            members.push_back(ctx.MakeType<TItemExprType>(Names.at(key), RenameNestedType(key, fieldType, ctx)));
        }
        return ctx.MakeType<TStructExprType>(members);
    }
};

} // namespace

TMaybe<TYqlUnionByName> BuildYqlUnionByName(
    const TExprNode& settings, const TExprNode::TListType& inputs,
    TExprContext& ctx, const TTypeAnnotationContext& types)
{
    const auto& options = GetSetting(settings, "union_by_name")->Tail();
    TUnionByName names{.CaseInsensitive = HasSetting(settings, "case_insensitive_columns"),
                       .AllowMissing = HasSetting(options, "allow_missing_columns")};
    TYqlUnionByName result;
    for (const auto& input : inputs) {
        if (!EnsureListType(*input, ctx) ||
            !EnsureStructType(input->Pos(), *input->GetTypeAnn()->Cast<TListExprType>()->GetItemType(), ctx)) {
            return Nothing();
        }
        const auto order = types.LookupColumnOrder(*input);
        if (!order) {
            ctx.AddError(TIssue(input->Pos(ctx), "UNION BY NAME input requires ordered columns"));
            return Nothing();
        }
        const auto& structure = *input->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
        if (!names.CollectNames(*input, *order, structure, ctx)) {
            return Nothing();
        }
        result.Renames.push_back(names.RenameLambda(input, *order, ctx));
        result.Types.push_back(names.RenameStructType(*order, structure, ctx));
    }
    result.Order = std::move(names.Order);
    return result;
}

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
