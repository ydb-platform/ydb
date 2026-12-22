#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_selectivity.h>
#include <ydb/core/kqp/opt/rbo/copy_logical_subtree.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_statistics.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>
#include <ydb/core/kqp/opt/rbo/rules/kqp_rbo_index_selection.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/extract_predicate/extract_predicate.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <algorithm>
#include <functional>
#include <optional>

namespace NKikimr::NKqp {

namespace {

using namespace NYql::NNodes;
using namespace NKikimr;

// The rows under a point prefix are taken from the predicate only when statistics estimate every leaf: IS NULL,
// parameters and the like get fixed guesses (IS NULL is 1.0), which would overrule the lookup cost's distinct counts
bool IsEstimatedByStatistics(const TTreeNode& node) {
    if (node.Operator == ELogicalOperator::Leaf) {
        return node.Kind == EPredicateKind::Comparison || node.Kind == EPredicateKind::MergedRanges;
    }
    return std::all_of(node.Children.begin(), node.Children.end(),
                       [](const auto& child) { return child && IsEstimatedByStatistics(*child); });
}

std::shared_ptr<TTreeNode> PointPrefixPredicate(const TKeyRangeMatch& match, size_t len) {
    auto predicate = PointPrefixConsumed(match, len);
    return predicate && IsEstimatedByStatistics(*predicate) ? predicate : nullptr;
}

bool IsValidForRange(const NYql::TExprNode::TPtr& node) {
    TExprBase expr(node);
    if (auto sqlin = expr.Maybe<TCoSqlIn>()) {
        auto collection = sqlin.Cast().Collection().Ptr();
        bool result = true;
        VisitExpr(collection, [&](const TExprNode::TPtr& node) {
            if (node->IsCallable() && (node->Content().StartsWith("Dq") || node->Content().StartsWith("Kql") || node->Content().StartsWith("Kqp"))) {
                result = false;
                return false;
            }
            return true;
        });
        return result;
    }
    return true;
}

TExprNode::TPtr TypeAnnotateLambda(TExprNode::TPtr lambda, const TStructExprType* structType, TRBOContext& ctx) {
    if (!UpdateLambdaAllArgumentsTypes(lambda, {structType}, ctx.ExprCtx)) {
        return nullptr;
    }

    ctx.TypeAnnTransformer.Rewind();
    IGraphTransformer::TStatus status(IGraphTransformer::TStatus::Ok);
    do {
        status = ctx.TypeAnnTransformer.Transform(lambda, lambda, ctx.ExprCtx);
    } while (status == IGraphTransformer::TStatus::Repeat);

    return status == IGraphTransformer::TStatus::Ok ? lambda : nullptr;
}

// The extractor builds a key range for Exists, which requires an optional key.
TExprNode::TPtr FoldExistsOverNonOptional(TExprNode::TPtr lambda, const TStructExprType* structType, TRBOContext& ctx) {
    TOptimizeExprSettings settings(&ctx.TypeCtx);

    // So we try to fold Exists.
    const auto status = OptimizeExpr(lambda, lambda, [&](const TExprNode::TPtr& node, TExprContext& exprCtx) -> TExprNode::TPtr {
        return node->IsCallable("Exists") ? OptimizeExists(node, exprCtx, ctx.TypeCtx) : node;
    }, ctx.ExprCtx, settings);

    if (status == IGraphTransformer::TStatus::Error) {
        return nullptr;
    }

    return TypeAnnotateLambda(lambda, structType, ctx);
}

// The range extractor expects a non optional predicate typed over the read row type.
TExprNode::TPtr GetLambdaForRangeExtractor(TExprNode::TPtr node, const TTypeAnnotationNode* inputType, TRBOContext& rboCtx) {
    if (!inputType) {
        return node;
    }

    auto& ctx = rboCtx.ExprCtx;
    auto structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();

    auto lambda = TypeAnnotateLambda(ctx.DeepCopyLambda(*node), structType, rboCtx);
    if (lambda) {
        lambda = FoldExistsOverNonOptional(lambda, structType, rboCtx);
    }
    if (!lambda || !lambda->GetTypeAnn()->IsOptionalOrNull()) {
        return lambda;
    }

    // Wrap over coalesce.
    // clang-format off
    auto newBody = Build<TCoCoalesce>(ctx, node->Pos())
        .Predicate(TCoLambda(lambda).Body())
        .Value<TCoBool>()
            .Literal().Build("false")
        .Build()
    .Done();
    // clang-format on

    return TypeAnnotateLambda(ctx.NewLambda(node->Pos(), lambda->HeadPtr(), newBody.Ptr()), structType, rboCtx);
}

bool IsSuitableToExtractAndPushRanges(const IOperator& input, NYql::EStorageType applicableTableType) {
    if (input.Kind != EOperator::Filter) {
        return false;
    }

    const auto& source = *CastOperator<TOpFilter>(input).GetInput();
    if (source.Kind != EOperator::Source) {
        return false;
    }

    const auto& read = CastOperator<TOpRead>(source);
    return !read.RangeInfo && read.GetTableStorageType() == applicableTableType;
}

TPredicateExtractorSettings PrepareExtractorSettings(TKqpOptimizeContext& kqpCtx) {
    TPredicateExtractorSettings settings;
    settings.MergeAdjacentPointRanges = true;
    settings.HaveNextValueCallable = true;
    settings.BuildLiteralRange = true;
    settings.IsValidForRange = IsValidForRange;

    if (kqpCtx.Config->GetExtractPredicateRangesLimit() != 0) {
        settings.MaxRanges = kqpCtx.Config->GetExtractPredicateRangesLimit();
    } else {
        settings.MaxRanges = Nothing();
    }

    if (kqpCtx.QueryCtx->RuntimeParameterSizeLimitSatisfied && kqpCtx.QueryCtx->RuntimeParameterSizeLimit > 0) {
        settings.ExternalParameterMaxSize = kqpCtx.QueryCtx->RuntimeParameterSizeLimit;
    }

    return settings;
}

// Returns a bound value of a literal range in the form the read source takes as is: a literal, a null or a parameter
// of the key column type. The extractor converts the value to the key column type: it retypes an integer literal
// itself and wraps a Utf8 literal for a String key in ToString, which is folded here because the literal text stays
// the same. Null if the value has to be computed.
TExprNode::TPtr GetLiteralBoundValue(const TExprNode::TPtr& value, const TTypeAnnotationNode& keyType, TExprContext& ctx) {
    const TTypeAnnotationNode* type = value->GetTypeAnn();
    if (!type) {
        return nullptr;
    }

    if (value->IsCallable("Just")) {
        return GetLiteralBoundValue(value->HeadPtr(), keyType, ctx);
    }

    if (!IsSameAnnotation(*RemoveOptionalType(type), *RemoveOptionalType(&keyType))) {
        return nullptr;
    }

    if (TCoDataCtor::Match(value.Get()) || TCoPgConst::Match(value.Get()) || TCoNothing::Match(value.Get())
        || TCoParameter::Match(value.Get())) {
        return value;
    }

    if (!value->IsCallable("ToString") || !value->Head().IsCallable("Utf8")) {
        return nullptr;
    }

    auto folded = ctx.NewCallable(value->Pos(), "String", {TCoDataCtor(value->HeadPtr()).Literal().Ptr()});
    folded->SetTypeAnn(type);
    return folded;
}

// Returns the ranges as a KqlKeyRange, which the read source takes as is, when the extractor found them to be a single
// range known at compile time and every bound value is a literal, a null or a parameter. Null otherwise.
TExprNode::TPtr BuildLiteralRange(const IPredicateRangeExtractor::TBuildResult& result, const TVector<TString>& keyColumns,
                                  const TStructExprType& schemeType, TPositionHandle pos, TExprContext& ctx) {
    if (!result.LiteralRange) {
        return nullptr;
    }

    using TBound = IPredicateRangeExtractor::TBuildResult::TLiteralRange::TLiteralRangeBound;
    auto buildBound = [&](const TBound& bound) -> TMaybeNode<TKqlKeyTuple> {
        Y_ENSURE(bound.Columns.size() <= keyColumns.size());
        TExprNode::TListType values;
        for (size_t i = 0; i < bound.Columns.size(); ++i) {
            const auto* keyType = schemeType.FindItemType(keyColumns[i]);
            auto value = keyType ? GetLiteralBoundValue(bound.Columns[i], *keyType, ctx) : nullptr;
            if (!value) {
                return {};
            }
            values.push_back(std::move(value));
        }

        if (bound.Inclusive) {
            return Build<TKqlKeyInc>(ctx, pos).Add(values).Done().Cast<TKqlKeyTuple>();
        }
        return Build<TKqlKeyExc>(ctx, pos).Add(values).Done().Cast<TKqlKeyTuple>();
    };

    const auto from = buildBound(result.LiteralRange->Left);
    const auto to = buildBound(result.LiteralRange->Right);
    if (!from || !to) {
        return nullptr;
    }

    // clang-format off
    return Build<TKqlKeyRange>(ctx, pos)
        .From(from.Cast())
        .To(to.Cast())
    .Done().Ptr();
    // clang-format on
}

// A computed key cannot be passed directly to the read source. For a single point, evaluate
// the key in the input stage of a stream lookup instead of materializing ranges in a separate transaction.
TIntrusivePtr<TOpTableLookup> TryBuildComputedPointLookup(const TOpRead& read, const TKikimrTableDescription& table,
                                                         const IPredicateRangeExtractor::TBuildResult& result,
                                                         TInfoUnitRegistry& registry, TRBOContext& rboCtx) {
    const auto& keys = table.Metadata->KeyColumnNames;
    if (!result.LiteralRange || keys.empty() || result.PointPrefixLen != keys.size()
        || read.Limit || read.RequireSortedRead || read.SortDir != ESortDir::None || !read.ForceIndex.empty()) {
        return {};
    }

    const auto& range = *result.LiteralRange;
    if (!range.Left.Inclusive || !range.Right.Inclusive || range.Left.Columns.size() != keys.size()
        || range.Left.Columns != range.Right.Columns) {
        return {};
    }

    // The lookup consumes the expressions as is, without the range builder's conversions.
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& value = range.Left.Columns[i];
        const auto type = value->GetTypeAnn();
        const auto* keyType = table.SchemeNode->FindItemType(keys[i]);
        if (!type || type->GetKind() != ETypeAnnotationKind::Data || !keyType
            || !IsSameAnnotation(*type, *RemoveOptionalType(keyType)) || !IsRepeatable(value, rboCtx.UdfDeterminism)) {
            return {};
        }
    }

    auto& ctx = rboCtx.ExprCtx;
    TVector<TExprBase> fields;
    TUnorderedIUs columns;
    TOpTableLookup::TLookupKeys lookupKeys;
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto id = registry.Add(TInfoUnit("", keys[i]));
        columns.Add(id);
        lookupKeys.Append(id, keys[i]);
        fields.push_back(Build<TCoNameValueTuple>(ctx, read.Pos)
            .Name().Build(keys[i])
            .Value(range.Left.Columns[i])
            .Done());
    }

    auto rows = Build<TCoAsList>(ctx, read.Pos)
        .Add<TCoAsStruct>()
            .Add(fields)
            .Build()
        .Done();
    auto input = MakeIntrusive<TOpEmptySource>(read.Pos, rows.Ptr(), std::move(columns));
    return MakeIntrusive<TOpTableLookup>(std::move(input), read.Pos, read.GetTable(), read.GetColumns(), std::move(lookupKeys));
}

// The extractor needs the complete table schema, including keys absent from the Read.
// Selected columns use their ID atoms. Other schema entries are extractor-only labels,
// not plan bindings; a nonnumeric prefix keeps them disjoint from every ID.
THashMap<TString, TString> BuildExtractorNames(const TOpRead& read, const TStructExprType& schema,
                                             const TInfoUnitRegistry& registry, TExprContext& ctx) {
    THashMap<TString, TString> result;
    for (const auto* item : schema.GetItems()) {
        result[TString(item->GetName())] = TStringBuilder() << "column:" << item->GetName();
    }
    for (const auto id : read.GetColumns()) {
        result[registry.Get(id).GetColumnName()] = ctx.GetIndexAsString(id);
    }
    return result;
}

TVector<TString> ResolveExposedKeyColumns(const THashMap<TString, TString>& names, const TVector<TString>& physicalKeyColumns) {
    TVector<TString> keyColumns;
    keyColumns.reserve(physicalKeyColumns.size());
    for (const auto& key : physicalKeyColumns) {
        keyColumns.push_back(names.at(key));
    }
    return keyColumns;
}

const TStructExprType* PrepareSchemeType(const THashMap<TString, TString>& names, const TStructExprType* schemeType,
                                       const TOpRead& read, const TInfoUnitRegistry& registry, TExprContext& ctx) {
    TVector<const TItemExprType*> newItemTypes;
    for (const auto itemType : schemeType->GetItems()) {
        newItemTypes.push_back(ctx.MakeType<TItemExprType>(names.at(TString(itemType->GetName())), itemType->GetItemType()));
    }

    // Several Read IDs may fetch the same storage field. Key matching chooses
    // one, but every ID referenced by the predicate must still have a type.
    for (const auto id : read.GetColumns()) {
        const auto physical = registry.Get(id).GetColumnName();
        const auto name = ctx.GetIndexAsString(id);
        if (name != names.at(physical)) {
            newItemTypes.push_back(ctx.MakeType<TItemExprType>(name, schemeType->FindItemType(physical)));
        }
    }

    return ctx.MakeType<TStructExprType>(newItemTypes);
}

std::optional<TOpRead::TPointPrefix> ExtractPointPrefix(size_t pointPrefixLen, const TExprNode::TPtr& lambda,
                                                        const TStructExprType* schemeType, const THashSet<TString>& possibleKeys,
                                                        const TVector<TString>& exposedKeyColumns, const TKikimrTableMetadata& tableMeta,
                                                        const TPredicateExtractorSettings& baseSettings, TRBOContext& rboCtx) {
    const auto& physicalKeyColumns = tableMeta.KeyColumnNames;
    Y_ENSURE(exposedKeyColumns.size() == physicalKeyColumns.size());

    // A lookup join needs key columns after the prefix to look up by.
    if (pointPrefixLen == 0 || pointPrefixLen >= exposedKeyColumns.size()) {
        return std::nullopt;
    }

    auto& ctx = rboCtx.ExprCtx;
    auto settings = baseSettings;
    settings.MergeAdjacentPointRanges = false;
    settings.HaveNextValueCallable = false;
    settings.MaxRanges = Nothing();

    const TVector<TString> exposedPointColumns(exposedKeyColumns.begin(), exposedKeyColumns.begin() + pointPrefixLen);
    TVector<TString> physicalPointColumns(physicalKeyColumns.begin(), physicalKeyColumns.begin() + pointPrefixLen);

    THashSet<TString> keys = possibleKeys;
    auto extractor = MakePredicateRangeExtractor(settings);

    if (!extractor->Prepare(lambda, *schemeType, keys, ctx, rboCtx.TypeCtx)) {
        return std::nullopt;
    }

    const auto result = extractor->BuildComputeNode(exposedPointColumns, ctx, rboCtx.TypeCtx);
    if (!result.ComputeNode || result.PointPrefixLen != pointPrefixLen) {
        return std::nullopt;
    }

    TVector<const TItemExprType*> items;
    items.reserve(pointPrefixLen);
    for (size_t i = 0; i < pointPrefixLen; ++i) {
        const auto* columnType = schemeType->FindItemType(exposedPointColumns[i]);
        if (!columnType) {
            return std::nullopt;
        }
        items.push_back(ctx.MakeType<TItemExprType>(physicalPointColumns[i], columnType));
    }

    TOpRead::TPointPrefix prefix;
    prefix.Table = tableMeta.Name;
    prefix.Points = BuildPointsList(result, physicalPointColumns, ctx);
    prefix.PointsItemType = ctx.MakeType<TStructExprType>(items);
    prefix.Columns = std::move(physicalPointColumns);
    prefix.ExpectedMaxPoints = result.ExpectedMaxRanges ? TMaybe<size_t>(*result.ExpectedMaxRanges) : TMaybe<size_t>();

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Extracted points of " << prefix.Table << ": "
                                 << KqpExprToPrettyString(*prefix.Points, ctx);
    return prefix;
}

// Builds the points of a point prefix with an extractor of its own
std::optional<TOpRead::TPointPrefix::TPoints> BuildPrefixPoints(size_t pointPrefixLen, const TExprNode::TPtr& lambda,
                                                                const TStructExprType* schemeType, const THashSet<TString>& possibleKeys,
                                                                const TVector<TString>& exposedPointColumns,
                                                                const TVector<TString>& physicalPointColumns, const TString& table,
                                                                const TPredicateExtractorSettings& baseSettings, TExprContext& ctx,
                                                                TTypeAnnotationContext& typeCtx) {
    auto settings = baseSettings;
    settings.MergeAdjacentPointRanges = false;
    settings.HaveNextValueCallable = false;
    settings.MaxRanges = Nothing();

    THashSet<TString> keys = possibleKeys;
    auto extractor = MakePredicateRangeExtractor(settings);
    if (!extractor->Prepare(lambda, *schemeType, keys, ctx, typeCtx)) {
        return std::nullopt;
    }

    const auto result = extractor->BuildComputeNode(exposedPointColumns, ctx, typeCtx);
    if (!result.ComputeNode || result.PointPrefixLen != pointPrefixLen) {
        return std::nullopt;
    }

    TVector<const TItemExprType*> items;
    items.reserve(pointPrefixLen);
    for (size_t i = 0; i < pointPrefixLen; ++i) {
        const auto* columnType = schemeType->FindItemType(exposedPointColumns[i]);
        if (!columnType) {
            return std::nullopt;
        }
        items.push_back(ctx.MakeType<TItemExprType>(physicalPointColumns[i], columnType));
    }

    TOpRead::TPointPrefix::TPoints points{
        .List = BuildPointsList(result, physicalPointColumns, ctx),
        .ItemType = ctx.MakeType<TStructExprType>(items),
        .ExpectedMaxPoints = result.ExpectedMaxRanges ? TMaybe<size_t>(*result.ExpectedMaxRanges) : TMaybe<size_t>(),
    };

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Extracted points of " << table << ": " << KqpExprToPrettyString(*points.List, ctx);
    return points;
}

// A predicted point prefix: its length and number of points come from the normalized predicate.
// Its points are built when a lookup join takes it.
std::optional<TOpRead::TPointPrefix> MakePointPrefix(size_t pointPrefixLen, TMaybe<size_t> expectedMaxPoints, const TExprNode::TPtr& lambda,
                                                     const TStructExprType* schemeType, const THashSet<TString>& possibleKeys,
                                                     const TVector<TString>& exposedKeyColumns, const TKikimrTableMetadata& tableMeta,
                                                     const TPredicateExtractorSettings& settings) {
    const auto& physicalKeyColumns = tableMeta.KeyColumnNames;
    Y_ENSURE(exposedKeyColumns.size() == physicalKeyColumns.size());

    // A lookup join needs key columns after the prefix to look up by.
    if (pointPrefixLen == 0 || pointPrefixLen >= exposedKeyColumns.size()) {
        return std::nullopt;
    }

    TOpRead::TPointPrefix prefix;
    prefix.Table = tableMeta.Name;
    prefix.Columns.assign(physicalKeyColumns.begin(), physicalKeyColumns.begin() + pointPrefixLen);
    prefix.ExpectedMaxPoints = expectedMaxPoints;
    prefix.Predicate = lambda;

    TVector<TString> exposedPointColumns(exposedKeyColumns.begin(), exposedKeyColumns.begin() + pointPrefixLen);
    prefix.Lazy = std::make_shared<TOpRead::TPointPrefix::TLazyPoints>();

    // Captured by value: the builder runs in a later rule, after this rule's locals are gone
    prefix.Lazy->Builder = [=, columns = prefix.Columns, table = prefix.Table](TExprContext& ctx, TTypeAnnotationContext& typeCtx) {
        return BuildPrefixPoints(pointPrefixLen, lambda, schemeType, possibleKeys, exposedPointColumns, columns, table, settings, ctx, typeCtx);
    };

    return prefix;
}

// Whether the ranges cover the whole filter predicate, so the extractor pruned it to `true`.
bool IsPrunedToTrue(const TExprNode::TPtr& prunedLambda) {
    const auto literal = TCoLambda(prunedLambda).Body().Maybe<TCoBool>();
    return literal.IsValid() && literal.Cast().Literal().Value() == "true";
}

bool HasNoResidualPredicate(const TExprNode::TPtr& prunedLambda) {
    if (!prunedLambda) {
        return false;
    }

    if (IsPrunedToTrue(prunedLambda)) {
        return true;
    }

    const auto body = TCoLambda(prunedLambda).Body();
    if (const auto cond = body.Maybe<TCoConditionalValueBase>()) {
        const auto boolLit = cond.Cast().Predicate().Maybe<TCoBool>();
        return boolLit.IsValid() && boolLit.Cast().Literal().Value() == "true" && cond.Cast().Value().Maybe<TCoArgument>().IsValid();
    }
    return body.Maybe<TCoArgument>().IsValid();
}

bool MoveToSingleParent(std::reference_wrapper<const IOperator>& current) {
    const auto& parents = current.get().Parents;
    if (parents.size() != 1 || !parents.front().first) {
        return false;
    }
    current = *parents.front().first;
    return true;
}

// The physical columns of a top sort, in ORDER BY order after resolving projection aliases.
struct TReadTopSort {
    const TOpSort& Sort;
    TVector<TString> Columns;
};

std::optional<TReadTopSort> FindConsumingTopSort(IOperator& input, const TInfoUnitRegistry& registry) {
    TSubstitutions copies;
    auto current = std::cref(input);
    while (MoveToSingleParent(current)) {
        const auto& parent = current.get();
        if (parent.Kind == EOperator::Map) {
            const auto& elements = CastOperator<TOpMap>(parent).GetMapElements();
            for (const auto& [output, element] : elements.Items()) {
                if (element.IsColumnAccess()) {
                    copies.Add(output, Substitute(element.GetColumnAccess(), copies));
                }
            }
            continue;
        }

        if (parent.Kind != EOperator::Sort) {
            return std::nullopt;
        }

        const auto& sort = CastOperator<TOpSort>(parent);
        if (!sort.IsTopSort()) {
            return std::nullopt;
        }

        TVector<TString> columns;
        columns.reserve(sort.GetSortElements().Items().size());
        for (const auto& [id, order] : sort.GetSortElements().Items()) {
            const auto key = Substitute(id, copies);
            // A computed expression in a map cannot be evaluated by reading its alias from the index.
            if (!input.GetOutputIUs().Contains(key)) {
                return std::nullopt;
            }
            columns.push_back(registry.Get(key).GetColumnName());
        }
        return TReadTopSort{sort, std::move(columns)};
    }

    return std::nullopt;
}

bool HasIdentityProjection(const TOpRead& read, const TOpSort& sort, const TInfoUnitRegistry& registry) {
    // The sort still needs columns used only by ORDER BY. A computed field has its own ID here,
    // even when all of its inputs are live at the filter.
    if (GetLiveIn(&sort, 0) != read.GetColumns()) {
        return false;
    }

    // Copy elimination keeps the original IDs for aliases. The result labels survive on the root,
    // possibly separated from the sort by a LIMIT with OFFSET.
    std::reference_wrapper<const IOperator> current = sort;
    while (MoveToSingleParent(current)) {
        const auto& parent = current.get();
        if (parent.Kind == EOperator::Limit) {
            continue;
        }
        if (parent.Kind != EOperator::Root) {
            break;
        }
        const auto& root = CastOperator<TOpRoot>(parent);
        return std::ranges::all_of(root.GetColumns().Items(), [&](const auto& column) {
            const auto& [id, label] = column;
            return registry.Get(id).GetColumnName() == label;
        });
    }
    return true;
}

bool IsSyncSecondaryIndex(const TIndexDescription& index) {
    return index.Type == TIndexDescription::EType::GlobalSync || index.Type == TIndexDescription::EType::GlobalSyncUnique;
}

bool IsSelectableIndex(const TIndexDescription& index) {
    return index.Type != TIndexDescription::EType::GlobalAsync
        && index.Type != TIndexDescription::EType::GlobalJson
        && index.Type != TIndexDescription::EType::GlobalJsonCompact
        && index.Type != TIndexDescription::EType::LocalMinMax
        && index.Type != TIndexDescription::EType::LocalBloomFilter
        && index.Type != TIndexDescription::EType::LocalBloomNgramFilter
        && index.State == TIndexDescription::EIndexState::Ready;
}

bool IsCovering(const TOpRead& read, const TKikimrTableMetadata& indexMeta, const TInfoUnitRegistry& registry) {
    for (const auto id : read.GetColumns()) {
        if (!indexMeta.Columns.contains(registry.Get(id).GetColumnName())) {
            return false;
        }
    }
    return true;
}

bool HoldsColumns(const TKikimrTableMetadata& meta, const TVector<TString>& columns) {
    return std::all_of(columns.begin(), columns.end(), [&](const TString& column) { return meta.Columns.contains(column); });
}

// As in KqpRewriteTopSortOverIndexRead, rank the index rows only when the index supplies every sort key.
bool CanPushIndexTopSort(const TReadTopSort& top, const TKikimrTableMetadata& index, TUdfDeterminism& udfs) {
    return CanEvaluateRowReadLimit(*top.Sort.LimitCond, udfs) && HoldsColumns(index, top.Columns);
}

TIntrusivePtr<IOperator> ApplyIndexTopSort(TIntrusivePtr<IOperator> keys, const TReadTopSort& top,
                                          const THashMap<TString, TInfoUnitId>& indexIds) {
    if (top.Columns.empty()) {
        // All sort columns are fixed by a single range.
        return MakeIntrusive<TOpLimit>(std::move(keys), top.Sort.Pos, *top.Sort.LimitCond, EOpPhase::Undefined);
    }

    // Stage propagation merges the per-task winners before lookup. Keep the outer sort since lookup can reorder rows.
    TSortIUs order;
    const auto& items = top.Sort.GetSortElements().Items();
    for (size_t i = 0; i < top.Columns.size(); ++i) {
        order.Append(indexIds.at(top.Columns[i]), items[i].second);
    }
    return MakeIntrusive<TOpSort>(std::move(keys), top.Sort.Pos, std::move(order), top.Sort.LimitCond);
}

// As in the old optimizer, a read of the index named by VIEW without ranges warns that it reads the whole index.
void AddWholeIndexReadWarning(const TString& index, TPositionHandle pos, TExprContext& ctx) {
    ctx.AddWarning(YqlIssue(ctx.GetPosition(pos), TIssuesIds::KIKIMR_WRONG_INDEX_USAGE,
                            "Given predicate is not suitable for used index: " + index));
}

bool IsUselessIndex(const TVector<TString>& indexKeyColumns, const TVector<TString>& mainKeyColumns) {
    const size_t common = std::min(indexKeyColumns.size(), mainKeyColumns.size());
    for (size_t i = 0; i < common; ++i) {
        if (indexKeyColumns[i] != mainKeyColumns[i]) {
            return false;
        }
    }
    return true;
}

const TKikimrTableDescription* FindTable(const NOpt::TKqpOptimizeContext& kqpCtx, const TString& path) {
    const auto& tables = kqpCtx.Tables->GetTables();
    const auto it = tables.find(std::make_pair(kqpCtx.Cluster, path));
    return it != tables.end() ? &it->second : nullptr;
}

NYql::EStorageType GetStorageType(const TKikimrTableMetadata& meta) {
    switch (meta.Kind) {
        case EKikimrTableKind::Datashard:
            return NYql::EStorageType::RowStorage;
        case EKikimrTableKind::Olap:
            return NYql::EStorageType::ColumnStorage;
        default:
            return NYql::EStorageType::NA;
    }
}

TVector<TString> FilterPhysicalColumns(const TOpFilter& filter, const TOpRead& read, TPlanProps& props) {
    TVector<TString> result;
    THashSet<TString> seen;
    for (const auto& iu : filter.GetFilterIUs(props)) {
        Y_ENSURE(read.GetColumns().Contains(iu));
        const auto physical = props.InfoUnitRegistry.Get(iu).GetColumnName();
        if (seen.insert(physical).second) {
            result.push_back(physical);
        }
    }
    return result;
}

TVector<TString> BuildIndexReadColumns(const TVector<TString>& pkColumns, const TVector<TString>& extraColumns) {
    TVector<TString> result;
    THashSet<TString> seen;
    for (const auto& c : pkColumns) {
        if (seen.insert(c).second) {
            result.push_back(c);
        }
    }
    for (const auto& c : extraColumns) {
        if (seen.insert(c).second) {
            result.push_back(c);
        }
    }
    return result;
}

TExprNode::TPtr BuildTableCallable(const TKikimrTableMetadata& meta, TPositionHandle pos, TExprContext& ctx) {
    // clang-format off
    return Build<TKqpTable>(ctx, pos)
        .Path().Build(meta.Name)
        .PathId().Build(meta.PathId.ToString())
        .SysView().Build(meta.SysView)
        .Version().Build(meta.SchemaVersion)
    .Done().Ptr();
    // clang-format on
}

// The metadata of a table, or nothing if it is not loaded: an index table is loaded only when the query uses it.
TKikimrTableMetadataPtr FindTableMetadata(const NOpt::TKqpOptimizeContext& kqpCtx, const TString& path) {
    const auto& tables = kqpCtx.Tables->GetTables();
    const auto it = tables.find(std::make_pair(kqpCtx.Cluster, path));
    return it != tables.end() ? it->second.Metadata : nullptr;
}

// Match the primary keys read from a secondary index of this table, excluding joins and arbitrary lookup inputs.
bool IsIndexRowLookup(const TOpTableLookup& lookup, const NOpt::TKqpOptimizeContext& kqpCtx, const TInfoUnitRegistry& registry) {
    if (lookup.Strategy != ELookupStrategy::LookupRows) {
        return false;
    }
    auto keys = lookup.GetInput();
    if (keys->Kind == EOperator::Filter) {
        keys = CastOperator<TOpFilter>(keys)->GetInput();
    }
    if (keys->Kind != EOperator::Source) {
        return false;
    }

    const auto main = FindTableMetadata(kqpCtx, TKqpTable(lookup.Table).Path().StringValue());
    const auto& columns = lookup.LookupKeys.Items();
    if (!main || columns.size() != main->KeyColumnNames.size()) {
        return false;
    }
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto& [id, name] = columns[i];
        if (name != main->KeyColumnNames[i] || registry.Get(id).GetColumnName() != name) {
            return false;
        }
    }

    // As in the legacy rule, VIEW can name an asynchronous index for a stale read.
    const auto indexTable = CastOperator<TOpRead>(keys)->GetTable();
    const auto* index = FindIndexByImplTable(*main, TKqpTable(indexTable).Path().StringValue());
    return index && index->State == TIndexDescription::EIndexState::Ready
        && (IsSyncSecondaryIndex(*index) || index->Type == TIndexDescription::EType::GlobalAsync);
}

// Prefer an index that can return all columns. Otherwise the top sort can bound a lookup into the main table.
TKikimrTableMetadataPtr FindIndexInSortOrder(const TKikimrTableMetadata& mainMeta, const TVector<TString>& sortColumns, const TOpRead& read,
                                             const NOpt::TKqpOptimizeContext& kqpCtx, const TInfoUnitRegistry& registry) {
    TKikimrTableMetadataPtr nonCovering;
    for (const auto& index : mainMeta.Indexes) {
        if ((!read.ForceIndex.empty() && index.Name != read.ForceIndex) || !IsSelectableIndex(index)) {
            continue;
        }
        auto indexMeta = mainMeta.GetIndexMetadata(index.Name).first;
        if (!indexMeta || !FindTableMetadata(kqpCtx, indexMeta->Name) || !SortMatchesKeyOrder(sortColumns, indexMeta->KeyColumnNames, 0)) {
            continue;
        }
        if (IsCovering(read, *indexMeta, registry)) {
            return indexMeta;
        }
        // Each entry in a synchronous secondary index identifies one row of the same snapshot.
        if (!nonCovering && IsSyncSecondaryIndex(index)) {
            nonCovering = indexMeta;
        }
    }
    return nonCovering;
}

TIntrusivePtr<IOperator> BuildIndexLookup(const TOpRead& read, const TKikimrTableMetadata& mainMeta, const TExprNode::TPtr& indexTable,
                                         TInfoUnitRegistry& registry, const std::optional<TReadTopSort>& top) {
    TUnorderedIUs indexColumns;
    THashMap<TString, TInfoUnitId> ids;
    auto indexColumn = [&](const TString& name) {
        auto [it, inserted] = ids.try_emplace(name);
        if (inserted) {
            it->second = registry.Add(TInfoUnit(read.Alias, name));
            indexColumns.Add(it->second);
        }
        return it->second;
    };

    TOpTableLookup::TLookupKeys lookupKeys;
    for (const auto& column : mainMeta.KeyColumnNames) {
        lookupKeys.Append(indexColumn(column), column);
    }

    if (top) {
        for (const auto& column : top->Columns) {
            indexColumn(column);
        }
    }

    TIntrusivePtr<IOperator> keys = MakeIntrusive<TOpRead>(read.Alias, std::move(indexColumns), NYql::EStorageType::RowStorage, indexTable,
                                                           nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, read.Props, read.Pos);
    if (top) {
        keys = ApplyIndexTopSort(std::move(keys), *top, ids);
    }
    return MakeIntrusive<TOpTableLookup>(std::move(keys), read.Pos, read.GetTable(), read.GetColumns(), std::move(lookupKeys));
}

} // anonymous namespace

bool TPushRangesRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Filter &&
        input->GetChildren().front()->Kind == EOperator::Source;
}

TIntrusivePtr<IOperator> TPushRangesRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& rboCtx, TPlanProps& props) {
    auto& kqpCtx = rboCtx.KqpCtx;
    auto& ctx = rboCtx.ExprCtx;
    auto& typeCtx = rboCtx.TypeCtx;

    auto predicateExtractSetting = kqpCtx.Config->GetOptPredicateExtract();
    if (predicateExtractSetting == EOptionalFlag::Disabled) {
        return input;
    }

    if (!IsSuitableToExtractAndPushRanges(*input, ApplicableTableType)) {
        return input;
    }

    const auto filter = CastOperator<TOpFilter>(input);
    const auto read = CastOperator<TOpRead>(filter->GetInput());
    const auto tablePath = TExprBase(read->GetTable()).Cast<TKqpTable>().Path().StringValue();

    // Check for table.
    const auto tableDesc = kqpCtx.Tables->EnsureTableExists(kqpCtx.Cluster, tablePath, read->Pos, ctx);
    if (!tableDesc || !tableDesc->Metadata) {
        return input;
    }

    const auto tableKind = tableDesc->Metadata->Kind;
    if (tableKind != EKikimrTableKind::Olap && tableKind != EKikimrTableKind::Datashard) {
        return input;
    }

    const auto extractorLambda = GetLambdaForRangeExtractor(filter->GetFilterExpression().Node, read->Type, rboCtx);
    if (!extractorLambda) {
        return input;
    }

    auto lambda = TCoLambda(extractorLambda);
    auto originalLambda = ctx.DeepCopyLambda(*lambda.Ptr());
    // Predicate extract lib requires constraints.
    auto arg = lambda.Args().Arg(0).Ptr();
    arg->AddConstraint(ctx.MakeConstraint<TEmptyConstraintNode>());

    THashSet<TString> possibleKeys;
    auto settings = PrepareExtractorSettings(kqpCtx);
    auto extractor = MakePredicateRangeExtractor(settings);
    const auto extractorNames = BuildExtractorNames(*read, *tableDesc->SchemeNode, props.InfoUnitRegistry, ctx);
    const auto schemeType = PrepareSchemeType(extractorNames, tableDesc->SchemeNode, *read, props.InfoUnitRegistry, ctx);
    const bool prepareSuccess = extractor->Prepare(lambda.Ptr(), *schemeType, possibleKeys, ctx, typeCtx);
    YQL_ENSURE(prepareSuccess);

    const auto& mainMeta = *tableDesc->Metadata;
    // As in the old optimizer, a read with VIEW of an index reads that index, and no other table is considered.
    TKikimrTableMetadataPtr forcedIndexMeta;
    if (!read->ForceIndex.empty()) {
        forcedIndexMeta = mainMeta.GetIndexMetadata(read->ForceIndex).first;
        Y_ENSURE(forcedIndexMeta && FindTable(kqpCtx, forcedIndexMeta->Name), "No metadata of the index " << read->ForceIndex);
    }
    const auto mainKeyColumns = ResolveExposedKeyColumns(extractorNames, mainMeta.KeyColumnNames);
    auto top = read->GetTableStorageType() == NYql::EStorageType::RowStorage
        ? FindConsumingTopSort(*input, props.InfoUnitRegistry) : std::nullopt;
    // Only a uniform direction can benefit from reading the index in key order.
    const auto sortColumns = top && GetKeyReadDirection(top->Sort.GetSortElements())
        ? ResolveExposedKeyColumns(extractorNames, top->Columns) : TVector<TString>();

    // Cost-based selection matches the candidates on the normalized predicate and builds the ranges of the chosen one only.
    // Rule-based selection scores the ranges the extractor builds for every candidate.
    const bool costBasedSelection = IsCostBasedIndexSelectionEnabled(kqpCtx);
    std::shared_ptr<TTreeNode> normalizedPredicate;
    if (costBasedSelection) {
        TPredicateTreeBuilder builder(MakeRboUdfFoldingCheck(rboCtx.UdfDeterminism), nullptr);
        normalizedPredicate = TPredicateTreeBuilder::Normalize(builder.Build(lambda.Body()));
        YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Normalized predicate of a read of " << tablePath << ":\n"
                                        << (normalizedPredicate ? normalizedPredicate->ToString() : TString("<none>"));
    }

    // The extractor results of the candidates, by candidate, when rule-based; cost-based, the extractor runs for the chosen one only
    TVector<std::optional<IPredicateRangeExtractor::TBuildResult>> built;
    auto matchKey = [&](const TVector<TString>& keyColumns, std::optional<IPredicateRangeExtractor::TBuildResult>& result) {
        if (costBasedSelection) {
            auto match = MatchKey(normalizedPredicate, keyColumns, settings.MaxRanges);
            return match;
        }
        result = extractor->BuildComputeNode(keyColumns, ctx, typeCtx);
        TKeyRangeMatch match{
            .PointPrefixLen = result->PointPrefixLen,
            .UsedPrefixLen = result->UsedPrefixLen,
            .ExpectedMaxRanges = result->ExpectedMaxRanges,
            .HasResidual = !HasNoResidualPredicate(result->PrunedLambda),
        };
        return match;
    };

    // Point prefixes are computed for every table the read can be redirected to, so a lookup join can
    // choose the one which fits its keys best. Otherwise only the table chosen for the read gets one.
    // Point lookups are only applicable to row storage tables.
    const bool allPointPrefixes = kqpCtx.Config->GetEnableLookupJoinPointPrefixes();
    TVector<TOpRead::TPointPrefix> pointPrefixes;
    // The conjuncts each point prefix enforces, by prefix, when the read is chosen by cost
    TVector<std::shared_ptr<TTreeNode>> pointPrefixPredicates;

    // Rule-based, the points are extracted right away. Cost-based, the prefix is predicted on the normalized predicate
    // and the lookup join which takes it builds its points, so the extractor runs only for the chosen candidate.
    auto addPointPrefix = [&](const TKikimrTableMetadata& tableMeta, const TKeyRangeMatch& match, const TVector<TString>& exposedKeyColumns) {
        if (read->GetTableStorageType() != NYql::EStorageType::RowStorage) {
            return;
        }
        auto prefix = costBasedSelection
            ? MakePointPrefix(match.PointPrefixLen, match.PointRanges, lambda.Ptr(), schemeType, possibleKeys, exposedKeyColumns, tableMeta, settings)
            : ExtractPointPrefix(match.PointPrefixLen, lambda.Ptr(), schemeType, possibleKeys, exposedKeyColumns, tableMeta, settings, rboCtx);
        if (prefix) {
            pointPrefixPredicates.push_back(PointPrefixPredicate(match, match.PointPrefixLen));
            pointPrefixes.push_back(std::move(*prefix));
        }
    };

    // The old selector gives order priority over prefix length only when the pruned
    // filter returns its input unchanged. A projection still allows an order tie-break.
    const bool ruleBasedTopSort = !costBasedSelection && !sortColumns.empty();
    const bool preservesColumns = !ruleBasedTopSort || HasIdentityProjection(*read, top->Sort, props.InfoUnitRegistry);
    auto scoreKey = [&](const TKeyRangeMatch& match, const TVector<TString>& keys, bool covering) {
        return ScoreKeyOrder(match, sortColumns, keys, covering || ruleBasedTopSort, preservesColumns);
    };

    TVector<TReadCandidate> candidates;
    TVector<TString> filterPhysical;
    // The index named by VIEW is the only candidate, so neither the read nor a lookup join uses the main table instead.
    if (forcedIndexMeta) {
        filterPhysical = FilterPhysicalColumns(*filter, *read, props);
        auto indexKeyColumns = ResolveExposedKeyColumns(extractorNames, forcedIndexMeta->KeyColumnNames);

        std::optional<IPredicateRangeExtractor::TBuildResult> indexBuilt;
        auto indexMatch = matchKey(indexKeyColumns, indexBuilt);

        // A cost-based match does not run the extractor, but the check of its compute node below needs it
        if (!indexBuilt) {
            indexBuilt = extractor->BuildComputeNode(indexKeyColumns, ctx, typeCtx);
        }

        const bool covering = IsCovering(*read, *forcedIndexMeta, props.InfoUnitRegistry);

        // Without ranges the expansion of index reads reads the whole index, and the filter stays over the read. As in
        // the old optimizer, a filter of a non-covering index read which needs only the columns of the index runs on the
        // index instead, so only the rows it passes are looked up in the main table.
        if (!indexBuilt->ComputeNode && (covering || !HoldsColumns(*forcedIndexMeta, filterPhysical))) {
            return input;
        }

        if (allPointPrefixes) {
            addPointPrefix(*forcedIndexMeta, indexMatch, indexKeyColumns);
        }

        auto score = scoreKey(indexMatch, indexKeyColumns, covering);
        candidates.push_back(TReadCandidate{
            .IndexMeta = forcedIndexMeta,
            .IndexName = read->ForceIndex,
            .KeyColumns = std::move(indexKeyColumns),
            .Match = std::move(indexMatch),
            .Covering = covering,
            .Score = std::move(score),
        });

        SetTableSize(candidates.back(), mainMeta);
        built.push_back(std::move(indexBuilt));
    } else {
        std::optional<IPredicateRangeExtractor::TBuildResult> mainBuilt;
        auto mainMatch = matchKey(mainKeyColumns, mainBuilt);
        if (allPointPrefixes) {
            addPointPrefix(mainMeta, mainMatch, mainKeyColumns);
        }

        auto mainScore = scoreKey(mainMatch, mainKeyColumns, true);
        candidates.push_back(TReadCandidate{
            .KeyColumns = mainKeyColumns,
            .Match = std::move(mainMatch),
            .Covering = true,
            .Score = std::move(mainScore),
        });

        SetTableSize(candidates.front(), mainMeta);
        built.push_back(std::move(mainBuilt));
    }

    // As in the old optimizer, VIEW PRIMARY KEY keeps the read on the main table.
    if (!forcedIndexMeta && !kqpCtx.Config->IsAutoIndexSelectionDisabled() && !read->ForcePrimary
        && !candidates.front().Score.PointCoversKey) {
        filterPhysical = FilterPhysicalColumns(*filter, *read, props);
        for (const auto& index : mainMeta.Indexes) {
            if (!IsSelectableIndex(index)) {
                continue;
            }

            const auto indexMeta = mainMeta.GetIndexMetadata(index.Name).first;
            if (!indexMeta || IsUselessIndex(indexMeta->KeyColumnNames, mainMeta.KeyColumnNames)) {
                continue;
            }

            if (!FindTable(kqpCtx, indexMeta->Name)) {
                continue;
            }

            auto indexKeyColumns = ResolveExposedKeyColumns(extractorNames, indexMeta->KeyColumnNames);
            std::optional<IPredicateRangeExtractor::TBuildResult> indexBuilt;
            auto indexMatch = matchKey(indexKeyColumns, indexBuilt);

            // A lookup join fetches the rows it finds in a non-covering index from the main table and applies
            // the whole predicate to them, so the index needs neither to cover the read nor the predicate.
            if (allPointPrefixes) {
                addPointPrefix(*indexMeta, indexMatch, indexKeyColumns);
            }

            if (indexMatch.UsedPrefixLen == 0) {
                continue;
            }

            const bool covering = IsCovering(*read, *indexMeta, props.InfoUnitRegistry);
            if (!covering) {
                if (read->Limit) {
                    continue;
                }
                // A TopSort can choose the ordered index even when a remaining filter needs the fetched row.
                if (!costBasedSelection && !ruleBasedTopSort && !HoldsColumns(*indexMeta, filterPhysical)) {
                    continue;
                }
            }

            auto score = scoreKey(indexMatch, indexKeyColumns, covering);
            candidates.push_back(TReadCandidate{
                .IndexMeta = indexMeta,
                .IndexName = index.Name,
                .KeyColumns = std::move(indexKeyColumns),
                .Match = std::move(indexMatch),
                .Covering = covering,
                .Score = std::move(score),
            });
            SetTableSize(candidates.back(), mainMeta);
            built.push_back(std::move(indexBuilt));
        }
    }

    const bool costBased = costBasedSelection && candidates.size() > 1
        && EstimateCandidateCosts(candidates, *read, normalizedPredicate, mainMeta.RecordsCount, rboCtx, props);
    const auto order = OrderCandidates(candidates, costBased);

    // A lookup join fetches the rows under a point prefix, estimated as the access paths are
    if (costBasedSelection) {
        const auto selectivities = EstimatePredicateSelectivities(pointPrefixPredicates, *read, mainMeta.RecordsCount, rboCtx, props);
        for (size_t i = 0; i < pointPrefixes.size(); ++i) {
            pointPrefixes[i].Selectivity = selectivities[i];
        }
    }

    LogCandidates(candidates, order, costBased);

    size_t winnerIdx = 0;
    IPredicateRangeExtractor::TBuildResult chosen;

    // The ranges of the index named by VIEW are always built.
    if (forcedIndexMeta || !costBasedSelection) {
        winnerIdx = order.front();
        chosen = std::move(*built[winnerIdx]);
    } else {
        // An index whose ranges the extractor builds shorter than matched is rejected; the main table is always accepted
        for (const size_t idx : order) {
            const auto& candidate = candidates[idx];
            chosen = extractor->BuildComputeNode(candidate.KeyColumns, ctx, typeCtx);
            if (idx == 0 || (chosen.ComputeNode && chosen.UsedPrefixLen >= candidate.Match.UsedPrefixLen)) {
                winnerIdx = idx;
                break;
            }
            YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Index " << candidate.IndexName << " uses " << chosen.UsedPrefixLen
                                         << " key columns instead of " << candidate.Match.UsedPrefixLen << ", rejected";
        }
    }

    const auto& winner = candidates[winnerIdx];
    if (winner.IndexMeta && !winner.Covering) {
        const auto& lookupIndexMeta = winner.IndexMeta;
        const auto& lookupResult = chosen;
        YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Selected non-covering index " << lookupIndexMeta->Name
                                     << " for a read of " << tablePath;

        // Only the index named by VIEW is read without ranges, when its key gives none.
        std::optional<TOpRead::TRangeInfo> rangeInfo;
        if (lookupResult.ComputeNode) {
            rangeInfo = TOpRead::TRangeInfo{
                .ComputeNode = lookupResult.ComputeNode,
                .KeyColumns = lookupIndexMeta->KeyColumnNames,
                .UsedPrefixLen = lookupResult.UsedPrefixLen,
                .PointPrefixLen = lookupResult.PointPrefixLen,
                .ExpectedMaxRanges = lookupResult.ExpectedMaxRanges ? TMaybe<size_t>(*lookupResult.ExpectedMaxRanges) : TMaybe<size_t>(),
            };
            rangeInfo->LiteralRange = BuildLiteralRange(lookupResult, winner.KeyColumns, *schemeType, read->Pos, ctx);
        } else {
            AddWholeIndexReadWarning(read->ForceIndex, read->Pos, ctx);
        }

        // The part of the predicate the ranges do not cover, or the whole predicate without ranges.
        const auto residual = lookupResult.ComputeNode ? TExpression(lookupResult.PrunedLambda, &ctx, &props) : filter->GetFilterExpression();
        const bool residualIsTrue = lookupResult.ComputeNode && IsPrunedToTrue(lookupResult.PrunedLambda);
        // The ranges account for the selectivity of the predicate in the statistics of the read, the residual does not add it.
        const bool partiallyPushedDown = lookupResult.ComputeNode != nullptr;

        // Cost-based selection splits the residual: its conjuncts on the columns of the index filter the index rows
        // before the lookup, the others filter the rows the lookup fetches. Rule-based selection applies the whole
        // residual before the lookup when the index holds the filter columns, else after it.
        TVector<TExpression> indexConjuncts;
        TVector<TExpression> lookupConjuncts;
        TVector<TString> extraIndexColumns;
        if (!costBasedSelection) {
            if (HoldsColumns(*lookupIndexMeta, filterPhysical)) {
                extraIndexColumns = filterPhysical;
                if (!residualIsTrue) {
                    indexConjuncts.push_back(residual);
                }
            } else if (!residualIsTrue) {
                lookupConjuncts.push_back(residual);
            }
        } else if (!residualIsTrue) {
            THashSet<TString> seen;
            for (auto& conjunct : residual.SplitConjunct()) {
                TVector<TString> columns;
                bool onIndex = true;
                for (const auto id : conjunct.GetInputIUs(true, true)) {
                    auto column = props.InfoUnitRegistry.Get(id).GetColumnName();
                    if (!read->GetColumns().Contains(id) || !lookupIndexMeta->Columns.contains(column)) {
                        onIndex = false;
                        break;
                    }
                    columns.push_back(std::move(column));
                }
                if (onIndex && !columns.empty()) {
                    for (auto& column : columns) {
                        if (seen.insert(column).second) {
                            extraIndexColumns.push_back(std::move(column));
                        }
                    }
                    indexConjuncts.push_back(std::move(conjunct));
                } else {
                    lookupConjuncts.push_back(std::move(conjunct));
                }
            }
        }

        // With conjuncts after the lookup, the first N index rows may yield fewer than N result rows, so the
        // index read cannot be limited. Instead read the single range in the sort order, keep the order through the
        // lookup and let a limit above the filter stop the stream.
        ESortDir orderedStreamDir = ESortDir::None;
        const bool orderedStreamEnabled = kqpCtx.Config->OptOrderedIndexLookupStream.Get().GetOrElse(false)
            || kqpCtx.Config->OrderPreservingLookupJoinEnabled();
        // The sort column comes from the main table, so a lagging asynchronous index could emit it out of order.
        const auto* lookupIndex = FindIndexByImplTable(mainMeta, lookupIndexMeta->Name);
        if (!lookupConjuncts.empty() && top && orderedStreamEnabled && lookupIndex && IsSyncSecondaryIndex(*lookupIndex)
            && CanEvaluateRowReadLimit(*top->Sort.LimitCond, rboCtx.UdfDeterminism) && rangeInfo && rangeInfo->ExpectedMaxRanges
            && *rangeInfo->ExpectedMaxRanges == 1) {

            const auto ascending = GetKeyReadDirection(top->Sort.GetSortElements());
            const auto count = MatchSortToKey(sortColumns, winner.KeyColumns, rangeInfo->PointPrefixLen);
            if (ascending && count && (*ascending || !kqpCtx.IsScanQuery())) {
                orderedStreamDir = *ascending ? ESortDir::Asc : ESortDir::Desc;
                YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Ordered index lookup stream for the top sort over " << lookupIndexMeta->Name;
            }
        }

        const bool pushTopSort = top && lookupConjuncts.empty() && CanPushIndexTopSort(*top, *lookupIndexMeta, rboCtx.UdfDeterminism);
        if (pushTopSort) {
            // A single range can fix leading keys. In that case the varying suffix suffices for the merge.
            // For other orders, sort all qualifying index entries before fetching the payload.
            if (rangeInfo && rangeInfo->ExpectedMaxRanges && *rangeInfo->ExpectedMaxRanges == 1) {
                const size_t prefix = rangeInfo->PointPrefixLen;
                if (const auto count = MatchSortToKey(sortColumns, winner.KeyColumns, prefix)) {
                    const auto& keys = lookupIndexMeta->KeyColumnNames;
                    top->Columns.assign(keys.begin() + prefix, keys.begin() + prefix + *count);
                }
            }
            extraIndexColumns.insert(extraIndexColumns.end(), top->Columns.begin(), top->Columns.end());
        }

        auto lookupReadColumns = BuildIndexReadColumns(mainMeta.KeyColumnNames, extraIndexColumns);
        TUnorderedIUs indexColumns;
        THashMap<TString, TInfoUnitId> indexIds;
        for (const auto& col : lookupReadColumns) {
            const auto id = props.InfoUnitRegistry.Add(TInfoUnit(read->Alias, col));
            indexColumns.Add(id);
            indexIds.emplace(col, id);
        }

        auto indexRead = MakeIntrusive<TOpRead>(read->Alias, std::move(indexColumns), GetStorageType(*lookupIndexMeta),
                                                BuildTableCallable(*lookupIndexMeta, read->Pos, ctx), nullptr, nullptr,
                                                std::move(rangeInfo), std::nullopt, orderedStreamDir, read->Props, read->Pos);

        TIntrusivePtr<IOperator> indexFilter = std::move(indexRead);
        if (!indexConjuncts.empty()) {
            TSubstitutions substitutions;
            for (const auto id : filter->GetFilterIUs(props)) {
                if (const auto it = indexIds.find(props.InfoUnitRegistry.Get(id).GetColumnName()); it != indexIds.end()) {
                    substitutions.Add(id, it->second);
                }
            }
            const auto indexPredicate = MakeConjunction(indexConjuncts).ApplyRenames(substitutions);
            indexFilter = MakeIntrusive<TOpFilter>(std::move(indexFilter), filter->Pos, filter->Props, indexPredicate, partiallyPushedDown);
        }

        if (pushTopSort) {
            indexFilter = ApplyIndexTopSort(std::move(indexFilter), *top, indexIds);
        }

        TOpTableLookup::TLookupKeys lookupKeys;
        for (const auto& pk : mainMeta.KeyColumnNames) {
            lookupKeys.Append(indexIds.at(pk), pk);
        }

        if (orderedStreamDir != ESortDir::None) {
            // Only the join strategy of the stream lookup keeps the input order. The conjuncts filter the
            // fetched rows inside the lookup stage, and the inner join drops the rows they reject.
            auto joinLookup = MakeIntrusive<TOpTableLookup>(std::move(indexFilter), read->Pos, read->GetTable(), read->GetColumns(),
                                                            std::move(lookupKeys), "Inner", MakeConjunction(lookupConjuncts), std::nullopt);
            // The index supplies actual primary keys, including any NULL components.
            joinLookup->AllowNullKeys = true;
            joinLookup->KeepRowsOrder = true;
            if (const auto count = TExprBase(top->Sort.LimitCond->GetExpressionBody()).Maybe<TCoUint64>()) {
                const ui64 limit = FromString<ui64>(count.Cast().Literal().Value());
                // Clamp before doubling: 2 * limit wraps for limits from 2^63.
                joinLookup->MaxRowsProcessing = 2 * std::clamp<ui64>(limit, 50, 32768);
            }
            auto lookupJoin = MakeIntrusive<TOpIndexLookupJoin>(std::move(joinLookup), read->Pos, "Inner", TJoinIUs{});
            lookupJoin->SatisfiesTopSort = &top->Sort;
            return lookupJoin;
        }

        auto lookup = MakeIntrusive<TOpTableLookup>(std::move(indexFilter), read->Pos, read->GetTable(), read->GetColumns(),
                                                    std::move(lookupKeys));

        // Keep the read predicate and the point prefixes, so a lookup join can still probe the main table
        // or an index instead of this subtree.
        if (allPointPrefixes && read->GetTableStorageType() == NYql::EStorageType::RowStorage) {
            lookup->SourceRead = TOpTableLookup::TSourceRead{
                .Predicate = TExpression(originalLambda, &ctx, &props),
                .PointPrefixes = std::move(pointPrefixes),
                .ForceIndex = read->ForceIndex,
            };
        }

        if (lookupConjuncts.empty()) {
            return lookup;
        }

        return MakeIntrusive<TOpFilter>(std::move(lookup), filter->Pos, filter->Props, MakeConjunction(lookupConjuncts),
                                        partiallyPushedDown);
    }

    if (!chosen.ComputeNode) {
        // The read stays a full scan of the main table, but its predicate may still pin the leading key columns of an index,
        // e.g. a constant column every index starts with. A lookup join can probe that index by those constants followed by
        // its join keys, so the cost-based lookup join selection gets the point prefixes, kept on the read without ranges.

        const bool lookupJoinCanUsePrefixes = allPointPrefixes && IsCostBasedLookupJoinSelectionEnabled(kqpCtx)
            && kqpCtx.Config->IsAutoIndexSelectionForIndexLookupJoinEnabled()
            && kqpCtx.Config->GetEnableKqpDataQueryStreamIdxLookupJoin() && (kqpCtx.IsDataQuery() || kqpCtx.IsGenericQuery());

        if (winnerIdx == 0 && !forcedIndexMeta && lookupJoinCanUsePrefixes
            && read->GetTableStorageType() == NYql::EStorageType::RowStorage && !pointPrefixes.empty()) {
            read->RangeInfo = TOpRead::TRangeInfo {
                .KeyColumns = mainMeta.KeyColumnNames,
                .PointPrefixes = std::move(pointPrefixes),
                .MainTable = mainMeta.Name,
            };
            return MakeIntrusive<TOpFilter>(filter->GetInput(), filter->Pos, filter->Props,
                                            filter->GetFilterExpression(), filter->PartiallyPushedDown);
        }

        return input;
    }

    const auto& chosenKeyColumns = winner.KeyColumns;
    const auto& chosenIndexMeta = winner.IndexMeta;

    if (chosenIndexMeta) {
        YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Selected index " << chosenIndexMeta->Name << " for a read of " << tablePath;
    }
    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Extracted ranges: " << KqpExprToPrettyString(*chosen.ComputeNode, ctx);
    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Pruned lambda: " << KqpExprToPrettyString(*chosen.PrunedLambda, ctx);

    // The prefix of the chosen table only. It is extracted, not predicted: the ranges of the read count the points over the
    // whole key, while a lookup join limits the points of the prefix columns alone.
    if (!allPointPrefixes && read->GetTableStorageType() == NYql::EStorageType::RowStorage) {
        if (auto prefix = ExtractPointPrefix(chosen.PointPrefixLen, lambda.Ptr(), schemeType, possibleKeys, chosenKeyColumns,
                                             chosenIndexMeta ? *chosenIndexMeta : mainMeta, settings, rboCtx)) {
            if (costBasedSelection) {
                const auto selectivities = EstimatePredicateSelectivities({PointPrefixPredicate(winner.Match, chosen.PointPrefixLen)},
                                                                          *read, mainMeta.RecordsCount, rboCtx, props);
                prefix->Selectivity = selectivities.front();
            }
            pointPrefixes.push_back(std::move(*prefix));
        }
    }

    TOpRead::TRangeInfo rangeInfo{
        .ComputeNode = chosen.ComputeNode,
        .KeyColumns = chosenIndexMeta ? chosenIndexMeta->KeyColumnNames : mainMeta.KeyColumnNames,
        .UsedPrefixLen = chosen.UsedPrefixLen,
        .PointPrefixLen = chosen.PointPrefixLen,
        .ExpectedMaxRanges = chosen.ExpectedMaxRanges ? TMaybe<size_t>(*chosen.ExpectedMaxRanges) : TMaybe<size_t>(),
        .PointPrefixes = std::move(pointPrefixes),
        .MainTable = mainMeta.Name,
    };

    const auto storageType = chosenIndexMeta ? GetStorageType(*chosenIndexMeta) : read->GetTableStorageType();

    // Only the row storage read source takes a literal range, but explain shows it for any storage.
    rangeInfo.LiteralRange = BuildLiteralRange(chosen, chosenKeyColumns, *schemeType, read->Pos, ctx);
    TIntrusivePtr<IOperator> source;
    if (rangeInfo.LiteralRange) {
        YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Literal range: " << KqpExprToPrettyString(*rangeInfo.LiteralRange, ctx);
    } else if (kqpCtx.IsScanQuery() && storageType == NYql::EStorageType::RowStorage && !chosenIndexMeta) {
        source = TryBuildComputedPointLookup(*read, *tableDesc, chosen, props.InfoUnitRegistry, rboCtx);
    }

    if (!source) {
        const auto tableCallable = chosenIndexMeta ? BuildTableCallable(*chosenIndexMeta, read->Pos, ctx) : read->TableCallable;
        const auto sortDir = chosenIndexMeta ? ESortDir::None : read->SortDir;

        auto newRead = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), storageType, tableCallable, read->OlapFilterLambda,
                                              read->Limit, std::move(rangeInfo), TExpression(originalLambda, &ctx, &props), sortDir, read->Props, read->Pos);
        newRead->ForcePrimary = read->ForcePrimary;
        newRead->ForceIndex = read->ForceIndex;
        source = std::move(newRead);
    }

    // An always true filter would stand between the read and its consumers, e.g. an OLAP aggregate.
    if (IsPrunedToTrue(chosen.PrunedLambda)) {
        return source;
    }

    return MakeIntrusive<TOpFilter>(std::move(source), filter->Pos, filter->Props, TExpression(chosen.PrunedLambda, &ctx, &props), true);
}

bool TSelectIndexForTopSortRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Sort && CastOperator<TOpSort>(input)->IsTopSort();
}

// As in the old optimizer (KqpTopSortSelectIndex), a top-N sort over a row table read without ranges reads the table
// through an index whose key order matches the sort. Then the sorted read rules read the index in that order and stop
// at the limit, instead of reading the whole table. A read with ranges has its index chosen by the range pushdown,
// which takes the sort into account as well. A read of the index named by VIEW reads that index.
TIntrusivePtr<IOperator> TSelectIndexForTopSortRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& rboCtx, TPlanProps& props) {
    const auto sort = CastOperator<TOpSort>(input);
    if (sort->InputOrdered) {
        return input;
    }
    {
        // The range pushdown built an ordered lookup stream for this sort. The sort stays, so that its propagation
        // through the stages installs a merge connection over the tasks, and then becomes a limit in each task.
        auto current = sort->GetInput();
        while (current->Kind == EOperator::Map && current->Parents.size() == 1) {
            current = current->GetChild(0);
        }

        if (current->Kind == EOperator::IndexLookupJoin && CastOperator<TOpIndexLookupJoin>(current)->SatisfiesTopSort == sort.Get()) {
            YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Top sort over an ordered index lookup stream";
            sort->InputOrdered = true;
            return input;
        }
    }
    const auto direction = GetKeyReadDirection(sort->GetSortElements());
    if (!direction) {
        return input;
    }

    auto& kqpCtx = rboCtx.KqpCtx;
    // As in the old optimizer, a scan query does not read an index in the reverse order.
    if (!*direction && kqpCtx.IsScanQuery()) {
        return input;
    }

    // Follow the sort keys through the maps down to the read columns. The lowest map, if any, consumes the read.
    TVector<TInfoUnitId> keys;
    for (const auto& [column, order] : sort->GetSortElements().Items()) {
        keys.push_back(column);
    }

    TIntrusivePtr<IOperator> lowestMap;
    auto current = sort->GetInput();
    while (current->Kind == EOperator::Map) {
        if (current->Parents.size() != 1) {
            return input;
        }
        const auto& mapElements = CastOperator<TOpMap>(current)->GetMapElements();
        for (auto& key : keys) {
            if (const auto* element = mapElements.Find(key)) {
                if (!element->IsColumnAccess()) {
                    return input;
                }
                key = element->GetColumnAccess();
            }
        }
        lowestMap = current;
        current = CastOperator<IUnaryOperator>(current)->GetInput();
    }

    if (current->Kind != EOperator::Source || current->Parents.size() != 1) {
        return input;
    }

    const auto read = CastOperator<TOpRead>(current);
    if (read->GetTableStorageType() != NYql::EStorageType::RowStorage
        || (read->ForceIndex.empty() && (read->ForcePrimary || kqpCtx.Config->IsAutoIndexSelectionDisabled()))
        || read->HasRanges() || read->Limit || read->SortDir != ESortDir::None) {
        return input;
    }

    const auto tablePath = TExprBase(read->GetTable()).Cast<TKqpTable>().Path().StringValue();
    const auto mainMeta = FindTableMetadata(kqpCtx, tablePath);
    if (!mainMeta || mainMeta->Kind != EKikimrTableKind::Datashard) {
        return input;
    }

    TVector<TString> sortColumns;
    for (const auto key : keys) {
        if (!read->GetColumns().Contains(key)) {
            return input;
        }
        sortColumns.push_back(props.InfoUnitRegistry.Get(key).GetColumnName());
    }

    // The main table already returns the rows in the order of the sort.
    if (read->ForceIndex.empty() && SortMatchesKeyOrder(sortColumns, mainMeta->KeyColumnNames, 0)) {
        return input;
    }

    const auto index = FindIndexInSortOrder(*mainMeta, sortColumns, *read, kqpCtx, props.InfoUnitRegistry);
    if (!index) {
        return input;
    }
    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Selected index " << index->Name << " for the sort of a read of " << tablePath;

    const auto indexTable = BuildTableCallable(*index, read->Pos, rboCtx.ExprCtx);
    TIntrusivePtr<IOperator> source;
    auto outerLimit = sort->LimitCond;
    if (IsCovering(*read, *index, props.InfoUnitRegistry)) {
        source = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), NYql::EStorageType::RowStorage, indexTable,
                                        nullptr, nullptr, std::nullopt, std::nullopt, ESortDir::None, read->Props, read->Pos);
    } else {
        TReadTopSort top{*sort, std::move(sortColumns)};
        if (!CanPushIndexTopSort(top, *index, rboCtx.UdfDeterminism)) {
            return input;
        }
        // Columns after the full unique key cannot break any ties.
        top.Columns.resize(std::min(top.Columns.size(), index->KeyColumnNames.size()));
        source = BuildIndexLookup(*read, *mainMeta, indexTable, props.InfoUnitRegistry, std::move(top));
        // The lookup can reorder the winners. Keep the outer ordering. The inner top already applied the count.
        outerLimit.reset();
    }
    if (lowestMap) {
        lowestMap->SetChild(0, std::move(source));
        source = sort->GetInput();
    }
    return MakeIntrusive<TOpSort>(std::move(source), sort->Pos, sort->Props, sort->GetSortElements(), outerLimit, sort->GetSortPhase());
}

// A read redirected to the index has ranges, so a read without them is still on the main table.
bool TExpandViewIndexReadRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Source) {
        return false;
    }
    const auto read = CastOperator<TOpRead>(input);
    return !read->ForceIndex.empty() && !read->RangeInfo;
}

// As in the old optimizer (KqpRewriteIndexRead), the read of the index named by VIEW reads the index table when it
// covers the read, and otherwise reads the primary keys from the index and looks the rows up in the main table.
TIntrusivePtr<IOperator> TExpandViewIndexReadRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& rboCtx, TPlanProps& props) {
    const auto read = CastOperator<TOpRead>(input);
    auto& ctx = rboCtx.ExprCtx;
    const auto tablePath = TExprBase(read->GetTable()).Cast<TKqpTable>().Path().StringValue();
    const auto mainMeta = FindTableMetadata(rboCtx.KqpCtx, tablePath);
    Y_ENSURE(mainMeta, "No metadata of the table " << tablePath);

    const auto indexMeta = mainMeta->GetIndexMetadata(read->ForceIndex).first;
    Y_ENSURE(indexMeta && FindTableMetadata(rboCtx.KqpCtx, indexMeta->Name), "No metadata of the index " << read->ForceIndex);

    YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Reading the whole index " << indexMeta->Name << " for a read of " << tablePath;
    AddWholeIndexReadWarning(read->ForceIndex, read->Pos, ctx);

    const auto indexTable = BuildTableCallable(*indexMeta, read->Pos, ctx);
    if (IsCovering(*read, *indexMeta, props.InfoUnitRegistry)) {
        return MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), NYql::EStorageType::RowStorage, indexTable, nullptr,
                                      read->Limit, std::nullopt, std::nullopt, read->SortDir, read->Props, read->Pos,
                                      read->RequireSortedRead);
    }

    auto top = FindConsumingTopSort(*read, props.InfoUnitRegistry);
    if (top && !CanPushIndexTopSort(*top, *indexMeta, rboCtx.UdfDeterminism)) {
        top.reset();
    }
    return BuildIndexLookup(*read, *mainMeta, indexTable, props.InfoUnitRegistry, top);
}

bool TPushLimitThroughIndexLookupRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Limit && !CastOperator<TOpLimit>(input)->OrderedInput;
}

TIntrusivePtr<IOperator> TPushLimitThroughIndexLookupRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input,
                                                                            TRBOContext& ctx, TPlanProps& props) {
    const auto limit = CastOperator<TOpLimit>(input);

    // Projections preserve the row count. A filter above the lookup can still discard a fetched row.
    auto current = limit->GetInput();
    while (current->Kind == EOperator::Map && current->Parents.size() == 1) {
        current = CastOperator<TOpMap>(current)->GetInput();
    }
    if (current->Kind != EOperator::TableLookup || current->Parents.size() != 1) {
        return input;
    }

    const auto lookup = CastOperator<TOpTableLookup>(current);
    const auto offset = limit->GetOffsetCond();
    if (!IsIndexRowLookup(*lookup, ctx.KqpCtx, props.InfoUnitRegistry) || !CanEvaluateRowReadLimit(limit->GetLimitCond(), ctx.UdfDeterminism)
        || (offset && !CanEvaluateRowReadLimit(*offset, ctx.UdfDeterminism))) {
        return input;
    }

    // Like KqpRewriteTakeOverIndexRead, skip and take the keys after any index filter. Stage propagation
    // bounds the read by limit + offset when no filter intervenes.
    auto keyLimit = MakeIntrusive<TOpLimit>(lookup->GetInput(), limit->Pos, TPhysicalOpProps{}, limit->GetLimitCond(), offset,
                                           limit->GetLimitPhase());
    keyLimit->OrderedInput = false;
    lookup->SetChild(0, std::move(keyLimit));
    return limit->GetInput();
}
} // namespace NKikimr::NKqp
