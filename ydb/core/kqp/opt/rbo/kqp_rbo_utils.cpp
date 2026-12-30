#include "kqp_rbo_utils.h"
#include "kqp_operator.h"
#include "copy_logical_subtree.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

void FinalizeRoot(TOpRoot& root, TPlanProps&& props) {
    root.PlanProps = std::move(props);
    for (const auto& item : IterateSubtreeWithSubplans(&root, root.PlanProps)) {
        item.Current->BindExpressionPlanProps(&root.PlanProps);
    }
    root.RecomputeOutputIUsSubtree();
    root.ComputeParents();
}

bool ReferencesUnresolvedSubplan(const TExpression& expr, const TPlanProps& props) {
    return expr.GetRawInputIUs().HasAny(props.Subplans.Bindings());
}

bool IsCostBasedIndexSelectionEnabled(const NOpt::TKqpOptimizeContext& kqpCtx) {
    const auto& config = *kqpCtx.Config;
    return config.CostBasedOptimizationLevel.Get().GetOrElse(config.GetDefaultCostBasedOptimizationLevel()) >= 3;
}

bool IsCostBasedLookupJoinSelectionEnabled(const NOpt::TKqpOptimizeContext& kqpCtx) {
    const auto& config = *kqpCtx.Config;
    return config.CostBasedOptimizationLevel.Get().GetOrElse(config.GetDefaultCostBasedOptimizationLevel()) >= 4;
}

void AddConstantJoinKeys(TOpJoin& join, bool match, TRBOContext& ctx, TPlanProps& props) {
    const auto leftKey = props.InfoUnitRegistry.AddGenerated("left_join_key");
    const auto rightKey = props.InfoUnitRegistry.AddGenerated("right_join_key");
    TMapIUs leftColumns, rightColumns;
    leftColumns.Add(leftKey, MakeConstant("Uint64", "0", join.Pos, &ctx.ExprCtx));
    rightColumns.Add(rightKey, MakeConstant("Uint64", match ? "0" : "1", join.Pos, &ctx.ExprCtx));
    join.SetLeftInput(MakeIntrusive<TOpMap>(join.GetLeftInput(), join.Pos, std::move(leftColumns)));
    join.SetRightInput(MakeIntrusive<TOpMap>(join.GetRightInput(), join.Pos, std::move(rightColumns)));
    join.JoinKeys.Add(leftKey, rightKey);
}

bool JoinOutputsLeft(const TString& joinKind) {
    return joinKind != "RightOnly" && joinKind != "RightSemi";
}

bool JoinOutputsRight(const TString& joinKind) {
    return joinKind != "LeftOnly" && joinKind != "LeftSemi" && joinKind != "LeftMark";
}

TString GetValidJoinKind(const TString& joinKind) {
    const auto joinKindLowered = to_lower(joinKind);
    if (joinKindLowered == "left") {
        return "Left";
    } else if (joinKindLowered == "inner") {
        return "Inner";
    } else if (joinKindLowered == "cross") {
        return "Cross";
    }
    return joinKind;
}

namespace {

bool IsMultiColumnBlockValue(const TTypeAnnotationNode& type) {
    switch (type.GetKind()) {
        case ETypeAnnotationKind::Tuple:
        case ETypeAnnotationKind::Struct:
            return true;
        case ETypeAnnotationKind::Data:
            return NUdf::GetDataTypeInfo(type.Cast<TDataExprType>()->GetSlot()).Features & NUdf::TzDateType;
        default:
            return false;
    }
}

bool BadKeyTypeForHashJoin(const TTypeAnnotationNode* type, bool equalNulls) {
    const bool nullable = type && type->HasOptionalOrNull();
    while (type && (type->GetKind() == ETypeAnnotationKind::Tagged || type->GetKind() == ETypeAnnotationKind::Optional)) {
        if (type->GetKind() == ETypeAnnotationKind::Tagged) {
            type = type->Cast<TTaggedExprType>()->GetBaseType();
        } else {
            type = type->Cast<TOptionalExprType>()->GetItemType();
        }
    }

    Y_ENSURE(type, "Null type for join key");

    // Ordinary equality must reject NULLs inside a composite key. The block
    // join compares the flattened components and can match two such NULLs.
    if (!equalNulls && nullable && IsMultiColumnBlockValue(*type)) {
        return true;
    }

    switch (type->GetKind()) {
        case ETypeAnnotationKind::List:
        case ETypeAnnotationKind::Dict:
        case ETypeAnnotationKind::Variant:
        case ETypeAnnotationKind::Resource:
            return true;
        case ETypeAnnotationKind::Struct:
            for (const auto* item : type->Cast<TStructExprType>()->GetItems()) {
                if (BadKeyTypeForHashJoin(item->GetItemType(), equalNulls)) {
                    return true;
                }
            }
            return false;
        case ETypeAnnotationKind::Tuple:
            for (const auto* element : type->Cast<TTupleExprType>()->GetItems()) {
                if (BadKeyTypeForHashJoin(element, equalNulls)) {
                    return true;
                }
            }
            return false;
        default:
            return false;
    }
}

// The block join flattens compound values. It cannot restore a separate
// null bitmap for the enclosing value, including NULLs added by an outer join.
bool CanPackBlockJoinOutput(const TTypeAnnotationNode& type) {
    if (type.HasNestedOptional()) {
        return false;
    }
    return type.GetKind() != ETypeAnnotationKind::Optional ||
           !IsMultiColumnBlockValue(*type.Cast<TOptionalExprType>()->GetItemType());
}

bool CanPackBlockJoinOutputs(const TOpJoin& join, TExprContext& ctx) {
    if (!join.Type || !join.Type->HasOptional()) {
        return true;
    }
    // Only check columns returned by the join. Earlier rules may run before liveness analysis.
    if (const auto& outputs = join.Props.Analysis.LiveOut) {
        for (const auto id : *outputs) {
            if (const auto* type = join.GetIUType(id, ctx); type && !CanPackBlockJoinOutput(*type)) {
                return false;
            }
        }
        return true;
    }
    const auto& columns = join.Type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>()->GetItems();
    return AllOf(columns, [](const auto* column) { return CanPackBlockJoinOutput(*column->GetItemType()); });
}

} // anonymous namespace

EJoinAlgoType GetPhysicalJoinAlgo(const TOpJoin& join, const TRBOContext& ctx) {
    const auto algo = join.Props.JoinAlgo.value_or(ctx.KqpCtx.Config->GetHashJoinMode() == NYql::NDq::EHashJoinMode::Map
        ? EJoinAlgoType::MapJoin : EJoinAlgoType::GraceJoin);
    // A broadcast would emit unmatched right rows once per left partition.
    if (join.JoinKind == "Full" && algo == EJoinAlgoType::MapJoin) {
        return EJoinAlgoType::GraceJoin;
    }
    return algo;
}

bool CanUseBlockHashJoin(const TOpJoin& join, const TRBOContext& ctx) {
    const auto& config = *ctx.KqpCtx.Config;
    if (!config.GetUseBlockHashJoin() || !CanPackBlockJoinOutputs(join, ctx.ExprCtx)) {
        return false;
    }
    const auto kind = GetValidJoinKind(join.JoinKind);
    if (kind == "Cross" || (kind == "Inner" && join.JoinKeys.Items().empty())) {
        return config.GetUseBlockHashJoinForCross();
    }
    if (kind != "Inner" && kind != "Left" && kind != "LeftSemi" && kind != "LeftOnly" && kind != "Full" && !join.IsMarkJoin()) {
        return false;
    }
    const auto algo = GetPhysicalJoinAlgo(join, ctx);
    if (algo != EJoinAlgoType::GraceJoin && algo != EJoinAlgoType::ReverseBlockJoin && algo != EJoinAlgoType::MapJoin) {
        return false;
    }
    for (const auto& key : join.GetAllKeys()) {
        if (BadKeyTypeForHashJoin(join.GetLeftInput()->GetIUType(key.first, ctx.ExprCtx), key.EqualNulls) ||
            BadKeyTypeForHashJoin(join.GetRightInput()->GetIUType(key.second, ctx.ExprCtx), key.EqualNulls)) {
            return false;
        }
    }
    return true;
}

std::pair<TOrderedIUs<>, TOrderedIUs<>> GetInputPartitioning(const TOpJoin& join, bool allowReuse) {
    const bool requestLeft = join.LeftShuffleBy && !join.LeftShuffleBy->Items().empty();
    const bool requestRight = join.RightShuffleBy && !join.RightShuffleBy->Items().empty();
    const TOrderedIUs<> empty;
    const auto inputKeys = [&](const IOperator& input) -> const TOrderedIUs<>& {
        const auto& shuffle = input.Props.Metadata->ShuffledByColumns;
        return allowReuse && shuffle ? *shuffle : empty;
    };
    const auto& left = requestLeft ? *join.LeftShuffleBy : inputKeys(*join.GetLeftInput());
    const auto& right = requestRight ? *join.RightShuffleBy : inputKeys(*join.GetRightInput());

    // CBO can match an equivalent column through an alias. With no requested
    // order on either side, derive the pair from the current join keys below.
    if (join.LeftShuffleBy && join.RightShuffleBy && (requestLeft || requestRight) && left.Items().size() == right.Items().size()) {
        return {left, right};
    }

    // Translate all partition columns in order. With multiple equalities for
    // one column, prefer the existing key on the other side, then the first match.
    const auto translate = [&](const TOrderedIUs<>& from, const TOrderedIUs<>& to, bool fromLeft) {
        TOrderedIUs<> result;
        for (size_t i = 0; i < from.Items().size(); ++i) {
            const auto id = from.Items()[i];
            std::optional<TInfoUnitId> other;
            for (const auto& key : join.JoinKeys.Items()) {
                if ((fromLeft ? key.first : key.second) != id) {
                    continue;
                }
                const auto match = fromLeft ? key.second : key.first;
                if (i < to.Items().size() && to.Items()[i] == match) {
                    other = match;
                    break;
                }
                if (!other) {
                    other = match;
                }
            }
            if (!other) {
                return TOrderedIUs<>{};
            }
            result.Append(*other);
        }
        return result;
    };

    // Prefer a requested order, then an existing left or right partitioning.
    if (!requestRight) {
        if (auto rhs = translate(left, right, true); !rhs.Items().empty()) {
            return {left, std::move(rhs)};
        }
    }
    if (auto lhs = translate(right, left, false); !lhs.Items().empty()) {
        return {std::move(lhs), right};
    }

    TOrderedIUs<> lhs, rhs;
    for (const auto& key : join.JoinKeys.Items()) {
        lhs.Append(key.first);
        rhs.Append(key.second);
    }
    return {std::move(lhs), std::move(rhs)};
}

namespace {

// Converting a key to NULL would allow it to match a genuine NULL.
const TTypeAnnotationNode* GetNullSafeJoinKeyType(TPositionHandle pos, const TTypeAnnotationNode* left, const TTypeAnnotationNode* right,
                                                 TExprContext& ctx, const TTypeAnnotationContext& typesCtx) {
    if (IsSameAnnotation(*left, *right)) {
        return left;
    }

    const auto* common = CommonType<false, true>(pos, left, right, ctx, typesCtx);
    const auto complete = [&](const TTypeAnnotationNode* target) {
        return CastResult<true>(left, target) == NUdf::ECastOptions::Complete &&
               CastResult<true>(right, target) == NUdf::ECastOptions::Complete;
    };
    if (common && complete(common)) {
        return common;
    }

    // Numeric promotion can select Int32 for Int32 and Uint32. Try a wider signed key.
    const auto& lhs = RemoveOptionality(*left);
    const auto& rhs = RemoveOptionality(*right);
    if (lhs.GetKind() == ETypeAnnotationKind::Data && rhs.GetKind() == ETypeAnnotationKind::Data &&
        IsDataTypeIntegral(lhs.Cast<TDataExprType>()->GetSlot()) && IsDataTypeIntegral(rhs.Cast<TDataExprType>()->GetSlot())) {
        const TTypeAnnotationNode* wide = ctx.MakeType<TDataExprType>(EDataSlot::Int64);
        if (left->IsOptionalOrNull() || right->IsOptionalOrNull()) {
            wide = ctx.MakeType<TOptionalExprType>(wide);
        }
        if (complete(wide)) {
            return wide;
        }
    }
    return nullptr;
}

} // anonymous namespace

TJoinKeyTypes GetJoinKeyTypes(const TOpJoin& join, const TJoinKey& key, TExprContext& ctx, const TTypeAnnotationContext& typesCtx) {
    const auto* left = join.GetLeftInput()->GetIUType(key.first, ctx);
    const auto* right = join.GetRightInput()->GetIUType(key.second, ctx);
    Y_ENSURE(left && right, "No types for join keys");

    const auto kind = GetValidJoinKind(join.JoinKind);
    const bool keepOptional = !(kind == "Inner" || kind.EndsWith("Semi"));
    const TTypeAnnotationNode* common;
    if (key.EqualNulls) {
        common = GetNullSafeJoinKeyType(join.Pos, left, right, ctx, typesCtx);
    } else if (kind.StartsWith("Left")) {
        common = JoinDryKeyType(keepOptional, left, right, ctx);
    } else if (kind.StartsWith("Right")) {
        common = JoinDryKeyType(keepOptional, right, left, ctx);
    } else {
        common = JoinCommonDryKeyType(join.Pos, keepOptional, left, right, ctx, typesCtx);
    }
    return {left, right, common};
}

bool IsSupportedRboAggregation(const TString& function) {
    static const THashSet<TString> functions{
        "sum", "min", "max", "min_by", "max_by", "count", "distinct", "avg", "variance_1_1", "some"};
    return functions.contains(function);
}

std::pair<TString, TString> SplitAggregationFunction(const TString& function) {
    Y_ENSURE(IsSupportedRboAggregation(function), "Cannot split aggregation " << function);
    return {function, function == "count" ? "sum" : function};
}

TOrderedIUs<> GetAggregateInputShuffle(const TOpAggregate& aggregate) {
    if (!aggregate.IsDistinctAll()) {
        return aggregate.GetKeyColumns();
    }

    TOrderedIUs<> result;
    for (const auto& [output, trait] : aggregate.GetAggregationTraits().Items()) {
        result.Append(trait.Input);
    }
    return result;
}

TOrderedIUs<> GetAggregateOutputShuffle(const TOpAggregate& aggregate) {
    if (!aggregate.IsDistinctAll()) {
        return aggregate.GetKeyColumns();
    }

    TOrderedIUs<> result;
    for (const auto output : aggregate.GetAggregationTraits().Keys()) {
        result.Append(output);
    }
    return result;
}

std::optional<TOrderedIUs<>> GetAggregatePreservedShuffling(const TOpAggregate& aggregate, const TRBOContext& ctx) {
    if (aggregate.GetKeyColumns().Items().empty()) {
        return std::nullopt;
    }

    const bool enableShuffleElimination = ctx.KqpCtx.Config->OptShuffleElimination.Get()
        .GetOrElse(ctx.KqpCtx.Config->GetDefaultEnableShuffleElimination());
    if (!enableShuffleElimination) {
        return std::nullopt;
    }

    const auto& shuffle = aggregate.GetInput()->Props.Metadata->ShuffledByColumns;
    if (!shuffle || shuffle->Items().empty()) {
        return std::nullopt;
    }

    return GetAggregatePreservedShuffling(aggregate, shuffle);
}

std::optional<TOrderedIUs<>> GetAggregatePreservedShuffling(const TOpAggregate& aggregate, const std::optional<TOrderedIUs<>>& shuffledBy) {
    if (!shuffledBy) {
        return std::nullopt;
    }
    // Example: input partitioned by {id} needs no reshuffle for GROUP BY {id, date},
    // because every group has a single id and is already colocated.
    if (!shuffledBy->Unordered().IsSubsetOf(aggregate.GetKeyColumns().Unordered())) {
        return std::nullopt;
    }

    if (!aggregate.IsDistinctAll()) {
        return shuffledBy;
    }

    // DISTINCT returns the trait results, not the grouping keys. Preserve the
    // hash key order while translating through the intermediate/final aliases.
    TOrderedIUs<> result;
    for (const auto key : shuffledBy->Items()) {
        bool found = false;
        for (const auto& [output, trait] : aggregate.GetAggregationTraits().Items()) {
            if (trait.Input == key && trait.AggFunction == "distinct") {
                result.Append(output);
                found = true;
                break;
            }
        }
        if (!found) {
            return std::nullopt;
        }
    }
    return result;
}

bool CanEliminateAggregateShuffle(const TOpAggregate& aggregate, const TRBOContext& ctx) {
    return GetAggregatePreservedShuffling(aggregate, ctx).has_value();
}

const TIndexDescription* FindIndexByImplTable(const TKikimrTableMetadata& mainMeta, const TString& indexTable) {
    for (size_t i = 0; i < mainMeta.Indexes.size() && i < mainMeta.ImplTables.size(); ++i) {
        const auto& implTable = mainMeta.ImplTables[i];
        if (implTable && implTable->Name == indexTable) {
            return &mainMeta.Indexes[i];
        }
    }
    return nullptr;
}

// Match the distance and similarity functions used by the YQL optimizer's VectorTopK pushdown.
bool IsVectorSearchMetric(const TExprNode::TPtr& node) {
    return node->IsCallable("Udf") && node->Head().IsAtom({
        "Knn.CosineDistance", "Knn.CosineSimilarity", "Knn.InnerProductSimilarity",
        "Knn.ManhattanDistance", "Knn.EuclideanDistance"});
}

bool CanEvaluateRowReadLimit(const TExpression& limit, TUdfDeterminism& udfs) {
    // The source evaluates the count independently of the final limit, before any rows are available.
    return limit.Node && limit.GetRawInputIUs().Empty() && IsRepeatable(limit.GetExpressionBody(), udfs);
}

std::optional<size_t> MatchSortToKey(const TVector<TString>& sortColumns, const TVector<TString>& keyColumns, size_t pointPrefixLen) {
    if (sortColumns.empty() || pointPrefixLen > keyColumns.size()) {
        return std::nullopt;
    }

    const THashSet<TString> pointKeys(keyColumns.begin(), keyColumns.begin() + pointPrefixLen);
    size_t next = pointPrefixLen;
    for (const auto& sortColumn : sortColumns) {
        // The key is unique, so sort columns after the full key cannot change the order.
        if (next == keyColumns.size()) {
            break;
        }
        if (sortColumn.empty()) {
            return std::nullopt;
        }
        if (pointKeys.contains(sortColumn)) {
            continue;
        }
        if (keyColumns[next] != sortColumn) {
            return std::nullopt;
        }
        ++next;
    }
    return next - pointPrefixLen;
}

bool SortMatchesKeyOrder(const TVector<TString>& sortColumns, const TVector<TString>& keyColumns, size_t pointPrefixLen) {
    return MatchSortToKey(sortColumns, keyColumns, pointPrefixLen).has_value();
}

std::optional<bool> GetKeyReadDirection(const TSortIUs& sortElements) {
    const auto& items = sortElements.Items();
    if (items.empty()) {
        return std::nullopt;
    }
    // The nulls order of a sort does not matter: the physical sort orders by the direction only, with NULLs smaller
    // than any value, as in the key order of a datashard table. A read in the reverse order returns NULLs last, as
    // a descending sort does, although the YQL translator always marks NULLs first.
    const bool ascending = items.front().second.Ascending;
    for (const auto& [column, order] : items) {
        if (order.Ascending != ascending) {
            return std::nullopt;
        }
    }
    return ascending;
}

}
}
