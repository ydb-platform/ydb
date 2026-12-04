#include "kqp_rbo_cbo.h"
#include "kqp_rbo_lookup_join.h"
#include "kqp_rbo_utils.h"

namespace {

using namespace NYql;
using namespace NYql::NNodes;
using namespace NKikimr::NKqp;

std::optional<TExpression> BuildFetchedRowFilter(const TOpRead& read, TOpFilter* filter, bool& supported) {
    TVector<TExpression> conjuncts;
    if (read.RangeInfo.has_value()) {
        if (!read.OriginalPredicate.has_value()) {
            supported = false;
            return std::nullopt;
        }
        const auto original = read.OriginalPredicate->SplitConjunct();
        conjuncts.insert(conjuncts.end(), original.begin(), original.end());
    }
    if (filter) {
        const auto filters = filter->GetFilterExpression().SplitConjunct();
        conjuncts.insert(conjuncts.end(), filters.begin(), filters.end());
    }

    if (conjuncts.empty()) {
        return std::nullopt;
    }

    // The filter is evaluated on a fetched row, so it can only refer to the fetched columns.
    for (const auto& conjunct : conjuncts) {
        if (!conjunct.GetInputIUs(/*includeSubplanVars=*/true, /*includeCorrelatedDeps=*/true).IsSubsetOf(read.GetColumns())) {
            supported = false;
            return std::nullopt;
        }
    }

    return MakeConjunction(conjuncts);
}

struct TLookupKey {
    TInfoUnit LeftIU;
    TInfoUnit RightIU;
    TString Column;
};

struct TKeyMatch {
    // Represents a constant prefix keys.
    TVector<TLookupKey> PrefixKeys;
    // Represents a lookup keys.
    TVector<TLookupKey> LookupKeys;
    // Represents a join keys which are not present in the right side index.
    TVector<TLookupKey> ResidualKeys;
};

bool MatchKeyPrefix(const THashSet<TString>& joinKeys, const TVector<TString>& keyColumnNames,
                                        size_t pointPrefixLen) {
    Y_ENSURE(pointPrefixLen < keyColumnNames.size());

    auto firstKeyColumn = keyColumnNames[pointPrefixLen];
    return joinKeys.contains(firstKeyColumn);
}

bool IsUsablePointPrefix(const TOpRead::TPointPrefix& prefix, const TVector<TString>& keyColumnNames, EJoinKind joinKind,
                         size_t pointsLimit) {
    if (!prefix.HasPoints() || prefix.Columns.empty()) {
        return false;
    }

    if (prefix.Columns.size() >= keyColumnNames.size()) {
        return false;
    }

    for (size_t i = 0; i < prefix.Columns.size(); ++i) {
        if (prefix.Columns[i] != keyColumnNames[i]) {
            return false;
        }
    }

    // For left, left only, left semi joins we cannot support more than 1 point lookup.
    if (joinKind != EJoinKind::InnerJoin) {
        pointsLimit = std::min<size_t>(pointsLimit, 1);
    }

    return prefix.ExpectedMaxPoints.Defined() && *prefix.ExpectedMaxPoints <= pointsLimit;
}

// A shared producer is reached through a Replicate port.
bool IsSharedRelNode(const std::shared_ptr<IBaseOptimizerNode>& node) {
    if (node->Kind != EOptimizerNodeKind::RelNodeType) {
        return false;
    }
    const auto& op = std::static_pointer_cast<TRBORelOptimizerNode>(node)->Op;
    return op->Kind == EOperator::Replicate;
}

const TTypeAnnotationNode* StripOptional(const TTypeAnnotationNode* type) {
    return type && type->GetKind() == ETypeAnnotationKind::Optional ? type->Cast<TOptionalExprType>()->GetItemType() : type;
}

// The type of a join key, from the leaf of the subtree that outputs it
const TTypeAnnotationNode* FindJoinKeyType(const std::shared_ptr<IBaseOptimizerNode>& node, TInfoUnitId id, TExprContext& ctx) {
    if (node->Kind == EOptimizerNodeKind::JoinNodeType) {
        const auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
        const auto* type = FindJoinKeyType(join->LeftArg, id, ctx);
        return type ? type : FindJoinKeyType(join->RightArg, id, ctx);
    }

    const auto& op = std::static_pointer_cast<TRBORelOptimizerNode>(node)->Op;
    if (!op->Type || !op->GetOutputIUs().Contains(id)) {
        return nullptr;
    }
    return StripOptional(op->GetIUType(id, ctx));
}

// The rewrite rule builds no lookup join over keys of different types. Rejected there, the join would fall back to a map
// join that is never checked against the size of its right side, so the CBO has to reject it here.
bool JoinKeyTypesMatch(const std::shared_ptr<IBaseOptimizerNode>& left, const std::shared_ptr<IBaseOptimizerNode>& right,
    const TVector<TJoinColumn>& leftJoinKeys, const TVector<TJoinColumn>& rightJoinKeys, TExprContext& ctx) {
    if (leftJoinKeys.size() != rightJoinKeys.size()) {
        return false;
    }

    for (size_t i = 0; i < leftJoinKeys.size(); ++i) {
        const auto* leftType = FindJoinKeyType(left, GetCBOColumnId(leftJoinKeys[i]), ctx);
        const auto* rightType = FindJoinKeyType(right, GetCBOColumnId(rightJoinKeys[i]), ctx);
        // Types are interned in the expression context, so equal types are one node
        if (!leftType || !rightType || leftType != rightType) {
            return false;
        }
    }
    return true;
}

// The key of the lookup cost of a target: the right join keys name the right relation and its columns
TString MakeLookupCostKey(const TVector<TJoinColumn>& rightJoinKeys, EJoinKind joinKind) {
    TVector<TString> keys;
    keys.reserve(rightJoinKeys.size());

    for (const auto& key : rightJoinKeys) {
        keys.push_back(TStringBuilder() << key.RelName << '.' << key.AttributeName);
    }
    std::sort(keys.begin(), keys.end());

    TStringBuilder result;
    result << static_cast<ui32>(joinKind);
    for (const auto& key : keys) {
        result << ',' << key;
    }
    return result;
}

// costPerLeftRow is set when the target is chosen by cost
bool IsLookupJoinApplicableDetailed(const std::shared_ptr<TRelOptimizerNode>& node, const TVector<TJoinColumn>& joinColumns, EJoinKind joinKind,
    const NOpt::TRBOProviderContext& ctx, const TColumnLineage& lineage, std::optional<double>& costPerLeftRow) {
    auto rel = std::static_pointer_cast<TRBORelOptimizerNode>(node);

    // The rewrite rule has to be able to rewrite every lookup join chosen here, so both match the right
    // side the same way, including a read already redirected to a non-covering index.
    const auto rightSide = MatchLookupJoinRightSide(rel->Op);
    if (!rightSide) {
        return false;
    }

    auto* read = rightSide->Read.Get();
    auto* rightFilter = rightSide->Filter.Get();
    Y_ENSURE(read->Props.Metadata, "Lookup applicability requires Read metadata");

    THashSet<TString> rightJoinKeys;
    for (const auto& joinCol : joinColumns) {
        const auto id = GetCBOColumnId(joinCol);
        if (!rel->Op->GetOutputIUs().Contains(id)) {
            return false;
        }

        const auto* source = lineage.Find(id);
        if (!source) {
            return false;
        }
        rightJoinKeys.insert(source->ColumnName);
    }

    TVector<TString> columns;
    columns.reserve(read->GetColumns().Size());
    for (const auto id : read->GetColumns()) {
        const auto* source = lineage.Find(id);
        Y_ENSURE(source, "Read column without lineage");
        columns.push_back(source->ColumnName);
    }

    // The rewrite rule has to be able to rewrite every lookup join chosen here, so both use one chooser.
    // The points the chooser builds are kept in the prefix, which the rewrite rule reads again
    std::optional<TLookupPointsContext> pointsCtx;
    if (ctx.TypeCtx) {
        pointsCtx.emplace(TLookupPointsContext{ctx.ExprCtx, *ctx.TypeCtx});
    }
    const auto target = ChooseLookupJoinTarget(*read, columns, rightJoinKeys, joinKind == EJoinKind::InnerJoin, ctx.KqpCtx, ctx.TypeCtx,
                                               pointsCtx ? &*pointsCtx : nullptr);
    if (target) {
        if (IsCostBasedLookupJoinSelectionEnabled(ctx.KqpCtx)) {
            costPerLeftRow = target->CostPerLeftRow;
        }
        return true;
    }
    // The checks below probe the read table, which a read of the index named by VIEW does not.
    if (!read->ForceIndex.empty()) {
        return false;
    }

    // The rewrite rule builds a lookup join only into a target the chooser gives, so a cost-based choice takes no other
    if (IsCostBasedLookupJoinSelectionEnabled(ctx.KqpCtx)) {
        return false;
    }

    bool filterSupported = true;
    const auto fetchedRowFilter = BuildFetchedRowFilter(*read, rightFilter, filterSupported);
    if (!filterSupported) {
        return false;
    }

    const auto table = TKqpTable(read->GetTable());
    if (table.PathId().Value().empty()) {
        return false;
    }

    const auto& tableMeta = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, table.Path().Value()).Metadata;
    Y_ENSURE(tableMeta);

    if (!table.SysView().Value().empty() || tableMeta->Kind == EKikimrTableKind::SysView) {
        // Can't lookup in system views: a read of one is not a datashard read even though it is
        // described as a row storage read.
        return false;
    }

    if (tableMeta->KeyColumnNames.empty()) {
        return false;
    }

    size_t pointPrefixLen = 0;
    if (read->RangeInfo) {
        if (const auto* prefix = read->RangeInfo->FindPointPrefix(tableMeta->Name);
            prefix && IsUsablePointPrefix(*prefix, tableMeta->KeyColumnNames, joinKind, ctx.KqpCtx.Config->GetIdxLookupJoinPointsLimit())) {
            pointPrefixLen = prefix->Columns.size();
        }
    }

    if (MatchKeyPrefix(rightJoinKeys, tableMeta->KeyColumnNames, pointPrefixLen)) {
        return true;
    } else {
        return MatchKeyPrefix(rightJoinKeys, tableMeta->KeyColumnNames, 0);
    }
}

bool IsLookupJoinApplicable(std::shared_ptr<IBaseOptimizerNode> left,
    std::shared_ptr<IBaseOptimizerNode> right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinKind joinKind,
    NOpt::TRBOProviderContext& ctx,
    const TColumnLineage& lineage,
    std::optional<double>& costPerLeftRow
) {
    // We need to follow rewrite rule.
    if (IsSharedRelNode(left)) {
        return false;
    }

    if (!(right->Stats.StorageType == NKikimr::NKqp::EStorageType::RowStorage)) {
        return false;
    }

    auto rightStats = right->Stats;

    if (!rightStats.KeyColumns) {
        return false;
    }

    if (rightStats.Type != NKikimr::NKqp::EStatisticsType::BaseTable) {
        return false;
    }

    if (!JoinKeyTypesMatch(left, right, leftJoinKeys, rightJoinKeys, ctx.ExprCtx)) {
        return false;
    }

    // for (auto rightCol : rightJoinKeys) {
    //     if (find(rightStats.KeyColumns->Data.begin(), rightStats.KeyColumns->Data.end(), rightCol.AttributeName) == rightStats.KeyColumns->Data.end()) {
    //         return false;
    //     }
    // }

    return IsLookupJoinApplicableDetailed(std::static_pointer_cast<TRelOptimizerNode>(right), rightJoinKeys, joinKind, ctx, lineage, costPerLeftRow);
}

}

namespace NKikimr::NKqp::NOpt {

bool TRBOProviderContext::IsJoinApplicable(const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind) {

    switch( joinAlgo ) {
        case EJoinAlgoType::LookupJoin: {
            const bool costBased = IsCostBasedLookupJoinSelectionEnabled(KqpCtx);
            // The cost of the lookups decides instead of the size of the left side
            if (!costBased && (OptLevel != 3) && (left->Stats.Nrows > 5000)) {
                return false;
            }
            std::optional<double> costPerLeftRow;
            const bool applicable = IsLookupJoinApplicable(left, right, leftJoinKeys, rightJoinKeys, joinKind, *this, Lineage, costPerLeftRow);
            if (applicable && costPerLeftRow) {
                LookupCostPerLeftRow[MakeLookupCostKey(rightJoinKeys, joinKind)] = *costPerLeftRow;
            }
            return applicable;
        }
        // FIXME: Don't pick reverse lookup join yet
        /*
        case EJoinAlgoType::LookupJoinReverse: {
            if (joinKind != EJoinKind::LeftSemi) {
                return false;
            }
            if ((OptLevel != 3) && (right->Stats.Nrows > 5000)) {
                return false;
            }
            return IsLookupJoinApplicable(right, left, rightJoinKeys, leftJoinKeys, joinKind, *this, Lineage);
        }
        */
        case EJoinAlgoType::MapJoin: {
            bool result = joinKind != EJoinKind::OuterJoin && joinKind != EJoinKind::Exclusion && right->Stats.ByteSize < 1e6;
            return result;
        } case EJoinAlgoType::GraceJoin: {
            return true;
        } case EJoinAlgoType::ReverseBlockJoin: {
            bool result = BlockJoinEnabled && (joinKind == EJoinKind::LeftJoin | joinKind == EJoinKind::LeftOnly | joinKind == EJoinKind::LeftSemi);
            return result;
        } default:
            return false;
    }
}

TOptimizerStatistics TRBOProviderContext::ComputeJoinStats(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind,
    TCardinalityHints::TCardinalityHint* maybeHint) const {

    auto stats = TKqpProviderContext::ComputeJoinStats(leftStats, rightStats, leftJoinKeys, rightJoinKeys, joinAlgo, joinKind, maybeHint);

    // A lookup join whose target was chosen by cost is costed by its lookups. Below level 4 (and when hinted) it keeps
    // the cost of the base context, which forces it at OptLevel 3.
    if (joinAlgo != EJoinAlgoType::LookupJoin || !IsCostBasedLookupJoinSelectionEnabled(KqpCtx)) {
        return stats;
    }

    // A hinted lookup join is not checked for applicability, so its target has no cost
    const auto it = LookupCostPerLeftRow.find(MakeLookupCostKey(rightJoinKeys, joinKind));
    if (it == LookupCostPerLeftRow.end()) {
        return stats;
    }

    stats.Cost = EstimateLookupJoinCost(*this, leftStats, rightStats, stats.Nrows, stats.ByteSize, it->second);
    return stats;
}
}
