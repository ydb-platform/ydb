#include "kqp_cbo_trees.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_make_join_hypergraph.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_cbo.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>

#include <library/cpp/iterator/zip.h>

#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <util/generic/hash_set.h>
#include <util/generic/strbuf.h>
#include <util/string/builder.h>

#include <bitset>
#include <limits>
#include <sstream>

namespace NKikimr::NKqp {

namespace {

TOpRead* FindReadThroughMapFilter(IOperator* op) {
    if (op->Kind == EOperator::Source) {
        return CastOperator<TOpRead>(op);
    }

    if (op->Kind == EOperator::Map) {
        return FindReadThroughMapFilter(CastOperator<TOpMap>(op)->GetInput().Get());
    }

    if (op->Kind == EOperator::Filter) {
        return FindReadThroughMapFilter(CastOperator<TOpFilter>(op)->GetInput().Get());
    }
    if (op->Kind == EOperator::Replicate) {
        return FindReadThroughMapFilter(CastOperator<TOpReplicate>(op)->GetReplicate().GetInput().Get());
    }

    return {};
}

TString GetReadTableName(TOpRead* read) {
    if (!read || !read->TableCallable) {
        return {};
    }

    return NYql::NNodes::TKqpTable(read->TableCallable).Path().StringValue();
}

TString GetReadRelationName(TOpRead* read) {
    if (!read->Alias.empty()) {
        return read->Alias;
    }

    return GetReadTableName(read);
}

TString MakeUniqueName(const TString& preferred, THashSet<TString>& usedNames) {
    if (usedNames.insert(preferred).second) {
        return preferred;
    }

    for (ui32 suffix = 1;; ++suffix) {
        TString candidate = TStringBuilder() << preferred << suffix;
        if (usedNames.insert(candidate).second) {
            return candidate;
        }
    }
}

TString MakeSyntheticRelationName(ui32& syntheticId, THashSet<TString>& usedNames) {
    constexpr TStringBuf prefix = "_kqp_rbo_cbo_leaf_";
    for (;;) {
        TString candidate = TStringBuilder() << prefix << syntheticId++;
        if (usedNames.insert(candidate).second) {
            return candidate;
        }
    }
}

// CBO leaves are boundary operators of the packed join island, not necessarily
// base reads:
//
//       Join ABCD        TreeNodes = [Join AB, Join ABCD]
//      /         \       Leaves    = [Aggregate CD, Map A, Filter B]
//   Join AB   Aggregate CD
//   /    \        |
// Map A Filter B ...
//
// Map/Filter chains over a read use the read alias/table name as the CBO
// relation name. Other boundary subtrees, e.g. Aggregate CD, use generated
// _kqp_rbo_cbo_leaf_N names. Columns are the leaf's output IDs.
TCBOLeaf BuildCBOLeaf(
    TIntrusivePtr<IOperator> op,
    TCBOBoundaryEdge edge,
    THashSet<TString>& usedRelationNames,
    ui32& syntheticRelationId)
{
    TCBOLeaf leaf = {
        .Op = op,
        .Edge = edge,
    };

    if (auto read = FindReadThroughMapFilter(op.Get())) {
        const auto relationName = GetReadRelationName(read);
        leaf.RelationName = relationName.empty()
            ? MakeSyntheticRelationName(syntheticRelationId, usedRelationNames)
            : MakeUniqueName(relationName, usedRelationNames);
        leaf.SourceTableName = GetReadTableName(read);
    } else {
        leaf.RelationName = MakeSyntheticRelationName(syntheticRelationId, usedRelationNames);
    }
    return leaf;
}

TVector<TString> BuildTranslatedKeyColumns(const TCBOLeaf& leaf) {
    TVector<TString> keyColumns;
    const auto& outputs = leaf.Op->GetOutputIUs();
    for (const auto key : leaf.Op->Props.Metadata->KeyColumns.Items()) {
        if (outputs.Contains(key)) {
            keyColumns.push_back(ToString(key));
        }
    }
    return keyColumns;
}

TIntrusivePtr<TOptimizerStatistics::TColumnStatMap> BuildTranslatedColumnStatistics(
    const TCBOLeaf& leaf,
    const TColumnLineage& lineage,
    NYql::TTypeAnnotationContext& typeCtx)
{
    auto result = MakeIntrusive<TOptimizerStatistics::TColumnStatMap>();

    THashMap<TString, THashMap<TString, TString>> cboColumnByTableColumn;

    for (const auto column : leaf.Op->GetOutputIUs()) {
        const auto* source = FindSourceStatistics(*leaf.Op, column, lineage);
        if (!source || source->TableName.empty()) {
            continue;
        }

        cboColumnByTableColumn[source->TableName][source->ColumnName] = ToString(column);

        const auto tableStatsIt = typeCtx.ColumnStatisticsByTableName.find(source->TableName);
        if (tableStatsIt == typeCtx.ColumnStatisticsByTableName.end()) {
            continue;
        }

        const auto columnStatsIt = tableStatsIt->second->Data.find(source->ColumnName);
        if (columnStatsIt == tableStatsIt->second->Data.end()) {
            continue;
        }

        result->Data[ToString(column)] = NKqp::TColumnStatistics(columnStatsIt->second);
    }

    for (const auto& [tableName, cboColumnByColumn] : cboColumnByTableColumn) {
        const auto tableStatsIt = typeCtx.ColumnStatisticsByTableName.find(tableName);
        if (tableStatsIt == typeCtx.ColumnStatisticsByTableName.end()) {
            continue;
        }

        for (const auto& [_, multiColumnStats] : tableStatsIt->second->MultiData) {
            TVector<TString> translatedColumns;
            for (const auto& column : multiColumnStats.Columns) {
                const auto it = cboColumnByColumn.find(column);
                if (it == cboColumnByColumn.end()) {
                    translatedColumns.clear();
                    break;
                }
                translatedColumns.push_back(it->second);
            }

            if (translatedColumns.empty()) {
                continue;
            }

            NKqp::TMultiColumnStatistics translated(multiColumnStats);
            translated.Columns = translatedColumns;
            result->MultiData[MakeMultiColumnKey(translatedColumns)] = std::move(translated);
        }
    }

    if (result->Data.empty() && result->MultiData.empty()) {
        return {};
    }
    return result;
}

TOptimizerStatistics BuildLeafOptimizerStatistics(const TCBOLeaf& leaf, const TColumnLineage& lineage, NYql::TTypeAnnotationContext& typeCtx) {
    auto stats = BuildOptimizerStatistics(*leaf.Op, lineage, true, typeCtx);
    stats.KeyColumns = MakeIntrusive<TOptimizerStatistics::TKeyColumns>(BuildTranslatedKeyColumns(leaf));

    stats.StorageType = leaf.Op->Props.Metadata->StorageType;

    stats.Aliases = MakeSimpleShared<THashSet<TString>>();
    stats.Aliases->insert(leaf.RelationName);
    if (!leaf.SourceTableName.empty()) {
        stats.SourceTableName = leaf.SourceTableName;
        stats.TableAliases = MakeIntrusive<TTableAliasMap>();
        stats.TableAliases->AddMapping(leaf.SourceTableName, leaf.RelationName);
    }

    stats.ColumnStatistics = BuildTranslatedColumnStatistics(leaf, lineage, typeCtx);
    return stats;
}

TOrderedIUs<> ConvertCBOColumnsToRBO(const TVector<TJoinColumn>& columns) {
    TOrderedIUs<> result;
    result.Reserve(columns.size());
    for (const auto& column : columns) {
        result.Append(GetCBOColumnId(column));
    }
    return result;
}

// Translate scalar predicates once, at the boundary between the two
// optimizers. CBO sees relation names, key columns and predicate IDs.
// RBO retains the executable lambdas in the plan's original IU namespace.
class TJoinPredicateBuilder {
public:
    TJoinPredicateBuilder(const TVector<TCBOLeaf>& leaves, TPlanProps& props, TCBOExpressions& expressions)
        : Props_(props)
        , Expressions_(expressions)
    {
        // Leaf outputs are disjoint, even for two reads of the same table.
        for (const auto& leaf : leaves) {
            for (const auto id : leaf.Op->GetOutputIUs()) {
                Source_.Add(id, &leaf);
            }
        }
    }

    TJoinColumn Column(TInfoUnitId id, bool equalNulls) const {
        auto column = MakeCBOColumn(Source_.At(id)->RelationName, id);
        column.EqualNulls = equalNulls;
        return column;
    }

    void Add(TJoinOptimizerNode& result, const TOpJoin& join, const TExpression& condition) {
        // A filtered cross product connects the two inputs even if another
        // edge already connects them. A bare cross product can be omitted.
        if (result.JoinType == Cross) {
            result.JoinType = InnerJoin;
        }
        // Read typed operands before rebinding terms to fresh row lambdas.
        TExprNode::TListType terms;
        NYql::GetAndTerms(condition.GetExpressionBody(), terms);
        for (const auto& term : terms) {
            const ui32 id = Expressions_.Predicates.size();
            const auto& predicate = Expressions_.Predicates.emplace_back(
                terms.size() == 1 ? condition : TExpression(term, condition.Ctx, &Props_));
            TVector<TString> relations;
            for (const auto column : predicate.GetRawInputIUs()) {
                const auto& name = Source_.At(column)->RelationName;
                if (!IsIn(relations, name)) {
                    relations.push_back(name);
                }
            }
            result.JoinFilters.push_back({id, std::move(relations), EstimateJoinFilterSelectivity(term),
                TryKey(join, term, *condition.Ctx)});
        }
    }

private:
    // Reserve a name now, but build a Map only for a chosen key. For
    // A.x + B.y = C.z, an early Map over AB would prevent joining AC first.
    TJoinColumn KeyColumn(TExpression operand) {
        const auto first = *operand.GetRawInputIUs().begin();
        if (operand.IsColumnAccess()) {
            return Column(first, false);
        }
        const auto id = Props_.InfoUnitRegistry.AddGenerated("join_key");
        Expressions_.KeyDefinitions.Add(id, std::move(operand));
        // The qualifier names one input. Eligibility uses every reference.
        return MakeCBOColumn(Source_.At(first)->RelationName, id);
    }

    std::optional<TJoinPredicate::TKey> TryKey(const TOpJoin& join, const TExprNode::TPtr& body, TExprContext& ctx) {
        if (!body->IsCallable("==")) {
            return std::nullopt;
        }
        // Keep comparisons needing coercion or composite NULL handling scalar.
        const auto& lhs = NYql::RemoveOptionality(*body->Head().GetTypeAnn());
        const auto& rhs = NYql::RemoveOptionality(*body->Tail().GetTypeAnn());
        if (lhs.GetKind() != NYql::ETypeAnnotationKind::Data || !lhs.IsHashable() || !IsSameAnnotation(lhs, rhs)) {
            return std::nullopt;
        }

        TExpression left(body->ChildPtr(0), &ctx, &Props_);
        TExpression right(body->ChildPtr(1), &ctx, &Props_);
        const auto& leftInput = join.GetLeftInput()->GetOutputIUs();
        const auto& rightInput = join.GetRightInput()->GetOutputIUs();
        auto fits = [](const TExpression& operand, const TUnorderedIUs& input) {
            const auto& ids = operand.GetRawInputIUs();
            return !ids.Empty() && ids.IsSubsetOf(input);
        };
        if (fits(left, rightInput) && fits(right, leftInput)) {
            std::swap(left, right);
        } else if (!fits(left, leftInput) || !fits(right, rightInput)) {
            return std::nullopt;
        }
        return TJoinPredicate::TKey{KeyColumn(std::move(left)), KeyColumn(std::move(right))};
    }

    TMappedIUs<const TCBOLeaf*> Source_;
    TPlanProps& Props_;
    TCBOExpressions& Expressions_;
};

TIntrusivePtr<IOperator> MaterializeExpressionKeys(TIntrusivePtr<IOperator> input, const TVector<TJoinColumn>& keys,
                                                 const TMapIUs& definitions, TPositionHandle pos) {
    if (definitions.Keys().Empty()) {
        return input;
    }
    TMapIUs computed;
    for (const auto& key : keys) {
        const auto id = GetCBOColumnId(key);
        if (const auto* definition = definitions.Find(id)) {
            computed.Add(id, *definition);
        }
    }
    if (computed.Keys().Empty()) {
        return input;
    }
    return MakeIntrusive<TOpMap>(std::move(input), pos, std::move(computed));
}

} // anonymous namespace

TVector<TCBOLeaf> BuildCBOLeaves(const TOpCBOTree& cboTree) {
    TVector<TCBOLeaf> leaves;

    THashSet<IOperator*> treeNodeSet;
    for (const auto& node : cboTree.TreeNodes) {
        treeNodeSet.insert(node.Get());
    }

    THashSet<TString> usedRelationNames;
    ui32 syntheticRelationId = 0;
    for (const auto& node : cboTree.TreeNodes) {
        for (ui32 childIndex = 0; childIndex < node->GetChildCount(); ++childIndex) {
            auto child = node->GetChild(childIndex);
            if (treeNodeSet.contains(child.Get())) {
                continue;
            }

            leaves.push_back(BuildCBOLeaf(
                child,
                TCBOBoundaryEdge{node.Get(), childIndex},
                usedRelationNames,
                syntheticRelationId));
        }
    }

    return leaves;
}

TShuffleEliminationContext BuildShuffleEliminationContext(
    const std::shared_ptr<TJoinOptimizerNode>& joinTree,
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    const TVector<TCBOLeaf>& leaves)
{
    TFDStorage fdStorage;
    TTableAliasMap tableAliasMap;

    // Collect interesting orderings and FDs from the hypergraph shape that DPHyp sees.
    // The original CBO tree can group several join predicates in one operator,
    // while MakeJoinHypergraph splits them by relation pair and adds transitive
    // closure edges. DPHyp edge ordering indexes must be looked up in an FSM
    // built from that same shape.
    auto hypergraph = MakeJoinHypergraph<std::bitset<256>>(joinTree, {}, false);
    for (const auto& edge : hypergraph.GetEdges()) {
        if (edge.LeftJoinKeys.empty()) {
            continue;
        }
        for (const auto& [lhs, rhs] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            if (IsEqualNullsKey(lhs, rhs)) {
                continue;
            }
            fdStorage.AddFD(lhs, rhs, TFunctionalDependency::EEquivalence, false, &tableAliasMap);
        }

        fdStorage.AddInterestingOrdering(edge.LeftJoinKeys, TOrdering::EShuffle, &tableAliasMap);
        fdStorage.AddInterestingOrdering(edge.RightJoinKeys, TOrdering::EShuffle, &tableAliasMap);
    }

    TVector<TVector<TJoinColumn>> resolvedLeafShufflings(leaves.size());

    // Translate existing leaf shufflings and sortings into the CBO relation namespace.
    for (size_t i = 0; i < leaves.size(); ++i) {
        const auto& leaf = leaves[i];
        const auto& metadata = *leaf.Op->Props.Metadata;

        if (metadata.ShuffledByColumns && !metadata.ShuffledByColumns->Items().empty()) {
            auto& shuffledBy = resolvedLeafShufflings[i];
            shuffledBy.reserve(metadata.ShuffledByColumns->Items().size());
            bool allShufflingColumnsResolved = true;
            for (const auto col : metadata.ShuffledByColumns->Items()) {
                if (leaf.Op->GetOutputIUs().Contains(col)) {
                    shuffledBy.push_back(MakeCBOColumn(leaf.RelationName, col));
                } else {
                    allShufflingColumnsResolved = false;
                    break;
                }
            }
            if (allShufflingColumnsResolved && !shuffledBy.empty()) {
                fdStorage.AddShuffling(TShuffling(shuffledBy), &tableAliasMap);
            } else {
                shuffledBy.clear();
            }
        }

        if (!metadata.KeyColumns.Items().empty()) {
            TVector<TJoinColumn> sortedBy;
            sortedBy.reserve(metadata.KeyColumns.Items().size());
            for (const auto col : metadata.KeyColumns.Items()) {
                if (leaf.Op->GetOutputIUs().Contains(col)) {
                    sortedBy.push_back(MakeCBOColumn(leaf.RelationName, col));
                }
            }
            if (!sortedBy.empty()) {
                TVector<TOrdering::TItem::EDirection> dirs(
                    sortedBy.size(), TOrdering::TItem::EDirection::EAscending);
                fdStorage.AddSorting(TSorting(sortedBy, dirs), &tableAliasMap);
            }
        }
    }

    // Build the FSM and seed each rel's LogicalOrderings from cached leaf shufflings.
    auto fsm = MakeSimpleShared<TOrderingsStateMachine>(
        std::move(fdStorage), TOrdering::EType::EShuffle);

    for (size_t i = 0; i < resolvedLeafShufflings.size(); ++i) {
        if (resolvedLeafShufflings[i].empty()) {
            continue;
        }
        auto orderingIdx = fsm->FDStorage.FindShuffling(
            TShuffling(resolvedLeafShufflings[i]), &tableAliasMap);
        if (orderingIdx != std::numeric_limits<std::size_t>::max()) {
            rels[i]->Stats.LogicalOrderings = fsm->CreateState(orderingIdx);
            rels[i]->Stats.LogicalOrderings.SetShuffleHashFuncArgsCount(resolvedLeafShufflings[i].size());
        }
    }

    // Log the orderings FSM that CBO will use for shuffle elimination.
    if (NYql::NLog::YqlLogger().NeedToLog(
            NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
        YQL_CLOG(TRACE, CoreDq) << "\nShufflings FSM: " << fsm->ToString();
    }

    return {std::move(fsm), std::move(tableAliasMap)};
}

std::shared_ptr<TJoinOptimizerNode> ConvertJoinTree(
    TIntrusivePtr<TOpCBOTree>& cboTree,
    NYql::TTypeAnnotationContext& typeCtx,
    TPlanProps& props,
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    const TVector<TCBOLeaf>& leaves,
    TCBOExpressions& expressions)
{
    THashMap<TCBOBoundaryEdge, std::shared_ptr<IBaseOptimizerNode>, TCBOBoundaryEdge::THashFunction> leafNodeMap;
    THashMap<IOperator*, std::shared_ptr<TJoinOptimizerNode>> nodeMap;

    // Build one CBO relation per boundary input.
    for (const auto& leaf : leaves) {
        auto stats = BuildLeafOptimizerStatistics(leaf, props.ColumnLineage, typeCtx);
        auto relNode = std::make_shared<NOpt::TRBORelOptimizerNode>(
            TVector<TString>{leaf.RelationName}, stats, leaf.Op);
        relNode->InputType = leaf.Op->GetTypeAnn();
        rels.push_back(relNode);
        leafNodeMap.insert({leaf.Edge, relNode});
    }

    auto resolveChildNode = [&](TOpJoin* join, ui32 childIndex) -> std::shared_ptr<IBaseOptimizerNode> {
        auto* child = join->GetChild(childIndex).Get();
        if (const auto it = nodeMap.find(child); it != nodeMap.end()) {
            return it->second;
        }
        return leafNodeMap.at(TCBOBoundaryEdge{join, childIndex});
    };

    TJoinPredicateBuilder predicates(leaves, props, expressions);
    for (const auto& node : cboTree->TreeNodes) {
        if (node->Kind == EOperator::Filter) {
            const auto& filter = CastOperator<TOpFilter>(*node);
            auto& input = CastOperator<TOpJoin>(*filter.GetInput());
            auto result = nodeMap.at(&input);
            predicates.Add(*result, input, filter.GetFilterExpression());
            nodeMap.emplace(node.Get(), std::move(result));
            continue;
        }
        auto join = CastOperator<TOpJoin>(node);
        auto leftNode = resolveChildNode(join.Get(), 0);
        auto rightNode = resolveChildNode(join.Get(), 1);
        TVector<TJoinColumn> leftKeys;
        TVector<TJoinColumn> rightKeys;

        for (const auto& [leftKey, rightKey, equalNulls] : join->JoinKeys.Items()) {
            leftKeys.push_back(predicates.Column(leftKey, equalNulls));
            rightKeys.push_back(predicates.Column(rightKey, equalNulls));
        }

        auto result = std::make_shared<TJoinOptimizerNode>(leftNode,
            rightNode,
            leftKeys,
            rightKeys,
            ConvertToJoinKind(join->JoinKind),
            NKikimr::NKqp::EJoinAlgoType::Undefined,
            false,
            false,
            false);

        for (const auto& filter : join->JoinFilters) {
            predicates.Add(*result, *join, filter);
        }
        nodeMap.emplace(join.Get(), std::move(result));
    }

    return nodeMap.at(cboTree->TreeRoot.Get());
}

TIntrusivePtr<IOperator> ConvertOptimizedTree(
    std::shared_ptr<IBaseOptimizerNode> tree,
    const TCBOExpressions& expressions,
    TPositionHandle pos,
    TExprContext& ctx,
    TPlanProps& props)
{
    if (tree->Kind == RelNodeType) {
        auto rel = std::static_pointer_cast<NOpt::TRBORelOptimizerNode>(tree);
        return rel->Op;
    } else {
        auto join = std::static_pointer_cast<TJoinOptimizerNode>(tree);
        auto leftArg = ConvertOptimizedTree(join->LeftArg, expressions, pos, ctx, props);
        auto rightArg = ConvertOptimizedTree(join->RightArg, expressions, pos, ctx, props);

        leftArg = MaterializeExpressionKeys(std::move(leftArg), join->LeftJoinKeys, expressions.KeyDefinitions, pos);
        rightArg = MaterializeExpressionKeys(std::move(rightArg), join->RightJoinKeys, expressions.KeyDefinitions, pos);

        Y_ENSURE(join->LeftJoinKeys.size() == join->RightJoinKeys.size());

        TJoinIUs joinKeys;
        for (size_t i=0; i<join->LeftJoinKeys.size(); i++) {
            auto leftKey = GetCBOColumnId(join->LeftJoinKeys[i]);
            auto rightKey = GetCBOColumnId(join->RightJoinKeys[i]);
            Y_ENSURE(join->LeftJoinKeys[i].EqualNulls == join->RightJoinKeys[i].EqualNulls, "Join keys have different IS NOT DISTINCT FROM semantics.");
            joinKeys.Add({leftKey, rightKey, join->LeftJoinKeys[i].EqualNulls});
        }

        // Build the selected preparation only on the winner. Group by the
        // complete ON key, including keys restored by AddMissingConditions.
        if (join->Preparation == EJoinPreparation::DistinctRightKeys) {
            TOrderedIUs<> keys(joinKeys.Right().begin(), joinKeys.Right().end());
            auto distinct = MakeIntrusive<TOpAggregate>(std::move(rightArg), TAggregationIUs{}, std::move(keys),
                                                       EOpPhase::Undefined, /*distinctAll=*/false, pos);
            distinct->DistinctJoinKeyStats = NOpt::EstimateDistinctJoinKeys(
                join->RightArg->Stats, join->RightJoinKeys.front().AttributeName);
            rightArg = std::move(distinct);
        }
        auto joinKind = ConvertToJoinString(join->JoinType);

        auto res = MakeIntrusive<TOpJoin>(leftArg, rightArg, pos, joinKind, joinKeys);
        for (const auto& filter : join->JoinFilters) {
            res->JoinFilters.push_back(expressions.Predicates.at(filter.Id));
        }

        // JoinAlgo is optional, set it only if CBO ran and decided on an algo.
        // Otherwise MaybeSetJoinAlgo can see that it's std::nullopt and set it to the default.
        if (join->JoinAlgo != NKikimr::NKqp::EJoinAlgoType::Undefined) {
            res->Props.JoinAlgo = join->JoinAlgo;
        }

        if (join->JoinAlgo == EJoinAlgoType::GraceJoin || join->JoinAlgo == EJoinAlgoType::ReverseBlockJoin) {
            res->LeftShuffleBy = ConvertCBOColumnsToRBO(join->ShuffleLeftSideBy);
            res->RightShuffleBy = ConvertCBOColumnsToRBO(join->ShuffleRightSideBy);
        }
        if (!join->PostJoinConditions.empty() || !join->PostJoinFilters.empty()) {
            TVector<TExpression> predicates;
            for (const auto& filter : join->PostJoinFilters) {
                predicates.push_back(expressions.Predicates.at(filter.Id));
            }
            for (const auto& [left, right] : join->PostJoinConditions) {
                Y_ENSURE(left.EqualNulls == right.EqualNulls);
                predicates.push_back(MakeBinaryPredicate(left.EqualNulls ? "IsNotDistinctFrom" : "==",
                    MakeColumnAccess(GetCBOColumnId(left), pos, &ctx, &props),
                    MakeColumnAccess(GetCBOColumnId(right), pos, &ctx, &props)));
            }
            return MakeIntrusive<TOpFilter>(res, pos, MakeConjunction(predicates, props.PgSyntax));
        }
        return res;
    }
}

std::string FormatJoinTree(const char* title, const std::shared_ptr<IBaseOptimizerNode>& joinTree) {
    std::stringstream str;
    str << title << ":\n";
    joinTree->Print(str);
    return str.str();
}

} // namespace NKikimr::NKqp
