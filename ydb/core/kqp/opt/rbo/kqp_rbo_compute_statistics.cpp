#include "kqp_operator.h"
#include <ydb/core/kqp/opt/rbo/kqp_rbo_lookup_join.h>

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_hints.h>
#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_selectivity.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_stat_kqp.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>

#include <yql/essentials/utils/log/log.h>

namespace NKikimr::NKqp {

/***
 * All the methods to compute metadata and statistics are collected in this file
 */

namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;
using namespace NYql;
using namespace NYql::NNodes;
using namespace NYql::NDq;

// The same producer can reach different inputs through different connections.
// Only apply the exchange to the consumer's view of the partitioning.
std::optional<TOrderedIUs<>> GetInputShuffling(const IOperator& op, const TPlanProps& props, ui32 childIndex = 0) {
    if (const auto* edge = props.GetStageInputEdge(op, childIndex)) {
        const auto& connection = edge->Connection();
        if (const auto* shuffle = dynamic_cast<const TShuffleConnection*>(&connection)) {
            return shuffle->Keys;
        }
        const auto* unionAll = dynamic_cast<const TUnionAllConnection*>(&connection);
        if ((unionAll && !unionAll->IsParallel()) || IsConnection<TMergeConnection>(connection)
            || IsConnection<TBroadcastConnection>(connection)) {
            return TOrderedIUs<>{};
        }
        if (!PreservesPartitioning(connection)) {
            return std::nullopt;
        }
    }
    return op.GetChild(childIndex)->Props.Metadata->ShuffledByColumns;
}

// A stage fed by several Map connections can claim only a shuffle shared by
// all of them. Follow the input bindings through any operators in this stage
// so parallel edges from the same producer are checked independently.
bool TrySetCommonMapShuffle(IOperator& op, const TPlanProps& props) {
    const auto& edges = props.StageGraph.IncomingEdges(props.GetStage(op));
    const auto isMap = [](const TStageEdge* edge) { return IsConnection<TMapConnection>(edge->Connection()); };
    if (std::count_if(edges.begin(), edges.end(), isMap) < 2) {
        return false;
    }

    TVector<const IOperator*> pending{&op};
    THashSet<const IOperator*> visited;
    THashSet<TStageEdgeId> maps;
    std::optional<TOrderedIUs<>> common;
    while (!pending.empty()) {
        const auto* current = pending.back();
        pending.pop_back();
        if (!visited.insert(current).second) {
            continue;
        }
        for (ui32 i = 0; i < current->GetChildCount(); ++i) {
            const auto& input = current->GetChild(i);
            if (input->Props.StageId == op.Props.StageId) {
                pending.push_back(input.Get());
                continue;
            }
            const auto* edge = props.GetStageInputEdge(*current, i);
            if (!edge || !isMap(edge) || !maps.insert(edge->Id()).second) {
                continue;
            }
            const auto& shuffle = input->Props.Metadata->ShuffledByColumns;
            if (maps.size() == 1) {
                common = shuffle;
            } else if (common != shuffle) {
                op.Props.Metadata->ShuffledByColumns.reset();
                return true;
            }
        }
    }
    if (maps.size() < 2) {
        return false;
    }
    op.Props.Metadata->ShuffledByColumns = std::move(common);
    return true;
}

void InheritInputMetadata(IUnaryOperator& op, const TPlanProps& props) {
    op.Props.Metadata = op.GetInput()->Props.Metadata;
    if (op.Props.StageId) {
        op.Props.Metadata->ShuffledByColumns = GetInputShuffling(op, props);
    }
}

// Known limitation: only the left input's aliases are collected; the right
// side contributes none.
void ComputeAlisesForJoin(IOperator* left, const TColumnLineage& lineage, TVector<TString>& leftAliases,
                          TVector<TString>& rightAliases, TVector<TString>& unionOfAliases) {
    leftAliases = lineage.GetAliases(left->Props.Metadata->HintRelations);
    rightAliases.clear();
    unionOfAliases = leftAliases;
}

TOrderedIUs<> ComputeKeysAfterJoin(TOpJoin* join) {
    auto leftKeys = join->GetLeftInput()->Props.Metadata->KeyColumns;
    if (!JoinOutputsRight(join->JoinKind)) {
        return leftKeys;
    }

    auto rightKeys = join->GetRightInput()->Props.Metadata->KeyColumns;
    if (!JoinOutputsLeft(join->JoinKind)) {
        return rightKeys;
    }
    
    if (leftKeys.Items().empty() || rightKeys.Items().empty()) {
        return {};
    }

    // If right join keys covers all the keys of the right hand side,
    // we don't need the key of the right side at all
    if (rightKeys.Unordered().IsSubsetOf(join->JoinKeys.Right())) {
        return leftKeys;
    }
    // Same for the left side
    else if (leftKeys.Unordered().IsSubsetOf(join->JoinKeys.Left())) {
        return rightKeys;
    }

    else {
        leftKeys.AppendMissing(rightKeys.Items());
        return leftKeys;
    }
}

using TStorageBindings = THashMap<TString, TInfoUnitId>;

TStorageBindings AddSourceLineage(TColumnLineage& lineage, TRBOMetadata& metadata, const TUnorderedIUs& columns,
    const TInfoUnitRegistry& registry, const TString& table, const TString& alias)
{
    TStorageBindings bindings;
    bindings.reserve(columns.Size());
    const auto relation = lineage.AddRelation(alias, table);
    metadata.SourceStatsColumns.UnionWith(columns);
    for (const auto id : columns) {
        const auto name = registry.Get(id).GetColumnName();
        // Several IDs may fetch one field. Retain one representative for keys;
        // every binding still receives its own lineage entry.
        bindings.try_emplace(name, id);
        lineage.Add(id, TColumnLineageEntry{.SourceAlias = alias, .TableName = table, .ColumnName = name, .Relation = relation});
        metadata.HintRelations.Add(id, relation);
    }
    return bindings;
}

std::optional<TOrderedIUs<>> ResolveStorageColumns(const TVector<TString>& names, const TStorageBindings& bindings) {
    TOrderedIUs<> result;
    result.Reserve(names.size());
    for (const auto& name : names) {
        const auto it = bindings.find(name);
        if (it == bindings.end()) {
            return std::nullopt;
        }
        result.Append(it->second);
    }
    return result;
}

template <typename TValue, typename TRebind>
TOrderedIUs<TValue> RebindColumns(const TOrderedIUs<TValue>& columns, const TRebind& rebind) {
    TOrderedIUs<TValue> result;
    result.Reserve(columns.Items().size());
    for (const auto& entry : columns.Items()) {
        if constexpr (std::is_void_v<TValue>) {
            result.Append(rebind(entry));
        } else {
            result.Append(rebind(entry.first), entry.second);
        }
    }
    return result;
}

// A pruned key component invalidates the entire key. Keep an explicit empty
// shuffle distinct from losing a key when reassigning column IDs.
template <typename TRebind>
void RebindMetadataKeys(TRBOMetadata& metadata, const TUnorderedIUs& inputs, const TRebind& rebind) {
    auto& keys = metadata.KeyColumns;
    keys = keys.Unordered().IsSubsetOf(inputs) ? RebindColumns(keys, rebind) : TOrderedIUs<>{};
    if (auto& shuffle = metadata.ShuffledByColumns) {
        if (shuffle->Unordered().IsSubsetOf(inputs)) {
            shuffle = RebindColumns(*shuffle, rebind);
        } else {
            shuffle.reset();
        }
    }
}

TJoinColumn StatisticsColumn(const TColumnLineage& lineage, TInfoUnitId id) {
    const auto* entry = lineage.Find(id);
    return TJoinColumn(entry ? entry->GetRawAlias() : TString{}, ToString(id));
}

// Bounds describe the entire operator result, not an individual partition.
struct TCardinalityBounds {
    ui64 Lower = 0;
    std::optional<ui64> Upper;

    static TCardinalityBounds From(ELogicalCardinality cardinality) {
        switch (cardinality) {
            case ELogicalCardinality::Zero: return {0, 0};
            case ELogicalCardinality::ZeroOrOne: return {0, 1};
            case ELogicalCardinality::One: return {1, 1};
            case ELogicalCardinality::OneOrMore: return {1, std::nullopt};
            case ELogicalCardinality::ZeroOrMore: return {};
        }
        Y_UNREACHABLE();
    }

    ELogicalCardinality ToCardinality() const {
        if (Upper == std::optional<ui64>{0}) {
            return ELogicalCardinality::Zero;
        }
        if (Upper == std::optional<ui64>{1}) {
            return Lower ? ELogicalCardinality::One : ELogicalCardinality::ZeroOrOne;
        }
        return Lower ? ELogicalCardinality::OneOrMore : ELogicalCardinality::ZeroOrMore;
    }
};

ELogicalCardinality LimitCardinality(ELogicalCardinality input, const TExpression& limit,
    const std::optional<TExpression>& offset, EOpPhase phase)
{
    auto bounds = TCardinalityBounds::From(input);
    const auto count = limit.GetUnsignedLiteral();
    const auto skip = offset ? offset->GetUnsignedLiteral() : std::optional<ui64>{0};
    // Complete execution returns min(max(rows - offset, 0), limit).
    bounds.Lower = skip && bounds.Lower > *skip ? bounds.Lower - *skip : 0;
    if (bounds.Upper && skip) {
        bounds.Upper = *bounds.Upper > *skip ? *bounds.Upper - *skip : 0;
    }
    bounds.Lower = count ? Min(bounds.Lower, *count) : 0;
    // A positive partition-local limit does not cap the global row count.
    // Zero still empties every partition. Subtracting a known offset above
    // remains a safe upper bound even when each partition applies that offset.
    if (count && (phase != EOpPhase::Intermediate || *count == 0)) {
        bounds.Upper = bounds.Upper ? Min(*bounds.Upper, *count) : *count;
    }
    return bounds.ToCardinality();
}

const NYql::TKikimrTableMetadata& GetLookupTableMeta(const TOpTableLookup& lookup, TRBOContext& ctx) {
    const auto& desc = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, TKqpTable(lookup.Table).Path().Value());
    Y_ENSURE(desc.Metadata);
    return *desc.Metadata;
}

// The main table of an index implementation table, "<main table>/<index>/indexImplTable"
const NYql::TKikimrTableMetadata& GetMainTableMeta(const NYql::TKikimrTableMetadata& meta, TRBOContext& ctx) {
    if (!meta.IsIndexImplTable) {
        return meta;
    }
    const TStringBuf path = TStringBuf(meta.Name).RBefore('/').RBefore('/');
    const auto& desc = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, path);
    Y_ENSURE(desc.Metadata);
    return *desc.Metadata;
}

// Statistics of the rows a lookup fetches, as of a read of its table: rows and bytes of the table, the column statistics
// and key of the columns the lookup outputs, and the selectivity of the filter it applies to the fetched rows.
TOptimizerStatistics BuildLookupTableStatistics(const TOpTableLookup& lookup, const NYql::TKikimrTableMetadata& meta,
                                                TRBOContext& ctx, const TColumnLineage& lineage) {
    THashMap<TString, TInfoUnitId> idByColumn;
    for (const auto id : lookup.GetColumns()) {
        if (const auto* entry = lineage.Find(id)) {
            idByColumn.emplace(entry->ColumnName, id);
        }
    }

    auto columnStats = MakeIntrusive<TOptimizerStatistics::TColumnStatMap>();
    if (const auto it = ctx.TypeCtx.ColumnStatisticsByTableName.find(meta.Name); it != ctx.TypeCtx.ColumnStatisticsByTableName.end() && it->second) {
        for (const auto& [column, id] : idByColumn) {
            if (const auto stats = it->second->Data.find(column); stats != it->second->Data.end()) {
                columnStats->Data.emplace(ToString(id), stats->second);
            }
        }
    }

    // The key only describes the output when the lookup outputs all of it
    TVector<TString> keyColumns;
    for (const auto& column : meta.KeyColumnNames) {
        const auto it = idByColumn.find(column);
        if (it == idByColumn.end()) {
            keyColumns.clear();
            break;
        }
        keyColumns.push_back(ToString(it->second));
    }

    const double rows = static_cast<double>(meta.RecordsCount);
    const double columnShare = meta.Columns.empty() ? 1.0
        : std::min(1.0, static_cast<double>(lookup.GetColumns().Size()) / static_cast<double>(meta.Columns.size()));
    TOptimizerStatistics stats(EStatisticsType::BaseTable, rows, lookup.GetColumns().Size(), meta.DataSize * columnShare, 0.0,
                               MakeIntrusive<TOptimizerStatistics::TKeyColumns>(keyColumns), columnStats, EStorageType::RowStorage);
    if (lookup.FetchedRowFilter) {
        auto filterStats = std::make_shared<TOptimizerStatistics>(stats);
        TPredicateSelectivityComputer computer(MakeRboUdfFoldingCheck(ctx.UdfDeterminism), filterStats);
        const double selectivity = computer.Compute(TCoLambda(lookup.FetchedRowFilter->GetLambda()).Body());
        stats.Nrows *= selectivity;
        stats.ByteSize *= selectivity;
        stats.Selectivity = selectivity;
    }
    return stats;
}

} // anonymous namespace

/**
 * Default metadata computation for unary operators
 */
void IUnaryOperator::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    InheritInputMetadata(*this, planProps);
    Props.Metadata->SourceStatsColumns.IntersectWith(GetOutputIUs());
    Props.Metadata->HintRelations.RetainKeys(GetOutputIUs());
}

/**
 * Default statistics and cost computation for unary operators
 */
void IUnaryOperator::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    Props.Statistics = GetInput()->Props.Statistics;
    Props.Cost = GetInput()->Props.Cost;
}

void TOpTableEffect::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    IUnaryOperator::ComputeMetadata(ctx, planProps);

    const auto& table = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, TKqpTable(Table).Path());
    switch (table.Metadata->Kind) {
        case EKikimrTableKind::Datashard:
            Props.Metadata->StorageType = EStorageType::RowStorage;
            break;
        case EKikimrTableKind::Olap:
            Props.Metadata->StorageType = EStorageType::ColumnStorage;
            break;
        default:
            Props.Metadata->StorageType = EStorageType::NA;
            break;
    }
}

void TOpReplicate::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    InheritInputMetadata(*this, planProps);
    if (!Props.StageId) {
        if (IsMaterializedReplicateOutput(*this)) {
            Props.Metadata->ShuffledByColumns.reset();
        } else if (IsReplicatedRead(*GetInput())) {
            // A nested Replicate gathers its input through UnionAll.
            Props.Metadata->ShuffledByColumns.emplace();
        }
    }
    if (IsPrimary()) {
        return;
    }
    const auto& bindings = GetRebindings();
    const auto& inputs = GetInput()->GetOutputIUs();
    const auto rebind = [&](TInfoUnitId id) {
        const auto* output = bindings.Find(id);
        Y_ENSURE(output, "Missing Replicate metadata binding");
        return *output;
    };
    // Producer metadata may mention IDs it does not output (e.g. columns a
    // semi lookup join fetched). Keep only what this output can rebind.
    auto& metadata = *Props.Metadata;
    RebindMetadataKeys(metadata, inputs, rebind);
    TUnorderedIUs sourceStats;
    for (const auto id : metadata.SourceStatsColumns) {
        sourceStats.Add(rebind(id));
    }
    metadata.SourceStatsColumns = std::move(sourceStats);
    // The output is another instance of every relation it reads from.
    auto& lineage = planProps.ColumnLineage;
    THashMap<ui32, ui32> relations;
    const auto rebindRelation = [&](ui32 relation) {
        const auto [it, inserted] = relations.try_emplace(relation);
        if (inserted) {
            it->second = lineage.CopyRelation(relation);
        }
        return it->second;
    };
    TMappedIUs<ui32> hints;
    for (const auto& [id, relation] : metadata.HintRelations.Items()) {
        hints.Add(rebind(id), rebindRelation(relation));
    }
    metadata.HintRelations = std::move(hints);
    for (const auto id : inputs) {
        if (const auto* source = lineage.Find(id)) {
            auto entry = *source;
            entry.Relation = rebindRelation(entry.Relation);
            lineage.Add(rebind(id), std::move(entry));
        }
    }
}

void TOpReplicate::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    Props.Statistics = GetInput()->Props.Statistics;
    Props.Cost = GetInput()->Props.Cost;
}

/***
 * Compute metadata for table lookup
 */
void TOpTableLookup::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    auto path = TKqpTable(Table).Path();
    const auto& tableData = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, path.Value());

    Props.Metadata = TRBOMetadata();
    if (IsJoin()) {
        InheritInputMetadata(*this, planProps);
    } else if (Props.StageId) {
        Props.Metadata->ShuffledByColumns = GetInputShuffling(*this, planProps);
    }
    Props.Metadata->ColumnsCount += GetColumns().Size();
    Props.Metadata->StorageType = EStorageType::RowStorage;

    const auto& registry = planProps.InfoUnitRegistry;
    const TString alias = GetColumns().Empty() ? TString{} : registry.Get(*GetColumns().begin()).GetAlias();
    const auto bindings = AddSourceLineage(planProps.ColumnLineage, *Props.Metadata, GetColumns(), registry, path.StringValue(), alias);
    Props.Metadata->SourceStatsColumns.IntersectWith(GetOutputIUs());
    Props.Metadata->HintRelations.RetainKeys(GetOutputIUs());

    if (IsJoin()) {
        Props.Metadata->KeyColumns = {};
        // Prefix lookups may fan out, so the raw stream (including unmatched-row
        // sentinels) must not inherit singleton guarantees from the input.
        Props.Metadata->LogicalCard = Props.Metadata->LogicalCard == ELogicalCardinality::Zero
            ? ELogicalCardinality::Zero : ELogicalCardinality::ZeroOrMore;
        return;
    }

    TOrderedIUs<> keyColumns;
    for (const auto& key : tableData.Metadata->KeyColumnNames) {
        if (const auto it = bindings.find(key); it != bindings.end()) {
            keyColumns.Append(it->second);
        }
    }
    Props.Metadata->KeyColumns = std::move(keyColumns);
}

void TOpIndexLookupJoin::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    IUnaryOperator::ComputeMetadata(ctx, planProps);
    Props.Metadata->LogicalCard = ELogicalCardinality::ZeroOrMore;
}

/***
 * Statistics of an index lookup join: the join of the left rows with the rows of the table the chain of lookups fetches,
 * by the same formula the CBO joins them with, and the cost of the lookups of every left row the CBO chose it by.
 */
void TOpIndexLookupJoin::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    // A lookup join without keys only drops the left rows the lookup below it found nothing for. The lookup join above
    // it, which owns the join keys, has the statistics of the join.
    if (JoinKeys.Items().empty()) {
        IUnaryOperator::ComputeStatistics(ctx, planProps);
        return;
    }

    // From the last hop, which fetches the rows of the right side, to the first, which probes by the join keys
    TVector<TIntrusivePtr<TOpTableLookup>> lookups;
    TIntrusivePtr<IOperator> left = GetInput();
    while (true) {
        if (left->Kind == EOperator::TableLookup && CastOperator<TOpTableLookup>(left)->IsJoin()) {
            lookups.push_back(CastOperator<TOpTableLookup>(left));
            left = lookups.back()->GetInput();
        } else if (left->Kind == EOperator::IndexLookupJoin && CastOperator<TOpIndexLookupJoin>(left)->JoinKeys.Items().empty()) {
            left = CastOperator<TOpIndexLookupJoin>(left)->GetInput();
        } else {
            break;
        }
    }
    if (lookups.empty() || !left->Props.Statistics.has_value()) {
        IUnaryOperator::ComputeStatistics(ctx, planProps);
        return;
    }

    const auto& lineage = planProps.ColumnLineage;
    const auto& rightLookup = *lookups.front();
    const auto& probe = *lookups.back();
    const auto& rightMeta = GetLookupTableMeta(rightLookup, ctx);
    const auto& probeMeta = GetLookupTableMeta(probe, ctx);

    auto leftStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics(*left, lineage, true, ctx.TypeCtx));
    auto rightStats = std::make_shared<TOptimizerStatistics>(BuildLookupTableStatistics(rightLookup, rightMeta, ctx, lineage));

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;
    for (const auto& [leftKey, rightKey, equalNulls] : JoinKeys.Items()) {
        leftJoinKeys.push_back(StatisticsColumn(lineage, leftKey));
        rightJoinKeys.push_back(StatisticsColumn(lineage, rightKey));
        leftJoinKeys.back().EqualNulls = rightJoinKeys.back().EqualNulls = equalNulls;
    }

    TVector<TString> leftAliases;
    TVector<TString> rightAliases;
    TVector<TString> unionOfAliases;
    ComputeAlisesForJoin(left.Get(), lineage, leftAliases, rightAliases, unionOfAliases);

    auto hints = ctx.KqpCtx.GetOptimizerHints();
    leftStats = ApplyRowsHints(leftStats, leftAliases, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightAliases, *hints.CardinalityHints);
    leftStats = ApplyBytesHints(leftStats, leftAliases, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightAliases, *hints.BytesHints);

    auto CBOStats = ctx.CBOCtx.ComputeJoinStatsV2(*leftStats,
        *rightStats,
        leftJoinKeys,
        rightJoinKeys,
        EJoinAlgoType::LookupJoin,
        ConvertToJoinKind(JoinKind),
        FindCardHint(unionOfAliases, *hints.CardinalityHints),
        false,
        false,
        FindCardHint(unionOfAliases, *hints.BytesHints));

    Props.Statistics = TRBOStatistics();
    Props.Statistics->EBytes = CBOStats.ByteSize;
    Props.Statistics->ERows = CBOStats.Nrows;
    Props.Statistics->Selectivity = CBOStats.Selectivity;
    Props.Cost = CBOStats.Cost;

    // The join estimate is bounded by left * right rows, so an empty right side would give 0, but a left join emits
    // every left row, and a left only join emits all of them when nothing matches
    if (JoinKind == "Left" || (JoinKind == "LeftOnly" && rightStats->Nrows == 0)) {
        Props.Statistics->ERows = std::max(Props.Statistics->ERows, leftStats->Nrows);
        Props.Statistics->EBytes = std::max(Props.Statistics->EBytes, leftStats->ByteSize);
    }

    // As in the CBO, a cost-based lookup join costs the lookups of its left rows instead of reading the right side
    if (IsCostBasedLookupJoinSelectionEnabled(ctx.KqpCtx)) {
        const size_t prefixLen = probe.LookupKeys.Items().size() + (probe.Prefix ? probe.Prefix->Columns.size() : 0);
        const double lookupsPerLeftRow = probe.Prefix && probe.Prefix->ExpectedMaxPoints ? static_cast<double>(*probe.Prefix->ExpectedMaxPoints) : 1.0;
        const double costPerLeftRow = EstimateLookupCostPerLeftRow(probeMeta, GetMainTableMeta(probeMeta, ctx), lookups.size() == 1,
                                                                   prefixLen, lookupsPerLeftRow, &ctx.TypeCtx,
                                                                   probe.Prefix ? probe.Prefix->Columns.size() : 0,
                                                                   probe.Prefix ? probe.Prefix->Selectivity : Nothing());
        Props.Cost = EstimateLookupJoinCost(ctx.CBOCtx, *leftStats, *rightStats, CBOStats.Nrows, CBOStats.ByteSize, costPerLeftRow);
    }
}

/***
 * Compute metadata for empty source
 */
void TOpEmptySource::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    Props.Metadata = TRBOMetadata();
    // No input supplies one empty struct. A typed List with only its type supplies no rows.
    if (!Input) {
        Props.Metadata->LogicalCard = ELogicalCardinality::One;
    } else if (Input->IsCallable("List") && Input->ChildrenSize() == 1) {
        Props.Metadata->LogicalCard = ELogicalCardinality::Zero;
    }
}

/***
 * Compute costs and statistics for empty source
 */
void TOpEmptySource::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    Props.Statistics = TRBOStatistics();
    const bool empty = Props.Metadata->LogicalCard == ELogicalCardinality::Zero;
    Props.Statistics->ERows = empty ? 0.0 : 1.0;
    Props.Statistics->EBytes = empty ? 0.0 : 1.0;
    Props.Cost = 0.0;
}

/***
 * Compute metadata for source operator
 * This method also fetches Nrows and ByteSize statistics
 */
void TOpRead::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Props.Metadata = TRBOMetadata();
    Props.Metadata->ColumnsCount = GetColumns().Size();

    auto readTable = TKqpTable(TableCallable);
    if (readTable.PathId() == "") {
        // The CTAS table does not exist yet. Only the output columns are known.
        return;
    }

    auto path = readTable.Path();
    const auto& tableData = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, path.Value());
    const auto bindings = AddSourceLineage(planProps.ColumnLineage, *Props.Metadata, GetColumns(), planProps.InfoUnitRegistry, path.StringValue(), Alias);
    Props.Metadata->KeyColumns = ResolveStorageColumns(tableData.Metadata->KeyColumnNames, bindings).value_or(TOrderedIUs<>{});

    EStorageType storageType = EStorageType::NA;
    switch (tableData.Metadata->Kind) {
        case EKikimrTableKind::Datashard:
            storageType = EStorageType::RowStorage;
            break;
        case EKikimrTableKind::Olap:
            storageType = EStorageType::ColumnStorage;
            break;
        default:
            break;
    }
    Props.Metadata->StorageType = storageType;

    if (storageType == EStorageType::ColumnStorage) {
        Props.Metadata->ShuffledByColumns = ResolveStorageColumns(tableData.Metadata->PartitionedByColumns, bindings);
    }

    YQL_CLOG(TRACE, CoreDq) << "Inferred metadata for table: " << path.Value();
}

/***
 * Add cost and statistics info for read operator
 */
void TOpRead::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    auto readTable = TKqpTable(TableCallable);
    if (readTable.PathId() == "") {
        Props.Statistics.reset();
        Props.Cost.reset();
        return;
    }

    auto path = readTable.Path();
    const auto& tableData = ctx.KqpCtx.Tables->ExistingTable(ctx.KqpCtx.Cluster, path.Value());

    Props.Statistics = TRBOStatistics();
    Props.Statistics->ERows = tableData.Metadata->RecordsCount;
    Props.Statistics->EBytes = tableData.Metadata->DataSize;
    if (Props.Statistics->ERows == 0 || Props.Statistics->EBytes == 0) {
        Props.Statistics->ERows = 1000;
        Props.Statistics->EBytes = 100000;
    }
    Props.Cost = 0.0; // Cost remains zero regardless of read type

    auto overrideStats = ctx.KqpCtx.GetOverrideStatistics();
    if (overrideStats) {
        auto dbStats = overrideStats->GetMapSafe();
        if (auto it = dbStats.find(path.Value()); it != dbStats.end()) {
            auto tableStats = it->second.GetMapSafe();
            if (auto nrows = tableStats.find("n_rows"); nrows != tableStats.end()) {
                Props.Statistics->ERows = nrows->second.GetDoubleSafe();
            }
            if (auto byteSize = tableStats.find("byte_size"); byteSize != tableStats.end()) {
                Props.Statistics->EBytes = byteSize->second.GetDoubleSafe();
            }
        }
    }

    auto hints = ctx.KqpCtx.GetOptimizerHints();
    auto hintCandidates = BuildTableHintCandidates(Alias, path.StringValue());
    if (hints.CardinalityHints) {
        ApplySingleLabelHint(*hints.CardinalityHints, hintCandidates, Props.Statistics->ERows);
    }
    if (hints.BytesHints) {
        ApplySingleLabelHint(*hints.BytesHints, hintCandidates, Props.Statistics->EBytes);
    }

    const auto totalColumns = tableData.Metadata->Columns.size();
    const auto readColumns = GetColumns().Size();
    if (totalColumns > 0 && readColumns < totalColumns) {
        // A read of no columns still returns a row per record, e.g. for COUNT(*)
        Props.Statistics->EBytes = readColumns == 0
            ? Props.Statistics->ERows * 8.0
            : Props.Statistics->EBytes * static_cast<double>(readColumns) / static_cast<double>(totalColumns);
    }

    // Overwrite with selectivity for successfully pushed-down filters within the read operator.
    if (OriginalPredicate.has_value()) {
        auto inputStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics(*this, planProps.ColumnLineage, true, ctx.TypeCtx));
        auto lambda = TCoLambda(OriginalPredicate->Node);
        TPredicateSelectivityComputer computer(MakeRboUdfFoldingCheck(ctx.UdfDeterminism), inputStats);
        const double selectivity = computer.Compute(lambda.Body());

        Props.Statistics->EBytes *= selectivity;
        Props.Statistics->ERows *= selectivity;
        Props.Statistics->Selectivity *= selectivity;
    }
}

/**
 * Compute metadata for Filter
 */
void TOpFilter::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    InheritInputMetadata(*this, planProps);
    auto newCard = Props.Metadata->LogicalCard;

    switch( Props.Metadata->LogicalCard) {
        case ELogicalCardinality::OneOrMore:
            newCard = ELogicalCardinality::ZeroOrMore;
            break;
        case ELogicalCardinality::One:
        case ELogicalCardinality::ZeroOrOne:
            newCard = ELogicalCardinality::ZeroOrOne;
            break;
        default:
            break;
    }

    Props.Metadata->LogicalCard = newCard;
}

/**
 * Compute statistics and costs for Filter
 */
void TOpFilter::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    if (!GetInput()->Props.Statistics.has_value()) {
        return;
    }

    Props.Statistics = GetInput()->Props.Statistics;
    Props.Cost = GetInput()->Props.Cost;

    if (PartiallyPushedDown) {
        return;
    }

    auto inputStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics((*GetInput()), planProps.ColumnLineage, true, ctx.TypeCtx));
    auto lambda = TCoLambda(FilterExpr.Node);
    TPredicateSelectivityComputer computer(MakeRboUdfFoldingCheck(ctx.UdfDeterminism), inputStats);
    const double selectivity = computer.Compute(lambda.Body());

    // Cost is not changed in the case of separate Filter over Join
    Props.Statistics->EBytes *= selectivity;
    Props.Statistics->ERows *= selectivity;
    Props.Statistics->Selectivity *= selectivity;
}

/**
 * Compute metadata for map operator. 
 */
void TOpMap::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    const auto& inputMetadata = *GetInput()->Props.Metadata;
    Props.Metadata = TRBOMetadata();

    Props.Metadata->Type = inputMetadata.Type;
    Props.Metadata->LogicalCard = inputMetadata.LogicalCard;
    Props.Metadata->StorageType = inputMetadata.StorageType;
    Props.Metadata->ColumnsCount = GetOutputIUs().Size();
    // A Map appends columns and preserves the input partitioning.
    Props.Metadata->KeyColumns = inputMetadata.KeyColumns;
    Props.Metadata->KeyWithEquivalents = inputMetadata.KeyWithEquivalents;
    Props.Metadata->ShuffledByColumns = GetInputShuffling(*this, planProps);
    Props.Metadata->SourceStatsColumns = inputMetadata.SourceStatsColumns;
    Props.Metadata->HintRelations = inputMetadata.HintRelations;

    // A copy has the lineage of its source
    auto& lineage = planProps.ColumnLineage;
    for (const auto& [id, element] : MapElements.Items()) {
        if (element.IsColumnAccess()) {
            const auto input = element.GetColumnAccess();
            if (inputMetadata.SourceStatsColumns.Contains(input)) {
                Props.Metadata->SourceStatsColumns.Add(id);
            }
            if (const auto* relation = inputMetadata.HintRelations.Find(input)) {
                Props.Metadata->HintRelations.Add(id, *relation);
            }
            if (const auto* source = lineage.Find(element.GetColumnAccess())) {
                lineage.Add(id, *source);
            }
        }
    }
}

/**
 * Compute costs and statistics for map operator
 * We only modify ByteSize based on old and new number of columns
 */
void TOpMap::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    if (!GetInput()->Props.Statistics.has_value()) {
        return;
    }

    Props.Statistics = GetInput()->Props.Statistics;
    Props.Cost = GetInput()->Props.Cost;

    const auto inputColumnsCount = GetInput()->Props.Metadata->ColumnsCount;
    if (Props.Metadata->ColumnsCount != inputColumnsCount) {
        double inputDataSize = Props.Statistics->EBytes;
        if (inputColumnsCount != 0) {
            Props.Statistics->EBytes = inputDataSize * Props.Metadata->ColumnsCount / (double)inputColumnsCount;
        }
        // Input may have 0 columns (e.g. EmptySource), in such case the data size depends on the number of records
        // and the number of columns in the output. We just assume each column contains 8 bytes
        else {
            Props.Statistics->EBytes = Props.Statistics->ERows * Props.Metadata->ColumnsCount * 8;
        }
    }
}

/**
 * Compute metadata for aggregare operator
 */
void TOpAggregate::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    const auto& inputMetadata = *GetInput()->Props.Metadata;

    Props.Metadata = TRBOMetadata();

    Props.Metadata->StorageType = inputMetadata.StorageType;
    // Only a complete scalar aggregate emits a default row on empty input.
    // Intermediate aggregation may emit partial states on several partitions;
    // like grouped aggregation it preserves emptiness and singleton bounds.
    Props.Metadata->LogicalCard = KeyColumns.Items().empty() && GetAggregationPhase() != EOpPhase::Intermediate
        ? ELogicalCardinality::One : inputMetadata.LogicalCard;
    Props.Metadata->Type = EStatisticsType::BaseTable;

    const auto& outputIUs = GetOutputIUs();
    // If the aggregate just adds more columns to existing key columns, use original key columns
    if (DistinctAll) {
        Props.Metadata->KeyColumns = TOrderedIUs<>(outputIUs.begin(), outputIUs.end());
    } else if (IsTrivialDistinct()) {
        // Like DistinctAll: the whole grouping tuple is unique, even when the
        // input has no known key.
        Props.Metadata->KeyColumns = KeyColumns;
    } else if (inputMetadata.KeyColumns.Unordered().IsSubsetOf(KeyColumns.Unordered()))
    {
        Props.Metadata->KeyColumns = inputMetadata.KeyColumns;
    } else {
        Props.Metadata->KeyColumns = KeyColumns;
    }
    Props.Metadata->ColumnsCount = outputIUs.Size();

    auto& shuffledBy = Props.Metadata->ShuffledByColumns;
    if (Props.StageId) {
        shuffledBy = GetAggregatePreservedShuffling(*this, GetInputShuffling(*this, planProps));
    } else {
        shuffledBy = GetAggregatePreservedShuffling(*this, ctx);
        if (!shuffledBy && GetAggregationPhase() != EOpPhase::Intermediate) {
            // Complete aggregates shuffle by the grouping keys or gather for a scalar result.
            shuffledBy = GetAggregateOutputShuffle(*this);
        }
    }

    // Aggregate acts like a source for the columns it computes. Grouping keys
    // pass through under their input IDs and keep their input lineage.
    TString alias = "_aggregate";
    const auto relation = planProps.ColumnLineage.AddRelation(alias);
    // Statistical and hint boundaries are independent of the keys' SSA IDs.
    for (const auto id : outputIUs) {
        Props.Metadata->HintRelations.Add(id, relation);
    }
    for (const auto id : Aggregations.Keys()) {
        planProps.ColumnLineage.Add(id, TColumnLineageEntry{.SourceAlias = alias, .ColumnName = ::ToString(id), .Relation = relation});
    }
}

void TOpWindow::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    IUnaryOperator::ComputeMetadata(ctx, planProps);
    if (!Props.StageId) {
        // Stage assignment shuffles by the partition keys or gathers a single partition.
        Props.Metadata->ShuffledByColumns = GetPartitionKeys();
    }
}

void TOpGroupingSets::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    InheritInputMetadata(*this, planProps);
    auto& metadata = *Props.Metadata;
    // The child aggregate defines the branches; its output is not the input
    // stream consumed by those branches. Sum their bounds over the source.
    const auto& aggregate = CastOperator<TOpAggregate>(*GetInput());
    const auto sourceCard = aggregate.GetInput()->Props.Metadata->LogicalCard;
    TCardinalityBounds bounds{0, 0};
    for (const auto& keys : GetGroupingSets()) {
        const auto branch = TCardinalityBounds::From(keys.Empty() && aggregate.GetAggregationPhase() != EOpPhase::Intermediate
            ? ELogicalCardinality::One : sourceCard);
        bounds.Lower = Max(bounds.Lower, branch.Lower);
        bounds.Upper = bounds.Upper && branch.Upper
            ? std::optional<ui64>{*bounds.Upper + *branch.Upper} : std::nullopt;
    }
    metadata.LogicalCard = bounds.ToCardinality();
    TMappedIUs<TInfoUnitId> outputs;
    for (const auto output : Columns.Keys()) {
        const auto input = *Columns.Find(output);
        if (!outputs.Find(input)) {
            outputs.Add(input, output);
        }
    }
    RebindMetadataKeys(metadata, outputs.Keys(), [&](TInfoUnitId id) { return *outputs.Find(id); });
    metadata.SourceStatsColumns.Clear();
    metadata.HintRelations.Clear();
    const auto& inputMetadata = *GetInput()->Props.Metadata;
    auto& lineage = planProps.ColumnLineage;
    for (const auto& [output, input] : Columns.Items()) {
        if (inputMetadata.SourceStatsColumns.Contains(input)) {
            metadata.SourceStatsColumns.Add(output);
        }
        if (const auto* relation = inputMetadata.HintRelations.Find(input)) {
            metadata.HintRelations.Add(output, *relation);
        }
        if (const auto* source = lineage.Find(input)) {
            lineage.Add(output, *source);
        }
    }
    metadata.ColumnsCount = GetOutputIUs().Size();
}

/**
 * Compute cost and statistics for aggregate
 * TODO: Estimate grouped cardinality and aggregation cost.
 */
void TOpAggregate::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    if (!GetInput()->Props.Statistics.has_value()) {
        return;
    }

    Props.Statistics = GetInput()->Props.Statistics;
    Props.Cost = GetInput()->Props.Cost;

    switch (Props.Metadata->LogicalCard) {
        case ELogicalCardinality::Zero:
            Props.Statistics->ERows = 0;
            break;
        case ELogicalCardinality::ZeroOrOne:
            Props.Statistics->ERows = Min(Props.Statistics->ERows, 1.0);
            break;
        case ELogicalCardinality::One:
            Props.Statistics->ERows = 1;
            break;
        default:
            break;
    }

    const auto& inputStats = *GetInput()->Props.Statistics;
    const auto inputColumnsCount = GetInput()->Props.Metadata->ColumnsCount;
    // Estimate output width from the input, as before. Empty or zero-column
    // inputs have no usable average width, but a global aggregate still emits
    // a row; use the same eight-byte-per-column fallback as Map.
    double outputRowSize = Props.Metadata->ColumnsCount * 8.0;
    if (inputStats.ERows > 0 && inputColumnsCount > 0) {
        outputRowSize = inputStats.EBytes / inputStats.ERows * Props.Metadata->ColumnsCount / inputColumnsCount;
    }
    Props.Statistics->EBytes = outputRowSize * Props.Statistics->ERows;
}

void TOpJoin::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Props.Metadata = TRBOMetadata();

    // FIXME: Compute decent logical cardinality
    Props.Metadata->LogicalCard = ELogicalCardinality::ZeroOrMore;
    
    auto leftStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics((*GetLeftInput()), planProps.ColumnLineage, false, ctx.TypeCtx));
    auto rightStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics((*GetRightInput()), planProps.ColumnLineage, false, ctx.TypeCtx));

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;

    for (const auto& [leftKey, rightKey, equalNulls] : GetAllKeys()) {
        leftJoinKeys.push_back(StatisticsColumn(planProps.ColumnLineage, leftKey));
        rightJoinKeys.push_back(StatisticsColumn(planProps.ColumnLineage, rightKey));
        leftJoinKeys.back().EqualNulls = rightJoinKeys.back().EqualNulls = equalNulls;
    }

    TVector<TString> leftAliases;
    TVector<TString> rightAliases;
    TVector<TString> unionOfAliases;
    ComputeAlisesForJoin(GetLeftInput().Get(), planProps.ColumnLineage, leftAliases, rightAliases, unionOfAliases);
    
    auto hints = ctx.KqpCtx.GetOptimizerHints();
    auto CBOStats = ctx.CBOCtx.ComputeJoinStatsV2(*leftStats, 
        *rightStats, 
        leftJoinKeys, 
        rightJoinKeys,
        Props.JoinAlgo.value_or(EJoinAlgoType::Undefined),
        IsMarkJoin() ? EJoinKind::LeftSemi : ConvertToJoinKind(JoinKind),
        FindCardHint(unionOfAliases, *hints.CardinalityHints),
        false,
        false,
        FindCardHint(unionOfAliases, *hints.BytesHints));

    // A mark join adds only the mark to the left columns.
    Props.Metadata->ColumnsCount = GetLeftInput()->Props.Metadata->ColumnsCount
        + (IsMarkJoin() ? 1 : GetRightInput()->Props.Metadata->ColumnsCount);
    Props.Metadata->StorageType = CBOStats.StorageType;
    Props.Metadata->Type = CBOStats.Type;

    Props.Metadata->KeyColumns = ComputeKeysAfterJoin(this);
    if (CBOStats.KeyColumns && !CBOStats.KeyColumns->Equivalents.empty()) {
        Props.Metadata->KeyWithEquivalents = std::move(CBOStats.KeyColumns);
    }
    const auto& outputs = GetOutputIUs();
    for (const auto* input : GetChildren()) {
        Props.Metadata->SourceStatsColumns.UnionWith(input->Props.Metadata->SourceStatsColumns);
        for (const auto& [id, relation] : input->Props.Metadata->HintRelations.Items()) {
            if (outputs.Contains(id)) {
                Props.Metadata->HintRelations.Add(id, relation);
            }
        }
    }
    Props.Metadata->SourceStatsColumns.IntersectWith(outputs);

    if (Props.StageId && TrySetCommonMapShuffle(*this, planProps)) {
        return;
    }

    // Unmatched rows from different tasks can all have NULLs in the opposite
    // side's keys. Neither side alone partitions a full or exclusion join.
    if (JoinKind == "Full" || JoinKind == "Exclusion") {
        return;
    }

    const bool rightSided = JoinKind == "Right" || JoinKind == "RightSemi" || JoinKind == "RightOnly";
    if (Props.StageId) {
        Props.Metadata->ShuffledByColumns = GetInputShuffling(*this, planProps, rightSided ? 1 : 0);
        return;
    }

    const auto joinAlgo = GetPhysicalJoinAlgo(*this, ctx);
    if (joinAlgo == EJoinAlgoType::MapJoin || JoinKind == "Cross" ||
        (JoinKeys.Items().empty() && (IsMarkJoin() || CanUseBlockHashJoin(*this, ctx)))) {
        // The broadcast right side cannot provide an output partitioning.
        if (!rightSided) {
            Props.Metadata->ShuffledByColumns = GetLeftInput()->Props.Metadata->ShuffledByColumns;
        }
        return;
    }
    if (JoinKeys.Items().empty() || (joinAlgo != EJoinAlgoType::GraceJoin && joinAlgo != EJoinAlgoType::ReverseBlockJoin)) {
        return;
    }

    // Use keys from a side whose rows are never NULL-padded.
    // TODO: Store an ordering ID to retain equivalent keys after a projection.
    auto [left, right] = GetInputPartitioning(*this, ctx.KqpCtx.Config->GetEnableShuffleElimination());
    Props.Metadata->ShuffledByColumns = std::move(rightSided ? right : left);
}

double EstimateJoinFilterSelectivity(const TExprNode::TPtr& predicate) {
    // Columns on opposite sides have no single base-table distribution.
    // Use the predicate estimator's defaults for comparisons across inputs.
    return TPredicateSelectivityComputer(nullptr).Compute(TExprBase(predicate));
}

void TOpJoin::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    if (!GetLeftInput()->Props.Statistics.has_value() || !GetRightInput()->Props.Statistics.has_value()) {
        return;
    }

    auto leftStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics((*GetLeftInput()), planProps.ColumnLineage, true, ctx.TypeCtx));
    auto rightStats = std::make_shared<TOptimizerStatistics>(BuildOptimizerStatistics((*GetRightInput()), planProps.ColumnLineage, true, ctx.TypeCtx));

    TVector<TString> leftAliases;
    TVector<TString> rightAliases;
    TVector<TString> unionOfAliases;
    ComputeAlisesForJoin(GetLeftInput().Get(), planProps.ColumnLineage, leftAliases, rightAliases, unionOfAliases);

    auto hints = ctx.KqpCtx.GetOptimizerHints();

    leftStats = ApplyRowsHints(leftStats, leftAliases, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightAliases, *hints.CardinalityHints);

    leftStats = ApplyBytesHints(leftStats, leftAliases, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightAliases, *hints.BytesHints);

    Props.Cost.reset();
    if (IsMarkJoin()) {
        // Every left row comes out once, with one more byte for the mark.
        Props.Statistics = GetLeftInput()->Props.Statistics;
        Props.Statistics->EBytes += Props.Statistics->ERows;
        if (Props.JoinAlgo) {
            Props.Cost = ctx.CBOCtx.ComputeTotalJoinCost(*leftStats, *rightStats,
                Props.Statistics->ERows, Props.Statistics->EBytes, *Props.JoinAlgo);
        }
        return;
    }

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;
    for (const auto& [leftKey, rightKey, equalNulls] : GetAllKeys()) {
        leftJoinKeys.push_back(StatisticsColumn(planProps.ColumnLineage, leftKey));
        rightJoinKeys.push_back(StatisticsColumn(planProps.ColumnLineage, rightKey));
        leftJoinKeys.back().EqualNulls = rightJoinKeys.back().EqualNulls = equalNulls;
    }

    const bool filtered = !JoinFilters.empty() && (JoinKind == "Inner" || JoinKind == "Cross");
    auto* rowsHint = FindCardHint(unionOfAliases, *hints.CardinalityHints);
    auto* bytesHint = FindCardHint(unionOfAliases, *hints.BytesHints);
    auto CBOStats = ctx.CBOCtx.ComputeJoinStatsV2(*leftStats,
        *rightStats,
        leftJoinKeys,
        rightJoinKeys,
        Props.JoinAlgo.has_value() ? *Props.JoinAlgo : NKqp::EJoinAlgoType::Undefined,
        filtered && leftJoinKeys.empty() ? Cross : ConvertToJoinKind(JoinKind),
        filtered ? nullptr : rowsHint,
        false,
        false,
        filtered ? nullptr : bytesHint);

    // As in the search, charge for candidate pairs and expose accepted
    // rows to the parent. A cardinality hint describes the final result.
    if (filtered) {
        for (const auto& predicate : JoinFilters) {
            const auto selectivity = EstimateJoinFilterSelectivity(predicate.GetExpressionBody());
            CBOStats.Nrows *= selectivity;
            CBOStats.ByteSize *= selectivity;
            CBOStats.Selectivity *= selectivity;
        }
        if (rowsHint) {
            CBOStats.Nrows = rowsHint->ApplyHint(CBOStats.Nrows);
        }
        if (bytesHint) {
            CBOStats.ByteSize = bytesHint->ApplyHint(CBOStats.ByteSize);
        }
    }

    Props.Statistics.emplace();
    Props.Statistics->EBytes = CBOStats.ByteSize;
    Props.Statistics->ERows = CBOStats.Nrows;
    Props.Statistics->Selectivity = CBOStats.Selectivity;

    if (Props.JoinAlgo.has_value()) {
        Props.Cost = CBOStats.Cost;
    }
}

// It does not have runtime support, it could be eliminated or we will rewrite it into cross join.
void TOpDependentJoin::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    Props.Metadata = TRBOMetadata();
    Props.Metadata->LogicalCard = ELogicalCardinality::ZeroOrMore;
    Props.Metadata->ColumnsCount = GetOutputIUs().Size();
}

void TOpDependentJoin::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    if (!GetDomain()->Props.Statistics.has_value() || !GetInput()->Props.Statistics.has_value()) {
        return;
    }

    Props.Statistics = TRBOStatistics();
    // Just a workaround, we do not have runtime support anyway.
    Props.Statistics->ERows = GetDomain()->Props.Statistics->ERows * GetInput()->Props.Statistics->ERows;
    Props.Statistics->EBytes = GetDomain()->Props.Statistics->EBytes + GetInput()->Props.Statistics->EBytes;
    Props.Cost = std::nullopt;
}

void TOpUnionAll::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    Props.Metadata = TRBOMetadata();
    Props.Metadata->ColumnsCount = GetOutputIUs().Size();

    // Before assignment, predict the connections chosen by AssignStages.
    // Once assigned, inspect the actual connections on each branch.
    if (Props.StageId) {
        if (TrySetCommonMapShuffle(*this, planProps)) {
            return;
        }
        for (ui32 i = 0; i < GetChildCount(); ++i) {
            if (GetInputShuffling(*this, planProps, i) != TOrderedIUs<>{}) {
                return;
            }
        }
    } else if (ctx.KqpCtx.Config->GetEnableParallelUnionAllConnectionsForExtend()) {
        return;
    }
    Props.Metadata->ShuffledByColumns.emplace();
}

void TOpUnionAll::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    Y_UNUSED(ctx);
    Y_UNUSED(planProps);
    for (const auto& input : GetChildren()) {
        if (!input->Props.Statistics.has_value()) {
            return;
        }
    }

    Props.Statistics = TRBOStatistics();

    double cost = 0.0;
    bool allInputsHaveCost = true;
    for (const auto& input : GetChildren()) {
        Props.Statistics->EBytes += input->Props.Statistics->EBytes;
        Props.Statistics->ERows += input->Props.Statistics->ERows;
        if (input->Props.Cost.has_value()) {
            cost += *input->Props.Cost;
        } else {
            allInputsHaveCost = false;
        }
    }

    if (allInputsHaveCost) {
        Props.Cost = cost;
    } else {
        Props.Cost = std::nullopt;
    }
}

void TOpLimit::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    IUnaryOperator::ComputeMetadata(ctx, planProps);
    // Expect a gather for a global limit until its physical input is known.
    if (!Props.StageId && GetLimitPhase() != EOpPhase::Intermediate) {
        Props.Metadata->ShuffledByColumns.emplace();
    }
    Props.Metadata->LogicalCard = LimitCardinality(Props.Metadata->LogicalCard, GetLimitCond(), GetOffsetCond(), GetLimitPhase());
}

void TOpSort::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    IUnaryOperator::ComputeMetadata(ctx, planProps);
    if (!Props.StageId && GetSortPhase() != EOpPhase::Intermediate) {
        Props.Metadata->ShuffledByColumns.emplace();
    }
    if (LimitCond) {
        Props.Metadata->LogicalCard = LimitCardinality(Props.Metadata->LogicalCard, *LimitCond, std::nullopt, GetSortPhase());
    }
}

void TOpCBOTree::ComputeMetadata(TRBOContext& ctx, TPlanProps& planProps) {
    for (auto op: TreeNodes) {
        op->ComputeMetadata(ctx, planProps);
    }

    Props.Metadata = TreeRoot->Props.Metadata;
}

void TOpCBOTree::ComputeStatistics(TRBOContext& ctx, TPlanProps& planProps) {
    for (auto op: TreeNodes) {
        op->ComputeStatistics(ctx, planProps);
    }

    Props.Statistics = TreeRoot->Props.Statistics;
    Props.Cost = TreeRoot->Props.Cost;
}

void TOpRoot::ComputePlanMetadata(TRBOContext& ctx) {
    PlanProps.ColumnLineage.Clear();
    for (const auto& it : *this) {
        it.Current->ComputeMetadata(ctx, PlanProps);
        const auto& metadata = *it.Current->Props.Metadata;
        const auto& outputs = it.Current->GetOutputIUs();
        Y_ENSURE(metadata.SourceStatsColumns.IsSubsetOf(outputs));
        Y_ENSURE(metadata.HintRelations.Keys().IsSubsetOf(outputs));
    }
}

void TOpRoot::ComputePlanStatistics(TRBOContext& ctx) {
    for (const auto& it : *this) {
        it.Current->ComputeStatistics(ctx, PlanProps);
    }
}

} // namespace NKikimr::NKqp
