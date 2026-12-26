#include "kqp_rules_include.h"

#include <ydb/core/kqp/opt/physical/kqp_opt_phy_rules.h>

namespace NKikimr {
namespace NKqp {

namespace {

// Check that sort is a last operator in the stage.
bool IsLastOpInStage(const TIntrusivePtr<TOpSort>& sort) {
    const auto& parents = sort->Parents;
    if (parents.empty()) {
        return true;
    }
    if (parents.size() > 1) {
        return false;
    }
    const auto parent = parents.front().first;
    if (!parent) {
        return false;
    }

    return parent->Props.StageId != sort->Props.StageId;
}

// We want to match pattern: stage(sort<-map<-read). A row read can be in its own stage.
bool CanPropagateSortOverMap(const TIntrusivePtr<TOpSort>& sort, const TIntrusivePtr<IOperator>& input) {
    const auto kind = input->GetKind();
    if (kind != EOperator::Map || !IsLastOpInStage(sort)) {
        return false;
    }
    const auto map = CastOperator<TOpMap>(input);
    const auto mapInput = map->GetInput();
    const auto sortStageId = *sort->Props.StageId;
    const auto mapStageId = *map->Props.StageId;

    // Make sure we have only sort, map and source in the stage.
    if ((sortStageId != mapStageId) || (mapInput->GetKind() != EOperator::Source)) {
        return false;
    }
    if (*mapInput->Props.StageId != mapStageId && CastOperator<TOpRead>(mapInput)->GetTableStorageType() != NYql::EStorageType::RowStorage) {
        return false;
    }

    // Only the sort keys must be copies of input columns. Other map elements are computed after the sort.
    const auto& mapElements = map->GetMapElements();
    const auto& sortElements = sort->GetSortElements().Items();
    return std::all_of(sortElements.begin(), sortElements.end(), [&](const auto& entry) {
        const auto* element = mapElements.Find(entry.first);
        return !element || element->IsColumnAccess();
    });
}

bool IsSuitableToPropagateTopSortThroughStage(const TIntrusivePtr<IOperator>& input, TExprContext& ctx) {
    if (input->GetKind() != EOperator::Sort) {
        return false;
    }

    const auto sort = CastOperator<TOpSort>(input);
    for (const auto& [column, order] : sort->GetSortElements().Items()) {
        const auto* sortColumnType = sort->GetIUType(column, ctx);
        if (!sortColumnType || RemoveOptionalType(sortColumnType)->GetKind() == ETypeAnnotationKind::Pg) {
            return false;
        }
    }

    return sort->GetSortPhase() != EOpPhase::Final;
}

TIntrusivePtr<IOperator> EmitFinalAndIntermediateOperators(const TIntrusivePtr<TOpSort>& sort) {
    const auto pos = sort->Pos;
    const auto props = sort->Props;
    const auto sortElements = sort->GetSortElements();
    const auto limitCond = sort->LimitCond;
    const auto newSort = MakeIntrusive<TOpSort>(sort->GetInput(), pos, props, sortElements, limitCond, EOpPhase::Intermediate);
    newSort->InputOrdered = sort->InputOrdered;
    // If we have a limit we emit sort -> limit.
    if (limitCond.has_value()) {
        auto finalProps = props;
        finalProps.StageInputEdges.clear();
        return MakeIntrusive<TOpLimit>(newSort, pos, finalProps, *limitCond, EOpPhase::Final);
    }
    return newSort;
}

bool CanPropagateOverConnection(const IOperator& input, const TOpSort& sort, const TPlanProps& props) {
    auto* edge = props.StageGraph.FindUniqueEdge(props.GetStage(input), props.GetStage(sort));
    return edge && IsConnection<TUnionAllConnection>(edge->Connection());
}

TIntrusivePtr<IOperator> MaybePushToStageAndUpdateConnection(TIntrusivePtr<TOpSort>& sort, const TIntrusivePtr<IOperator>& input, TExprContext& ctx,
                                                             TPlanProps& planProps) {
    Y_UNUSED(ctx);

    const auto prevStageId = *(input->Props.StageId);
    const auto currentStageId = *(sort->Props.StageId);
    if (!CanPropagateOverConnection(*input, *sort, planProps)) {
        return sort;
    }

    auto* edge = planProps.GetStageInputEdge(*sort, 0);
    Y_ENSURE(edge, "Sort has no stage input");
    edge->ReplaceConnection(MakeIntrusive<TMergeConnection>(sort->GetSortElements(), edge->OutputIndex()));
    const auto inputBindings = sort->Props.StageInputEdges;
    // Push to stage.
    sort->Props.StageId = prevStageId;
    sort->Props.StageInputEdges.clear();
    const auto newSort = MakeIntrusive<TOpSort>(input, sort->Pos, sort->Props, sort->GetSortElements(), sort->LimitCond, EOpPhase::Intermediate);
    newSort->InputOrdered = sort->InputOrdered;
    // Is sort is a last op we need a map to eliminate a situation with empty stage.
    if (!IsLastOpInStage(sort)) {
        return newSort;
    }
    auto props = sort->Props;
    props.StageId = currentStageId;
    props.StageInputEdges = inputBindings;
    return MakeIntrusive<TOpMap>(newSort, sort->Pos, props, TMapIUs{});
}

void MaybeUpdateSortElements(TSortIUs& sortElements, const TMapIUs& mapElements) {
    for (size_t i = 0; i < sortElements.Items().size(); ++i) {
        const auto [column, order] = sortElements.Items()[i];
        if (const auto* element = mapElements.Find(column)) {
            Y_ENSURE(element->IsColumnAccess());
            sortElements.ReplaceAt(i, element->GetColumnAccess(), order);
        }
    }
}

bool CanPushSortToOlapRead(const TIntrusivePtr<TOpSort>& sort, const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, const TInfoUnitRegistry& registry, ui32& sortDirection) {
    if (input->GetKind() != EOperator::Source) {
        return false;
    }
    const auto& read = CastOperator<TOpRead>(input);
    // If not a columnstore or already set.
    if (read->GetTableStorageType() != NYql::EStorageType::ColumnStorage || read->Limit || !sort->LimitCond.has_value()) {
        return false;
    }

    const auto& sortElements = sort->GetSortElements().Items();
    for (const auto& [column, order] : sortElements) {
        sortDirection |= order.Ascending ? static_cast<ui32>(ESortDir::Asc) : static_cast<ui32>(ESortDir::Desc);
    }

    // All keys should have the same sort direction.
    if (sortDirection != ESortDir::Asc && sortDirection != ESortDir::Desc) {
        return false;
    }

    const auto tablePath = TExprBase(read->GetTable()).Cast<TKqpTable>().Path().StringValue();
    auto& kqpCtx = ctx.KqpCtx;
    auto table = kqpCtx.Tables->EnsureTableExists(kqpCtx.Cluster, tablePath, read->Pos, ctx.ExprCtx);
    if (!table) {
        return false;
    }

    auto metadataPtr = table->Metadata;
    if (!metadataPtr) {
        return false;
    }

    // Try to match pk prefix. The key is unique, so sort columns after the full key cannot change the order.
    const auto& keyColumns = metadataPtr->KeyColumnNames;
    const auto keyPrefixLen = std::min(keyColumns.size(), sortElements.size());
    for (size_t i = 0; i < keyPrefixLen; ++i) {
        if (keyColumns[i] != registry.Get(sortElements[i].first).GetColumnName()) {
            return false;
        }
    }

    return true;
}

TIntrusivePtr<IOperator> TryReadSortedOlap(const TIntrusivePtr<TOpSort>& sort, TRBOContext& ctx, TPlanProps& props) {
    if (!ctx.KqpCtx.Config->OptEnableOlapSortedRead.Get().GetOrElse(false)) {
        return nullptr;
    }
    auto input = sort->GetInput();
    auto order = sort->GetSortElements();
    TVector<TIntrusivePtr<IOperator>> wrappers;
    while (input->Kind == EOperator::Map || input->Kind == EOperator::Filter) {
        if (input->Props.StageId != sort->Props.StageId) {
            return nullptr;
        }
        if (input->Kind == EOperator::Map) {
            const auto& elements = CastOperator<TOpMap>(input)->GetMapElements();
            for (const auto& [column, direction] : order.Items()) {
                Y_UNUSED(direction);
                if (const auto* element = elements.Find(column); element && !element->IsColumnAccess()) {
                    return nullptr;
                }
            }
            MaybeUpdateSortElements(order, elements);
        }
        wrappers.push_back(input);
        input = CastOperator<IUnaryOperator>(input)->GetInput();
    }
    if (input->Kind != EOperator::Source || input->Props.StageId != sort->Props.StageId) {
        return nullptr;
    }
    const auto read = CastOperator<TOpRead>(input);
    if (read->GetTableStorageType() != NYql::EStorageType::ColumnStorage || read->Limit || read->RequireSortedRead) {
        return nullptr;
    }
    const auto tablePath = TKqpTable(read->GetTable()).Path().StringValue();
    const auto table = ctx.KqpCtx.Tables->EnsureTableExists(ctx.KqpCtx.Cluster, tablePath, read->Pos, ctx.ExprCtx);
    if (!table || !table->Metadata) {
        return nullptr;
    }
    const auto& keys = table->Metadata->KeyColumnNames;
    const auto& items = order.Items();
    if (items.empty() || items.size() > keys.size()) {
        return nullptr;
    }
    THashSet<TString> sortColumns;
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& [column, direction] = items[i];
        const auto* type = read->GetIUType(column, ctx.ExprCtx);
        if (props.InfoUnitRegistry.Get(column).GetColumnName() != keys[i] ||
            direction.Ascending != items.front().second.Ascending || !type ||
            (type->GetKind() == ETypeAnnotationKind::Optional && direction.NullsFirst != direction.Ascending)) {
            return nullptr;
        }
        // The embedded OLAP program uses IU IDs as column names.
        sortColumns.insert(ToString(column));
    }
    if (!NOpt::OlapProcessPreservesSorting(read->OlapFilterLambda, sortColumns)) {
        return nullptr;
    }
    // The global order is supplied by the merge installed when moving the sort into this stage.
    const auto edges = props.StageGraph.OutgoingEdges(props.GetStage(*read));
    if (edges.empty() || !AllOf(edges, [](const auto* edge) { return IsConnection<TMergeConnection>(edge->Connection()); })) {
        return nullptr;
    }
    const auto direction = items.front().second.Ascending ? ESortDir::Asc : ESortDir::Desc;
    TIntrusivePtr<IOperator> result = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->StorageType,
        read->TableCallable, read->OlapFilterLambda, nullptr, read->RangeInfo, read->OriginalPredicate,
        direction, read->Props, read->Pos, true);
    for (auto it = wrappers.rbegin(); it != wrappers.rend(); ++it) {
        if ((*it)->Kind == EOperator::Map) {
            const auto map = CastOperator<TOpMap>(*it);
            result = MakeIntrusive<TOpMap>(result, map->Pos, map->Props, map->GetMapElements());
        } else {
            const auto filter = CastOperator<TOpFilter>(*it);
            result = MakeIntrusive<TOpFilter>(result, filter->Pos, filter->Props, filter->GetFilterExpression(), filter->PartiallyPushedDown);
        }
    }
    if (sort->LimitCond) {
        // A local limit must follow every residual filter. The regular limit rule may push it through maps.
        result = MakeIntrusive<TOpLimit>(result, sort->Pos, sort->Props, *sort->LimitCond, EOpPhase::Intermediate);
    }
    return result;
}

// A row read in the stage of the sort, whose rows reach the sort in the key order of the table.
struct TSortedRowRead {
    TIntrusivePtr<TOpRead> Read;
    // The operator whose input is the read: the sort itself, or the lowest filter or map over the read.
    IOperator* ReadConsumer = nullptr;
    bool CanPushLimit = true;
    ESortDir SortDir = ESortDir::None;
};

// As in the old optimizer, a sort by the key over a row read is not needed: each task of the stage reads its
// shards in the key order, the filters and maps over the read keep that order, and the merge connection out of
// the stage merges the tasks.
std::optional<TSortedRowRead> MatchSortedRowRead(const TIntrusivePtr<TOpSort>& sort, TRBOContext& ctx, const TPlanProps& props) {
    if (sort->Parents.size() != 1 || !sort->Parents.front().first) {
        return std::nullopt;
    }
    const auto [parent, childIndex] = sort->Parents.front();
    const auto* edge = props.GetStageInputEdge(*parent, childIndex);
    if (!edge || !IsConnection<TMergeConnection>(edge->Connection())) {
        return std::nullopt;
    }

    // As in the old optimizer, a descending sort is a read in the reverse key order.
    const auto direction = GetKeyReadDirection(sort->GetSortElements());
    if (!direction) {
        return std::nullopt;
    }
    const bool ascending = *direction;
    const auto& sortElements = sort->GetSortElements().Items();

    // Follow the sort keys through the filters and maps of the stage down to the read columns.
    TVector<TInfoUnitId> keys;
    for (const auto& [column, order] : sortElements) {
        keys.push_back(column);
    }
    TSortedRowRead result;
    result.ReadConsumer = sort.Get();
    auto input = sort->GetInput();
    while (input->Kind == EOperator::Filter || input->Kind == EOperator::Map) {
        if (input->Props.StageId != sort->Props.StageId || input->Parents.size() != 1) {
            return std::nullopt;
        }
        if (input->Kind == EOperator::Filter) {
            // The limit must apply after the filter.
            result.CanPushLimit = false;
        } else {
            const auto& mapElements = CastOperator<TOpMap>(input)->GetMapElements();
            for (auto& key : keys) {
                if (const auto* element = mapElements.Find(key)) {
                    if (!element->IsColumnAccess()) {
                        return std::nullopt;
                    }
                    key = element->GetColumnAccess();
                }
            }
        }
        result.ReadConsumer = input.Get();
        input = CastOperator<IUnaryOperator>(input)->GetInput();
    }
    if (input->Kind != EOperator::Source || input->Props.StageId != sort->Props.StageId || input->Parents.size() != 1) {
        return std::nullopt;
    }
    const auto read = CastOperator<TOpRead>(input);
    if (read->GetTableStorageType() != NYql::EStorageType::RowStorage || read->Limit || read->SortDir != ESortDir::None) {
        return std::nullopt;
    }

    const auto tablePath = TExprBase(read->GetTable()).Cast<TKqpTable>().Path().StringValue();
    auto& kqpCtx = ctx.KqpCtx;
    const auto table = kqpCtx.Tables->EnsureTableExists(kqpCtx.Cluster, tablePath, read->Pos, ctx.ExprCtx);
    // System views have no datashard partitions read in the key order.
    if (!table || !table->Metadata || table->Metadata->Kind == NYql::EKikimrTableKind::SysView) {
        return std::nullopt;
    }

    if (!NOpt::UseSource(kqpCtx, *table)) {
        // The scan fetcher reads in ascending key order. Keep a descending sort
        // and apply the per-task limit in the program, as in the old optimizer.
        if (!ascending) {
            return std::nullopt;
        }
        result.CanPushLimit = false;
    }

    size_t pointPrefixLen = 0;
    if (read->RangeInfo && read->RangeInfo->ExpectedMaxRanges && *read->RangeInfo->ExpectedMaxRanges == 1) {
        pointPrefixLen = std::min(read->RangeInfo->PointPrefixLen, table->Metadata->KeyColumnNames.size());
    }

    TVector<TString> sortColumns;
    sortColumns.reserve(keys.size());
    for (const auto key : keys) {
        if (!read->GetColumns().Contains(key)) {
            return std::nullopt;
        }
        sortColumns.push_back(props.InfoUnitRegistry.Get(key).GetColumnName());
    }
    if (!SortMatchesKeyOrder(sortColumns, table->Metadata->KeyColumnNames, pointPrefixLen)) {
        return std::nullopt;
    }

    result.Read = read;
    result.SortDir = ascending ? ESortDir::Asc : ESortDir::Desc;
    return result;
}

// A top sort over an ordered index lookup stream of its own stage (see TSelectIndexForTopSortRule). Each task gets the
// rows in the sort order, and the merge connection out of the stage merges the tasks, so a task only has to take the
// first rows. Without the merge connection the tasks would be combined in arbitrary order, so the sort stays.
bool IsOverOrderedLookupStream(const TIntrusivePtr<TOpSort>& sort, const TPlanProps& props) {
    if (!sort->InputOrdered || !sort->LimitCond || sort->Parents.size() != 1 || !sort->Parents.front().first) {
        return false;
    }
    const auto [parent, childIndex] = sort->Parents.front();
    const auto* edge = props.GetStageInputEdge(*parent, childIndex);
    if (!edge || !IsConnection<TMergeConnection>(edge->Connection())) {
        return false;
    }

    TVector<TInfoUnitId> keys;
    for (const auto& [column, order] : sort->GetSortElements().Items()) {
        keys.push_back(column);
    }
    auto input = sort->GetInput();
    while (input->Kind == EOperator::Map || input->Kind == EOperator::Filter) {
        if (input->Props.StageId != sort->Props.StageId) {
            return false;
        }
        if (input->Kind == EOperator::Map) {
            const auto& mapElements = CastOperator<TOpMap>(input)->GetMapElements();
            for (const auto key : keys) {
                if (const auto* element = mapElements.Find(key); element && !element->IsColumnAccess()) {
                    return false;
                }
            }
        }
        input = CastOperator<IUnaryOperator>(input)->GetInput();
    }
    return input->Kind == EOperator::IndexLookupJoin && input->Props.StageId == sort->Props.StageId &&
        CastOperator<TOpIndexLookupJoin>(input)->SatisfiesTopSort;
}

} // namespace

bool TPropagateTopSortThroughStageRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Sort;
}

TIntrusivePtr<IOperator> TPropagateTopSortThroughStageRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    if (!IsSuitableToPropagateTopSortThroughStage(input, ctx.ExprCtx)) {
        return input;
    }

    auto sort = CastOperator<TOpSort>(input);
    if (sort->GetSortPhase() == EOpPhase::Undefined) {
        return EmitFinalAndIntermediateOperators(sort);
    }

    Y_ENSURE(sort->GetSortPhase() == EOpPhase::Intermediate);
    if (auto sortedRead = TryReadSortedOlap(sort, ctx, props)) {
        return sortedRead;
    }
    const auto sortInput = sort->GetInput();
    ui32 sortDirecion = ESortDir::None;

    if (TShareTableReadsStage::CanFuseWithInput(*sort, ctx, props)) {
        return MaybePushToStageAndUpdateConnection(sort, sortInput, ctx.ExprCtx, props);
    } else if (IsOverOrderedLookupStream(sort, props)) {
        YQL_CLOG(TRACE, ProviderKqp) << "[NEW RBO] Top sort over an ordered index lookup stream becomes a limit per task";
        return MakeIntrusive<TOpLimit>(sortInput, sort->Pos, sort->Props, *sort->LimitCond, EOpPhase::Intermediate);
    } else if (const auto sortedRead = MatchSortedRowRead(sort, ctx, props)) {
        const auto& read = sortedRead->Read;
        TExprNode::TPtr limit;
        if (sortedRead->CanPushLimit && sort->LimitCond && CanEvaluateRowReadLimit(*sort->LimitCond, ctx.UdfDeterminism)) {
            limit = sort->LimitCond->GetExpressionBody();
        }
        TIntrusivePtr<IOperator> result = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->GetTableStorageType(), read->TableCallable,
            read->OlapFilterLambda, limit, read->RangeInfo, read->OriginalPredicate, sortedRead->SortDir, read->Props, read->Pos);
        if (sortedRead->ReadConsumer != sort.Get()) {
            sortedRead->ReadConsumer->SetChild(0, std::move(result));
            result = sortInput;
        }
        // When the source cannot take the limit, stop each task after enough rows pass its filters.
        if (sort->LimitCond && !limit) {
            return MakeIntrusive<TOpLimit>(result, sort->Pos, sort->Props, *sort->LimitCond, EOpPhase::Intermediate);
        }
        return result;
    } else if (CanPropagateSortOverMap(sort, sortInput)) {
        const auto map = CastOperator<TOpMap>(sortInput);
        auto sortElements = sort->GetSortElements();
        const auto mapElements = map->GetMapElements();
        // Sort on the source of a direct copy while retaining the Map's output bindings.
        MaybeUpdateSortElements(sortElements, mapElements);
        // The sort takes over the map's input, together with its stage boundary to a row read.
        auto sortProps = sort->Props;
        sortProps.StageInputEdges = map->Props.StageInputEdges;
        auto mapProps = map->Props;
        mapProps.StageInputEdges.clear();
        auto propagatedSort = MakeIntrusive<TOpSort>(map->GetInput(), sort->Pos, sortProps, sortElements, sort->LimitCond, EOpPhase::Intermediate);
        propagatedSort->InputOrdered = sort->InputOrdered;
        return MakeIntrusive<TOpMap>(propagatedSort, map->Pos, mapProps, mapElements);
    } else if (CanPushSortToOlapRead(sort, sortInput, ctx, props.InfoUnitRegistry, sortDirecion)) {
        const auto read = CastOperator<TOpRead>(sortInput);
        const auto limitCond = sort->LimitCond->Node->ChildPtr(1);
        auto newRead = MakeIntrusive<TOpRead>(read->Alias, read->GetColumns(), read->GetTableStorageType(), read->TableCallable, read->OlapFilterLambda, limitCond,
                                                    read->RangeInfo, read->OriginalPredicate, static_cast<ESortDir>(sortDirecion), read->Props, read->Pos);
        // We keep sort in stage even after push to read, because cs read can return values not sorted.
        return MakeIntrusive<TOpSort>(newRead, sort->Pos, sort->Props, sort->GetSortElements(), sort->LimitCond, EOpPhase::Intermediate);
    }

    return input;
}
} // namespace NKqp
} // namespace NKikimr
