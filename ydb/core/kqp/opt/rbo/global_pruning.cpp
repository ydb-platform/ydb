#include "kqp_rbo.h"

namespace NKikimr::NKqp {

namespace {

void PruneUnusedInLookupCaptures(TOpAddDependencies& op, const TSubplanEntry& subplan) {
    const auto& captures = op.GetDependencies();
    const auto& liveOut = GetLiveOut(&op);
    auto keep = captures.Keys();
    for (const auto& [local, capture] : captures.Items()) {
        // The frontend may list the IN lookup as an external column. The caller
        // supplies it for the comparison, so the subquery only needs a capture
        // when its own operators use the local ID.
        if (subplan.Tuple.Unordered().Contains(capture.Outer) && !liveOut.Contains(local)) {
            keep.Remove(local);
        }
    }
    if (keep != captures.Keys()) {
        auto retained = captures;
        retained.RetainKeys(keep);
        op.SetDependencies(std::move(retained));
    }
}

} // namespace

bool IOperator::PruneOutputs(const TUnorderedIUs&, TExprContext&) {
    return false;
}

bool TOpRead::PruneOutputs(const TUnorderedIUs& liveOut, TExprContext& ctx) {
    auto keep = GetRequiredColumns(ctx);
    keep.UnionWith(liveOut);
    return Columns_.IntersectWith(keep);
}

bool TOpMap::PruneOutputs(const TUnorderedIUs& liveOut, TExprContext&) {
    return MapElements.RetainKeys(liveOut);
}

bool TOpAggregate::PruneOutputs(const TUnorderedIUs& liveOut, TExprContext&) {
    // Metadata treats a DistinctAll's complete output tuple as a unique key.
    // A subset need not remain unique.
    if (IsDistinctAll()) {
        return false;
    }
    // All grouping/distinct keys remain: they determine multiplicity even when
    // no aggregate result or key is consumed. A keyless aggregate may lose all
    // results; the rewrite boundary then replaces it with a one-row source.
    return Aggregations.RetainKeys(liveOut);
}

bool TOpGroupingSets::PruneOutputs(const TUnorderedIUs& liveOut, TExprContext&) {
    const bool columnsChanged = Columns.RetainKeys(liveOut);
    const bool indicatorsChanged = GroupingIndicators.RetainKeys(liveOut);
    if (columnsChanged || indicatorsChanged) {
        Props.OutputIUs.reset();
    }
    return columnsChanged || indicatorsChanged;
}

bool TOpUnionAll::PruneOutputs(const TUnorderedIUs& liveOut, TExprContext&) {
    return Columns.RetainKeys(liveOut);
}

TGlobalPruningStage::TGlobalPruningStage(TString stageName, bool pruneKeyColumns, EPruningScope scope)
    : IRBOStage(std::move(stageName))
    , PruneKeyColumns(pruneKeyColumns)
    , Scope(scope)
{
    Props = PruneKeyColumns ? ERuleProperties::RequireOutputIUs : ERuleProperties::RequireMetadata;
}

void TGlobalPruningStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    auto& subplans = root.PlanProps.Subplans;
    {
        const auto traversal = root.SnapshotTraversal();
        for (const auto& item : traversal) {
            Y_ENSURE(item.Current->Kind != EOperator::CBOTree,
                "Global pruning requires unpacked CBO trees");
            Y_ENSURE(!item.Current->Props.StageId, "Global pruning must precede stage assignment");
        }
        ComputePlanLiveness(root, ELivenessMode::Global, PruneKeyColumns, Scope);
        // Remove definitions everywhere before deleting nodes or subplan entries.
        // Disengaged LiveOut means an inactive subplan, not an empty row demand.
        for (const auto& item : traversal) {
            auto& op = *item.Current;
            if (op.Props.Analysis.LiveOut) {
                if (Scope == EPruningScope::AllDefinitions || op.Kind == EOperator::Map) {
                    op.PruneOutputs(GetLiveOut(&op), ctx.ExprCtx);
                }
                if (item.SubplanIU) {
                    const auto& subplan = subplans.At(*item.SubplanIU);
                    if (Scope == EPruningScope::AllDefinitions && subplan.Type == ESubplanType::IN_SUBPLAN
                        && op.Kind == EOperator::AddDependencies) {
                        PruneUnusedInLookupCaptures(CastOperator<TOpAddDependencies>(op), subplan);
                    }
                    if (!item.Parent) {
                        // This scope's captures have been pruned in postorder.
                        subplans.RefreshDependencies(*item.SubplanIU);
                    }
                }
            }
        }
    }

    TUnorderedIUs unusedSubplans;
    for (const auto& [id, subplan] : subplans) {
        if (!subplan.Plan->Props.Analysis.LiveOut) {
            unusedSubplans.Add(id);
        }
    }
    for (const auto id : unusedSubplans) {
        subplans.Remove(id);
    }
    // Never let ordinary rules consume the weaker global liveness result.
    FinishLogicalRewrite(root, ctx.ExprCtx);

    // A result-less scalar aggregate drops its input, and with it the calls to
    // any subplan only that input used.
    TUnorderedIUs reachable;
    for (const auto& item : IterateSubtreeWithSubplans(&root, root.PlanProps)) {
        if (item.SubplanIU) {
            reachable.Add(*item.SubplanIU);
        }
    }
    unusedSubplans.Clear();
    for (const auto& [id, subplan] : subplans) {
        if (!reachable.Contains(id)) {
            unusedSubplans.Add(id);
        }
    }
    for (const auto id : unusedSubplans) {
        subplans.Remove(id);
    }
}

} // namespace NKikimr::NKqp
