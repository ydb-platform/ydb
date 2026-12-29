#include "kqp_cbo_trees.h"
#include "traces/kqp_cbo_trace.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_join_cost_based.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_cbo.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>

#include <yql/essentials/utils/log/log.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>

namespace NKikimr::NKqp {

namespace {

const TString CboMissingStatsMessage = "Cost Based Optimizer could not be applied to this query: couldn't load statistics";

} // anonymous namespace

bool TOptimizeCBOTreeRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::CBOTree;
}

/**
 * Run dynamic programming CBO and convert the resulting tree into operator tree
 *
 * In order to support good CBO with pg syntax, where all the variables in the joins
 * are transformed into Pg types, we remap the synthenic variables back into original ones
 * to run the CBO, and then map them back
 */
TIntrusivePtr<IOperator> TOptimizeCBOTreeRule::SimpleMatchAndApply(const TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {
    if (input->Kind != EOperator::CBOTree) {
        return input;
    }

    auto cboTree = CastOperator<TOpCBOTree>(input);
    auto& cboStats = ctx.KqpCtx.CBOStats;

    auto& Config = ctx.KqpCtx.Config;
    auto optLevel = Config->CostBasedOptimizationLevel.Get().GetOrElse(Config->GetDefaultCostBasedOptimizationLevel());
    auto useBlockHashJoin = Config->UseBlockHashJoin.Get().GetOrElse(false);

    if (optLevel <= 1) {
        return input;
    }

    auto* trace = ctx.GetCompileTrace();
    std::optional<TCompileTraceScope> prepareScope(std::in_place, trace, TCompileTraceLevels::Detail,
        "Prepare join order search");
    ++cboStats.TreesTotal;
    const auto leaves = BuildCBOLeaves(*cboTree);

    // Check that all inputs have statistics
    for (auto c : cboTree->GetChildren()) {
        if (!c->Props.Statistics.has_value()) {
            AddCboWarning(ctx, CboMissingStatsMessage);
            ctx.ExprCtx.AddWarning(YqlIssue(
                ctx.ExprCtx.GetPosition(cboTree->Pos),
                TIssuesIds::CBO_MISSING_TABLE_STATS,
                CboMissingStatsMessage));
            return input;
        }
    }

    TVector<std::shared_ptr<TRelOptimizerNode>> rels;
    auto joinTree = ConvertJoinTree(cboTree, ctx.TypeCtx, props.ColumnLineage, rels, leaves);

    const bool hasRowStorageInput = std::any_of(
        rels.begin(),
        rels.end(),
        [](std::shared_ptr<TRelOptimizerNode>& r) { return r->Stats.StorageType == EStorageType::RowStorage; });

    if (optLevel == 2 && hasRowStorageInput) {
        return input;
    }

    TCBOSettings settings{
        .CBOTimeout = Config->CBOTimeout.Get().GetOrElse(NKikimr::NKqp::TCBOSettings{}.CBOTimeout),
        .CBOHardTimeout = Config->CBOHardTimeout.Get().GetOrElse(NKikimr::NKqp::TCBOSettings{}.CBOHardTimeout),
        .ShuffleEliminationJoinNumCutoff = Config->ShuffleEliminationJoinNumCutoff.Get().GetOrElse(TDqSettings::TDefault::ShuffleEliminationJoinNumCutoff),
        .ShuffleEliminationBothSides = Config->_KqpShuffleEliminationBothSides.Get().GetOrElse(false)
    };

    const bool enableShuffleElimination = Config->GetEnableShuffleElimination();

    const bool canBuildShuffleCtx = rels.size() <= MaxShuffleEliminationRelationCount;
    std::optional<TShuffleEliminationContext> shuffleCtx;
    if (enableShuffleElimination && canBuildShuffleCtx) {
        shuffleCtx.emplace(BuildShuffleEliminationContext(joinTree, rels, leaves));
    } else if (enableShuffleElimination) {
        YQL_CLOG(TRACE, CoreDq)
            << "Shuffle elimination disabled for CBO tree with " << rels.size()
            << " relations; maximum supported relation count is "
            << MaxShuffleEliminationRelationCount;
    }

    auto hints = ctx.KqpCtx.GetOptimizerHints();
    auto cboRun = AddCboRunTrace(
        ctx,
        leaves,
        settings,
        hints,
        shuffleCtx ? shuffleCtx->FSM : nullptr);

    auto providerCtx = NOpt::TRBOProviderContext(ctx.KqpCtx, optLevel, useBlockHashJoin, props.ColumnLineage, ctx);
    auto opt = std::unique_ptr<IOptimizerNew>(MakeNativeOptimizerNew(
        providerCtx, settings, ctx.ExprCtx,
        shuffleCtx.has_value(),
        shuffleCtx ? shuffleCtx->FSM : nullptr,
        shuffleCtx ? &shuffleCtx->TableAliasMap : nullptr,
        cboRun ? &cboRun->Search : nullptr)
    );

    YQL_CLOG(TRACE, CoreDq) << FormatJoinTree("Converted join tree", joinTree);
    prepareScope.reset();

    {
        // Exponential in the number of joins at worst, so it is a phase.
        TCompileTraceScope scope(trace, TCompileTraceLevels::Phase, "Search join order");
        YQL_PROFILE_SCOPE(TRACE, "CBO");
        if (cboRun) {
            const auto startedAt = std::chrono::steady_clock::now();
            joinTree = opt->JoinSearch(joinTree, hints, &cboStats);
            const auto finishedAt = std::chrono::steady_clock::now();
            cboRun->RuntimeNs = static_cast<ui64>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(finishedAt - startedAt).count());
        } else {
            joinTree = opt->JoinSearch(joinTree, hints, &cboStats);
        }
    }

    YQL_CLOG(TRACE, CoreDq) << FormatJoinTree("Optimized join tree", joinTree);

    TCompileTraceScope rebuildScope(trace, TCompileTraceLevels::Detail, "Rebuild joins in join order");
    auto result = ConvertOptimizedTree(joinTree, leaves, cboTree->Pos, ctx.ExprCtx, props);
    if (cboRun) cboRun->Result = result;
    return result;
}

} // namespace NKikimr::NKqp
