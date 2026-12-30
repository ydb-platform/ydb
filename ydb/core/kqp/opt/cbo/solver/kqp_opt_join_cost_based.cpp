#include "kqp_opt_join_cost_based.h"
#include "kqp_opt_join_tree_builder.h"
#include "kqp_opt_property_solver.h"
#include "properties/distribution.h"
#include "kqp_opt_make_join_hypergraph.h"
#include "kqp_opt_cbo_latency_predictor.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>

#include <chrono>
#include <optional>

namespace NKikimr::NKqp {
namespace {

using NYql::TExprContext;
using NYql::TIssuesIds;

/*
 * Recursively computes statistics for a join tree
 */
void ComputeStatistics(const std::shared_ptr<TJoinOptimizerNode>& join, IProviderContext& ctx) {
    if (join->LeftArg->Kind == EOptimizerNodeKind::JoinNodeType) {
        ComputeStatistics(static_pointer_cast<TJoinOptimizerNode>(join->LeftArg), ctx);
    }
    if (join->RightArg->Kind == EOptimizerNodeKind::JoinNodeType) {
        ComputeStatistics(static_pointer_cast<TJoinOptimizerNode>(join->RightArg), ctx);
    }
    join->Stats = TOptimizerStatistics(
        ctx.ComputeJoinStatsV2(
            join->LeftArg->Stats,
            join->RightArg->Stats,
            join->LeftJoinKeys,
            join->RightJoinKeys,
            EJoinAlgoType::GraceJoin,
            join->JoinType,
            nullptr,
            false,
            false,
            nullptr
        )
    );
}

class TOptimizerNativeNew: public IOptimizerNew {
public:
    TOptimizerNativeNew(
        IProviderContext& ctx,
        const TCBOSettings& optimizerSettings,
        TExprContext& exprCtx,
        bool enableShuffleElimination,
        TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM,
        TTableAliasMap* tableAliases
    )
        : IOptimizerNew(ctx)
        , OptimizerSettings_(optimizerSettings)
        , ExprCtx(exprCtx)
        , EnableShuffleElimination(enableShuffleElimination && orderingsFSM != nullptr)
        , OrderingsFSM(orderingsFSM)
        , TableAliases(tableAliases)
    {}

    std::shared_ptr<TJoinOptimizerNode> JoinSearch(
        const std::shared_ptr<TJoinOptimizerNode>& joinTree,
        const TOptimizerHints& hints = {},
        TCBOOptimizerStats* stats = nullptr
    ) override {
        const auto relsCount = joinTree->Labels().size();
        // With shuffle elimination disabled, keep one plan per set. When
        // enabled, compare partitions during search up to the cutoff. Above
        // it, keep one plan per set and optimize shuffles on the winner.
        const bool trackDistribution = EnableShuffleElimination && relsCount <= OptimizerSettings_.ShuffleEliminationJoinNumCutoff;

        if (relsCount <= 64) {
            return JoinSearchImpl<TNodeSet64>(joinTree, trackDistribution, hints, stats);
        } else if (relsCount <= 128) {
            return JoinSearchImpl<TNodeSet128>(joinTree, trackDistribution, hints, stats);
        } else if (relsCount <= 192) {
            return JoinSearchImpl<TNodeSet192>(joinTree, trackDistribution, hints, stats);
        }

        ComputeStatistics(joinTree, this->Pctx);
        return joinTree;
    }

private:
    using TNodeSet64 = std::bitset<64>;
    using TNodeSet128 = std::bitset<128>;
    using TNodeSet192 = std::bitset<192>;

    template <typename TNodeSet>
    std::shared_ptr<TJoinOptimizerNode> JoinSearchImpl(
        const std::shared_ptr<TJoinOptimizerNode>& joinTree,
        bool trackDistribution,
        const TOptimizerHints& hints,
        TCBOOptimizerStats* stats
    ) {
        auto hypergraph = MakeJoinHypergraph<TNodeSet>(joinTree, hints);
        std::optional<TDistributionProperty> distribution;
        if (EnableShuffleElimination) {
            TOrderingStatesAssigner<TNodeSet>(hypergraph, TableAliases).Assign(*OrderingsFSM);
            distribution.emplace(*OrderingsFSM, OptimizerSettings_.ShuffleEliminationBothSides);
        }
        YQL_CLOG(TRACE, CoreDq) << "Enumeration algorithm chosen: " << (trackDistribution ? "DPHypShuffleElimination" : "DPHypClassic");

        // The model predicts search time. CBOTimeout can skip enumeration
        // up front. CBOHardTimeout limits the search once it starts. In
        // either case we fall back to the original join order since DPHyp
        // may have no complete plan yet.
        ui64 approxNanosToOptimize = PredictCBOTime(hypergraph);
        ui64 approxMillisToOptimize = static_cast<ui64>(std::ceil(approxNanosToOptimize / 1'000'000.0));
        ui64 timeBudgetNanos = OptimizerSettings_.CBOTimeout /* Millis */ * 1'000'000ULL;

        std::string timeBudgetStr = FormatTime(timeBudgetNanos);
        std::string predictedCBOTimeStr = FormatTime(approxNanosToOptimize);

        YQL_CLOG(TRACE, CoreDq) << "CBO is predicted to take " << predictedCBOTimeStr
                                << " (" << approxNanosToOptimize << ")";

        if (approxNanosToOptimize > timeBudgetNanos) {
            YQL_CLOG(TRACE, CoreDq) << "CBO time budget exceeded: "
                                    << predictedCBOTimeStr << " > " << timeBudgetStr
                                    << " - CBO disabled for this query";

            TStringBuilder message;
            message << "Cost based optimizer was disabled for this query because predicted "
                    << "optimization time (it will take approximately " << predictedCBOTimeStr << ") "
                    << "exceeds given time budget (" << timeBudgetStr << "). "
                    << "Use PRAGMA ydb.CBOTimeout='" << approxMillisToOptimize << "' "
                    << "or higher to run CBO for this query anyway.";

            ExprCtx.AddWarning(
                YqlIssue(
                    {}, TIssuesIds::CBO_ENUM_LIMIT_REACHED,
                    message
                )
            );
            ComputeStatistics(joinTree, this->Pctx);
            return joinTree;
        }

        std::shared_ptr<TJoinOptimizerNodeInternal> bestJoinOrder;
        try {
            const auto timeout = std::chrono::milliseconds(OptimizerSettings_.CBOHardTimeout);
            // Select the property pack once per query. With an empty pack
            // the compiler can discard the rule and state loops.
            auto search = [&](auto... properties) {
                return TPropertyJoinSolver(hypergraph, Pctx, timeout, properties...).Solve(hints);
            };
            bestJoinOrder = trackDistribution ? search(*distribution) : search();
        } catch (const std::exception& e) {
            YQL_CLOG(WARN, CoreDq) << "CBO hard timeout exceeded, falling back to default join order: " << e.what();
            ExprCtx.AddWarning(YqlIssue(
                {}, TIssuesIds::CBO_ENUM_LIMIT_REACHED,
                TStringBuilder() << "Cost based optimizer timed out and was disabled for this query. "
                                 << "Use PRAGMA ydb.CBOHardTimeout='"
                                 << OptimizerSettings_.CBOHardTimeout << "' or higher to extend the time budget."
            ));
            ComputeStatistics(joinTree, this->Pctx);
            return joinTree;
        }
        const auto* deferred = distribution && !trackDistribution ? &*distribution : nullptr;
        auto result = MaterializeJoinTree(hypergraph, bestJoinOrder, deferred);
        if (stats) {
            ++stats->TreesOptimized;
        }
        return result;
    }

private:
    TCBOSettings OptimizerSettings_;
    TExprContext& ExprCtx;
    const bool EnableShuffleElimination;

    TSimpleSharedPtr<TOrderingsStateMachine> OrderingsFSM;
    TTableAliasMap* TableAliases;
};

} // namespace

IOptimizerNew* MakeNativeOptimizerNew(
    IProviderContext& pctx,
    const TCBOSettings& settings,
    TExprContext& ectx,
    bool enableShuffleElimination,
    TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM,
    TTableAliasMap* tableAliases
) {
    return new TOptimizerNativeNew(pctx, settings, ectx, enableShuffleElimination, orderingsFSM, tableAliases);
}

} // namespace NKikimr::NKqp
