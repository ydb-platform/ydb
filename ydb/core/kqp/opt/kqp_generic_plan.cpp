#include "kqp_generic_plan.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/protos/kqp.pb.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;

bool HasColumnStatistics(const TTypeAnnotationContext& types) {
    for (const auto& [_, stats] : types.ColumnStatisticsByTableName) {
        if (!stats) {
            continue;
        }
        if (!stats->MultiData.empty()) {
            return true;
        }
        for (const auto& [_, column] : stats->Data) {
            if (column.CountMinSketch || column.EqWidthHistogramEstimator || column.NumUniqueVals.has_value()
                || column.HyperLogLog.has_value()) {
                return true;
            }
        }
    }
    return false;
}

} // namespace

void TGenericPlanner::SetProgram(const TExprNode::TPtr& program) {
    ProgramFits = program && !FindNode(program, [](const TExprNode::TPtr& node) {
        if (auto source = TMaybeNode<TCoDataSource>(node)) {
            return !source.Cast().Category().Ref().IsAtom({"kikimr", "config", "ydb"});
        }
        if (auto sink = TMaybeNode<TCoDataSink>(node)) {
            return !sink.Cast().Category().Ref().IsAtom({"kikimr", "result"});
        }
        return node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"});
    });
}

void TGenericPlanner::CheckOptimizerInput(NOpt::TKqpOptimizeContext& opt, const TTypeAnnotationContext& types) {
    const auto& planner = opt.QueryCtx->GenericPlanner;
    if (!planner) {
        return;
    }
    const auto& user = opt.UserRequestContext;
    planner->InputFits = opt.Tables->HasTableSlots() && !(user && (user->IsStreamingQuery || user->StreamingDisposition))
        && !opt.OptimizerInput.PreCboGraph && !opt.OptimizerInput.PeepholeLookup && !opt.GetOverrideStatistics();
    // At level 3 and above large changes in estimates can change the best join strategy.
    planner->CompareStatistics = opt.Config->CostBasedOptimizationLevel.Get()
        .GetOrElse(opt.Config->GetDefaultCostBasedOptimizationLevel()) >= 3;
    planner->Types = &types;
}

void TGenericPlanner::Capture(const NKikimrKqp::TPreparedQuery& query, const TKikimrTablesData& tables, bool allowCache,
        const TMaybe<TString>& commandTagName) {
    if (!ProgramFits || !InputFits || query.GetPhysicalQuery().ViewInfosSize()) {
        return;
    }
    // Lookup runs before SQL translation, so it cannot tell which column statistics to request.
    // Skip plans built with column statistics. Statistics collected after capture still go unnoticed.
    if (CompareStatistics && Types && HasColumnStatistics(*Types)) {
        return;
    }
    StorePlan(query, tables, allowCache, commandTagName, CompareStatistics);
}

TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(TIntrusivePtr<TKikimrSessionContext> session) {
    return CreateSinglePassFunctorTransformer([session](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        auto& tables = session->Tables();
        if (!tables.HasTableSlots()) {
            return IGraphTransformer::TStatus::Ok;
        }
        tables.BindTableSlots();
        TNodeOnNodeOwnedMap replace;
        VisitExpr(input, [&](const TExprNode::TPtr& node) {
            if (const auto table = TMaybeNode<TKqpTable>(node)) {
                const auto path = table.Cast().Path();
                const auto real = tables.ResolveTableSlotPath(path.Value());
                if (real != path.Value()) {
                    replace[node.Get()] = ctx.ChangeChild(*node, TKqpTable::idx_Path, ctx.NewAtom(path.Pos(), real, path.Ref().Flags()));
                }
                return false;
            }
            return true;
        });
        if (!replace.empty()) {
            output = ctx.ReplaceNodes(TExprNode::TPtr(input), replace);
        }
        return IGraphTransformer::TStatus::Ok;
    }).Release();
}

} // namespace NKikimr::NKqp
