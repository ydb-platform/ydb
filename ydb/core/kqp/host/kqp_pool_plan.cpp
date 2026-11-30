#include "kqp_pool_plan.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <util/generic/algorithm.h>
#include <util/stream/str.h>
#include <util/ysaveload.h>
#include <util/string/cast.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;
using TTables = TVector<TIntrusivePtr<TKikimrTableMetadata>>;

bool DescribeSlots(const TPoolPlanRequest& request, TKikimrSessionContext& session, const TString& cluster,
        TTables& tables, TVector<TString>& schemas, TTypeAnnotationContext& types) {
    const auto& loaded = session.Tables().GetTables();
    // В новом RBO шаблон предшествует выбору физического JOIN по стоимости.
    const bool compareStatistics = !session.Config().GetEnableNewRBO() &&
        session.Config().CostBasedOptimizationLevel.Get().GetOrElse(session.Config().GetDefaultCostBasedOptimizationLevel()) != 0;
    if (loaded.size() != request.Paths.size()) {
        return false;
    }
    for (auto& path : request.Paths) {
        auto it = FindIf(loaded, [&](const auto& entry) {
            return entry.first.first == cluster && CanonizePath(entry.first.second) == path;
        });
        if (it == loaded.end() || !it->second.Metadata) {
            return false;
        }
        const auto& meta = *it->second.Metadata;
        if (CanonizePath(meta.Name) != path || !meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard
            || meta.TableType != ETableType::Table || meta.StoreType != EStoreType::Row || meta.IsIndexImplTable || meta.Temporary
            || !meta.Indexes.empty() || !meta.SysView.empty() || !meta.Attributes.empty()) {
            return false;
        }
        if (compareStatistics && !meta.MultiColumnStatistics.empty()) {
            return false;
        }
        auto stats = types.ColumnStatisticsByTableName.find(meta.Name);
        const auto* columnStats = compareStatistics && stats != types.ColumnStatisticsByTableName.end() ? stats->second.Get() : nullptr;
        if (columnStats && !columnStats->MultiData.empty()) {
            return false;
        }
        TString signature;
        TStringOutput out(signature);
        ::SaveMany(&out, session.Config().GetEnableNewRBO(), meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns,
            session.Tables().IsTableImmutable(cluster, it->first.second));
        if (compareStatistics) {
            ::SaveMany(&out, meta.RecordsCount, meta.DataSize, meta.MemorySize, meta.ShardsCount, meta.StatsLoaded);
        }
        for (const auto& [name, column] : meta.Columns) {
            if (column.IsBuildInProgress || column.SetNotNullInProgress || column.DefaultExpression) {
                return false;
            }
            const auto* estimate = columnStats ? columnStats->Data.FindPtr(name) : nullptr;
            ::Save(&out, estimate != nullptr);
            if (estimate) {
                if (estimate->CountMinSketch || estimate->EqWidthHistogramEstimator) {
                    return false;
                }
                ::SaveMany(&out, estimate->Type, estimate->NumUniqueVals, estimate->HyperLogLog);
            }
            NKikimrKqp::TKqpColumnMetadataProto proto;
            column.ToMessage(&proto);
            ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
        }
        schemas.push_back(std::move(signature));
        tables.push_back(it->second.Metadata);
    }
    return true;
}

// Убираем физические ID только из узлов KqpTable. Неопознанная ссылка
// на таблицу запрещает публикацию шаблона.
TString MakeTemplate(TExprNode::TPtr graph, const TTables& tables, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replace;
    THashSet<size_t> seen;
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("KqpTable")) {
            TKqpTable table(node);
            for (size_t slot = 0; slot < tables.size(); ++slot) {
                const auto& meta = *tables[slot];
                if (table.Path().Value() == meta.Name && table.PathId().Value() == meta.PathId.ToString()
                    && table.SysView().Value().empty() && table.Version().Value() == ToString(meta.SchemaVersion)) {
                    replace[node.Get()] = ctx.NewCallable(node->Pos(), "PgPoolReadSlot", {ctx.NewAtom(node->Pos(), ToString(slot))});
                    seen.insert(slot);
                    return false;
                }
            }
            valid = false;
            return false;
        }
        if (node->IsAtom()) {
            for (const auto& meta : tables) {
                if (node->Content().Contains(meta->Name) || node->Content() == meta->PathId.ToString()) {
                    valid = false;
                }
            }
        }
        return valid;
    });
    if (!valid || seen.size() != tables.size()) {
        return {};
    }
    return SerializeGraph(*ctx.ReplaceNodes(std::move(graph), replace), ctx);
}

TExprNode::TPtr BindTemplate(const TPoolPlanTemplate& plan, const TTables& tables, TPositionHandle pos, TExprContext& ctx) {
    auto graph = DeserializeGraph(pos, plan.Graph, ctx);
    TNodeOnNodeOwnedMap replace;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("PgPoolReadSlot")) {
            const size_t slot = FromString<size_t>(node->Head().Content());
            replace[node.Get()] = NOpt::BuildTableMeta(*tables.at(slot), node->Pos(), ctx).Ptr();
            return false;
        }
        return true;
    });
    return ctx.ReplaceNodes(std::move(graph), replace);
}

} // namespace

TAutoPtr<NYql::IGraphTransformer> WrapPoolPlanOptimizer(TAutoPtr<IGraphTransformer> optimizer,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types) {
    auto request = session->Query().PoolPlan;
    struct TSlotState {
        TTables Tables;
        TVector<TString> Schemas;
        bool Eligible = false;
    };
    auto state = std::make_shared<TSlotState>();
    auto choose = [request, state, session, cluster, &types](const TExprNode::TPtr&, TExprContext&) {
        state->Tables.clear();
        state->Schemas.clear();
        state->Eligible = DescribeSlots(*request, *session, cluster, state->Tables, state->Schemas, types);
        return state->Eligible && request->Candidate && request->Candidate->Schemas == state->Schemas;
    };
    auto bind = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = BindTemplate(*request->Candidate, state->Tables, input->Pos(), ctx);
        request->Reused = true;
        return IGraphTransformer::TStatus::Ok;
    });
    auto capture = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (state->Eligible) {
            auto graph = MakeTemplate(input, state->Tables, ctx);
            if (!graph.empty() && graph.size() <= 256 * 1024) {
                request->Captured = std::make_shared<TPoolPlanTemplate>(TPoolPlanTemplate{std::move(graph), state->Schemas});
            }
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto cold = CreateCompositeGraphTransformer({
        TTransformStage(optimizer, "Optimize", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(capture.Release(), "CapturePoolPlan", TIssuesIds::DEFAULT_ERROR)
    }, false);
    return CreateChoiceGraphTransformer(choose,
        TTransformStage(bind.Release(), "BindPoolPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(cold, "OptimizeAndCapture", TIssuesIds::DEFAULT_ERROR));
}

} // namespace NKikimr::NKqp
