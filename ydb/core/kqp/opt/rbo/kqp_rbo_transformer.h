#pragma once

#include "kqp_rbo.h"

#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_selectivity.h>
#include <ydb/core/kqp/opt/rbo/protos/kqp_rbo_snapshot.pb.h>
#include <ydb/core/kqp/opt/kqp_column_statistics_utils.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NYql {

struct TTypeAnnotationContext;
struct TExprContext;
class TKikimrTablesData;

} // namespace NYql

namespace NMiniKQL {

class IFunctionRegistry;

} // namespace NMiniKQL

namespace NKikimr::NKqp {

struct TKqlTransformContext;
class IOperator;
class TExpression;
class TOpRoot;
class TOpJoin;
struct TPhysicalOpProps;

namespace NOpt {

struct TKqpOptimizeContext;

} // namespace NOpt

class TKqpNewRBOTransformer;

class TKqpRewriteSelectTransformer : public NYql::TSyncTransformerBase {
public:
    TKqpRewriteSelectTransformer(const TIntrusivePtr<NOpt::TKqpOptimizeContext>& kqpCtx,
        NYql::TTypeAnnotationContext& typeCtx, TKqpNewRBOTransformer& rboTransformer)
        : TypeCtx(typeCtx)
        , KqpCtx(*kqpCtx)
        , RboTransformer(rboTransformer)
    {}

    // Main method of the transformer
    IGraphTransformer::TStatus DoTransform(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final;
    void Rewind() override;

private:
    NYql::TTypeAnnotationContext& TypeCtx;
    NOpt::TKqpOptimizeContext& KqpCtx;
    TKqpNewRBOTransformer& RboTransformer;
    ui64 UniqueSourceIdCounter = 0;
    ui64 UniqueColumnIdCounter = 0;
    bool RboTraceRewriteSelectStarted = false;
};

TAutoPtr<NYql::IGraphTransformer> CreateKqpRewriteSelectTransformer(const TIntrusivePtr<NOpt::TKqpOptimizeContext>& kqpCtx,
    NYql::TTypeAnnotationContext& typeCtx, TKqpNewRBOTransformer& rboTransformer);

using TWrapRboOptimization = std::function<TAutoPtr<NYql::IGraphTransformer>(TAutoPtr<NYql::IGraphTransformer>)>;

class TKqpNewRBOTransformer : public NYql::TGraphTransformerBase {
public:
    TKqpNewRBOTransformer(TIntrusivePtr<NOpt::TKqpOptimizeContext>& kqpCtx, NYql::TTypeAnnotationContext& typeCtx, TAutoPtr<NYql::IGraphTransformer>&& rboTypeAnnTransformer,
                          NYql::TKikimrTablesData& tables, const TString& cluster, const TString& database,
                          NActors::TActorSystem* actorSystem, const NMiniKQL::IFunctionRegistry& funcRegistry, TIntrusivePtr<TKqlTransformContext> transformCtx);
    // Main method of the transformer
    NYql::IGraphTransformer::TStatus DoTransform(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final;
    NThreading::TFuture<void> DoGetAsyncFuture(const NYql::TExprNode& input) final;
    TStatus DoApplyAsyncChanges(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final;
    TAutoPtr<NYql::IGraphTransformer> ExtractOptimization();
    void AddPlans(std::optional<NJson::TJsonValue> execPlan, std::optional<NJson::TJsonValue> explainPlan);

    void Rewind() override;

private:
    friend class TKqpRewriteSelectTransformer;

    TStatus RequestStatisticsAndContinue(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx);
    TStatus RequestColumnStatistics(NYql::TExprContext& ctx);
    bool SeparateOptimization = false;
    TStatus Optimize(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx);
    TStatus ContinueOptimizations(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx);
    // Restores the plans from KqpCtx.PreCboSnapshot once before rewriting the query.
    bool TryRestoreSnapshot(NYql::TExprContext& ctx);
    void WriteColumnStatisticsRequest(NKikimrKqpRbo::TColumnStatisticsRequest& proto) const;
    void ReadColumnStatisticsRequest(const NKikimrKqpRbo::TColumnStatisticsRequest& proto);
    bool IsSuitableToRequestStatistics();
    void CollectTablesAndColumnsNames(NYql::TExprContext& ctx);
    void CollectTablesAndColumnsNames(IOperator* op, const TColumnLineage& lineage);
    void CollectTablesAndColumnsNames(const TExpression& expr, const IOperator& input, const TColumnLineage& lineage);
    void CollectJoinKeysColumns(TOpJoin* join, const TColumnLineage& lineage);
    void CollectJoinKeysTuple(const TVector<const TColumnLineageEntry*>& joinKeys);
    std::optional<TVector<TString>> FindEqHeightHistogramTuple(const TString& tableName, const THashSet<TString>& columns) const;
    bool IsSuitableToCollectStatistics(IOperator* op) const;
    void ApplyColumnStatistics();
    void InitializeRBOOptimizationStages();

    NYql::TTypeAnnotationContext& TypeCtx;
    NOpt::TKqpOptimizeContext& KqpCtx;
    TAutoPtr<NYql::IGraphTransformer> RBOTypeAnnTransformer;
    const NMiniKQL::IFunctionRegistry& FuncRegistry;
    TIntrusivePtr<TKqlTransformContext> TransformCtx;

    // Explain plan holder
    std::optional<NJson::TJsonValue> PlanJson;

    // Special fields to request column statistics.
    NYql::TKikimrTablesData& Tables;
    TString Cluster;
    TString Database;
    NActors::TActorSystem* ActorSystem;
    std::shared_ptr<TColumnStatisticsSharedState> SharedState;
    NThreading::TFuture<void> ColumnStatisticsReadiness;

    THashMap<TString, THashSet<TString>> CMColumnsByTableName;
    THashMap<TString, THashSet<TString>> HistColumnsByTableName;
    THashMap<TString, THashSet<TString>> SimpleColumnsByTableName;
    THashMap<TString, THashMap<TString, TVector<TString>>> EqHeightHistTuplesByTableName;

    THashMap<TString, THashSet<TString>> RequestedCMColumns;
    THashMap<TString, THashSet<TString>> RequestedHistColumns;
    THashMap<TString, THashSet<TString>> RequestedSimpleColumns;
    THashMap<TString, THashSet<TString>> RequestedEqHeightTuples;

    // Restored roots skip the import and the stages before the snapshot checkpoint.
    bool SnapshotChecked = false;
    bool RestoredFromSnapshot = false;
    TVector<NYql::EBlockEngineMode> RestoredBlockEngineModes;

    TVector<TIntrusivePtr<TOpRoot>> Roots;
    TRuleBasedOptimizer RBO;
};

TAutoPtr<TKqpNewRBOTransformer> CreateKqpNewRBOTransformer(TIntrusivePtr<NOpt::TKqpOptimizeContext>& kqpCtx, NYql::TTypeAnnotationContext& typeCtx,
                                                       TAutoPtr<NYql::IGraphTransformer>&& rboTypeAnnTransformer, NYql::TKikimrTablesData& tables,
                                                       const TString& cluster, const TString& database, NActors::TActorSystem* actorSystem,
                                                       const NMiniKQL::IFunctionRegistry& funcRegistry, TIntrusivePtr<TKqlTransformContext> transformCtx);

// Runs the RBO optimization as a separate stage that wrapOptimization can replace; returns rbo unchanged without a wrapper.
TAutoPtr<NYql::IGraphTransformer> WrapKqpNewRBOOptimization(TAutoPtr<TKqpNewRBOTransformer> rbo, TWrapRboOptimization wrapOptimization);

class TKqpRBOCleanupTransformer : public NYql::TSyncTransformerBase {
public:
    TKqpRBOCleanupTransformer(NYql::TTypeAnnotationContext& typeCtx)
        : TypeCtx(typeCtx) {
    }

    // Main method of the transformer
    NYql::IGraphTransformer::TStatus DoTransform(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) final;
    void Rewind() override;

private:
    NYql::TTypeAnnotationContext& TypeCtx;
};

TAutoPtr<NYql::IGraphTransformer> CreateKqpRBOCleanupTransformer(NYql::TTypeAnnotationContext& typeCtx);

TExprNode::TPtr RewriteSelect(const TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& typeCtx, const TKqpOptimizeContext& kqpCtx,
                              ui64& uniqueSourceIdCounter, ui64& uniqueColumnIdCounter, THashMap<const TExprNode*, TExprNode::TPtr>& translated,
                              bool generateRoot = false);

TExprNode::TPtr RewriteTableEffect(const TExprNode::TPtr& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx, ui64& uniqueSourceIdCounter);

} // namespace NKikimr::NKqp
