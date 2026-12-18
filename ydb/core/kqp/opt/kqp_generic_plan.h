#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <functional>
#include <utility>

namespace NKikimr::NKqp {

namespace NOpt {
struct TKqpOptimizeContext;
}

// One planner per compilation of a generic query. If the query starts with a table bindings pragma,
// the planner looks for a stored plan by the text after the pragma and binds it to the tables of the
// request. When none fits, the query is prepared as usual and the planner captures the result.
class TGenericPlanner {
public:
    using TQueryResult = NYql::IKikimrGateway::TQueryResult;
    using TAsyncQueryResult = NYql::IKikimrAsyncResult<TQueryResult>;
    using TPrepare = std::function<TIntrusivePtr<TAsyncQueryResult>()>;

    explicit TGenericPlanner(std::shared_ptr<const TGenericPlanSettings> settings)
        : Settings(std::move(settings))
    {}

    static TIntrusivePtr<TAsyncQueryResult> ReuseOrPrepare(std::shared_ptr<TGenericPlanner> planner,
        TIntrusivePtr<NYql::IKikimrGateway> gateway, const TString& cluster, const TString& sql, TCompileTrace::TPtr trace,
        TPrepare prepare);

    // A prepared query becomes a plan only if both its program and its optimizer input fit.
    void SetProgram(const NYql::TExprNode::TPtr& program);
    static void CheckOptimizerInput(NOpt::TKqpOptimizeContext& opt, const NYql::TTypeAnnotationContext& types);
    void Capture(const NKikimrKqp::TPreparedQuery& query, const NYql::TKikimrTablesData& tables, bool allowCache,
        const TMaybe<TString>& commandTagName);

    bool DeclaresBindings() const { return Bindings != nullptr; }
    TGenericPlanResult TakeResult() { return std::exchange(Result, {}); }

private:
    class TReuse;

    const std::shared_ptr<const TGenericPlanSettings> Settings;
    TTableBindings::TPtr Bindings;
    TString LogicalText;
    TString Cluster;
    bool ProgramFits = false;
    bool InputFits = false;
    bool CompareStatistics = false;
    const NYql::TTypeAnnotationContext* Types = nullptr;
    TGenericPlanResult Result;
};

// Result columns of a bound table are qualified by its physical path for the client.
void ResolveResultColumns(NKqpProto::TKqpPhyQuery& query, const TTableBindings& bindings);

// Bind storage operands before the physical build. Row member names remain stable across tables.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session);

}
