#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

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
    using TMetadata = NYql::IKikimrGateway::TTableMetadataResult;
    struct TTableLoader {
        std::function<NThreading::TFuture<TMetadata>(const TString&)> Schema;
        std::function<NThreading::TFuture<TMetadata>(const NYql::TKikimrTableMetadataPtr&)> Statistics;
    };

    TGenericPlanner(std::shared_ptr<const TGenericPlanSettings> settings, TTableBindings::TPtr bindings, TStringBuf logicalText)
        : Settings(std::move(settings))
        , Bindings(std::move(bindings))
        , LogicalText(logicalText)
    {}

    static TIntrusivePtr<TAsyncQueryResult> ReuseOrPrepare(std::shared_ptr<TGenericPlanner> planner,
        TTableLoader loader, const TString& sql, TCompileTrace::TPtr trace,
        TPrepare prepare);

    // A prepared query becomes a plan only if both its program and its optimizer input fit.
    void SetProgram(const NYql::TExprNode::TPtr& program);
    static void CheckOptimizerInput(NOpt::TKqpOptimizeContext& opt, const NYql::TTypeAnnotationContext& types);
    void Capture(const NKikimrKqp::TPreparedQuery& query, const NYql::TKikimrTablesData& tables, bool allowCache,
        const TMaybe<TString>& commandTagName);

    TGenericPlanResult TakeResult() { return std::exchange(Result, {}); }

private:
    class TReuse;

    const std::shared_ptr<const TGenericPlanSettings> Settings;
    const TTableBindings::TPtr Bindings;
    const TString LogicalText;
    bool ProgramFits = false;
    bool InputFits = false;
    bool CompareStatistics = false;
    const NYql::TTypeAnnotationContext* Types = nullptr;
    TGenericPlanResult Result;
};

// Bind storage operands before the physical build. Row member names remain stable across tables.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session);

}
