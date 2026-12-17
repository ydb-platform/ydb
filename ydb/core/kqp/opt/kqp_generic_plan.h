#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <utility>

namespace NKikimr::NKqp {

struct TKqlTransformContext;
namespace NOpt {
struct TKqpOptimizeContext;
}

// One planner per compilation attempt. The host supplies the parsed program, the runner
// supplies the optimizer input, and only the outcome crosses back to the compile actor.
class TGenericPlanner {
public:
    explicit TGenericPlanner(std::shared_ptr<const TGenericPlanSettings> settings)
        : Settings(std::move(settings))
    {}

    void SetProgram(TStringBuf sql, size_t literalBytes, NYql::TExprNode::TPtr program);
    TGenericPlanResult TakeResult() { return std::exchange(Result, {}); }

    static bool Prepare(NOpt::TKqpOptimizeContext& opt, const NYql::NNodes::TKiDataQueryBlocks& blocks);
    static TAutoPtr<NYql::IGraphTransformer> Wrap(
        TAutoPtr<NYql::IGraphTransformer> prepare, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types,
        TKqlTransformContext& transform, bool newRbo);

private:
    const std::shared_ptr<const TGenericPlanSettings> Settings;
    TString LogicalText;
    NYql::TExprNode::TPtr Program;
    TVector<TString> Paths;
    TGenericPlanResult Result;
};

// Bind storage operands before the physical build. Row member names remain stable across tables.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session);


}
