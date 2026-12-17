#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <util/stream/str.h>

namespace NKikimr::NKqp {

struct TKqlTransformContext;

bool CollectGenericPlanInputs(NYql::TKikimrQueryContext& query, const NYql::NNodes::TKiDataQueryBlocks& blocks, NYql::TExprContext& ctx);

// Bind storage operands before the physical build. Row member names remain stable across tables.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session);

TAutoPtr<NYql::IGraphTransformer> WrapGenericPlan(
    TAutoPtr<NYql::IGraphTransformer> prepare, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types,
    TKqlTransformContext& transform, bool newRbo);

}
