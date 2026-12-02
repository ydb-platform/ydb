#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>

namespace NKikimr::NKqp {

struct TKqlTransformContext;

bool BuildFdwPlanKey(NYql::TKikimrQueryContext& query, const NYql::NNodes::TKiDataQueryBlocks& blocks, NYql::TExprContext& ctx);

TAutoPtr<NYql::IGraphTransformer> WrapFdwPlanOptimizer(
    TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types,
    TKqlTransformContext* newRbo = nullptr);

}
