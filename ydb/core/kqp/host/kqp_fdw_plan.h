#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>

namespace NKikimr::NKqp {

bool BuildFdwPlanKey(NYql::TKikimrQueryContext& query, NYql::TExprContext& ctx);

TAutoPtr<NYql::IGraphTransformer> WrapFdwPlanOptimizer(
    TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types);

}
