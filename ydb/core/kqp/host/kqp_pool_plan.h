#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>

namespace NKikimr::NKqp {

std::shared_ptr<TPoolPlanRequest> PrepareFdwPlanRequest(const NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx,
    const TGetFdwPlanRequest& getRequest);

TAutoPtr<NYql::IGraphTransformer> WrapPoolPlanOptimizer(
    TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types);

}
