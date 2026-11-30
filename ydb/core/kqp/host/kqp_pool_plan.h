#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_provider.h>

namespace NKikimr::NKqp {

TAutoPtr<NYql::IGraphTransformer> WrapPoolPlanOptimizer(
    TAutoPtr<NYql::IGraphTransformer> optimizer,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types);

}
