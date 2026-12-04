#pragma once

#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>

namespace NKikimr::NKqp {

struct TKqlTransformContext;

bool BuildFdwPlanKey(NYql::TKikimrQueryContext& query, const NYql::NNodes::TKiDataQueryBlocks& blocks, NYql::TExprContext& ctx);

// Switches the compiled query from FDW slot names to the real pool tables: renames the loaded
// metadata and every atom that spells a slot path. Runs once before the physical build.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindFdwSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session, TKqlTransformContext* newRbo = nullptr);

TAutoPtr<NYql::IGraphTransformer> WrapFdwPlanOptimizer(
    TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types,
    TKqlTransformContext* newRbo = nullptr);

}
