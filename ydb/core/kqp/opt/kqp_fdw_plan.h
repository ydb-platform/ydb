#pragma once

#include <ydb/core/kqp/common/simple/fdw_plan.h>
#include <ydb/core/kqp/common/simple/table_bindings.h>
#include <ydb/core/kqp/provider/yql_kikimr_expr_nodes.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <util/stream/str.h>

namespace NKikimr::NKqp {

struct TKqlTransformContext;

// Schema signature of a bound table with its indexes, as the generic plan key records it.
bool DescribeBoundTable(const NYql::TKikimrTableMetadata& root, bool compareStatistics, TStringOutput& out, TVector<TFdwTableSize>& sizes);

// Metadata by canonical physical path: the bound tables, the fixed tables of the plan and the index
// implementation tables of both.
using TFdwLoadedTables = THashMap<TString, NYql::TKikimrTableMetadataPtr>;

// Binds a plan found by text to the tables of the current request, outside the compiler. Checks the
// bound tables against the plan's signature and sizes and the fixed tables against their recorded
// identity, then fills the physical query with real paths, IDs and versions, the table operations and
// infos, and renders the logical names in the public texts. On failure `reason` says why.
bool BindFdwPlanOutsideCompiler(const TFdwGenericPlan& plan, const TTableBindings& bindings, const TFdwLoadedTables& loaded,
    bool compareStatistics, NKikimrKqp::TPreparedQuery& prepared, TString& reason);

bool BuildFdwPlanKey(NYql::TKikimrQueryContext& query, const NYql::NNodes::TKiDataQueryBlocks& blocks, NYql::TExprContext& ctx);

// Bind storage operands before the physical build. Row member names remain stable across tables.
TAutoPtr<NYql::IGraphTransformer> CreateKqpBindFdwSlotsTransformer(
    TIntrusivePtr<NYql::TKikimrSessionContext> session);

TAutoPtr<NYql::IGraphTransformer> WrapFdwPhysicalPlan(
    TAutoPtr<NYql::IGraphTransformer> prepare, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
    TIntrusivePtr<NYql::TKikimrSessionContext> session, const TString& cluster, NYql::TTypeAnnotationContext& types,
    TKqlTransformContext& transform, bool newRbo);

}
