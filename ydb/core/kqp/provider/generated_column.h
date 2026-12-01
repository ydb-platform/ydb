#pragma once

#include <ydb/core/kqp/host/kqp_translate.h>

#include <yql/essentials/ast/yql_expr.h>
#include <util/datetime/base.h>

namespace NKikimrSchemeOp {
class TTableDescription;
}

namespace NYql {

// Compiles the stored SQL text of a GENERATED column into
// a normalized `(lambda '(row) <expr>)` whose single argument is the table row
TExprNode::TPtr CompileGeneratedExpr(const TString& exprText, const TString& columnName, const TString& cluster,
    EKikimrQueryType queryType, const TKikimrConfiguration& config, TExprContext& ctx, const IModuleResolver::TPtr& moduleResolver);

Ydb::StatusIds::StatusCode ValidateTableGeneratedExpressions(NKikimrSchemeOp::TTableDescription& table,
    const TString& cluster, const TKikimrConfiguration& config, TExprContext& ctx, TTypeAnnotationContext& types, TInstant deadline);

}   // namespace NYql
