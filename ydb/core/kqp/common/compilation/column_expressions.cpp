#include "column_expressions.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>

namespace NKikimr::NKqp {

namespace {

void CopyColumnType(NKikimrSchemeOp::TColumnDescription& column, const NKikimrSchemeOp::TColumnDescription& source) {
    column.SetName(source.GetName());
    column.SetType(source.GetType());
    column.SetNotNull(source.GetNotNull());
    if (source.HasTypeInfo()) {
        column.MutableTypeInfo()->CopyFrom(source.GetTypeInfo());
    }
}

} // namespace

NPrivateEvents::TEvValidateColumnExpressionsRequest::TEvValidateColumnExpressionsRequest(
    const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline, const THashSet<TString>* columnsToValidate)
{
    auto& input = *Record.MutableInput();
    Record.SetDeadlineMicros(deadline.MicroSeconds());

    const auto validate = [&](const NKikimrSchemeOp::TColumnDescription& column) {
        return column.HasDefaultFromExpression()
            && (!columnsToValidate || columnsToValidate->contains(column.GetName()));
    };
    for (const auto& source : schema.GetColumns()) {
        if (!validate(source)) {
            continue;
        }

        const auto& definition = source.GetDefaultFromExpression();
        auto& column = *(definition.GetWritable() ? input.AddArbitraryDefaults() : input.AddGenerated());
        CopyColumnType(column, source);
        *column.MutableDefaultFromExpression() = definition;
        if (definition.GetWritable()) {
            // DEFAULT has no row dependencies. Normalize schema metadata here;
            // direct wire requests must already satisfy this invariant.
            column.MutableDefaultFromExpression()->ClearDependencyColumnNames();
        }
    }

    if (!input.GeneratedSize()) {
        return;
    }

    for (const auto& source : schema.GetColumns()) {
        if (validate(source)) {
            continue;
        }
        auto& column = *input.AddContextColumns();
        CopyColumnType(column, source);
        if (source.HasDefaultFromExpression() && !source.GetDefaultFromExpression().GetWritable()) {
            column.MutableDefaultFromExpression()->SetWritable(false);
        }
    }
}

} // namespace NKikimr::NKqp
