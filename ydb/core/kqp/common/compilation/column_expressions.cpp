#include "column_expressions.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr::NKqp {

namespace {

NKikimrKqp::TColumnExpressionValidationInput MakeValidationInput(const NKikimrSchemeOp::TTableDescription& schema) {
    NKikimrKqp::TColumnExpressionValidationInput input;
    input.MutableColumns()->Reserve(schema.ColumnsSize());
    for (const auto& source : schema.GetColumns()) {
        auto& column = *input.AddColumns();
        column.SetName(source.GetName());
        column.SetType(source.GetType());
        column.SetNotNull(source.GetNotNull());
        if (source.HasTypeInfo()) {
            column.MutableTypeInfo()->CopyFrom(source.GetTypeInfo());
        }

        if (source.HasDefaultFromExpression()) {
            const auto& definition = source.GetDefaultFromExpression();
            auto& expression = *column.MutableExpression();
            expression.SetWritable(definition.GetWritable());
            expression.SetStored(definition.GetStored());

            auto& sql = *expression.MutableSql();
            sql.SetText(definition.GetExprText());
            sql.SetVersion(definition.GetExprTextVersion());
        }
    }
    return input;
}

} // namespace

NPrivateEvents::TEvValidateColumnExpressionsRequest::TEvValidateColumnExpressionsRequest(
    const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline)
{
    *Record.MutableInput() = MakeValidationInput(schema);
    Record.SetDeadlineMicros(deadline.MicroSeconds());
}

NKikimrSchemeOp::TTableDescription MakeValidatedColumnDependencies(const NKikimrKqp::TColumnExpressionValidationResult& result) {
    NKikimrSchemeOp::TTableDescription dependencies;
    for (const auto& column : result.GetColumns()) {
        auto& validated = *dependencies.AddColumns();
        validated.SetName(column.GetName());
        validated.MutableDefaultFromExpression()->MutableDependencyColumnNames()->CopyFrom(column.GetDependencies());
    }
    return dependencies;
}

} // namespace NKikimr::NKqp
