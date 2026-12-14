#include "column_expressions.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr::NKqp {

namespace {

using TValidationInput = NKikimrKqp::TColumnExpressionValidationInput;

void FillColumn(TValidationInput::TColumn& column, const NKikimrSchemeOp::TColumnDescription& source) {
    column.SetName(source.GetName());
    column.SetType(source.GetType());
    column.SetNotNull(source.GetNotNull());
    if (source.HasTypeInfo()) {
        column.MutableTypeInfo()->CopyFrom(source.GetTypeInfo());
    }
}

TValidationInput MakeValidationInput(const NKikimrSchemeOp::TTableDescription& schema,
    const THashSet<TString>* columnsToValidate)
{
    NKikimrKqp::TColumnExpressionValidationInput input;
    const auto validate = [&](const NKikimrSchemeOp::TColumnDescription& column) {
        return column.HasDefaultFromExpression()
            && (!columnsToValidate || columnsToValidate->contains(column.GetName()));
    };
    for (const auto& source : schema.GetColumns()) {
        if (!validate(source)) {
            continue;
        }

        const auto& definition = source.GetDefaultFromExpression();
        const auto fill = [&](auto& expression) {
            FillColumn(*expression.MutableColumn(), source);
            auto& sql = *expression.MutableSql();
            sql.SetText(definition.GetExprText());
            sql.SetVersion(definition.GetExprTextVersion());
        };
        if (definition.GetWritable()) {
            fill(*input.AddArbitraryDefaults());
        } else {
            auto& expression = *input.MutableGenerated()->AddExpressions();
            fill(expression);
            expression.SetStored(definition.GetStored());
        }
    }

    if (input.HasGenerated()) {
        for (const auto& source : schema.GetColumns()) {
            if (validate(source)) {
                continue;
            }
            auto& dependency = *input.MutableGenerated()->AddDependencyColumns();
            FillColumn(*dependency.MutableColumn(), source);
            dependency.SetGenerated(source.HasDefaultFromExpression() && !source.GetDefaultFromExpression().GetWritable());
        }
    }
    return input;
}

} // namespace

NPrivateEvents::TEvValidateColumnExpressionsRequest::TEvValidateColumnExpressionsRequest(
    const NKikimrSchemeOp::TTableDescription& schema, TInstant deadline, const THashSet<TString>* columnsToValidate)
{
    *Record.MutableInput() = MakeValidationInput(schema, columnsToValidate);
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
