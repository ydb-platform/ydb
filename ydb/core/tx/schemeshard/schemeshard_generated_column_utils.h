#pragma once

#include "schemeshard_info_types.h"

#include <ydb/core/protos/generated_column.pb.h>

namespace NKikimr::NSchemeShard {

inline bool IsVirtualGeneratedColumn(const TTableInfo::TColumn& column) {
    if (column.DefaultKind != ETableColumnDefaultKind::FromExpression) {
        return false;
    }

    NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
    return generatedDesc.ParseFromString(column.DefaultValue) && !generatedDesc.GetStored();
}

inline void FillDataShardColumnDefault(const TTableInfo::TColumn& column, NKikimrSchemeOp::TColumnDescription& descr) {
    if (column.DefaultKind == ETableColumnDefaultKind::FromSequence) {
        descr.SetDefaultFromSequence(column.DefaultValue);
    } else if (column.DefaultKind == ETableColumnDefaultKind::FromExpression) {
        NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
        Y_ENSURE(expression.ParseFromString(column.DefaultValue));
        if (expression.GetStored() && (!expression.GetWritable() || column.IsBuildInProgress)) {
            descr.MutableDefaultFromExpression()->Swap(&expression);
        }
    }
}

inline bool ValidateStoredGeneratedSerialDependency(
    const TTableInfo::TColumn& dependency, const TString& generatedColumnName, TString& error)
{
    if (dependency.DefaultKind == ETableColumnDefaultKind::FromSequence) {
        error = TStringBuilder() << "STORED generated column '" << generatedColumnName
            << "' cannot depend on Serial column '" << dependency.Name << "'";
        return false;
    }
    return true;
}

} // namespace NKikimr::NSchemeShard
