#pragma once

#include "schemeshard_info_types.h"

#include <ydb/core/protos/generated_column.pb.h>

namespace NKikimr::NSchemeShard {

bool CheckCreateTableColumnConstraints(const NKikimrSchemeOp::TTableDescription& table, TString& error);
bool CheckReplicaImportColumnExpressions(const NKikimrSchemeOp::TTableDescription& table, TString& error);
bool ValidateTtlColumnExpression(const TString& columnName, bool virtualGenerated, TString& error);

inline bool IsVirtualGeneratedColumn(const TTableInfo::TColumn& column) {
    if (column.DefaultKind != ETableColumnDefaultKind::FromExpression) {
        return false;
    }

    NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
    return generatedDesc.ParseFromString(column.DefaultValue) && !generatedDesc.GetStored();
}

} // namespace NKikimr::NSchemeShard
