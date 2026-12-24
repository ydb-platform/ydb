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

} // namespace NKikimr::NSchemeShard
