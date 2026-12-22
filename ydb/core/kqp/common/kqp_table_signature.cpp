#include "kqp_table_signature.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>

#include <util/ysaveload.h>

namespace NKikimr::NKqp {

bool TryAppendTableSignature(IOutputStream& out, const NYql::TKikimrTableMetadata& meta) {
    // The pool uses row tables. Other storage types bypass generic plan reuse.
    if (!meta.DoesExist || meta.Kind != NYql::EKikimrTableKind::Datashard || meta.TableType != NYql::ETableType::Table
        || meta.StoreType != NYql::EStoreType::Row || meta.Temporary || !meta.SysView.empty()
        || !meta.Attributes.empty() || meta.WritesToTableAreDisabled) {
        return false;
    }
    ::SaveMany(&out, meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns);
    ::Save(&out, meta.Columns.size());
    for (const auto& [name, column] : meta.Columns) {
        // Reuse skips type annotation, including write checks and expression compilation.
        if (column.IsBuildInProgress || column.SetNotNullInProgress || column.DefaultExpression) {
            return false;
        }
        NKikimrKqp::TKqpColumnMetadataProto proto;
        column.ToMessage(&proto);
        ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
    }
    return true;
}

} // namespace NKikimr::NKqp
