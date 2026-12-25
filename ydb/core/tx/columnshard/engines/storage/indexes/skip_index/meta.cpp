#include "meta.h"

#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>

#include <yql/essentials/public/udf/udf_data_type.h>

namespace NKikimr::NOlap::NIndexes {

bool TSkipIndex::HasCompatibleDateValueType(
    const arrow::Scalar& value, const NArrow::NSSA::TIndexCheckOperation& op, const TIndexInfo& info) const {
    const auto& column = info.GetColumnFeaturesVerified(GetColumnId());
    const auto typeId = column.GetTypeInfo().GetTypeId();
    const auto slot = NYql::NUdf::FindDataSlot(typeId);
    if (!slot || !(NYql::NUdf::GetDataTypeInfo(*slot).Features & NYql::NUdf::DateType)) {
        return true;
    }
    if (op.GetRightTypeId() && *op.GetRightTypeId() != typeId) {
        return false;
    }
    if (typeId == NScheme::NTypeIds::Datetime64 || typeId == NScheme::NTypeIds::Timestamp64) {
        return op.GetRightTypeId().has_value() && value.type->id() == column.GetArrowField()->type()->id();
    }
    const auto valueType = value.type->id();
    if (typeId == NScheme::NTypeIds::Timestamp) {
        return valueType == arrow::Type::UINT64;
    }
    if (typeId == NScheme::NTypeIds::Date || typeId == NScheme::NTypeIds::Date32 || typeId == NScheme::NTypeIds::Datetime) {
        return valueType == column.GetArrowField()->type()->id();
    }
    return true;
}

}   // namespace NKikimr::NOlap::NIndexes
