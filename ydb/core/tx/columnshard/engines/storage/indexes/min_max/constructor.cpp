#include "constructor.h"
#include "meta.h"

#include <ydb/core/tx/schemeshard/olap/schema/schema.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes::NMinMax {

std::shared_ptr<NKikimr::NOlap::NIndexes::IIndexMeta> TIndexConstructor::DoCreateIndexMeta(
    const ui32 indexId, const TString& indexName, const NSchemeShard::TOlapSchema& currentSchema, NSchemeShard::IErrorCollector& errors) const {
    ui32 columnId = 0;
    {
        auto* columnInfo = currentSchema.GetColumns().GetByName(ColumnName);
        if (!columnInfo) {
            errors.AddError(
                Sprintf("tried to create min_max index for column %s, but this column doesn't exist in target table", ColumnName.c_str()));
            return nullptr;
        }
        if (!TIndexMeta::IsAvailableType(columnInfo->GetType())) {
            errors.AddError(Sprintf("inappropriate column type for min_max index: %s", columnInfo->GetTypeName().c_str()));
            return nullptr;
        }
        columnId = columnInfo->GetId();
    }
    return std::make_shared<NMinMax::TIndexMeta>(indexId, indexName, GetStorageId().value_or(NBlobOperations::TGlobal::LocalMetadataStorageId),
        GetInheritPortionStorage().value_or(false), columnId, DataExtractor);
}

NKikimr::TConclusionStatus TIndexConstructor::DoDeserializeFromJson(const NJson::TJsonValue& jsonInfo) {
    if (auto conc = DataExtractor.DeserializeFromJson(jsonInfo["data_extractor"]); conc.IsFail()) {
        return conc;
    }
    YDB_LOG_VERIFY(DataExtractor);
    if (!jsonInfo.Has("column_name")) {
        return TConclusionStatus::Fail("column_name must be present in min_max index features");
    }
    if (!jsonInfo["column_name"].GetString(&ColumnName)) {
        return TConclusionStatus::Fail("column_name must be present in min_max index features as string");
    }
    if (ColumnName.empty()) {
        return TConclusionStatus::Fail("min_max column_name cannot be empty");
    }
    return TConclusionStatus::Success();
}

NKikimr::TConclusionStatus TIndexConstructor::DoDeserializeFromProto(const NKikimrSchemeOp::TOlapIndexRequested& proto) {
    if (!proto.HasMinMaxIndex()) {
        const TString errorMessage = "Not found MinMaxIndex section in proto: \"" + proto.DebugString() + "\"";
        YDB_LOG_ERROR("",
            {"problem", errorMessage});
        return TConclusionStatus::Fail(errorMessage);
    }
    auto& bIndex = proto.GetMinMaxIndex();
    ColumnName = bIndex.GetColumnName();
    if (ColumnName.empty()) {
        return TConclusionStatus::Fail("min_max column_name cannot be empty");
    }
    if (!DataExtractor.DeserializeFromProto(bIndex.GetDataExtractor())) {
        return TConclusionStatus::Fail("cannot parse data extractor: " + bIndex.GetDataExtractor().DebugString());
    }
    YDB_LOG_VERIFY(DataExtractor.HasObject());
    return TConclusionStatus::Success();
}

void TIndexConstructor::DoSerializeToProto(NKikimrSchemeOp::TOlapIndexRequested& proto) const {
    auto* filterProto = proto.MutableMinMaxIndex();
    YDB_LOG_VERIFY(!!ColumnName,
        {"problem", "not initialized min_max index info trying to serialize"});
    filterProto->SetColumnName(ColumnName);
    *filterProto->MutableDataExtractor() = DataExtractor.SerializeToProto();
}

}   // namespace NKikimr::NOlap::NIndexes::NMinMax
