#include "validator.h"

#include <ydb/core/tx/columnshard/blobs_action/common/const.h>
#include <ydb/core/tx/schemeshard/common/validation.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/tiering/tier/object.h>

namespace NKikimr::NSchemeShard {

namespace {
static inline bool IsDropped(const TOlapColumnsDescription::TColumn& col) {
    Y_UNUSED(col);
    return false;
}

static inline NScheme::TTypeInfo GetType(const TOlapColumnsDescription::TColumn& col) {
    return col.GetType();
}

}

bool TTTLValidator::ValidateColumnTableTtl(const NKikimrSchemeOp::TColumnDataLifeCycle::TTtl& ttl, const TOlapIndexesDescription& indexes, const THashMap<ui32, TOlapColumnsDescription::TColumn>& sourceColumns, const THashMap<ui32, TOlapColumnsDescription::TColumn>& alterColumns, const THashMap<TString, ui32>& colName2Id, const TOperationContext& context, IErrorCollector& errors) {
    const TString colName = ttl.GetColumnName();

    auto it = colName2Id.find(colName);
    if (it == colName2Id.end()) {
        errors.AddError(Sprintf("Cannot enable TTL on unknown column: '%s'", colName.data()));
        return false;
    }

    const TOlapColumnsDescription::TColumn* column = nullptr;
    const ui32 colId = it->second;
    if (alterColumns.contains(colId)) {
        column = &alterColumns.at(colId);
    } else if (sourceColumns.contains(colId)) {
        column = &sourceColumns.at(colId);
    } else {
        Y_ABORT("Unknown column");
    }

    if (IsDropped(*column)) {
        errors.AddError(Sprintf("Cannot enable TTL on dropped column: '%s'", colName.data()));
        return false;
    }
    if (column->GetDefaultValue().GetValue()) {
        errors.AddError("Default value is not supported for the TTL column");
        return false;
    }

    if (ttl.HasExpireAfterBytes()) {
        errors.AddError("TTL with eviction by size is not supported yet");
        return false;
    }

    auto unit = ttl.GetColumnUnit();

    const auto& columnType = GetType(*column);
    switch (columnType.GetTypeId()) {
        case NScheme::NTypeIds::DyNumber:
        case NScheme::NTypeIds::Date32:
        case NScheme::NTypeIds::Datetime64:
        case NScheme::NTypeIds::Timestamp64:
            if (!AppDataVerified().FeatureFlags.GetEnableColumnShardExtendedTtlTypes()) {
                errors.AddError("TTL on DyNumber, Date32, Datetime64 and Timestamp64 in column tables is disabled");
                return false;
            }
            break;
        case NScheme::NTypeIds::Pg:
            errors.AddError("Unsupported column type for TTL in column tables");
            return false;
        default:
            break;
    }

    TString errStr;
    if (!NValidation::TTTLValidator::ValidateUnit(columnType, unit, errStr)) {
        errors.AddError(errStr);
        return false;
    }
    if (!NValidation::TTTLValidator::ValidateTiers(ttl.GetTiers(), errStr)) {
        errors.AddError(errStr);
        return false;
    }
    for (const auto& tier : ttl.GetTiers()) {
        if (tier.HasMoveToTier()) {
            errors.AddError("MoveToTier is supported only for row tables");
            return false;
        }
    }
    if (!AppDataVerified().FeatureFlags.GetEnableTieringInColumnShard()) {
        for (const auto& tier : ttl.GetTiers()) {
            if (tier.HasEvictToExternalStorage()) {
                errors.AddError(NKikimrScheme::StatusPreconditionFailed, "Tiering functionality is disabled for OLAP tables");
                return false;
            }
        }
    }
    {
        bool correct = false;
        if (column->GetKeyOrder() && *column->GetKeyOrder() == 0) {
            correct = true;
        } else {
            for (auto&& [_, i] : indexes.GetIndexes()) {
                auto proto = i.GetIndexMeta().SerializeToProto();
                if (proto.HasMinMaxIndex() && proto.GetMinMaxIndex().GetColumnId() == column->GetId()) {
                    const TString& storageId = proto.GetStorageId();
                    if (storageId != NKikimr::NOlap::NBlobOperations::TGlobal::LocalMetadataStorageId || proto.GetInheritPortionStorage()) {
                        errors.AddError(Sprintf(
                            "tried to use min_max index '%s' on column '%s' for TTL, failed because min_max index for tiering should be stored in LocalDB, "
                            "i.e. have storage_id='%s' and inherit_portion_storage=false, but it has storage_id='%s' and inherit_portion_storage=%s",
                            proto.GetName().c_str(), colName.c_str(),
                            NKikimr::NOlap::NBlobOperations::TGlobal::LocalMetadataStorageId.c_str(),
                            storageId.c_str(), proto.GetInheritPortionStorage() ? "true" : "false"));
                        return false;
                    }
                    correct = true;
                    break;
                }
            }
        }
        if (!correct) {
            errors.AddError(Sprintf("TTL column must either be the first PK column, or have a MIN_MAX index; none of these conditions are satisfied for '%s', so it can't be used as TTL column", colName.c_str()));
            return false;
        }
    }

    for (const auto& tier : ttl.GetTiers()) {
        if (!tier.HasEvictToExternalStorage()) {
            continue;
        }

        if (tier.GetEvictToExternalStorage().HasObjectKeyPrefix()) {
            if (!AppDataVerified().FeatureFlags.GetEnableTieringObjectKeyTree()) {
                errors.AddError(NKikimrScheme::StatusPreconditionFailed, "Tree object keys are disabled for OLAP tiering");
                return false;
            }

            if (tier.GetEvictToExternalStorage().GetObjectKeyPrefix().size() > 800) {
                errors.AddError("Tiering object key prefix must not exceed 800 bytes");
                return false;
            }
        }

        const TString& tierPathString = tier.GetEvictToExternalStorage().GetStorage();
        TPath tierPath = TPath::Resolve(tierPathString, context.SS);
        if (!tierPath.IsResolved() || tierPath.IsDeleted() || tierPath.IsUnderDeleting()) {
            errors.AddError("Object not found: " + tierPathString);
            return false;
        }
        if (!tierPath->IsExternalDataSource()) {
            errors.AddError("Not an external data source: " + tierPathString);
            return false;
        }
        {
            auto* findExternalDataSource = context.SS->ExternalDataSources.FindPtr(tierPath->PathId);
            YDB_LOG_VERIFY(findExternalDataSource);
            NKikimrSchemeOp::TExternalDataSourceDescription proto;
            (*findExternalDataSource)->FillProto(proto, false);
            if (auto status = NColumnShard::NTiers::TTierConfig().DeserializeFromProto(proto); status.IsFail()) {
                errors.AddError("Cannot use external data source \"" + tierPathString + "\" for tiering: " + status.GetErrorMessage());
                return false;
            }
        }
    }

    return true;
}

}
