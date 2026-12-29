#pragma once
#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/scheme_types/scheme_type_registry.h>
#include <ydb/core/tx/columnshard/engines/scheme/defaults/common/scalar.h>
#include <ydb/core/tx/schemeshard/olap/common/common.h>

namespace NKikimr::NSchemeShard::NOlap::NAlter {

class TConverterModifyToAlter {
private:
    TConclusionStatus ParseFromDSRequest(const NKikimrSchemeOp::TTableDescription& dsDescription, NKikimrSchemeOp::TAlterColumnTable& olapDescription) const {
        if (dsDescription.GetPartitionConfig().TiersSize()) {
            return TConclusionStatus::Fail("TIER is not supported for column tables");
        }

        olapDescription.SetName(dsDescription.GetName());

        if (dsDescription.HasTTLSettings()) {
            auto& tableTtl = dsDescription.GetTTLSettings();
            NKikimrSchemeOp::TColumnDataLifeCycle* alterTtl = olapDescription.MutableAlterTtlSettings();
            if (tableTtl.HasEnabled()) {
                auto& enabled = tableTtl.GetEnabled();
                auto* alterEnabled = alterTtl->MutableEnabled();
                if (enabled.HasColumnName()) {
                    alterEnabled->SetColumnName(enabled.GetColumnName());
                }
                if (enabled.HasExpireAfterSeconds()) {
                    alterEnabled->SetExpireAfterSeconds(enabled.GetExpireAfterSeconds());
                }
                if (enabled.HasColumnUnit()) {
                    alterEnabled->SetColumnUnit(enabled.GetColumnUnit());
                }
                *alterEnabled->MutableTiers() = enabled.GetTiers();
            } else if (tableTtl.HasDisabled()) {
                alterTtl->MutableDisabled();
            }
        }

        for (auto&& dsColumn : dsDescription.GetColumns()) {
            NKikimrSchemeOp::TAlterColumnTableSchema* alterSchema = olapDescription.MutableAlterSchema();
            // Columns with Type are additions; columns without Type are alterations of existing columns
            // (e.g. DROP NOT NULL).
            if (dsColumn.HasType()) {
                NKikimrSchemeOp::TOlapColumnDescription* olapColumn = alterSchema->AddAddColumns();
                auto parse = ParseFromDSRequest(dsColumn, *olapColumn);
                if (parse.IsFail()) {
                    return parse;
                }
            } else {
                NKikimrSchemeOp::TOlapColumnDiff* olapColumn = alterSchema->AddAlterColumns();
                auto parse = ParseFromDSRequest(dsColumn, *olapColumn);
                if (parse.IsFail()) {
                    return parse;
                }
            }
        }

        for (auto&& dsColumn : dsDescription.GetDropColumns()) {
            NKikimrSchemeOp::TAlterColumnTableSchema* alterSchema = olapDescription.MutableAlterSchema();
            NKikimrSchemeOp::TOlapColumnDescription* olapColumn = alterSchema->AddDropColumns();
            auto parse = ParseFromDSRequest(dsColumn, *olapColumn);
            if (parse.IsFail()) {
                return parse;
            }
        }

        for (auto&& family : dsDescription.GetPartitionConfig().GetColumnFamilies()) {
            NKikimrSchemeOp::TAlterColumnTableSchema* alterSchema = olapDescription.MutableAlterSchema();
            alterSchema->AddAddColumnFamily()->CopyFrom(family);
        }

        if (dsDescription.MultiColumnStatisticsSize() || dsDescription.DropMultiColumnStatisticsSize()) {
            if (dsDescription.HasDetailedMetricsSettings()) {
                return TConclusionStatus::Fail("Metrics settings are not supported for column tables");
            }
            if (dsDescription.GetPartitionConfig().ByteSizeLong() != 0) {
                return TConclusionStatus::Fail("Row-table partition settings are not supported for column tables");
            }
            auto remaining = dsDescription;
            remaining.ClearName();
            remaining.ClearPath();
            remaining.ClearTableSchemaVersion();
            remaining.ClearColumns();
            remaining.ClearDropColumns();
            remaining.ClearPartitionConfig();
            remaining.ClearTTLSettings();
            remaining.ClearMultiColumnStatistics();
            remaining.ClearDropMultiColumnStatistics();
            if (remaining.ByteSizeLong() != 0) {
                return TConclusionStatus::Fail("An ALTER TABLE setting is not supported alongside statistics on column tables");
            }
            olapDescription.MutableUpsertMultiColumnStatistics()->CopyFrom(dsDescription.GetMultiColumnStatistics());
            olapDescription.MutableDropMultiColumnStatistics()->CopyFrom(dsDescription.GetDropMultiColumnStatistics());
        }

        return TConclusionStatus::Success();
    }

    TConclusionStatus ParseFromDSRequest(const NKikimrSchemeOp::TColumnDescription& dsColumn, NKikimrSchemeOp::TOlapColumnDescription& olapColumn) const {
        olapColumn.SetName(dsColumn.GetName());
        olapColumn.SetType(dsColumn.GetType());
        if (dsColumn.HasTypeId()) {
            olapColumn.SetTypeId(dsColumn.GetTypeId());
        }
        if (dsColumn.HasTypeInfo()) {
            *olapColumn.MutableTypeInfo() = dsColumn.GetTypeInfo();
        }
        if (dsColumn.HasNotNull()) {
            olapColumn.SetNotNull(dsColumn.GetNotNull());
        }
        if (dsColumn.HasId()) {
            olapColumn.SetId(dsColumn.GetId());
        }
        if (dsColumn.HasDefaultFromSequence()) {
            return TConclusionStatus::Fail("DefaultFromSequence not supported");
        }
        if (dsColumn.HasDefaultFromLiteral()) {
            const auto& appData = AppDataVerified();
            if (!appData.FeatureFlags.GetEnableCsDefaultValues()) {
                return TConclusionStatus::Fail("Default values for column tables are disabled");
            }
            NScheme::TTypeInfo typeInfo;
            TString error;
            if (!NScheme::GetTypeInfo(appData.TypeRegistry->GetType(dsColumn.GetType()), dsColumn.GetTypeInfo(),
                    dsColumn.GetType(), dsColumn.GetName(), typeInfo, error)) {
                return TConclusionStatus::Fail(error);
            }
            NKikimr::NOlap::TColumnDefaultScalarValue scalar;
            if (auto status = scalar.ParseFromTypedValue(dsColumn.GetDefaultFromLiteral(), typeInfo); status.IsFail()) {
                return status;
            }
            *olapColumn.MutableDefaultValue() = scalar.SerializeToProto();
        }
        if (dsColumn.HasFamilyName()) {
            olapColumn.SetColumnFamilyName(dsColumn.GetFamilyName());
        } 
        if (dsColumn.HasFamily()) {
            olapColumn.SetColumnFamilyId(dsColumn.GetFamily());
        }
        return TConclusionStatus::Success();
    }

    TConclusionStatus ParseFromDSRequest(
        const NKikimrSchemeOp::TColumnDescription& dsColumn, NKikimrSchemeOp::TOlapColumnDiff& olapColumn) const {
        olapColumn.SetName(dsColumn.GetName());
        if (dsColumn.HasDefaultFromLiteral() || dsColumn.HasEmptyDefault()) {
            return TConclusionStatus::Fail("Default values are not supported in column tables");
        }
        if (dsColumn.HasDefaultFromSequence()) {
            return TConclusionStatus::Fail("DefaultFromSequence not supported");
        }
        if (dsColumn.HasFamilyName()) {
            olapColumn.SetColumnFamilyName(dsColumn.GetFamilyName());
        }
        if (dsColumn.HasNotNull()) {
            olapColumn.SetNotNull(dsColumn.GetNotNull());
        }

        if (dsColumn.HasSetNotNullInProgress()) {
            olapColumn.SetSetNotNullInProgress(dsColumn.GetSetNotNullInProgress());
        }

        return TConclusionStatus::Success();
    }

public:
    TConclusion<NKikimrSchemeOp::TAlterColumnTable> Convert(const NKikimrSchemeOp::TModifyScheme& modify) {
        NKikimrSchemeOp::TAlterColumnTable result;
        if (modify.HasAlterColumnTable()) {
            if (modify.GetOperationType() != NKikimrSchemeOp::ESchemeOpAlterColumnTable) {
                return TConclusionStatus::Fail("Invalid operation type: " + NKikimrSchemeOp::EOperationType_Name(modify.GetOperationType()));
            }
            result = modify.GetAlterColumnTable();
        } else {
            // from DDL (not known table type)
            if (modify.GetOperationType() != NKikimrSchemeOp::ESchemeOpAlterTable) {
                return TConclusionStatus::Fail("Invalid operation type");
            }
            auto parse = ParseFromDSRequest(modify.GetAlterTable(), result);
            if (parse.IsFail()) {
                return parse;
            }
        }

        if (!result.HasName()) {
            return TConclusionStatus::Fail("No table name in Alter");
        }

        if (result.HasAlterSchemaPresetName()) {
            return TConclusionStatus::Fail("Changing table schema is not supported");
        }

        return result;
    }
};

}
