#include "common/validation.h"
#include "schemeshard_info_types.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/generic/algorithm.h>

namespace NKikimr {
namespace NSchemeShard {

namespace {
static inline bool IsDropped(const TTableInfo::TColumn& col) {
    return col.IsDropped();
}

}

bool IsDeleteTtlEnabled(const NKikimrSchemeOp::TTTLSettings& ttl) {
    if (!ttl.HasEnabled()) {
        return false;
    }
    const auto& enabled = ttl.GetEnabled();
    return !enabled.TiersSize() || AnyOf(enabled.GetTiers(), [](const auto& tier) {
        return tier.HasDelete();
    });
}

bool ValidateTtlColumnType(const TTableInfo::TColumn& column, NKikimrSchemeOp::TTTLSettings::EUnit unit,
        bool disablePgCompatibility, TString& errStr) {
    if (disablePgCompatibility && column.PType.GetTypeId() == NScheme::NTypeIds::Pg) {
        errStr = Sprintf("PostgreSQL compatibility is disabled for column '%s'", column.Name.c_str());
        return false;
    }
    return NValidation::TTTLValidator::ValidateUnit(column.PType, unit, errStr);
}

bool ValidateTtlSettings(const NKikimrSchemeOp::TTTLSettings& ttl,
    const TMap<ui32, TTableInfo::TColumn>& sourceColumns,
    const TMap<ui32, TTableInfo::TColumn>& alterColumns,
    const THashMap<TString, ui32>& colName2Id,
    const TSubDomainInfo& subDomain, bool disablePgCompatibility, bool enableDataTiering, TString& errStr)
{
    using TTtlProto = NKikimrSchemeOp::TTTLSettings;

    switch (ttl.GetStatusCase()) {
    case TTtlProto::kEnabled: {
        const auto& enabled = ttl.GetEnabled();
        const TString colName = enabled.GetColumnName();

        auto it = colName2Id.find(colName);
        if (it == colName2Id.end()) {
            errStr = Sprintf("Cannot enable TTL on unknown column: '%s'", colName.data());
            return false;
        }

        const TTableInfo::TColumn* column = nullptr;
        const ui32 colId = it->second;
        if (auto x = alterColumns.find(colId); x != alterColumns.end()) {
            column = &x->second;
        } else if (auto x = sourceColumns.find(colId); x != sourceColumns.end()) {
            column = &x->second;
        } else {
            Y_ABORT("Unknown column");
        }

        if (IsDropped(*column)) {
            errStr = Sprintf("Cannot enable TTL on dropped column: '%s'", colName.data());
            return false;
        }

        if (column->IsGenerated()) {
            errStr = Sprintf("Cannot enable TTL on generated column: '%s'", colName.data());
            return false;
        }

        auto effectiveColumn = [&](ui32 id) -> const TTableInfo::TColumn* {
            if (auto x = alterColumns.find(id); x != alterColumns.end()) {
                return &x->second;
            }
            if (auto x = sourceColumns.find(id); x != sourceColumns.end()) {
                return &x->second;
            }
            return nullptr;
        };

        for (const auto& [_, id] : colName2Id) {
            const auto* candidate = effectiveColumn(id);
            NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
            if (!candidate || IsDropped(*candidate)
                || !candidate->TryGetDefaultExpression(generatedDesc) || generatedDesc.GetWritable())
            {
                continue;
            }

            for (const auto& dependency : generatedDesc.GetDependencyColumnNames()) {
                if (dependency == colName) {
                    errStr = Sprintf("Cannot enable TTL on column '%s': it is used by generated column '%s'",
                        colName.data(), candidate->Name.data());
                    return false;
                }
            }
        }

        const auto unit = enabled.GetColumnUnit();
        if (!ValidateTtlColumnType(*column, unit, disablePgCompatibility, errStr)) {
            return false;
        }

        if (!NValidation::TTTLValidator::ValidateTiers(enabled.GetTiers(), errStr)) {
            return false;
        }

        for (const auto& tier : enabled.GetTiers()) {
            if (tier.HasMoveToTier() && !enableDataTiering) {
                errStr = "Data tiering is not enabled";
                return false;
            }
            if (tier.HasEvictToExternalStorage()) {
                errStr = "Only DELETE via TTL is allowed for row-oriented tables";
                return false;
            }
        }

        if (IsDeleteTtlEnabled(ttl)) {
            const auto expireAfter = GetExpireAfter(enabled, enableDataTiering);
            if (expireAfter.IsFail()) {
                errStr = expireAfter.GetErrorMessage();
                return false;
            }

            const TInstant now = TInstant::Now();
            if (expireAfter->Seconds() > now.Seconds()) {
                errStr = Sprintf("TTL should be less than %" PRIu64 " seconds (%" PRIu64 " days, %" PRIu64 " years). The ttl behaviour is undefined before 1970.", now.Seconds(), now.Days(), now.Days() / 365);
                return false;
            }
        }

        if (enabled.HasSysSettings()) {
            const auto& sys = enabled.GetSysSettings();
            if (TDuration::FromValue(sys.GetRunInterval()) < subDomain.GetTtlMinRunInterval()) {
                errStr = Sprintf("TTL run interval cannot be less than limit: %" PRIu64, subDomain.GetTtlMinRunInterval().Seconds());
                return false;
            }
        }
        break;
    }

    case TTtlProto::kDisabled:
        break;

    default:
        errStr = "TTL status must be specified";
        return false;
    }

    return true;
}

TConclusion<TDuration> GetExpireAfter(const NKikimrSchemeOp::TTTLSettings::TEnabled& settings, const bool allowNonDeleteTiers) {
    if (settings.TiersSize()) {
        for (const auto& tier : settings.GetTiers()) {
            if (tier.HasDelete()) {
                return TDuration::Seconds(tier.GetApplyAfterSeconds());
            } else if (!allowNonDeleteTiers) {
                return TConclusionStatus::Fail("Only DELETE via TTL is allowed for row-oriented tables");
            }
        }
        return TConclusionStatus::Fail("TTL settings does not contain DELETE action");
    } else {
        // legacy format
        return TDuration::Seconds(settings.GetExpireAfterSeconds());
    }
}

}}
