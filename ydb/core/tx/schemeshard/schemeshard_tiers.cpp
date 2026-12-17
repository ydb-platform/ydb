#include "schemeshard_row_tiers.h"
#include "schemeshard_info_types.h"
#include "common/validation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/localdb.h>
#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tablet_flat/flat_tier_predicate.h>

#include <contrib/libs/zstd/include/zstd.h>

namespace NKikimr::NSchemeShard {

using namespace NKikimrSchemeOp;

bool ValidateColumnCodecLevel(EColumnCodec codec, i32 level, TString& errDescr) {
    if (codec != ColumnCodecZSTD) {
        errDescr = "COMPRESSION_LEVEL is supported only for ZSTD compression";
        return false;
    }
    const int maxLevel = ZSTD_maxCLevel();
    if (level < 0 || level > maxLevel) {
        errDescr = TStringBuilder() << "COMPRESSION_LEVEL for ZSTD must be in range [0, " << maxLevel << "]";
        return false;
    }
    return true;
}

namespace {

bool ResolveTieringPolicy(TTieringPolicySettings& proto, const TPartitionConfig& config,
        const TSchemeLimits& limits,
        const TMap<ui32, TTableInfo::TColumn>& sourceColumns,
        const TMap<ui32, TTableInfo::TColumn>& alterColumns,
        const THashMap<TString, ui32>& colName2Id, TString& errDescr) {
    if (static_cast<ui64>(proto.RulesSize()) > limits.GetMaxTieringRules()) {
        errDescr = TStringBuilder() << "Too many tiering rules"
            << ": requested: " << proto.RulesSize()
            << ". Limit: " << limits.GetMaxTieringRules();
        return false;
    }
    if (proto.HasColumnName()) {
        const auto* columnId = colName2Id.FindPtr(proto.GetColumnName());
        if (!columnId) {
            errDescr = TStringBuilder() << "Unknown tiering column '" << proto.GetColumnName() << "'";
            return false;
        }
        if (proto.HasColumnTag() && proto.GetColumnTag() != *columnId) {
            errDescr = "Tiering column name and id refer to different columns";
            return false;
        }
        proto.SetColumnTag(*columnId);
        proto.ClearColumnName();
    }
    if (!proto.HasColumnTag()) {
        errDescr = "Missing tiering column";
        return false;
    }
    const auto columnId = proto.GetColumnTag();
    const TTableInfo::TColumn* column = nullptr;
    if (const auto it = alterColumns.find(columnId); it != alterColumns.end()) {
        column = &it->second;
    } else if (const auto it = sourceColumns.find(columnId); it != sourceColumns.end()) {
        column = &it->second;
    }
    if (!column || column->IsDropped()) {
        errDescr = TStringBuilder() << "Tiering column " << columnId << " does not exist or is dropped";
        return false;
    }
    if (column->IsGenerated()) {
        errDescr = "Generated columns cannot be used by a tiering policy";
        return false;
    }
    if (!NValidation::TTTLValidator::ValidateUnit(column->PType, proto.GetUnit(), errDescr)) {
        return false;
    }

    THashMap<TString, ui32> tierIds;
    THashSet<ui32> namedTierIds;
    for (const auto& tier : config.GetTiers()) {
        const auto& family = tier.GetFamily();
        if (!tier.HasExternalDataSourceId()) {
            tierIds.emplace(family.GetName(), family.GetId());
        }
        namedTierIds.insert(family.GetId());
    }
    THashSet<ui32> boundTierIds;
    for (const auto& generation : config.GetCompactionPolicy().GetGeneration()) {
        boundTierIds.insert(generation.GetTierId());
    }
    for (auto& rule : *proto.MutableRules()) {
        if (rule.HasTierName()) {
            const auto* tierId = tierIds.FindPtr(rule.GetTierName());
            if (!tierId) {
                errDescr = TStringBuilder() << "Unknown tier '" << rule.GetTierName() << "'";
                return false;
            }
            if (rule.HasTierId() && rule.GetTierId() != *tierId) {
                errDescr = "Tier name and id refer to different tiers";
                return false;
            }
            rule.SetTierId(*tierId);
            rule.ClearTierName();
        }
        if (!rule.HasTierId() || !namedTierIds.contains(rule.GetTierId())) {
            errDescr = TStringBuilder() << "Tiering policy must target a named cold tier: " << rule.GetTierId();
            return false;
        }
        if (!boundTierIds.contains(rule.GetTierId())) {
            errDescr = TStringBuilder() << "Tier " << rule.GetTierId() << " has no compaction generation";
            return false;
        }
    }
    try {
        const auto policy = NTable::TieringPolicyFromProto(proto);
        NTable::TTierPredicate::Validate(policy);
        NTable::TTierPredicate::ValidateColumn(policy, column->PType);
    } catch (const yexception& ex) {
        errDescr = ex.what();
        return false;
    }
    return true;
}

void MergeTierFamilySettings(const TFamilyDescription& settings, TFamilyDescription& family) {
    if (settings.HasColumnCodec() && settings.GetColumnCodec() != ColumnCodecZSTD) {
        family.ClearColumnCodecLevel();
    }
    family.MergeFrom(settings);
}

void ClearUnusedCodecLevel(TFamilyDescription& settings) {
    // Without an explicit codec, the level may apply to an inherited ZSTD codec.
    if (settings.HasColumnCodec() && settings.GetColumnCodec() != ColumnCodecZSTD) {
        settings.ClearColumnCodecLevel();
    }
}

bool ApplyDefaultTier(TPartitionConfig& result, const TPartitionConfig& changes,
        const TFamilyDescription& tierFamily, TString& errDescr) {
    if (tierFamily.HasId() && tierFamily.GetId() != 0) {
        errDescr = "The default tier must have id 0";
        return false;
    }
    if (!ValidateDefaultTierIndexPlacement(tierFamily, errDescr)) {
        return false;
    }
    auto settings = tierFamily;
    settings.ClearId();
    settings.ClearName();
    settings.ClearIsNamedTier();
    bool clearCodecLevel = settings.HasColumnCodec() && settings.GetColumnCodec() != ColumnCodecZSTD;
    for (const auto& family : changes.GetColumnFamilies()) {
        const bool isDefault = family.HasId() ? family.GetId() == 0
            : family.GetName().empty() || family.GetName() == "default";
        if (!isDefault) {
            continue;
        }
        // Both spellings address family 0. Applying their explicit settings in
        // either order must give the same result.
        auto combined = family;
        combined.MergeFrom(settings);
        ClearUnusedCodecLevel(combined);
        auto reversed = settings;
        reversed.MergeFrom(family);
        ClearUnusedCodecLevel(reversed);
        if (!google::protobuf::util::MessageDifferencer::Equals(combined, reversed)) {
            errDescr = "Conflicting settings for the default tier and the default column family";
            return false;
        }
        clearCodecLevel |= combined.HasColumnCodec() && combined.GetColumnCodec() != ColumnCodecZSTD;
    }
    TColumnFamiliesMerger families(result);
    auto* family = families.AddOrGet(0, errDescr);
    if (!family) {
        return false;
    }
    MergeTierFamilySettings(settings, *family);
    // An explicit non-ZSTD codec in either spelling discards levels from both.
    if (clearCodecLevel) {
        family->ClearColumnCodecLevel();
    }
    return !family->HasColumnCodecLevel()
        || ValidateColumnCodecLevel(family->GetColumnCodec(), family->GetColumnCodecLevel(), errDescr);
}

} // namespace

bool PrepareTieringPolicy(TPartitionConfig& config, const TTTLSettings* ttl,
        bool tieringPolicySpecified, const TSchemeLimits& limits,
        const TMap<ui32, TTableInfo::TColumn>& sourceColumns,
        const TMap<ui32, TTableInfo::TColumn>& alterColumns,
        const THashMap<TString, ui32>& colName2Id, TString& errDescr) {
    TTieringPolicySettings policy;
    if (config.HasTieringPolicy()) {
        policy.CopyFrom(config.GetTieringPolicy());
    }
    bool resolved = false;
    if (ttl && ttl->HasEnabled()) {
        const auto& settings = ttl->GetEnabled();
        TTieringPolicySettings fromTtl;
        fromTtl.SetColumnName(settings.GetColumnName());
        fromTtl.SetUnit(settings.GetColumnUnit());
        // TTL actions are ordered by increasing age. The predicate selects the
        // first matching rule, so its relative offsets must decrease.
        for (auto it = settings.GetTiers().rbegin(); it != settings.GetTiers().rend(); ++it) {
            if (it->HasDelete()) {
                continue;
            }
            auto* rule = fromTtl.AddRules();
            if (it->HasEvictToExternalStorage()) {
                const auto name = ExternalTierName(it->GetEvictToExternalStorage().GetStorage());
                const auto& tiers = config.GetTiers();
                const auto binding = FindIf(tiers, [&](const auto& tier) {
                    return tier.HasExternalDataSourceId() && tier.GetFamily().GetName() == name;
                });
                if (binding == tiers.end()) {
                    errDescr = "Missing external data source binding for TTL";
                    return false;
                }
                rule->SetTierId(binding->GetFamily().GetId());
            } else {
                rule->SetTierName(it->GetMoveToTier().GetTierName());
            }
            auto* range = rule->AddRanges();
            range->MutableTo()->SetRelativeOffsetUs(TDuration::Seconds(it->GetApplyAfterSeconds()).MicroSeconds());
            range->SetToInclusive(true);
        }
        if (fromTtl.RulesSize()) {
            if (!ResolveTieringPolicy(fromTtl, config, limits, sourceColumns, alterColumns, colName2Id, errDescr)) {
                return false;
            }
            if (config.HasTieringPolicy() && tieringPolicySpecified) {
                if (!ResolveTieringPolicy(policy, config, limits, sourceColumns, alterColumns, colName2Id, errDescr)) {
                    return false;
                }
                if (NTable::TieringPolicyFromProto(policy) != NTable::TieringPolicyFromProto(fromTtl)) {
                    errDescr = "TTL settings and partition config specify different tiering policies";
                    return false;
                }
            }
            policy.Swap(&fromTtl);
            resolved = true;
        }
    }
    if (config.HasTieringPolicy() || policy.RulesSize()) {
        if (!resolved && !ResolveTieringPolicy(policy, config, limits, sourceColumns, alterColumns, colName2Id, errDescr)) {
            return false;
        }
        config.MutableTieringPolicy()->CopyFrom(policy);
    }
    return true;
}

bool TPartitionConfigMerger::ApplyChangesInTiers(TPartitionConfig& result, const TPartitionConfig& changes,
        const TAppData* appData, bool isServerlessDomain, TString& errDescr) {
    if (!changes.TiersSize()) {
        return true;
    }
    if (!appData || !appData->FeatureFlags.GetEnableDataTiering()) {
        errDescr = "Data tiering is not enabled";
        return false;
    }

    THashMap<TString, size_t> byName;
    THashMap<ui32, size_t> byId;
    THashSet<ui32> usedIds;
    TPartitionConfig allocationConfig;
    for (const auto& family : result.GetColumnFamilies()) {
        usedIds.insert(family.GetId());
        // Reserve ordinary family IDs without importing their separate name space.
        allocationConfig.AddColumnFamilies()->SetId(family.GetId());
    }
    for (size_t index = 0; index < result.TiersSize(); ++index) {
        const auto& family = result.GetTiers(index).GetFamily();
        byName.emplace(family.GetName(), index);
        byId.emplace(family.GetId(), index);
        usedIds.insert(family.GetId());
        auto* reserved = allocationConfig.AddColumnFamilies();
        reserved->SetId(family.GetId());
        reserved->SetName(family.GetName());
        reserved->SetIsNamedTier(true);
    }
    // Use the ordinary family allocator, reserving explicit IDs before any
    // name-only definition. The temporary families are copied into their tiers.
    ui32 lastReservedId = 0;
    for (const auto& tier : changes.GetTiers()) {
        const auto& family = tier.GetFamily();
        if (family.HasId() && family.GetId() != 0 && family.GetName() != "default") {
            const ui32 id = family.GetId();
            if (id == Max<ui32>() || (!byId.contains(id) && !usedIds.insert(id).second)) {
                errDescr = TStringBuilder() << "Invalid or already used tier id " << id << " for tier " << family.GetName();
                return false;
            }
            lastReservedId = Max(lastReservedId, id);
        }
    }
    TColumnFamiliesMerger families(allocationConfig, lastReservedId);

    THashSet<ui32> changedIds;
    for (const auto& tierChange : changes.GetTiers()) {
        if (tierChange.HasExternalDataSourceId()) {
            errDescr = "ExternalDataSourceId is assigned by SchemeShard";
            return false;
        }
        if (!tierChange.HasFamily()) {
            errDescr = "Missing tier family";
            return false;
        }
        const auto& change = tierChange.GetFamily();
        const auto& name = change.GetName();
        if (name.empty() && (change.HasName() || !change.HasId())) {
            errDescr = "Missing tier name";
            return false;
        }
        if (change.HasRoom() || change.HasCodec() || change.HasInMemory() || change.HasStorage()) {
            errDescr = "Deprecated parameters in tier family";
            return false;
        }
        if ((change.GetColumnCodec() == ColumnCodecZSTD || change.HasColumnCodecLevel()) &&
                !appData->FeatureFlags.GetEnableRowTableZstdCompression()) {
            errDescr = "ZSTD compression for row tables is disabled";
            return false;
        }
        if (change.HasColumnCacheMode() && !appData->FeatureFlags.GetEnableTableCacheModes()) {
            errDescr = "Setting cache_mode is not allowed";
            return false;
        }
        if (isServerlessDomain && change.GetColumnCacheMode() == ColumnCacheModeTryKeepInMemory) {
            errDescr = "CacheMode InMemory is not supported in serverless databases";
            return false;
        }
        if (name == "default" || (name.empty() && change.GetId() == 0)) {
            if (change.GetIsNamedTier()) {
                errDescr = "The default tier family cannot be marked IsNamedTier";
                return false;
            }
            if (!changedIds.insert(0).second) {
                errDescr = "Multiple changes for tier default";
                return false;
            }
            if (!ApplyDefaultTier(result, changes, change, errDescr)) {
                return false;
            }
            continue;
        }
        if (change.HasId() && change.GetId() == 0) {
            errDescr = "Tier id 0 is reserved for the default tier";
            return false;
        }
        if (change.HasIsNamedTier() && !change.GetIsNamedTier()) {
            errDescr = "A named tier family must be marked IsNamedTier";
            return false;
        }
        if (change.HasStorageConfig() &&
                (change.GetStorageConfig().HasSysLog() || change.GetStorageConfig().HasLog())) {
            errDescr = "SysLog and Log storage settings belong to the default tier";
            return false;
        }

        const auto* nameIndex = byName.FindPtr(name);
        const auto* idIndex = change.HasId() ? byId.FindPtr(change.GetId()) : nullptr;
        if (change.HasName() && change.HasId() && (nameIndex || idIndex) &&
                (!nameIndex || !idIndex || *nameIndex != *idIndex)) {
            errDescr = TStringBuilder() << "Tier name '" << name << "' and id " << change.GetId()
                << " do not identify the same tier";
            return false;
        }

        const auto* index = nameIndex ? nameIndex : idIndex;
        TFamilyDescription* family;
        if (index) {
            if (result.GetTiers(*index).HasExternalDataSourceId()) {
                errDescr = "Cannot alter an implicit external data source tier";
                return false;
            }
            family = result.MutableTiers(*index)->MutableFamily();
        } else {
            if (name.empty()) {
                errDescr = TStringBuilder() << "Missing name for new tier with id " << change.GetId();
                return false;
            }
            auto* allocated = change.HasId()
                ? families.AddOrGet(change.GetId(), name, errDescr)
                : families.AddOrGet(name, errDescr);
            if (!allocated) {
                return false;
            }
            allocated->SetIsNamedTier(true);
            allocated->SetKeyIndexInDescriptor(true);
            allocated->SetGroupIndexesInDescriptor(true);
            byName.emplace(name, result.TiersSize());
            byId.emplace(allocated->GetId(), result.TiersSize());
            family = result.AddTiers()->MutableFamily();
            family->CopyFrom(*allocated);
        }
        if (!changedIds.insert(family->GetId()).second) {
            errDescr = TStringBuilder() << "Multiple changes for tier " << family->GetName();
            return false;
        }
        MergeTierFamilySettings(change, *family);
        if (family->HasColumnCodecLevel() &&
                !ValidateColumnCodecLevel(family->GetColumnCodec(), family->GetColumnCodecLevel(), errDescr)) {
            return false;
        }
    }
    return true;
}

} // namespace NKikimr::NSchemeShard
