#include "schemeshard_info_types.h"
#include "common/validation.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/localdb.h>
#include <ydb/core/tablet_flat/flat_tier_policy.h>
#include <ydb/core/tablet_flat/flat_tier_predicate.h>

#include <contrib/libs/zstd/include/zstd.h>

namespace NKikimr::NSchemeShard {

using namespace NKikimrSchemeOp;

void ApplyTierSettingsToFamily(const TTierDescription& tier, TFamilyDescription& family) {
    if (tier.HasCodec()) {
        family.SetColumnCodec(tier.GetCodec());
        if (tier.GetCodec() != ColumnCodecZSTD) {
            family.ClearColumnCodecLevel();
        }
    }
    if (tier.HasCodecLevel()) {
        family.SetColumnCodecLevel(tier.GetCodecLevel());
    }
    if (tier.HasCacheMode()) {
        family.SetColumnCacheMode(tier.GetCacheMode());
    }
    if (tier.HasStorageConfig()) {
        auto* storage = family.MutableStorageConfig();
        storage->MutableData()->MergeFrom(tier.GetStorageConfig());
        if (family.GetId() != 0) {
            storage->MutableExternal()->MergeFrom(tier.GetStorageConfig());
        }
    }
}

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
        tierIds.emplace(tier.GetName(), tier.GetId());
        namedTierIds.insert(tier.GetId());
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

bool ApplyDefaultTier(TPartitionConfig& result, const TPartitionConfig& changes,
        const TTierDescription& tier, TString& errDescr) {
    if (tier.HasId() && tier.GetId() != 0) {
        errDescr = "The default tier must have id 0";
        return false;
    }
    if (!ValidateDefaultTierIndexPlacement(tier, errDescr)) {
        return false;
    }
    for (const auto& family : changes.GetColumnFamilies()) {
        const bool isDefault = family.HasId() ? family.GetId() == 0
            : family.GetName().empty() || family.GetName() == "default";
        if (!isDefault) {
            continue;
        }
        // Both spellings address family 0. Applying their explicit settings in
        // either order must give the same result.
        auto combined = family;
        ApplyTierSettingsToFamily(tier, combined);
        TFamilyDescription reversed;
        ApplyTierSettingsToFamily(tier, reversed);
        reversed.MergeFrom(family);
        if (!google::protobuf::util::MessageDifferencer::Equals(combined, reversed)) {
            errDescr = "Conflicting settings for the default tier and the default column family";
            return false;
        }
    }
    TColumnFamiliesMerger families(result);
    auto* family = families.AddOrGet(0, errDescr);
    if (!family) {
        return false;
    }
    ApplyTierSettingsToFamily(tier, *family);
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
            if (!it->HasMoveToTier()) {
                continue;
            }
            auto* rule = fromTtl.AddRules();
            rule->SetTierName(it->GetMoveToTier().GetTierName());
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
    ui32 lastId = 0;
    for (const auto& family : result.GetColumnFamilies()) {
        usedIds.insert(family.GetId());
        lastId = Max(lastId, family.GetId());
    }
    for (size_t index = 0; index < result.TiersSize(); ++index) {
        const auto& tier = result.GetTiers(index);
        byName.emplace(tier.GetName(), index);
        byId.emplace(tier.GetId(), index);
        usedIds.insert(tier.GetId());
        lastId = Max(lastId, tier.GetId());
    }
    // Reserve explicit IDs before allocating IDs for name-only definitions.
    for (const auto& tier : changes.GetTiers()) {
        if (tier.HasId() && tier.GetId() != 0 && tier.GetName() != "default") {
            const ui32 id = tier.GetId();
            if (id == Max<ui32>() || (!byId.contains(id) && !usedIds.insert(id).second)) {
                errDescr = TStringBuilder() << "Invalid or already used tier id " << id << " for tier " << tier.GetName();
                return false;
            }
        }
    }

    THashSet<ui32> changedIds;
    for (const auto& change : changes.GetTiers()) {
        const auto& name = change.GetName();
        if (name.empty() && (change.HasName() || !change.HasId())) {
            errDescr = "Missing tier name";
            return false;
        }
        if ((change.GetCodec() == ColumnCodecZSTD || change.HasCodecLevel()) &&
                !appData->FeatureFlags.GetEnableRowTableZstdCompression()) {
            errDescr = "ZSTD compression for row tables is disabled";
            return false;
        }
        if (change.HasCacheMode() && !appData->FeatureFlags.GetEnableTableCacheModes()) {
            errDescr = "Setting cache_mode is not allowed";
            return false;
        }
        if (isServerlessDomain && change.GetCacheMode() == ColumnCacheModeTryKeepInMemory) {
            errDescr = "CacheMode InMemory is not supported in serverless databases";
            return false;
        }
        if (name == "default" || (name.empty() && change.GetId() == 0)) {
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

        const auto* nameIndex = byName.FindPtr(name);
        const auto* idIndex = change.HasId() ? byId.FindPtr(change.GetId()) : nullptr;
        if (change.HasName() && change.HasId() && (nameIndex || idIndex) &&
                (!nameIndex || !idIndex || *nameIndex != *idIndex)) {
            errDescr = TStringBuilder() << "Tier name '" << name << "' and id " << change.GetId()
                << " do not identify the same tier";
            return false;
        }

        const auto* index = nameIndex ? nameIndex : idIndex;
        TTierDescription* tier;
        if (index) {
            tier = result.MutableTiers(*index);
        } else {
            if (name.empty()) {
                errDescr = TStringBuilder() << "Missing name for new tier with id " << change.GetId();
                return false;
            }
            ui32 id = change.GetId();
            if (!change.HasId()) {
                do {
                    if (lastId >= Max<ui32>() - 1) {
                        errDescr = TStringBuilder() << "Tier id overflow at adding tier " << name;
                        return false;
                    }
                    id = ++lastId;
                } while (!usedIds.insert(id).second);
            }
            byName.emplace(name, result.TiersSize());
            byId.emplace(id, result.TiersSize());
            tier = result.AddTiers();
            tier->SetId(id);
            tier->SetName(name);
        }
        if (!changedIds.insert(tier->GetId()).second) {
            errDescr = TStringBuilder() << "Multiple changes for tier " << tier->GetName();
            return false;
        }
        if (change.HasCodec() && change.GetCodec() != ColumnCodecZSTD) {
            tier->ClearCodecLevel();
        }
        tier->MergeFrom(change);
        if (tier->HasCodecLevel() && !ValidateColumnCodecLevel(tier->GetCodec(), tier->GetCodecLevel(), errDescr)) {
            return false;
        }
    }
    return true;
}

} // namespace NKikimr::NSchemeShard
