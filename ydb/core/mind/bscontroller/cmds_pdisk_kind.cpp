#include "config.h"

#include <ydb/core/protos/blobstorage_pdisk_kind.pb.h>
#include <util/charset/utf8.h>
#include <util/charset/unidata.h>

namespace NKikimr::NBsController {

    static void ForEachPoolFilterKind(const TBlobStorageController::TStoragePoolInfo& pool, const auto& callback) {
        for (const auto& filter : pool.PDiskFilters) {
            if (filter.Kind) {
                callback(*filter.Kind);
            }
        }
        const auto additional = pool.GetAdditionalPDiskFilters();
        for (const auto& list : additional.GetLists()) {
            for (const auto& filter : list.GetFilters()) {
                for (const auto& property : filter.GetProperty()) {
                    if (property.HasKind()) {
                        callback(property.GetKind());
                    }
                }
            }
        }
    }

    ui64 TBlobStorageController::TConfigState::ResolvePDiskKind(const TString& name, ui64 explicitKind) const {
        // Non-optional proto3 scalars cannot distinguish an absent Kind from zero.
        return ResolvePDiskKind(name, explicitKind ? TMaybe<ui64>(explicitKind) : Nothing());
    }

    ui64 TBlobStorageController::TConfigState::ResolvePDiskKind(const TString& name, TMaybe<ui64> explicitKind) const {
        return TBlobStorageController::ResolvePDiskKind(PDiskKinds.Get(), name, explicitKind);
    }

    ui64 TBlobStorageController::ResolvePDiskKind(const TMap<TString, TPDiskKindInfo>& kinds, const TString& name,
            TMaybe<ui64> explicitKind) {
        if (name.empty()) {
            return explicitKind.GetOrElse(0);
        }
        const auto it = kinds.find(name);
        if (it == kinds.end()) {
            throw TExError() << "Unknown PDisk kind KindName# " << name;
        }
        if (explicitKind && *explicitKind != it->second.KindId) {
            throw TExError() << "Explicit Kind# " << *explicitKind << " does not match KindName# " << name;
        }
        return it->second.KindId;
    }

    TBlobStorageController::TStoragePoolInfo::TPDiskFilter TBlobStorageController::ParsePDiskFilter(
            const TMap<TString, TPDiskKindInfo>& kinds, ui64 boxId, ui64 storagePoolId,
            const NKikimrBlobStorage::TPDiskFilter& proto) {
        return TStoragePoolInfo::TPDiskFilter::Parse(boxId, storagePoolId, proto, nullptr, &kinds);
    }

    TMaybe<TString> TBlobStorageController::MaterializePDiskConfig(const TMap<TString, TPDiskKindInfo>& kinds,
            const TString& name, const TMaybe<TString>& overrides, TStringBuf validationContext) {
        if (!name) {
            return overrides; // legacy drive: nothing to merge
        }
        NKikimrBlobStorage::TPDiskConfig config;
        const auto it = kinds.find(name);
        if (it == kinds.end()) {
            throw TExError() << "Unknown PDisk kind KindName# " << name;
        }
        if (it->second.PDiskConfig && !config.ParseFromString(*it->second.PDiskConfig)) {
            throw TExError() << "PDisk kind KindName# " << name << " undeserializable PDiskConfig string";
        }
        if (overrides) {
            NKikimrBlobStorage::TPDiskConfig source;
            if (!source.ParseFromString(*overrides)) {
                throw TExError() << validationContext << " undeserializable PDiskConfig string KindName# " << name;
            }
            config = MergePDiskKindConfig(config, source);
        }
        if (validationContext) {
            ValidatePDiskConfig(config, validationContext);
        }
        return config.SerializeAsString();
    }

    TMaybe<TString> TBlobStorageController::TConfigState::MaterializePDiskConfig(const TString& name,
            const TMaybe<TString>& overrides, TStringBuf context) const {
        return TBlobStorageController::MaterializePDiskConfig(PDiskKinds.Get(), name, overrides, context);
    }

    void TBlobStorageController::TConfigState::PreparePDiskKindUpdates() {
        if (PendingPDiskKindUpdates.empty()) {
            return;
        }
        THashSet<THostConfigId> changedHosts;
        for (const auto& [id, host] : HostConfigs.Get()) {
            for (const auto& [key, drive] : host.Drives) {
                if (!drive.KindName || !PendingPDiskKindUpdates.contains(*drive.KindName)) {
                    continue;
                }
                // Not validated here: the effective settings are checked against the final state of the request in
                // ValidateConfigUpdates, so a later command may still fix a drive override conflicting with the profile.
                HostPDiskConfigUpdates[id][key.Path] = MaterializePDiskConfig(*drive.KindName, drive.SourcePDiskConfig, {});
                changedHosts.insert(id);
            }
        }
        for (const auto& [boxId, box] : Boxes.Get()) {
            for (const auto& [key, host] : box.Hosts) {
                if (changedHosts.contains(host.HostConfigId)) {
                    Fit.Boxes.insert(boxId);
                    break;
                }
            }
        }
        PendingPDiskKindUpdates.clear();
    }

    void TBlobStorageController::TConfigState::ExecuteStep(
            const NKikimrBlobStorage::TDefinePDiskKind& cmd, TStatus& /*status*/) {
        const auto& name = cmd.GetName();
        if (name.empty()) {
            throw TExError() << "PDisk kind name must not be empty";
        }
        if (name.size() > 255) {
            throw TExError() << "PDisk kind name exceeds 255 bytes";
        }
        const auto* pos = reinterpret_cast<const unsigned char*>(name.data());
        const auto* end = pos + name.size();
        while (pos != end) {
            wchar32 ch;
            if (ReadUTF8CharAndAdvance<StrictUTF8::Yes>(ch, pos, end) != RECODE_OK || IsCntrl(ch) || IsWhitespace(ch)) {
                throw TExError() << "PDisk kind name must be valid UTF-8 without whitespace or control characters";
            }
        }

        const auto& kinds = PDiskKinds.Get();
        const ui64 nextGen = CheckGeneration(cmd, kinds, name);
        const auto it = kinds.find(name);
        const bool redefined = it != kinds.end();

        TPDiskKindId id;
        if (it != kinds.end()) {
            id = it->second.KindId;
        } else {
            // Named kinds share the numeric namespace with legacy disk kinds and pool filters.
            if (!UsedPDiskKindIds) {
                auto& usedIds = UsedPDiskKindIds.emplace(ReservedPDiskKindIds);
                const auto reserveFilters = [&](const auto& filters) {
                    for (const auto& filter : filters) {
                        if (AnyOf(filter.GetProperty(), [](const auto& property) { return property.HasKindName(); })) {
                            continue;
                        }
                        for (const auto& property : filter.GetProperty()) {
                            if (property.HasKind()) {
                                usedIds.insert(property.GetKind());
                            }
                        }
                    }
                };
                const auto reserveRules = [&](const auto& rules) {
                    for (const auto& rule : rules) {
                        reserveFilters(rule.GetPDiskFilters().GetPDiskFilter());
                    }
                };
                // Retained rules and both versions of StorageConfig reserve IDs even without matching disks or pools.
                if (const auto* rules = Self.GetPileOverrideRules()) {
                    reserveRules(*rules);
                }
                for (const auto* config : {Self.StorageConfig.get(), StorageConfig.get()}) {
                    if (config) {
                        reserveRules(config->GetBlobStorageConfig().GetStoragePoolPileOverrides());
                        reserveFilters(config->GetSelfManagementConfig().GetPDiskFilter());
                    }
                }
                for (const auto& [kindName, kind] : kinds) {
                    usedIds.insert(kind.KindId);
                }
                for (const auto& [hostConfigId, hostConfig] : HostConfigs.Get()) {
                    for (const auto& [key, drive] : hostConfig.Drives) {
                        usedIds.insert(drive.Kind);
                    }
                }
                for (const auto& [poolId, pool] : StoragePools.Get()) {
                    ForEachPoolFilterKind(pool, [&](ui64 kind) { usedIds.insert(kind); });
                }
                PDisks.ForEach([&](const TPDiskId&, const TPDiskInfo& pdisk) {
                    usedIds.insert(TPDiskCategory(pdisk.Kind).Kind());
                });
                DrivesSerials.ForEach([&](const TSerial&, const TDriveSerialInfo& drive) {
                    if (drive.LifeStage == NKikimrBlobStorage::TDriveLifeStage::ADDED_BY_DSTOOL) {
                        usedIds.insert(drive.Kind);
                    }
                });
                for (const auto& [pdiskId, pdisk] : StaticPDisks) {
                    usedIds.insert(pdisk.Category.Kind());
                }
            }

            while (UsedPDiskKindIds->contains(NextPDiskKindId)) {
                ++NextPDiskKindId;
            }
            id = NextPDiskKindId++;
            // TPDiskCategory stores Kind in 55 bits.
            if (id >= (ui64{1} << 55)) {
                throw TExError() << "No free PDisk kind IDs";
            }
            UsedPDiskKindIds->insert(id);
            PDiskKindNames.Unshare().emplace(id, name);
        }

        TPDiskKindInfo kind;
        kind.KindId = id;
        kind.Generation = nextGen;
        if (cmd.HasPDiskConfig()) {
            // A profile may be partial; validate cross-field constraints after applying drive overrides.
            const bool success = cmd.GetPDiskConfig().SerializeToString(&kind.PDiskConfig.ConstructInPlace());
            Y_ABORT_UNLESS(success);
        }

        const bool profileChanged = redefined && it->second.PDiskConfig != kind.PDiskConfig;
        PDiskKinds.Unshare()[name] = std::move(kind);
        if (profileChanged) {
            ChangedPDiskKinds.insert(name);
            PendingPDiskKindUpdates.insert(name);
        }
    }

    void TBlobStorageController::TConfigState::ExecuteStep(
            const NKikimrBlobStorage::TDeletePDiskKind& cmd, TStatus& /*status*/) {
        const auto& name = cmd.GetName();
        if (name.empty()) {
            throw TExError() << "PDisk kind name is empty";
        }
        const auto& kinds = PDiskKinds.Get();
        const auto it = kinds.find(name);
        if (it == kinds.end()) {
            throw TExError() << "PDisk kind not found KindName# " << name;
        }
        CheckGeneration(cmd, kinds, name);
        const TPDiskKindId id = it->second.KindId;

        for (const auto& [hostConfigId, hostConfig] : HostConfigs.Get()) {
            for (const auto& [key, drive] : hostConfig.Drives) {
                if (drive.Kind == id) {
                    throw TExError() << "PDisk kind KindName# " << name << " is used by drive"
                        << TErrorParams::HostConfigId(hostConfigId) << TErrorParams::Path(key.Path);
                }
            }
        }
        for (const auto& [poolId, pool] : StoragePools.Get()) {
            ForEachPoolFilterKind(pool, [&](ui64 kind) {
                if (kind == id) {
                    throw TExError() << "PDisk kind KindName# " << name << " is used by pool filter"
                        << TErrorParams::BoxId(std::get<0>(poolId))
                        << TErrorParams::StoragePoolId(std::get<1>(poolId));
                }
            });
        }
        DrivesSerials.ForEach([&](const TSerial& serial, const TDriveSerialInfo& drive) {
            if (drive.LifeStage == NKikimrBlobStorage::TDriveLifeStage::ADDED_BY_DSTOOL && drive.Kind == id) {
                throw TExError() << "PDisk kind KindName# " << name << " is used by drive"
                    << TErrorParams::DiskSerialNumber(serial.Serial);
            }
        });
        PDisks.ForEach([&](const TPDiskId& pdiskId, const TPDiskInfo& pdisk) {
            if (!PDisksToRemove.contains(pdiskId) && pdisk.Kind.Kind() == id) {
                throw TExError() << "PDisk kind KindName# " << name << " is used by PDisk"
                    << TErrorParams::NodeId(pdiskId.NodeId) << TErrorParams::PDiskId(pdiskId.PDiskId);
            }
        });
        for (const auto& [pdiskId, pdisk] : StaticPDisks) {
            if (pdisk.Category.Kind() == id) {
                throw TExError() << "PDisk kind KindName# " << name << " is used by static PDisk"
                    << TErrorParams::NodeId(pdiskId.NodeId) << TErrorParams::PDiskId(pdiskId.PDiskId);
            }
        }

        PDiskKinds.Unshare().erase(name);
        PDiskKindNames.Unshare().erase(id);
        ChangedPDiskKinds.erase(name);
    }

} // namespace NKikimr::NBsController
