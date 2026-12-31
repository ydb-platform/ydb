#include "distconf.h"
#include "distconf_quorum.h"
#include "distconf_statestorage_config_generator.h"

#include <ydb/core/blobstorage/base/infer_pdisk_slot_count_settings.h>
#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/blobstorage/base/pdisk_config_validation.h>
#include <ydb/core/blobstorage/base/storage_pool_pile_override.h>
#include <ydb/core/mind/bscontroller/group_geometry_info.h>

#include <google/protobuf/util/message_differencer.h>

namespace NKikimr::NStorage {

    namespace {
        std::optional<TString> ValidateStaticPileOverrides(const NKikimrBlobStorage::TStorageConfig& config) {
            const auto& registry = config.GetClusterStateDetails().GetPileRegistry();
            try {
                for (const auto& group : config.GetBlobStorageConfig().GetServiceSet().GetGroups()) {
                    if (!group.HasBridgePileId() || !group.RingsSize()) {
                        continue;
                    }
                    const auto pileId = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
                    if (!pileId || pileId.GetPileIndex() >= registry.PilesSize()) {
                        continue;
                    }
                    auto settings = config.GetSelfManagementConfig();
                    const auto& name = registry.GetPiles(pileId.GetPileIndex()).GetName();
                    if (const auto *rule = FindStoragePoolPileOverride(config.GetBlobStorageConfig(), name, std::nullopt)) {
                        ApplyStoragePoolPileOverride(settings, *rule);
                    }
                    auto erasure = static_cast<TBlobStorageGroupType::EErasureSpecies>(group.GetErasureSpecies());
                    if (settings.HasErasureSpecies() && !TBlobStorageGroupType::ParseErasureName(erasure, settings.GetErasureSpecies())) {
                        return "invalid static group ErasureSpecies";
                    }
                    const NBsController::TGroupGeometryInfo geometry(TBlobStorageGroupType(erasure), settings.GetGeometry());
                    if (erasure != group.GetErasureSpecies() || group.RingsSize() != geometry.GetNumFailRealms()) {
                        return "storage pool pile override changes erasure or topology of existing static group";
                    }
                    for (const auto& realm : group.GetRings()) {
                        if (realm.FailDomainsSize() != geometry.GetNumFailDomainsPerFailRealm()) {
                            return "storage pool pile override changes topology of existing static group";
                        }
                        for (const auto& domain : realm.GetFailDomains()) {
                            if (domain.VDiskLocationsSize() != geometry.GetNumVDisksPerFailDomain()) {
                                return "storage pool pile override changes topology of existing static group";
                            }
                        }
                    }
                }
            } catch (const std::exception& ex) {
                return TStringBuilder() << "invalid static group pile override: " << ex.what();
            }
            return std::nullopt;
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Inter-config validation

    std::optional<TString> ValidateConfigUpdate(const NKikimrBlobStorage::TStorageConfig& base,
            const NKikimrBlobStorage::TNodeWardenServiceSet& proposed, const THashSet<ui32>& invalidatedNodeIds,
            const THashSet<TBridgePileId>& removedPileIds) {
        const auto& current = base.GetBlobStorageConfig().GetServiceSet();
        THashMap<std::tuple<ui32, ui32>, const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk*> pdisks;
        for (const auto& pdisk : current.GetPDisks()) {
            if (const auto [_, inserted] = pdisks.try_emplace(std::tuple(pdisk.GetNodeID(), pdisk.GetPDiskID()),
                    &pdisk); !inserted) {
                return "duplicate NodeID:PDiskID in current config";
            }
        }
        THashSet<std::tuple<ui32, ui32>> invalidatedPDiskIds;
        for (const auto& pdisk : proposed.GetPDisks()) {
            const auto it = pdisks.find(std::make_tuple(pdisk.GetNodeID(), pdisk.GetPDiskID()));
            if (it != pdisks.end() && !invalidatedNodeIds.contains(pdisk.GetNodeID())) {
                const auto& previous = *it->second;
                if (previous.GetPath() != pdisk.GetPath()) {
                    invalidatedPDiskIds.insert(it->first);
                } else if (previous.GetPDiskGuid() != pdisk.GetPDiskGuid()) {
                    return TStringBuilder() << "PDiskGuid gets changed for pdisk " << pdisk.GetNodeID() << ':'
                        << pdisk.GetPDiskID();
                } else if (google::protobuf::util::MessageDifferencer::Equals(
                        previous.GetPDiskConfig(), pdisk.GetPDiskConfig())) {
                    // A committed configuration must remain recoverable even if its scheduler weights are invalid.
                    continue;
                }
            }
            if (pdisk.HasPDiskConfig()) {
                const TString context = TStringBuilder() << "pdisk NodeID# " << pdisk.GetNodeID()
                    << " PDiskID# " << pdisk.GetPDiskID();
                if (auto error = ValidatePDiskSchedulerConfig(pdisk.GetPDiskConfig(), context)) {
                    // Self-heal can assign a static VDisk to a drive with legacy weights.
                    bool inherited = false;
                    if (it == pdisks.end() && !invalidatedNodeIds.contains(pdisk.GetNodeID())) {
                        EnumerateConfigDrives(base, pdisk.GetNodeID(), [&](const auto&, const auto& drive) {
                            if (drive.GetPath() == pdisk.GetPath() && google::protobuf::util::MessageDifferencer::Equals(
                                    drive.GetPDiskConfig(), pdisk.GetPDiskConfig())) {
                                inherited = true;
                            }
                        }, nullptr, true);
                    }
                    if (!inherited) {
                        return error;
                    }
                }
            }
        }

        THashMap<ui32, ui32> currentGroupGens;
        THashSet<ui32> removedPartGroupIds; // parts of bridged groups in the piles being removed, they go away with VDisks
        for (const auto& group : current.GetGroups()) {
            currentGroupGens.emplace(group.GetGroupID(), group.GetGroupGeneration());
            const auto bridgePileId = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
            if (removedPileIds.contains(bridgePileId)) {
                removedPartGroupIds.insert(group.GetGroupID());
            }
        }

        // make a list of slots in current config
        THashMap<TVDiskID, std::tuple<ui32, ui32, ui32, ui64>> vdisks;
        for (const auto& vslot : current.GetVDisks()) {
            TVDiskID vdiskId = VDiskIDFromVDiskID(vslot.GetVDiskID());
            const auto it = currentGroupGens.find(vdiskId.GroupID.GetRawId());
            if (it == currentGroupGens.end() || it->second != vdiskId.GroupGeneration ||
                    removedPartGroupIds.contains(it->first)) {
                continue;
            }
            vdiskId.GroupGeneration = 0;
            const auto& l = vslot.GetVDiskLocation();
            if (const auto [_, inserted] = vdisks.try_emplace(vdiskId, l.GetNodeID(),
                    l.GetPDiskID(), l.GetVDiskSlotID(), l.GetPDiskGuid()); !inserted) {
                return "duplicate VDiskID in current config";
            }
        }

        THashMap<ui32, ui32> proposedGroupGens;
        for (const auto& group : proposed.GetGroups()) {
            proposedGroupGens.emplace(group.GetGroupID(), group.GetGroupGeneration());
        }

        // scan vslots in new config and check if they match
        THashSet<ui32> changedGroups;
        for (const auto& vslot : proposed.GetVDisks()) {
            TVDiskID vdiskId = VDiskIDFromVDiskID(vslot.GetVDiskID());
            const auto groupIt = proposedGroupGens.find(vdiskId.GroupID.GetRawId());
            if (groupIt == proposedGroupGens.end() || groupIt->second != vdiskId.GroupGeneration) {
                continue;
            }
            vdiskId.GroupGeneration = 0;

            const auto& l = vslot.GetVDiskLocation();
            const auto it = vdisks.find(vdiskId);
            if (it == vdisks.end()) { // this is new vslot from a new group
                continue;
            }

            const bool changed = it->second != std::make_tuple(l.GetNodeID(), l.GetPDiskID(), l.GetVDiskSlotID(), l.GetPDiskGuid()) ||
                invalidatedNodeIds.contains(l.GetNodeID()) ||
                invalidatedPDiskIds.contains(std::make_tuple(l.GetNodeID(), l.GetPDiskID()));
            if (changed && !changedGroups.emplace(vdiskId.GroupID.GetRawId()).second) {
                return "more than one slot has changed in group";
            }

            vdisks.erase(it);
        }

        if (!vdisks.empty()) {
            return "vslots disappeared from config";
        }

        // check group generations and species
        THashMap<ui32, const NKikimrBlobStorage::TGroupInfo*> groupInfo;
        for (const auto& group : current.GetGroups()) {
            groupInfo.try_emplace(group.GetGroupID(), &group);
        }
        for (const auto& group : proposed.GetGroups()) {
            if (const auto it = groupInfo.find(group.GetGroupID()); it != groupInfo.end()) {
                const auto& currentGroup = *it->second;
                if (group.GetGroupGeneration() != currentGroup.GetGroupGeneration() &&
                        group.GetGroupGeneration() != currentGroup.GetGroupGeneration() + 1) {
                    return "incorrect group generation change";
                } else if (removedPartGroupIds.contains(group.GetGroupID()) && !group.RingsSize()) {
                    // inline pile of the pile being removed, the group stays as bridge proxy one only
                } else if (group.GetErasureSpecies() != currentGroup.GetErasureSpecies()) {
                    return "sudden group ErasureSpecies change";
                } else if (group.RingsSize() != currentGroup.RingsSize()) {
                    return "sudden group geometry change";
                } else if (group.RingsSize() && group.GetRings(0).FailDomainsSize() != currentGroup.GetRings(0).FailDomainsSize()) {
                    return "sudden group geometry change";
                }
                groupInfo.erase(it);
            }
        }

        for (const ui32 groupId : removedPartGroupIds) {
            groupInfo.erase(groupId);
        }
        if (!groupInfo.empty()) {
            return "groups disappeared from config";
        }

        return {};
    }

    static std::optional<TString> ValidateConfigVoterUpdate(const NKikimrBlobStorage::TStorageConfig& current,
            const NKikimrBlobStorage::TStorageConfig& proposed, bool switchVoting) {
        const auto after = GetVotersInRetainedPiles(proposed, current);
        if (!after.DisksSize()) {
            return "Configuration voting requires one static group on configured disks";
        }
        if (!proposed.HasClusterState() && !switchVoting) {
            return {};
        }
        const auto before = GetVotersInRetainedPiles(current, proposed);
        if (switchVoting && (!HasSameConfiguredDrives(current, proposed) || !SameConfigVoters(before, after))) {
            return "Switch configuration voting separately from changing the disk list or static group";
        }
        if (!proposed.HasClusterState()) {
            return {};
        }
        if (!before.DisksSize()) {
            return "Invalid current bridge voting layout";
        }

        using TState = NKikimrBridge::TClusterState;
        const auto& oldState = current.GetClusterState();
        const auto& newState = proposed.GetClusterState();
        const auto& oldRegistry = current.GetClusterStateDetails().GetPileRegistry();
        const auto& newRegistry = proposed.GetClusterStateDetails().GetPileRegistry();
        bool quorumChanged = false;
        bool membershipChanged = false;
        for (size_t i = 0; i < Max(oldState.PerPileStateSize(), newState.PerPileStateSize()); ++i) {
            const auto id = TBridgePileId::FromPileIndex(i);
            const auto from = NBridge::GetPileState(oldState, id);
            const auto to = NBridge::GetPileState(newState, id);
            if (from == TState::INACTIVE && to == TState::INACTIVE) {
                continue;
            }
            if (switchVoting && (from != TState::SYNCHRONIZED || to != TState::SYNCHRONIZED)) {
                return "Switch voting only with all piles synchronized";
            }
            if (i >= oldRegistry.PilesSize() || i >= newRegistry.PilesSize() ||
                    oldRegistry.GetPiles(i).GetName() != newRegistry.GetPiles(i).GetName()) {
                return "Cannot rename a provisioned pile";
            }
            const auto added = newRegistry.GetPiles(i).GetAddedGeneration();
            if (added != (from == TState::INACTIVE ? newState.GetGeneration() : oldRegistry.GetPiles(i).GetAddedGeneration())) {
                return "Unexpected pile creation generation";
            }
            if (from == TState::INACTIVE || to == TState::INACTIVE) {
                using TOp = NKikimrBridge::TClusterStateDetails::TPendingPileOperation;
                const bool adding = from == TState::INACTIVE;
                const auto& details = (adding ? proposed : current).GetClusterStateDetails();
                if (membershipChanged || (adding ? to : from) != TState::DISCONNECTED ||
                        NBridge::GetPendingPileOperationPileId(details) != id ||
                        details.GetPendingPileOperation().GetKind() != (adding ? TOp::ADD : TOp::REMOVE)) {
                    return "Only AddPile and RemovePile can change a disconnected pile's static group membership";
                }
                membershipChanged = true;
                continue;
            }
            quorumChanged |= NBridge::PileStateTraits(from).RequiresConfigQuorum
                != NBridge::PileStateTraits(to).RequiresConfigQuorum;
        }

        if (membershipChanged && (quorumChanged || !SameConfigVoters(before, after))) {
            return "Add or remove a pile separately from changing the voting quorum";
        }
        THashMap<ui64, const TConfigVoter*> previous;
        for (const auto& disk : before.GetDisks()) {
            previous.emplace(disk.GetGuid(), &disk);
        }
        const auto pile = [](const TConfigVoter& disk) -> TStringBuf {
            return disk.GetNodeId().GetLocation().GetBridgePileName();
        };
        const TConfigVoter* added = nullptr;
        for (const auto& disk : after.GetDisks()) {
            if (const auto it = previous.find(disk.GetGuid()); it != previous.end()
                    && SameConfigVoter(*it->second, disk) && pile(*it->second) == pile(disk)) {
                previous.erase(it);
            } else if (added || switchVoting || quorumChanged) {
                return "Move only one configuration voter at a time, separately from changing voting mode or quorum piles";
            } else {
                added = &disk;
            }
        }
        if (previous.size() != (added ? 1u : 0u) || (added && pile(*previous.begin()->second) != pile(*added))) {
            return "A configuration voter must be replaced within its pile";
        }
        return {};
    }

    std::optional<TString> ValidateConfigUpdate(const NKikimrBlobStorage::TStorageConfig& current,
            const NKikimrBlobStorage::TStorageConfig& proposed) {
        if (proposed.GetGeneration() <= current.GetGeneration()) {
            return TStringBuilder() << "invalid proposed config generation current# " << current.GetGeneration()
                << " proposed# " << proposed.GetGeneration();
        }
        const bool voting = IsVotingConfig(current);
        const bool nextVoting = IsVotingConfig(proposed);
        if (voting || nextVoting) {
            if (!current.GetGeneration()) {
                return "Enable configuration voting after bootstrapping the cluster";
            }
            if (!proposed.GetSelfManagementConfig().GetEnabled() || proposed.HasClusterState() != current.HasClusterState()) {
                return "Disable configuration voting before disabling distconf or converting to bridge";
            }
            if (auto error = ValidateConfigVoterUpdate(current, proposed, voting != nextVoting)) {
                return error;
            }
            if (current.GetSelfAssemblyUUID() != proposed.GetSelfAssemblyUUID() || current.GetClusterUUID() != proposed.GetClusterUUID()) {
                return "Changing the cluster identity is not supported while using configuration voting";
            }
        }

        if (current.HasDataCenterStates() && !proposed.HasDataCenterStates()) {
            return "DC state snapshot cannot be removed";
        }
        bool dcFailover = HasExcludedDataCenters(current) || HasExcludedDataCenters(proposed);
        if (dcFailover) {
            if (ClassifyDataCenterTransition(current, proposed) == EDataCenterTransition::Invalid) {
                return "Only one data center may change availability at a time";
            }
            using google::protobuf::util::MessageDifferencer;
            if (!MessageDifferencer::Equals(current.GetStateStorageConfig(), proposed.GetStateStorageConfig())
                    || !MessageDifferencer::Equals(current.GetStateStorageBoardConfig(), proposed.GetStateStorageBoardConfig())
                    || !MessageDifferencer::Equals(current.GetSchemeBoardConfig(), proposed.GetSchemeBoardConfig())) {
                return "Cannot replace State Storage rings during data center failover";
            }
        }
        if (auto error = ValidateConfig(proposed)) {
            return TStringBuilder() << "proposed config validation failed: " << *error;
        }
        // Every proposition passes here, including a direct UpdateConfig that never consults BSC.
        if (auto error = ValidateProposedStoragePoolPileOverrides(proposed.GetBlobStorageConfig(),
                &current.GetBlobStorageConfig())) {
            return TStringBuilder() << "proposed config validation failed: " << *error;
        }
        if (current.GetBlobStorageConfig().StoragePoolPileOverridesSize()) {
            if (auto error = ValidateStaticPileOverrides(proposed)) {
                return error;
            }
        }

        // A direct UpdateConfig can change host settings before any static PDisk uses the drive.
        THashMap<ui64, const NKikimrBlobStorage::TDefineHostConfig*> hosts;
        for (const auto& host : current.GetBlobStorageConfig().GetDefineHostConfig()) {
            hosts.emplace(host.GetHostConfigId(), &host);
        }
        for (const auto& host : proposed.GetBlobStorageConfig().GetDefineHostConfig()) {
            const auto it = hosts.find(host.GetHostConfigId());
            if (it != hosts.end() && google::protobuf::util::MessageDifferencer::Equals(*it->second, host)) {
                continue;
            }
            const TString context = TStringBuilder() << "HostConfigId# " << host.GetHostConfigId();
            if (host.HasDefaultHostPDiskConfig()) {
                if (auto error = ValidatePDiskSchedulerConfig(host.GetDefaultHostPDiskConfig(), context)) {
                    return error;
                }
            }
            for (const auto& drive : host.GetDrive()) {
                if (drive.HasPDiskConfig()) {
                    if (auto error = ValidatePDiskSchedulerConfig(drive.GetPDiskConfig(),
                            TStringBuilder() << context << " Path# " << drive.GetPath())) {
                        return error;
                    }
                }
            }
        }

        const auto& currentDetails = current.GetClusterStateDetails();
        const bool clusterStateRemoved = NBridge::IsRollbackPending(currentDetails) && !proposed.HasClusterState();
        if (currentDetails.GetNonUniformStorageEnabled() && !proposed.GetClusterStateDetails().GetNonUniformStorageEnabled()
                && !clusterStateRemoved) {
            // it goes away only along with the cluster state, when the bridged cluster is rolled back
            return "non-uniform storage activation can't be disabled";
        }
        if (const ui32 level = GetRequiredBridgeFeatureLevel(current); level >= BridgeFeatureLevelLocalLeases &&
                GetRequiredBridgeFeatureLevel(proposed) < level && !clusterStateRemoved) {
            // nodes not keeping pile leases could retire grants before the leases have run out
            return "bridge feature level can't be lowered once local lease confirmation has been enabled";
        }

        THashMap<ui32, const NKikimrBlobStorage::TNodeIdentifier*> currentNodeMap;
        for (const auto& node : current.GetAllNodes()) {
            if (!currentNodeMap.try_emplace(node.GetNodeId(), &node).second) {
                return "duplicate NodeId in current config";
            }
        }

        THashSet<ui32> invalidatedNodeIds;
        for (const auto& node : proposed.GetAllNodes()) {
            if (auto it = currentNodeMap.find(node.GetNodeId()); it != currentNodeMap.end()) {
                const NKikimrBlobStorage::TNodeIdentifier& previous = *it->second;
                if (dcFailover && previous.GetLocation().GetDataCenter() != node.GetLocation().GetDataCenter()) {
                    return "Cannot move a node between data centers during data center failover";
                }
                if (previous.GetHost() != node.GetHost() || previous.GetPort() != node.GetPort()) {
                    invalidatedNodeIds.insert(node.GetNodeId());
                }
            }
        }

        // piles becoming INACTIVE are removed from the cluster along with their parts of static groups
        THashSet<TBridgePileId> removedPileIds;
        if (current.HasClusterState() && proposed.HasClusterState()) {
            for (size_t i = 0; i < current.GetClusterState().PerPileStateSize(); ++i) {
                const auto pileId = TBridgePileId::FromPileIndex(i);
                using TClusterState = NKikimrBridge::TClusterState;
                if (NBridge::GetPileState(current.GetClusterState(), pileId) != TClusterState::INACTIVE &&
                        NBridge::GetPileState(proposed.GetClusterState(), pileId) == TClusterState::INACTIVE) {
                    removedPileIds.insert(pileId);
                }
            }
        }

        if (proposed.GetBlobStorageConfig().HasServiceSet()) {
            return ValidateConfigUpdate(current, proposed.GetBlobStorageConfig().GetServiceSet(), invalidatedNodeIds,
                removedPileIds);
        } else if (current.HasBlobStorageConfig() && !proposed.HasBlobStorageConfig()) {
            return "BlobStorageConfig section disappeared in proposed config";
        } else if (current.GetBlobStorageConfig().HasServiceSet()) {
            return "ServiceSet section disappeared in proposed config";
        }

        return {};
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Intra-config validation code

    std::optional<TString> ValidateConfig(const NKikimrBlobStorage::TNodeWardenServiceSet& config, const THashSet<ui32>& nodeIds) {
        // build a map of pdisks
        THashSet<std::tuple<ui32, TString>> pdisksByPath; // nodeId:path
        THashMap<std::tuple<ui32, ui32>, ui64> pdisksById; // nodeId:pdiskId
        for (const auto& pdisk : config.GetPDisks()) {
            if (!pdisk.HasNodeID()) {
                return "NodeID field missing";
            } else if (!pdisk.HasPDiskID()) {
                return "PDiskID field missing";
            } else if (!pdisk.HasPath()) {
                return "Path field missing";
            } else if (!pdisk.HasPDiskGuid()) {
                return "PDiskGuid field missing";
            } else if (!pdisk.HasPDiskCategory()) {
                return "PDiskCategory field missing";
            }

            const ui32 nodeId = pdisk.GetNodeID();
            if (!nodeIds.contains(nodeId)) {
                return "pdisk NodeID points to nonexistent node";
            }

            const ui32 pdiskId = pdisk.GetPDiskID();
            if (pdisk.HasPDiskConfig()) {
                const TString context = TStringBuilder() << "pdisk NodeID# " << nodeId << " PDiskID# " << pdiskId;
                if (auto error = ::NKikimr::ValidatePDiskSlotConfig(pdisk.GetPDiskConfig(), context)) {
                    return error;
                }
            }

            if (const auto [_, inserted] = pdisksById.emplace(std::make_tuple(nodeId, pdiskId), pdisk.GetPDiskGuid()); !inserted) {
                return "duplicate NodeID:PDiskID for pdisk";
            }

            const TString path = pdisk.GetPath();
            if (const auto [_, inserted] = pdisksByPath.emplace(nodeId, path); !inserted) {
                return "duplicate NodeID:Path for pdisk";
            }
        }

        // scan vslots
        THashSet<std::tuple<ui32, ui32, ui32>> vslots; // nodeId:pdiskId:vslotId
        THashMap<TVDiskID, std::tuple<ui32, ui32, ui32, ui64, bool>> vdisks; // vdiskId -> nodeId:pdiskId:vslotId:guid:donor
        for (const auto& vslot : config.GetVDisks()) {
            if (!vslot.HasVDiskID()) {
                return "VDiskID field missing";
            } else if (!vslot.HasVDiskLocation()) {
                return "VDiskLocation field missing";
            }

            const TVDiskID vdiskId = VDiskIDFromVDiskID(vslot.GetVDiskID());

            const auto& l = vslot.GetVDiskLocation();
            if (!l.HasNodeID() || !l.HasPDiskID() || !l.HasVDiskSlotID() || !l.HasPDiskGuid()) {
                return "VDiskLocation incomplete";
            }

            const ui32 nodeId = l.GetNodeID();
            const ui32 pdiskId = l.GetPDiskID();
            const ui32 vslotId = l.GetVDiskSlotID();
            const ui64 pdiskGuid = l.GetPDiskGuid();

            if (const auto it = pdisksById.find(std::make_tuple(nodeId, pdiskId)); it == pdisksById.end()) {
                return "NodeID:PDiskID not found for vdisk";
            } else if (it->second != pdiskGuid) {
                return "PDiskGuid mismatch in VDiskLocation";
            }

            if (const auto [_, inserted] = vslots.emplace(nodeId, pdiskId, vslotId); !inserted) {
                return "duplicate NodeID:PDiskID:VDiskSlotID for vdisk";
            }

            if (vslot.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY) {
                continue;
            }

            if (const auto [_, inserted] = vdisks.try_emplace(vdiskId, nodeId, pdiskId, vslotId, pdiskGuid, vslot.HasDonorMode()); !inserted) {
                return "duplicate VDiskID";
            }
        }

        // scan donors
        for (const auto& vslot : config.GetVDisks()) {
            for (const auto& donor : vslot.GetDonors()) {
                if (!donor.HasVDiskId() || !donor.HasVDiskLocation()) {
                    return "incorrect Donor record";
                }
                const TVDiskID vdiskId = VDiskIDFromVDiskID(donor.GetVDiskId());
                const auto it = vdisks.find(vdiskId);
                if (it == vdisks.end()) {
                    return "incorrect Donor reference";
                }
                const auto& [nodeId, pdiskId, vslotId, pdiskGuid, isDonor] = it->second;
                if (!isDonor) {
                    return "incorrect Donor reference";
                }
                const auto& loc = donor.GetVDiskLocation();
                if (nodeId != loc.GetNodeID() || pdiskId != loc.GetPDiskID() || vslotId != loc.GetVDiskSlotID() ||
                        pdiskGuid != loc.GetPDiskGuid()) {
                    return "incorrect Donor reference";
                }
                vdisks.erase(it);
            }
        }

        // now process groups
        THashMap<TGroupId, const NKikimrBlobStorage::TGroupInfo*> groupMap;
        for (const auto& group : config.GetGroups()) {
            const auto [it, inserted] = groupMap.emplace(TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID), &group);
            if (!inserted) {
                return "duplicate GroupID";
            }
        }
        for (const auto& group : config.GetGroups()) {
            if (!group.HasGroupID()) {
                return "GroupID field missing";
            } else if (!group.HasGroupGeneration()) {
                return "GroupGeneration field missing";
            } else if (group.HasBridgeGroupState()) {
                // the set of piles is validated against cluster state, see below
                const char *error = nullptr;
                NBridge::FindGroupPile(group.GetBridgeGroupState(), [&](TBridgePileId,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    const auto refGroupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    if (const auto it = groupMap.find(refGroupId); it == groupMap.end()) {
                        error = "missing referenced group";
                    } else if (it->second->GetGroupGeneration() != pile.GetGroupGeneration()) {
                        error = "incorrect referenced group generation";
                    }
                    return error != nullptr;
                });
                if (error) {
                    return error;
                }
                if (!group.HasBridgeProxyGroupId() || group.GetBridgeProxyGroupId() != group.GetGroupID()) {
                    continue; // bridge proxy group has no VDisks of its own; inline pile has them and is validated below
                }
            }
            if (!group.HasErasureSpecies()) {
                return "ErasureSpecies field missing";
            }

            const ui32 groupId = group.GetGroupID();
            const ui32 groupGen = group.GetGroupGeneration();

            const auto e = static_cast<TBlobStorageGroupType::EErasureSpecies>(group.GetErasureSpecies());
            const TBlobStorageGroupType gtype(e);
            std::optional<ui32> numFailDomainsInFailRealm;

            for (ui32 failRealmIdx = 0, count = group.RingsSize(); failRealmIdx < count; ++failRealmIdx) {
                const auto& realm = group.GetRings(failRealmIdx);
                if (!numFailDomainsInFailRealm) {
                    numFailDomainsInFailRealm.emplace(realm.FailDomainsSize());
                } else if (*numFailDomainsInFailRealm != realm.FailDomainsSize()) {
                    return "different number of FailDomains within different fail realms";
                }
                if (failRealmIdx > Max<ui8>()) {
                    return "too many fail realms";
                }
                for (ui32 failDomainIdx = 0; failDomainIdx < *numFailDomainsInFailRealm; ++failDomainIdx) {
                    const auto& domain = realm.GetFailDomains(failDomainIdx);
                    if (domain.VDiskLocationsSize() != 1) {
                        return "VDiskLocations within fail domain must have exact size of 1";
                    }
                    if (failDomainIdx > Max<ui8>()) {
                        return "too many fail domains";
                    }
                    for (ui32 vdiskIdx = 0, count = domain.VDiskLocationsSize(); vdiskIdx < count; ++vdiskIdx) {
                        const auto& l = domain.GetVDiskLocations(vdiskIdx);
                        if (!l.HasNodeID() || !l.HasPDiskID() || !l.HasVDiskSlotID() || !l.HasPDiskGuid()) {
                            return "VDiskLocations item incomplete";
                        }

                        const ui32 nodeId = l.GetNodeID();
                        const ui32 pdiskId = l.GetPDiskID();
                        const ui32 vslotId = l.GetVDiskSlotID();
                        const ui64 pdiskGuid = l.GetPDiskGuid();

                        const TVDiskID vdiskId(TGroupId::FromValue(groupId), groupGen, failRealmIdx, failDomainIdx, vdiskIdx);

                        if (const auto it = vdisks.find(vdiskId); it == vdisks.end()) {
                            return TStringBuilder() << "vslot with specific VDiskID is not found"
                                << " GroupId# " << groupId
                                << " VDiskId# " << vdiskId
                                << " NodeId# " << nodeId
                                << " PDiskId# " << pdiskId
                                << " VSlotId# " << vslotId
                                << " PDiskGuid# " << pdiskGuid;
                        } else if (it->second != std::make_tuple(nodeId, pdiskId, vslotId, pdiskGuid, false)) {
                            return "VDiskLocation mismatch";
                        } else {
                            vdisks.erase(it);
                        }
                    }
                }
            }

            if (e == TBlobStorageGroupType::ErasureMirror3dc) {
                if (group.RingsSize() < 3 || *numFailDomainsInFailRealm < 3) {
                    return "mirror-3-dc group is too small";
                }
            } else {
                if (group.RingsSize() != 1) {
                    return "non-mirror-3-dc group must have exactly one ring";
                } else if (*numFailDomainsInFailRealm < gtype.BlobSubgroupSize()) {
                    return "group size is too small";
                }
            }
        }

        if (!vdisks.empty()) {
            return "unused vslots remaining";
        }

        return {};
    }

    std::optional<TString> ValidateConfig(const NKikimrConfig::TBlobStorageConfig& config, const THashSet<ui32>& nodeIds) {
        if (auto error = ValidateStoragePoolPileOverrides(config)) {
            return error;
        }
        try {
            for (const auto& rule : config.GetStoragePoolPileOverrides()) {
                if (rule.HasErasureSpecies()) {
                    TBlobStorageGroupType::EErasureSpecies erasure;
                    TBlobStorageGroupType::ParseErasureName(erasure, rule.GetErasureSpecies());
                    const NBsController::TGroupGeometryInfo geometry(TBlobStorageGroupType(erasure), rule.GetGeometry());
                }
            }
        } catch (const std::exception& ex) {
            return TStringBuilder() << "invalid storage pool pile override geometry: " << ex.what();
        }

        if (config.HasServiceSet()) {
            if (auto error = ValidateConfig(config.GetServiceSet(), nodeIds)) {
                return error;
            }
        }

        if (config.HasInferPDiskSlotCountSettings()) {
            if (auto error = ValidateInferPDiskSlotCountSettings(
                    config.GetInferPDiskSlotCountSettings(), "BlobStorageConfig.InferPDiskSlotCountSettings")) {
                return error;
            }
        }

        return {};
    }

    std::optional<TString> ValidateBridgeClusterState(const NKikimrBridge::TClusterState& state) {
        const auto primary = TBridgePileId::FromProto(&state, &NKikimrBridge::TClusterState::GetPrimaryPile);
        const auto promoted = TBridgePileId::FromProto(&state, &NKikimrBridge::TClusterState::GetPromotedPile);
        if (!primary || primary.GetPileIndex() >= state.PerPileStateSize()) {
            return "Incorrect primary pile";
        } else if (!promoted || promoted.GetPileIndex() >= state.PerPileStateSize()) {
            return "Incorrect promoted pile";
        } else if (state.GetPerPileState(primary.GetPileIndex()) != NKikimrBridge::TClusterState::SYNCHRONIZED) {
            return "Incorrect primary pile state";
        } else if (state.GetPerPileState(promoted.GetPileIndex()) != NKikimrBridge::TClusterState::SYNCHRONIZED) {
            return "Incorrect promoted pile state";
        }
        for (const auto pileState : state.GetPerPileState()) {
            if (!NKikimrBridge::TClusterState::EPileState_IsValid(pileState)) {
                return "Incorrect pile state";
            }
        }
        return {};
    }

    std::optional<TString> ValidateConfig(const NKikimrBlobStorage::TStorageConfig& config) {
        if (config.HasCompressedStorageYaml()) {
            return UnsupportedStorageYaml;
        }
        if (config.HasDataCenterStates()) {
            std::expected<TDataCenterStates, TString> states = ParseDataCenterStates(config.GetDataCenterStates());
            if (!states) {
                return states.error();
            }
            auto normalized = config;
            try {
                if (ApplyStaticDataCenterStates(&normalized, *states, *states)) {
                    return "Static group roles do not match authoritative DC states";
                }
            } catch (const yexception& error) {
                return error.what();
            }
        }
        if (HasExcludedDataCenters(config)) {
            if (!config.GetSelfManagementConfig().GetEnabled()) {
                return "Cannot disable distconf self-management during data center failover";
            }
            if (config.HasClusterState()) {
                return "Invalid data center quorum policy";
            }
            if (std::optional<TString> error = ValidateDataCenterStateStorage(config)) {
                return error;
            }
        }
        if (config.HasClusterState()) {
            if (auto error = ValidateBridgeClusterState(config.GetClusterState())) {
                return error;
            }
        }
        // validate node list
        THashSet<ui32> nodeIds;
        THashSet<std::tuple<TString, ui16>> fqdns;
        for (const auto& node : config.GetAllNodes()) {
            const ui32 port = node.GetPort();
            if (port > Max<ui16>()) {
                return "invalid Port provided";
            } else if (!node.GetNodeId() || node.GetNodeId() >= (1 << 20)) {
                return "invalid NodeId provided";
            } else if (const auto [_, inserted] = nodeIds.insert(node.GetNodeId()); !inserted) {
                return TStringBuilder() << "duplicate NodeId: " << node.GetNodeId();
            } else if (const auto [_, inserted] = fqdns.emplace(node.GetHost(), node.GetPort()); !inserted) {
                return TStringBuilder() << "duplicate FQDN: " << node.GetHost() << ':' << node.GetPort();
            }
        }

        if (config.HasBlobStorageConfig()) {
            if (auto error = ValidateConfig(config.GetBlobStorageConfig(), nodeIds)) {
                return error;
            }
        }

        if (const auto& details = config.GetClusterStateDetails(); details.GetNonUniformStorageEnabled()) {
            if (!config.HasClusterState() || details.GetBscConversionPending()) {
                return "non-uniform storage requires a bridged cluster with BSC conversion complete";
            }
            if (GetRequiredBridgeFeatureLevel(config) < BridgeFeatureLevelNonUniformStorage) {
                return "non-uniform storage requires the corresponding bridge feature level";
            }
        }

        if (config.GetClusterStateDetails().HasLocalGetBlock() && (!config.HasClusterState() ||
                GetRequiredBridgeFeatureLevel(config) < BridgeFeatureLevelLocalLeases)) {
            return "local lease confirmation requires a bridged cluster and the corresponding bridge feature level";
        }

        if (const auto& details = config.GetClusterStateDetails(); details.HasPileRegistry()) {
            if (!config.HasClusterState()) {
                return "PileRegistry is set for not bridged cluster";
            } else if (auto error = NBridge::ValidatePileRegistry(details.GetPileRegistry(), config.GetClusterState())) {
                return *error;
            }
        }

        for (const auto& pile : config.GetClusterStateDetails().GetPileRegistry().GetPiles()) {
            if (const auto error = ValidateBackupPileConfig(pile.GetType(), pile.HasBackup() ? &pile.GetBackup() : nullptr)) {
                return *error;
            }
            if (pile.GetType() == NKikimrBridge::BACKUP &&
                    (!pile.HasName() || !pile.GetBackupDefinitionGeneration() || !pile.GetBackupConfigRevision() ||
                    GetRequiredBridgeFeatureLevel(config) < BridgeFeatureLevelBackupPile)) {
                return "backup storage requires a named pile, a definition generation, a profile revision and the backup pile feature level";
            }
        }

        if (config.HasClusterState() && config.GetBlobStorageConfig().StoragePoolPileOverridesSize()) {
            if (GetRequiredBridgeFeatureLevel(config) < BridgeFeatureLevelPileOverrides) {
                return "storage pool pile overrides require the corresponding bridge feature level";
            }
            const auto& registry = config.GetClusterStateDetails().GetPileRegistry();
            for (const auto& rule : config.GetBlobStorageConfig().GetStoragePoolPileOverrides()) {
                for (const auto& name : rule.GetPileName()) {
                    bool found = false;
                    for (const auto& pile : registry.GetPiles()) {
                        found |= pile.HasName() && pile.GetName() == name;
                    }
                    if (!found) {
                        return TStringBuilder() << "unknown pile in storage pool pile override: " << name;
                    }
                }
            }
            if (auto error = ValidateStaticPileOverrides(config)) {
                return error;
            }
        }

        if (config.HasClusterState()) {
            // bridged static group has its part in every pile, except for INACTIVE ones
            const auto& clusterState = config.GetClusterState();
            for (const auto& group : config.GetBlobStorageConfig().GetServiceSet().GetGroups()) {
                if (!group.HasBridgeGroupState()) {
                    continue;
                }
                const auto& state = group.GetBridgeGroupState();
                if (clusterState.PerPileStateSize() < state.PileSize()) {
                    return TStringBuilder() << "bridged static group has more piles than ClusterState GroupId# "
                        << group.GetGroupID();
                }
                for (size_t i = 0; i < clusterState.PerPileStateSize(); ++i) {
                    const bool inactive = clusterState.GetPerPileState(i) == NKikimrBridge::TClusterState::INACTIVE;
                    if (inactive != !NBridge::GetGroupPile(state, TBridgePileId::FromPileIndex(i))) {
                        return TStringBuilder() << "bridged static group " << (inactive ? "has" : "lacks")
                            << " its part in pile in state "
                            << NKikimrBridge::TClusterState::EPileState_Name(clusterState.GetPerPileState(i))
                            << " GroupId# " << group.GetGroupID() << " PileIndex# " << i;
                    }
                }
            }
        }

        if (config.GetClusterStateDetails().GetBscConversionPending() &&
                config.GetClusterState().PerPileStateSize() != 1) {
            // piles can't be added until BSC converts its groups into bridged ones
            return "BscConversionPending is set while ClusterState doesn't contain exactly one pile";
        }

        return {};
    }

} // NKikimr::NStorage
