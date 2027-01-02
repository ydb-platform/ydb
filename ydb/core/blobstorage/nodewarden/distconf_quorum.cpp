#include "distconf_quorum.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/function_ref.h>

#include <algorithm>
#include <iterator>
#include <map>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    std::optional<bool> HasStorageQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, bool allowUnformatted,
            IOutputStream *out, const char *name);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    bool HasExcludedDataCenters(const NKikimrBlobStorage::TStorageConfig& config) {
        return std::ranges::any_of(config.GetDataCenterStates().GetDataCenter(), [](const auto& dc) {
            return dc.GetState() == NKikimrBlobStorage::TDataCenterState::EXCLUDED;
        });
    }

    static std::set<TString> GetExcludedDataCenters(const NKikimrBlobStorage::TStorageConfig& config) {
        std::set<TString> excluded;
        for (const auto& dc : config.GetDataCenterStates().GetDataCenter()) {
            if (dc.GetState() == NKikimrBlobStorage::TDataCenterState::EXCLUDED) {
                excluded.insert(dc.GetName());
            }
        }
        return excluded;
    }

    EDataCenterTransition ClassifyDataCenterTransition(const NKikimrBlobStorage::TStorageConfig& current,
            const NKikimrBlobStorage::TStorageConfig& proposed) {
        std::set<TString> before = GetExcludedDataCenters(current);
        std::set<TString> after = GetExcludedDataCenters(proposed);
        if (before.size() > 2 || after.size() > 2) {
            return EDataCenterTransition::Invalid;
        }
        if (before == after) {
            return EDataCenterTransition::Unchanged;
        }
        if (after.size() == before.size() + 1 && std::ranges::includes(after, before)) {
            return after.size() == 2 ? EDataCenterTransition::ToSingle : EDataCenterTransition::Exclude;
        }
        if (before.size() == after.size() + 1 && std::ranges::includes(before, after)) {
            return EDataCenterTransition::Rejoin;
        }
        return EDataCenterTransition::Invalid;
    }

    static bool UsesDataCenterQuorum(const NKikimrBlobStorage::TStorageConfig& config) {
        return config.GetGeneration() && !config.HasClusterState() && HasExcludedDataCenters(config);
    }

    static std::optional<bool> HasBootstrapNodeQuorum(const NKikimrBlobStorage::TStorageConfig& config,
                                                      const THashSet<TNodeIdentifier>& successfulNodes,
                                                      TStringStream *out) {
        if (config.GetGeneration() || !config.HasBlobStorageConfig() || config.GetBlobStorageConfig().HasServiceSet()) {
            return std::nullopt;
        }

        size_t numSuccessful = 0;
        for (const auto& node : config.GetAllNodes()) {
            numSuccessful += successfulNodes.contains(TNodeIdentifier(node));
        }
        const size_t numNodes = config.AllNodesSize();
        const bool hasQuorum = numSuccessful > numNodes - numSuccessful;
        if (!hasQuorum && out) {
            *out << " config:no-node-majority:" << numSuccessful << '/' << numNodes;
        }
        return hasQuorum;
    }

    static bool GetBridgeVoterGroups(const NKikimrBlobStorage::TStorageConfig& config,
            THashMap<ui32, TBridgePileId>& groupPiles) {
        const auto& state = config.GetClusterState();
        const auto& registry = config.GetClusterStateDetails().GetPileRegistry();
        if (ValidateBridgeClusterState(state) || NBridge::ValidatePileRegistry(registry, state)) {
            return false;
        }
        const auto& groups = config.GetBlobStorageConfig().GetServiceSet().GetGroups();
        const auto proxy = std::ranges::find_if(groups, [](const auto& group) { return group.HasBridgeGroupState(); });
        if (proxy == groups.end() || proxy->GetBridgeGroupState().PileSize() > state.PerPileStateSize()) {
            return false;
        }
        size_t parts = 0;
        for (size_t i = 0; i < state.PerPileStateSize(); ++i) {
            const bool inactive = state.GetPerPileState(i) == NKikimrBridge::TClusterState::INACTIVE;
            if (inactive != !NBridge::GetGroupPile(proxy->GetBridgeGroupState(), TBridgePileId::FromPileIndex(i))) {
                return false;
            }
            parts += !inactive;
        }
        for (const auto& group : groups) {
            if (group.HasBridgeGroupState()) {
                if (&group != &*proxy) {
                    return false;
                }
                if (!group.HasBridgeProxyGroupId()) {
                    continue;
                }
            }
            const auto id = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);
            const auto* part = NBridge::GetGroupPile(proxy->GetBridgeGroupState(), id);
            if (!part || part->GetGroupId() != group.GetGroupID() || !group.HasBridgeProxyGroupId()
                    || group.GetBridgeProxyGroupId() != proxy->GetGroupID()
                    || !groupPiles.emplace(group.GetGroupID(), id).second) {
                return false;
            }
        }
        return groupPiles.size() == parts;
    }

    static NKikimrBlobStorage::TConfigVoters GetConfigVotersImpl(const NKikimrBlobStorage::TStorageConfig& config,
            TFunctionRef<bool(TBridgePileId)> includePile) {
        NKikimrBlobStorage::TConfigVoters result;
        const auto& ss = config.GetBlobStorageConfig().GetServiceSet();
        THashMap<ui32, TBridgePileId> groupPiles;
        if (config.HasClusterState() ? !GetBridgeVoterGroups(config, groupPiles) : ss.GroupsSize() != 1) {
            return {};
        }
        THashMap<std::pair<ui32, TString>, std::pair<ui64, TBridgePileId>> active;
        for (const auto& disk : ss.GetPDisks()) {
            std::optional<TBridgePileId> pileId;
            for (const auto& vdisk : ss.GetVDisks()) {
                const auto& loc = vdisk.GetVDiskLocation();
                if (vdisk.HasDonorMode() || vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY
                        || loc.GetNodeID() != disk.GetNodeID() || loc.GetPDiskID() != disk.GetPDiskID()
                        || loc.GetPDiskGuid() != disk.GetPDiskGuid()) {
                    continue;
                }
                if (!config.HasClusterState()) {
                    pileId.emplace();
                    break;
                }
                const auto group = groupPiles.find(vdisk.GetVDiskID().GetGroupID());
                if (group == groupPiles.end() || (pileId && *pileId != group->second)) {
                    return {};
                }
                pileId = group->second;
            }
            if (pileId && !active.try_emplace(std::make_pair(disk.GetNodeID(), disk.GetPath()),
                    disk.GetPDiskGuid(), *pileId).second) {
                return {};
            }
        }
        THashSet<ui64> guids;
        THashSet<TBridgePileId> activePiles;
        const auto& registry = config.GetClusterStateDetails().GetPileRegistry();
        EnumerateConfigDrives(config, 0, [&](const auto& node, const auto& drive) {
            const auto it = active.find(std::make_pair(node.GetNodeId(), drive.GetPath()));
            if (it == active.end()) {
                return;
            }
            const auto [guid, pileId] = it->second;
            if (pileId && NBridge::ResolvePileId(registry, TNodeLocation(node.GetLocation()).GetBridgePileName()) != pileId) {
                return;
            }
            if (!guids.insert(guid).second) {
                return;
            }
            if (pileId) {
                activePiles.insert(pileId);
                if (!includePile(pileId)) {
                    return;
                }
            }
            auto* voter = result.AddDisks();
            TNodeIdentifier(node).Serialize(voter->MutableNodeId());
            if (pileId) {
                voter->MutableNodeId()->MutableLocation()->SetBridgePileName(registry.GetPiles(pileId.GetPileIndex()).GetName());
            }
            voter->SetPath(drive.GetPath());
            voter->SetGuid(guid);
        });
        if (guids.size() != active.size() || activePiles.size() != groupPiles.size()) {
            return {};
        }
        result.SetGeneration(config.GetGeneration());
        return result;
    }

    NKikimrBlobStorage::TConfigVoters GetConfigVoters(const NKikimrBlobStorage::TStorageConfig& config,
            TBridgePileId singleBridgePileId) {
        return GetConfigVotersImpl(config, [&](TBridgePileId id) {
            return singleBridgePileId ? id == singleBridgePileId
                : NBridge::PileStateTraits(NBridge::GetPileState(config.GetClusterState(), id)).RequiresConfigQuorum;
        });
    }

    NKikimrBlobStorage::TConfigVoters GetConfigVoters(const NKikimrBlobStorage::TStorageConfig& config,
            const THashSet<TBridgePileId>& excluded) {
        return GetConfigVotersImpl(config, [&](TBridgePileId id) {
            return !excluded.contains(id)
                && NBridge::PileStateTraits(NBridge::GetPileState(config.GetClusterState(), id)).RequiresConfigQuorum;
        });
    }

    NKikimrBlobStorage::TConfigVoters GetVotersInRetainedPiles(const NKikimrBlobStorage::TStorageConfig& config,
            const NKikimrBlobStorage::TStorageConfig& other) {
        return GetConfigVotersImpl(config, [&](TBridgePileId id) {
            return NBridge::GetPileState(other.GetClusterState(), id) != NKikimrBridge::TClusterState::INACTIVE;
        });
    }

    bool SameConfigVoter(const TConfigVoter& lhs, const TConfigVoter& rhs) {
        return lhs.GetGuid() == rhs.GetGuid() && lhs.GetPath() == rhs.GetPath()
            && TNodeIdentifier(lhs.GetNodeId()) == TNodeIdentifier(rhs.GetNodeId());
    }

    bool SameConfigVoters(const NKikimrBlobStorage::TConfigVoters& lhs, const NKikimrBlobStorage::TConfigVoters& rhs) {
        return std::ranges::is_permutation(lhs.GetDisks(), rhs.GetDisks(), SameConfigVoter);
    }

    template<typename TConfirmed>
    static bool HasVoterMajorityByPile(const NKikimrBlobStorage::TConfigVoters& voters, TConfirmed confirmed,
            IOutputStream *out) {
        struct TCount {
            TStringBuf Name;
            size_t Confirmed = 0;
            size_t Total = 0;
        };
        TStackVec<TCount, 2> piles;
        for (const auto& voter : voters.GetDisks()) {
            const TStringBuf name = voter.GetNodeId().GetLocation().GetBridgePileName();
            const auto it = std::ranges::find(piles, name, &TCount::Name);
            auto& pile = it == piles.end() ? piles.emplace_back(TCount{name}) : *it;
            ++pile.Total;
            pile.Confirmed += confirmed(voter);
        }
        if (piles.empty()) {
            piles.emplace_back();
        }
        for (const auto& pile : piles) {
            if (2 * pile.Confirmed <= pile.Total) {
                if (out) {
                    *out << " voters:no-quorum:" << pile.Confirmed << '/' << pile.Total;
                    if (!pile.Name.empty()) {
                        *out << " pile:" << pile.Name;
                    }
                }
                return false;
            }
        }
        return true;
    }

    bool HasVoterMajority(const NKikimrBlobStorage::TConfigVoters& voters, std::span<const TSuccessfulDisk> disks,
            IOutputStream *out) {
        return HasVoterMajorityByPile(voters, [&](const auto& voter) {
            return std::ranges::find(disks, TSuccessfulDisk{voter.GetNodeId(), voter.GetPath(), voter.GetGuid()}) != disks.end();
        }, out);
    }

    bool HasVoterMajority(const NKikimrBlobStorage::TConfigVoters& voters, const THashSet<ui32>& successfulNodes) {
        return HasVoterMajorityByPile(voters, [&](const auto& voter) {
            return successfulNodes.contains(voter.GetNodeId().GetNodeId());
        }, nullptr);
    }

    bool HasCommitQuorum(const NKikimrBlobStorage::TStorageConfig& config, const NKikimrBlobStorage::TConfigVoters& voters,
            std::span<TSuccessfulDisk> disks, const TNodeWardenConfig& nwConfig, IOutputStream *out,
            TBridgePileId singleBridgePileId) {
        return HasVoterMajority(voters, disks, out)
            && HasStorageQuorum(config, disks, singleBridgePileId, nwConfig, false, out, "commit").value_or(false);
    }

    bool HasNodeQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TNodeIdentifier> successful,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, TStringStream *out,
            bool allowConfigQuorum) {
        if (IsVotingConfig(config)) {
            auto voters = GetConfigVoters(config, singleBridgePileId);
            std::vector<TSuccessfulDisk> disks;
            for (const auto& voter : voters.GetDisks()) {
                const TNodeIdentifier node(voter.GetNodeId());
                if (std::ranges::find(successful, node) != successful.end()) {
                    disks.emplace_back(node, voter.GetPath(), voter.GetGuid());
                }
            }
            return HasVoterMajority(voters, disks, out) && (allowConfigQuorum ||
                HasStorageQuorum(config, disks, singleBridgePileId, nwConfig, false, out, "target").value_or(false));
        }
        THashSet<TNodeIdentifier> successfulNodes(successful.begin(), successful.end());
        if (allowConfigQuorum) {
            if (const auto quorum = HasBootstrapNodeQuorum(config, successfulNodes, out)) {
                return *quorum;
            }
        }

        std::vector<TSuccessfulDisk> disks;
        EnumerateConfigDrives(config, 0, [&](const auto& node, const auto& drive) {
            if (TNodeIdentifier nodeId(node); successfulNodes.contains(nodeId)) {
                disks.emplace_back(nodeId, drive.GetPath(), std::nullopt /*guid*/);
            }
        });
        std::optional<bool> storage = HasStorageQuorum(config, disks, singleBridgePileId, nwConfig, true, out, "config");
        if (allowConfigQuorum && !UsesDataCenterQuorum(config) && storage) {
            return *storage;
        }
        return storage.value_or(true) && HasDiskQuorum(config, disks, singleBridgePileId, nwConfig, out, "config");
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    TDiskQuorumLayout::TDiskQuorumLayout(const NKikimrBlobStorage::TStorageConfig& config,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig) {
        THashMap<TBridgePileId, size_t> pileIndexes;
        auto addPile = [&](TBridgePileId bridgePileId) {
            pileIndexes.emplace(bridgePileId, Piles.size());
            Piles.push_back(bridgePileId);
        };
        if (singleBridgePileId) {
            addPile(singleBridgePileId);
        } else if (config.HasClusterState()) {
            const auto& cs = config.GetClusterState();
            for (size_t i = 0; i < cs.PerPileStateSize(); ++i) {
                if (NBridge::PileStateTraits(cs.GetPerPileState(i)).RequiresConfigQuorum) {
                    // this pile is part of config quorum, we need it to be connected
                    addPile(TBridgePileId::FromPileIndex(i));
                }
            }
        } else {
            // default pile for non-bridged installations
            addPile(TBridgePileId());
        }

        // nodes of the config that is not a bridged one (or of the node that is not bridge-capable) are all in default
        // pile
        const auto registry = config.HasClusterState()
            ? GetPileRegistry(config, nwConfig.BridgeConfig.get())
            : std::nullopt;
        std::set<TString> excluded = UsesDataCenterQuorum(config) ? GetExcludedDataCenters(config) : std::set<TString>{};

        THashMap<std::tuple<size_t, TString>, size_t> cellIndexes; // (pile index, datacenter) -> cell index
        EnumerateConfigDrives(config, 0, [&](const NKikimrBlobStorage::TNodeIdentifier& node, const auto& drive) {
            if (excluded.contains(node.GetLocation().GetDataCenter())) {
                return;
            }
            TNodeLocation location(node.GetLocation());
            const auto bridgePileId = ResolveNodePileId(registry, location);
            if (!bridgePileId) {
                Y_DEBUG_ABORT_S("can't resolve bridge pile Location# " << location.ToString()); // config is inconsistent
                Error = true;
            } else if (const auto it = pileIndexes.find(*bridgePileId); it != pileIndexes.end()) {
                const auto [jt, inserted] = cellIndexes.try_emplace(std::make_tuple(it->second,
                    location.GetDataCenterId()), Cells.size());
                if (inserted) {
                    Cells.push_back({.PileIndex = it->second});
                }
                ++Cells[jt->second].Drives;
                // the drive listed twice counts once when confirmed
                Nodes.try_emplace(node.GetNodeId(), TNode{TNodeIdentifier(node), jt->second, {}})
                    .first->second.Paths.insert(drive.GetPath());
            }
        });
    }

    TDiskQuorumLayout::TCounts TDiskQuorumLayout::MakeCounts(std::span<const TSuccessfulDisk> successful) const {
        TCounts counts(Cells.size());
        THashSet<std::tuple<ui32, TString>> counted;
        for (const auto& [node, path, guid] : successful) {
            if (const auto it = Nodes.find(node.NodeId()); it != Nodes.end() && node == it->second.Identifier &&
                    it->second.Paths.contains(path) && counted.emplace(node.NodeId(), path).second) {
                ++counts[it->second.CellIndex];
            }
        }
        return counts;
    }

    void TDiskQuorumLayout::AddNode(ui32 nodeId, TCounts& counts) const {
        if (const auto it = Nodes.find(nodeId); it != Nodes.end()) {
            counts[it->second.CellIndex] += it->second.Paths.size();
        }
    }

    bool TDiskQuorumLayout::HasQuorum(const TCounts& counts, std::optional<TBridgePileId> pile, IOutputStream *out,
            const char *name) const {
        if (Error || (pile && std::ranges::find(Piles, *pile) == Piles.end())) {
            return false;
        }
        for (size_t pileIndex = 0; pileIndex < Piles.size(); ++pileIndex) {
            if (pile && Piles[pileIndex] != *pile) {
                continue;
            }
            // strict datacenter majority
            ui32 ok = 0;
            ui32 err = 0;
            for (size_t i = 0; i < Cells.size(); ++i) {
                if (Cells[i].PileIndex == pileIndex) {
                    ++(counts[i] * 2 > Cells[i].Drives ? ok : err);
                }
            }
            if (ok <= err) {
                if (out) {
                    *out << ' ' << name << ":no-quorum:" << Piles[pileIndex];
                    for (size_t i = 0; i < Cells.size(); ++i) {
                        if (Cells[i].PileIndex == pileIndex) {
                            *out << ':' << counts[i] << '/' << Cells[i].Drives;
                        }
                    }
                }
                return false;
            }
        }
        return true;
    }

    bool HasDiskQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, IOutputStream *out, const char *name) {
        const TDiskQuorumLayout layout(config, singleBridgePileId, nwConfig);
        return layout.HasQuorum(layout.MakeCounts(successful), std::nullopt, out, name);
    }

    bool HasDiskQuorumInAnyPile(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
            const TNodeWardenConfig& nwConfig) {
        const TDiskQuorumLayout layout(config, TBridgePileId(), nwConfig);
        const auto counts = layout.MakeCounts(successful);
        return std::ranges::any_of(layout.GetPiles(), [&](TBridgePileId pile) { return layout.HasQuorum(counts, pile); });
    }

    std::optional<bool> HasStorageQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, bool allowUnformatted,
            IOutputStream *out, const char *name) {
        auto makeError = [&](TString error) -> bool {
            YDB_LOG_CRIT("Configuration incorrect",
                {"marker", "NWDC41"},
                {"error", error});
            //Y_DEBUG_ABORT("%s", error.c_str());
            if (out) {
                *out << ' ' << name << ':' << error;
            }
            return false;
        };
        if (!config.HasBlobStorageConfig()) { // no storage config at all -- however, this is quite strange
            return makeError("no BlobStorageConfig section in config");
        }
        const auto& bsConfig = config.GetBlobStorageConfig();
        if (!bsConfig.HasServiceSet()) { // maybe this is initial configuration
            return !config.GetGeneration() || makeError("non-initial configuration with missing ServiceSet");
        }
        const auto& ss = bsConfig.GetServiceSet();

        // build map of group infos
        struct TGroupRecord {
            TIntrusivePtr<TBlobStorageGroupInfo> Info;
            TBlobStorageGroupInfo::TGroupVDisks Confirmed; // a set of confirmed group disks

            TGroupRecord(TIntrusivePtr<TBlobStorageGroupInfo>&& info)
                : Info(std::move(info))
                , Confirmed(&Info->GetTopology())
            {}
        };
        THashMap<TGroupId, TGroupRecord> groups;
        for (const auto& group : ss.GetGroups()) {
            const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
            if (TGroupID(groupId).ConfigurationType() != EGroupConfigurationType::Static) {
                return makeError("nonstatic group id in static configuration section");
            }

            TStringStream err;
            TIntrusivePtr<TBlobStorageGroupInfo> info = TBlobStorageGroupInfo::Parse(group, &nwConfig.StaticKey, &err);
            if (!info) {
                return makeError(TStringBuilder() << "failed to parse static group " << groupId << ": " << err.Str());
            }

            if (const auto [it, inserted] = groups.emplace(groupId, std::move(info)); !inserted) {
                return makeError("duplicate group id in static configuration section");
            }
        }

        // fill in pdisk map
        THashMap<std::tuple<ui32, ui32, ui64>, TString> pdiskIdToPath; // (nodeId, pdiskId, pdiskGuid) -> path
        for (const auto& pdisk : ss.GetPDisks()) {
            const auto [it, inserted] = pdiskIdToPath.emplace(std::make_tuple(pdisk.GetNodeID(), pdisk.GetPDiskID(),
                pdisk.GetPDiskGuid()), pdisk.GetPath());
            if (!inserted) {
                return makeError("duplicate pdisk in static configuration section");
            }
        }

        // create confirmation map
        THashMultiMap<std::tuple<ui32, TString, std::optional<ui64>>, TVDiskID> confirm;
        for (const auto& vdisk : ss.GetVDisks()) {
            if (!vdisk.HasVDiskID() || !vdisk.HasVDiskLocation()) {
                return makeError("incorrect TVDisk record");
            }
            if (vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY) {
                continue;
            }
            if (vdisk.HasDonorMode()) {
                continue;
            }
            const auto vdiskId = VDiskIDFromVDiskID(vdisk.GetVDiskID());
            const auto it = groups.find(vdiskId.GroupID);
            if (it == groups.end()) {
                return makeError(TStringBuilder() << "VDisk " << vdiskId << " does not match any static group");
            }
            const TGroupRecord& group = it->second;
            if (vdiskId.GroupGeneration != group.Info->GroupGeneration) {
                return makeError(TStringBuilder() << "VDisk " << vdiskId << " group generation mismatch");
            }
            const auto& location = vdisk.GetVDiskLocation();
            const auto jt = pdiskIdToPath.find(std::make_tuple(location.GetNodeID(), location.GetPDiskID(),
                location.GetPDiskGuid()));
            if (jt == pdiskIdToPath.end()) {
                return makeError(TStringBuilder() << "VDisk " << vdiskId << " points to incorrect PDisk record");
            }
            confirm.emplace(std::make_tuple(location.GetNodeID(), jt->second, location.GetPDiskGuid()), vdiskId);
            if (allowUnformatted) {
                confirm.emplace(std::make_tuple(location.GetNodeID(), jt->second, std::nullopt), vdiskId);
            }
        }

        // process responded nodes
        for (const auto& [node, path, guid] : successful) {
            const auto key = std::make_tuple(node.NodeId(), path, guid);
            const auto [begin, end] = confirm.equal_range(key);
            for (auto it = begin; it != end; ++it) {
                const TVDiskID& vdiskId = it->second;
                TGroupRecord& group = groups.at(vdiskId.GroupID);
                group.Confirmed |= {&group.Info->GetTopology(), vdiskId};
            }
        }

        // scan all groups and find ones without quorum
        THashMap<TGroupId, bool> bridgedGroups;
        THashSet<TGroupId> badGroups;
        for (const auto& [groupId, group] : groups) {
            const auto& info = group.Info;
            if (info->IsBridged()) {
                if (!config.HasClusterState()) {
                    Y_DEBUG_ABORT();
                    return false;
                }
                const auto& cs = config.GetClusterState();
                Y_ABORT_UNLESS(info->Group);
                const auto& state = info->Group->GetBridgeGroupState();
                if (cs.PerPileStateSize() < state.PileSize()) {
                    Y_DEBUG_ABORT();
                    return false;
                }
                NBridge::ForEachGroupPile(state, [&](TBridgePileId bridgePileId,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    const auto pileState = cs.GetPerPileState(bridgePileId.GetPileIndex());
                    bridgedGroups[TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId)] =
                        singleBridgePileId
                            ? bridgePileId == singleBridgePileId
                            : NBridge::PileStateTraits(pileState).RequiresConfigQuorum;
                });
            }
            const bool hasOwnVDisks = !info->IsBridged() || info->IsInlinePile(); // bridge proxy group doesn't have them
            if (hasOwnVDisks) {
                bool quorum = UsesDataCenterQuorum(config)
                    ? info->CheckQuorumForConfiguredGroup(group.Confirmed)
                    : TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(group.Confirmed);
                if (!quorum) {
                    badGroups.insert(groupId);
                }
            }
        }
        for (TGroupId groupId : badGroups) {
            if (const auto it = bridgedGroups.find(groupId); it == bridgedGroups.end() || it->second) {
                if (out) {
                    *out << ' ' << name << ":group:" << groupId;
                }
                return false; // this isn't a bridged group or it is one, but it is required to be working
            }
        }

        return groups.empty()
            ? std::nullopt // we don't know about quorum -- no static groups defined
            : std::make_optional(true); // all groups meet their quorums
    }

    bool HasConfigQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
            TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, const NKikimrBlobStorage::TStorageConfig *prev,
            TStringStream *out) {
        if (prev && UsesDataCenterQuorum(*prev) && !HasDiskQuorum(*prev, successful, singleBridgePileId, nwConfig, out, "prev")) {
            return false;
        }
        return HasDiskQuorum(config, successful, singleBridgePileId, nwConfig, out, "new") &&
            HasStorageQuorum(config, successful, singleBridgePileId, nwConfig, !UsesDataCenterQuorum(config), out, "new").value_or(true) &&
            (!prev || HasStorageQuorum(*prev, successful, singleBridgePileId, nwConfig, false, out, "prev").value_or(true));
    }

    bool HasSameConfiguredDrives(const NKikimrBlobStorage::TStorageConfig& lhs, const NKikimrBlobStorage::TStorageConfig& rhs) {
        const auto voters = [](const auto& config) {
            std::vector<std::tuple<TNodeIdentifier, TString, TString>> result;
            EnumerateConfigDrives(config, 0, [&](const auto& node, const auto& drive) {
                result.emplace_back(node, drive.GetPath(), TNodeLocation(node.GetLocation()).GetDataCenterId());
            });
            std::ranges::sort(result);
            return result;
        };
        return voters(lhs) == voters(rhs);
    }

    TDistributedConfigKeeper::TPrepareConfigResult TDistributedConfigKeeper::GetPreparedConfig(
            const NKikimrBlobStorage::TStorageConfig& base, const NKikimrBlobStorage::TConfigBallot& ballot,
            const TEvGather::TPrepareStorageConfig& response, const THashSet<TBridgePileId>& excluded) const {
        if (!UsesConfigBallot(base) || !IsValidConfigBallot(ballot) || !IsValidConfigBallot(response.GetBallot())
                || ConfigBallotOrder(response.GetBallot()) != ConfigBallotOrder(ballot)) {
            return {.Error = "Invalid prepare response"};
        }
        const auto initial = GetConfigVoters(base, excluded);
        TConfigVoteDisks counted;
        using TConfig = NKikimrBlobStorage::TStorageConfig;
        const TStorageConfigMeta baseMeta(base);
        std::vector<TSuccessfulDisk> promises;
        std::vector<std::pair<const NKikimrBlobStorage::TPDiskMetadataRecord*, size_t>> records;
        std::map<ui64, const TConfig*> checkpoints;
        const auto addCheckpoint = [&](const TConfig& config) {
            const auto [it, inserted] = checkpoints.emplace(config.GetGeneration(), &config);
            return inserted || it->second->GetFingerprint() == config.GetFingerprint();
        };
        for (const auto& group : response.GetGroups()) {
            const auto& record = group.GetRecord();
            const auto& published = record.GetCommittedStorageConfig();
            const auto& installed = record.GetCommitPendingFingerprint().empty() ? published : record.GetProposedStorageConfig();
            const auto eligible = GetConfigVoters(installed, excluded);
            const size_t before = promises.size();
            for (const auto& disk : group.GetDisks()) {
                const auto matches = [&](const auto& voter) { return SameConfigVoter(disk, voter); };
                if (disk.HasGuid() && std::ranges::any_of(eligible.GetDisks(), matches)
                        && (std::ranges::any_of(initial.GetDisks(), matches)
                        || std::ranges::any_of(VotingLayout.GetDisks(), matches))
                        && counted.Add(disk.GetNodeId().GetNodeId(), disk)) {
                    promises.emplace_back(disk.GetNodeId(), disk.GetPath(), disk.GetGuid());
                }
            }
            if (promises.size() == before) {
                continue;
            }
            if (!IsValidConfigBallotRecord(record) || !IsVotingConfig(published) || published.GetClusterUUID() != base.GetClusterUUID()
                    || published.GetSelfAssemblyUUID() != base.GetSelfAssemblyUUID()
                    || ConfigBallotOrder(record.GetPromisedBallot()) != ConfigBallotOrder(ballot)) {
                return {.Error = "Invalid disk promise"};
            }
            if (!addCheckpoint(installed)) {
                return {.Error = "Conflicting committed configurations"};
            }
            records.emplace_back(&record, promises.size() - before);
        }
        if (promises.empty()) {
            return {.Error = "No quorum for prepare"};
        }
        const ui64 oldestReported = checkpoints.begin()->first;
        const bool basePublishedLocally = LocalCommittedStorageConfig && TStorageConfigMeta(*LocalCommittedStorageConfig) == baseMeta;
        if (basePublishedLocally && !addCheckpoint(*LocalCommittedStorageConfig)) {
            return {.Error = "Conflicting committed configurations"};
        }
        const TConfig& checkpoint = *checkpoints.rbegin()->second;
        const TStorageConfigMeta head(checkpoint);
        const auto voters = GetConfigVoters(checkpoint, excluded);
        const bool replayBase = base.GetGeneration() > head.GetGeneration();
        if (head != baseMeta && (base.GetGeneration() == head.GetGeneration() || !UsesConfigBallot(checkpoint)
                || (replayBase && !SameConfigVoters(initial, voters))
                || checkpoint.GetSelfAssemblyUUID() != base.GetSelfAssemblyUUID() || checkpoint.GetClusterUUID() != base.GetClusterUUID()
                || ValidateConfig(checkpoint))) {
            return {.Error = "Prepared checkpoint conflicts with the active configuration"};
        }
        if (!HasVoterMajority(voters, promises)) {
            if (head.GetGeneration() > base.GetGeneration() && voters.DisksSize()) {
                return {.Checkpoint = std::make_shared<const TConfig>(checkpoint), .RetryPrepare = true};
            }
            return {.Error = "No quorum for prepare"};
        }
        std::map<std::pair<ui64, TActorId>, const TConfig*> accepted;
        const bool publishedLocally = basePublishedLocally && head == baseMeta;
        std::vector<TSuccessfulDisk> publishedPromises;
        std::span remaining(promises);
        for (const auto& [record, count] : records) {
            auto disks = remaining.first(count);
            remaining = remaining.subspan(count);
            if ((!publishedLocally || checkpoint.HasClusterState()) && TStorageConfigMeta(record->GetCommittedStorageConfig()) == head) {
                publishedPromises.insert(publishedPromises.end(), std::make_move_iterator(disks.begin()), std::make_move_iterator(disks.end()));
            }
            if (!record->HasAcceptedBallot() || !record->GetCommitPendingFingerprint().empty()) {
                continue;
            }
            const auto& value = record->GetProposedStorageConfig();
            const TStorageConfigMeta parent(value.GetPrevConfig());
            if (parent.GetGeneration() < head.GetGeneration()) {
                continue;
            }
            if (parent != head) {
                return {.Error = "Accepted configuration has an unknown parent"};
            }
            const auto [it, inserted] = accepted.emplace(ConfigBallotOrder(record->GetAcceptedBallot()), &value);
            if (!inserted && TStorageConfigMeta(*it->second) != TStorageConfigMeta(value)) {
                return {.Error = "Different configurations accepted in the same ballot"};
            }
        }
        const auto* selected = accepted.empty() ? nullptr : accepted.rbegin()->second;
        if (replayBase && (!selected || TStorageConfigMeta(*selected) != baseMeta)) {
            return {.Error = "Prepared votes do not confirm the active configuration"};
        }
        const bool onQuorum = !publishedPromises.empty() && HasVoterMajority(voters, publishedPromises);
        return {.Checkpoint = std::make_shared<const TConfig>(checkpoint),
            .Accepted = selected ? std::make_shared<const TConfig>(*selected) : nullptr,
            .NeedsCheckpointSync = oldestReported < checkpoint.GetGeneration(),
            .CheckpointPublished = publishedLocally || onQuorum,
            .DurableClusterState = onQuorum ? checkpoint.GetClusterState().GetGeneration() : 0};
    }

} // NKikimr::NStorage
