#include "distconf.h"
#include "distconf_statestorage_config_generator.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/nodestate.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/core/mind/bscontroller/group_geometry_info.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>
#include <ydb/library/yaml_json/yaml_to_json.h>
#include <library/cpp/streams/zstd/zstd.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {
    namespace {
        std::optional<TString> ApplyDataCenterRingGroup(TStateStorageInfo::TRingGroup& group, const THashMap<ui32, TString>& dcByNode,
                const THashSet<TString>& activeDataCenters) {
            struct TRingCounts {
                ui32 Total = 0;
                ui32 Enabled = 0;
            };
            THashMap<TString, TRingCounts> ringsPerDc;
            TVector<TString> ringDcs;
            ui32 enabled = 0;
            for (const auto& ring : group.Rings) {
                TString dc;
                for (const auto& replica : ring.Replicas) {
                    const TString *location = dcByNode.FindPtr(replica.NodeId());
                    if (!location || location->empty()) {
                        return TStringBuilder() << "Missing data center for State Storage node " << replica.NodeId();
                    }
                    if (dc && dc != *location) {
                        return "State Storage rings spanning multiple data centers cannot be used with DC failover";
                    }
                    dc = *location;
                }
                TRingCounts& counts = ringsPerDc[dc];
                ringDcs.emplace_back(std::move(dc));
                ++counts.Total;
                if (!ring.IsDisabled) {
                    ++counts.Enabled;
                    ++enabled;
                }
            }

            if (ringsPerDc.size() != 3 || group.NToSelect != group.Rings.size() ||
                    !std::ranges::all_of(ringsPerDc, [&](const auto& item) { return item.second.Total * 3 == group.Rings.size(); })) {
                return "DC failover requires State Storage to select all rings, distributed equally among three data centers";
            }

            // Rings are frozen during failover. Either DC may return first, and a quorum in every
            // pair also guarantees a local majority in each equally sized DC.
            ui32 quorum = group.Quorum();
            for (const auto& [dc, counts] : ringsPerDc) {
                ui32 votes = enabled - counts.Enabled;
                if (votes < quorum) {
                    return TStringBuilder() << "Only " << votes << " enabled ring" << (votes == 1 ? "" : "s")
                        << " outside " << dc << ", need " << quorum << " for quorum";
                }
            }

            TVector<TStateStorageInfo::TRing> retained;
            for (size_t idx : xrange(group.Rings.size())) {
                if (activeDataCenters.contains(ringDcs[idx])) {
                    TStateStorageInfo::TRing& ring = group.Rings[idx];
                    if (group.UseRingIndexForNodeSelection && ring.Replicas.size() > 1) {
                        ring.SelectionIndex = idx;
                    }
                    retained.emplace_back(std::move(ring));
                }
            }
            group.Rings = std::move(retained);
            group.NToSelect = group.Rings.size();
            group.MinQuorum = activeDataCenters.size() == 2 ? quorum : group.NToSelect / 2 + 1;
            return {};
        }

        struct TDataCenterLayout {
            THashMap<ui32, TString> DcByNode;
            THashSet<TString> Active;

            std::optional<TString> Init(const NKikimrBlobStorage::TStorageConfig& config) {
                for (const auto& node : config.GetAllNodes()) {
                    const TString& dc = node.GetLocation().GetDataCenter();
                    DcByNode.emplace(node.GetNodeId(), dc);
                    Active.insert(dc);
                }
                if (Active.size() != 3 || Active.contains(TString())) {
                    return "DC failover requires exactly three named data centers for static nodes";
                }
                for (const auto& dc : config.GetDataCenterStates().GetDataCenter()) {
                    if (dc.GetState() == NKikimrBlobStorage::TDataCenterState::EXCLUDED && !Active.erase(dc.GetName())) {
                        return TStringBuilder() << "Unknown excluded data center: " << dc.GetName();
                    }
                }
                if (Active.empty()) {
                    return "DC failover requires one or two active data centers";
                }
                return {};
            }

            std::optional<TString> Apply(TStateStorageInfo& info) const {
                for (auto& group : info.RingGroups) {
                    if (std::optional<TString> error = ApplyDataCenterRingGroup(group, DcByNode, Active)) {
                        return error;
                    }
                }
                return {};
            }
        };
    }

    std::optional<TString> ApplyDataCenterStateStorage(const NKikimrBlobStorage::TStorageConfig& config,
            std::initializer_list<TIntrusivePtr<TStateStorageInfo>> infos) {
        if (!HasExcludedDataCenters(config)) {
            return {};
        }
        TDataCenterLayout layout;
        if (std::optional<TString> error = layout.Init(config)) {
            return error;
        }
        for (const auto& info : infos) {
            if (std::optional<TString> error = layout.Apply(*info)) {
                return error;
            }
        }
        return {};
    }

    std::optional<TString> ValidateDataCenterStateStorage(const NKikimrBlobStorage::TStorageConfig& config) {
        if (!HasExcludedDataCenters(config)) {
            return {};
        }
        TDataCenterLayout layout;
        if (std::optional<TString> error = layout.Init(config)) {
            return error;
        }
        for (const auto& [name, ss] : {std::pair{"StateStorage", &config.GetStateStorageConfig()},
                                      std::pair{"StateStorageBoard", &config.GetStateStorageBoardConfig()},
                                      std::pair{"SchemeBoard", &config.GetSchemeBoardConfig()}}) {
            if (TString error = NConfig::ValidateStateStorageConfigLayout(name, *ss)) {
                return error;
            }
            if (std::optional<TString> error = layout.Apply(*BuildStateStorageInfo(*ss))) {
                return TStringBuilder() << name << ": " << *error;
            }
        }
        return {};
    }

    constexpr ui32 defaultReplicasSpecificVolume = 200;

    TStateStoragePerPileGenerator::TStateStoragePerPileGenerator(THashMap<TString, std::vector<std::tuple<ui32, TNodeLocation>>>& nodes
        , const std::unordered_map<ui32, ui32>& selfHealNodesState
        , TBridgePileId pileId
        , std::unordered_set<ui32>& usedNodes
        , const NKikimrConfig::TStateStorageConfig& oldConfig
        , ui32 overrideReplicasInRingCount
        , ui32 overrideRingsCount
        , ui32 replicasSpecificVolume
    )
        : PileId(pileId)
        , SelfHealNodesState(selfHealNodesState)
        , UsedNodes(usedNodes)
        , OldConfig(oldConfig)
        , OverrideReplicasInRingCount(overrideReplicasInRingCount)
        , OverrideRingsCount(overrideRingsCount)
        , ReplicasSpecificVolume(replicasSpecificVolume == 0 ? defaultReplicasSpecificVolume : replicasSpecificVolume)
    {
        FillNodeGroups(nodes);
        CalculateRingsParameters();
        for (auto& group : NodeGroups) {
            PickNodes(group);
        }
    }

    void TStateStoragePerPileGenerator::FillNodeGroups(THashMap<TString, std::vector<std::tuple<ui32, TNodeLocation>>>& nodes) {
        NodeGroups.resize(nodes.size() < 3 ? 1 : 3);
        for (auto& [_, dc] : nodes) {
            for (auto& n : dc) {
                NodeGroups[0].Nodes.emplace_back(n);
                ui32 nodeId = std::get<0>(n);
                ui32 state = CalcNodeState(nodeId, false);
                NodeGroups[0].State[state]++;
            }

            std::ranges::sort(NodeGroups, [&](const auto& x, const auto& y) {
                for (ui32 idx : xrange(NodeStatesSize)) {
                    if (x.State[idx] != y.State[idx]) {
                        return x.State[idx] < y.State[idx];
                    }
                }
                return x.Nodes.size() < y.Nodes.size() || (x.Nodes.size() > 0 && x.Nodes.size() == y.Nodes.size() && std::get<0>(x.Nodes[0]) < std::get<0>(y.Nodes[0]));
            });
        }
        Y_ABORT_UNLESS(NodeGroups.size() > 0 && NodeGroups[0].Nodes.size() > 0);
        for (auto& ng : NodeGroups) {
            ng.Disconnected = ng.State[0] + ng.State[1] <= ng.Nodes.size() / 2;
        }
    }

    void TStateStoragePerPileGenerator::CalculateRingsParameters() {
        const ui32 minNodesInGroup = std::ranges::min_element(NodeGroups, {}, [](const TNodeGroup& group) {
            return group.Nodes.size();
        })->Nodes.size();

        if (NodeGroups.size() == 1) {
            RingsInGroupCount = OverrideRingsCount;
            if (RingsInGroupCount == 0)
                RingsInGroupCount = minNodesInGroup < 8 ? minNodesInGroup : 8;
            if (RingsInGroupCount > minNodesInGroup) {
                RingsInGroupCount = minNodesInGroup;
                if (OverrideRingsCount > 0) {
                    EnoughNodesForOverride = false;
                }
            }
            NToSelect = RingsInGroupCount < 3 ? 1 : (RingsInGroupCount < 5 ? 3 : 5);
            ReplicasInRingCount = OverrideReplicasInRingCount > 0 ? OverrideReplicasInRingCount : (1 + minNodesInGroup / ReplicasSpecificVolume);
        } else {
            if (OverrideRingsCount == 3 || OverrideRingsCount == 9) {
                RingsInGroupCount = OverrideRingsCount / 3;
                if (RingsInGroupCount > minNodesInGroup) {
                    RingsInGroupCount = minNodesInGroup < 3 ? 1 : 3;
                    EnoughNodesForOverride = false;
                }
            } else {
                // any other value (including 0, meaning "no override") is not applicable to the
                // multi-group (3-DC) topology and is silently ignored - this is not an insufficient
                // nodes condition, just a non-applicable override
                RingsInGroupCount = minNodesInGroup < 3 ? 1 : 3;
            }
            NToSelect = RingsInGroupCount < 3 ? 3 : 9;
            ui32 nodesCnt = 0;
            for (auto& n : NodeGroups) {
                nodesCnt += n.Nodes.size();
            }
            ReplicasInRingCount = OverrideReplicasInRingCount > 0 ? OverrideReplicasInRingCount : (1 + nodesCnt / ReplicasSpecificVolume);
        }
        if (ReplicasInRingCount * RingsInGroupCount > minNodesInGroup) {
            if (OverrideReplicasInRingCount > 1) {
                EnoughNodesForOverride = false;
            }
            ReplicasInRingCount = 1;
        }
    }

    bool TStateStoragePerPileGenerator::IsGoodConfig() const {
         if (!EnoughNodesForOverride) {
             return false;
         }
         for (auto &nodes : Rings) {
            for (auto nodeId : nodes) {
                if (CalcNodeState(nodeId, false) > 1) {
                    return false;
                }
            }
         }
         return true;
    }

    bool TStateStoragePerPileGenerator::IsEnoughNodesForOverride() const {
        return EnoughNodesForOverride;
    }

    void TStateStoragePerPileGenerator::AddRingGroup(NKikimrConfig::TStateStorageConfig *ss) {
        auto *rg = ss->AddRingGroups();
        PileId.CopyToProto(rg, &NKikimrConfig::TStateStorageConfig::TRing::SetBridgePileId);
        rg->SetNToSelect(NToSelect);
        for (auto &nodes : Rings) {
            std::ranges::sort(nodes, [&](const auto& x, const auto& y) {
                return x < y;
            });
        }
        std::ranges::sort(Rings, [&](const auto& x, const auto& y) {
            return x[0] < y[0];
        });
        for (auto &nodes : Rings) {
            auto *ring = rg->AddRing();
            for (auto nodeId : nodes) {
                ring->AddNode(nodeId);
                UsedNodes.insert(nodeId);
            }
        }
    }

    ui32 TStateStoragePerPileGenerator::CalcNodeState(ui32 nodeId, bool disconnected) const {
        ui32 state = disconnected ? 0 : (SelfHealNodesState.contains(nodeId) ? SelfHealNodesState.at(nodeId) : (NodeStatesSize - 1));
        Y_ABORT_UNLESS(state < NodeStatesSize);
        Y_ABORT_UNLESS(state != ENodeState::PRETTY_GOOD);
        if (state == 0 && UsedNodes.contains(nodeId)) {
            state++;
        }
        return state;
    }

    bool TStateStoragePerPileGenerator::PickNodesSimpleStrategy(TNodeGroup& group, ui32 stateLimit, bool ignoreRacks) {
        auto iter = group.Nodes.begin();
        TNodeLocation location;

        std::vector<std::vector<ui32>> result;
        result.resize(RingsInGroupCount);
        for (ui32 i : xrange(RingsInGroupCount)) {
            if (iter == group.Nodes.end()) {
                return false;
            }
            std::vector<ui32> &ring = result[i];
            while (ring.size() < ReplicasInRingCount) {
                if (iter == group.Nodes.end()) {
                    return false;
                }
                ui32 nodeId = std::get<0>(*iter);
                location = std::get<1>(*iter);
                if (CalcNodeState(nodeId, group.Disconnected) <= stateLimit) {
                    ring.push_back(nodeId);
                }
                iter++;
            }
            if (!ignoreRacks) {
                while (iter != group.Nodes.end() && std::get<1>(*iter).GetRackId() == location.GetRackId()) {
                    ++iter;
                }
            }
        }
        for (auto& r : result) {
            Rings.emplace_back(r);
        }
        return true;
    }

    bool TStateStoragePerPileGenerator::PickOldNodesStrategy(TNodeGroup& group) {
        if (!group.Disconnected || (OldConfig.RingGroupsSize() == 0 && !OldConfig.HasRing())) {
            return false;
        }
        std::unordered_set<ui32> nodesInGroup;
        for (auto& n : group.Nodes) {
            nodesInGroup.insert(std::get<0>(n));
        }
        ui32 ringGroupIdx = 0;
        for (ui32 i : xrange(OldConfig.RingGroupsSize())) {
            if (PileId == TBridgePileId::FromProto(&OldConfig.GetRingGroups(i), &NKikimrConfig::TStateStorageConfig::TRing::GetBridgePileId)) {
                ringGroupIdx = i;
                break;
            }
        }
        std::vector<std::vector<ui32>> result;
        TIntrusivePtr<TStateStorageInfo> info = BuildStateStorageInfo(OldConfig);
        if (info->RingGroups.size() <= ringGroupIdx) {
            return false;
        }
        if (info->RingGroups[ringGroupIdx].NToSelect != NToSelect) {
            return false;
        }
        ui32 ringsSize = info->RingGroups[ringGroupIdx].Rings.size();
        for (ui32 ringIdx : xrange(ringsSize)) {
            if (nodesInGroup.contains(info->RingGroups[ringGroupIdx].Rings[ringIdx].Replicas.front().NodeId())) {
                result.push_back({});
                for (auto& r : info->RingGroups[ringGroupIdx].Rings[ringIdx].Replicas) {
                    if (!nodesInGroup.contains(r.NodeId())) {
                        return false;
                    }
                    result.back().emplace_back(r.NodeId());
                }
                if (result.back().size() != ReplicasInRingCount) {
                    return false;
                }
            }
        }
        if (result.size() != RingsInGroupCount) {
            return false;
        }
        for (auto& ring : result) {
            Rings.emplace_back(ring);
        }
        return true;
    }

    void TStateStoragePerPileGenerator::PickNodes(TNodeGroup& group) {
        if (PickOldNodesStrategy(group)) {
            return;
        }
        std::unordered_map<TString, std::array<ui32, NodeStatesSize>> rackStates;
        for (auto& n : group.Nodes) {
            auto rack = std::get<1>(n).GetRackId();
            auto nodeId = std::get<0>(n);
            auto& rackState = rackStates[rack];
            rackState[CalcNodeState(nodeId, group.Disconnected)]++;
        }

        auto compByState = [&](const auto& x, const auto& y) {
            auto rackX = std::get<1>(x).GetRackId();
            auto rackY = std::get<1>(y).GetRackId();
            if (rackX == rackY) {
                auto nodeX = std::get<0>(x);
                auto nodeY = std::get<0>(y);
                ui32 state1 = CalcNodeState(nodeX, group.Disconnected);
                ui32 state2 = CalcNodeState(nodeY, group.Disconnected);
                return state1 < state2 || (state1 == state2 && nodeX < nodeY);
            }
            auto& rackStateX = rackStates[rackX];
            auto& rackStateY = rackStates[rackY];
            for (ui32 idx : xrange(NodeStatesSize)) {
                if (rackStateX[idx] != rackStateY[idx]) {
                    return rackStateX[idx] > rackStateY[idx];
                }
            }
            return rackX < rackY;
        };

        std::ranges::sort(group.Nodes, compByState);
        for (ui32 stateLimit : xrange(NodeStatesSize)) {
            if (PickNodesSimpleStrategy(group, stateLimit, rackStates.size() < RingsInGroupCount)) {
                return;
            }
        }
        YDB_LOG_DEBUG("TStateStoragePerPileGenerator::PickNodesByState without limits",
            {"marker", "NW103"});
        Y_ABORT_UNLESS(PickNodesSimpleStrategy(group, NodeStatesSize, true));
    }
}
