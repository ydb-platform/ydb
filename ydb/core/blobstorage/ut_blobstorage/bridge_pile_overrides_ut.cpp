#include "bridge_pile_ops.h"

#include <ydb/core/protos/blobstorage_pdisk_kind.pb.h>

using namespace NBridgeTest;

namespace {

    void AddOverride(YAML::Node& config, std::initializer_list<TString> pileNames, bool staticGroup = true) {
        YAML::Node rule;
        for (const auto& pileName : pileNames) {
            rule["pile_name"].push_back(pileName);
        }
        rule["kind"].push_back("test");
        rule["static_group_override"] = staticGroup;
        rule["erasure_species"] = "block-4-2";
        rule["geometry"] = YAML::Node(YAML::NodeType::Map);
        config["blob_storage_config"]["storage_pool_pile_overrides"].push_back(rule);
    }

    void CheckErasure(TEnvironmentSetup& env, ui32 groupId, ui32 pileIndex,
            TBlobStorageGroupType::EErasureSpecies erasure) {
        const auto info = GetGroupInfo(env, groupId);
        const auto *part = NBridge::GetGroupPile(info.GetBridgeGroupState(), TBridgePileId::FromPileIndex(pileIndex));
        UNIT_ASSERT_C(part, info.DebugString());
        const auto physical = GetGroupInfo(env, part->GetGroupId());
        UNIT_ASSERT_VALUES_EQUAL_C(physical.GetErasureSpecies(), erasure, physical.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(physical.RingsSize(), erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 1);
    }

    TEnvironmentSetup::TSettings NamedKindSettings() {
        return {
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        };
    }

    void AddNamedKindOverride(TEnvironmentSetup& env, bool defineTogether = false) {
        env.CreatePool(1);
        UNIT_ASSERT(ReadStoragePool(env, 1).GetBridgeMode());
        if (!defineTogether) {
            const auto result = ReplaceMainConfig(env, [](YAML::Node& config) {
                config["blob_storage_config"]["pdisk_kinds"] = YAML::Load("[{name: qlc}]");
            });
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result.GetErrorReason());
            env.Sim(TDuration::Seconds(10));
        }
        const auto result = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"]["pdisk_kinds"] = YAML::Load("[{name: qlc}]");
            auto rules = config["blob_storage_config"]["storage_pool_pile_overrides"];
            rules.push_back(YAML::Load(R"(
pile_name: [pile_2]
all_kinds: true
pdisk_filters:
  pdisk_filter:
    - property: [{type: NVME}, {kind: 0}]
    - property: [{type: NVME}, {kind_name: qlc}]
)"));
        });
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            result.GetErrorReason());
        env.Sim(TDuration::Seconds(10));
        const auto base = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(base.PDiskKindSize(), 1);
        UNIT_ASSERT(base.VSlotSize());
        for (const auto& disk : base.GetPDisk()) {
            UNIT_ASSERT_VALUES_EQUAL(disk.GetKind(), 0);
        }
    }

} // namespace

Y_UNIT_TEST_SUITE(BridgePileOverrides) {
    Y_UNIT_TEST(NamedStaticOverrideIsRejectedBeforeAdoption) {
        TEnvironmentSetup env(NamedKindSettings());
        AddNamedKindOverride(env, true);
        for (bool keepDynamicTarget : {false, true}) {
            const auto result = ReplaceMainConfig(env, [&](YAML::Node& config) {
                auto rule = config["blob_storage_config"]["storage_pool_pile_overrides"][0];
                rule["static_group_override"] = true;
                rule["all_kinds"] = keepDynamicTarget;
            });
            UNIT_ASSERT_EQUAL(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result.GetErrorReason(), "named PDisk kinds are not supported for static");
        }
    }

    Y_UNIT_TEST(ExportedSourceCatalogCanBeCleared) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = [](ui32 nodeId) {
                NActorsInterconnect::TNodeLocation location;
                location.SetDataCenter("dc");
                location.SetRack(ToString(nodeId));
                location.SetUnit(ToString(nodeId));
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .AutomaticBootstrap = true,
        });
        for (bool explicitSections : {false, true}) {
            auto result = ReplaceMainConfig(env, [](YAML::Node& config) {
                config["pdisk_kinds"] = YAML::Load("[{name: qlc}]");
            });
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result.GetErrorReason());
            env.Sim(TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(env.FetchBaseConfig().PDiskKindSize(), 1);
            result = InvokeDistconf(env, [&](auto& record) {
                auto* cmd = record.MutableFetchStorageConfig();
                cmd->SetMainConfig(true);
                cmd->SetAddExplicitConfigs(explicitSections);
                cmd->SetAddSectionsForMigrationToV1(!explicitSections);
            });
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result.GetErrorReason());
            auto yaml = YAML::Load(result.GetFetchStorageConfig().GetYAML());
            UNIT_ASSERT_VALUES_EQUAL(yaml["config"]["pdisk_kinds"].size(), 1);
            UNIT_ASSERT(!yaml["config"]["blob_storage_config"]["pdisk_kinds"]);
            yaml["config"]["pdisk_kinds"] = YAML::Load("[]");
            yaml["metadata"]["version"] = yaml["metadata"]["version"].as<ui64>() + 1;
            yaml["metadata"]["cluster"] = "";
            result = InvokeDistconf(env, [&](auto& record) {
                auto* cmd = record.MutableReplaceStorageConfig();
                cmd->SetYAML(YAML::Dump(yaml));
                cmd->SetSkipConsoleValidation(true);
            });
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result.GetErrorReason());
            env.Sim(TDuration::Seconds(10));
            env.RebootTablet(env.TabletId);
            UNIT_ASSERT_VALUES_EQUAL(env.FetchBaseConfig().PDiskKindSize(), 0);
        }
    }

    Y_UNIT_TEST(DeleteKindReferencedOnlyByAdoptedOverrideIsRejected) {
        TEnvironmentSetup env(NamedKindSettings());
        AddNamedKindOverride(env);
        const auto before = env.FetchBaseConfig();
        for (bool incompatibleReplacement : {false, true}) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* cmd = request.AddCommand()->MutableDeletePDiskKind();
            cmd->SetName("qlc");
            cmd->SetItemConfigGeneration(before.GetPDiskKind(0).GetConfig().GetItemConfigGeneration());
            if (incompatibleReplacement) {
                // Model an already committed StorageConfig whose rules no longer fit the controller's groups.
                // BSC must keep the adopted rule, and hence its reference to qlc.
                auto config = QueryStorageConfig(env);
                config.MutableBlobStorageConfig()->ClearPDiskKinds();
                auto* rule = config.MutableBlobStorageConfig()->MutableStoragePoolPileOverrides(0);
                rule->ClearPDiskFilters();
                rule->SetErasureSpecies("none");
                rule->MutableGeometry();
                request.MutableStorageConfig()->PackFrom(config);
            }
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "is used by storage pool pile override");
            env.RebootTablet(env.TabletId);
            const auto after = env.FetchBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(after.PDiskKindSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(after.GetPDiskKind(0).SerializeAsString(), before.GetPDiskKind(0).SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(after.GroupSize(), before.GroupSize());
        }
    }

    Y_UNIT_TEST(KindAndPileOverrideCanBeRemovedTogether) {
        TEnvironmentSetup env(NamedKindSettings());
        AddNamedKindOverride(env, true);
        env.RebootTablet(env.TabletId);
        const auto before = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(before.PDiskKindSize(), 1);
        const auto result = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"].remove("storage_pool_pile_overrides");
            config["blob_storage_config"].remove("pdisk_kinds");
        });
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            result.GetErrorReason());
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(env.FetchBaseConfig().PDiskKindSize(), 0);
        env.RebootTablet(env.TabletId);
        const auto after = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(after.PDiskKindSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(after.GroupSize(), before.GroupSize());
    }

    Y_UNIT_TEST(ConvertAddGrowAndRepair) {
        const auto named = std::make_shared<bool>(false);
        TEnvironmentSetup env({
            .NodeCount = 27,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
            .LocationGenerator = [named](ui32 nodeId) {
                if (nodeId > 9) {
                    NActorsInterconnect::TNodeLocation location;
                    GetConvertedClusterLocation(nodeId, true).Serialize(&location, false);
                    location.SetBridgePileName(nodeId <= 18 ? "pile_2" : "pile_3");
                    return TNodeLocation(location);
                }
                NActorsInterconnect::TNodeLocation location;
                GetUnbridgedLocation(nodeId).Serialize(&location, false);
                location.SetDataCenter(TStringBuilder() << "dc_" << (nodeId - 1) / 3);
                if (*named) {
                    location.SetBridgePileName("pile_1");
                }
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .AutomaticBootstrap = true,
            .InitialConfiguredNodeCount = 9,
        });
        TDataChecker checker(env);
        const ui32 groupId = ConvertCluster(env, checker);
        checker.Write(0); // static data must also cross the erasure boundary
        NameConvertedClusterNodes(env, *named);
        auto result = ReplaceMainConfig(env, [&](YAML::Node& config) {
            for (const auto *name : {"pile_2", "pile_3"}) {
                YAML::Node pile;
                pile["name"] = name;
                config["bridge_config"]["piles"].push_back(pile);
            }
            AddPileHosts(config, "pile_2", 10, 18);
            AddPileHosts(config, "pile_3", 19, 27);
            AddOverride(config, {"pile_2", "pile_3"});
        });
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            result.GetErrorReason());
        ExpectError(ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"]["storage_pool_pile_overrides"][0]["pile_name"].push_back("unknown_pile");
        }), "unknown pile in storage pool pile override: unknown_pile");
        env.Sim(TDuration::Seconds(10));
        StartPileNodes(env, "pile_2", 10, 18);
        AddPileAndWait(env, "pile_2");
        RejoinPile(env, 1);
        StartPileNodes(env, "pile_3", 19, 27);
        AddPileAndWait(env, "pile_3");
        RejoinPile(env, 2);
        for (ui32 logical : {0u, groupId}) {
            CheckErasure(env, logical, 0, TBlobStorageGroupType::ErasureMirror3dc);
            CheckErasure(env, logical, 1, TBlobStorageGroupType::Erasure4Plus2Block);
            CheckErasure(env, logical, 2, TBlobStorageGroupType::Erasure4Plus2Block);
        }
        checker.CheckAll();
        CheckPileData(env, checker, 1, 10);
        CheckPileData(env, checker, 2, 19);

        // Resend the original base definition, as Console does when growing a pool.
        auto pool = ReadStoragePool(env, 1);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetErasureSpecies(), "mirror-3-dc");
        pool.SetNumGroups(pool.GetNumGroups() + 1);
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableDefineStoragePool()->CopyFrom(pool);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Seconds(30));
        const auto baseConfig = env.FetchBaseConfig();
        for (const auto& group : baseConfig.GetGroup()) {
            if (group.GetStoragePoolId() == 1 && GetGroupInfo(env, group.GetGroupId()).HasBridgeGroupState()) {
                CheckErasure(env, group.GetGroupId(), 0, TBlobStorageGroupType::ErasureMirror3dc);
                CheckErasure(env, group.GetGroupId(), 1, TBlobStorageGroupType::Erasure4Plus2Block);
                CheckErasure(env, group.GetGroupId(), 2, TBlobStorageGroupType::Erasure4Plus2Block);
                checker.Write(group.GetGroupId());
            }
        }
        const auto info = GetGroupInfo(env, groupId);
        ReassignOneDisk(env, info.GetBridgeGroupState().GetPile(1).GetGroupId());
        const auto staticConfig = QueryStorageConfig(env);
        const auto staticInfo = GetGroupInfo(env, 0);
        const ui32 staticPartId = staticInfo.GetBridgeGroupState().GetPile(1).GetGroupId();
        bool reassigned = false;
        for (const auto& vdisk : staticConfig.GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
            if (vdisk.GetVDiskID().GetGroupID() == staticPartId) {
                // A cleanup report can reach a root whose config still lists this generation as live.
                // It must be retried without changing the configuration or crashing the root.
                const auto report = InvokeDistconf(env, [&](auto& record) {
                    auto *cmd = record.MutableStaticVDiskSlain();
                    cmd->MutableVDiskId()->CopyFrom(vdisk.GetVDiskID());
                    const auto& location = vdisk.GetVDiskLocation();
                    auto *slot = cmd->MutableVSlotId();
                    slot->SetNodeId(location.GetNodeID());
                    slot->SetPDiskId(location.GetPDiskID());
                    slot->SetVSlotId(location.GetVDiskSlotID());
                });
                UNIT_ASSERT_EQUAL_C(report.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE,
                    report.GetErrorReason());
                UNIT_ASSERT_VALUES_EQUAL(QueryStorageConfig(env).GetGeneration(), staticConfig.GetGeneration());
                const auto result = InvokeDistconf(env, [&](auto& record) {
                    record.MutableReassignGroupDisk()->MutableVDiskId()->CopyFrom(vdisk.GetVDiskID());
                });
                UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                    result.GetErrorReason());
                reassigned = true;
                break;
            }
        }
        UNIT_ASSERT(reassigned);
        env.RestartNode(1);
        env.Sim(TDuration::Seconds(60));
        checker.CheckAll();
        CheckPileData(env, checker, 1, 10);
        CheckPileData(env, checker, 2, 19);

        // Removing the rules must not silently reinterpret live block-4-2 groups as mirror-3-dc.
        ExpectError(ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"].remove("storage_pool_pile_overrides");
        }), "existing GroupId");
        ExpectError(ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"]["storage_pool_pile_overrides"][0]["static_group_override"] = false;
        }), "existing static group");
        ExpectError(ReplaceMainConfig(env, [](YAML::Node& config) {
            config["blob_storage_config"]["storage_pool_pile_overrides"][0]["kind"] = YAML::Node(YAML::NodeType::Sequence);
        }), "existing GroupId");

        // Replace the original inline mirror-3-dc parts, retaining the logical group ids and data.
        auto state = QueryStorageConfig(env).GetClusterState();
        state.SetGeneration(state.GetGeneration() + 1);
        TBridgePileId::FromPileIndex(1).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPromotedPile);
        state.SetPerPileState(0, NKikimrBridge::TClusterState::DISCONNECTED);
        auto invoke = [&](const auto& fill) {
            const auto result = InvokeDistconf(env, fill, 10);
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result.GetErrorReason());
        };
        invoke([&](auto& record) { record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(state); });
        invoke([](auto& record) { record.MutableRemoveBridgePile()->SetPileName("pile_1"); });
        WaitPileOperationFinished(env, 10);
        checker.CheckAll(10);
        result = ReplaceMainConfig(env, [](YAML::Node& config) {
            AddOverride(config, {"pile_1"});
            // The original pile still spans three DCs, with only three nodes in each. For its replacement,
            // use racks as fail domains without constraining the single fail realm to one datacenter.
            auto geometry = config["blob_storage_config"]["storage_pool_pile_overrides"][1]["geometry"];
            geometry["domain_level_begin"] = 10;
            geometry["domain_level_end"] = 40;
        }, 10);
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            result.GetErrorReason());
        invoke([](auto& record) { record.MutableAddBridgePile()->SetPileName("pile_1"); });
        WaitPileOperationFinished(env, 10);
        state = QueryStorageConfig(env, 10).GetClusterState();
        state.SetGeneration(state.GetGeneration() + 1);
        state.SetPerPileState(0, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        invoke([&](auto& record) { record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(state); });
        WaitUntil(env, [&] {
            return QueryStorageConfig(env, 10).GetClusterState().GetPerPileState(0) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        }, "recreated original pile synchronized");
        for (ui32 logical : {0u, groupId}) {
            CheckErasure(env, logical, 0, TBlobStorageGroupType::Erasure4Plus2Block);
            CheckErasure(env, logical, 1, TBlobStorageGroupType::Erasure4Plus2Block);
            CheckErasure(env, logical, 2, TBlobStorageGroupType::Erasure4Plus2Block);
        }
        checker.CheckAll();
        CheckPileData(env, checker, 0, 1);
    }
}
