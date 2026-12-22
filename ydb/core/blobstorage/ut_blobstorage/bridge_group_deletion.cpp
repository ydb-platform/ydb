#include "bridge_common.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/protos/tx_proxy.pb.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

using namespace NBridgeTest;

namespace {

    TEnvironmentSetup::TSettings MakeSettings(ui32 nodesPerPile = 8) {
        return {
            .NodeCount = 2 * nodesPerPile,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = [nodesPerPile](ui32 nodeId) {
                NActorsInterconnect::TNodeLocation location;
                GetBridgedLocation(nodeId).Serialize(&location, false);
                location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / nodesPerPile + 1);
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        };
    }

    bool HasGroup(const NKikimrBlobStorage::TBaseConfig& baseConfig, ui32 groupId) {
        const auto& groups = baseConfig.GetGroup();
        return std::any_of(groups.begin(), groups.end(), [&](const auto& group) { return group.GetGroupId() == groupId; });
    }

    // bridge proxy groups of the pool; the base config lists their parts under the pool too
    std::vector<ui32> GetProxyGroups(TEnvironmentSetup& env, ui64 storagePoolId) {
        std::vector<ui32> res;
        const auto baseConfig = env.FetchBaseConfig(); // groups are referenced by pointers
        for (const auto *group : GetPoolGroups(baseConfig, storagePoolId)) {
            if (group->GetIsProxyGroup()) {
                res.push_back(group->GetGroupId());
            }
        }
        return res;
    }

    NKikimrBlobStorage::TConfigResponse DeleteGroups(TEnvironmentSetup& env, const std::vector<ui32>& groupIds) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDeleteSpecificGroups();
        for (const ui32 groupId : groupIds) {
            cmd->AddGroupIds(groupId);
        }
        return env.Invoke(request);
    }

    NKikimrBlobStorage::TConfigResponse DeletePool(TEnvironmentSetup& env, ui64 storagePoolId) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDeleteStoragePool();
        cmd->SetBoxId(1);
        cmd->SetStoragePoolId(storagePoolId);
        cmd->SetItemConfigGeneration(ReadStoragePool(env, storagePoolId).GetItemConfigGeneration());
        return env.Invoke(request);
    }

    NKikimrBlobStorage::TConfigResponse MoveGroups(TEnvironmentSetup& env, ui64 origin, ui64 target,
            const std::vector<ui32>& groupIds) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *move = request.AddCommand()->MutableMoveGroups();
        move->SetBoxId(1);
        move->SetOriginStoragePoolId(origin);
        move->SetOriginStoragePoolGeneration(ReadStoragePool(env, origin).GetItemConfigGeneration());
        move->SetTargetStoragePoolId(target);
        move->SetTargetStoragePoolGeneration(ReadStoragePool(env, target).GetItemConfigGeneration());
        for (const ui32 groupId : groupIds) {
            move->AddExplicitGroupId(groupId);
        }
        return env.Invoke(request);
    }

    NKikimrBlobStorage::TConfigResponse ResizeGroups(TEnvironmentSetup& env, std::initializer_list<ui32> groupIds,
            ui32 size) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *resize = request.AddCommand()->MutableChangeGroupSizeInUnits();
        resize->SetBoxId(1);
        resize->SetStoragePoolId(1);
        resize->SetItemConfigGeneration(ReadStoragePool(env, 1).GetItemConfigGeneration());
        resize->SetSizeInUnits(size);
        for (const ui32 groupId : groupIds) {
            resize->AddGroupId(groupId);
        }
        return env.Invoke(request);
    }

    // restart the node running BS_CONTROLLER, so that it loads its state again, and check the data written before
    void RestartControllerAndCheck(TEnvironmentSetup& env, TDataChecker& checker) {
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(30));
        env.FetchBaseConfig(); // BS_CONTROLLER answers again
        checker.CheckAll();
    }

} // namespace

Y_UNIT_TEST_SUITE(BridgeGroupDeletion) {

    // Console deletes the groups Hive gives up when a pool shrinks, and Hive knows bridge proxy groups only
    Y_UNIT_TEST(DeletingProxyDeletesItsParts) {
        TEnvironmentSetup env(MakeSettings());
        CreatePoolAndGetGroup(env, 2);
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 deleted = groups[0];
        const ui32 kept = groups[1];
        const auto parts = GetPileGroups(env, deleted);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);

        TDataChecker checker(env);
        checker.Write(kept);

        const auto response = DeleteGroups(env, {deleted});
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        const auto config = env.FetchBaseConfig();
        UNIT_ASSERT(!HasGroup(config, deleted));
        for (const ui32 part : parts) {
            UNIT_ASSERT_C(!HasGroup(config, part), "part of the deleted bridged group is left GroupId# " << part);
        }
        UNIT_ASSERT(HasGroup(config, kept));
        for (const ui32 part : GetPileGroups(env, kept)) {
            UNIT_ASSERT(HasGroup(config, part));
        }

        // the remaining bridged group still works, before and after BS_CONTROLLER restarts
        checker.Write(kept);
        RestartControllerAndCheck(env, checker);
    }

    // deleting a part leaves its bridge proxy group referring to a group that doesn't exist
    Y_UNIT_TEST(DeletingPartAloneIsRefused) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);

        TDataChecker checker(env);
        checker.Write(proxy);

        const auto response = DeleteGroups(env, {parts.back()});
        UNIT_ASSERT(!response.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "part of bridged GroupId#");
        const auto config = env.FetchBaseConfig();
        for (const ui32 part : parts) {
            UNIT_ASSERT(HasGroup(config, part));
        }
        checker.CheckAll(); // the data is still there

        // deleting the part along with its bridge proxy group is fine
        const auto both = DeleteGroups(env, {parts.back(), proxy});
        UNIT_ASSERT_C(both.GetSuccess(), both.GetErrorDescription());
        const auto after = env.FetchBaseConfig();
        UNIT_ASSERT(!HasGroup(after, proxy));
        for (const ui32 part : parts) {
            UNIT_ASSERT(!HasGroup(after, part));
        }

        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(30));
        env.FetchBaseConfig();
    }

    // the listed bridge proxy group moves with its parts, and the other one stays in place with its own
    Y_UNIT_TEST(MovingProxyMovesItsParts) {
        TEnvironmentSetup env(MakeSettings());
        CreatePoolAndGetGroup(env, 2);
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 proxy = groups[0];
        const ui32 other = groups[1];
        const auto parts = GetPileGroups(env, proxy);
        const auto otherParts = GetPileGroups(env, other);
        CreateAnotherPool(env, 2);

        TDataChecker checker(env);
        checker.Write(proxy);

        const auto response = MoveGroups(env, 1, 2, {proxy});
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        const auto config = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(config, proxy).GetStoragePoolId(), 2);
        for (const ui32 part : parts) {
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(config, part).GetStoragePoolId(), 2, "GroupId# " << part);
        }
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(config, other).GetStoragePoolId(), 1);
        for (const ui32 part : otherParts) {
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(config, part).GetStoragePoolId(), 1, "GroupId# " << part);
        }
        // NumGroups counts bridge proxy groups, not their parts
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 1).GetNumGroups(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 2).GetNumGroups(), 2);

        // deleting the origin pool deletes the group left there and keeps the moved one intact
        const auto deletion = DeletePool(env, 1);
        UNIT_ASSERT_C(deletion.GetSuccess(), deletion.GetErrorDescription());
        const auto after = env.FetchBaseConfig();
        UNIT_ASSERT(HasGroup(after, proxy));
        for (const ui32 part : parts) {
            UNIT_ASSERT(HasGroup(after, part));
        }
        UNIT_ASSERT(!HasGroup(after, other));
        for (const ui32 part : otherParts) {
            UNIT_ASSERT(!HasGroup(after, part));
        }
        checker.Write(proxy);
        RestartControllerAndCheck(env, checker);
    }

    Y_UNIT_TEST(ResizingExplicitBridgeGroupResizesItsParts) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 proxy = CreatePoolAndGetGroup(env, 2);
        const ui32 other = env.GetGroups().back();
        const auto parts = GetPileGroups(env, proxy);
        const auto otherParts = GetPileGroups(env, other);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(otherParts.size(), 2);

        const auto before = env.FetchBaseConfig();
        std::map<std::pair<ui32, ui32>, ui32> resizedSlotsByPDisk;
        for (const ui32 part : parts) {
            const auto& group = FindGroup(before, part);
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupSizeInUnits(), 0);
            UNIT_ASSERT_GT(group.VSlotIdSize(), 0);
            for (const auto& slot : group.GetVSlotId()) {
                ++resizedSlotsByPDisk[{slot.GetNodeId(), slot.GetPDiskId()}];
            }
        }
        std::map<std::pair<ui32, ui32>, ui32> initialWeights;
        for (const auto& [disk, state] : env.PDiskMockStates) {
            initialWeights.emplace(disk, state->GetNumActiveSlots());
        }

        auto resizeAndCheck = [&](std::initializer_list<ui32> groupIds, ui32 size) {
            const auto response = ResizeGroups(env, groupIds, size);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

            const auto after = env.FetchBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(FindGroup(after, proxy).GetGroupSizeInUnits(), size);
            for (const ui32 part : parts) {
                UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(after, part).GetGroupSizeInUnits(), size, "GroupId# " << part);
            }
            UNIT_ASSERT_VALUES_EQUAL(FindGroup(after, other).GetGroupSizeInUnits(),
                FindGroup(before, other).GetGroupSizeInUnits());
            for (const ui32 part : otherParts) {
                UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(after, part).GetGroupSizeInUnits(),
                    FindGroup(before, part).GetGroupSizeInUnits(), "GroupId# " << part);
            }

            env.Sim(TDuration::Seconds(10));
            // This fixture has one unit per slot before the resize.
            for (const auto& [disk, slots] : resizedSlotsByPDisk) {
                UNIT_ASSERT_VALUES_EQUAL_C(env.PDiskMockStates.at(disk)->GetNumActiveSlots(),
                    initialWeights.at(disk) + slots * (size - 1),
                    "NodeId# " << disk.first << " PDiskId# " << disk.second);
            }
        };

        resizeAndCheck({proxy}, 2);
        resizeAndCheck({parts.front(), parts.front()}, 3);
    }

    Y_UNIT_TEST(ResizingExplicitBridgeGroupResizesItsDonor) {
        // Leave a spare node in each pile for VDisk reassignment.
        TEnvironmentSetup env(MakeSettings(9));
        env.EnableDonorMode();
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        const ui32 part = parts.front();

        const auto initialResize = ResizeGroups(env, {proxy}, 1);
        UNIT_ASSERT_C(initialResize.GetSuccess(), initialResize.GetErrorDescription());
        TDataChecker checker(env);
        checker.Write(proxy);
        env.Sim(TDuration::Seconds(10));

        const auto before = env.FetchBaseConfig();
        const auto source = std::ranges::find_if(before.GetVSlot(), [part](const auto& slot) {
            return slot.GetGroupId() == part;
        });
        UNIT_ASSERT(source != before.GetVSlot().end());
        const auto& location = source->GetVSlotId();
        const ui32 nodeId = location.GetNodeId();
        const ui32 pdiskId = location.GetPDiskId();
        const ui32 vslotId = location.GetVSlotId();
        const TVDiskID donorId(TGroupId::FromValue(part), source->GetGroupGeneration(), source->GetFailRealmIdx(),
            source->GetFailDomainIdx(), source->GetVDiskIdx());
        // Local recovery uses a generation-independent VDisk ID for YardInit.
        auto donorYardId = donorId;
        donorYardId.GroupGeneration = Max<ui32>();
        const auto donorService = MakeBlobStorageVDiskID(nodeId, pdiskId, vslotId);
        const auto findDonorActor = [&] {
            return env.Runtime->GetNode(nodeId)->ActorSystem->LookupLocalService(donorService);
        };

        // Delay replication completion so BSC keeps the source slot as a donor.
        std::optional<ui32> restartedSize;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvReplDone) {
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvDropDonor) {
                const auto& drop = *ev->Get<TEvBlobStorage::TEvDropDonor>();
                return drop.NodeId != nodeId || drop.PDiskId != pdiskId || drop.VSlotId != vslotId;
            }
            if (ev->GetTypeRewrite() == NPDisk::TEvYardInit::EventType && ev->Sender.NodeId() == nodeId) {
                const auto& init = *ev->Get<NPDisk::TEvYardInit>();
                if (init.SlotId == vslotId && init.VDisk.GroupID == donorId.GroupID) {
                    UNIT_ASSERT_VALUES_EQUAL(init.VDisk, donorYardId);
                    restartedSize = init.GroupSizeInUnits;
                }
            }
            return true;
        };

        ReassignOneDisk(env, part);
        env.Sim(TDuration::Seconds(10));
        const auto checkDonor = [&] {
            const auto config = env.FetchBaseConfig();
            for (const auto& slot : config.GetVSlot()) {
                for (const auto& donor : slot.GetDonors()) {
                    const auto& id = donor.GetVSlotId();
                    if (id.GetNodeId() == nodeId && id.GetPDiskId() == pdiskId && id.GetVSlotId() == vslotId) {
                        UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(donor.GetVDiskId()), donorId);
                        const auto actor = findDonorActor();
                        UNIT_ASSERT(actor && env.Runtime->GetActor(actor));
                        return;
                    }
                }
            }
            UNIT_FAIL("donor is missing from the configuration");
        };
        checkDonor();

        const auto originalActor = findDonorActor();
        const auto& pdisk = env.PDiskMockStates.at({nodeId, pdiskId});
        const ui32 weight = pdisk->GetNumActiveSlots();
        const auto resize = ResizeGroups(env, {proxy}, 2);
        UNIT_ASSERT_C(resize.GetSuccess(), resize.GetErrorDescription());
        env.Sim(TDuration::Seconds(10));
        checkDonor();
        UNIT_ASSERT_VALUES_EQUAL(pdisk->GetNumActiveSlots(), weight + 1);

        UNIT_ASSERT_VALUES_EQUAL(findDonorActor(), originalActor);
        restartedSize.reset();
        env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(nodeId), {},
            NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(pdiskId, donorId)), nodeId);
        env.Sim(TDuration::Seconds(10));
        checkDonor();
        UNIT_ASSERT_VALUES_UNEQUAL(findDonorActor(), originalActor);
        UNIT_ASSERT(restartedSize);
        UNIT_ASSERT_VALUES_EQUAL(*restartedSize, 2);
        UNIT_ASSERT_VALUES_EQUAL(pdisk->GetNumActiveSlots(), weight + 1);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ResizingSplitBridgeGroupIsAtomic) {
        const auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        TEnvironmentSetup env(MakeSettings());
        const auto controllerNode = env.Settings.ControllerNodeId;
        env.Runtime->GetNode(controllerNode)->AppData->FunctionRegistry = registry.Get();

        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        CreateAnotherPool(env, 2, [](auto& pool) { pool.SetNumGroups(0); });

        // Recreate the layout left by earlier versions that allowed moving a part on its own.
        // Advance the generation of the moved group and its active slots together so NodeWarden
        // can replace its cached configuration after the controller restarts.
        const ui32 movedPart = parts.back();
        const auto beforeMove = env.FetchBaseConfig();
        const auto& movedGroup = FindGroup(beforeMove, movedPart);
        const ui32 newGeneration = movedGroup.GetGroupGeneration() + 1;
        UNIT_ASSERT_GT(movedGroup.VSlotIdSize(), 0);
        TString program = Sprintf(R"(
            (
                (return (AsList
                    (UpdateRow 'GroupStoragePool
                        '('('GroupId (Uint32 '%u)))
                        '('('StoragePoolId (Uint64 '2)))
                    )
                    (UpdateRow 'Group
                        '('('ID (Uint32 '%u)))
                        '('('Generation (Uint32 '%u)))
                    )
        )", movedPart, movedPart, newGeneration);
        for (const auto& slot : movedGroup.GetVSlotId()) {
            program += Sprintf(R"(
                    (UpdateRow 'VSlot
                        '('('NodeID (Uint32 '%u)) '('PDiskID (Uint32 '%u)) '('VSlotID (Uint32 '%u)))
                        '('('GroupGeneration (Uint32 '%u)))
                    )
            )", slot.GetNodeId(), slot.GetPDiskId(), slot.GetVSlotId(), newGeneration);
        }
        program += ")))";
        RunTabletLocalQuery(env, env.TabletId, program);
        env.RebootTablet(env.TabletId, TDuration::Seconds(5));

        const auto before = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(before, proxy).GetStoragePoolId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(before, parts.front()).GetStoragePoolId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(before, parts.back()).GetStoragePoolId(), 2);
        const auto firstGeneration = ReadStoragePool(env, 1).GetItemConfigGeneration();
        const auto secondGeneration = ReadStoragePool(env, 2).GetItemConfigGeneration();

        using TDisk = std::pair<ui32, ui32>;
        std::map<TDisk, ui32> weightsBefore;
        for (const auto& slot : before.GetVSlot()) {
            if (slot.GetGroupId() == parts.front()) {
                const auto& id = slot.GetVSlotId();
                const TDisk disk{id.GetNodeId(), id.GetPDiskId()};
                const auto weight = env.PDiskMockStates.at(disk)->GetNumActiveSlots();
                UNIT_ASSERT_GT(weight, 0);
                weightsBefore.emplace(disk, weight);
            }
        }
        UNIT_ASSERT(!weightsBefore.empty());

        const auto response = ResizeGroups(env, {proxy}, 2);
        UNIT_ASSERT(!response.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "not found in StoragePoolId#");

        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 1).GetItemConfigGeneration(), firstGeneration);
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 2).GetItemConfigGeneration(), secondGeneration);
        const auto after = env.FetchBaseConfig();
        for (const ui32 member : {proxy, parts.front(), parts.back()}) {
            const auto size = FindGroup(before, member).GetGroupSizeInUnits();
            UNIT_ASSERT_UNEQUAL(size, 2);
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(after, member).GetGroupSizeInUnits(), size, "GroupId# " << member);
        }
        for (const auto& [disk, weight] : weightsBefore) {
            UNIT_ASSERT_VALUES_EQUAL_C(env.PDiskMockStates.at(disk)->GetNumActiveSlots(), weight,
                "NodeId# " << disk.first << " PDiskId# " << disk.second);
        }
    }

    Y_UNIT_TEST(MovingGroupKeepsAdmittedRequestCountersInOriginPool) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 groupId = CreatePoolAndGetGroup(env);
        const ui32 part = GetPileGroups(env, groupId).back();
        CreateAnotherPool(env, 2);
        const auto targetPool = ReadStoragePool(env, 2).GetName();

        const auto origin = GetCompletedTestWrites(env, 1, env.StoragePoolName);
        const auto target = GetCompletedTestWrites(env, 1, targetPool);
        const auto originBefore = origin->Val();
        const auto targetBefore = target->Val();

        std::unique_ptr<IEventHandle> held;
        bool moved = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId == 1 && ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult &&
                    ev->Get<TEvBlobStorage::TEvPutResult>()->GroupId == part) {
                held = std::move(ev);
                return false;
            }
            if (held && ev->GetRecipientRewrite() == held->GetRecipientRewrite() &&
                    ev->GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy) {
                const auto& info = ev->Get<TEvBlobStorage::TEvConfigureProxy>()->Info;
                moved |= info && info->GetStoragePoolName() == targetPool;
            }
            return true;
        };
        TDataChecker checker(env);
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        checker.SendPut(groupId, edge);
        WaitUntil(env, [&] { return bool(held); }, "physical PUT reply", TDuration::MilliSeconds(10), 100);

        const auto response = MoveGroups(env, 1, 2, {groupId});
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitUntil(env, [&] { return moved; }, "same proxy configured in destination pool");
        env.Runtime->FilterFunction = {};
        ResendEvent(env, 1, std::move(held));
        const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(origin->Val(), originBefore + 1);
        UNIT_ASSERT_VALUES_EQUAL(target->Val(), targetBefore);

        checker.Write(groupId);
        UNIT_ASSERT_VALUES_EQUAL(origin->Val(), originBefore + 1);
        UNIT_ASSERT_VALUES_EQUAL(target->Val(), targetBefore + 1);
    }

    Y_UNIT_TEST(MovingPartAloneIsRefused) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);
        CreateAnotherPool(env, 2);

        const auto response = MoveGroups(env, 1, 2, {parts.front()});
        UNIT_ASSERT(!response.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "part of bridged GroupId#");
        const auto config = env.FetchBaseConfig();
        for (const ui32 part : parts) {
            UNIT_ASSERT_VALUES_EQUAL(FindGroup(config, part).GetStoragePoolId(), 1);
        }
    }

    // the moved groups get a new generation, and their VDisks keep their state with it: a read-only VDisk stays such on
    // its node
    Y_UNIT_TEST(MovingKeepsReadOnlyVDisk) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const ui32 part = GetPileGroups(env, proxy).front();
        CreateAnotherPool(env, 2);

        const auto info = env.GetGroupInfo(part);
        const TVDiskID vdiskId = info->GetVDiskId(0);
        ui32 nodeId, pdiskId, vslotId;
        std::tie(nodeId, pdiskId, vslotId) = DecomposeVDiskServiceId(info->GetActorId(0));
        env.SetVDiskReadOnly(nodeId, pdiskId, vslotId, vdiskId, true);
        env.Sim(TDuration::Seconds(10));

        // the VDisk as BS_CONTROLLER publishes it to its node
        std::optional<NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk> published;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate) {
                const auto& record = ev->Get<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>()->Record;
                for (const auto& vdisk : record.GetServiceSet().GetVDisks()) {
                    const auto& location = vdisk.GetVDiskLocation();
                    if (location.GetNodeID() == nodeId && location.GetPDiskID() == pdiskId &&
                            location.GetVDiskSlotID() == vslotId) {
                        published = vdisk;
                    }
                }
            }
            return true;
        };
        const auto response = MoveGroups(env, 1, 2, {proxy});
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Seconds(10));
        env.Runtime->FilterFunction = {};

        UNIT_ASSERT(published);
        UNIT_ASSERT_GT(VDiskIDFromVDiskID(published->GetVDiskID()).GroupGeneration, vdiskId.GroupGeneration);
        UNIT_ASSERT_C(published->GetReadOnly(), published->DebugString());

        // the VDisk with the new generation refuses writes
        const TVDiskID movedVDiskId = env.GetGroupInfo(part)->GetVDiskId(0);
        UNIT_ASSERT_GT(movedVDiskId.GroupGeneration, vdiskId.GroupGeneration);
        env.WithQueueId(movedVDiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](TActorId queueId) {
            const TActorId edge = env.Runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
            const TString data = "data";
            env.Runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVPut(TLogoBlobID(1, 1, 1, 0,
                data.size(), 0, 1), TRope(data), movedVDiskId, false, nullptr, TInstant::Max(),
                NKikimrBlobStorage::EPutHandleClass::TabletLog, false)), queueId.NodeId());
            const auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            const auto& record = res->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::ERROR, record.ShortDebugString());
            UNIT_ASSERT_STRING_CONTAINS(record.GetErrorReason(), "read-only");
        });
    }

    // the VDisks of the moved group are laid out by the geometry of its new pool, so it must be the same as the one of
    // the group; otherwise BS_CONTROLLER would place the VDisks beyond the bounds of the geometry when loading its state
    Y_UNIT_TEST(MovingToOtherGeometryIsRefused) {
        TEnvironmentSetup env({
            .NodeCount = 18, // nine nodes in each pile
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = [](ui32 nodeId) {
                NActorsInterconnect::TNodeLocation location;
                location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / 9 + 1);
                location.SetDataCenter("my_dc");
                location.SetRack(TStringBuilder() << "rack_" << nodeId);
                location.SetUnit(TStringBuilder() << "unit_" << nodeId);
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        });
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);

        // the pool with nine fail domains, one more than the erasure needs, and the empty one of another erasure, which
        // has the same geometry by default
        CreateAnotherPool(env, 2, [](auto& pool) {
            auto *geometry = pool.MutableGeometry();
            geometry->SetNumFailRealms(1);
            geometry->SetNumFailDomainsPerFailRealm(9);
            geometry->SetNumVDisksPerFailDomain(1);
        });
        CreateAnotherPool(env, 3, [](auto& pool) {
            pool.SetErasureSpecies("mirror-3-dc");
            pool.SetNumGroups(0);
        });
        env.Sim(TDuration::Seconds(30));
        const auto wideProxies = GetProxyGroups(env, 2);
        UNIT_ASSERT_VALUES_EQUAL(wideProxies.size(), 1);
        const ui32 wide = wideProxies.front();
        const auto wideParts = GetPileGroups(env, wide);

        TDataChecker checker(env);
        checker.Write(proxy);
        checker.Write(wide);

        // neither the wide group goes to the pool of eight fail domains, nor the other one in the opposite direction or
        // to the pool of mirror-3-dc
        for (const auto& [origin, target, groupId] : {std::make_tuple(2, 1, wide), std::make_tuple(1, 2, proxy),
                std::make_tuple(1, 3, proxy)}) {
            const auto response = MoveGroups(env, origin, target, {groupId});
            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "doesn't match the erasure and geometry");
        }
        const auto config = env.FetchBaseConfig();
        for (const ui32 groupId : {proxy, parts[0], parts[1]}) {
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(config, groupId).GetStoragePoolId(), 1, "GroupId# " << groupId);
        }
        for (const ui32 groupId : {wide, wideParts[0], wideParts[1]}) {
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(config, groupId).GetStoragePoolId(), 2, "GroupId# " << groupId);
        }
        RestartControllerAndCheck(env, checker);
    }

    // without explicit groups MoveGroups moves the parts too, and they must not change NumGroups of the pools
    Y_UNIT_TEST(MovingAllGroupsKeepsNumGroups) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 proxy = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, proxy);
        CreateAnotherPool(env, 2);

        TDataChecker checker(env);
        checker.Write(proxy);

        const auto response = MoveGroups(env, 1, 2, {});
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        const auto config = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(FindGroup(config, proxy).GetStoragePoolId(), 2);
        for (const ui32 part : parts) {
            UNIT_ASSERT_VALUES_EQUAL_C(FindGroup(config, part).GetStoragePoolId(), 2, "GroupId# " << part);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 1).GetNumGroups(), 0);
        UNIT_ASSERT_VALUES_EQUAL(ReadStoragePool(env, 2).GetNumGroups(), 2);

        const auto deletion = DeletePool(env, 1);
        UNIT_ASSERT_C(deletion.GetSuccess(), deletion.GetErrorDescription());
        checker.Write(proxy);
        RestartControllerAndCheck(env, checker);
    }

    Y_UNIT_TEST(DeletingPoolDeletesBridgedGroups) {
        TEnvironmentSetup env(MakeSettings());
        CreatePoolAndGetGroup(env, 2);
        const auto groups = env.GetGroups();
        std::vector<ui32> all(groups.begin(), groups.end());
        for (const ui32 groupId : groups) {
            const auto parts = GetPileGroups(env, groupId);
            all.insert(all.end(), parts.begin(), parts.end());
        }
        CreateAnotherPool(env, 2);
        const auto keptGroups = GetProxyGroups(env, 2);
        UNIT_ASSERT_VALUES_EQUAL(keptGroups.size(), 1);
        const ui32 kept = keptGroups.front();
        TDataChecker checker(env);
        checker.Write(kept);

        const auto response = DeletePool(env, 1);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        const auto config = env.FetchBaseConfig();
        for (const ui32 groupId : all) {
            UNIT_ASSERT_C(!HasGroup(config, groupId), "GroupId# " << groupId);
        }
        RestartControllerAndCheck(env, checker);
    }
}
