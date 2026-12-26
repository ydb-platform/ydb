#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/syncer/guid_recovery.h>

namespace {

ui32 PickUnavailableOrder(const TBlobStorageGroupInfo& info, ui32 controllerNodeId) {
    ui32 unavailableOrder = 0;
    if (info.GetActorId(unavailableOrder).NodeId() == controllerNodeId) {
        unavailableOrder = 1;
    }
    return unavailableOrder;
}

void WipePeers(TEnvironmentSetup& env, ui32 groupId, ui32 unavailableNode) {
    const NKikimrBlobStorage::TBaseConfig config = env.FetchBaseConfig();
    for (const NKikimrBlobStorage::TBaseConfig::TVSlot& slot : config.GetVSlot()) {
        const NKikimrBlobStorage::TVSlotId& location = slot.GetVSlotId();
        if (slot.GetGroupId() != groupId || location.GetNodeId() == unavailableNode) {
            continue;
        }
        const TVDiskID disk(slot.GetGroupId(), slot.GetGroupGeneration(), slot.GetFailRealmIdx(),
            slot.GetFailDomainIdx(), slot.GetVDiskIdx());
        env.Wipe(location.GetNodeId(), location.GetPDiskId(), location.GetVSlotId(), disk);
        env.Sim(TDuration::Seconds(30));
    }
}

} // namespace

Y_UNIT_TEST_SUITE(RollingWipe) {
    Y_UNIT_TEST(RollingWipeWithPreservedLocalState) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);

        // Shutdown one disk
        const ui32 unavailableOrder = PickUnavailableOrder(*info, env.Settings.ControllerNodeId);
        const ui32 firstPeerOrder = unavailableOrder + 1;
        const TVDiskID unavailableDisk = info->GetVDiskId(unavailableOrder);
        const ui32 unavailableNode = info->GetActorId(unavailableOrder).NodeId();
        env.StopNode(unavailableNode);

        // Block tablet generation
        const ui64 tabletId = 1;
        const ui32 blockedGeneration = 42;
        const TActorId blockEdge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        env.Runtime->WrapInActorContext(blockEdge, [&] {
            SendToBSProxy(blockEdge, groupId, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, blockedGeneration, TInstant::Max()));
        });
        const auto block = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(blockEdge);
        UNIT_ASSERT_VALUES_EQUAL(block->Get()->Status, NKikimrProto::OK);
        env.Sim(TDuration::Seconds(30));

        WipePeers(env, groupId, unavailableNode);

        auto checkBlock = [&](const TVDiskID& disk) {
            const TActorId queue = env.CreateQueueActor(disk, NKikimrBlobStorage::GetFastRead, 0);
            const auto result = env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(
                queue, tabletId, disk, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Record.GetStatus(), NKikimrProto::OK, disk.ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result->Record.GetGeneration(), blockedGeneration, disk.ToString());
        };
        checkBlock(info->GetVDiskId(firstPeerOrder));

        env.StartNode(unavailableNode);
        env.Sim(TDuration::Minutes(1));
        checkBlock(unavailableDisk);
    }

    Y_UNIT_TEST(WipedVDiskRecoversOriginalGuidAfterRollingPeerWipes) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groupId);

        const ui32 unavailableOrder = PickUnavailableOrder(*info, env.Settings.ControllerNodeId);
        const ui32 firstPeerOrder = unavailableOrder + 1;
        const TVDiskID unavailableDisk = info->GetVDiskId(unavailableOrder);
        ui32 unavailableNode, pdiskId;
        std::tie(unavailableNode, pdiskId, std::ignore) = DecomposeVDiskServiceId(info->GetActorId(unavailableOrder));

        const std::unique_ptr<TEvBlobStorage::TEvVSyncGuidResult> witness = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
            info->GetActorId(firstPeerOrder), unavailableDisk, info->GetVDiskId(firstPeerOrder));
        UNIT_ASSERT_VALUES_EQUAL(witness->Record.GetStatus(), NKikimrProto::OK);
        const NKikimrBlobStorage::TSyncGuidInfo& original = witness->Record.GetReadInfo();
        UNIT_ASSERT_VALUES_EQUAL(original.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);

        env.StopNode(unavailableNode);
        env.PDiskMockStates.at({unavailableNode, pdiskId}).Reset();
        WipePeers(env, groupId, unavailableNode);

        std::optional<NSyncer::TOutcome> recovered;
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            if (recipientNode == unavailableNode && ev->GetTypeRewrite() == TEvBlobStorage::EvVDiskGuidRecovered) {
                recovered.emplace(ev->Get<TEvVDiskGuidRecovered>()->Outcome);
            }
            return true;
        };
        env.StartNode(unavailableNode);
        env.Sim(TDuration::Minutes(1));
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_C(recovered, "Expected TEvVDiskGuidRecovered from the wiped VDisk");
        UNIT_ASSERT_C(recovered->Decision == NSyncer::EDecision::LostData, recovered->ToString());
        UNIT_ASSERT_VALUES_EQUAL(recovered->Guid.Guid, original.GetGuid());
    }
}
