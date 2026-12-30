#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>

Y_UNIT_TEST_SUITE(Discover) {

    void SendGet(const TTestInfo &test, const TLogoBlobID &blobId, const TString &data,
            NKikimrProto::EReplyStatus status, std::optional<ui64> readerTabletId = {}, std::optional<ui32> readerTabletGeneration = {})
    {
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> getQueries{new TEvBlobStorage::TEvGet::TQuery[1]};
        getQueries[0].Id = blobId;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(getQueries, 1, TInstant::Max(),
                NKikimrBlobStorage::AsyncRead);
        if (readerTabletId && readerTabletGeneration) {
            ev->ReaderTabletData = {*readerTabletId, *readerTabletGeneration};
        }
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });
        std::unique_ptr<IEventHandle> handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvGetResult);
        TEvBlobStorage::TEvGetResult *getResult = handle->Get<TEvBlobStorage::TEvGetResult>();
        UNIT_ASSERT(getResult);
        UNIT_ASSERT_VALUES_EQUAL(getResult->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Responses[0].Status, status);
        if (status == NKikimrProto::EReplyStatus::OK) {
            UNIT_ASSERT_VALUES_EQUAL(getResult->Responses[0].Buffer.ConvertToString(), data);
        }
    }

    void SendPut(const TTestInfo &test, const TLogoBlobID &blobId, const TString &data,
            NKikimrProto::EReplyStatus status)
    {
        std::unique_ptr<IEventBase> ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(blobId, data, TInstant::Max());

        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });
        std::unique_ptr<IEventHandle> handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});

        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvPutResult);
        TEvBlobStorage::TEvPutResult *putResult = handle->Get<TEvBlobStorage::TEvPutResult>();
        UNIT_ASSERT_EQUAL(putResult->Status, status);
    }

    Y_UNIT_TEST(TestForceBlockedGenerationTEvDiscoverRequest) {
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        ui64 tabletId = 1;
        ui32 tabletGeneration = 1;

        constexpr ui32 size = 100;
        TString data(size, 'a');
        TLogoBlobID originalBlobId(tabletId, tabletGeneration, 0, 0, size, 0);

        // check that TEvGet returns OK without reader params
        SendPut(test, originalBlobId, data, NKikimrProto::OK);
        // check that TEvGet returns OK with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK, tabletId, tabletGeneration);

        // block tablet generation
        ui32 blockedTabletGeneration = tabletGeneration + 1;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvDiscover>(
            tabletId,
            blockedTabletGeneration,
            false,
            true,
            TInstant::Max(),
            blockedTabletGeneration,
            true
        );

        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });

        auto handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvDiscoverResult);
        auto discoverResult = handle->Get<TEvBlobStorage::TEvDiscoverResult>();
        UNIT_ASSERT(discoverResult);

        // check that TEvGet still returns OK for blocked generation without reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK);
        // check that now TEvGet returns BLOCKED for blocked generation with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::BLOCKED, tabletId, tabletGeneration);
    }

    void PutBlobs(TEnvironmentSetup& env, TActorId edge, ui32 groupId, const std::vector<TLogoBlobID>& ids,
            const TString& data) {
        for (const TLogoBlobID& id : ids) {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            });
            const auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }
    }

    TAutoPtr<TEventHandle<TEvBlobStorage::TEvDiscoverResult>> RunDiscover(TEnvironmentSetup& env, TActorId edge,
            ui32 groupId, ui64 tabletId, bool discoverBlockedGeneration) {
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvDiscover>(tabletId, 0, true, discoverBlockedGeneration,
                TInstant::Max(), 0, true));
        });
        return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvDiscoverResult>(edge, false);
    }

    void BlockedGenerationTest(TBlobStorageGroupType::EErasureSpecies erasure) {
        TEnvironmentSetup env{{.Erasure = erasure}};
        env.CreateBoxAndPool();
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const TActorId edge = env.Runtime->AllocateEdgeActor(1);

        const ui64 tabletId = 1;
        const ui32 blockedGeneration = 5;
        const TString data = "hello, world";
        const TLogoBlobID id(tabletId, 1, 1, 0, data.size(), 0);
        PutBlobs(env, edge, groupId, {id}, data);

        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, blockedGeneration, TInstant::Max()));
        });
        const auto block = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(block->Get()->Status, NKikimrProto::OK);

        const auto res = RunDiscover(env, edge, groupId, tabletId, true);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->BlockedGeneration, blockedGeneration);
    }

    Y_UNIT_TEST(BlockedGeneration_block42) {
        BlockedGenerationTest(TBlobStorageGroupType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(BlockedGeneration_mirror3dc) {
        BlockedGenerationTest(TBlobStorageGroupType::ErasureMirror3dc);
    }

    Y_UNIT_TEST(BlockedGeneration_mirror3of4) {
        BlockedGenerationTest(TBlobStorageGroupType::ErasureMirror3of4);
    }

    void UnreadableNewestBlobTest(TBlobStorageGroupType::EErasureSpecies erasure) {
        TEnvironmentSetup env{{.Erasure = erasure}};
        env.CreateBoxAndPool();
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const TActorId edge = env.Runtime->AllocateEdgeActor(1);

        const ui64 tabletId = 1;
        const TString data = "hello, world";
        const TLogoBlobID older(tabletId, 1, 1, 0, data.size(), 0);
        const TLogoBlobID newest(tabletId, 1, 2, 0, data.size(), 0);
        PutBlobs(env, edge, groupId, {older, newest}, data);
        env.Sim(TDuration::Seconds(10));

        // The newest blob is written in full, but reading it gives NODATA, as it would after its data was lost.
        // Discover must report the loss instead of returning the older blob as the newest one.
        env.Runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev->Recipient != edge) {
                auto *msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                if (msg->ResponseSz == 1 && msg->Responses[0].Id == newest) {
                    msg->Responses[0].Status = NKikimrProto::NODATA;
                    msg->Responses[0].Buffer = {};
                }
            }
            return true;
        };

        const auto res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::ERROR, "Id# " << res->Get()->Id);
    }

    Y_UNIT_TEST(UnreadableNewestBlob_block42) {
        UnreadableNewestBlobTest(TBlobStorageGroupType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(UnreadableNewestBlob_mirror3dc) {
        UnreadableNewestBlobTest(TBlobStorageGroupType::ErasureMirror3dc);
    }

    Y_UNIT_TEST(UnreadableNewestBlob_mirror3of4) {
        UnreadableNewestBlobTest(TBlobStorageGroupType::ErasureMirror3of4);
    }

    ui32 GetSubgroupNodeId(const TBlobStorageGroupInfo& info, const TLogoBlobID& id, ui32 idxInSubgroup) {
        return info.GetActorId(info.GetVDiskInSubgroup(idxInSubgroup, id.Hash())).NodeId();
    }

    // the controller node keeps running in the tests below, so make it the last handoff one for the blob
    TLogoBlobID PickNewestBlobId(const TEnvironmentSetup& env, const TBlobStorageGroupInfo& info, ui64 tabletId, ui32 size) {
        for (ui32 step = 2;; ++step) {
            const TLogoBlobID id(tabletId, 1, step, 0, size, 0);
            if (GetSubgroupNodeId(info, id, info.Type.BlobSubgroupSize() - 1) == env.Settings.ControllerNodeId) {
                return id;
            }
        }
    }

    TVDiskID ReplaceDrive(TEnvironmentSetup& env, const TBlobStorageGroupInfo& info, const TLogoBlobID& id, ui32 idxInSubgroup) {
        const TVDiskID vdiskId = info.GetVDiskInSubgroup(idxInSubgroup, id.Hash());
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(info.GetActorId(vdiskId));
        env.StopNode(nodeId);
        env.PDiskMockStates.at({nodeId, pdiskId}).Reset();
        env.StartNode(nodeId);
        env.Sim(TDuration::Minutes(1));
        return vdiskId;
    }

    // the data center of the first disk of the blob's subgroup gets the first role of the state, and so on
    void SetGroupState(TEnvironmentSetup& env, TIntrusivePtr<TBlobStorageGroupInfo>& info, const TLogoBlobID& id,
            EMirror3dcGroupState state) {
        const auto roles = GetMirror3dcRealmStates(state);
        UNIT_ASSERT(roles);
        const ui32 groupId = info->GroupID.GetRawId();
        const ui32 firstRealm = info->GetVDiskInSubgroup(0, id.Hash()).FailRealm;
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        request.SetIgnoreDegradedGroupsChecks(true);
        auto *group = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        group->SetGroupId(groupId);
        group->SetGroupState(state);
        for (ui32 realm = 0; realm < roles->size(); ++realm) {
            group->AddFailRealmStates((*roles)[(realm + roles->size() - firstRealm) % roles->size()]);
        }
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Seconds(30));
        info = env.GetGroupInfo(groupId);
    }

    // The newest blob is written in full, but some nodes may go down before the other VDisks learn about the parts written
    // there. Then the drive of another VDisk is replaced with an empty one, and one more node goes down before the blob gets
    // replicated. The blob can't be restored until the nodes are back, but Discover must not report that there is no such
    // blob.
    void NewestBlobWithReplacedDiskTest(TBlobStorageGroupType type, const std::vector<ui32>& failedBefore, ui32 replacedIdx,
            ui32 failedAfter) {
        TEnvironmentSetup env{{
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = type,
        }};
        env.CreateBoxAndPool(1, 1);
        env.CommenceReplication();
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        const ui64 tabletId = 1;
        const TString data(1000, 'x');
        const TLogoBlobID id = PickNewestBlobId(env, *info, tabletId, data.size());
        PutBlobs(env, edge, groupId, {id}, data);

        for (const ui32 idx : failedBefore) {
            env.StopNode(GetSubgroupNodeId(*info, id, idx));
        }
        env.Sim(TDuration::Seconds(30));

        const TVDiskID replacedDisk = ReplaceDrive(env, *info, id, replacedIdx);

        env.StopNode(GetSubgroupNodeId(*info, id, failedAfter));
        env.Sim(TDuration::Seconds(30));

        // the replaced VDisk works, and it knows that it has to have the part
        TDataPartSet parts;
        type.SplitData((TErasureType::ECrcMode)id.CrcMode(), data, parts);
        env.CheckBlob(info->GetActorId(replacedDisk), replacedDisk, TLogoBlobID(id, replacedIdx + 1),
            parts.Parts[replacedIdx].OwnedString.ConvertToString(), NKikimrProto::NOT_YET);

        auto res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::ERROR);

        for (const ui32 idx : failedBefore) {
            env.StartNode(GetSubgroupNodeId(*info, id, idx));
        }
        env.StartNode(GetSubgroupNodeId(*info, id, failedAfter));
        env.Sim(TDuration::Minutes(1));
        res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Buffer, data);
    }

    Y_UNIT_TEST(NewestBlobWithFailedAndReplacedDisks_block42) {
        NewestBlobWithReplacedDiskTest(TBlobStorageGroupType::Erasure4Plus2Block, {0}, 1, 2);
    }

    Y_UNIT_TEST(NewestBlobWithFailedDataCenterAndReplacedDisk_mirror3dc) {
        NewestBlobWithReplacedDiskTest(TBlobStorageGroupType::ErasureMirror3dc, {1, 4, 7}, 0, 2);
    }

    // The newest blob is confirmed with a copy in each data center, and the VDisks with two of these copies go down before
    // anybody learns about them. When the drive of the third VDisk is replaced, all that the others can tell about the blob is
    // the lost copy, so the replaced VDisk must not start answering until one of the two is back.
    Y_UNIT_TEST(NewestBlobWithReplacedDiskAndUnknownCopies_mirror3dc) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::ErasureMirror3dc;
        TEnvironmentSetup env{{
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = type,
        }};
        env.CreateBoxAndPool(1, 1);
        env.CommenceReplication();
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        const ui64 tabletId = 1;
        const TString data(1000, 'x');
        const TLogoBlobID id = PickNewestBlobId(env, *info, tabletId, data.size());
        const ui32 replacedNode = GetSubgroupNodeId(*info, id, 0);
        const ui32 failedNodes[] = {GetSubgroupNodeId(*info, id, 1), GetSubgroupNodeId(*info, id, 2)};

        bool synced = false; // has the replaced VDisk synced with a quorum of the others?
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            synced |= nodeId == replacedNode && ev->GetTypeRewrite() == TEvBlobStorage::EvSyncerFullSyncQuorumReady;
            return ev->GetTypeRewrite() != TEvBlobStorage::EvVSyncResult || Count(failedNodes, ev->Sender.NodeId()) == 0;
        };

        PutBlobs(env, edge, groupId, {id}, data);
        for (const ui32 idx : {0, 1, 2}) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, id.Hash());
            env.CheckBlob(info->GetActorId(vdiskId), vdiskId, TLogoBlobID(id, idx + 1), data);
        }
        for (const ui32 nodeId : failedNodes) {
            env.StopNode(nodeId);
        }
        env.Sim(TDuration::Seconds(30));

        // the others know only about the copy that is going to be lost
        const TVDiskID handoff = info->GetVDiskInSubgroup(3, id.Hash());
        env.WithQueueId(handoff, NKikimrBlobStorage::EVDiskQueueId::GetFastRead, [&](TActorId queueId) {
            const auto res = env.SyncQueryFactory<TEvBlobStorage::TEvVGetResult>(queueId, [&] {
                return TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(handoff, TInstant::Max(), NKikimrBlobStorage::FastRead,
                    TEvBlobStorage::TEvVGet::EFlags::ShowInternals, {}, {id});
            });
            UNIT_ASSERT_VALUES_EQUAL(res->Record.ResultSize(), 1);
            const auto copy = TIngress::CreateIngressWOLocal(&info->GetTopology(), info->GetVDiskInSubgroup(0, id.Hash()),
                TLogoBlobID(id, 1));
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetResult(0).GetIngress(), copy->Raw());
        });

        const TVDiskID replacedDisk = ReplaceDrive(env, *info, id, 0);
        env.Sim(TDuration::Minutes(10));
        UNIT_ASSERT(!synced);
        auto res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::ERROR);

        // one of the VDisks comes back for long enough to sync the replaced one, but not to replicate the blob
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            synced |= nodeId == replacedNode && ev->GetTypeRewrite() == TEvBlobStorage::EvSyncerFullSyncQuorumReady;
            return true;
        };
        env.StartNode(failedNodes[0]);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(synced);
        env.Runtime->FilterFunction = {};
        env.StopNode(failedNodes[0]);
        env.Sim(TDuration::Seconds(30));
        env.CheckBlob(info->GetActorId(replacedDisk), replacedDisk, TLogoBlobID(id, 1), data, NKikimrProto::NOT_YET);
        res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::ERROR);

        for (const ui32 nodeId : failedNodes) {
            env.StartNode(nodeId);
        }
        env.Sim(TDuration::Minutes(1));
        res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Buffer, data);
    }

    // The newest blob is confirmed with copies on disks 0, 2 and handoff 4 of the subgroup. Disk 2 goes down, and the drive of
    // disk 4 is replaced before anybody learns about these copies. After disk 4 has recovered, the drive of disk 0 is replaced
    // too, and then disk 4 goes down. At most two disks are out at any time, and the data is still there on disk 2.
    Y_UNIT_TEST(NewestBlobWithTwoReplacedDisks_mirror3dc) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::ErasureMirror3dc;
        TEnvironmentSetup env{{
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = type,
        }};
        env.CreateBoxAndPool(1, 1);
        env.CommenceReplication();
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        const ui64 tabletId = 1;
        const TString data(1000, 'x');
        const TLogoBlobID id = PickNewestBlobId(env, *info, tabletId, data.size());
        const ui32 mainNode = GetSubgroupNodeId(*info, id, 1);
        const ui32 handoffNode = GetSubgroupNodeId(*info, id, 4);
        const ui32 failedNode = GetSubgroupNodeId(*info, id, 2);

        env.StopNode(mainNode); // the handoff disk gets the copy instead
        env.Sim(TDuration::Seconds(30));
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvBlobStorage::EvVSyncResult ||
                (ev->Sender.NodeId() != handoffNode && ev->Sender.NodeId() != failedNode);
        };
        PutBlobs(env, edge, groupId, {id}, data);
        for (const ui32 idx : {0, 2, 4}) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, id.Hash());
            env.CheckBlob(info->GetActorId(vdiskId), vdiskId, TLogoBlobID(id, idx % 3 + 1), data);
        }
        env.StopNode(failedNode);
        ReplaceDrive(env, *info, id, 4);
        env.Runtime->FilterFunction = {};
        env.StartNode(mainNode);
        env.Sim(TDuration::Minutes(1));

        const TVDiskID replacedDisk = ReplaceDrive(env, *info, id, 0);
        env.StopNode(handoffNode);
        env.Sim(TDuration::Seconds(30));

        // the replaced VDisk works, and it knows that it has to have the part
        env.CheckBlob(info->GetActorId(replacedDisk), replacedDisk, TLogoBlobID(id, 1), data, NKikimrProto::NOT_YET);
        auto res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::ERROR);

        env.StartNode(handoffNode);
        env.StartNode(failedNode);
        env.Sim(TDuration::Minutes(1));
        res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Buffer, data);
    }

    // The newest blob is confirmed, but the drive of one of its VDisks is replaced before the others learn about the copy
    // written there. The rest of the copies are still readable, so Discover has to find the blob.
    void NewestBlobWithForgottenCopyTest(EMirror3dcGroupState stateOnWrite, EMirror3dcGroupState stateOnLoss,
            std::optional<ui32> stoppedIdx, const std::vector<ui32>& copies, ui32 replacedIdx) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::ErasureMirror3dc;
        TEnvironmentSetup env{{.NodeCount = type.BlobSubgroupSize(), .Erasure = type}};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        auto info = env.GetGroupInfo(groupId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        const ui64 tabletId = 1;
        const TString data(1000, 'x');
        const TLogoBlobID older(tabletId, 1, 1, 0, data.size(), 0);
        const TLogoBlobID newest = PickNewestBlobId(env, *info, tabletId, data.size());
        if (stateOnWrite != NKikimrBlobStorage::TGroupState::NORMAL) {
            SetGroupState(env, info, newest, stateOnWrite);
        }
        PutBlobs(env, edge, groupId, {older}, data);
        env.Sim(TDuration::Seconds(30));

        if (stoppedIdx) { // a handoff disk gets the copy instead
            env.StopNode(GetSubgroupNodeId(*info, newest, *stoppedIdx));
            env.Sim(TDuration::Seconds(30));
        }
        const ui32 replacedNode = GetSubgroupNodeId(*info, newest, replacedIdx);
        bool replaced = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVSyncResult: return replaced || ev->Sender.NodeId() != replacedNode;
                case TEvBlobStorage::EvRunMirror3dcRepair: return false; // the group doesn't go on to the next state
                default: return true;
            }
        };
        PutBlobs(env, edge, groupId, {newest}, data);
        for (const ui32 idx : copies) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, newest.Hash());
            env.CheckBlob(info->GetActorId(vdiskId), vdiskId, TLogoBlobID(newest, idx % 3 + 1), data);
        }
        if (stateOnLoss != stateOnWrite) {
            SetGroupState(env, info, newest, stateOnLoss);
        }
        ReplaceDrive(env, *info, newest, replacedIdx);
        replaced = true;
        if (stoppedIdx) {
            env.StartNode(GetSubgroupNodeId(*info, newest, *stoppedIdx));
        }
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(env.GetGroupInfo(groupId)->GetMirror3dcState().State == stateOnLoss);

        const auto res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, newest);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Buffer, data);
    }

    Y_UNIT_TEST(NewestBlobWithForgottenHandoffCopy_mirror3dc) {
        using TState = NKikimrBlobStorage::TGroupState;
        NewestBlobWithForgottenCopyTest(TState::NORMAL, TState::NORMAL, 1, {0, 2, 4}, 4);
    }

    Y_UNIT_TEST(NewestBlobWithForgottenCopyAndExcludedDataCenter_mirror3dc) {
        using TState = NKikimrBlobStorage::TGroupState;
        NewestBlobWithForgottenCopyTest(TState::DC_FAILURE_INV2, TState::DC_FAILURE_INV2, {}, {0, 1, 3, 4}, 0);
    }

    Y_UNIT_TEST(NewestBlobWithForgottenCopyInLeavingDataCenter_mirror3dc) {
        using TState = NKikimrBlobStorage::TGroupState;
        NewestBlobWithForgottenCopyTest(TState::NORMAL, TState::DC_FAILURE, {}, {0, 1, 2}, 2);
    }

    // The writer of the newest blob fails when only the minimum of parts needed to restore it is written, so the blob isn't
    // confirmed. Then the drive of a VDisk with one of these parts may be replaced, and some nodes go down after that. The
    // group is within its failure model, so Discover has to return the older blob, otherwise the tablet couldn't boot until
    // the nodes are back.
    void NewestBlobNotFullyWrittenTest(TBlobStorageGroupType type, bool replaceDrive, const std::vector<ui32>& failedIdxs) {
        TEnvironmentSetup env{{.NodeCount = type.BlobSubgroupSize(), .Erasure = type}};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const ui32 groupId = env.GetGroups().front();
        const auto info = env.GetGroupInfo(groupId);
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);

        const ui64 tabletId = 1;
        const TString data(1000, 'x');
        const TLogoBlobID older(tabletId, 1, 1, 0, data.size(), 0);
        const TLogoBlobID newest = PickNewestBlobId(env, *info, tabletId, data.size());
        const ui64 otherTabletId = 2;
        const TLogoBlobID other(otherTabletId, 1, 1, 0, data.size(), 0);
        PutBlobs(env, edge, groupId, {older, other}, data);

        TDataPartSet parts;
        type.SplitData((TErasureType::ECrcMode)newest.CrcMode(), data, parts);
        for (ui32 idx = 0; idx < type.MinimalRestorablePartCount(); ++idx) {
            env.PutBlob(info->GetVDiskInSubgroup(idx, newest.Hash()), TLogoBlobID(newest, idx + 1),
                parts.Parts[idx].OwnedString.ConvertToString());
        }
        env.Sim(TDuration::Seconds(30));

        std::optional<TVDiskID> replacedDisk;
        if (replaceDrive) {
            replacedDisk = ReplaceDrive(env, *info, newest, 0);
        }

        for (const ui32 idx : failedIdxs) {
            env.StopNode(GetSubgroupNodeId(*info, newest, idx));
        }
        env.Sim(TDuration::Seconds(30));

        if (replacedDisk) { // the replaced VDisk works, and it knows that it has to have the part
            env.CheckBlob(info->GetActorId(*replacedDisk), *replacedDisk, TLogoBlobID(newest, 1),
                parts.Parts[0].OwnedString.ConvertToString(), NKikimrProto::NOT_YET);
        }

        // the group works: a tablet without such a blob isn't affected
        auto res = RunDiscover(env, edge, groupId, otherTabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, other);

        res = RunDiscover(env, edge, groupId, tabletId, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Id, older);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Buffer, data);
    }

    Y_UNIT_TEST(NewestBlobNotFullyWrittenWithFailedDisks_block42) {
        NewestBlobNotFullyWrittenTest(TBlobStorageGroupType::Erasure4Plus2Block, false, {3, 4}); // one of the failed disks has a part
    }

    Y_UNIT_TEST(NewestBlobNotFullyWrittenWithFailedAndReplacedDisks_block42) {
        NewestBlobNotFullyWrittenTest(TBlobStorageGroupType::Erasure4Plus2Block, true, {4, 5}); // neither of the failed disks has a part
    }

    // disks 1, 4 and 7 of the subgroup make up a whole data center

    Y_UNIT_TEST(NewestBlobNotFullyWrittenWithFailedDataCenter_mirror3dc) {
        NewestBlobNotFullyWrittenTest(TBlobStorageGroupType::ErasureMirror3dc, true, {1, 4, 7});
    }

    Y_UNIT_TEST(NewestBlobNotFullyWrittenWithFailedDataCenterAndDisk_mirror3dc) {
        NewestBlobNotFullyWrittenTest(TBlobStorageGroupType::ErasureMirror3dc, true, {1, 4, 7, 2});
    }

    Y_UNIT_TEST(NewestBlobNotFullyWrittenWithFailedDataCenterAndDiskNearReplacedOne_mirror3dc) {
        NewestBlobNotFullyWrittenTest(TBlobStorageGroupType::ErasureMirror3dc, true, {1, 4, 7, 3});
    }
}
