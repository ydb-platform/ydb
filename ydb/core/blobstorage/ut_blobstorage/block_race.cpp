#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>

Y_UNIT_TEST_SUITE(BlobStorageBlockRace) {
    Y_UNIT_TEST(Test) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        env.CreateBoxAndPool(1, 1);
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());

        auto sendBlock = [&](ui32 orderNum, ui64 tabletId, ui64 guid) {
            const TVDiskID vdiskId = info->GetVDiskId(orderNum);

            NKikimrProto::EReplyStatus status;

            env.WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](const TActorId& queueId) {
                const TActorId edge = runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
                runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVBlock(tabletId, 1, vdiskId,
                    TInstant::Max(), TWriteSource::Unknown, guid)), edge.NodeId());
                auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge);
                status = res->Get()->Record.GetStatus();
            });

            return status;
        };

        UNIT_ASSERT_VALUES_EQUAL(sendBlock(0, 1, 0), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(sendBlock(0, 1, 0), NKikimrProto::ALREADY);
        env.Sim(TDuration::Seconds(10));
        for (ui32 orderNum = 1; orderNum < info->GetTotalVDisksNum(); ++orderNum) {
            UNIT_ASSERT_VALUES_EQUAL(sendBlock(orderNum, 1, 0), NKikimrProto::ALREADY);
        }

        UNIT_ASSERT_VALUES_EQUAL(sendBlock(0, 2, 1), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(sendBlock(0, 2, 1), NKikimrProto::OK);
        env.Sim(TDuration::Seconds(10));
        for (ui32 orderNum = 1; orderNum < info->GetTotalVDisksNum(); ++orderNum) {
            UNIT_ASSERT_VALUES_EQUAL(sendBlock(orderNum, 2, 0), NKikimrProto::ALREADY);
            UNIT_ASSERT_VALUES_EQUAL(sendBlock(orderNum, 2, 1), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(sendBlock(orderNum, 2, 2), NKikimrProto::ALREADY);
        }
    }

    Y_UNIT_TEST(PeerRedDoesNotBlockSyncOfExistingBlock) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const TVDiskID target = info->GetVDiskId(0);
        const TVDiskID source = info->GetVDiskId(1);
        const TVDiskID redPeer = info->GetVDiskId(2);
        const ui32 targetNode = info->GetActorId(0).NodeId();
        const ui32 sourceNode = info->GetActorId(1).NodeId();
        const ui64 tabletId = 1;

        auto sendBlock = [&](ui32 generation) {
            env.WithQueueId(source, NKikimrBlobStorage::PutTabletLog, [&](const TActorId& queueId) {
                const TActorId edge = runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
                runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVBlock(tabletId, generation,
                    source, TInstant::Max())), edge.NodeId());
                const auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
            });
        };
        const TActorId readQueue = env.CreateQueueActor(target, NKikimrBlobStorage::GetFastRead, 0);
        auto getBlockedGeneration = [&] {
            const auto res = env.SyncQuery<TEvBlobStorage::TEvVGetBlockResult, TEvBlobStorage::TEvVGetBlock>(
                readQueue, tabletId, target, TInstant::Max());
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
            return res->Record.GetGeneration();
        };

        // Seed an existing Block so its next update is admitted even when a peer is RED.
        sendBlock(1);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(getBlockedGeneration(), 1);

        bool targetKnowsRed = false;
        bool sourceKnowsRed = false;
        ui32 localSyncDataRequests = 0;
        ui32 outOfSpaceResults = 0;
        runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncResult) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncResult>()->Record;
                if (VDiskIDFromVDiskID(record.GetVDiskID()) == redPeer &&
                        (record.GetStatusFlags() & NKikimrBlobStorage::StatusDiskSpaceRed)) {
                    targetKnowsRed |= nodeId == targetNode;
                    sourceKnowsRed |= nodeId == sourceNode;
                }
            } else if (nodeId == targetNode && ev->GetTypeRewrite() == TEvBlobStorage::EvLocalSyncData) {
                localSyncDataRequests += ev->Get<TEvLocalSyncData>()->VDiskID == source;
            } else if (nodeId == targetNode && ev->GetTypeRewrite() == TEvBlobStorage::EvLocalSyncDataResult) {
                outOfSpaceResults += ev->Get<TEvLocalSyncDataResult>()->Status == NKikimrProto::OUT_OF_SPACE;
            }
            return true;
        };

        // Only the third VDisk becomes RED; both ends of the Block transfer remain locally GREEN.
        ui32 nodeId, pdiskId;
        std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(info->GetActorId(2));
        env.SetPDiskStatusFlags(nodeId, pdiskId, NKikimrBlobStorage::TPDiskSpaceColor::RED);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT_C(targetKnowsRed && sourceKnowsRed, "Both VDisks must learn the peer's RED status");

        sendBlock(2);
        env.Sim(TDuration::Seconds(10));
        runtime->FilterFunction = nullptr;

        UNIT_ASSERT_C(localSyncDataRequests, "Syncer did not deliver the Block update to the target");
        UNIT_ASSERT_VALUES_EQUAL_C(getBlockedGeneration(), 2,
            "A locally GREEN VDisk must apply the Block update despite a RED peer"
            << " localSyncDataRequests# " << localSyncDataRequests
            << " outOfSpaceResults# " << outOfSpaceResults);
    }

    Y_UNIT_TEST(BlocksRacingViaSyncLog) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        ui32 numVDiskSyncEvents = 0;
        env.Runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVSyncResult:
                case TEvBlobStorage::EvVSyncFullResult:
                    ++numVDiskSyncEvents;
                    break;
            }
            return true;
        };

        env.CreateBoxAndPool(1, 1);
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
        env.Sim(TDuration::Seconds(30));

        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
        const ui64 tabletId = 1;
        const ui32 generation = 1;
        const ui64 guid1 = 1;
        const ui64 guid2 = 2;
        ui32 responsesPending = 0;

        std::vector<TActorId> queues;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            queues.push_back(env.CreateQueueActor(info->GetVDiskId(i), NKikimrBlobStorage::EVDiskQueueId::PutTabletLog,
                1000));
        }

        auto issue = [&](ui32 begin, ui32 end, ui64 guid) {
            for (ui32 i = begin; i < end; ++i) {
                env.Runtime->Send(IEventHandle::Create(queues[i], edge, new TEvBlobStorage::TEvVBlock(tabletId, generation,
                    info->GetVDiskId(i), TInstant::Max(), TWriteSource::Unknown, guid)), edge.NodeId());
                ++responsesPending;
            }
        };

        auto checkStatus = [&](NKikimrProto::EReplyStatus expected) {
            for (; responsesPending; --responsesPending) {
                auto ev = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
                const auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), expected);
            }
        };

        numVDiskSyncEvents = 0;
        issue(0, info->Type.Handoff(), guid1);
        issue(info->Type.Handoff(), info->GetTotalVDisksNum(), guid2);
        checkStatus(NKikimrProto::OK);
        issue(info->Type.Handoff(), info->GetTotalVDisksNum(), guid1);
        checkStatus(NKikimrProto::ALREADY);
        UNIT_ASSERT_VALUES_EQUAL(numVDiskSyncEvents, 0);

        // wait for sync to complete
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(numVDiskSyncEvents);

        issue(info->Type.Handoff(), info->GetTotalVDisksNum(), guid1);
        checkStatus(NKikimrProto::ALREADY);
        issue(0, info->Type.Handoff(), guid1);
        checkStatus(NKikimrProto::OK);

        issue(info->Type.Handoff(), info->GetTotalVDisksNum(), guid2);
        checkStatus(NKikimrProto::OK);
        issue(0, info->Type.Handoff(), guid2);
        checkStatus(NKikimrProto::ALREADY);
    }

    Y_UNIT_TEST(BlocksRacingViaSyncLog2) {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        ui32 numVDiskSyncEvents = 0;
        std::deque<std::pair<ui32, std::unique_ptr<IEventHandle>>> postponedEventQ;
        bool postponeNodes1to6 = false;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVSyncResult:
                case TEvBlobStorage::EvVSyncFullResult:
                    ++numVDiskSyncEvents;
                    break;
            }
            if (postponeNodes1to6 && ev->GetTypeRewrite() == TEvBlobStorage::EvLog && nodeId >= 1 && nodeId <= 6) {
                postponedEventQ.emplace_back(nodeId, std::exchange(ev, nullptr));
                return false;
            }
            return true;
        };
        auto sendPostponed = [&] {
            for (auto& [nodeId, ev] : std::exchange(postponedEventQ, {})) {
                env.Runtime->Send(ev.release(), nodeId);
            }
        };

        env.CreateBoxAndPool(1, 1);
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
        env.Sim(TDuration::Seconds(30));

        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
        const ui64 tabletId = 1;
        const ui32 generation = 1;
        const ui64 guid1 = 1;
        const ui64 guid2 = 2;

        std::vector<TActorId> queues;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            queues.push_back(env.CreateQueueActor(info->GetVDiskId(i), NKikimrBlobStorage::EVDiskQueueId::PutTabletLog,
                1000));
            UNIT_ASSERT_VALUES_EQUAL(info->GetActorId(i).NodeId(), i + 1);
        }

        auto issue = [&](ui32 begin, ui32 end, ui64 guid) {
            for (ui32 i = begin; i < end; ++i) {
                env.Runtime->Send(IEventHandle::Create(queues[i], edge, new TEvBlobStorage::TEvVBlock(tabletId, generation,
                    info->GetVDiskId(i), TInstant::Max(), TWriteSource::Unknown, guid)), edge.NodeId());
            }
        };

        auto checkStatus = [&](ui32 num, NKikimrProto::EReplyStatus expected) {
            for (; num; --num) {
                auto ev = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVBlockResult>(edge, false);
                const auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), expected);
            }
        };

        numVDiskSyncEvents = 0;
        postponeNodes1to6 = true;
        issue(0, 6, guid1);
        issue(6, 8, guid2);
        checkStatus(2, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(numVDiskSyncEvents, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(numVDiskSyncEvents);
        postponeNodes1to6 = false;
        sendPostponed();
        checkStatus(6, NKikimrProto::OK);
        env.Sim(TDuration::Seconds(10));
        issue(0, 6, guid2);
        checkStatus(6, NKikimrProto::ALREADY);
        issue(0, 6, guid1);
        checkStatus(6, NKikimrProto::OK);
    }
}
