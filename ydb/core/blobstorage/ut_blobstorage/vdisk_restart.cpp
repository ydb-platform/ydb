#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_ut_http_request.h>
#include <ydb/core/blobstorage/vdisk/syncer/guid_recovery.h>


Y_UNIT_TEST_SUITE(VDiskRestart) {

    Y_UNIT_TEST(FreshLogoBlobReplayAcrossBackendChanges) {
        TEnvironmentSetup env({
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));

        const auto group = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID disk = group->GetVDiskId(0);
        const TActorId service = group->GetActorId(0);
        const TString first = "written with the skiplist";
        const TString second = "written with the B+ tree";
        const TLogoBlobID firstId(1000, 1, 1, 0, first.size(), 0, 1);
        const TLogoBlobID secondId(1000, 1, 2, 0, second.size(), 0, 1);

        auto checkFresh = [&](ui32 expected, bool enableBTree) {
            auto stats = env.SyncQuery<TEvVDiskStatResponse, TEvVDiskStatRequest>(service);
            const auto& current = stats->Record.statistic().logoblobs().fresh().current();
            UNIT_ASSERT_VALUES_EQUAL(current.index_and_data().inserted_elements(), expected);

            THttpRequestMock request;
            NMonitoring::TMonService2HttpRequest monRequest(nullptr, &request, nullptr, nullptr, "", nullptr);
            const auto page = env.SyncQuery<NMon::TEvHttpInfoRes, NMon::TEvHttpInfo>(service, monRequest);
            UNIT_ASSERT_VALUES_EQUAL(page->Answer.Contains(">B+ tree<"), enableBTree);
            if (!enableBTree) {
                UNIT_ASSERT(page->Answer.Contains(">SkipList<"));
            }
            return stats;
        };

        auto restart = [&](ui32 btreeLeadingDisks) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* settings = request.AddCommand()->MutableUpdateStoragePoolSettings();
            settings->SetBoxId(1);
            settings->SetStoragePoolId(1);
            settings->MutableSettings()->SetVDiskFreshLogoBlobBTreeNumLeadingDisks(btreeLeadingDisks);
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            env.StopNode(service.NodeId());
            env.StartNode(service.NodeId());
            env.Sim(TDuration::Minutes(1));
        };

        auto checkPayload = [&](const TLogoBlobID& id, const TString& payload) {
            env.WithQueueId(disk, NKikimrBlobStorage::GetFastRead, [&](TActorId queue) {
                const auto result = env.SyncQueryFactory<TEvBlobStorage::TEvVGetResult>(queue, [&] {
                    auto get = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(disk, TInstant::Max(),
                        NKikimrBlobStorage::FastRead);
                    get->AddExtremeQuery(id, 0, 0);
                    return get;
                });
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(result->Record.ResultSize(), 1);
                const auto& item = result->Record.GetResult(0);
                UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(result->GetBlobData(item).ConvertToString(), payload);
            });
        };

        env.PutBlob(disk, firstId, first);
        checkFresh(1, false);
        restart(1);
        checkFresh(1, true);
        checkPayload(firstId, first);
        env.PutBlob(disk, secondId, second);
        env.CompactVDisk(service, true);
        const auto stats = checkFresh(0, true);
        ui64 sstItems = 0;
        for (const auto& sst : stats->Record.statistic().logoblobs().slice().levels()) {
            sstItems += sst.items();
        }
        UNIT_ASSERT_VALUES_EQUAL(sstItems, 2u);
        const TString third = "replayed from the B+ tree run";
        const TLogoBlobID thirdId(1000, 1, 3, 0, third.size(), 0, 1);
        env.PutBlob(disk, thirdId, third);
        restart(0);
        checkFresh(1, false);
        checkPayload(thirdId, third);
        checkPayload(firstId, first);
        checkPayload(secondId, second);
    }

    Y_UNIT_TEST(Simple) {
        return;

        TEnvironmentSetup env({
            .NodeCount = 8,
            .VDiskReplPausedAtStart = false,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));

        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);

        auto groupInfo = env.GetGroupInfo(groups.front());


        ui32 pos = 0;
        auto vDiskActorId = groupInfo->GetActorId(pos);
        auto baseConfig = env.FetchBaseConfig();
        const TVDiskID& someVDisk = groupInfo->GetVDiskId(pos);
        const auto& somePDisk = baseConfig.GetPDisk(pos);
        const auto& someVSlot = baseConfig.GetVSlot(pos);
        auto getOwnerRound = [&]() {
            return env.PDiskMockStates[{somePDisk.GetNodeId(), somePDisk.GetPDiskId()}]->GetOwnerRound(someVDisk);
        };
        auto currentRound = getOwnerRound();

        const TActorId sender = env.Runtime->AllocateEdgeActor(vDiskActorId.NodeId(), __FILE__, __LINE__);

        THttpRequestMock httpRequest;
        httpRequest.CgiParameters.InsertUnescaped("type", "restart");
        httpRequest.Path = Sprintf("/actors/vdisks/vdisk%09" PRIu32 "_%09" PRIu32, somePDisk.GetPDiskId(), someVSlot.GetVSlotId().GetVSlotId());
        NMonitoring::TMonService2HttpRequest monService2HttpRequest(nullptr, &httpRequest, nullptr, nullptr, "", nullptr);
        auto ev = NActors::MakeEventUnique<NMon::TEvHttpInfo>(monService2HttpRequest);

        auto sendPDiskEvent = [&](EPDiskMockEvents ev) {
            for (const auto& pDisk: env.PDiskActors) {
                env.Runtime->WrapInActorContext(sender, [&] () {
                    env.Runtime->Send(IEventHandle::Create(ev, 0, pDisk, sender, nullptr, 0));
                });
            }
        };
        sendPDiskEvent(EvBecomeError);
        env.Sim(TDuration::Seconds(1));

        env.Runtime->WrapInActorContext(sender, [&] () {
            env.Runtime->Send(IEventHandle::Create(vDiskActorId, sender, ev.release()));
        });
        auto res = env.WaitForEdgeActorEvent<NMon::TEvHttpInfoRes>(sender, false);
        UNIT_ASSERT_VALUES_UNEQUAL(res->Get()->Answer.find("VDisk restart request has been sent"), std::string::npos);

        env.Sim(TDuration::Seconds(10));
        sendPDiskEvent(EvBecomeNormal);
        env.Sim(TDuration::Seconds(10));

        UNIT_ASSERT_VALUES_UNEQUAL(currentRound, getOwnerRound());
    }
}

Y_UNIT_TEST_SUITE(RecoverLostDataRestart) {
    Y_UNIT_TEST(ReadOnlyRestartWithMissingPeerGuid) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        const TVDiskIdShort diskSlot(0, 0, 0);
        const TVDiskIdShort peerSlot(0, 1, 0);

        // Block the peer's GUID survey so it cannot publish its own GUID until we restart it.
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncGuid) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncGuid>()->Record;
                return record.HasInfo() || TVDiskIdShort(VDiskIDFromVDiskID(record.GetSourceVDiskID())) != peerSlot;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID disk = info->GetVDiskId(diskSlot);
        const TVDiskID peer = info->GetVDiskId(peerSlot);
        const ui32 peerNode = info->GetActorId(peerSlot).NodeId();
        ui32 nodeId, pdiskId, vslotId;
        std::tie(nodeId, pdiskId, vslotId) = DecomposeVDiskServiceId(info->GetActorId(diskSlot));
        std::optional<NSyncer::TOutcome> recovered;

        // Let the peer publish its Final GUID to the other VDisks, while keeping it unknown to the VDisk under test.
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (recipientNode == nodeId && ev->Sender.NodeId() == peerNode &&
                    (type == TEvBlobStorage::EvVSyncGuid || type == TEvBlobStorage::EvVSyncGuidResult)) {
                return false;
            }
            if (recipientNode == nodeId && type == TEvBlobStorage::EvVDiskGuidRecovered) {
                recovered.emplace(ev->Get<TEvVDiskGuidRecovered>()->Outcome);
            }
            return true;
        };
        env.RestartNode(peerNode);
        env.Sim(TDuration::Minutes(1));

        const auto readPeerGuid = [&](const TVDiskIdShort& slot) -> NKikimrBlobStorage::TEvVSyncGuidResult {
            std::unique_ptr<TEvBlobStorage::TEvVSyncGuidResult> reply = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
                info->GetActorId(slot), peer, info->GetVDiskId(slot));
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            return std::move(reply->Record);
        };
        const NKikimrBlobStorage::TSyncGuidInfo original = readPeerGuid(peerSlot).GetReadInfo();
        UNIT_ASSERT_VALUES_EQUAL(original.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Restart in read-only mode and check that recovery succeeds without storing the peer GUID.
        recovered.reset();
        env.SetVDiskReadOnly(nodeId, pdiskId, vslotId, disk, true);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(recovered);
        UNIT_ASSERT_C(recovered->Decision == NSyncer::EDecision::Good, recovered->ToString());
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Keep a publication received in read-only mode visible only through ReadInfo.
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId);
        env.Runtime->Send(IEventHandle::Create(info->GetActorId(diskSlot), edge,
            new TEvBlobStorage::TEvVSyncGuid(peer, disk, original.GetGuid(), NKikimrBlobStorage::TSyncGuidInfo::Final)), nodeId);
        env.Sim(TDuration::Seconds(1));
        const NKikimrBlobStorage::TEvVSyncGuidResult volatileReply = readPeerGuid(diskSlot);
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetReadInfo().GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetReadInfo().GetGuid(), original.GetGuid());
        UNIT_ASSERT_VALUES_EQUAL(volatileReply.GetFinalGuids().Get(info->GetOrderNumber(peerSlot)), 0);
        env.Runtime->DestroyActor(edge);

        // Restart in writable mode and check that the VDisk imports the peer GUID from the other VDisks.
        env.SetVDiskReadOnly(nodeId, pdiskId, vslotId, disk, false);
        env.Sim(TDuration::Minutes(1));
        const NKikimrBlobStorage::TSyncGuidInfo restored = readPeerGuid(diskSlot).GetReadInfo();
        UNIT_ASSERT_VALUES_EQUAL(restored.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetGuid(), original.GetGuid());

        // A publication from the peer can replace the imported Final GUID.
        const ui64 replacementGuid = original.GetGuid() + 1;
        const auto writeResult = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
            info->GetActorId(diskSlot), peer, disk, replacementGuid, NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(writeResult->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetReadInfo().GetGuid(), replacementGuid);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ForeignFinalGuidConflictsDoNotBlockRestart) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        const TVDiskIdShort diskSlot(0, 0, 0);
        const TVDiskIdShort peerSlot(0, 1, 0);

        // Block the peer's GUID survey so it cannot publish its own GUID until we restart it.
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVSyncGuid) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVSyncGuid>()->Record;
                return record.HasInfo() || TVDiskIdShort(VDiskIDFromVDiskID(record.GetSourceVDiskID())) != peerSlot;
            }
            return true;
        };
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(env.GetGroups().front());
        const TVDiskID peer = info->GetVDiskId(peerSlot);
        const ui32 nodeId = info->GetActorId(diskSlot).NodeId();
        const ui32 peerNode = info->GetActorId(peerSlot).NodeId();
        const ui32 peerOrder = info->GetOrderNumber(peerSlot);
        ui64 originalGuid = 0;
        ui32 surveyRepliesWithPeerGuid = 0;
        std::optional<NSyncer::TOutcome> recovered;

        // Let the peer publish its Final GUID to the other VDisks, while keeping it unknown to the VDisk under test.
        env.Runtime->FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (recipientNode == nodeId && ev->Sender.NodeId() == peerNode &&
                    (type == TEvBlobStorage::EvVSyncGuid || type == TEvBlobStorage::EvVSyncGuidResult)) {
                return false;
            }
            if (recipientNode != nodeId || !originalGuid || recovered) {
                return true;
            }
            switch (type) {
                case TEvBlobStorage::EvVSyncGuidResult: {
                    NKikimrBlobStorage::TEvVSyncGuidResult& record = ev->Get<TEvBlobStorage::TEvVSyncGuidResult>()->Record;
                    if (record.GetStatus() != NKikimrProto::OK || !record.HasReadInfo()) {
                        break;
                    }
                    google::protobuf::RepeatedField<ui64>& guids = *record.MutableFinalGuids();
                    UNIT_ASSERT_VALUES_EQUAL(guids.size(), info->GetTotalVDisksNum());
                    if (guids.Get(peerOrder) == originalGuid && ++surveyRepliesWithPeerGuid == 1) {
                        guids.Set(peerOrder, originalGuid + 1);
                    }
                    break;
                }
                case TEvBlobStorage::EvVDiskGuidRecovered:
                    recovered.emplace(ev->Get<TEvVDiskGuidRecovered>()->Outcome);
                    break;
            }
            return true;
        };
        env.RestartNode(peerNode);
        env.Sim(TDuration::Minutes(1));

        const auto readPeerGuid = [&](const TVDiskIdShort& slot) -> NKikimrBlobStorage::TSyncGuidInfo {
            const auto reply = env.SyncQuery<TEvBlobStorage::TEvVSyncGuidResult, TEvBlobStorage::TEvVSyncGuid>(
                info->GetActorId(slot), peer, info->GetVDiskId(slot));
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(reply->Record.HasReadInfo());
            return reply->Record.GetReadInfo();
        };
        const NKikimrBlobStorage::TSyncGuidInfo original = readPeerGuid(peerSlot);
        UNIT_ASSERT_VALUES_EQUAL(original.GetState(), NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);

        // Restart with conflicting survey replies and verify that the disputed entry stays empty.
        originalGuid = original.GetGuid();
        env.RestartNode(nodeId);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT_C(surveyRepliesWithPeerGuid >= 2, "Expected two conflicting GUID survey replies");
        UNIT_ASSERT(recovered);
        UNIT_ASSERT_C(recovered->Decision == NSyncer::EDecision::Good, recovered->ToString());
        UNIT_ASSERT_VALUES_EQUAL(readPeerGuid(diskSlot).GetState(), NKikimrBlobStorage::TSyncGuidInfo::Empty);
        env.Runtime->FilterFunction = {};
    }
}
