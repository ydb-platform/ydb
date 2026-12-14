#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_ut_http_request.h>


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
        auto ev = std::make_unique<NMon::TEvHttpInfo>(monService2HttpRequest);

        auto sendPDiskEvent = [&](EPDiskMockEvents ev) {
            for (const auto& pDisk: env.PDiskActors) {
                env.Runtime->WrapInActorContext(sender, [&] () {
                    env.Runtime->Send(new IEventHandle(ev, 0, pDisk, sender, nullptr, 0));
                });
            }
        };
        sendPDiskEvent(EvBecomeError);
        env.Sim(TDuration::Seconds(1));

        env.Runtime->WrapInActorContext(sender, [&] () {
            env.Runtime->Send(new IEventHandle(vDiskActorId, sender, ev.release()));
        });
        auto res = env.WaitForEdgeActorEvent<NMon::TEvHttpInfoRes>(sender, false);
        UNIT_ASSERT_VALUES_UNEQUAL(res->Get()->Answer.find("VDisk restart request has been sent"), std::string::npos);

        env.Sim(TDuration::Seconds(10));
        sendPDiskEvent(EvBecomeNormal);
        env.Sim(TDuration::Seconds(10));

        UNIT_ASSERT_VALUES_UNEQUAL(currentRound, getOwnerRound());
    }
}
