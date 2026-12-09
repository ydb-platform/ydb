#include "ut/ut_utils.h"
#include <ydb/library/testlib/helpers.h>
#include <ydb/core/mon/ut_utils/ut_utils.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/helpers/selfping_actor.h>
#include <library/cpp/http/misc/httpcodes.h>
#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_reader.h>
#include <util/stream/null.h>
#include <util/string/join.h>
#include <ydb/core/viewer/protos/viewer.pb.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include "viewer_tabletinfo.h"
#include "viewer_vdiskinfo.h"
#include "viewer_pdiskinfo.h"
#include "query_autocomplete_helper.h"
#include "storage_groups.h"

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/testlib/tenant_runtime.h>

#include <ydb/public/lib/deprecated/kicli/kicli.h>

#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/library/actors/core/interconnect.h>
#include <util/string/builder.h>
#include <regex>

using namespace NKikimr;
using namespace NViewer;
using namespace NKikimrWhiteboard;

using namespace NSchemeShard;
using namespace Tests;
using namespace NMonitoring;
using namespace NMonitoring::NTests;
using namespace NKikimr::NViewerTests;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

#ifdef NDEBUG
#define Ctest Cnull
#else
#define Ctest Cerr
#endif

#ifdef address_sanitizer_enabled
#define SANITIZER_TYPE address
#endif
#ifdef memory_sanitizer_enabled
#define SANITIZER_TYPE memory
#endif
#ifdef thread_sanitizer_enabled
#define SANITIZER_TYPE thread
#endif

using duration_nano_t = std::chrono::duration<ui64, std::nano>;
using duration_t = std::chrono::duration<double>;

duration_t GetBasePerformance() {
    duration_nano_t accm{};
    for (int i = 0; i < 1000000; ++i) {
        accm += duration_nano_t(NActors::MeasureTaskDurationNs());
    }
    return std::chrono::duration_cast<duration_t>(accm);
}

double BASE_PERF = GetBasePerformance().count();

Y_UNIT_TEST_SUITE(Viewer) {
    Y_UNIT_TEST(ParsePDiskId) {
        const struct {
            TStringBuf PDiskIdParam;
            TStringBuf NodeIdParam;
            ui32 NodeId;
            ui32 PDiskId;
        } cases[] = {
            {"2-3", "", 2, 3},
            {"3", "2", 2, 3},
            {"2-3", "4", 2, 3},
            {"2-3", "invalid", 2, 3},
            {"002-003", "", 2, 3},
            {"4294967295-4294967295", "", Max<ui32>(), Max<ui32>()},
            {"4294967295", "4294967295", Max<ui32>(), Max<ui32>()},
        };
        for (const auto& test : cases) {
            ui32 nodeId = 0;
            ui32 pdiskId = 0;
            UNIT_ASSERT_C(TryParsePDiskId(test.PDiskIdParam, test.NodeIdParam, nodeId, pdiskId),
                TStringBuilder() << "pdisk_id=" << test.PDiskIdParam << " node_id=" << test.NodeIdParam);
            UNIT_ASSERT_VALUES_EQUAL(nodeId, test.NodeId);
            UNIT_ASSERT_VALUES_EQUAL(pdiskId, test.PDiskId);
        }
    }

    Y_UNIT_TEST(ParsePDiskIdInvalid) {
        const std::pair<TStringBuf, TStringBuf> cases[] = {
            {"", ""},
            {"", "1"},
            {"-", "1"},
            {"--", "1"},
            {"-1", "1"},
            {"1-", "1"},
            {"1--2", "1"},
            {"1-2-", "1"},
            {"1-2-3", "1"},
            {"0-1", "1"},
            {"1-0", "1"},
            {"invalid-1", "1"},
            {"1-invalid", "1"},
            {"4294967296-1", "1"},
            {"1-4294967296", "1"},
            {"1", ""},
            {"0", "1"},
            {"1", "0"},
            {"1", "-1"},
            {"invalid", "1"},
            {"1", "invalid"},
            {"4294967296", "1"},
            {"1", "4294967296"},
            {"1 ", "2"},
            {"1", " 2"},
        };
        for (const auto& [pdiskIdParam, nodeIdParam] : cases) {
            ui32 nodeId = 17;
            ui32 pdiskId = 19;
            UNIT_ASSERT_C(!TryParsePDiskId(pdiskIdParam, nodeIdParam, nodeId, pdiskId),
                TStringBuilder() << "pdisk_id=" << pdiskIdParam << " node_id=" << nodeIdParam);
            UNIT_ASSERT_VALUES_EQUAL(nodeId, 17);
            UNIT_ASSERT_VALUES_EQUAL(pdiskId, 19);
        }
    }

    Y_UNIT_TEST_TWIN(BlockParityGroupStates, block82) {
        const auto erasure = block82 ? TErasureType::Erasure8Plus2Block : TErasureType::Erasure4Plus2Block;
        const ui32 disks = TBlobStorageGroupType(erasure).BlobSubgroupSize();
        const NKikimrViewer::EFlag flags[] = {NKikimrViewer::Green, NKikimrViewer::Yellow,
            NKikimrViewer::Orange, NKikimrViewer::Red};
        for (bool missing : {false, true}) {
            for (ui32 failed = 0; failed <= 3; ++failed) {
                TStorageGroups::TGroup group;
                group.ErasureSpecies = erasure;
                NKikimrWhiteboard::TBSGroupStateInfo info;
                info.SetErasureSpecies(TErasureType::ErasureSpeciesName(erasure));
                std::vector<NKikimrWhiteboard::TVDiskStateInfo> states(disks);
                NKikimrWhiteboard::TPDiskStateInfo pdisk;
                pdisk.SetState(NKikimrBlobStorage::TPDiskState::Normal);
                TMap<NKikimrBlobStorage::TVDiskID, const NKikimrWhiteboard::TVDiskStateInfo&> vdisks;
                TMap<std::pair<ui32, ui32>, const NKikimrWhiteboard::TPDiskStateInfo&> pdisks;
                for (ui32 i = 0; i < disks; ++i) {
                    const bool bad = i >= disks - failed;
                    auto& disk = group.VDisks.emplace_back();
                    disk.VDiskId = TVDiskID(0, 1, 0, i, 0);
                    disk.Present = !(bad && missing);
                    if (disk.Present) {
                        disk.VDiskStatus = bad ? NKikimrBlobStorage::ERROR : NKikimrBlobStorage::READY;
                    }
                    auto* id = info.AddVDiskIds();
                    VDiskIDFromVDiskID(disk.VDiskId, id);
                    if (disk.Present) {
                        auto& state = states[i];
                        state.SetNodeId(i + 1);
                        state.SetPDiskId(1);
                        state.SetVDiskState(bad ? NKikimrWhiteboard::LocalRecoveryError : NKikimrWhiteboard::OK);
                        state.SetReplicated(true);
                        vdisks.emplace(*id, state);
                        pdisks.emplace(std::make_pair(i + 1, 1), pdisk);
                    }
                }
                group.CalcState();
                const auto legacy = GetBSGroupOverallStateWithoutLatency(info, vdisks, pdisks);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(legacy.Overall), static_cast<int>(flags[failed]));
                UNIT_ASSERT_VALUES_EQUAL(legacy.MissingDisks, failed);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(group.Overall), static_cast<int>(flags[failed]));
                UNIT_ASSERT_VALUES_EQUAL(group.State, failed ? TStringBuilder() << (failed == 3 ? "dead:" : "degraded:") << failed : TString("ok"));
                UNIT_ASSERT_VALUES_EQUAL(group.StateSortKey, failed == 3 ? 100 : failed ? 50 + failed : 0);
            }
        }
    }

    Y_UNIT_TEST(TabletMerging) {
        THPTimer timer;
        Cerr << "BASE_PERF = " << BASE_PERF << Endl;
        {
            TMap<ui32, TString> nodesBlob;
            timer.Reset();
            for (ui32 nodeId = 1; nodeId <= 1000; ++nodeId) {
                NKikimrWhiteboard::TEvTabletStateResponse nodeData;
                nodeData.MutableTabletStateInfo()->Reserve(10000);
                for (ui32 tabletId = 1; tabletId <= 10000; ++tabletId) {
                    NKikimrWhiteboard::TTabletStateInfo* tabletData = nodeData.AddTabletStateInfo();
                    tabletData->SetTabletId(tabletId);
                    tabletData->SetLeader(true);
                    tabletData->SetGeneration(13);
                    tabletData->SetChangeTime(TInstant::Now().MilliSeconds());
                    tabletData->MutableTenantId()->SetSchemeShard(8);
                    tabletData->MutableTenantId()->SetPathId(14);
                    tabletData->MutableChannelGroupIDs()->Add(9);
                    tabletData->MutableChannelGroupIDs()->Add(10);
                    tabletData->MutableChannelGroupIDs()->Add(11);
                }
                nodesBlob[nodeId] = nodeData.SerializeAsString();
            }
            Ctest << "Build = " << timer.Passed() << Endl;
            timer.Reset();
            TMap<ui32, NKikimrWhiteboard::TEvTabletStateResponse> nodesData;
            for (const auto& [nodeId, nodeBlob] : nodesBlob) {
                NKikimrWhiteboard::TEvTabletStateResponse nodeData;
                bool res = nodeData.ParseFromString(nodesBlob[nodeId]);
                Y_UNUSED(res);
                nodesData[nodeId] = std::move(nodeData);
            }
            NKikimrWhiteboard::TEvTabletStateResponse result;
            MergeWhiteboardResponses(result, nodesData);
            Ctest << "Merge = " << timer.Passed() << Endl;
            UNIT_ASSERT_LT(timer.Passed(), 8 * BASE_PERF);
            UNIT_ASSERT_VALUES_EQUAL(result.TabletStateInfoSize(), 10000);
            timer.Reset();
        }
        Ctest << "Destroy = " << timer.Passed() << Endl;
    }

    Y_UNIT_TEST(TabletMergingPacked) {
        THPTimer timer;
        {
            TMap<ui32, TString> nodesBlob;
            timer.Reset();
            for (ui32 nodeId = 1; nodeId <= 1000; ++nodeId) {
                THolder<TEvWhiteboard::TEvTabletStateResponse> nodeData = MakeHolder<TEvWhiteboard::TEvTabletStateResponse>();
                auto* tabletData = nodeData->AllocatePackedResponse(10000);
                for (ui32 tabletId = 1; tabletId <= 10000; ++tabletId) {
                    tabletData->TabletId = tabletId;
                    tabletData->FollowerId = 0;
                    tabletData->Generation = 13;
                    tabletData->Type = NKikimrTabletBase::TTabletTypes::TxProxy;
                    tabletData->State = NKikimrWhiteboard::TTabletStateInfo::Restored;
                    //tabletData->SetChangeTime(TInstant::Now().MilliSeconds());
                    ++tabletData;
                }
                nodesBlob[nodeId] = nodeData->Record.SerializeAsString();
            }
            Ctest << "Build = " << timer.Passed() << Endl;
            TMap<ui32, NKikimrWhiteboard::TEvTabletStateResponse> nodesData;
            for (const auto& [nodeId, nodeBlob] : nodesBlob) {
                NKikimrWhiteboard::TEvTabletStateResponse nodeData;
                bool res = nodeData.ParseFromString(nodesBlob[nodeId]);
                Y_UNUSED(res);
                nodesData[nodeId] = std::move(nodeData);
            }
            NKikimrWhiteboard::TEvTabletStateResponse result;
            MergeWhiteboardResponses(result, nodesData);
            Ctest << "Merge = " << timer.Passed() << Endl;
            UNIT_ASSERT_LT(timer.Passed(), 3 * BASE_PERF);
            UNIT_ASSERT_VALUES_EQUAL(result.TabletStateInfoSize(), 10000);
            timer.Reset();
        }
        Ctest << "Destroy = " << timer.Passed() << Endl;
    }

    Y_UNIT_TEST(VDiskMerging) {
        TMap<ui32, NKikimrWhiteboard::TEvVDiskStateResponse> nodesData;
        for (ui32 nodeId = 1; nodeId <= 1000; ++nodeId) {
            NKikimrWhiteboard::TEvVDiskStateResponse& nodeData = nodesData[nodeId];
            nodeData.MutableVDiskStateInfo()->Reserve(10);
            for (ui32 vDiskId = 1; vDiskId <= 1000; ++vDiskId) {
                NKikimrWhiteboard::TVDiskStateInfo* vDiskData = nodeData.AddVDiskStateInfo();
                vDiskData->MutableVDiskId()->SetDomain(vDiskId);
                vDiskData->MutableVDiskId()->SetGroupGeneration(vDiskId);
                vDiskData->MutableVDiskId()->SetGroupID(vDiskId);
                vDiskData->MutableVDiskId()->SetRing(vDiskId);
                vDiskData->MutableVDiskId()->SetVDisk(vDiskId);
                vDiskData->SetAllocatedSize(10);
                vDiskData->SetChangeTime(TInstant::Now().MilliSeconds());
            }
        }
        Ctest << "Data has built" << Endl;
        THPTimer timer;
        NKikimrWhiteboard::TEvVDiskStateResponse result;
        MergeWhiteboardResponses(result, nodesData);
        Ctest << "Merge = " << timer.Passed() << Endl;
        UNIT_ASSERT_LT(timer.Passed(), 10 * BASE_PERF);
        UNIT_ASSERT_VALUES_EQUAL(result.VDiskStateInfoSize(), 1000);
        Ctest << "Data has merged" << Endl;
    }

    Y_UNIT_TEST(PDiskMerging) {
        TMap<ui32, NKikimrWhiteboard::TEvPDiskStateResponse> nodesData;
        for (ui32 nodeId = 1; nodeId <= 1000; ++nodeId) {
            NKikimrWhiteboard::TEvPDiskStateResponse& nodeData = nodesData[nodeId];
            nodeData.MutablePDiskStateInfo()->Reserve(10);
            for (ui32 pDiskId = 1; pDiskId <= 100; ++pDiskId) {
                NKikimrWhiteboard::TPDiskStateInfo* pDiskData = nodeData.AddPDiskStateInfo();
                pDiskData->SetPDiskId(pDiskId);
                pDiskData->SetAvailableSize(100);
                pDiskData->SetChangeTime(TInstant::Now().MilliSeconds());
            }
        }
        Ctest << "Data has built" << Endl;
        THPTimer timer;
        NKikimrWhiteboard::TEvPDiskStateResponse result;
        MergeWhiteboardResponses(result, nodesData);
        Ctest << "Merge = " << timer.Passed() << Endl;
        UNIT_ASSERT_LT(timer.Passed(), 10 * BASE_PERF);
        UNIT_ASSERT_VALUES_EQUAL(result.PDiskStateInfoSize(), 100000);
        Ctest << "Data has merged" << Endl;
    }

    class TMonPage: public IMonPage {
    public:
        TMonPage(const TString &path, const TString &title)
            : IMonPage(path, title)
        {
        }

        void Output(IMonHttpRequest&) override {
        }
    };

    void ChangeListNodes(TEvInterconnect::TEvNodesInfo::TPtr* ev, int nodesTotal) {
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>((*ev)->Get()->Nodes);

        auto sample = *nodes->begin();
        nodes->clear();

        for (int nodeId = 0; nodeId < nodesTotal; nodeId++) {
            nodes->emplace_back(sample);
        }

        auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
            new IEventHandle((*ev)->Recipient, (*ev)->Sender, new TEvInterconnect::TEvNodesInfo(nodes))
        );
        ev->Swap(newEv);
    }

    void SetNodesLocation(TEvInterconnect::TEvNodesInfo::TPtr* ev, const TString& dataCenter) {
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>((*ev)->Get()->Nodes);
        for (auto& nodeInfo : *nodes) {
            NActorsInterconnect::TNodeLocation location;
            location.SetDataCenter(dataCenter);
            location.SetRack("rack-1");
            location.SetUnit("1");
            nodeInfo.Location = TNodeLocation(location);
        }
        auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
            new IEventHandle((*ev)->Recipient, (*ev)->Sender, new TEvInterconnect::TEvNodesInfo(nodes))
        );
        ev->Swap(newEv);
    }

    void AddSysViewPDisk(NSysView::TEvSysView::TEvGetPDisksResponse::TPtr* ev, ui32 nodeId, ui32 pdiskId) {
        auto* entry = (*ev)->Get()->Record.AddEntries();
        entry->MutableKey()->SetNodeId(nodeId);
        entry->MutableKey()->SetPDiskId(pdiskId);
        entry->MutableInfo()->SetPath(Sprintf("/dev/pdisk-%u-%u", nodeId, pdiskId));
        entry->MutableInfo()->SetGuid(nodeId * 100 + pdiskId);
        entry->MutableInfo()->SetTotalSize(1024);
        entry->MutableInfo()->SetAvailableSize(512);
        entry->MutableInfo()->SetExpectedSlotCount(1);
        entry->MutableInfo()->SetStatusV2("ACTIVE");
    }

    void ChangeTabletStateResponse(TEvWhiteboard::TEvTabletStateResponse::TPtr* ev, int tabletsTotal, int& tabletId, int& nodeId) {
        ui64* cookie = const_cast<ui64*>(&(ev->Get()->Cookie));
        *cookie = nodeId;

        auto& record = (*ev)->Get()->Record;
        record.clear_tabletstateinfo();

        for (int i = 0; i < tabletsTotal; i++) {
            auto tablet = record.add_tabletstateinfo();
            tablet->set_tabletid(tabletId++);
            tablet->set_type(NKikimrTabletBase::TTabletTypes::Mediator);
            tablet->set_nodeid(nodeId);
            tablet->set_generation(2);
        }

        nodeId++;
    }

    void ChangeVDiskStateResponse(TEvWhiteboard::TEvVDiskStateResponse::TPtr* ev, NKikimrWhiteboard::EFlag diskSpace, ui64 used, ui64 limit) {
        auto& pbRecord = (*ev)->Get()->Record;
        auto state = pbRecord.add_vdiskstateinfo();
        state->mutable_vdiskid()->set_vdisk(0);
        state->mutable_vdiskid()->set_groupid(0);
        state->mutable_vdiskid()->set_groupgeneration(1);
        state->set_diskspace(diskSpace);
        state->set_vdiskstate(NKikimrWhiteboard::EVDiskState::OK);
        state->set_nodeid(0);
        state->set_allocatedsize(used);
        state->set_availablesize(limit - used);
    }

    void ChangeDescribeSchemeResult(TEvSchemeShard::TEvDescribeSchemeResult::TPtr* ev, int tabletsTotal) {
        auto record = (*ev)->Get()->MutableRecord();
        auto params = record->mutable_pathdescription()->mutable_domaindescription()->mutable_processingparams();

        params->clear_mediators();
        for (int tabletId = 0; tabletId < tabletsTotal; tabletId++) {
            params->add_mediators(tabletId);
        }
    }

    Y_UNIT_TEST(Cluster10000Tablets)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("tablets", "true");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/cluster", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        int tabletIdCount = 1;
        int nodeIdCount = 1;
        const int nodesTotal = 100;
        const int tabletsTotal = 100;
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    ChangeListNodes(x, nodesTotal);
                    break;
                }
                case TEvWhiteboard::EvTabletStateResponse: {
                    auto *x = reinterpret_cast<TEvWhiteboard::TEvTabletStateResponse::TPtr*>(&ev);
                    ChangeTabletStateResponse(x, tabletsTotal, tabletIdCount, nodeIdCount);
                    break;
                }
                case NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult: {
                    auto *x = reinterpret_cast<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr*>(&ev);
                    ChangeDescribeSchemeResult(x, nodesTotal * tabletsTotal);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        THPTimer timer;

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        Ctest << "Request timer = " << timer.Passed() << Endl;
        Ctest << "BASE_PERF = " << BASE_PERF << Endl;
        UNIT_ASSERT_LT(timer.Passed(), BASE_PERF);

    }

    Y_UNIT_TEST(TenantInfo5kkTablets)
    {
        const int nodesTotal = 5;
        const int tabletsTotal = 1000000;

        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(nodesTotal)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("path", "/Root");
        httpReq.CgiParameters.emplace("tablets", "true");
        httpReq.CgiParameters.emplace("storage", "true");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/tenantinfo", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        int tabletIdCount = 1;
        int nodeIdCount = 1;
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            switch (ev->GetTypeRewrite()) {
                case NConsole::TEvConsole::EvListTenantsResponse: {
                    auto *x = reinterpret_cast<NConsole::TEvConsole::TEvListTenantsResponse::TPtr*>(&ev);
                    Ydb::Cms::ListDatabasesResult listTenantsResult;
                    (*x)->Get()->Record.GetResponse().operation().result().UnpackTo(&listTenantsResult);
                    listTenantsResult.Addpaths("/Root");
                    (*x)->Get()->Record.MutableResponse()->mutable_operation()->mutable_result()->PackFrom(listTenantsResult);
                    break;
                }
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    auto &domain = (*x)->Get()->Request->ResultSet.begin()->DomainInfo;

                    // Event can be generated by workload manager, it is ok for not found response without domain
                    if (domain) {
                        domain->Params.SetHive(1);
                    }
                    break;
                }
                case TEvHive::EvResponseHiveDomainStats: {
                    auto *x = reinterpret_cast<TEvHive::TEvResponseHiveDomainStats::TPtr*>(&ev);
                    auto &record = (*x)->Get()->Record;
                    auto *domainStats = record.AddDomainStats();
                    for (int i = 1; i <= nodesTotal; i++) {
                        domainStats->AddNodeIds(i);
                    }
                    domainStats->SetShardId(NKikimr::Tests::SchemeRoot);
                    domainStats->SetPathId(1);
                    break;
                }
                case TEvWhiteboard::EvTabletStateResponse: {
                    auto *x = reinterpret_cast<TEvWhiteboard::TEvTabletStateResponse::TPtr*>(&ev);
                    ChangeTabletStateResponse(x, tabletsTotal, tabletIdCount, nodeIdCount);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        THPTimer timer;

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        Ctest << "Request timer = " << timer.Passed() << Endl;
        Ctest << "BASE_PERF = " << BASE_PERF << Endl;

#ifndef SANITIZER_TYPE
#if !defined(NDEBUG) || defined(_hardening_enabled_)
        UNIT_ASSERT_VALUES_EQUAL_C(timer.Passed() < 30 * BASE_PERF, true, "timer = " << timer.Passed() << ", limit = " << 30 * BASE_PERF);
#else
        UNIT_ASSERT_VALUES_EQUAL_C(timer.Passed() < 15 * BASE_PERF, true, "timer = " << timer.Passed() << ", limit = " << 15 * BASE_PERF);
#endif
#endif
    }


    IActor* CreateFakeTicketParser(const TTicketParserSettings&) {
        return new TFakeTicketParserActor({"group_name"});
    }

    struct TPostQueryArguments {
        TString Query;
        TString Action;
        TString TransactionMode;
        TString Schema;
        TString Base64;
    };

    NJson::TJsonValue PostQuery(TKeepAliveHttpClient& httpClient, TPostQueryArguments args) {
        NJson::TJsonValue jsonRequest;
        jsonRequest["database"] = "/Root";
        jsonRequest["syntax"] = "yql_v1";
        jsonRequest["stats"] = "none";
        if (args.Query) {
            jsonRequest["query"] = args.Query;
        }
        if (args.Action) {
            jsonRequest["action"] = args.Action;
        }
        if (args.TransactionMode) {
            jsonRequest["transaction_mode"] = args.TransactionMode;
        }
        if (args.Schema) {
            jsonRequest["schema"] = args.Schema;
        }
        if (args.Base64) {
            jsonRequest["base64"] = args.Base64;
        }
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/query?timeout=600000", NJson::WriteJson(jsonRequest, false), &responseStream, headers);
        UNIT_ASSERT_EQUAL(statusCode, HTTP_OK);
        return NJson::ReadJsonTree(&responseStream, /* throwOnError = */ true);
    }

    void GrantConnect(TClient& client) {
        client.CreateUser("/Root", "username", "password");
        client.GrantConnect("username");

        const auto alterAttrsStatus = client.AlterUserAttributes("/", "Root", {
            { "folder_id", "test_folder_id" },
            { "database_id", "test_database_id" },
        });
        UNIT_ASSERT_EQUAL(alterAttrsStatus, NMsgBusProxy::MSTATUS_OK);
    }

    NJson::TJsonValue SendQuery(const TString& query, const TString& schema, const bool base64) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        client.InitRootScheme();
        GrantConnect(client);
        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        //Scheme operations cannot be executed inside transaction
        auto response = PostQuery(httpClient, {
            .Query = query,
            .Action = "execute-query",
            .TransactionMode = "serializable-read-write",
            .Schema = schema,
            .Base64 = base64 ? "true" : "false",
        });
        return response;
    }

    void QueryTest(const TString& query, const bool base64, const TString& reply) {
        NJson::TJsonValue result = SendQuery(query, "classic", base64);
        UNIT_ASSERT_VALUES_EQUAL_C(result["result"][0]["column0"].GetString(), reply, NJson::WriteJson(result, false));

        result = SendQuery(query, "ydb", base64);
        UNIT_ASSERT_VALUES_EQUAL_C(result["result"][0]["column0"].GetString(), reply, NJson::WriteJson(result, false));

        result = SendQuery(query, "modern", base64);
        UNIT_ASSERT_VALUES_EQUAL_C(result["result"][0][0].GetString(), reply, NJson::WriteJson(result, false));

        result = SendQuery(query, "multi", base64);
        UNIT_ASSERT_VALUES_EQUAL_C(result["result"][0]["rows"][0][0].GetString(), reply, NJson::WriteJson(result, false));
    }

    Y_UNIT_TEST(SelectStringWithBase64Encoding)
    {
        QueryTest("select \"Hello\"", true, "SGVsbG8=");
    }

    Y_UNIT_TEST(SelectStringWithNoBase64Encoding)
    {
        QueryTest("select \"Hello\"", false, "Hello");
    }

    void StorageSpaceTest(const TString& withValue, const NKikimrWhiteboard::EFlag diskSpace, const ui64 used, const ui64 limit, const bool isExpectingGroup) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true);
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("with", withValue);
        httpReq.CgiParameters.emplace("version", "v2");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/storage", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                auto *x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                ChangeVDiskStateResponse(x, diskSpace, used, limit);
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().contains("StorageGroups"), isExpectingGroup);
    }

    Y_UNIT_TEST(StorageGroupOutputWithoutFilterNoDepends)
    {
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Green, 10, 100, true);
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Red, 90, 100, true);
    }

    Y_UNIT_TEST(StorageGroupOutputWithSpaceCheckDependsOnVDiskSpaceStatus)
    {
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 10, 100, false);
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Red, 10, 100, true);
    }

    Y_UNIT_TEST(StorageGroupOutputWithSpaceCheckDependsOnUsage)
    {
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 70, 100, false);
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 80, 100, true);
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 90, 100, true);
    }

    Y_UNIT_TEST(StorageGroupUsageWithExpectedSlotSize)
    {
        // The test checks that ExpectedSlotSize takes precedence over EnforcedDynamicSlotSize
        // and TotalSize / ExpectedSlotCount when calculating the slot size

        TStorageGroups::TGroup group;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 25;
        vdisk.AvailableSize = 900;

        TStorageGroups::TPDisk pdisk;
        pdisk.ExpectedSlotSize = 100;
        pdisk.EnforcedDynamicSlotSize = 1000;
        pdisk.TotalSize = 10000;
        pdisk.AvailableSize = 9000;
        pdisk.ExpectedSlotCount = 10;

        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetSlotTotalSize(), 100);

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 75);
    }

    const TPathId SHARED_DOMAIN_KEY = {7000000000, 1};
    const TPathId SERVERLESS_DOMAIN_KEY = {7000000000, 2};
    const TPathId SERVERLESS_TABLE = {7000000001, 2};

    void ChangeNavigateKeySetResultServerless(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr* ev,
                                              TTestActorRuntime& runtime) {
        TSchemeCacheNavigate::TEntry& entry((*ev)->Get()->Request->ResultSet.front());
        TString path = CanonizePath(entry.Path);
        if (path == "/Root/serverless" || entry.TableId.PathId == SERVERLESS_DOMAIN_KEY) {
            entry.Status = TSchemeCacheNavigate::EStatus::Ok;
            entry.Kind = TSchemeCacheNavigate::EKind::KindExtSubdomain;
            entry.DomainInfo = MakeIntrusive<TDomainInfo>(SERVERLESS_DOMAIN_KEY, SHARED_DOMAIN_KEY);
            entry.Path = {"Root", "serverless"};
        } else if (path == "/Root/shared" || entry.TableId.PathId == SHARED_DOMAIN_KEY) {
            entry.Status = TSchemeCacheNavigate::EStatus::Ok;
            entry.Kind = TSchemeCacheNavigate::EKind::KindExtSubdomain;
            entry.DomainInfo = MakeIntrusive<TDomainInfo>(SHARED_DOMAIN_KEY, SHARED_DOMAIN_KEY);
            entry.Path = {"Root", "shared"};
            auto domains = runtime.GetAppData().DomainsInfo;
            entry.DomainInfo->Params.SetHive(domains->GetHive());
        } else if (path == "/Root/serverless/users" || entry.TableId.PathId == SERVERLESS_TABLE) {
            entry.Status = TSchemeCacheNavigate::EStatus::Ok;
            entry.Kind = TSchemeCacheNavigate::EKind::KindTable;
            entry.DomainInfo = MakeIntrusive<TDomainInfo>(SERVERLESS_DOMAIN_KEY, SHARED_DOMAIN_KEY);
            entry.Path = {"Root", "serverless", "users"};
            auto dirEntryInfo = MakeIntrusive<TSchemeCacheNavigate::TDirEntryInfo>();
            dirEntryInfo->Info.SetSchemeshardId(SERVERLESS_TABLE.OwnerId);
            dirEntryInfo->Info.SetPathId(SERVERLESS_TABLE.LocalPathId);
            entry.Self = dirEntryInfo;
        }
    }

    void ChangeBoardInfoServerless(TEvStateStorage::TEvBoardInfo::TPtr* ev,
                                   const std::vector<size_t>& sharedDynNodes = {},
                                   const std::vector<size_t>& exclusiveDynNodes = {}) {
        auto *record = (*ev)->Get();
        using EStatus = TEvStateStorage::TEvBoardInfo::EStatus;
        if (record->Path == "gpc+/Root/serverless" && !exclusiveDynNodes.empty()) {
            const_cast<EStatus&>(record->Status) = EStatus::Ok;
            for (auto exclusiveDynNodeId : exclusiveDynNodes) {
                TActorId actorOnExclusiveDynNode = TActorId(exclusiveDynNodeId, 0, 0, 0);
                record->InfoEntries[actorOnExclusiveDynNode] = {};
            }
        } else if (record->Path == "gpc+/Root/shared" && !sharedDynNodes.empty()) {
            const_cast<EStatus&>(record->Status) = EStatus::Ok;
            for (auto sharedDynNodeId : sharedDynNodes) {
                TActorId actorOnSharedDynNode = TActorId(sharedDynNodeId, 0, 0, 0);
                record->InfoEntries[actorOnSharedDynNode] = {};
            }
        }
    }

    void ChangeResponseHiveNodeStatsServerless(TEvHive::TEvResponseHiveNodeStats::TPtr* ev,
                                               size_t sharedDynNode = 0,
                                               size_t exclusiveDynNode = 0,
                                               size_t exclusiveDynNodeWithTablet = 0) {
        auto &record = (*ev)->Get()->Record;
        if (sharedDynNode) {
            auto *sharedNodeStats = record.MutableNodeStats()->Add();
            sharedNodeStats->SetNodeId(sharedDynNode);
            sharedNodeStats->MutableNodeDomain()->SetSchemeShard(SHARED_DOMAIN_KEY.OwnerId);
            sharedNodeStats->MutableNodeDomain()->SetPathId(SHARED_DOMAIN_KEY.LocalPathId);
        }

        if (exclusiveDynNode) {
            auto *exclusiveNodeStats = record.MutableNodeStats()->Add();
            exclusiveNodeStats->SetNodeId(exclusiveDynNode);
            exclusiveNodeStats->MutableNodeDomain()->SetSchemeShard(SERVERLESS_DOMAIN_KEY.OwnerId);
            exclusiveNodeStats->MutableNodeDomain()->SetPathId(SERVERLESS_DOMAIN_KEY.LocalPathId);
        }

        if (exclusiveDynNodeWithTablet) {
            auto *exclusiveDynNodeWithTabletStats = record.MutableNodeStats()->Add();
            exclusiveDynNodeWithTabletStats->SetNodeId(exclusiveDynNodeWithTablet);
            exclusiveDynNodeWithTabletStats->MutableNodeDomain()->SetSchemeShard(SERVERLESS_DOMAIN_KEY.OwnerId);
            exclusiveDynNodeWithTabletStats->MutableNodeDomain()->SetPathId(SERVERLESS_DOMAIN_KEY.LocalPathId);

            auto *stateStats = exclusiveDynNodeWithTabletStats->MutableStateStats()->Add();
            stateStats->SetTabletType(NKikimrTabletBase::TTabletTypes::DataShard);
            stateStats->SetVolatileState(NKikimrHive::TABLET_VOLATILE_STATE_RUNNING);
            stateStats->SetCount(1);
        }
    }

    Y_UNIT_TEST(ServerlessNodesPage)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetDynamicNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("database", "/Root/serverless");
        httpReq.CgiParameters.emplace("tablets", "true");
        httpReq.CgiParameters.emplace("enums", "true");
        httpReq.CgiParameters.emplace("sort", "");
        httpReq.CgiParameters.emplace("direct", "1");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        //size_t staticNodeId = runtime.GetNodeId(0);
        size_t sharedDynNodeId = runtime.GetNodeId(1);
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    ChangeNavigateKeySetResultServerless(x, runtime);
                    break;
                }
                case TEvStateStorage::EvBoardInfo: {
                    auto *x = reinterpret_cast<TEvStateStorage::TEvBoardInfo::TPtr*>(&ev);
                    ChangeBoardInfoServerless(x, { sharedDynNodeId });
                    break;
                }
                case TEvHive::EvResponseHiveNodeStats: {
                    auto *x = reinterpret_cast<TEvHive::TEvResponseHiveNodeStats::TPtr*>(&ev);
                    ChangeResponseHiveNodeStatsServerless(x, sharedDynNodeId);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundNodes"), "1");
    }

    void CheckNodesStorageFilterCase(TTestActorRuntime& runtime, size_t& vslotsResponses, bool vslotsAvailable,
                                    const TString& query, const std::vector<TNodeId>& expectedNodeIds, bool expectVSlots) {
        vslotsResponses = 0;
        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.Scan(TStringBuilder() << "type=static&sort=NodeId&offload_merge=false"
            << "&use_cache=false&timeout=1000&limit=20&offset=0&with=all" << query);
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(MakeViewerID(0), sender, request.Release()));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);
        const TString context = TStringBuilder() << query << ": " << result->Answer;
        UNIT_ASSERT_C(result->Answer.StartsWith("HTTP/1.1 200"), context);
        TStringBuf headers;
        TStringBuf body;
        UNIT_ASSERT_C(TStringBuf(result->Answer).TrySplit("\r\n\r\n", headers, body), context);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(body, &json, true);
        UNIT_ASSERT_VALUES_EQUAL_C(vslotsResponses > 0, expectVSlots, context);
        bool hasVSlotsError = false;
        for (const auto& problem : json["Problems"].GetArray()) {
            hasVSlotsError |= problem.GetString() == "bsc-storage-slots-no-data";
        }
        UNIT_ASSERT_VALUES_EQUAL_C(hasVSlotsError, expectVSlots && !vslotsAvailable, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["TotalNodes"].GetString(), ToString(expectedNodeIds.size()), context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["FoundNodes"].GetString(), ToString(expectedNodeIds.size()), context);
        UNIT_ASSERT_C(!json["NeedFilter"].GetBoolean(), context);
        const auto& nodes = json["Nodes"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), expectedNodeIds.size(), context);
        for (size_t i = 0; i < nodes.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(nodes[i]["NodeId"].GetUInteger(), expectedNodeIds[i], context);
        }
    }

    void CheckNodesStorageFilter(bool vslotsAvailable) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TNodeId firstNodeId = runtime.GetNodeId(0);
        const TNodeId secondNodeId = runtime.GetNodeId(1);
        const TNodeId nodeWithoutVSlotsId = runtime.GetNodeId(2);
        size_t vslotsResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetVSlotsResponse) {
                ++vslotsResponses;
                if (!vslotsAvailable) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto* event = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearEntries();
                for (ui32 i = 0; i < 2; ++i) {
                    auto* entry = record.AddEntries();
                    entry->MutableKey()->SetNodeId(runtime.GetNodeId(i));
                    entry->MutableKey()->SetPDiskId(1);
                    entry->MutableKey()->SetVSlotId(1000);
                    auto* info = entry->MutableInfo();
                    info->SetGroupId(10 + i);
                    info->SetGroupGeneration(1);
                    info->SetFailRealm(0);
                    info->SetFailDomain(0);
                    info->SetVDisk(0);
                    info->SetAllocatedSize(100);
                    info->SetAvailableSize(900);
                    info->SetStatusV2("READY");
                    info->SetState("OK");
                }
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                record.ClearEntries();
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetBoxId(1);
                entry->MutableKey()->SetStoragePoolId(7);
                entry->MutableInfo()->SetName("test-pool");
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                record.ClearEntries();
                for (ui32 i = 0; i < 2; ++i) {
                    auto* entry = record.AddEntries();
                    entry->MutableKey()->SetGroupId(10 + i);
                    entry->MutableInfo()->SetBoxId(1);
                    entry->MutableInfo()->SetStoragePoolId(7 + i);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const std::vector<TNodeId> allNodeIds = {firstNodeId, secondNodeId, nodeWithoutVSlotsId};
        const std::vector<TNodeId> selectedNodeIds = {firstNodeId, secondNodeId};
        const std::vector<TNodeId> groupNodeIds = {firstNodeId};
        const std::pair<TString, bool> fieldCases[] = {
            {"&fields_required=NodeId,PDisks", false},
            {"&fields_required=NodeId,VDisks", true},
            {"&fields_required=NodeId,PDisks&storage=true", true},
        };
        for (const auto& [fields, expectVSlots] : fieldCases) {
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable, fields, allNodeIds, expectVSlots);
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                TStringBuilder() << fields << "&node_id=" << firstNodeId, {firstNodeId}, expectVSlots);
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                TStringBuilder() << fields << "&node_id=" << nodeWithoutVSlotsId, {nodeWithoutVSlotsId}, expectVSlots);
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                TStringBuilder() << fields << "&node_id=" << firstNodeId << ',' << secondNodeId,
                selectedNodeIds, expectVSlots);
            for (const TString& filter : {TString("&group_id=10"), TString("&pool=test-pool")}) {
                // Without VSlots, keep the explicit node filter even when group membership is unavailable.
                CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                    fields + filter, vslotsAvailable ? groupNodeIds : allNodeIds, true);
                CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                    TStringBuilder() << fields << filter << "&node_id=" << firstNodeId << ',' << secondNodeId,
                    vslotsAvailable ? groupNodeIds : selectedNodeIds, true);
            }
        }
    }

    Y_UNIT_TEST(NodesPageKeepsNodeIdFilterWithStorageDetails) {
        CheckNodesStorageFilter(true);
    }

    Y_UNIT_TEST(NodesPageKeepsNodeIdFilterWhenVSlotsUnavailable) {
        CheckNodesStorageFilter(false);
    }

    Y_UNIT_TEST(NodesPageKeepsPDisksForDisconnectedNode)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;
        const TNodeId disconnectedNodeId = runtime.GetNodeId(1);
        size_t pdisksSysViewResponses = 0;
        size_t systemStateResponses = 0;
        size_t droppedSystemStateResponses = 0;
        size_t pdiskStateResponses = 0;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("type", "static");
        httpReq.CgiParameters.emplace("fields_required", "NodeId,PDisks,SystemState,Memory");
        httpReq.CgiParameters.emplace("storage", "true");
        httpReq.CgiParameters.emplace("limit", "2");
        httpReq.CgiParameters.emplace("offset", "0");
        httpReq.CgiParameters.emplace("offload_merge", "true");
        httpReq.CgiParameters.emplace("offload_merge_attempts", "1");
        httpReq.CgiParameters.emplace("dump_original_node_batches", "true");
        httpReq.CgiParameters.emplace("timeout", "10");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    SetNodesLocation(x, "dc-1");
                    break;
                }
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetPDisksResponse::TPtr*>(&ev);
                    ++pdisksSysViewResponses;
                    (*x)->Get()->Record.ClearEntries();
                    AddSysViewPDisk(x, runtime.GetNodeId(0), 1);
                    AddSysViewPDisk(x, runtime.GetNodeId(1), 1);
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvSystemStateResponse::TPtr*>(&ev);
                    ++systemStateResponses;
                    if ((*x)->Cookie == disconnectedNodeId) {
                        ++droppedSystemStateResponses;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
                case TEvWhiteboard::EvPDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvPDiskStateResponse::TPtr*>(&ev);
                    ++pdiskStateResponses;
                    (*x)->Get()->Record.ClearPDiskStateInfo();
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(jsonResult, &json, true);

        const auto& nodes = json.GetMap().at("Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(json.GetMap().at("TotalNodes"), "2", NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(json.GetMap().at("FoundNodes"), "2", NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), 2, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(pdisksSysViewResponses, 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(systemStateResponses, 2, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(droppedSystemStateResponses, 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(pdiskStateResponses, 2, NJson::WriteJson(json, false));
        const auto& originalNodeBatches = json.GetMap().at("OriginalNodeBatches").GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(originalNodeBatches.size(), 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(originalNodeBatches[0].GetMap().at("NodesToAskFor").GetArray().size(), 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(originalNodeBatches[0].GetMap().at("NodesToAskAbout").GetArray().size(), 2, NJson::WriteJson(json, false));
        UNIT_ASSERT_C(originalNodeBatches[0].GetMap().at("HasStaticNodes").GetBoolean(), NJson::WriteJson(json, false));

        const NJson::TJsonValue* disconnectedNode = nullptr;
        for (const auto& node : nodes) {
            const auto& nodeMap = node.GetMap();
            if (nodeMap.at("NodeId").GetUInteger() == disconnectedNodeId) {
                disconnectedNode = &node;
                break;
            }
        }
        UNIT_ASSERT_C(disconnectedNode, NJson::WriteJson(json, false));
        const auto& disconnectedNodeMap = disconnectedNode->GetMap();
        UNIT_ASSERT_C(disconnectedNodeMap.at("Disconnected").GetBoolean(), NJson::WriteJson(*disconnectedNode, false));
        UNIT_ASSERT_C(disconnectedNodeMap.contains("PDisks"), NJson::WriteJson(*disconnectedNode, false));
        UNIT_ASSERT_VALUES_EQUAL_C(disconnectedNodeMap.at("PDisks").GetArray().size(), 1, NJson::WriteJson(*disconnectedNode, false));
    }

    Y_UNIT_TEST(ServerlessWithExclusiveNodes)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetDynamicNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("database", "/Root/serverless");
        httpReq.CgiParameters.emplace("direct", "1");
        httpReq.CgiParameters.emplace("fields_required", "SystemState");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        //size_t staticNodeId = runtime.GetNodeId(0);
        size_t sharedDynNodeId = runtime.GetNodeId(1);
        size_t exclusiveDynNodeId = runtime.GetNodeId(2);
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    ChangeNavigateKeySetResultServerless(x, runtime);
                    break;
                }
                case TEvStateStorage::EvBoardInfo: {
                    auto *x = reinterpret_cast<TEvStateStorage::TEvBoardInfo::TPtr*>(&ev);
                    ChangeBoardInfoServerless(x, { sharedDynNodeId }, { exclusiveDynNodeId });
                    break;
                }
                case TEvHive::EvResponseHiveNodeStats: {
                    auto *x = reinterpret_cast<TEvHive::TEvResponseHiveNodeStats::TPtr*>(&ev);
                    ChangeResponseHiveNodeStatsServerless(x, sharedDynNodeId, exclusiveDynNodeId);
                    break;
                }
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>((*x)->Get()->Nodes);
                    for (auto& nodeInfo : *nodes) {
                        nodeInfo.Location = TNodeLocation("az-2", "", "eu-north1-c-13ct2", "1");
                    }
                    auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
                        new IEventHandle((*x)->Recipient, (*x)->Sender, new TEvInterconnect::TEvNodesInfo(nodes))
                    );
                    x->Swap(newEv);
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvSystemStateResponse::TPtr*>(&ev);
                    for (auto& systemStateInfo : *(*x)->Get()->Record.MutableSystemStateInfo()) {
                        systemStateInfo.MutableLocation()->ClearDataCenter();
                        systemStateInfo.MutableLocation()->ClearRack();
                        systemStateInfo.MutableLocation()->ClearUnit();
                        systemStateInfo.ClearDataCenter();
                        systemStateInfo.ClearRack();
                    }
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("Nodes").GetArray().size(), 1);
        auto node = json.GetMap().at("Nodes").GetArray()[0].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(node.at("NodeId"), exclusiveDynNodeId);
        UNIT_ASSERT(node.contains("SystemState"));
        const auto& systemState = node.at("SystemState").GetMap();
        UNIT_ASSERT(systemState.contains("Location"));
        const auto& location = systemState.at("Location").GetMap();
        UNIT_ASSERT_VALUES_EQUAL(location.at("DataCenter").GetStringSafe(), "az-2");
        UNIT_ASSERT_VALUES_EQUAL(location.at("Rack").GetStringSafe(), "eu-north1-c-13ct2");
        UNIT_ASSERT_VALUES_EQUAL(location.at("Unit").GetStringSafe(), "1");
    }

    Y_UNIT_TEST(SharedDoesntShowExclusiveNodes)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetDynamicNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("database", "/Root/shared");
        httpReq.CgiParameters.emplace("direct", "1");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        //size_t staticNodeId = runtime.GetNodeId(0);
        size_t sharedDynNodeId = runtime.GetNodeId(1);
        size_t exclusiveDynNodeId = runtime.GetNodeId(2);
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    ChangeNavigateKeySetResultServerless(x, runtime);
                    break;
                }
                case TEvStateStorage::EvBoardInfo: {
                    auto *x = reinterpret_cast<TEvStateStorage::TEvBoardInfo::TPtr*>(&ev);
                    ChangeBoardInfoServerless(x, { sharedDynNodeId }, { exclusiveDynNodeId });
                    break;
                }
                case TEvHive::EvResponseHiveNodeStats: {
                    auto *x = reinterpret_cast<TEvHive::TEvResponseHiveNodeStats::TPtr*>(&ev);
                    ChangeResponseHiveNodeStatsServerless(x, sharedDynNodeId, exclusiveDynNodeId);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("Nodes").GetArray().size(), 1);
        auto node = json.GetMap().at("Nodes").GetArray()[0].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(node.at("NodeId"), sharedDynNodeId);
    }

    Y_UNIT_TEST(ServerlessWithExclusiveNodesCheckTable)
    {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetDynamicNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        server.EnableGRpc(grpcPort);

        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("database", "/Root/serverless");
        httpReq.CgiParameters.emplace("path", "/Root/serverless/users");
        httpReq.CgiParameters.emplace("direct", "1");
        httpReq.CgiParameters.emplace("tablets", "true");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodes", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        //size_t staticNodeId = runtime.GetNodeId(0);
        size_t sharedDynNodeId = runtime.GetNodeId(1);
        size_t exclusiveDynNodeId = runtime.GetNodeId(2);
        size_t secondExclusiveDynNodeId = runtime.GetNodeId(3);
        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    ChangeNavigateKeySetResultServerless(x, runtime);
                    break;
                }
                case TEvStateStorage::EvBoardInfo: {
                    auto *x = reinterpret_cast<TEvStateStorage::TEvBoardInfo::TPtr*>(&ev);
                    ChangeBoardInfoServerless(x, { sharedDynNodeId }, { exclusiveDynNodeId, secondExclusiveDynNodeId });
                    break;
                }
                case TEvHive::EvResponseHiveNodeStats: {
                    auto *x = reinterpret_cast<TEvHive::TEvResponseHiveNodeStats::TPtr*>(&ev);
                    ChangeResponseHiveNodeStatsServerless(x, sharedDynNodeId, exclusiveDynNodeId, secondExclusiveDynNodeId);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalNodes"), "2");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundNodes"), "2");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("Nodes").GetArray().size(), 2);
        auto firstNode = json.GetMap().at("Nodes").GetArray()[0].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(firstNode.at("NodeId"), exclusiveDynNodeId);
        UNIT_ASSERT(!firstNode.contains("Tablets"));
        auto secondNode = json.GetMap().at("Nodes").GetArray()[1].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(secondNode.at("NodeId"), secondExclusiveDynNodeId);
        UNIT_ASSERT_VALUES_EQUAL(secondNode.at("Tablets").GetArray().size(), 1);
        auto tablet = secondNode.at("Tablets").GetArray()[0].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(tablet.at("Type"), "DataShard");
        UNIT_ASSERT_VALUES_EQUAL(tablet.at("State"), "Green");
        UNIT_ASSERT_VALUES_EQUAL(tablet.at("Count"), 1);
    }

    Y_UNIT_TEST(LevenshteinDistance)
    {
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("", ""), 0);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("kitten", "sitting"), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("book", "back"), 2);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("", "abc"), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("abc", ""), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("apple", "apple"), 0);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("apple", "aple"), 1);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("UPPER", "upper"), 0);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("horse", "ros"), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("intention", "execution"), 5);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("/slice/db", "/slice"), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("/slice", "/slice/db"), 3);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("/slice/db26000", "/slice/db"), 5);
        UNIT_ASSERT_VALUES_EQUAL(LevenshteinDistance("/slice/db", "/slice/db26000"), 5);
    }

    TVector<TString> SimilarWordsDictionary = { "/slice", "/slice/db", "/slice/db26000" };
    TVector<TString> DifferentWordsDictionary = { "/orders", "/peoples", "/OrdinaryScheduleTables" };

    void FuzzySearcherTest(TVector<TString>& dictionary, TString search, ui32 limit, TVector<TString> expectations) {
        auto result = FuzzySearcher::Search(dictionary, search, limit);

        UNIT_ASSERT_VALUES_EQUAL(expectations.size(), result.size());
        for (ui32 i = 0; i < expectations.size(); i++) {
            UNIT_ASSERT_VALUES_EQUAL(expectations[i], *result[i]);
        }
    }

    Y_UNIT_TEST(FuzzySearcherLimit1OutOf4)
    {
        FuzzySearcherTest(SimilarWordsDictionary, "/slice/db", 1, { "/slice/db" });
    }

    Y_UNIT_TEST(FuzzySearcherLimit2OutOf4)
    {
        FuzzySearcherTest(SimilarWordsDictionary, "/slice/db", 2, { "/slice/db", "/slice/db26000" });
    }

    Y_UNIT_TEST(FuzzySearcherLimit3OutOf4)
    {
        FuzzySearcherTest(SimilarWordsDictionary, "/slice/db", 3, { "/slice/db", "/slice/db26000", "/slice"});
    }

    Y_UNIT_TEST(FuzzySearcherLimit4OutOf4)
    {
        FuzzySearcherTest(SimilarWordsDictionary, "/slice/db", 4, { "/slice/db", "/slice/db26000", "/slice"});
    }

    Y_UNIT_TEST(FuzzySearcherLongWord)
    {
        FuzzySearcherTest(SimilarWordsDictionary, "/slice/db26001", 10, { "/slice/db26000", "/slice/db", "/slice"});
    }

    Y_UNIT_TEST(FuzzySearcherPriority)
    {
        FuzzySearcherTest(DifferentWordsDictionary, "/ord", 10, { "/orders", "/OrdinaryScheduleTables", "/peoples"});
        FuzzySearcherTest(DifferentWordsDictionary, "Tables", 10, { "/OrdinaryScheduleTables", "/orders", "/peoples"});
    }

    void JsonAutocompleteTest(HTTP_METHOD method, NJson::TJsonValue& value, TString prefix = "", TString database = "", TVector<TString> tables = {}, ui32 limit = 10, bool lowerCaseContentType = false) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true);
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(method);
        if (method == HTTP_METHOD_GET) {
            if (database) {
                httpReq.CgiParameters.emplace("database", database);
            }
            if (tables.size() > 0) {
                httpReq.CgiParameters.emplace("table", JoinSeq(",", tables));
            }
            if (prefix) {
                httpReq.CgiParameters.emplace("prefix", prefix);
            }
            httpReq.CgiParameters.emplace("limit", ToString(limit));
        } else if (method == HTTP_METHOD_POST) {
            NJson::TJsonArray tableArray;
            for (const TString& table : tables) {
                tableArray.AppendValue(table);
            }

            NJson::TJsonValue root = NJson::TJsonMap{
                {"database", database},
                {"table", tableArray},
                {"prefix", prefix},
                {"limit", limit}
            };
            httpReq.PostContent = NJson::WriteJson(root);
            auto contentType = lowerCaseContentType ? "content-type" : "Content-Type";
            httpReq.HttpHeaders.AddHeader(contentType, "application/json");
        }
        httpReq.CgiParameters.emplace("direct", "1");
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/autocomplete", nullptr);
        THolder<NMon::TEvHttpInfo> request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            switch (ev->GetTypeRewrite()) {
                case NConsole::TEvConsole::EvListTenantsResponse: {
                    auto *x = reinterpret_cast<NConsole::TEvConsole::TEvListTenantsResponse::TPtr*>(&ev);
                    Ydb::Cms::ListDatabasesResult listTenantsResult;
                    (*x)->Get()->Record.GetResponse().operation().result().UnpackTo(&listTenantsResult);
                    listTenantsResult.Addpaths("/Root/slice");
                    listTenantsResult.Addpaths("/Root/qwerty");
                    listTenantsResult.Addpaths("/Root/MyDatabase");
                    listTenantsResult.Addpaths("/Root/TestDatabase");
                    listTenantsResult.Addpaths("/Root/test");
                    (*x)->Get()->Record.MutableResponse()->mutable_operation()->mutable_result()->PackFrom(listTenantsResult);
                    break;
                }
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto *x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    (*x)->Get()->Request->ErrorCount = 0;
                    for (auto& entry: (*x)->Get()->Request->ResultSet) {
                        if (entry.Path.size() <= 2) {
                            const TPathId pathId(1, 1);
                            auto listNodeEntry = MakeIntrusive<TNavigate::TListNodeEntry>();
                            listNodeEntry->Children.reserve(3);
                            listNodeEntry->Children.emplace_back("orders", pathId, TNavigate::KindTable);
                            listNodeEntry->Children.emplace_back("clients", pathId, TNavigate::KindTable);
                            listNodeEntry->Children.emplace_back("products", pathId, TNavigate::KindTable);
                            entry.ListNodeEntry = listNodeEntry;
                            entry.Kind = TSchemeCacheNavigate::EKind::KindExtSubdomain;
                        } else {
                            entry.Columns[1].Name = "id";
                            entry.Columns[2].Name = "name";
                            entry.Columns[3].Name = "description";
                            entry.Kind = TSchemeCacheNavigate::EKind::KindTable;
                        }
                        entry.Status = TSchemeCacheNavigate::EStatus::Ok;
                    }
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        Ctest << "json result: " << jsonResult << Endl;
        try {
            NJson::ReadJsonTree(jsonResult, &value, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
    }

    void VerifyJsonAutocompleteSuccess(NJson::TJsonValue& value, TVector<TString> names) {
        UNIT_ASSERT_VALUES_EQUAL(value.GetMap().at("Success").GetBoolean(), true);
        UNIT_ASSERT_VALUES_EQUAL(value.GetMap().at("Result").GetMap().at("Total").GetInteger(), names.size());
        auto& entities = value.GetMap().at("Result").GetMap().at("Entities").GetArray();
        for (ui32 k = 0; k < names.size(); k++) {
            UNIT_ASSERT_VALUES_EQUAL(entities[k].GetMap().at("Name").GetString(), names[k]);
        }
    }

    Y_UNIT_TEST(JsonAutocompleteEmpty) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value);
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/test",
            "/Root/slice",
            "/Root/qwerty",
            "/Root/MyDatabase",
            "/Root/TestDatabase"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteStartOfDatabaseName) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "/Root");
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/test",
            "/Root/slice",
            "/Root/qwerty",
            "/Root/MyDatabase",
            "/Root/TestDatabase"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteEndOfDatabaseName) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "Database");
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/MyDatabase",
            "/Root/TestDatabase",
            "/Root/test",
            "/Root/slice",
            "/Root/qwerty"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteSimilarDatabaseName) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "/Root/Database");
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/MyDatabase",
            "/Root/TestDatabase",
            "/Root/test",
            "/Root/slice",
            "/Root/qwerty"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteSimilarDatabaseNameWithLimit) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "/Root/Database", "", {}, 2);
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/MyDatabase",
            "/Root/TestDatabase"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteSimilarDatabaseNamePOST) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_POST, value, "/Root/Database", "", {}, 2);
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/MyDatabase",
            "/Root/TestDatabase"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteSimilarDatabaseNameLowerCase) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_POST, value, "/Root/Database", "", {}, 2, true);
        VerifyJsonAutocompleteSuccess(value, {
            "/Root/MyDatabase",
            "/Root/TestDatabase"
        });

    }

    Y_UNIT_TEST(JsonAutocompleteScheme) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "clien", "/Root/Database");
        VerifyJsonAutocompleteSuccess(value, {
            "clients",
            "orders",
            "products"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteSchemePOST) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_POST, value, "clien", "/Root/Database");
        VerifyJsonAutocompleteSuccess(value, {
            "clients",
            "orders",
            "products"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteEmptyColumns) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "", "/Root/Database", {"orders"});
        VerifyJsonAutocompleteSuccess(value, {
            "id",
            "name",
            "description"
        });
    }

    Y_UNIT_TEST(JsonAutocompleteColumns) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_GET, value, "nam", "/Root/Database", {"orders", "products"});
        VerifyJsonAutocompleteSuccess(value, {
            "name",
            "name",
            "id",
            "id",
            "description",
            "description",
        });
    }

    Y_UNIT_TEST(JsonAutocompleteColumnsPOST) {
        NJson::TJsonValue value;
        JsonAutocompleteTest(HTTP_METHOD_POST, value, "nam", "/Root/Database", {"orders", "products"});
        VerifyJsonAutocompleteSuccess(value, {
            "name",
            "name",
            "id",
            "id",
            "description",
            "description",
        });
    }

    void ChangeBSGroupStateResponse(TEvWhiteboard::TEvBSGroupStateResponse::TPtr* ev) {
        ui64 nodeId = (*ev)->Cookie;
        auto& pbRecord = (*ev)->Get()->Record;

        pbRecord.clear_bsgroupstateinfo();

        for (ui64 groupId = 1; groupId <= 9; groupId++) {
            if (groupId % 9 == nodeId % 9) {
                continue;
            }
            auto state = pbRecord.add_bsgroupstateinfo();
            state->set_groupid(groupId);
            state->set_storagepoolname("/Root:test");
            state->set_nodeid(nodeId);
            for (int k = 1; k <= 8; k++) {
                auto vdisk = groupId * 8 + k;
                auto vdiskId = state->add_vdiskids();
                vdiskId->set_groupid(groupId);
                vdiskId->set_groupgeneration(1);
                vdiskId->set_vdisk(vdisk);
            }
        }
    }

    void ChangePDiskStateResponse(TEvWhiteboard::TEvPDiskStateResponse::TPtr* ev) {
        auto& pbRecord = (*ev)->Get()->Record;
        pbRecord.clear_pdiskstateinfo();
        for (int k = 0; k < 2; k++) {
            auto state = pbRecord.add_pdiskstateinfo();
            state->set_pdiskid(k);
        }
    }

    void ChangeVDiskStateOn9NodeResponse(NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateResponse::TPtr* ev) {
        ui64 nodeId = (*ev)->Cookie;
        auto& pbRecord = (*ev)->Get()->Record;

        pbRecord.clear_vdiskstateinfo();

        for (int k = 0; k < 8; k++) {
            auto groupId = (nodeId + k) % 9 + 1;
            auto vdisk = groupId * 8 + k + 1;
            ui32 pdisk = k / 4;
            ui32 slotid = k % 4;
            auto state = pbRecord.add_vdiskstateinfo();
            state->set_pdiskid(pdisk);
            state->set_vdiskslotid(slotid);
            state->mutable_vdiskid()->set_groupid(groupId);
            state->mutable_vdiskid()->set_groupgeneration(1);
            state->mutable_vdiskid()->set_vdisk(vdisk++);
            state->set_vdiskstate(NKikimrWhiteboard::EVDiskState::OK);
            state->set_nodeid(nodeId);
        }
    }

    void AddGroupsInControllerSelectGroupsResult(TEvBlobStorage::TEvControllerSelectGroupsResult::TPtr* ev,  int groupCount) {
        auto& pbRecord = (*ev)->Get()->Record;
        auto pbMatchGroups = pbRecord.mutable_matchinggroups(0);

        auto sample = pbMatchGroups->groups(0);
        pbMatchGroups->ClearGroups();

        for (int groupId = 1; groupId <= groupCount; groupId++) {
            auto group = pbMatchGroups->add_groups();
            group->CopyFrom(sample);
            group->set_groupid(groupId++);
            group->set_storagepoolname("/Root:test");
        }
    };

    void JsonStorage9Nodes9GroupsListingTest(TString version, bool groupFilter, bool nodeFilter, bool pdiskFilter, ui32 expectedFoundGroups, ui32 expectedTotalGroups) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(9)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true);
        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        TAutoPtr<IEventHandle> handle;

        THttpRequest httpReq(HTTP_METHOD_GET);
        httpReq.CgiParameters.emplace("with", "all");
        httpReq.CgiParameters.emplace("version", version);
        if (groupFilter) {
            httpReq.CgiParameters.emplace("group_id", "1");
        }
        if (nodeFilter) {
            httpReq.CgiParameters.emplace("node_id", ToString(runtime.GetFirstNodeId()));
        }
        if (pdiskFilter) {
            httpReq.CgiParameters.emplace("pdisk_id", "0");
        }
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/storage", nullptr);
        auto request = MakeHolder<NMon::TEvHttpInfo>(monReq);

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            switch (ev->GetTypeRewrite()) {
                case NConsole::TEvConsole::EvListTenantsResponse: {
                    auto *x = reinterpret_cast<NConsole::TEvConsole::TEvListTenantsResponse::TPtr*>(&ev);
                    Ydb::Cms::ListDatabasesResult listTenantsResult;
                    (*x)->Get()->Record.GetResponse().operation().result().UnpackTo(&listTenantsResult);
                    listTenantsResult.Addpaths("/Root");
                    (*x)->Get()->Record.MutableResponse()->mutable_operation()->mutable_result()->PackFrom(listTenantsResult);
                    break;
                }
                case TEvWhiteboard::EvBSGroupStateResponse: {
                    auto *x = reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev);
                    ChangeBSGroupStateResponse(x);
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto *x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    ChangeVDiskStateOn9NodeResponse(x);
                    break;
                }
                case TEvWhiteboard::EvPDiskStateResponse: {
                    auto *x = reinterpret_cast<TEvWhiteboard::TEvPDiskStateResponse::TPtr*>(&ev);
                    ChangePDiskStateResponse(x);
                    break;
                }
                case TEvBlobStorage::EvControllerSelectGroupsResult: {
                    auto *x = reinterpret_cast<TEvBlobStorage::TEvControllerSelectGroupsResult::TPtr*>(&ev);
                    AddGroupsInControllerSelectGroupsResult(x, 9);
                    break;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(new IEventHandle(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
        NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);

        size_t pos = result->Answer.find('{');
        TString jsonResult = result->Answer.substr(pos);
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(jsonResult, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }

        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundGroups"), ToString(expectedFoundGroups));
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalGroups"), ToString(expectedTotalGroups));
    }

    Y_UNIT_TEST(JsonStorageListingV1) {
        JsonStorage9Nodes9GroupsListingTest("v1", false, false, false, 9, 9);
    }

    Y_UNIT_TEST(JsonStorageListingV2) {
        JsonStorage9Nodes9GroupsListingTest("v2", false, false, false, 9, 9);
    }

    Y_UNIT_TEST(JsonStorageListingV1GroupIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v1", true, false, false, 1, 9);
    }

    Y_UNIT_TEST(JsonStorageListingV2GroupIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v2", true, false, false, 1, 9);
    }

    Y_UNIT_TEST(JsonStorageListingV1NodeIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v1", false, true, false, 8, 8);
    }

    Y_UNIT_TEST(JsonStorageListingV2NodeIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v2", false, true, false, 8, 8);
    }

    Y_UNIT_TEST(JsonStorageListingV1PDiskIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v1", false, true, true, 4, 8);
        JsonStorage9Nodes9GroupsListingTest("v1", false, true, true, 4, 8);
    }

    Y_UNIT_TEST(JsonStorageListingV2PDiskIdFilter) {
        JsonStorage9Nodes9GroupsListingTest("v2", false, true, true, 4, 8);
    }

    Y_UNIT_TEST(ExecuteQueryDoesntExecuteSchemeOperationsInsideTransation) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        client.InitRootScheme();
        GrantConnect(client);
        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        //Scheme operations cannot be executed inside transaction
        auto json = PostQuery(httpClient, {
            .Query ="CREATE TABLE `/Root/Test` (Key Uint64, Value String, PRIMARY KEY (Key));",
            .Action = "execute-query",
            .TransactionMode = "serializable-read-write"
        });
        UNIT_ASSERT_EQUAL(json["status"].GetString(), "PRECONDITION_FAILED");
    }

    Y_UNIT_TEST(UseTransactionWhenExecuteDataActionQuery) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        client.InitRootScheme();

        GrantConnect(client);

        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        PostQuery(httpClient, {
            .Query = "CREATE TABLE `/Root/Test` (Key Uint64, Value String, PRIMARY KEY (Key));",
            .Action = "execute-query"
        });
        PostQuery(httpClient, {
            .Query = "INSERT INTO `/Root/Test` (Key, Value) VALUES (1, 'testvalue');",
            .Action = "execute-query"
        });
        auto json = PostQuery(httpClient, {
            .Query = "SELECT * FROM `/Root/Test`;",
            .Action = "execute-data"
        });
        auto resultSets = json["result"].GetArray();
        UNIT_ASSERT_EQUAL(1, resultSets.size());
    }

    Y_UNIT_TEST(FloatPointJsonQuery) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);

        GrantConnect(client);

        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::GRPC_SERVER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        TString requestBody = R"json({
            "query": "SELECT cast('311111111113.222222223' as Double);",
            "database": "/Root",
            "action": "execute-script",
            "syntax": "yql_v1",
            "stats": "none"
        })json";
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/query?timeout=600000&base64=false&schema=modern", requestBody, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        {
            NJson::TJsonReaderConfig jsonCfg;

            NJson::TJsonValue json;
            NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);

            auto resultSets = json["result"].GetArray();
            UNIT_ASSERT_EQUAL_C(1, resultSets.size(), response);

            double parsed = resultSets.begin()->GetArray().begin()->GetDouble();
            double expected = 311111111113.22222;
            UNIT_ASSERT_DOUBLES_EQUAL(parsed, expected, 0.00001);
        }
    }

    Y_UNIT_TEST(AuthorizeYdbTokenWithDatabaseAttributes) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true); // authorization is implemented only in async mon

        auto& securityConfig = *settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        securityConfig.SetEnforceUserTokenCheckRequirement(true);

        TFakeTicketParserActor* ticketParser = nullptr;
        settings.CreateTicketParser = [&](const TTicketParserSettings&) -> IActor* {
            return ticketParser = new TFakeTicketParserActor({"group_name"});
        };

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);

        GrantConnect(client);

        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::GRPC_SERVER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        TString requestBody = R"json({
            "query": "SELECT 42;",
            "database": "/Root",
            "action": "execute-script",
            "syntax": "yql_v1",
            "stats": "profile"
        })json";
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/query?timeout=600000&base64=false&schema=modern", requestBody, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);

        UNIT_ASSERT(ticketParser);
        UNIT_ASSERT_VALUES_EQUAL_C(ticketParser->AuthorizeTicketRequests, 1, response);
        UNIT_ASSERT_VALUES_EQUAL_C(ticketParser->AuthorizeTicketSuccesses, 1, response);
    }

    Y_UNIT_TEST(SimpleFeatureFlags) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);

        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Accept"] = "application/json";
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoGet("/viewer/feature_flags", &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        NJson::TJsonReaderConfig jsonCfg;
        NJson::TJsonValue json;
        NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);
        auto resultSets = json["Databases"].GetArray();
        UNIT_ASSERT_EQUAL_C(1, resultSets.size(), response);
    }

    static const ui32 ROWS_N = 15;
    static const ui32 ROWS_LIMIT = 5;

    TString PostExecuteScript(TKeepAliveHttpClient& httpClient, TString query) {
        TStringStream requestBody;
        requestBody << R"json({
            "database": "/Root",
            "script_content": { "text": ")json" << query << R"json(" },
            "exec_mode": "EXEC_MODE_EXECUTE",
            "stats_mode": "STATS_MODE_FULL" })json";
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost(TStringBuilder()
                                                            << "/query/script/execute?timeout=600000"
                                                            << "&database=%2FRoot", requestBody.Str(), &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        return response;
    }

    TString GetOperation(TKeepAliveHttpClient& httpClient, TString id) {
        TStringStream requestBody;
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        id = std::regex_replace(id.c_str(), std::regex("/"), "%2F");
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoGet(TStringBuilder()
                                                            << "/operation/get?timeout=600000&id=" << id
                                                            << "&database=%2FRoot", &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);

        return response;
    }

    TString ListOperations(TKeepAliveHttpClient& httpClient) {
        TStringStream requestBody;
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoGet(TStringBuilder()
                                                            << "/operation/list?timeout=600000&kind=scriptexec"
                                                            << "&database=%2FRoot", &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);

        return response;
    }

    TString GetFetchScript(TKeepAliveHttpClient& httpClient, TString id) {
        TStringStream requestBody;
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        id = std::regex_replace(id.c_str(), std::regex("/"), "%2F");
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoGet(TStringBuilder()
                                                            << "/query/script/fetch?timeout=600000&operation_id=" << id
                                                            << "&database=%2FRoot"
                                                            << "&rows_limit=" << ROWS_LIMIT, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        return response;
    }

    Y_UNIT_TEST(QueryExecuteScript) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        client.InitRootScheme();

        GrantConnect(client);


        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::TICKET_PARSER, NLog::PRI_TRACE);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        PostQuery(httpClient, {
            .Query = "CREATE TABLE `/Root/Test` (Key Uint64, Value String, PRIMARY KEY (Key));",
            .Action = "execute-query"
        });
        for (ui32 i = 1; i <= ROWS_N; ++i) {
            PostQuery(httpClient, {
                .Query = TStringBuilder() << "INSERT INTO `/Root/Test` (Key, Value) VALUES (" << i << ", 'testvalue');",
                .Action = "execute-query"
            });
        }

        NJson::TJsonReaderConfig jsonCfg;
        NJson::TJsonValue json;

        TString response = PostExecuteScript(httpClient, "SELECT * FROM `/Root/Test`;");
        NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);
        UNIT_ASSERT_EQUAL_C(json["status"].GetString(), "SUCCESS", response);
        TString id = json["id"].GetString();

        Sleep(TDuration::MilliSeconds(1000));

        response = GetOperation(httpClient, id);
        NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);
        UNIT_ASSERT_EQUAL_C(json["issues"].GetArray().size(), 0, response);
        UNIT_ASSERT_C(json.GetMap().contains("metadata"), response);
        UNIT_ASSERT_C(json["metadata"].GetMap().contains("exec_stats"), response);
        UNIT_ASSERT_C(json["metadata"].GetMap().at("exec_stats").GetMap().contains("process_cpu_time_us"), response);

        response = ListOperations(httpClient);
        NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);
        UNIT_ASSERT_EQUAL_C(json["operations"].GetArray().size(), 1, response);
        UNIT_ASSERT_EQUAL_C(json["operations"].GetArray()[0]["id"], id, response);

        response = GetFetchScript(httpClient, id);
        NJson::ReadJsonTree(response, &jsonCfg, &json, /* throwOnError = */ true);
        UNIT_ASSERT_EQUAL_C(json["status"].GetString(), "SUCCESS", response);
        auto rows = json["result_set"].GetMap().at("rows").GetArray();
        UNIT_ASSERT_EQUAL_C(rows.size(), ROWS_LIMIT, response);
    }

    Y_UNIT_TEST(Plan2SvgOK) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);

        TString tinyPlan = R"json({
            "Plan" : {
                "Node Type" : "Query",
                "PlanNodeType" : "Query",
                "Plans" : [
                    {
                        "Node Type" : "ResultSet",
                        "PlanNodeType" : "ResultSet",
                        "Plans" : [
                            {
                                "Node Type" : "Limit"
                            }
                        ]
                    }
                ]
            }
        })json";

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/plan2svg", tinyPlan, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        UNIT_ASSERT_C(response.StartsWith("<svg"), response);
    }

    Y_UNIT_TEST(Plan2SvgBad) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(port);
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);

        TString brokenPlan = R"json({
            "Plan" : {
                "Node Type" : "Query",
                "PlanNodeType" : "Query",
                "Plans" : [
                    {
                        "Node Type" : "ResultSet",
                        "PlanNodeType" : "ResultSet",
                        "Plans" : [
                            {
                                "Node Type" : "Limit",
                                "Plans" : [
                                    {
                                        "Node Type" : "Merge",
                                        "CTE Name": "TableFullScan_15",
                                        "PlanNodeType" : "Connection"
                                    }
                                ]
                            }
                        ]
                    }
                ]
            }
        })json";

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/plan2svg", brokenPlan, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_BAD_REQUEST, statusCode << ": " << response);
        UNIT_ASSERT_C(response.StartsWith("Conversion error"), response);
    }
}
