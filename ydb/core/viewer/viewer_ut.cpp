#include "ut/ut_utils.h"
#include <ydb/core/mon/ut_utils/ut_utils.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/helpers/selfping_actor.h>
#include <library/cpp/http/misc/httpcodes.h>
#include <library/cpp/json/json_value.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <util/generic/set.h>
#include <util/stream/null.h>
#include <util/string/join.h>
#include <ydb/core/viewer/protos/viewer.pb.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/base/bridge_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include "viewer_tabletinfo.h"
#include "viewer_vdiskinfo.h"
#include "viewer_pdiskinfo.h"
#include "query_autocomplete_helper.h"
#include "viewer_database_stats.h"
#include "viewer_cluster.h"
#include "viewer_bridge_storage.h"
#include "viewer_groups.h"
#include "viewer_healthcheck.h"
#include "viewer_nodelist.h"

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/testlib/tenant_runtime.h>

#include <library/cpp/string_utils/quote/quote.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/http/fetch/httpheader.h>
#include <ydb/core/testlib/test_pq_client.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <ydb/public/lib/deprecated/kicli/kicli.h>

#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/simple_tablet.h>
#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/actors/core/interconnect.h>
#include <util/string/builder.h>
#include <regex>
#include <unordered_set>

#include <library/cpp/string_utils/quote/quote.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/http/fetch/httpheader.h>
#include <ydb/core/testlib/test_pq_client.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/core/persqueue/ut/common/autoscaling_ut_common.h>
using namespace NKikimr;
using namespace NViewer;
using namespace NKikimrWhiteboard;

using namespace NSchemeShard;
using namespace Tests;
using namespace NMonitoring;
using namespace NMonitoring::NTests;
using namespace NKikimr::NViewerTests;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;
using namespace NYdb::NPersQueue;
using namespace NJson;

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
    // Parsing and merging allocate memory; their wall time cannot be calibrated
    // against the unrelated CPU-only BASE_PERF workload.
    Y_UNIT_TEST(TabletMerging) {
        constexpr ui32 NodeCount = 4;
        constexpr ui32 TabletCount = 100;
        constexpr ui32 FollowerCount = 2;
        TMap<ui32, NKikimrWhiteboard::TEvTabletStateResponse> nodesData;
        for (ui32 nodeId = 1; nodeId <= NodeCount; ++nodeId) {
            NKikimrWhiteboard::TEvTabletStateResponse nodeData;
            nodeData.SetResponseTime(100 - nodeId);
            nodeData.SetResponseDuration(10 * nodeId);
            nodeData.SetProcessDuration(nodeId);
            for (ui32 tabletId = 1; tabletId <= TabletCount; ++tabletId) {
                for (ui32 followerId = 0; followerId < FollowerCount; ++followerId) {
                    const ui32 winnerNodeId = 2 + followerId;
                    auto* tabletData = nodeData.AddTabletStateInfo();
                    tabletData->SetTabletId(tabletId);
                    tabletData->SetFollowerId(followerId);
                    tabletData->SetLeader(followerId == 0);
                    // Nodes 1 and 4 have newer timestamps but older generations.
                    tabletData->SetGeneration(nodeId == 2 || nodeId == 3 ? 13 : 12);
                    tabletData->SetChangeTime(nodeId == 1 || nodeId == 4 ? 500 : 100);
                    const bool sameVersion = followerId == 0 && nodeId == 3 && tabletId % 2 == 0;
                    if (nodeId == winnerNodeId || sameVersion) {
                        // Equal versions keep the first node's record.
                        tabletData->SetChangeTime(200);
                    }
                    if (tabletId % 2 == 0) {
                        tabletData->SetNodeId(100 + nodeId);
                    }
                    tabletData->MutableTenantId()->SetSchemeShard(8);
                    tabletData->MutableTenantId()->SetPathId(14 + nodeId);
                    for (ui32 channel = 0; channel < 3; ++channel) {
                        tabletData->AddChannelGroupIDs(9 + nodeId + channel);
                    }
                }
            }
            UNIT_ASSERT(nodesData[nodeId].ParseFromString(nodeData.SerializeAsString()));
        }

        THPTimer timer;
        NKikimrWhiteboard::TEvTabletStateResponse result;
        MergeWhiteboardResponses(result, nodesData);
        Ctest << "Merge = " << timer.Passed() << Endl;

        UNIT_ASSERT_VALUES_EQUAL(result.TabletStateInfoSize(), TabletCount * FollowerCount);
        TSet<std::pair<ui64, ui32>> seen;
        for (const auto& tabletData : result.GetTabletStateInfo()) {
            const ui64 tabletId = tabletData.GetTabletId();
            const ui32 followerId = tabletData.GetFollowerId();
            UNIT_ASSERT(tabletId >= 1 && tabletId <= TabletCount);
            UNIT_ASSERT_LT(followerId, FollowerCount);
            UNIT_ASSERT(seen.emplace(tabletId, followerId).second);
            const ui32 winnerNodeId = 2 + followerId;
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetNodeId(), winnerNodeId + (tabletId % 2 == 0 ? 100 : 0));
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetGeneration(), 13);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetChangeTime(), 200);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetLeader(), followerId == 0);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetTenantId().GetSchemeShard(), 8);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetTenantId().GetPathId(), 14 + winnerNodeId);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.ChannelGroupIDsSize(), 3);
            for (ui32 channel = 0; channel < 3; ++channel) {
                UNIT_ASSERT_VALUES_EQUAL(tabletData.GetChannelGroupIDs(channel), 9 + winnerNodeId + channel);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponseTime(), 100 - NodeCount);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponseDuration(), 10 * NodeCount);
        UNIT_ASSERT_VALUES_EQUAL(result.GetProcessDuration(), NodeCount * (NodeCount + 1) / 2);
    }

    Y_UNIT_TEST(TabletMergingPacked) {
        constexpr ui32 NodeCount = 4;
        constexpr ui32 TabletCount = 100;
        constexpr ui32 FollowerCount = 2;
        TMap<ui32, NKikimrWhiteboard::TEvTabletStateResponse> nodesData;
        for (ui32 nodeId = 1; nodeId <= NodeCount; ++nodeId) {
            auto nodeData = MakeHolder<TEvWhiteboard::TEvTabletStateResponse>();
            nodeData->Record.SetResponseTime(100 - nodeId);
            nodeData->Record.SetResponseDuration(10 * nodeId);
            nodeData->Record.SetProcessDuration(nodeId);
            auto* tabletData = nodeData->AllocatePackedResponse(TabletCount * FollowerCount);
            for (ui32 tabletId = 1; tabletId <= TabletCount; ++tabletId) {
                for (ui32 followerId = 0; followerId < FollowerCount; ++followerId) {
                    const ui32 winnerNodeId = 2 + followerId;
                    tabletData->TabletId = tabletId;
                    tabletData->FollowerId = followerId;
                    const bool sameVersion = followerId == 0 && nodeId == 3 && tabletId % 2 == 0;
                    tabletData->Generation = nodeId == winnerNodeId || sameVersion ? 13 : 12;
                    tabletData->Type = followerId == 0 ? NKikimrTabletBase::TTabletTypes::DataShard : NKikimrTabletBase::TTabletTypes::TxProxy;
                    tabletData->State = nodeId == winnerNodeId ? NKikimrWhiteboard::TTabletStateInfo::Active : NKikimrWhiteboard::TTabletStateInfo::Restored;
                    ++tabletData;
                }
            }
            UNIT_ASSERT(nodesData[nodeId].ParseFromString(nodeData->Record.SerializeAsString()));
        }

        THPTimer timer;
        NKikimrWhiteboard::TEvTabletStateResponse result;
        MergeWhiteboardResponses(result, nodesData);
        Ctest << "Merge = " << timer.Passed() << Endl;

        UNIT_ASSERT_VALUES_EQUAL(result.TabletStateInfoSize(), TabletCount * FollowerCount);
        TSet<std::pair<ui64, ui32>> seen;
        for (const auto& tabletData : result.GetTabletStateInfo()) {
            const ui64 tabletId = tabletData.GetTabletId();
            const ui32 followerId = tabletData.GetFollowerId();
            UNIT_ASSERT(tabletId >= 1 && tabletId <= TabletCount);
            UNIT_ASSERT_LT(followerId, FollowerCount);
            UNIT_ASSERT(seen.emplace(tabletId, followerId).second);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetNodeId(), 2 + followerId);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetGeneration(), 13);
            UNIT_ASSERT_VALUES_EQUAL(tabletData.GetType(), followerId == 0 ? NKikimrTabletBase::TTabletTypes::DataShard : NKikimrTabletBase::TTabletTypes::TxProxy);
            UNIT_ASSERT(tabletData.GetState() == NKikimrWhiteboard::TTabletStateInfo::Active);
        }
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponseTime(), 100 - NodeCount);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponseDuration(), 10 * NodeCount);
        UNIT_ASSERT_VALUES_EQUAL(result.GetProcessDuration(), NodeCount * (NodeCount + 1) / 2);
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

    Y_UNIT_TEST(DDiskMergingKeepsNodeIdentity) {
        TMap<ui32, NKikimrWhiteboard::TEvPDiskStateResponse> responses;
        for (ui32 nodeId : {1, 2}) {
            auto* disk = responses[nodeId].AddDDiskStateInfo();
            disk->SetPDiskId(1);
            disk->SetDDiskSlotId(1010);
            disk->SetDDiskOccupancy(0.25 * nodeId);
        }
        NKikimrWhiteboard::TEvPDiskStateResponse result;
        MergeWhiteboardResponses(result, responses);
        UNIT_ASSERT_VALUES_EQUAL(result.DDiskStateInfoSize(), 2);
        for (const auto& disk : result.GetDDiskStateInfo()) {
            UNIT_ASSERT_VALUES_EQUAL(disk.GetDDiskOccupancy(), 0.25 * disk.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(disk.GetDDiskSlotId(), 1010);
        }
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

    void CheckViewerLocationResponded(bool merge) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TNodeId whiteboardNodeId = runtime.GetNodeId(0);
        const TNodeId emptyResponseNodeId = runtime.GetNodeId(1);
        const TNodeId timeoutNodeId = runtime.GetNodeId(2);
        bool droppedResponse = false;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateResponse) {
                if (ev->Cookie == timeoutNodeId) {
                    droppedResponse = true;
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto& record = ev->Get<TEvWhiteboard::TEvPDiskStateResponse>()->Record;
                record.ClearPDiskStateInfo();
                if (ev->Cookie == whiteboardNodeId) {
                    auto* pdisk = record.AddPDiskStateInfo();
                    pdisk->SetPDiskId(1);
                    pdisk->SetPath("/dev/whiteboard");
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto request = MakeHolder<TEvViewer::TEvViewerRequest>();
        request->Record.SetTimeout(100);
        request->Record.MutablePDiskRequest();
        for (TNodeId nodeId : {whiteboardNodeId, emptyResponseNodeId, timeoutNodeId}) {
            request->Record.MutableLocation()->AddNodeId(nodeId);
        }
        if (merge) {
            request->Record.SetMergeFields("NodeId,PDiskId");
        }
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(MakeViewerID(0), sender, request.Release()));
        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEvent<TEvViewer::TEvViewerResponse>(handle);

        UNIT_ASSERT(droppedResponse);
        const auto& locationResponded = response->Record.GetLocationResponded();
        UNIT_ASSERT_VALUES_EQUAL(locationResponded.NodeIdSize(), 2);
        const std::unordered_set<TNodeId> responded(locationResponded.GetNodeId().begin(),
                                                  locationResponded.GetNodeId().end());
        UNIT_ASSERT(responded.contains(whiteboardNodeId));
        UNIT_ASSERT(responded.contains(emptyResponseNodeId));
        const auto& pdisks = response->Record.GetPDiskResponse();
        UNIT_ASSERT_VALUES_EQUAL(pdisks.PDiskStateInfoSize(), 1);
        const auto& pdisk = pdisks.GetPDiskStateInfo(0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetNodeId(), whiteboardNodeId);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetPDiskId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetPath(), "/dev/whiteboard");
    }

    Y_UNIT_TEST(ViewerLocationRespondedWithoutMerge) {
        CheckViewerLocationResponded(false);
    }

    Y_UNIT_TEST(ViewerLocationRespondedWithMerge) {
        CheckViewerLocationResponded(true);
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

    Y_UNIT_TEST(TraceVerbositySetupWithoutActorContext) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /storage/groups HTTP/1.1\r\n\r\n", endpoint, {});
        auto ev = IEventHandle::Downcast<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(
            IEventHandle::Create(TActorId(), TActorId(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));

        auto handler = std::make_unique<TStorageGroups>(nullptr, ev);
        UNIT_ASSERT(handler);
        ev = IEventHandle::Downcast<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(
            IEventHandle::Create(TActorId(), TActorId(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        ev->Get()->Database = "/Root/resolved_database";
        auto healthcheck = std::make_unique<TJsonHealthCheck>(nullptr, ev);
        UNIT_ASSERT_VALUES_EQUAL(healthcheck->MakeSelfCheckRequest()->Database, "/Root/resolved_database");
    }

    Y_UNIT_TEST_TWIN(QueryDatabaseResolvedBeforeLookup, enableRelativePaths) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        settings.FeatureFlags.SetEnableRelativePaths(enableRelativePaths);
        auto* rule = settings.AppConfig->MutableResourcePathPrefixMapping()->AddRules();
        rule->SetSrc("/Root/folder");
        rule->SetDst("/Root/resolved_folder");
        TServer server(settings);
        auto& runtime = *server.GetRuntime();

        const std::pair<TString, TString> databases[] = {
            {"viewer_relative_database", "Root/viewer_relative_database"},
            {"folder/viewer_relative_database", "Root/resolved_folder/viewer_relative_database"},
            {"Root/viewer_relative_database", "Root/Root/viewer_relative_database"},
            {"/Root/viewer_relative_database", "Root/viewer_relative_database"},
        };
        for (const auto& [database, resolved] : databases) {
            for (bool jsonBody : {false, true}) {
                TVector<TString> navigatedPaths;
                auto observer = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
                    for (const auto& entry : ev->Get()->Request->ResultSet) {
                        if (!entry.Path.empty() && entry.Path.back() == "viewer_relative_database") {
                            navigatedPaths.push_back(JoinPath(entry.Path));
                        }
                    }
                });
                NJson::TJsonValue body;
                body["query"] = "SELECT 1;";
                TString url = "/viewer/query?direct=1";
                if (jsonBody) {
                    body["database"] = database;
                } else {
                    url += "&database=" + database;
                }
                const TString serializedBody = NJson::WriteJson(body, false);
                auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
                NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                    TStringBuilder() << "POST " << url << " HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: "
                        << serializedBody.size() << "\r\n\r\n" << serializedBody,
                    endpoint, {});
                auto sender = runtime.AllocateEdgeActor();
                auto requestEvent = NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request);
                requestEvent->PathNormalizer = std::make_shared<const std::function<TString(TStringBuf)>>(
                    [normalizer = runtime.GetAppData().GetPathNormalizer()](TStringBuf path) { return normalizer->NormalizePath(path); });
                runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, requestEvent));
                TAutoPtr<IEventHandle> handle;
                UNIT_ASSERT(runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle, TDuration::Seconds(30)));
                UNIT_ASSERT_VALUES_EQUAL(navigatedPaths.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(navigatedPaths.front(), enableRelativePaths ? resolved : JoinPath(SplitPath(database)));
            }
        }
    }

    Y_UNIT_TEST(TraceVerbosityLimitControl) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        std::optional<ui8> traceVerbosity;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::TEvListNodes::EventType && ev->TraceId) {
                traceVerbosity = ev->TraceId.GetVerbosity();
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto makeRequest = [&](bool requestMaxVerbosity, bool withTraceparent = false) {
            traceVerbosity.reset();
            TActorId sender = runtime.AllocateEdgeActor();
            THttpRequest httpReq(HTTP_METHOD_GET);
            if (withTraceparent) {
                httpReq.HttpHeaders.AddHeader(
                    "traceparent",
                    "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
            }
            if (requestMaxVerbosity) {
                httpReq.HttpHeaders.AddHeader("X-Trace-Verbosity", "15");
            } else {
                httpReq.HttpHeaders.AddHeader("X-Want-Trace", "true");
            }
            auto page = MakeHolder<TMonPage>("viewer", "title");
            TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodelist", nullptr);
            auto request = NActors::MakeEventUnique<NMon::TEvHttpInfo>(monReq);

            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, request.release(), 0));
            runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>();

            UNIT_ASSERT(traceVerbosity);
            return *traceVerbosity;
        };

        UNIT_ASSERT_VALUES_EQUAL(makeRequest(true), static_cast<ui8>(TComponentTracingLevels::DynamicNodesOnly));
        UNIT_ASSERT_VALUES_EQUAL(makeRequest(true, true), static_cast<ui8>(TComponentTracingLevels::DynamicNodesOnly));

        TControlBoard::SetValue(
            0,
            runtime.GetAppData().Icb->ViewerControls.LimitTraceVerbosity);
        UNIT_ASSERT_VALUES_EQUAL(makeRequest(true), NWilson::TTraceId::MAX_VERBOSITY);
        UNIT_ASSERT_VALUES_EQUAL(makeRequest(true, true), NWilson::TTraceId::MAX_VERBOSITY);
        UNIT_ASSERT_VALUES_EQUAL(makeRequest(false), static_cast<ui8>(TComponentTracingLevels::DynamicNodesOnly));
        UNIT_ASSERT_VALUES_EQUAL(makeRequest(false, true), static_cast<ui8>(TComponentTracingLevels::DynamicNodesOnly));
    }

    Y_UNIT_TEST(NodeListLocation) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        NActorsInterconnect::TNodeLocation modernLocation;
        modernLocation.SetBridgePileName("pile-1");
        modernLocation.SetDataCenter("sas");
        modernLocation.SetModule("module-1");
        modernLocation.SetRack("rack/a=b");
        modernLocation.SetUnit("42");

        NActorsInterconnect::TNodeLocation legacyLocation;
        legacyLocation.SetDataCenterNum(49); // legacy encoding of "1"
        legacyLocation.SetRoomNum(2);
        legacyLocation.SetRackNum(7);
        legacyLocation.SetBodyNum(3);

        NActorsInterconnect::TNodeLocation partialLocation;
        partialLocation.SetRack("rack-only");

        NActorsInterconnect::TNodeLocation unsetLocation;
        unsetLocation.SetDataCenter("");
        unsetLocation.SetRack("");
        unsetLocation.SetUnit("0");

        auto zeroUnitLocation = modernLocation;
        zeroUnitLocation.SetUnit("0");

        NActorsInterconnect::TNodeLocation zeroNamedLocation;
        zeroNamedLocation.SetDataCenter("0");
        zeroNamedLocation.SetRack("0");
        zeroNamedLocation.SetUnit("1");

        auto legacyZeroLocation = legacyLocation;
        legacyZeroLocation.SetRoomNum(0);
        legacyZeroLocation.SetRackNum(0);
        legacyZeroLocation.SetBodyNum(0);

        NActorsInterconnect::TNodeLocation mixedLocation;
        mixedLocation.SetDataCenterNum(0);
        mixedLocation.SetRack("rack-a");

        const TVector<TNodeLocation> locations = {
            TNodeLocation(modernLocation),
            TNodeLocation(legacyLocation),
            TNodeLocation(partialLocation),
            TNodeLocation(unsetLocation),
            TNodeLocation(zeroUnitLocation),
            TNodeLocation(zeroNamedLocation),
            TNodeLocation(legacyZeroLocation),
            TNodeLocation(mixedLocation),
            TNodeLocation(),
        };
        auto observer = runtime.AddObserver<TEvInterconnect::TEvNodesInfo>([&](TEvInterconnect::TEvNodesInfo::TPtr& event) {
            if (!dynamic_cast<TJsonNodeList*>(runtime.FindActor(event->GetRecipientRewrite()))) {
                return;
            }
            auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
            UNIT_ASSERT(!event->Get()->Nodes.empty());
            const auto sample = event->Get()->Nodes.front();
            for (size_t i = 0; i < locations.size(); ++i) {
                auto& node = nodes->emplace_back(sample);
                node.NodeId = i + 1;
                node.Location = locations[i];
            }
            auto response = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
                IEventHandle::Create(event->Recipient, event->Sender,
                    NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes, std::move(event->Get()->PileMap)),
                    event->Flags, event->Cookie, nullptr, std::move(event->TraceId)));
            event.Swap(response);
        });

        TActorId sender = runtime.AllocateEdgeActor();
        THttpRequest httpReq(HTTP_METHOD_GET);
        auto page = MakeHolder<TMonPage>("viewer", "title");
        TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/json/nodelist", nullptr);
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NMon::TEvHttpInfo>(monReq)));
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);
        observer.Remove();
        const size_t bodyStart = response->Answer.find("\r\n\r\n");
        UNIT_ASSERT(bodyStart != TString::npos);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(response->Answer.substr(bodyStart + 4), &json, true);

        NJson::TJsonValue expectedLocations;
        NJson::ReadJsonTree(R"([
            {"BridgePileName":"pile-1","DataCenter":"sas","Module":"module-1","Rack":"rack/a=b","Unit":"42"},
            {"DataCenter":"1","Module":"2","Rack":"7","Unit":"3"},
            {"Rack":"rack-only"},
            {},
            {"BridgePileName":"pile-1","DataCenter":"sas","Module":"module-1","Rack":"rack/a=b"},
            {"DataCenter":"0","Rack":"0","Unit":"1"},
            {"DataCenter":"1","Module":"0","Rack":"0"}
        ])", &expectedLocations, true);
        const auto& nodes = json.GetArray();
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), locations.size());
        for (size_t i = 0; i < expectedLocations.GetArray().size(); ++i) {
            const auto& fields = nodes[i].GetMap();
            UNIT_ASSERT_VALUES_EQUAL(fields.at("Id").GetUInteger(), i + 1);
            UNIT_ASSERT_VALUES_EQUAL(fields.at("Location"), expectedLocations.GetArray()[i]);
            UNIT_ASSERT(fields.contains("PhysicalLocation"));
        }
        const auto& modernPhysicalLocation = nodes[0].GetMap().at("PhysicalLocation").GetMap();
        UNIT_ASSERT_VALUES_EQUAL(modernPhysicalLocation.at("Location").GetString(),
            "P=pile-1/DC=sas/M=module-1/R=rack/a=b/U=42/");
        UNIT_ASSERT_VALUES_EQUAL(modernPhysicalLocation.at("Body").GetUInteger(), 42);
        const auto& legacyPhysicalLocation = nodes[1].GetMap().at("PhysicalLocation").GetMap();
        UNIT_ASSERT_VALUES_EQUAL(legacyPhysicalLocation.at("DataCenter").GetUInteger(), 49);
        UNIT_ASSERT_VALUES_EQUAL(legacyPhysicalLocation.at("Room").GetUInteger(), 2);
        UNIT_ASSERT_VALUES_EQUAL(legacyPhysicalLocation.at("Rack").GetUInteger(), 7);
        UNIT_ASSERT_VALUES_EQUAL(legacyPhysicalLocation.at("Body").GetUInteger(), 3);
        const auto& unsetPhysicalLocation = nodes[3].GetMap().at("PhysicalLocation").GetMap();
        UNIT_ASSERT_VALUES_EQUAL(unsetPhysicalLocation.at("Location").GetString(), "DC=/R=/U=0/");
        UNIT_ASSERT_VALUES_EQUAL(unsetPhysicalLocation.at("Body").GetUInteger(), 0);
        const auto& legacyZeroPhysicalLocation = nodes[6].GetMap().at("PhysicalLocation").GetMap();
        UNIT_ASSERT_VALUES_EQUAL(legacyZeroPhysicalLocation.at("Location").GetString(), "DC=1/M=0/R=0/U=0/");
        const auto& mixedNode = nodes[expectedLocations.GetArray().size()].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(mixedNode.at("Location").GetMap().at("Rack").GetString(), "rack-a");
        UNIT_ASSERT_VALUES_EQUAL(mixedNode.at("Location").GetMap().size(), 1);
        UNIT_ASSERT(!mixedNode.contains("PhysicalLocation"));
        UNIT_ASSERT(!nodes.back().GetMap().contains("Location"));
        UNIT_ASSERT(!nodes.back().GetMap().contains("PhysicalLocation"));

        const auto schema = TJsonNodeList::GetSwagger()["get"]["responses"]["200"]["content"]["application/json"]["schema"];
        const auto locationSchema = schema["items"]["properties"]["Location"];
        UNIT_ASSERT_VALUES_EQUAL(locationSchema["type"].as<std::string>(), "object");
        const auto locationProperties = locationSchema["properties"];
        UNIT_ASSERT_VALUES_EQUAL(locationProperties.size(), 5);
        for (const auto* field : {"BridgePileName", "DataCenter", "Module", "Rack", "Unit"}) {
            UNIT_ASSERT_VALUES_EQUAL(locationProperties[field]["type"].as<std::string>(), "string");
        }
        for (const auto* field : {"DataCenterNum", "RoomNum", "RackNum", "BodyNum", "Body"}) {
            UNIT_ASSERT(!locationProperties[field]);
        }
    }

    void ChangeListNodes(TEvInterconnect::TEvNodesInfo::TPtr* ev, int nodesTotal) {
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>((*ev)->Get()->Nodes);

        auto sample = *nodes->begin();
        nodes->clear();

        for (int nodeId = 0; nodeId < nodesTotal; nodeId++) {
            nodes->emplace_back(sample);
        }

        auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
            IEventHandle::Create((*ev)->Recipient, (*ev)->Sender, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes))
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
            IEventHandle::Create((*ev)->Recipient, (*ev)->Sender, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes))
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

    void AddSysViewVDisk(NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr* ev, ui32 nodeId, ui32 pdiskId, ui32 vslotId,
                         const TString& statusV2, const TString& state = {}) {
        auto* entry = (*ev)->Get()->Record.AddEntries();
        entry->MutableKey()->SetNodeId(nodeId);
        entry->MutableKey()->SetPDiskId(pdiskId);
        entry->MutableKey()->SetVSlotId(vslotId);
        auto* info = entry->MutableInfo();
        info->SetGroupId(0);
        info->SetGroupGeneration(1);
        info->SetFailRealm(0);
        info->SetFailDomain(0);
        info->SetVDisk(0);
        info->SetAllocatedSize(100);
        info->SetAvailableSize(900);
        info->SetStatusV2(statusV2);
        if (state) {
            info->SetState(state);
        }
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
        auto request = THolder(NActors::NewEvent<NMon::TEvHttpInfo>(monReq));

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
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
        auto request = THolder(NActors::NewEvent<NMon::TEvHttpInfo>(monReq));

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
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
        TString OperationId;
        TString ExecutionId;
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
        if (args.OperationId) {
            jsonRequest["operation_id"] = args.OperationId;
        }
        if (args.ExecutionId) {
            jsonRequest["execution_id"] = args.ExecutionId;
        }
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/query?timeout=600000", NJson::WriteJson(jsonRequest, false), &responseStream, headers);
        UNIT_ASSERT_EQUAL(statusCode, HTTP_OK);
        return NJson::ReadJsonTree(&responseStream, /* throwOnError = */ true);
    }

    void CreateUser(TClient& client) {
        client.CreateUser("/Root", "username", "password");
        const auto alterAttrsStatus = client.AlterUserAttributes("/", "Root", {
            { "folder_id", "test_folder_id" },
            { "database_id", "test_database_id" },
        });
        UNIT_ASSERT_EQUAL(alterAttrsStatus, NMsgBusProxy::MSTATUS_OK);
    }

    void GrantConnect(TClient& client) {
        client.GrantConnect("username");
        const auto grantStatus = client.Grant("/", "Root", "username", NACLib::EAccessRights::DescribeSchema);
        UNIT_ASSERT_EQUAL(grantStatus, NMsgBusProxy::MSTATUS_OK);
    }

    void GrantRead(TClient& client) {
        CreateUser(client);
        GrantConnect(client);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);
    }

   TKeepAliveHttpClient::THttpCode PostOffsetCommit(TKeepAliveHttpClient& httpClient,
                                                    const TString& token,
                                                    const TString& database = "/Root",
                                                    const TString& path = "/Root/topic1",
                                                    const TString& consumer = "consumer1",
                                                    const i32 partition_id = 0,
                                                    const i32 offset = 0) {
        NJson::TJsonValue jsonRequest;
        jsonRequest["database"] = database;
        jsonRequest["path"] = path;
        jsonRequest["consumer"] = consumer;
        jsonRequest["partition_id"] = partition_id;
        jsonRequest["offset"] = offset;
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = token;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/commit_offset", NJson::WriteJson(jsonRequest, false), &responseStream, headers);
        return statusCode;
    }

    class TDatabaseAliasTicketParser : public TActor<TDatabaseAliasTicketParser> {
    public:
        TDatabaseAliasTicketParser() : TActor(&TDatabaseAliasTicketParser::StateFunc) {}

        void Handle(TEvTicketParser::TEvAuthorizeTicket::TPtr& ev) {
            const TCgiParameters paths("database=/alias&path=/alias/a,/alias/b&topic=relative");
            const auto normalizer = std::make_shared<const std::function<TString(TStringBuf)>>(
                [normalizer = AppData()->GetPathNormalizer()](TStringBuf path) { return normalizer->NormalizePath(path); });
            UNIT_ASSERT_VALUES_EQUAL(NormalizePathParameters(paths, normalizer).Get("path"), "/Root/a,/alias/b");
            UNIT_ASSERT_VALUES_EQUAL(NormalizePathParameters(paths, normalizer, true).Get("path"), "/Root/a,/Root/b");
            UNIT_ASSERT_VALUES_EQUAL(NormalizePathParameters(paths, normalizer).Get("topic"), "relative");
            NJson::TJsonValue jsonPaths;
            UNIT_ASSERT(NJson::ReadJsonTree(R"({"database":"/alias","path":["/alias/a","/alias/b"],"message":"/alias"})", &jsonPaths));
            NormalizePathParameters(jsonPaths, normalizer);
            UNIT_ASSERT_VALUES_EQUAL(jsonPaths["database"].GetString(), "/Root");
            UNIT_ASSERT_VALUES_EQUAL(jsonPaths["path"][0].GetString(), "/Root/a");
            UNIT_ASSERT_VALUES_EQUAL(jsonPaths["path"][1].GetString(), "/Root/b");
            UNIT_ASSERT_VALUES_EQUAL(jsonPaths["message"].GetString(), "/alias");
            jsonPaths["path"] = "/alias/a,/alias/b";
            NormalizePathParameters(jsonPaths, normalizer, true);
            UNIT_ASSERT_VALUES_EQUAL(jsonPaths["path"].GetString(), "/Root/a,/Root/b");

            const auto& request = *ev->Get();
            const TString allowedDatabase = request.Ticket == VALID_TOKEN ? "/Root" : "/Other";
            if (request.Ticket != ROOT_TOKEN && (request.Database != allowedDatabase
                || (request.Ticket != VALID_TOKEN && request.Ticket != "Bearer other-db"))) {
                TEvTicketParser::TError error;
                error.Message = "Token is not valid for this database";
                error.Retryable = false;
                Send(ev->Sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicketResult>(request.Ticket, error));
                return;
            }
            NACLib::TUserToken::TUserTokenInitFields fields;
            fields.UserSID = request.Ticket == ROOT_TOKEN ? ROOT_TOKEN : "username";
            auto token = MakeIntrusive<NACLib::TUserToken>(fields);
            token->SaveSerializationInfo();
            Send(ev->Sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicketResult>(request.Ticket, token));
        }

        STFUNC(StateFunc) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTicketParser::TEvAuthorizeTicket, Handle);
            }
        }
    };

    Y_UNIT_TEST(DatabaseAlias) {
        TPortManager ports;
        const ui16 monPort = ports.GetPort(8765);
        auto settings = TServerSettings(ports.GetPort(2134));
        settings.InitKikimrRunConfig()
            .SetNodeCount(1)
            .SetUseRealThreads(true)
            .SetDomainName("Root")
            .SetUseSectorMap(true)
            .SetMonitoringPortOffset(monPort, true);
        auto* rule = settings.AppConfig->MutableResourcePathPrefixMapping()->AddRules();
        rule->SetSrc("/alias");
        rule->SetDst("/Root");
        settings.FeatureFlags.SetEnableExtraSidsControlForHttpViewer(true);
        auto* security = settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        security->SetEnforceUserTokenCheckRequirement(true);
        security->ClearDefaultUserSIDs();
        security->AddAdministrationAllowedSIDs(ROOT_TOKEN);
        security->AddMonitoringAllowedSIDs(ROOT_TOKEN);
        security->AddViewerAllowedSIDs(ROOT_TOKEN);
        security->AddDatabaseAllowedSIDs("username");
        settings.CreateTicketParser = [](const TTicketParserSettings&) -> IActor* { return new TDatabaseAliasTicketParser; };
        TServer server(settings);
        server.EnableGRpc(ports.GetPort(2135));
        TClient client(settings);
        client.SetSecurityToken(ROOT_TOKEN);
        client.InitRootScheme();
        GrantRead(client);
        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);

        TKeepAliveHttpClient::THeaders headers;
        headers["Authorization"] = VALID_TOKEN;
        TStringStream response;
        const auto status = httpClient.DoGet("/viewer/tenantinfo?database=/alias&direct=true", &response, headers);
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);
        const auto json = NJson::ReadJsonTree(&response, true);
        UNIT_ASSERT_VALUES_EQUAL(json["TenantInfo"][0]["Name"].GetString(), "/alias");

        for (bool authenticated : {false, true}) {
            TStringStream caps;
            UNIT_ASSERT_VALUES_EQUAL(httpClient.DoGet("/viewer/capabilities?database=/alias&direct=true", &caps,
                authenticated ? headers : TKeepAliveHttpClient::THeaders{}), HTTP_OK);
            const auto result = NJson::ReadJsonTree(&caps, true);
            UNIT_ASSERT_VALUES_EQUAL(result["Capabilities"]["/viewer/tenantinfo"].GetUInteger(), 10);
            UNIT_ASSERT_VALUES_EQUAL(result["Settings"]["Database"].Has("BridgeModeEnabled"), authenticated);
        }

        NJson::TJsonReaderConfig describeJsonConfig;
        describeJsonConfig.DontValidateUtf8 = true; // Describe includes binary ACL fields.
        for (const auto* cache : {"never", "only"}) {
            TStringStream describeResponse;
            const auto describeStatus = httpClient.DoGet(TStringBuilder() << "/viewer/describe?database=/alias&path=/alias&direct=true&ask_scheme_cache=" << cache, &describeResponse, headers);
            UNIT_ASSERT_VALUES_EQUAL(describeStatus, HTTP_OK);
            const auto describeJson = NJson::ReadJsonTree(&describeResponse, &describeJsonConfig, true);
            UNIT_ASSERT_VALUES_EQUAL(describeJson["Path"].GetString(), "/alias");
        }

        TStringStream relativeResponse;
        UNIT_ASSERT_VALUES_EQUAL(httpClient.DoGet("/viewer/describe?database=/alias&path=/alias&direct=true", &relativeResponse, headers), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(&relativeResponse, &describeJsonConfig, true)["Path"].GetString(), "/alias");

        headers["Content-Type"] = "application/json";
        TStringStream postResponse;
        UNIT_ASSERT_VALUES_EQUAL(httpClient.DoPost("/viewer/describe?direct=true", R"({"database":"/alias","path":"/alias"})", &postResponse, headers), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(&postResponse, &describeJsonConfig, true)["Path"].GetString(), "/alias");

        headers["Content-Type"] = "application/x-www-form-urlencoded";
        TStringStream formResponse;
        UNIT_ASSERT_VALUES_EQUAL(httpClient.DoPost("/viewer/describe?direct=true", "database=/alias&path=/alias", &formResponse, headers), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(&formResponse, &describeJsonConfig, true)["Path"].GetString(), "/alias");

        TStringStream directoryResponse;
        UNIT_ASSERT_VALUES_EQUAL(httpClient.DoGet("/scheme/directory?database=/alias&path=/alias&direct=true", &directoryResponse, headers), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(&directoryResponse, true)["self"]["name"].GetString(), "alias");
        headers["Authorization"] = ROOT_TOKEN;
        for (const auto* parameter : {"tenant", "path"}) {
            TStringStream tenantResponse;
            UNIT_ASSERT_VALUES_EQUAL(httpClient.DoGet(TStringBuilder() << "/viewer/tenantinfo?" << parameter << "=/alias&direct=true", &tenantResponse, headers), HTTP_OK);
            UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(&tenantResponse, true)["TenantInfo"][0]["Name"].GetString(), "/alias");
        }
        headers["Authorization"] = "Bearer other-db";
        TStringStream deniedResponse;
        UNIT_ASSERT_VALUES_EQUAL(httpClient.DoGet("/viewer/whoami?database=/alias", &deniedResponse, headers), HTTP_FORBIDDEN);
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
        GrantRead(client);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericWrite);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);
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

    void StorageSpaceTest(const TString& withValue, const NKikimrWhiteboard::EFlag diskSpace, const ui64 used, const ui64 limit,
            const bool isExpectingGroup, const std::optional<TString> expectedGroupDiskSpace = {}) {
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
        auto request = THolder(NActors::NewEvent<NMon::TEvHttpInfo>(monReq));

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            Y_UNUSED(ev);
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                auto *x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                ChangeVDiskStateResponse(x, diskSpace, used, limit);
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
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

        if (isExpectingGroup) {
            const auto& storageGroups = json["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(storageGroups.size(), 1);
            const auto& group = storageGroups[0];
            if (expectedGroupDiskSpace) {
                UNIT_ASSERT(group.GetMap().contains("DiskSpace"));
                UNIT_ASSERT_VALUES_EQUAL(group["DiskSpace"].GetString(), *expectedGroupDiskSpace);
            } else {
                UNIT_ASSERT(!group.GetMap().contains("DiskSpace"));
            }
        }
    }

    Y_UNIT_TEST(NbsStorageDiscovery) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        enum class EMode { RealController, Configured, Legacy };
        EMode mode = EMode::RealController;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                if (mode == EMode::Configured) {
                    record.SetHasDDiskPools(true);
                } else if (mode == EMode::Legacy) {
                    record.ClearHasDDiskPools();
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        for (EMode responseMode : {EMode::RealController, EMode::Configured, EMode::Legacy}) {
            mode = responseMode;
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                "GET /storage/nbs HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(result->Response->Body, &json));
            UNIT_ASSERT(json.Has("Configured"));
            if (mode == EMode::Legacy) {
                UNIT_ASSERT_VALUES_EQUAL(json["Configured"].GetType(), NJson::JSON_NULL);
            } else {
                UNIT_ASSERT(json["Configured"].IsBoolean());
                UNIT_ASSERT_VALUES_EQUAL(json["Configured"].GetBoolean(), mode == EMode::Configured);
            }
        }
    }

    Y_UNIT_TEST(StorageGroupOutputWithoutFilterNoDepends)
    {
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Green, 10, 100, true, "Green");
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Red, 90, 100, true, "Red");
    }

    Y_UNIT_TEST(StorageGroupOutputWithSpaceCheckDependsOnVDiskSpaceStatus)
    {
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 10, 100, false);
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Red, 10, 100, true, "Red");
    }

    Y_UNIT_TEST(StorageGroupOutputWithSpaceCheckDependsOnUsage)
    {
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 70, 100, false);
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 80, 100, true, "Green");
        StorageSpaceTest("space", NKikimrWhiteboard::EFlag::Green, 90, 100, true, "Green");
    }

    Y_UNIT_TEST(StorageGroupOutputFlagMatchesWorstVDiskFlag)
    {
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Grey, 10, 100, true, std::nullopt);
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Green, 10, 100, true, "Green");
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Yellow, 10, 100, true, "Yellow");
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Orange, 10, 100, true, "Orange");
        StorageSpaceTest("all", NKikimrWhiteboard::EFlag::Red, 10, 100, true, "Red");
    }

    void CheckStorageLimitWithGroupSizeInUnits(bool enforcedSlotSize, bool cluster = false,
            std::optional<ui64> userChunkPoolSize = {}, bool overflowingQuota = false,
            ui64 tablesSize = 0, ui64 topicsSize = 0, std::optional<TString> poolUsageKind = "ssd",
            TString expectedTablesStorageType = "SSD")
    {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        struct TGroup {
            ui32 PDiskId;
            ui32 PoolId;
            ui32 SizeInUnits;
        };
        // Nominal sizes below apply when EnforcedDynamicSlotSize is absent.
        const std::array<TGroup, 5> groups = {{
            {1, 1, 5}, // ceil(5 / 3) slots = 200 bytes
            {1, 1, 1}, // same PDisk, one slot = 100 bytes
            {2, 2, overflowingQuota ? ui32{1} << 24 : 9}, // fixed capacity unit = 150 bytes, group quota = 1350 bytes
            {3, 2, 4}, // default slot count (16), weight 2 = 200 bytes
            {4, 2, 0}, // unspecified units default to 1 = 100 bytes
        }};
        const std::array<TString, 2> poolKinds = {"ssd", "hdd"};

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvSchemeShard::EvDescribeSchemeResult: {
                    auto* response = ev->Get<TEvSchemeShard::TEvDescribeSchemeResult>();
                    auto* domain = response->MutableRecord()->MutablePathDescription()->MutableDomainDescription();
                    domain->ClearStoragePools();
                    for (const auto& kind : poolKinds) {
                        auto* pool = domain->AddStoragePools();
                        pool->SetName(kind);
                        pool->SetKind(kind);
                    }
                    if (tablesSize || topicsSize) {
                        auto* diskSpaceUsage = domain->MutableDiskSpaceUsage();
                        if (poolUsageKind) {
                            auto* poolUsage = diskSpaceUsage->AddStoragePoolsUsage();
                            poolUsage->SetPoolKind(*poolUsageKind);
                            poolUsage->SetTotalSize(tablesSize);
                        } else {
                            diskSpaceUsage->MutableTables()->SetTotalSize(tablesSize);
                        }
                        diskSpaceUsage->MutableTopics()->SetDataSize(topicsSize);
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetStoragePoolsResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                    record.ClearEntries();
                    for (ui32 i = 0; i < poolKinds.size(); ++i) {
                        auto* pool = record.AddEntries();
                        pool->MutableKey()->SetStoragePoolId(i + 1);
                        pool->MutableInfo()->SetName(poolKinds[i]);
                        pool->MutableInfo()->SetKind(poolKinds[i]);
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetStorageStatsResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetStorageStatsResponse>()->Record;
                    record.ClearEntries();
                    for (const auto& kind : poolKinds) {
                        auto* stats = record.AddEntries();
                        stats->SetPDiskFilter("Type:" + to_upper(kind));
                        stats->SetErasureSpecies("mirror-3-dc");
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetPDisksResponse>()->Record;
                    record.ClearEntries();
                    for (ui32 id = 1; id <= 4; ++id) {
                        auto* pdisk = record.AddEntries();
                        pdisk->MutableKey()->SetNodeId(runtime.GetNodeId(0));
                        pdisk->MutableKey()->SetPDiskId(id);
                        auto* info = pdisk->MutableInfo();
                        info->SetType(id == 1 ? "SSD" : "HDD");
                        info->SetTotalSize(1600);
                        info->SetExpectedSlotCount(id == 3 ? 0 : 16);
                        info->SetSlotSizeInUnits(id == 1 ? 3 : id == 4 ? 0 : 2);
                        if (enforcedSlotSize && id != 4) {
                            info->SetEnforcedDynamicSlotSize(80);
                        }
                        if (id == 2) {
                            info->SetExpectedSlotSize(150);
                            if (overflowingQuota) {
                                info->SetExpectedSlotSize(ui64{1} << 40);
                                if (enforcedSlotSize) {
                                    info->SetEnforcedDynamicSlotSize(ui64{1} << 40);
                                }
                            }
                            if (userChunkPoolSize) {
                                info->SetUserChunkPoolSize(*userChunkPoolSize);
                            }
                        }
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetGroupsResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                    record.ClearEntries();
                    for (ui32 i = 0; i < groups.size(); ++i) {
                        auto* group = record.AddEntries();
                        group->MutableKey()->SetGroupId(i + 1);
                        group->MutableInfo()->SetStoragePoolId(groups[i].PoolId);
                        group->MutableInfo()->SetGroupSizeInUnits(groups[i].SizeInUnits);
                        group->MutableInfo()->SetErasureSpeciesV2("mirror-3-dc");
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetVSlotsResponse>()->Record;
                    record.ClearEntries();
                    for (ui32 i = 0; i < groups.size(); ++i) {
                        auto* vslot = record.AddEntries();
                        vslot->MutableKey()->SetNodeId(runtime.GetNodeId(0));
                        vslot->MutableKey()->SetPDiskId(groups[i].PDiskId);
                        vslot->MutableKey()->SetVSlotId(i + 1);
                        vslot->MutableInfo()->SetGroupId(i + 1);
                        vslot->MutableInfo()->SetAllocatedSize(10);
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        const TString path = cluster
            ? "/viewer/cluster?use_cache=false&use_health_check=false&offload_merge=false"
            : "/viewer/tenantinfo?storage=true&use_cache=false";
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Response->Status, "200", result->Response->Body);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const ui64 fixedQuota = overflowingQuota ? userChunkPoolSize.value_or(Max<ui64>())
            : Min<ui64>((enforcedSlotSize ? 80 : 150) * 9, userChunkPoolSize.value_or(Max<ui64>()));
        const bool saturatedQuota = overflowingQuota && !userChunkPoolSize;
        if (cluster) {
            const auto& stats = json["StorageStats"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(stats.size(), 2);
            for (const auto& entry : stats) {
                const auto& type = entry["PDiskFilter"].GetString();
                UNIT_ASSERT(type == "Type:SSD" || type == "Type:HDD");
                UNIT_ASSERT_VALUES_EQUAL(entry["CurrentAllocatedSize"].GetString(), type == "Type:SSD" ? "20" : "30");
                const TString expectedAvailable = type == "Type:SSD"
                    ? (enforcedSlotSize ? "220" : "280")
                    : ToString(saturatedQuota ? Max<ui64>()
                        : (fixedQuota > 10 ? fixedQuota - 10 : 0) + (enforcedSlotSize ? 240 : 280));
                UNIT_ASSERT_VALUES_EQUAL(entry["CurrentAvailableSize"].GetString(), expectedAvailable);
            }
            return;
        }
        const auto& tenants = json["TenantInfo"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(tenants.size(), 1);
        const auto& tenant = tenants[0];
        const auto& storage = tenant["DatabaseStorage"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(tenant["StorageAllocatedLimit"].GetString(),
            ToString(saturatedQuota ? Max<ui64>() : fixedQuota + (enforcedSlotSize ? 500 : 600)));
        UNIT_ASSERT_VALUES_EQUAL(tenant["StorageAllocatedSize"].GetString(), "50");
        UNIT_ASSERT_VALUES_EQUAL(storage.size(), 2);
        for (const auto& usage : storage) {
            const auto& type = usage["Type"].GetString();
            UNIT_ASSERT(type == "SSD" || type == "HDD");
            const TString expectedLimit = type == "SSD"
                ? (enforcedSlotSize ? "240" : "300")
                : ToString(saturatedQuota ? Max<ui64>() : fixedQuota + (enforcedSlotSize ? 260 : 300));
            UNIT_ASSERT_VALUES_EQUAL(usage["Limit"].GetString(), expectedLimit);
            UNIT_ASSERT_VALUES_EQUAL(usage["Size"].GetString(), type == "SSD" ? "20" : "30");
        }
        if (tablesSize || topicsSize) {
            const auto& tablesStorage = tenant["TablesStorage"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(tablesStorage.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(tablesStorage[0]["Type"].GetString(), expectedTablesStorageType);
            UNIT_ASSERT_VALUES_EQUAL(tablesStorage[0]["Size"].GetString(), ToString(tablesSize + topicsSize));
        }
    }

    NKikimrBridge::TDatabaseSynchronization& AddBridgePoolSnapshotRow(NKikimrBridge::TStorageState& state, ui64 poolId, const TString& name,
            NKikimrBridge::EStorageMode mode, const TString& pile, NKikimrBridge::ESynchronizationStatus status) {
        auto* row = state.MutableDatabases()->add_databases();
        auto* pool = row->add_storage_pools();
        pool->mutable_id()->set_box_id(1);
        pool->mutable_id()->set_pool_id(poolId);
        pool->set_name(name);
        row->set_storage_mode(mode);
        row->set_pile_name(pile);
        auto* counts = row->mutable_groups();
        if (mode == NKikimrBridge::BRIDGED && status != NKikimrBridge::NOT_REQUIRED) {
            counts->set_required(1);
            counts->set_synced(status == NKikimrBridge::SYNCED);
            counts->set_syncing(status == NKikimrBridge::SYNCING);
            counts->set_pending(status == NKikimrBridge::PENDING);
            counts->set_unknown(status == NKikimrBridge::UNKNOWN);
        }
        return *row;
    }

    Y_UNIT_TEST(BridgeDatabaseStoragePoolUnion) {
        NKikimrBridge::TStorageState state;
        state.SetStatus(Ydb::StatusIds::SUCCESS);
        AddBridgePoolSnapshotRow(state, 10, "bridge-pool", NKikimrBridge::BRIDGED, "pile0", NKikimrBridge::SYNCED);
        AddBridgePoolSnapshotRow(state, 10, "bridge-pool", NKikimrBridge::BRIDGED, "pile2", NKikimrBridge::SYNCING);
        AddBridgePoolSnapshotRow(state, 20, "own-ordinary", NKikimrBridge::ORDINARY, "pile2", NKikimrBridge::NOT_REQUIRED);
        const TBridgeStorageSnapshot snapshot(state);
        UNIT_ASSERT(snapshot.IsValid());
        UNIT_ASSERT_VALUES_EQUAL(state.OwnersSize(), 0);
        const auto shared = snapshot.Resolve(THashSet<TString>{"bridge-pool"});
        UNIT_ASSERT(shared);
        UNIT_ASSERT(shared->Mode == NKikimrBridge::BRIDGED);
        UNIT_ASSERT(shared->GetStatus() == NKikimrBridge::SYNCING);
        const auto ordinary = snapshot.Resolve(THashSet<TString>{"own-ordinary"});
        UNIT_ASSERT(ordinary);
        UNIT_ASSERT(ordinary->Mode == NKikimrBridge::ORDINARY);
        UNIT_ASSERT(ordinary->GetStatus() == NKikimrBridge::NOT_REQUIRED);

        const TPathId databaseKey(1, 10);
        const TPathId resourceKey(1, 20);
        NSchemeCache::TSchemeCacheNavigate::TEntry database;
        database.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        database.DomainInfo = new NSchemeCache::TDomainInfo(databaseKey, resourceKey);
        auto* description = new NSchemeCache::TSchemeCacheNavigate::TDomainDescription();
        description->Description.AddStoragePools()->SetName("own-ordinary");
        description->Description.AddStoragePools()->SetName("bridge-pool");
        database.DomainDescription = description;
        NSchemeCache::TSchemeCacheNavigate::TEntry resource;
        resource.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        resource.DomainInfo = new NSchemeCache::TDomainInfo(resourceKey, resourceKey);
        description = new NSchemeCache::TSchemeCacheNavigate::TDomainDescription();
        description->Description.AddStoragePools()->SetName("bridge-pool");
        resource.DomainDescription = description;
        const auto pools = GetBridgeDatabaseStoragePools(database, &resource);
        UNIT_ASSERT(pools);
        UNIT_ASSERT_VALUES_EQUAL(pools->size(), 2);
        const auto mixed = snapshot.Resolve(*pools);
        UNIT_ASSERT(mixed);
        UNIT_ASSERT(mixed->Mode == NKikimrBridge::MIXED);
        UNIT_ASSERT(mixed->GetStatus() == NKikimrBridge::SYNCING);
        UNIT_ASSERT_VALUES_EQUAL(mixed->Groups.Required, 2);
        UNIT_ASSERT(!GetBridgeDatabaseStoragePools(database));
        resource.DomainInfo = new NSchemeCache::TDomainInfo(TPathId(1, 30), TPathId(1, 30));
        UNIT_ASSERT(!GetBridgeDatabaseStoragePools(database, &resource));
        UNIT_ASSERT(!snapshot.Resolve(THashSet<TString>{}));
        UNIT_ASSERT(!snapshot.Resolve(THashSet<TString>{"missing"}));
        AddBridgePoolSnapshotRow(state, 30, "bridge-pool", NKikimrBridge::BRIDGED, "pile0", NKikimrBridge::SYNCED);
        const TBridgeStorageSnapshot ambiguous(state);
        UNIT_ASSERT(!ambiguous.Resolve(THashSet<TString>{"bridge-pool"}));
        UNIT_ASSERT(ambiguous.Resolve(THashSet<TString>{"own-ordinary"}));
    }

    Y_UNIT_TEST(TenantInfoBridgeStorage) {
        TPortManager ports;
        auto settings = TServerSettings(ports.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        auto& appData = runtime.GetAppData();
        appData.BridgeModeEnabled = true;
        const auto sender = runtime.AllocateEdgeActor();

        auto mode = NKikimrBridge::BRIDGED;
        bool hasMetrics = true;
        bool firstPileSynced = false;
        bool pendingEstimated = true;
        ui64 rate = 100;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySetResult &&
                    dynamic_cast<TViewerPipeClient*>(runtime.FindActor(ev->GetRecipientRewrite()))) {
                auto& entry = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySetResult>()->Request->ResultSet.front();
                auto* description = new NSchemeCache::TSchemeCacheNavigate::TDomainDescription();
                if (entry.DomainDescription) {
                    description->Description.CopyFrom(entry.DomainDescription->Description);
                }
                description->Description.ClearStoragePools();
                description->Description.AddStoragePools()->SetName("database-pool");
                entry.DomainDescription = description;
            }
            if (ev->GetTypeRewrite() != TEvBlobStorage::EvControllerQueryBridgeStorage) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            UNIT_ASSERT(ev->Get<TEvBlobStorage::TEvControllerQueryBridgeStorage>()->Record.GetView() ==
                NKikimrBridge::TStorageQuery::DATABASES);
            UNIT_ASSERT(ev->Get<TEvBlobStorage::TEvControllerQueryBridgeStorage>()->Record.GetGroupByStoragePool());
            UNIT_ASSERT(ev->Get<TEvBlobStorage::TEvControllerQueryBridgeStorage>()->Record.GetIncludeSyncMetrics());
            auto result = std::make_unique<TEvBlobStorage::TEvControllerQueryBridgeStorageResult>();
            auto& record = result->Record;
            if (mode == NKikimrBridge::STORAGE_MODE_UNSPECIFIED) {
                record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
            } else {
                record.SetStatus(Ydb::StatusIds::SUCCESS);
                auto& first = AddBridgePoolSnapshotRow(record, 10, "database-pool", mode, "pile1",
                    firstPileSynced ? NKikimrBridge::SYNCED : NKikimrBridge::SYNCING);
                if (hasMetrics && mode == NKikimrBridge::BRIDGED) {
                    first.set_remaining_bytes(firstPileSynced ? 0 : 1200);
                    first.set_remaining_bytes_complete(true);
                    first.set_copy_bytes_per_second(firstPileSynced ? 0 : rate);
                }
                auto& pending = AddBridgePoolSnapshotRow(record, 10, "database-pool", mode, "pile2", NKikimrBridge::PENDING);
                if (hasMetrics && mode == NKikimrBridge::BRIDGED) {
                    if (pendingEstimated) {
                        pending.set_remaining_bytes(300);
                        pending.set_remaining_bytes_complete(true);
                    }
                    pending.set_copy_bytes_per_second(0);
                }
            }
            runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), result.release(), 0, ev->Cookie));
            return TTestActorRuntime::EEventAction::DROP;
        });

        auto getTenant = [&] {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                "GET /viewer/tenantinfo HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, "200", response->Response->Body);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            const auto& tenants = json["TenantInfo"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(tenants.size(), 1);
            return tenants.front();
        };
        auto tenant = getTenant();
        UNIT_ASSERT(tenant["BridgeMode"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "SYNCING");
        const auto& sync = tenant["BridgeSync"];
        const auto& counts = sync["GroupCountsBySyncStatus"];
        UNIT_ASSERT_VALUES_EQUAL(counts["SYNCED"].GetStringRobust(), "0");
        UNIT_ASSERT_VALUES_EQUAL(counts["SYNCING"].GetStringRobust(), "1");
        UNIT_ASSERT_VALUES_EQUAL(counts["PENDING"].GetStringRobust(), "1");
        UNIT_ASSERT_VALUES_EQUAL(counts["UNKNOWN"].GetStringRobust(), "0");
        UNIT_ASSERT_VALUES_EQUAL(sync["BytesRemaining"].GetStringRobust(), "1500");
        UNIT_ASSERT(sync["BytesRemainingComplete"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(sync["BytesPerSecond"].GetStringRobust(), "100");
        UNIT_ASSERT_VALUES_EQUAL(sync["SecondsLeft"].GetStringRobust(), "15");

        rate = 0;
        tenant = getTenant();
        UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSync"]["BytesPerSecond"].GetStringRobust(), "0");
        UNIT_ASSERT(!tenant["BridgeSync"].Has("SecondsLeft"));
        rate = 100;
        pendingEstimated = false;
        tenant = getTenant();
        UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSync"]["BytesRemaining"].GetStringRobust(), "1200");
        UNIT_ASSERT(tenant["BridgeSync"].Has("BytesRemainingComplete"));
        UNIT_ASSERT(!tenant["BridgeSync"]["BytesRemainingComplete"].GetBoolean());
        UNIT_ASSERT(!tenant["BridgeSync"].Has("SecondsLeft"));

        firstPileSynced = true;
        tenant = getTenant();
        UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "PENDING");
        UNIT_ASSERT(!tenant["BridgeSync"].Has("BytesRemaining"));
        UNIT_ASSERT(!tenant["BridgeSync"].Has("SecondsLeft"));

        hasMetrics = false; // a controller that only provides group counts
        tenant = getTenant();
        UNIT_ASSERT(tenant["BridgeSync"].Has("GroupCountsBySyncStatus"));
        UNIT_ASSERT(!tenant["BridgeSync"].Has("BytesRemaining"));
        UNIT_ASSERT(!tenant["BridgeSync"].Has("BytesPerSecond"));
        UNIT_ASSERT(!tenant["BridgeSync"].Has("SecondsLeft"));

        mode = NKikimrBridge::ORDINARY;
        tenant = getTenant();
        UNIT_ASSERT(tenant.Has("BridgeMode"));
        UNIT_ASSERT(!tenant["BridgeMode"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "NOT_REQUIRED");
        UNIT_ASSERT(!tenant.Has("BridgeSync"));

        mode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;
        tenant = getTenant();
        UNIT_ASSERT(!tenant.Has("BridgeMode"));
        UNIT_ASSERT(!tenant.Has("BridgeSyncStatus"));
        UNIT_ASSERT(!tenant.Has("BridgeSync"));
    }

    enum class EBridgeStorageScopeCase {
        Dedicated,
        CachedCapabilities,
        PoolCapabilities,
        Shared,
        SharedOnly,
        SharedMixed,
        MissingPool,
        AmbiguousPool,
        MissingMetadata,
        MissingResourceMetadata,
        EmptyPools,
        EmptyResult,
    };

    void CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase testCase) {
        TPortManager ports;
        auto settings = TServerSettings(ports.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        auto& appData = runtime.GetAppData();
        appData.BridgeModeEnabled = true;
        const auto root = appData.DomainsInfo->GetDomain()->SchemeRoot;
        const TPathId databaseKey(root, 10);
        const TPathId resourceKey(root, 20);
        const TPathId rootKey(root, 1);
        const bool shared = testCase == EBridgeStorageScopeCase::Shared ||
            testCase == EBridgeStorageScopeCase::SharedOnly || testCase == EBridgeStorageScopeCase::SharedMixed ||
            testCase == EBridgeStorageScopeCase::MissingResourceMetadata;
        const bool unavailable = testCase == EBridgeStorageScopeCase::MissingPool ||
            testCase == EBridgeStorageScopeCase::AmbiguousPool || testCase == EBridgeStorageScopeCase::MissingMetadata ||
            testCase == EBridgeStorageScopeCase::MissingResourceMetadata;
        const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(0), 0);
        runtime.RegisterService(MakeViewerID(runtime.GetNodeId(0)), viewerId, 0);
        const auto* viewerActor = runtime.FindActor(viewerId);
        const auto isViewerReply = [&](const auto& ev) { return runtime.FindActor(ev->GetRecipientRewrite()) == viewerActor; };
        THashSet<TActorId> actors;
        ui32 bridgeRequests = 0;
        ui32 groupResponses = 0;
        ui32 poolResponses = 0;
        bool expectFilterPools = false;
        auto staticMode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;
        auto reportStatus = Ydb::StatusIds::SUCCESS;
        bool sharedPoolBridged = true;
        auto mode = testCase == EBridgeStorageScopeCase::SharedMixed ? NKikimrBridge::MIXED : NKikimrBridge::BRIDGED;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySet &&
                    dynamic_cast<TViewerPipeClient*>(runtime.FindActor(ev->Sender))) {
                actors.insert(ev->Sender);
                auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
                request->ResultSet.resize(1);
                auto& entry = request->ResultSet.front();
                const auto& incoming = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request->ResultSet.front();
                request->UserToken = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request->UserToken;
                const TString path = CanonizePath(incoming.Path);
                const bool resource = incoming.TableId.PathId == resourceKey || path == "/Root/shared";
                const bool domainRoot = path == "/Root";
                entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
                entry.Path = SplitPath(domainRoot ? "/Root" : resource ? "/Root/shared" : "/Root/db");
                entry.SecurityObject = new TSecurityObject("database-owner", {}, true);
                entry.SecurityObject->AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, "database-reader");
                entry.TableId.PathId = domainRoot ? rootKey : resource ? resourceKey : databaseKey;
                auto* domain = new NSchemeCache::TDomainInfo(entry.TableId.PathId,
                    domainRoot ? rootKey : shared ? resourceKey : databaseKey);
                domain->Params.SetHive(appData.DomainsInfo->GetHive());
                domain->Params.SetSchemeShard(root);
                entry.DomainInfo = domain;
                if (testCase != EBridgeStorageScopeCase::MissingMetadata &&
                        !(resource && testCase == EBridgeStorageScopeCase::MissingResourceMetadata)) {
                    auto* description = new NSchemeCache::TSchemeCacheNavigate::TDomainDescription();
                    if (testCase != EBridgeStorageScopeCase::EmptyPools &&
                            (domainRoot || resource || testCase != EBridgeStorageScopeCase::SharedOnly)) {
                        description->Description.AddStoragePools()->SetName(domainRoot ? "root-pool"
                            : resource ? "shared-pool" : "database-pool");
                        if (!domainRoot && !resource && mode == NKikimrBridge::MIXED) {
                            description->Description.AddStoragePools()->SetName("database-ordinary-pool");
                        }
                    }
                    entry.DomainDescription = description;
                }
                runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                    NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(TAutoPtr(request.release())), 0, ev->Cookie));
                return TTestActorRuntime::EEventAction::DROP;
            }
            if (ev->GetTypeRewrite() == NConsole::TEvConsole::EvListTenantsResponse &&
                    dynamic_cast<TViewerPipeClient*>(runtime.FindActor(ev->GetRecipientRewrite()))) {
                actors.insert(ev->GetRecipientRewrite());
                Ydb::Cms::ListDatabasesResult databases;
                databases.add_paths("/Root/db");
                ev->Get<NConsole::TEvConsole::TEvListTenantsResponse>()->Record.MutableResponse()
                    ->mutable_operation()->mutable_result()->PackFrom(databases);
            }
            if (ev->GetTypeRewrite() == TEvStateStorage::EvBoardInfo &&
                    actors.contains(ev->GetRecipientRewrite()) &&
                    ev->Get<TEvStateStorage::TEvBoardInfo>()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                runtime.Send(IEventHandle::Create(ev->GetRecipientRewrite(), ev->Sender,
                    NActors::NewEvent<TEvStateStorage::TEvBoardInfo>(TEvStateStorage::TEvBoardInfo::EStatus::Ok,
                        ev->Get<TEvStateStorage::TEvBoardInfo>()->Path), 0, ev->Cookie));
                return TTestActorRuntime::EEventAction::DROP;
            }
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse &&
                    (actors.contains(ev->GetRecipientRewrite()) || isViewerReply(ev))) {
                ++groupResponses;
            }
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse &&
                    (actors.contains(ev->GetRecipientRewrite()) || isViewerReply(ev))) {
                ++poolResponses;
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                record.ClearEntries();
                auto addPool = [&](ui64 id, const TString& name) {
                    auto* pool = record.AddEntries();
                    pool->MutableKey()->SetBoxId(1);
                    pool->MutableKey()->SetStoragePoolId(id);
                    pool->MutableInfo()->SetName(name);
                    if (mode != NKikimrBridge::STORAGE_MODE_UNSPECIFIED) {
                        pool->MutableInfo()->SetBridgeMode(mode != NKikimrBridge::ORDINARY && id != 14 && (id != 11 || sharedPoolBridged));
                    }
                };
                if (testCase != EBridgeStorageScopeCase::MissingPool) {
                    addPool(10, "database-pool");
                }
                addPool(11, "shared-pool");
                addPool(12, "other-database-pool");
                addPool(14, "database-ordinary-pool");
                if (testCase == EBridgeStorageScopeCase::AmbiguousPool) {
                    addPool(13, "database-pool");
                }
            }
            if (ev->GetTypeRewrite() != TEvBlobStorage::EvControllerQueryBridgeStorage ||
                    !dynamic_cast<TViewerPipeClient*>(runtime.FindActor(ev->Sender))) {
                return TTestActorRuntime::EEventAction::PROCESS;
            }
            actors.insert(ev->Sender);
            ++bridgeRequests;
            const auto& query = ev->Get<TEvBlobStorage::TEvControllerQueryBridgeStorage>()->Record;
            UNIT_ASSERT(query.GetView() == NKikimrBridge::TStorageQuery::DATABASES);
            UNIT_ASSERT(query.GetGroupByStoragePool());
            UNIT_ASSERT(query.GetIncludeSyncMetrics());
            UNIT_ASSERT_VALUES_EQUAL(query.GetFilterPools(), expectFilterPools);
            UNIT_ASSERT(!query.HasStoragePool());
            UNIT_ASSERT_VALUES_EQUAL(query.PoolNamesSize(), 0);
            std::set<std::pair<ui64, ui64>> actual;
            for (const auto& pool : query.GetStoragePoolIds()) {
                actual.emplace(pool.box_id(), pool.pool_id());
            }
            std::set<std::pair<ui64, ui64>> expected;
            if (testCase != EBridgeStorageScopeCase::EmptyPools) {
                if (testCase != EBridgeStorageScopeCase::SharedOnly) {
                    expected.emplace(1, 10);
                    if (mode == NKikimrBridge::MIXED) {
                        expected.emplace(1, 14);
                    }
                }
                if (shared) {
                    expected.emplace(1, 11);
                }
            }
            UNIT_ASSERT(expectFilterPools ? actual == expected : actual.empty());
            auto result = std::make_unique<TEvBlobStorage::TEvControllerQueryBridgeStorageResult>();
            auto& record = result->Record;
            record.SetStatus(reportStatus);
            if (query.GetIncludeStaticStorageMode() && staticMode != NKikimrBridge::STORAGE_MODE_UNSPECIFIED) {
                record.SetStaticStorageMode(staticMode);
            }
            if (record.GetStatus() == Ydb::StatusIds::SUCCESS) {
                record.MutableDatabases();
                if (!expected.empty() && testCase != EBridgeStorageScopeCase::EmptyResult) {
                    auto reportPools = expected;
                    if (!query.GetFilterPools()) {
                        reportPools = {{1, 10}, {1, 11}, {1, 12}, {1, 90}};
                        if (mode == NKikimrBridge::MIXED) {
                            reportPools.emplace(1, 14);
                        }
                    }
                    for (const auto& [boxId, poolId] : reportPools) {
                        UNIT_ASSERT_VALUES_EQUAL(boxId, 1);
                        const TString name = poolId == 10 ? "database-pool"
                            : poolId == 11 ? "shared-pool" : poolId == 12 ? "other-database-pool"
                            : poolId == 90 ? "root-pool" : "database-ordinary-pool";
                        const auto poolMode = poolId == 90 ? NKikimrBridge::ORDINARY : mode == NKikimrBridge::MIXED
                            ? poolId == 14 ? NKikimrBridge::ORDINARY : NKikimrBridge::BRIDGED : mode;
                        for (ui32 pile = 0; pile < 2; ++pile) {
                            auto& row = AddBridgePoolSnapshotRow(record, poolId, name, poolMode,
                                TStringBuilder() << "pile" << pile,
                                poolId == 12 ? NKikimrBridge::UNKNOWN : pile ? NKikimrBridge::PENDING : NKikimrBridge::SYNCED);
                            if (poolMode == NKikimrBridge::BRIDGED && poolId != 12) {
                                row.set_remaining_bytes(pile ? poolId : 0);
                                row.set_remaining_bytes_complete(true);
                                row.set_copy_bytes_per_second(0);
                            }
                        }
                    }
                }
            }
            runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), result.release(), 0, ev->Cookie));
            return TTestActorRuntime::EEventAction::DROP;
        });
        const auto sender = runtime.AllocateEdgeActor();
        const TString readerToken = NACLib::TUserToken({.UserSID = "database-reader"}).SerializeAsString();
        auto sendRequest = [&](const TActorId& client, const TString& path, const TString& token = {}) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
            auto event = NActors::MakeEventUnique<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request);
            event->UserToken = token;
            runtime.Send(IEventHandle::Create(MakeViewerID(0), client, event.release()));
        };
        auto receiveJson = [&](const TActorId& client) {
            auto ev = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(client, TDuration::Seconds(30));
            UNIT_ASSERT(ev);
            const auto* response = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, "200", response->Response->Body);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            return json;
        };
        auto getJson = [&](const TString& path, const TString& token = {}) {
            sendRequest(sender, path, token);
            return receiveJson(sender);
        };
        auto getTenant = [&](bool general = false, const TString& database = "/Root/db", bool storage = false) {
            const auto before = bridgeRequests;
            const auto beforeGroups = groupResponses;
            expectFilterPools = !general;
            TString path = "/viewer/tenantinfo?direct=true";
            if (!general) {
                path += "&database=" + database;
            }
            const auto json = getJson(path + (storage ? "&storage=true&use_cache=false" : "&storage=false"));
            const bool childWithoutPools = testCase == EBridgeStorageScopeCase::EmptyPools && database != "/Root";
            const bool expectBridgeRequest = general || (!unavailable && !childWithoutPools);
            UNIT_ASSERT_VALUES_EQUAL(bridgeRequests - before, expectBridgeRequest ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(groupResponses - beforeGroups, storage ? 1 : 0);
            const auto& tenants = json["TenantInfo"].GetArray();
            if (!general) {
                UNIT_ASSERT_VALUES_EQUAL(tenants.size(), 1);
            }
            for (const auto& tenant : tenants) {
                if (tenant["Name"].GetString() == database) {
                    return tenant;
                }
            }
            UNIT_FAIL("Requested database missing from tenantinfo");
            return NJson::TJsonValue{};
        };
        if (testCase == EBridgeStorageScopeCase::CachedCapabilities) {
            using TPoolsResponse = NSysView::TEvSysView::TEvGetStoragePoolsResponse;
            auto getDatabaseSettings = [&] {
                const auto json = getJson("/viewer/capabilities?database=/Root/db&direct=true", readerToken);
                return json["Settings"]["Database"];
            };
            TBlockEvents<TPoolsResponse> pendingPools(runtime, isViewerReply);
            UNIT_ASSERT(!getDatabaseSettings().Has("BridgeModeEnabled"));
            UNIT_ASSERT(!getDatabaseSettings().Has("BridgeModeEnabled"));
            UNIT_ASSERT_VALUES_EQUAL(pendingPools.size(), 1);
            auto& record = pendingPools.front()->Get()->Record;
            record.ClearEntries();
            auto* pool = record.AddEntries();
            pool->MutableKey()->SetBoxId(1);
            pool->MutableKey()->SetStoragePoolId(10);
            pool->MutableInfo()->SetName("database-pool");
            pool->MutableInfo()->SetBridgeMode(true);
            auto ordinary = std::make_shared<TPoolsResponse>();
            ordinary->Record.CopyFrom(record);
            ordinary->Record.MutableEntries(0)->MutableInfo()->SetBridgeMode(false);
            auto ambiguous = std::make_shared<TPoolsResponse>();
            ambiguous->Record.CopyFrom(record);
            auto* other = ambiguous->Record.AddEntries();
            other->CopyFrom(*pool);
            other->MutableKey()->SetBoxId(2);
            pendingPools.Stop().Unblock();

            ui32 warmRequests = 0;
            auto requests = runtime.AddObserver<NSysView::TEvSysView::TEvGetStoragePoolsRequest>([&](auto&) { ++warmRequests; });
            UNIT_ASSERT(getDatabaseSettings()["BridgeModeEnabled"].GetBoolean());
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<TEvViewer::TEvUpdateSharedCacheTabletResponse>(ordinary)));
            const auto ordinarySettings = getDatabaseSettings();
            UNIT_ASSERT(ordinarySettings.Has("BridgeModeEnabled"));
            UNIT_ASSERT(!ordinarySettings["BridgeModeEnabled"].GetBoolean());
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<TEvViewer::TEvUpdateSharedCacheTabletResponse>(ambiguous)));
            UNIT_ASSERT(!getDatabaseSettings().Has("BridgeModeEnabled"));
            UNIT_ASSERT_VALUES_EQUAL(warmRequests, 0);
            return;
        }
        if (testCase == EBridgeStorageScopeCase::PoolCapabilities) {
            using TPoolsResponse = NSysView::TEvSysView::TEvGetStoragePoolsResponse;
            const TString path = "/viewer/capabilities?database=/Root/db&direct=true";
            const TString bypass = path + "&use_cache=false";
            auto getMode = [](const NJson::TJsonValue& json) {
                const auto& database = json["Settings"]["Database"];
                UNIT_ASSERT(database.Has("BridgeModeEnabled"));
                return database["BridgeModeEnabled"].GetBoolean();
            };
            ui32 modeRequests = 0;
            auto observer = runtime.AddObserver<TEvViewer::TEvGetDatabaseBridgeMode>([&](auto&) { ++modeRequests; });
            for (const auto& token : {TString(), NACLib::TUserToken({.UserSID = "other-user"}).SerializeAsString()}) {
                const auto json = getJson(bypass, token);
                UNIT_ASSERT(json["Capabilities"].Has("/storage/groups"));
                UNIT_ASSERT(json["Settings"]["Cluster"]["BridgeModeEnabled"].GetBoolean());
                UNIT_ASSERT(!json["Settings"]["Database"].Has("BridgeModeEnabled"));
            }
            UNIT_ASSERT_VALUES_EQUAL(modeRequests, 0);
            UNIT_ASSERT_VALUES_EQUAL(poolResponses, 0);

            TBlockEvents<TPoolsResponse> pendingPools(runtime, isViewerReply);
            const auto second = runtime.AllocateEdgeActor();
            sendRequest(sender, path, readerToken);
            sendRequest(second, bypass, readerToken);
            runtime.WaitFor("both mode requests and the controller response", [&] {
                return modeRequests == 2 && !pendingPools.empty();
            }, TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(pendingPools.size(), 1);
            pendingPools.Stop().Unblock();
            UNIT_ASSERT(getMode(receiveJson(sender)));
            UNIT_ASSERT(getMode(receiveJson(second)));
            mode = NKikimrBridge::ORDINARY;
            UNIT_ASSERT(getMode(getJson(bypass, readerToken)));
            UNIT_ASSERT_VALUES_EQUAL(poolResponses, 1);

            runtime.AdvanceCurrentTime(TDuration::Minutes(1));
            TBlockEvents<TPoolsResponse> delayed(runtime, isViewerReply);
            UNIT_ASSERT(!getJson(path, readerToken)["Settings"]["Database"].Has("BridgeModeEnabled"));
            runtime.SimulateSleep(TDuration::Seconds(11));
            sendRequest(second, path, readerToken);
            runtime.WaitFor("retried pool response", [&] { return delayed.size() == 2; }, TDuration::Seconds(1));
            delayed.Unblock(1);
            UNIT_ASSERT(!receiveJson(second)["Settings"]["Database"].Has("BridgeModeEnabled"));
            delayed.Stop().Unblock();
            UNIT_ASSERT(!getMode(getJson(path, readerToken)));
            return;
        }
        auto checkCapabilities = [&](std::optional<bool> expected) {
            const auto beforeBridge = bridgeRequests;
            const auto beforeGroups = groupResponses;
            const auto beforePools = poolResponses;
            runtime.AdvanceCurrentTime(TDuration::Minutes(1));
            const auto json = getJson("/viewer/capabilities?database=/Root/db&direct=true", readerToken);
            const auto& database = json["Settings"]["Database"];
            UNIT_ASSERT_VALUES_EQUAL(database.Has("BridgeModeEnabled"), expected.has_value());
            if (expected) {
                UNIT_ASSERT_VALUES_EQUAL(database["BridgeModeEnabled"].GetBoolean(), *expected);
            }
            UNIT_ASSERT_VALUES_EQUAL(bridgeRequests, beforeBridge);
            UNIT_ASSERT_VALUES_EQUAL(groupResponses, beforeGroups);
            if (!appData.BridgeModeEnabled) {
                UNIT_ASSERT_VALUES_EQUAL(poolResponses, beforePools);
            }
        };
        auto tenant = getTenant();
        if (unavailable || testCase == EBridgeStorageScopeCase::EmptyPools || testCase == EBridgeStorageScopeCase::SharedMixed) {
            checkCapabilities(std::nullopt);
        } else {
            checkCapabilities(true);
        }
        if (testCase == EBridgeStorageScopeCase::Shared) {
            sharedPoolBridged = false;
            checkCapabilities(std::nullopt);
            sharedPoolBridged = true;
        }
        if (unavailable || testCase == EBridgeStorageScopeCase::EmptyPools || testCase == EBridgeStorageScopeCase::EmptyResult) {
            UNIT_ASSERT(!tenant.Has("BridgeMode"));
            UNIT_ASSERT(!tenant.Has("BridgeSyncStatus"));
        } else if (testCase == EBridgeStorageScopeCase::SharedMixed) {
            UNIT_ASSERT(!tenant.Has("BridgeMode"));
            UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "PENDING");
        } else {
            UNIT_ASSERT(tenant["BridgeMode"].GetBoolean());
            UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "PENDING");
        }
        if (testCase == EBridgeStorageScopeCase::EmptyPools) {
            UNIT_ASSERT(!getTenant(false, "/Root").Has("BridgeMode"));
            reportStatus = Ydb::StatusIds::NOT_FOUND;
            staticMode = NKikimrBridge::ORDINARY;
            const auto ordinaryRoot = getTenant(false, "/Root");
            UNIT_ASSERT(ordinaryRoot.Has("BridgeMode"));
            UNIT_ASSERT(!ordinaryRoot["BridgeMode"].GetBoolean());
            UNIT_ASSERT(!ordinaryRoot.Has("BridgeSyncStatus"));
            reportStatus = Ydb::StatusIds::SUCCESS;
            staticMode = NKikimrBridge::BRIDGED;
            for (bool storage : {false, true}) {
                UNIT_ASSERT(!getTenant(false, "/Root/db", storage).Has("BridgeMode"));
                UNIT_ASSERT(getTenant(false, "/Root", storage)["BridgeMode"].GetBoolean());
                UNIT_ASSERT(getTenant(true, "/Root", storage)["BridgeMode"].GetBoolean());
            }
            UNIT_ASSERT(!getTenant(true).Has("BridgeMode"));
            staticMode = NKikimrBridge::MIXED;
            UNIT_ASSERT(!getTenant(true, "/Root").Has("BridgeMode"));
        }
        if (shared && !unavailable) {
            const auto general = getTenant(true);
            UNIT_ASSERT_VALUES_EQUAL(general.Has("BridgeMode"), tenant.Has("BridgeMode"));
            if (tenant.Has("BridgeMode")) {
                UNIT_ASSERT_VALUES_EQUAL(general["BridgeMode"].GetBoolean(), tenant["BridgeMode"].GetBoolean());
            }
            UNIT_ASSERT_VALUES_EQUAL(general["BridgeSyncStatus"].GetString(), tenant["BridgeSyncStatus"].GetString());
            const auto expectedRemaining = testCase == EBridgeStorageScopeCase::SharedOnly ? "11" : "21";
            UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSync"]["BytesRemaining"].GetStringRobust(), expectedRemaining);
            UNIT_ASSERT_VALUES_EQUAL(general["BridgeSync"]["BytesRemaining"].GetStringRobust(), expectedRemaining);
        }
        if (testCase == EBridgeStorageScopeCase::Dedicated) {
            mode = NKikimrBridge::ORDINARY;
            checkCapabilities(false);
            tenant = getTenant();
            UNIT_ASSERT(tenant.Has("BridgeMode"));
            UNIT_ASSERT(!tenant["BridgeMode"].GetBoolean());
            UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "NOT_REQUIRED");
            mode = NKikimrBridge::MIXED;
            checkCapabilities(std::nullopt);
            tenant = getTenant();
            UNIT_ASSERT(!tenant.Has("BridgeMode"));
            UNIT_ASSERT_VALUES_EQUAL(tenant["BridgeSyncStatus"].GetString(), "PENDING");
            mode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;
            reportStatus = Ydb::StatusIds::UNAVAILABLE;
            checkCapabilities(std::nullopt);
            tenant = getTenant();
            UNIT_ASSERT(!tenant.Has("BridgeMode"));
            UNIT_ASSERT(!tenant.Has("BridgeSyncStatus"));
            appData.BridgeModeEnabled = false;
            checkCapabilities(false);
        }
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageScoped) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::Dedicated);
    }

    Y_UNIT_TEST(CapabilitiesCachesLatePoolResponse) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::CachedCapabilities);
    }

    Y_UNIT_TEST(CapabilitiesChecksDatabaseAclAndCachesPoolMode) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::PoolCapabilities);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageShared) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::Shared);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageSharedOnly) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::SharedOnly);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageSharedMixed) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::SharedMixed);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageMissingPool) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::MissingPool);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageAmbiguousPool) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::AmbiguousPool);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageMissingMetadata) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::MissingMetadata);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageMissingResourceMetadata) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::MissingResourceMetadata);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageEmptyPools) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::EmptyPools);
    }

    Y_UNIT_TEST(TenantInfoBridgeStorageEmptyResult) {
        CheckTenantInfoBridgeStorageScoped(EBridgeStorageScopeCase::EmptyResult);
    }

    Y_UNIT_TEST(TenantInfoStorageLimitWithGroupSizeInUnits)
    {
        CheckStorageLimitWithGroupSizeInUnits(false);
    }

    Y_UNIT_TEST(TenantInfoStorageLimitWithGroupSizeInUnitsAndEnforcedSlotSize)
    {
        CheckStorageLimitWithGroupSizeInUnits(true);
    }

    struct TClusterBridgeOptions {
        bool OffloadMerge = false;
        bool IncludeSyncInfo = false;
        bool IncludeNotEstimatedGroup = false;
        std::optional<ui64> DatabaseCountsGeneration;
        bool DatabaseCountsUnattributedPool = false;
        bool DatabaseCountsMixedOwner = false;
        bool DatabaseCountsBridgedRoot = false;
        bool DatabaseCountsUnavailable = false;
        bool DatabaseCountsLegacyResponse = false;
        bool DatabaseCountsLegacyPileCounts = false;
        bool DatabaseCountsMissingPile = false;
        bool ProvidePileMap = true;
        bool DropNodesInfo = false;
        bool DropWhiteboard = false;
        bool DropClusterResponses = false;
        bool Https = false;
        bool LocalPileNodeStats = false;
        bool Tablets = false;
        bool SessionCookie = false;
        bool ForwardedFromNode = false;
        bool RemoteStorageOnly = false;
        bool DropHttps = false;
        bool DropRemoteWhiteboard = false;
        std::vector<TString> HttpsErrors;
        TString HttpsBody;
        TString HttpsStatus = "200";
        ui32 ExpectedHttpsRequests = 0;
        ui32 ServingNodeIndex = 0;
        ui32 ServingMonitoringPort = 0;
        TString ExpectedStatus = "200";
        NKikimrBridge::TClusterState::EPileState LocalState = NKikimrBridge::TClusterState::SYNCHRONIZED;
        NKikimrBridge::TClusterState::EPileState RemoteState = NKikimrBridge::TClusterState::SYNCHRONIZED;
        std::unordered_set<ui32> AliveNodeIndexes = {0, 1, 2, 4};
        std::unordered_set<ui32> MissingOffloadNodeIndexes;
        std::unordered_set<ui32> UnmappedNodeIndexes;
        std::unordered_set<ui32> RemoteUnmappedNodeIndexes;
        // Whiteboard requests to these nodes are never answered.
        std::unordered_set<ui32> SilentNodeIndexes;
        // When set, the serving node whiteboard reports interconnect sessions to these nodes as connected.
        std::optional<std::unordered_set<ui32>> ConnectedNodeIndexes;
    };

    NJson::TJsonValue GetClusterBridgeInfo(const TClusterBridgeOptions& options,
            std::unordered_set<ui32>* remoteNodesQueriedOverInterconnect = nullptr) {
        TPortManager ports;
        auto settings = Tests::TServerSettings(ports.GetPort())
            .SetNodeCount(6)
            .SetUseRealThreads(false)
            .SetDomainName("Root")
            .SetUseSectorMap(true)
            .InitKikimrRunConfig();
        if (options.Https) {
            auto* monitoring = settings.KikimrRunConfig->AppConfig.MutableMonitoringConfig();
            monitoring->SetMonitoringPort(8765);
        }
        Tests::TServer server(settings);
        auto& runtime = *server.GetRuntime();
        // Offload requests address viewers by node id; TServer registers them by node index.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            auto viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            if (options.ServingMonitoringPort && nodeIndex == options.ServingNodeIndex) {
                auto config = *settings.KikimrRunConfig;
                config.AppConfig.MutableMonitoringConfig()->SetMonitoringPort(options.ServingMonitoringPort);
                viewerId = runtime.Register(CreateViewer(config), nodeIndex);
                runtime.RegisterService(MakeViewerID(nodeIndex), viewerId, nodeIndex);
            }
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        runtime.GetAppData(options.ServingNodeIndex).BridgeModeEnabled = true;
        runtime.GetAppData(4).BridgeModeEnabled = true;
        runtime.GetAppData(5).BridgeModeEnabled = true;
        const ui32 firstNodeId = runtime.GetNodeId(0);

        auto bridgeInfo = std::make_shared<TBridgeInfo>();
        bridgeInfo->Piles.resize(4);
        for (ui32 i = 0; i < bridgeInfo->Piles.size(); ++i) {
            auto& pile = bridgeInfo->Piles[i];
            pile.BridgePileId = TBridgePileId::FromPileIndex(i);
            pile.Name = TStringBuilder() << "pile" << i;
            pile.State = NKikimrBridge::TClusterState::SYNCHRONIZED;
        }
        bridgeInfo->Piles[0].State = options.LocalState;
        bridgeInfo->Piles[1].IsFreeSlot = true;
        bridgeInfo->Piles[2].State = options.RemoteState;
        if (options.DatabaseCountsGeneration) {
            bridgeInfo->Piles[3].State = NKikimrBridge::TClusterState::INACTIVE;
        }
        bridgeInfo->SelfNodePile = &bridgeInfo->Piles[0];
        auto remoteBridgeInfo = std::make_shared<TBridgeInfo>();
        remoteBridgeInfo->Piles = bridgeInfo->Piles;
        remoteBridgeInfo->SelfNodePile = &remoteBridgeInfo->Piles[2];

        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        auto pileMap = std::make_shared<TEvInterconnect::TEvNodesInfo::TPileMap>(4);
        for (ui32 i = 0; i < 6; ++i) {
            TString host = TStringBuilder() << "node" << i << ".example.test";
            nodes->emplace_back(firstNodeId + i, "::1", host, host, 19001 + i,
                TNodeLocation(), i % 2 == 0 || (options.RemoteStorageOnly && i >= 4));
            (*pileMap)[i < 4 ? 0 : 2].push_back(firstNodeId + i);
        }

        ui32 httpsRequests = 0;
        ui32 bridgeDatabaseQueries = 0;
        std::unordered_set<ui32> skippedOffloadNodeIndexes;
        struct TForwardedRequest {
            TActorId Sender;
            NHttp::THttpOutgoingRequestPtr Request;
        };
        THashMap<TActorId, TForwardedRequest> forwarded;
        auto isClusterActor = [&](const TActorId& actorId) {
            return dynamic_cast<TJsonCluster*>(runtime.FindActor(actorId)) != nullptr;
        };
        auto observeWhiteboardRequest = [&](ui32 senderNodeId, ui32 nodeId) {
            if (senderNodeId == runtime.GetNodeId(options.ServingNodeIndex)) {
                if (options.LocalState == NKikimrBridge::TClusterState::DISCONNECTED) {
                    UNIT_ASSERT_C(nodeId - firstNodeId < 4, "Whiteboard request crossed the disconnected pile boundary");
                }
                if (remoteNodesQueriedOverInterconnect && nodeId - firstNodeId >= 4) {
                    remoteNodesQueriedOverInterconnect->insert(nodeId - firstNodeId);
                }
            } else {
                UNIT_ASSERT_C(nodeId - firstNodeId >= 4, "The remote viewer queried a node outside its pile");
            }
        };
        auto addSystemState = [&](NKikimrWhiteboard::TEvSystemStateResponse& response, ui32 nodeId) {
            if (options.AliveNodeIndexes.contains(nodeId - firstNodeId)) {
                auto* state = response.AddSystemStateInfo();
                state->SetNodeId(nodeId);
                state->SetSystemState(NKikimrWhiteboard::Green);
            }
        };

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NHttp::TEvHttpProxy::EvHttpOutgoingRequest: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    auto* outgoing = ev->Get<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>();
                    UNIT_ASSERT(options.Https);
                    UNIT_ASSERT(outgoing->Request->Secure);
                    UNIT_ASSERT_VALUES_EQUAL(outgoing->Request->Host,
                        TStringBuilder() << "node" << (httpsRequests ? 5 : 4) << ".example.test:8765");
                    TCgiParameters params(outgoing->Request->URL.After('?'));
                    UNIT_ASSERT_VALUES_EQUAL(params.Get("local_pile_node_stats"), "true");
                    UNIT_ASSERT_VALUES_EQUAL(NHttp::THeaders(outgoing->Request->Headers).Get("Authorization"),
                        options.SessionCookie ? "Login test-session" : "Bearer test-token");
                    UNIT_ASSERT(!NHttp::THeaders(outgoing->Request->Headers).Has("Cookie"));
                    const ui32 attempt = httpsRequests++;
                    UNIT_ASSERT(httpsRequests <= options.ExpectedHttpsRequests);
                    if (options.DropHttps) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    if (attempt < options.HttpsErrors.size()) {
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(outgoing->Request, nullptr,
                                options.HttpsErrors[attempt])), options.ServingNodeIndex);
                    } else if (options.HttpsBody) {
                        auto request = outgoing->Request->Reverse();
                        request->Endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
                        auto response = request->CreateResponse(options.HttpsStatus, "Response", "application/json", options.HttpsBody);
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(outgoing->Request,
                                response->Reverse(outgoing->Request))), options.ServingNodeIndex);
                    } else {
                        // Exercise the real /cluster handler in B, with only the HTTPS transport mocked.
                        const ui32 remoteNodeIndex = attempt ? 5 : 4;
                        const auto sender = runtime.AllocateEdgeActor(remoteNodeIndex);
                        forwarded.emplace(sender, TForwardedRequest{ev->Sender, outgoing->Request});
                        auto request = outgoing->Request->Reverse();
                        request->Endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
                        const auto viewer = runtime.GetLocalServiceId(MakeViewerID(remoteNodeIndex), remoteNodeIndex);
                        runtime.Send(IEventHandle::Create(viewer, sender,
                            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)), remoteNodeIndex);
                    }
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case NHttp::TEvHttpProxy::EvHttpOutgoingResponse: {
                    if (auto it = forwarded.find(ev->GetRecipientRewrite()); it != forwarded.end()) {
                        auto response = ev->Get<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>()->Response;
                        runtime.Send(IEventHandle::Create(it->second.Sender, ev->Sender,
                            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(it->second.Request,
                                response->Reverse(it->second.Request))), options.ServingNodeIndex);
                        forwarded.erase(it);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetGroupsResponse:
                    if (options.IncludeSyncInfo && isClusterActor(ev->GetRecipientRewrite())) {
                        auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                        record.ClearEntries();
                        auto* group = record.AddEntries();
                        group->MutableKey()->SetGroupId(1);
                        auto* info = group->MutableInfo();
                        bridgeInfo->Piles[2].BridgePileId.CopyToProto(info, &NKikimrSysView::TGroupInfo::SetBridgePileId);
                        info->SetBridgeSyncStage("BLOCKS");
                        info->SetBridgeSyncRemainingBytes(1200);
                        info->SetBridgeSyncCopyBytesPerSecond(100);
                        info->SetBridgeSyncRemainingBytesComplete(true);
                        if (options.IncludeNotEstimatedGroup) {
                            auto* waiting = record.AddEntries();
                            waiting->MutableKey()->SetGroupId(2);
                            bridgeInfo->Piles[2].BridgePileId.CopyToProto(waiting->MutableInfo(),
                                &NKikimrSysView::TGroupInfo::SetBridgePileId);
                            waiting->MutableInfo()->SetBridgeSyncStage("BLOCKS");
                        }
                    }
                    if (options.DropClusterResponses && isClusterActor(ev->GetRecipientRewrite())) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                case NConsole::TEvConsole::EvListTenantsResponse:
                case TEvHive::EvResponseHiveNodeStats:
                case NSysView::TEvSysView::EvGetPDisksResponse:
                case NSysView::TEvSysView::EvGetVSlotsResponse:
                case NSysView::TEvSysView::EvGetStorageStatsResponse:
                case NSysView::TEvSysView::EvGetStoragePoolsResponse:
                    if (options.DropClusterResponses && isClusterActor(ev->GetRecipientRewrite())) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                case TEvBlobStorage::EvControllerQueryBridgeStorage: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    UNIT_ASSERT(!options.LocalPileNodeStats);
                    ++bridgeDatabaseQueries;
                    const auto& query = ev->Get<TEvBlobStorage::TEvControllerQueryBridgeStorage>()->Record;
                    UNIT_ASSERT(query.GetView() == NKikimrBridge::TStorageQuery::PILES);
                    UNIT_ASSERT(!query.GetGroupByStoragePool());
                    UNIT_ASSERT(!query.GetFilterPools());
                    UNIT_ASSERT(!query.HasStoragePool());
                    UNIT_ASSERT_VALUES_EQUAL(query.StoragePoolIdsSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(query.PoolNamesSize(), 0);
                    auto response = std::make_unique<TEvBlobStorage::TEvControllerQueryBridgeStorageResult>();
                    auto& record = response->Record;
                    record.SetStatus(options.DatabaseCountsGeneration && !options.DatabaseCountsUnavailable
                        ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::UNAVAILABLE);
                    if (record.GetStatus() == Ydb::StatusIds::SUCCESS) {
                        auto* snapshot = record.MutablePiles();
                        snapshot->set_cluster_state_generation(*options.DatabaseCountsGeneration);
                        snapshot->set_unattributed_storage_pools(options.DatabaseCountsUnattributedPool ? 1 : 0);
                        // Shared storage contributes one owner, regardless of its serverless databases.
                        const ui64 owners = 3 + options.DatabaseCountsBridgedRoot - options.DatabaseCountsMixedOwner;
                        snapshot->set_bridge_databases(owners);
                        snapshot->set_non_bridge_databases(options.DatabaseCountsBridgedRoot ? 0 : 1);
                        auto* global = snapshot->mutable_bridge_databases_by_sync_status();
                        global->set_total(owners);
                        global->set_synced(1 + options.DatabaseCountsBridgedRoot);
                        global->set_syncing(options.DatabaseCountsMixedOwner ? 0 : 1);
                        global->set_pending(1);
                        for (ui32 pile : {0, 2, 3}) {
                            if (options.DatabaseCountsMissingPile && pile == 2) {
                                continue;
                            }
                            auto* row = snapshot->add_piles();
                            row->set_pile_name(TStringBuilder() << "pile" << pile);
                            auto* counts = row->mutable_bridge_databases();
                            counts->set_total(owners);
                            if (pile == 3) {
                                counts->set_not_required(owners);
                            } else if (pile == 0) {
                                counts->set_synced(owners);
                            } else {
                                counts->set_synced(1 + options.DatabaseCountsBridgedRoot);
                                counts->set_syncing(options.DatabaseCountsMixedOwner ? 0 : 1);
                                counts->set_pending(1);
                            }
                            // The pre-existing counters also include ordinary and mixed storage owners.
                            row->mutable_databases()->CopyFrom(*counts);
                            row->mutable_databases()->set_total(owners + 2);
                            row->mutable_databases()->set_not_required(counts->not_required() + 2);
                        }
                        if (options.DatabaseCountsLegacyResponse || options.DatabaseCountsLegacyPileCounts) {
                            snapshot->clear_non_bridge_databases();
                            snapshot->clear_bridge_databases_by_sync_status();
                        }
                        if (options.DatabaseCountsLegacyResponse) {
                            snapshot->clear_bridge_databases();
                            for (auto& row : *snapshot->mutable_piles()) {
                                row.clear_bridge_databases();
                            }
                        }
                    }
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie),
                        ev->Sender.NodeId() - firstNodeId);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case TEvTxProxySchemeCache::EvNavigateKeySet: {
                    UNIT_ASSERT_C(!isClusterActor(ev->Sender), "/viewer/cluster must not navigate database metadata");
                    break;
                }
                case TEvBlobStorage::EvNodeWardenQueryStorageConfig: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    std::shared_ptr<NKikimrBlobStorage::TStorageConfig> config;
                    if (options.DatabaseCountsGeneration) {
                        config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
                        config->MutableClusterState()->SetGeneration(42);
                    }
                    runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                        NActors::NewEvent<TEvNodeWardenStorageConfig>(config, false,
                            ev->Sender.NodeId() - firstNodeId >= 4 ? remoteBridgeInfo : bridgeInfo), 0, ev->Cookie),
                        ev->Sender.NodeId() - firstNodeId);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case TEvInterconnect::EvListNodes: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    if (!options.DropNodesInfo) {
                        auto responseNodes = nodes;
                        auto responsePileMap = options.ProvidePileMap ? std::make_shared<TEvInterconnect::TEvNodesInfo::TPileMap>(*pileMap) : nullptr;
                        if (responsePileMap) {
                            const auto& unmapped = ev->Sender.NodeId() - firstNodeId >= 4
                                ? options.RemoteUnmappedNodeIndexes : options.UnmappedNodeIndexes;
                            for (auto& pile : *responsePileMap) {
                                std::erase_if(pile, [&](ui32 nodeId) { return unmapped.contains(nodeId - firstNodeId); });
                            }
                        }
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                            NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(responseNodes, responsePileMap),
                            0, ev->Cookie), ev->Sender.NodeId() - firstNodeId);
                    }
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case TEvWhiteboard::EvNodeStateRequest: {
                    if (!options.ConnectedNodeIndexes || !isClusterActor(ev->Sender)) {
                        break;
                    }
                    auto response = std::make_unique<TEvWhiteboard::TEvNodeStateResponse>();
                    for (ui32 nodeIndex : *options.ConnectedNodeIndexes) {
                        auto* state = response->Record.AddNodeStateInfo();
                        state->SetPeerNodeId(firstNodeId + nodeIndex);
                        state->SetPeerName(TStringBuilder() << "node" << nodeIndex << ':' << 19001 + nodeIndex);
                        state->SetConnected(true);
                    }
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie),
                        ev->Sender.NodeId() - firstNodeId);
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case TEvWhiteboard::EvSystemStateRequest: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    observeWhiteboardRequest(ev->Sender.NodeId(), ev->Recipient.NodeId());
                    if (!options.DropWhiteboard && !(options.DropRemoteWhiteboard && ev->Sender.NodeId() - firstNodeId >= 4)
                            && !options.SilentNodeIndexes.contains(ev->Recipient.NodeId() - firstNodeId)) {
                        auto response = std::make_unique<TEvWhiteboard::TEvSystemStateResponse>();
                        addSystemState(response->Record, ev->Recipient.NodeId());
                        runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie),
                            ev->Sender.NodeId() - firstNodeId);
                    }
                    return TTestActorRuntime::EEventAction::DROP;
                }
                case NViewer::TEvViewer::EvViewerRequest: {
                    if (!isClusterActor(ev->Sender)) {
                        break;
                    }
                    for (ui32 nodeId : ev->Get<NViewer::TEvViewer::TEvViewerRequest>()->Record.GetLocation().GetNodeId()) {
                        observeWhiteboardRequest(ev->Sender.NodeId(), nodeId);
                    }
                    if (!options.DropWhiteboard) {
                        auto response = std::make_unique<NViewer::TEvViewer::TEvViewerResponse>();
                        auto* system = response->Record.MutableSystemResponse();
                        for (ui32 nodeId : ev->Get<NViewer::TEvViewer::TEvViewerRequest>()->Record.GetLocation().GetNodeId()) {
                            if (options.MissingOffloadNodeIndexes.contains(nodeId - firstNodeId)) {
                                skippedOffloadNodeIndexes.insert(nodeId - firstNodeId);
                                continue;
                            }
                            response->Record.MutableLocationResponded()->AddNodeId(nodeId);
                            addSystemState(*system, nodeId);
                        }
                        runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie),
                            ev->Sender.NodeId() - firstNodeId);
                    }
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/cluster?use_health_check=false&timeout=10000&offload_merge="
                << options.OffloadMerge << "&local_pile_node_stats=" << options.LocalPileNodeStats
                << "&tablets=" << options.Tablets << " HTTP/1.1\r\n"
                << (options.ForwardedFromNode ? "X-Forwarded-From-Node: 1\r\n" : "")
                << (options.SessionCookie ? "Cookie: ydb_session_id=test-session; unrelated=secret\r\n"
                                          : "Authorization: Bearer test-token\r\n")
                << "\r\n", endpoint, std::make_shared<TSockAddrInet>("127.0.0.1", 12345));
        const TActorId sender = runtime.AllocateEdgeActor(options.ServingNodeIndex);
        const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(options.ServingNodeIndex), options.ServingNodeIndex);
        runtime.Send(IEventHandle::Create(viewerId, sender,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)), options.ServingNodeIndex, /*viaActorSystem=*/true);
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, options.ExpectedStatus, response->Response->Body);
        UNIT_ASSERT_VALUES_EQUAL(httpsRequests, options.ExpectedHttpsRequests);
        if (options.DatabaseCountsGeneration) {
            UNIT_ASSERT_VALUES_EQUAL(bridgeDatabaseQueries, 1);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(skippedOffloadNodeIndexes.size(), options.MissingOffloadNodeIndexes.size(),
            "The partial offload response was not simulated for all requested nodes");
        NJson::TJsonValue json;
        if (options.ExpectedStatus == "200") {
            NJson::ReadJsonTree(response->Response->Body, &json, true);
        } else {
            json["Location"] = TString(NHttp::THeaders(response->Response->Headers).Get("Location"));
            json["FirstNodeId"] = firstNodeId;
        }
        return json;
    }

    void AssertBridgePileCounts(const NJson::TJsonValue& pile, ui32 storage, ui32 compute) {
        UNIT_ASSERT_VALUES_EQUAL(pile["Nodes"].GetUIntegerSafe(), storage + compute);
        UNIT_ASSERT_VALUES_EQUAL(pile["StorageNodes"].GetUIntegerSafe(), storage);
        UNIT_ASSERT_VALUES_EQUAL(pile["ComputeNodes"].GetUIntegerSafe(), compute);
    }

    void AssertBridgePileAliveCounts(const NJson::TJsonValue& pile, ui32 storage, ui32 compute) {
        UNIT_ASSERT_VALUES_EQUAL(pile["AliveStorageNodes"].GetUIntegerSafe(), storage);
        UNIT_ASSERT_VALUES_EQUAL(pile["AliveComputeNodes"].GetUIntegerSafe(), compute);
    }

    void AssertBridgePileUnknownAliveCounts(const NJson::TJsonValue& pile) {
        UNIT_ASSERT(!pile.Has("AliveStorageNodes"));
        UNIT_ASSERT(!pile.Has("AliveComputeNodes"));
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeNodeCounts, offloadMerge) {
        const auto json = GetClusterBridgeInfo({.OffloadMerge = offloadMerge, .IncludeSyncInfo = true});
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(piles.size(), 3);
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileAliveCounts(piles[1], 1, 0);
        AssertBridgePileCounts(piles[2], 0, 0);
        AssertBridgePileAliveCounts(piles[2], 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesAlive"].GetUIntegerSafe(), 4);
        UNIT_ASSERT(!piles[0].Has("Sync"));
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["Sync"]["BytesRemaining"].GetStringRobust(), "1200");
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["Sync"]["BytesPerSecond"].GetStringRobust(), "100");
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["Sync"]["SecondsLeft"].GetStringRobust(), "12");
        const auto& pools = piles[1]["StoragePools"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(pools.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pools[0]["Name"].GetStringSafe(), "static");
        UNIT_ASSERT_VALUES_EQUAL(pools[0]["Sync"]["BytesRemaining"].GetStringRobust(), "1200");
    }

    Y_UNIT_TEST(ClusterBridgeSyncHasNoTimeLeftUntilAllGroupsAreEstimated) {
        const auto json = GetClusterBridgeInfo({.IncludeSyncInfo = true, .IncludeNotEstimatedGroup = true});
        const auto& pile = json["BridgeInfo"]["Piles"].GetArraySafe().at(1);
        const auto& pools = pile["StoragePools"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(pools.size(), 1);
        for (const auto* sync : {&pile["Sync"], &pools[0]["Sync"]}) {
            UNIT_ASSERT_VALUES_EQUAL((*sync)["BytesRemaining"].GetStringRobust(), "1200");
            UNIT_ASSERT_VALUES_EQUAL((*sync)["BytesPerSecond"].GetStringRobust(), "100");
            UNIT_ASSERT_VALUES_EQUAL((*sync)["GroupsNotEstimated"].GetUIntegerSafe(), 1);
            UNIT_ASSERT(!sync->Has("SecondsLeft"));
        }
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeDatabaseCounts, staleGeneration) {
        const auto json = GetClusterBridgeInfo({
            .IncludeSyncInfo = true,
            .DatabaseCountsGeneration = staleGeneration ? 41 : 42,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        const auto& piles = bridgeInfo["Piles"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(json["Version"].GetUInteger(), 12);
        UNIT_ASSERT_VALUES_EQUAL(piles.size(), 3);
        for (const auto& pile : piles) {
            UNIT_ASSERT(!pile.Has("DatabaseCountsBySyncStatus"));
        }
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileAliveCounts(piles[1], 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["Sync"]["SecondsLeft"].GetStringRobust(), "12");
        if (staleGeneration) {
            UNIT_ASSERT(!bridgeInfo.Has("BridgeDatabases"));
            UNIT_ASSERT(!bridgeInfo.Has("NonBridgeDatabases"));
            UNIT_ASSERT(!bridgeInfo.Has("DatabaseCountsBySyncStatus"));
            UNIT_ASSERT(bridgeInfo.Has("BridgeDatabasesComplete"));
            UNIT_ASSERT(!bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        } else {
            UNIT_ASSERT(bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
            UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "3");
            UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["NonBridgeDatabases"].GetStringRobust(), "1");
            const auto& counts = bridgeInfo["DatabaseCountsBySyncStatus"];
            for (const char* status : {"SYNCED", "PENDING"}) {
                UNIT_ASSERT_VALUES_EQUAL(counts[status].GetStringRobust(), "1");
            }
            UNIT_ASSERT_VALUES_EQUAL(counts["SYNCING"].GetStringRobust(), "1");
            UNIT_ASSERT_VALUES_EQUAL(counts["UNKNOWN"].GetStringRobust(), "0");
            UNIT_ASSERT_VALUES_EQUAL(counts["NOT_REQUIRED"].GetStringRobust(), "0");
        }
    }

    Y_UNIT_TEST(ClusterBridgeDatabaseCountsPartial) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsUnattributedPool = true,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "3");
        UNIT_ASSERT(bridgeInfo.Has("BridgeDatabasesComplete"));
        UNIT_ASSERT(!bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["DatabaseCountsBySyncStatus"]["SYNCED"].GetStringRobust(), "1");
    }

    Y_UNIT_TEST(ClusterBridgeDatabaseCountsMixedOwner) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsMixedOwner = true,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "2");
        UNIT_ASSERT(bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["DatabaseCountsBySyncStatus"]["SYNCING"].GetStringRobust(), "0");
    }

    Y_UNIT_TEST(ClusterBridgeDatabaseCountsIncludesRoot) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsBridgedRoot = true,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "4");
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["NonBridgeDatabases"].GetStringRobust(), "0");
        UNIT_ASSERT(bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["DatabaseCountsBySyncStatus"]["SYNCED"].GetStringRobust(), "2");
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeDatabaseCountsUnavailable, legacyResponse) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsUnavailable = !legacyResponse,
            .DatabaseCountsLegacyResponse = legacyResponse,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT(!bridgeInfo.Has("BridgeDatabases"));
        UNIT_ASSERT(!bridgeInfo.Has("DatabaseCountsBySyncStatus"));
        UNIT_ASSERT(bridgeInfo.Has("BridgeDatabasesComplete"));
        UNIT_ASSERT(!bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        for (const auto& pile : bridgeInfo["Piles"].GetArraySafe()) {
            UNIT_ASSERT(!pile.Has("DatabaseCountsBySyncStatus"));
        }
    }

    Y_UNIT_TEST(ClusterBridgeDatabaseCountsMissingPile) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsMissingPile = true,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "3");
        UNIT_ASSERT(bridgeInfo.Has("BridgeDatabasesComplete"));
        UNIT_ASSERT(bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        const auto& piles = bridgeInfo["Piles"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(piles.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["DatabaseCountsBySyncStatus"]["SYNCING"].GetStringRobust(), "1");
    }

    Y_UNIT_TEST(ClusterBridgeDatabaseCountsLegacyPileCounts) {
        const auto json = GetClusterBridgeInfo({
            .DatabaseCountsGeneration = 42,
            .DatabaseCountsLegacyPileCounts = true,
        });
        const auto& bridgeInfo = json["BridgeInfo"];
        UNIT_ASSERT_VALUES_EQUAL(bridgeInfo["BridgeDatabases"].GetStringRobust(), "3");
        UNIT_ASSERT(!bridgeInfo.Has("NonBridgeDatabases"));
        UNIT_ASSERT(!bridgeInfo["BridgeDatabasesComplete"].GetBoolean());
        UNIT_ASSERT(!bridgeInfo.Has("DatabaseCountsBySyncStatus"));
        for (const auto& pile : bridgeInfo["Piles"].GetArraySafe()) {
            UNIT_ASSERT(!pile.Has("DatabaseCountsBySyncStatus"));
        }
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeNoAliveNodes, offloadMerge) {
        const auto json = GetClusterBridgeInfo({.OffloadMerge = offloadMerge, .AliveNodeIndexes = {}});
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileCounts(piles[1], 1, 1);
        for (const auto& pile : piles) {
            AssertBridgePileAliveCounts(pile, 0, 0);
        }
    }

    Y_UNIT_TEST_TWIN(ClusterBridgePartialOffloadResponse, storage) {
        const auto json = GetClusterBridgeInfo({
            .OffloadMerge = true,
            .MissingOffloadNodeIndexes = {storage ? 2u : 1u},
        });
        // A node missing from the offloaded response is counted as not alive.
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], storage ? 1 : 2, storage ? 1 : 0);
        AssertBridgePileAliveCounts(piles[1], 1, 0);
        AssertBridgePileAliveCounts(piles[2], 0, 0);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeUnresponsiveNodeIsNotAlive, offloadMerge) {
        // The nameservice lists node 3, but it never answers whiteboard requests.
        const auto json = GetClusterBridgeInfo({
            .OffloadMerge = offloadMerge,
            .AliveNodeIndexes = {0, 1, 2, 3, 4},
            .MissingOffloadNodeIndexes = offloadMerge ? std::unordered_set<ui32>{3} : std::unordered_set<ui32>{},
            .SilentNodeIndexes = {3},
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileAliveCounts(piles[1], 1, 0);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesTotal"].GetUIntegerSafe(), 6);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesAlive"].GetUIntegerSafe(), 4);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeDisconnectedPileWithoutHttps, offloadMerge) {
        const auto json = GetClusterBridgeInfo({
            .OffloadMerge = offloadMerge,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileUnknownAliveCounts(piles[1]);
    }

    Y_UNIT_TEST(ClusterBridgeInactivePile) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .RemoteState = NKikimrBridge::TClusterState::INACTIVE,
        });
        const auto& pile = json["BridgeInfo"]["Piles"][1];
        AssertBridgePileCounts(pile, 1, 1);
        AssertBridgePileUnknownAliveCounts(pile);
    }

    Y_UNIT_TEST(ClusterBridgePileQueryMatrix) {
        using TState = NKikimrBridge::TClusterState;
        constexpr TState::EPileState states[] = {
            TState::SYNCHRONIZED,
            TState::NOT_SYNCHRONIZED_1,
            TState::NOT_SYNCHRONIZED_2,
            TState::SUSPENDED,
            TState::DISCONNECTED,
            TState::INACTIVE,
        };
        enum ETransport { IC, HTTPS, None };
        // Rows: serving pile; columns: remote pile, both in the order above.
        constexpr ETransport expected[][std::size(states)] = {
            {IC,    IC,    IC,    IC,    HTTPS, None},
            {IC,    IC,    IC,    IC,    HTTPS, None},
            {IC,    IC,    IC,    IC,    HTTPS, None},
            {IC,    IC,    IC,    IC,    HTTPS, None},
            {HTTPS, HTTPS, HTTPS, HTTPS, HTTPS, None},
            {HTTPS, HTTPS, HTTPS, HTTPS, HTTPS, None},
        };
        for (size_t local = 0; local < std::size(states); ++local) {
            for (size_t remote = 0; remote < std::size(states); ++remote) {
                const TString context = TStringBuilder()
                    << "Serving pile: " << TState::EPileState_Name(states[local])
                    << ", remote pile: " << TState::EPileState_Name(states[remote]);
                Cerr << context << Endl;
                const auto transport = expected[local][remote];
                std::unordered_set<ui32> remoteNodesQueriedOverInterconnect;
                const auto json = GetClusterBridgeInfo({
                    .OffloadMerge = true,
                    .Https = true,
                    .ExpectedHttpsRequests = transport == HTTPS ? 1u : 0u,
                    .LocalState = states[local],
                    .RemoteState = states[remote],
                    .AliveNodeIndexes = {0, 1, 2, 4, 5},
                }, &remoteNodesQueriedOverInterconnect);
                const std::unordered_set<ui32> expectedInterconnectNodes = transport == IC
                    ? std::unordered_set<ui32>{4, 5} : std::unordered_set<ui32>{};
                UNIT_ASSERT_C(remoteNodesQueriedOverInterconnect == expectedInterconnectNodes, context);
                const auto& pile = json["BridgeInfo"]["Piles"][1];
                UNIT_ASSERT_VALUES_EQUAL_C(pile["Name"].GetStringSafe(), "pile2", context);
                AssertBridgePileCounts(pile, 1, 1);
                if (transport == None) {
                    AssertBridgePileUnknownAliveCounts(pile);
                } else {
                    AssertBridgePileAliveCounts(pile, 1, 1);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeHttpsDisconnectedPile, sessionCookie) {
        const auto json = GetClusterBridgeInfo({
            .OffloadMerge = true,
            .Https = true,
            .SessionCookie = sessionCookie,
            .ForwardedFromNode = true,
            .ExpectedHttpsRequests = 1,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            .AliveNodeIndexes = {0, 1, 2, 4, 5},
            .ConnectedNodeIndexes = std::unordered_set<ui32>{1, 2, 3},
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileAliveCounts(piles[1], 1, 1);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesAlive"].GetUIntegerSafe(), 5);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesTotal"].GetUIntegerSafe(), 6);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeComputeNodeForwardsToStorageNode, forwarded) {
        // Only static nodes share the monitoring port used to build endpoints of other piles.
        // Connected storage nodes must be identified by PeerNodeId, not the hostname in PeerName.
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .ForwardedFromNode = forwarded,
            .ServingNodeIndex = 1,
            .ServingMonitoringPort = 8766,
            .ExpectedStatus = "307",
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            // Node 0 is disconnected, node 4 is in another pile, node 3 is dynamic.
            .ConnectedNodeIndexes = std::unordered_set<ui32>{2, 3, 4},
        });
        const TString location = json["Location"].GetStringSafe();
        const ui32 storageNodeId = json["FirstNodeId"].GetUIntegerSafe() + 2;
        UNIT_ASSERT_C(location.StartsWith(TStringBuilder() << "/node/" << storageNodeId << "/viewer/json/cluster?"), location);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeComputeNodeWithoutConnectedStorageNode, forwarded) {
        // Preserve the partial cluster response when the known static nodes of this pile are disconnected.
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .ForwardedFromNode = forwarded,
            .ServingNodeIndex = 1,
            .ServingMonitoringPort = 8766,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            .AliveNodeIndexes = {1, 3, 4},
            // Node 3 is dynamic and node 4 belongs to another pile.
            .ConnectedNodeIndexes = std::unordered_set<ui32>{3, 4},
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], 0, 2);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileUnknownAliveCounts(piles[1]);
        const auto& problems = json["Problems"].GetArraySafe();
        UNIT_ASSERT(std::any_of(problems.begin(), problems.end(), [](const auto& problem) {
            return problem.GetStringSafe() == "no-pile-node-info";
        }));
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeComputeNodeWithoutAvailableStorageNode, inactive) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .ForwardedFromNode = true,
            .ServingNodeIndex = 1,
            .ServingMonitoringPort = 8766,
            .LocalState = inactive ? NKikimrBridge::TClusterState::INACTIVE : NKikimrBridge::TClusterState::SYNCHRONIZED,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            .UnmappedNodeIndexes = inactive ? std::unordered_set<ui32>{} : std::unordered_set<ui32>{0, 2},
        });
        AssertBridgePileCounts(json["BridgeInfo"]["Piles"][1], 1, 1);
        AssertBridgePileUnknownAliveCounts(json["BridgeInfo"]["Piles"][1]);
    }

    Y_UNIT_TEST(ClusterBridgeHttpsRetriesAnotherNode) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .RemoteStorageOnly = true,
            .HttpsErrors = {"Connection refused"},
            .ExpectedHttpsRequests = 2,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        AssertBridgePileCounts(json["BridgeInfo"]["Piles"][1], 2, 0);
        AssertBridgePileAliveCounts(json["BridgeInfo"]["Piles"][1], 1, 0);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeHttpsUnavailable, timeout) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .DropHttps = timeout,
            .HttpsErrors = {"Connection reset"},
            .ExpectedHttpsRequests = 1,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        AssertBridgePileCounts(json["BridgeInfo"]["Piles"][1], 1, 1);
        AssertBridgePileUnknownAliveCounts(json["BridgeInfo"]["Piles"][1]);
        AssertBridgePileAliveCounts(json["BridgeInfo"]["Piles"][0], 2, 1);
    }

    Y_UNIT_TEST(ClusterBridgeHttpsRemoteWhiteboardTimeout) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .DropRemoteWhiteboard = true,
            .ExpectedHttpsRequests = 1,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        AssertBridgePileCounts(json["BridgeInfo"]["Piles"][1], 1, 1);
        AssertBridgePileAliveCounts(json["BridgeInfo"]["Piles"][1], 0, 0);
    }

    Y_UNIT_TEST(ClusterBridgeHttpsIncompletePileMap) {
        const auto json = GetClusterBridgeInfo({
            .Https = true,
            .ExpectedHttpsRequests = 1,
            .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            .RemoteUnmappedNodeIndexes = {4},
        });
        // The remote viewer does not attribute its unmapped node 4 to the pile.
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 0, 1);
        AssertBridgePileAliveCounts(piles[1], 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesTotal"].GetUIntegerSafe(), 5);
    }

    Y_UNIT_TEST(ClusterBridgeHttpsRejectsInvalidResponses) {
        for (const TString& body : {
                TString("not json"),
                // Counters belong to another pile.
                TString(R"({"BridgeInfo":{"Piles":[{"PileId":1,"Name":"pile0","Nodes":2,"StorageNodes":1,"ComputeNodes":1,"AliveNodes":2,"AliveStorageNodes":1,"AliveComputeNodes":1}]}})"),
                // AliveStorageNodes exceeds StorageNodes.
                TString(R"({"BridgeInfo":{"Piles":[{"PileId":3,"Name":"pile2","Nodes":2,"StorageNodes":1,"ComputeNodes":1,"AliveNodes":3,"AliveStorageNodes":2,"AliveComputeNodes":1}]}})"),
                // The remote viewer ignored local_pile_only.
                TString(R"({"BridgeInfo":{"Piles":[{"PileId":3,"Name":"pile2","Nodes":2,"StorageNodes":1,"ComputeNodes":1,"AliveNodes":2,"AliveStorageNodes":1,"AliveComputeNodes":1},{}]}})")}) {
            const auto json = GetClusterBridgeInfo({
                .Https = true,
                .HttpsBody = body,
                .ExpectedHttpsRequests = 1,
                .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            });
            AssertBridgePileUnknownAliveCounts(json["BridgeInfo"]["Piles"][1]);
        }
    }

    Y_UNIT_TEST(ClusterBridgeHttpsRejectsAuthAndRedirectResponses) {
        // Valid counters ensure that rejection is caused by the HTTP status, not the body.
        const TString body = R"({"BridgeInfo":{"Piles":[{"PileId":3,"Name":"pile2","Nodes":2,"StorageNodes":1,"ComputeNodes":1,"AliveNodes":2,"AliveStorageNodes":1,"AliveComputeNodes":1}]}})";
        for (const TString& status : {TString("403"), TString("302")}) {
            const auto json = GetClusterBridgeInfo({
                .Https = true,
                .HttpsBody = body,
                .HttpsStatus = status,
                .ExpectedHttpsRequests = 1,
                .RemoteState = NKikimrBridge::TClusterState::DISCONNECTED,
            });
            AssertBridgePileUnknownAliveCounts(json["BridgeInfo"]["Piles"][1]);
        }
    }

    Y_UNIT_TEST(ClusterBridgeLocalPileNodeStatsDoesNotForward) {
        const auto json = GetClusterBridgeInfo({
            .DropClusterResponses = true,
            .Https = true,
            .LocalPileNodeStats = true,
            .Tablets = true,
            .LocalState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(piles.size(), 1);
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        // The reduced response has neither cluster-wide data nor problems about requests it never made.
        UNIT_ASSERT_C(!json.Has("SystemTablets"), json);
        UNIT_ASSERT_C(!json.Has("NodesTotal"), json);
        UNIT_ASSERT_C(!json.Has("Problems"), json);
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeDisconnectedServingPile, offloadMerge) {
        const auto json = GetClusterBridgeInfo({
            .OffloadMerge = offloadMerge,
            .DropClusterResponses = true,
            .ServingNodeIndex = 1,
            .LocalState = NKikimrBridge::TClusterState::DISCONNECTED,
        });
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileAliveCounts(piles[0], 2, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileUnknownAliveCounts(piles[1]);
        AssertBridgePileUnknownAliveCounts(piles[2]);
        UNIT_ASSERT_VALUES_EQUAL(json["NodesAlive"].GetUIntegerSafe(), 3);
    }

    Y_UNIT_TEST(ClusterBridgeInactiveServingPileWithoutHttps) {
        const auto json = GetClusterBridgeInfo({.LocalState = NKikimrBridge::TClusterState::INACTIVE});
        for (const auto& pile : json["BridgeInfo"]["Piles"].GetArraySafe()) {
            AssertBridgePileUnknownAliveCounts(pile);
        }
    }

    Y_UNIT_TEST(ClusterBridgeReportsSuspendedPile) {
        const auto json = GetClusterBridgeInfo({.RemoteState = NKikimrBridge::TClusterState::SUSPENDED});
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(piles.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["Name"].GetStringSafe(), "pile2");
        UNIT_ASSERT_VALUES_EQUAL(piles[1]["State"].GetStringSafe(), "SUSPENDED");
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeWhiteboardTimeout, offloadMerge) {
        const auto json = GetClusterBridgeInfo({.OffloadMerge = offloadMerge, .DropWhiteboard = true});
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 2, 2);
        AssertBridgePileCounts(piles[1], 1, 1);
        for (const auto& pile : piles) {
            AssertBridgePileAliveCounts(pile, 0, 0);
        }
    }

    Y_UNIT_TEST_TWIN(ClusterBridgeMissingNameserviceData, dropNodesInfo) {
        const auto json = GetClusterBridgeInfo({.ProvidePileMap = false, .DropNodesInfo = dropNodesInfo});
        for (const auto& pile : json["BridgeInfo"]["Piles"].GetArraySafe()) {
            UNIT_ASSERT(!pile.Has("Nodes"));
            UNIT_ASSERT(!pile.Has("StorageNodes"));
            UNIT_ASSERT(!pile.Has("ComputeNodes"));
            AssertBridgePileUnknownAliveCounts(pile);
        }
    }

    Y_UNIT_TEST(ClusterBridgeNodeWithoutPileIsIgnored) {
        const auto json = GetClusterBridgeInfo({.UnmappedNodeIndexes = {0}});
        const auto& piles = json["BridgeInfo"]["Piles"].GetArraySafe();
        AssertBridgePileCounts(piles[0], 1, 2);
        AssertBridgePileAliveCounts(piles[0], 1, 1);
        AssertBridgePileCounts(piles[1], 1, 1);
        AssertBridgePileAliveCounts(piles[1], 1, 0);
    }

    Y_UNIT_TEST(ClusterBridgeEmptyPileMap) {
        const auto json = GetClusterBridgeInfo({.UnmappedNodeIndexes = {0, 1, 2, 3, 4, 5}});
        for (const auto& pile : json["BridgeInfo"]["Piles"].GetArraySafe()) {
            UNIT_ASSERT(!pile.Has("Nodes"));
            UNIT_ASSERT(!pile.Has("StorageNodes"));
            UNIT_ASSERT(!pile.Has("ComputeNodes"));
            AssertBridgePileUnknownAliveCounts(pile);
        }
    }

    Y_UNIT_TEST(TenantInfoTablesStorageIncludesTopicsWithPoolUsage)
    {
        CheckStorageLimitWithGroupSizeInUnits(false, false, {}, false, 100, 200);
    }

    Y_UNIT_TEST(TenantInfoTablesStorageIncludesTopicsWithoutPoolUsage)
    {
        CheckStorageLimitWithGroupSizeInUnits(false, false, {}, false, 0, 200,
            std::nullopt);
    }

    Y_UNIT_TEST(ClusterStorageLimitWithGroupSizeInUnits)
    {
        CheckStorageLimitWithGroupSizeInUnits(false, true);
    }

    Y_UNIT_TEST(ClusterStorageLimitWithGroupSizeInUnitsAndEnforcedSlotSize)
    {
        CheckStorageLimitWithGroupSizeInUnits(true, true);
    }

    // Returns the only tenant of /viewer/tenantinfo?storage=true, with the domain description patched by `fill`
    NJson::TJsonValue GetTenantInfoWithDomainDescription(std::function<void(NKikimrSubDomains::TDomainDescription&)> fill) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvSchemeShard::EvDescribeSchemeResult) {
                auto* response = ev->Get<TEvSchemeShard::TEvDescribeSchemeResult>();
                auto* domain = response->MutableRecord()->MutablePathDescription()->MutableDomainDescription();
                domain->ClearStoragePools();
                domain->ClearDiskSpaceUsage();
                domain->ClearDiskSpaceQuotaUsage();
                domain->ClearDomainState();
                domain->ClearDatabaseQuotas();
                fill(*domain);
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/tenantinfo?storage=true&use_cache=false HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Response->Status, "200", result->Response->Body);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const auto& tenants = json["TenantInfo"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(tenants.size(), 1);
        return tenants[0];
    }

    void AddStoragePools(NKikimrSubDomains::TDomainDescription& domain, std::initializer_list<TString> kinds) {
        for (const auto& kind : kinds) {
            auto* pool = domain.AddStoragePools();
            pool->SetName("/Root:" + kind);
            pool->SetKind(kind);
        }
    }

    void AddPoolUsage(NKikimrSubDomains::TDomainDescription& domain, const TString& kind, ui64 size) {
        auto* poolUsage = domain.MutableDiskSpaceUsage()->AddStoragePoolsUsage();
        poolUsage->SetPoolKind(kind);
        poolUsage->SetTotalSize(size);
    }

    // soft or hard quota equal to 0 means that the field must be absent
    void CheckTablesStorage(const NJson::TJsonValue& tenant, const TString& type, ui64 size, ui64 soft, ui64 hard) {
        const NJson::TJsonValue* found = nullptr;
        for (const auto& tablesStorage : tenant["TablesStorage"].GetArray()) {
            if (tablesStorage["Type"].GetString() == type) {
                UNIT_ASSERT_C(!found, "duplicate TablesStorage " << type);
                found = &tablesStorage;
            }
        }
        UNIT_ASSERT_C(found, "no TablesStorage " << type << " in " << tenant["TablesStorage"].GetStringRobust());
        const auto& tablesStorage = *found;
        UNIT_ASSERT_VALUES_EQUAL_C(tablesStorage["Size"].GetString(), ToString(size), type);
        if (soft) {
            UNIT_ASSERT_VALUES_EQUAL_C(tablesStorage["SoftQuota"].GetString(), ToString(soft), type);
            UNIT_ASSERT_VALUES_EQUAL_C(tablesStorage["Limit"].GetString(), ToString(soft), type);
        } else {
            UNIT_ASSERT_C(!tablesStorage.Has("SoftQuota"), tablesStorage.GetStringRobust());
            UNIT_ASSERT_C(!tablesStorage.Has("Limit"), tablesStorage.GetStringRobust());
        }
        if (hard) {
            UNIT_ASSERT_VALUES_EQUAL_C(tablesStorage["HardQuota"].GetString(), ToString(hard), type);
        } else {
            UNIT_ASSERT_C(!tablesStorage.Has("HardQuota"), tablesStorage.GetStringRobust());
        }
    }

    Y_UNIT_TEST(TenantInfoDomainStateAndDiskSpaceQuotaUsage)
    {
        const auto tenant = GetTenantInfoWithDomainDescription([](NKikimrSubDomains::TDomainDescription& domain) {
            AddStoragePools(domain, {"ssd", "hdd"});
            AddPoolUsage(domain, "ssd", 100);
            AddPoolUsage(domain, "hdd", 50);
            domain.MutableDiskSpaceUsage()->MutableTopics()->SetDataSize(30);
            // only the hard quota is configured, the effective soft quota is equal to it
            domain.MutableDatabaseQuotas()->set_data_size_hard_quota(1000);
            auto& quotaUsage = *domain.MutableDiskSpaceQuotaUsage();
            quotaUsage.SetMode(NKikimrSubDomains::TDiskSpaceQuotaUsage::MODE_OVERALL);
            auto* entry = quotaUsage.AddEntries();
            entry->SetPoolKind("");
            entry->SetUsage(180);
            entry->SetSoftQuota(1000);
            entry->SetHardQuota(1000);
            domain.MutableDomainState()->SetDiskQuotaExceeded(true);
            domain.MutableDomainState()->SetStorageSpaceExhausted(true);
        });

        // both are copied from the SchemeShard description as is
        const auto& domainState = tenant["DomainState"];
        UNIT_ASSERT_C(domainState.IsMap(), tenant.GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL(domainState["DiskQuotaExceeded"].GetBoolean(), true);
        UNIT_ASSERT_VALUES_EQUAL(domainState["StorageSpaceExhausted"].GetBoolean(), true);
        UNIT_ASSERT(!domainState.Has("SeparateStorageSpaceErrors"));
        UNIT_ASSERT_C(!domainState.Has("SmallBlobsQuotaExceeded"), domainState.GetStringRobust());
        const auto& quotaUsage = tenant["DiskSpaceQuotaUsage"];
        UNIT_ASSERT_C(quotaUsage.IsMap(), tenant.GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL(quotaUsage["Mode"].GetString(), "MODE_OVERALL");
        UNIT_ASSERT_VALUES_EQUAL(quotaUsage["Entries"].GetArray().size(), 1);
        const auto& entry = quotaUsage["Entries"][0];
        UNIT_ASSERT_VALUES_EQUAL(entry["PoolKind"].GetString(), "");
        UNIT_ASSERT_VALUES_EQUAL(entry["Usage"].GetString(), "180");
        UNIT_ASSERT_VALUES_EQUAL(entry["SoftQuota"].GetString(), "1000");
        UNIT_ASSERT_VALUES_EQUAL(entry["HardQuota"].GetString(), "1000");

        // TablesStorage keeps the raw configured database quotas on the main storage type
        UNIT_ASSERT_VALUES_EQUAL(tenant["TablesStorage"].GetArray().size(), 2);
        CheckTablesStorage(tenant, "SSD", 130, 0, 1000);
        CheckTablesStorage(tenant, "HDD", 50, 0, 0);
    }

    Y_UNIT_TEST_QUAD(TenantInfoDomainStateWithSeparateStorageErrors, quota, storage)
    {
        const auto tenant = GetTenantInfoWithDomainDescription([=](NKikimrSubDomains::TDomainDescription& domain) {
            if (quota) {
                domain.MutableDomainState()->SetDiskQuotaExceeded(true);
            }
            if (storage) {
                domain.MutableDomainState()->SetStorageSpaceExhausted(true);
                domain.MutableDomainState()->SetSeparateStorageSpaceErrors(true);
            }
        });

        UNIT_ASSERT_VALUES_EQUAL(tenant.Has("DomainState"), quota || storage);
        const auto& state = tenant["DomainState"];
        UNIT_ASSERT_VALUES_EQUAL(state.Has("DiskQuotaExceeded"), quota);
        UNIT_ASSERT_VALUES_EQUAL(state.Has("StorageSpaceExhausted"), storage);
        UNIT_ASSERT_VALUES_EQUAL(state.Has("SeparateStorageSpaceErrors"), storage);
        if (quota) {
            UNIT_ASSERT(state["DiskQuotaExceeded"].GetBoolean());
        }
        if (storage) {
            UNIT_ASSERT(state["StorageSpaceExhausted"].GetBoolean());
            UNIT_ASSERT(state["SeparateStorageSpaceErrors"].GetBoolean());
        }
    }

    Y_UNIT_TEST(TenantInfoWithoutDomainStateAndDiskSpaceQuotaUsage)
    {
        // e.g. an older SchemeShard that doesn't report DiskSpaceQuotaUsage, and no flag of DomainState is set
        const auto tenant = GetTenantInfoWithDomainDescription([](NKikimrSubDomains::TDomainDescription& domain) {
            AddStoragePools(domain, {"ssd", "hdd"});
            AddPoolUsage(domain, "ssd", 100);
            domain.MutableDatabaseQuotas()->set_data_size_soft_quota(800);
            domain.MutableDatabaseQuotas()->set_data_size_hard_quota(1000);
        });

        UNIT_ASSERT_C(!tenant.Has("DomainState"), tenant.GetStringRobust());
        UNIT_ASSERT_C(!tenant.Has("DiskSpaceQuotaUsage"), tenant.GetStringRobust());

        UNIT_ASSERT_VALUES_EQUAL(tenant["TablesStorage"].GetArray().size(), 1);
        CheckTablesStorage(tenant, "SSD", 100, 800, 1000);
    }

    Y_UNIT_TEST(TenantInfoDiskSpaceQuotaUsageOfRootHostedSubDomain)
    {
        // A subdomain without its own schemeshard: no SchemeShard in its processing params,
        // its quotas are enforced and described by the schemeshard that owns its path.
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        const TString subDomainPath = "/Root/sub";
        const ui64 rootSchemeShard = runtime.GetAppData().DomainsInfo->GetDomain()->SchemeRoot;
        const TPathId subDomainKey(rootSchemeShard, 100);
        bool described = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvNavigateKeySetResult: {
                    auto* x = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                    TSchemeCacheNavigate::TEntry& entry((*x)->Get()->Request->ResultSet.front());
                    if (CanonizePath(entry.Path) == subDomainPath) {
                        entry.Status = TSchemeCacheNavigate::EStatus::Ok;
                        entry.Kind = TSchemeCacheNavigate::EKind::KindSubdomain;
                        entry.DomainInfo = MakeIntrusive<TDomainInfo>(subDomainKey, subDomainKey);
                    }
                    break;
                }
                case TEvStateStorage::EvBoardInfo: {
                    // the database has no nodes of its own, the request is served here
                    auto* record = ev->Get<TEvStateStorage::TEvBoardInfo>();
                    if (record->Path == MakeEndpointsBoardPath(subDomainPath)) {
                        const_cast<TEvStateStorage::TEvBoardInfo::EStatus&>(record->Status) =
                            TEvStateStorage::TEvBoardInfo::EStatus::Ok;
                    }
                    break;
                }
                case TEvSchemeShard::EvDescribeSchemeResult: {
                    // the root schemeshard answers for the path; the subdomain itself is not created
                    auto& record = *ev->Get<TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord();
                    if (record.GetPath() == subDomainPath) {
                        described = true;
                        record.SetStatus(NKikimrScheme::StatusSuccess);
                        auto& domain = *record.MutablePathDescription()->MutableDomainDescription();
                        domain.Clear();
                        auto& quotaUsage = *domain.MutableDiskSpaceQuotaUsage();
                        quotaUsage.SetMode(NKikimrSubDomains::TDiskSpaceQuotaUsage::MODE_OVERALL);
                        auto* entry = quotaUsage.AddEntries();
                        entry->SetPoolKind("");
                        entry->SetUsage(1500);
                        entry->SetSoftQuota(800);
                        entry->SetHardQuota(1000);
                        domain.MutableDomainState()->SetDiskQuotaExceeded(true);
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/tenantinfo?database=/Root/sub&storage=true&direct=true&use_cache=false HTTP/1.1\r\n\r\n",
            endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Response->Status, "200", result->Response->Body);
        UNIT_ASSERT_C(described, "the subdomain was not described by the schemeshard that owns its path");

        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const NJson::TJsonValue* tenant = nullptr;
        for (const auto& item : json["TenantInfo"].GetArray()) {
            if (item["Name"].GetString() == subDomainPath) {
                tenant = &item;
            }
        }
        UNIT_ASSERT_C(tenant, result->Response->Body);
        UNIT_ASSERT_VALUES_EQUAL_C((*tenant)["DomainState"]["DiskQuotaExceeded"].GetBoolean(), true,
            tenant->GetStringRobust());
        const auto& quotaUsage = (*tenant)["DiskSpaceQuotaUsage"];
        UNIT_ASSERT_C(quotaUsage.IsMap(), tenant->GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL_C(quotaUsage["Entries"].GetArray().size(), 1, quotaUsage.GetStringRobust());
        const auto& entry = quotaUsage["Entries"][0];
        UNIT_ASSERT_VALUES_EQUAL(entry["Usage"].GetString(), "1500");
        UNIT_ASSERT_VALUES_EQUAL(entry["SoftQuota"].GetString(), "800");
        UNIT_ASSERT_VALUES_EQUAL(entry["HardQuota"].GetString(), "1000");
    }

    Y_UNIT_TEST(StorageLimitsCappedByUserChunkPool) {
        for (bool cluster : {false, true}) {
            for (ui64 poolSize : {0, 600}) {
                CheckStorageLimitWithGroupSizeInUnits(true, cluster, poolSize);
            }
        }
    }

    Y_UNIT_TEST(StorageLimitsWithOverflowingQuota) {
        for (bool cluster : {false, true}) {
            for (bool enforced : {false, true}) {
                CheckStorageLimitWithGroupSizeInUnits(enforced, cluster, {}, true);
                CheckStorageLimitWithGroupSizeInUnits(enforced, cluster, 600, true);
            }
        }
    }

    Y_UNIT_TEST(DatabaseStatsStorageLimitWithExpectedSlotSize)
    {
        TDatabaseStorageStats stats;
        NKikimrWhiteboard::TVDiskStateInfo vdisk;
        NKikimrWhiteboard::TPDiskStateInfo pdisk;
        pdisk.SetExpectedSlotSize(100);
        pdisk.SetEnforcedDynamicSlotSize(96);
        pdisk.SetExpectedSlotCount(10);
        pdisk.SetTotalSize(10000);
        pdisk.SetSlotSizeInUnits(2);

        stats.AddVDisk(vdisk, pdisk, 4);

        UNIT_ASSERT_VALUES_EQUAL(stats.Total, 384);
        UNIT_ASSERT(!stats.UnknownSlotSize);

        auto check = [&](ui64 expectedTotal, ui32 groupSizeInUnits = 4) {
            TDatabaseStorageStats result;
            result.AddVDisk(vdisk, pdisk, groupSizeInUnits);
            UNIT_ASSERT_VALUES_EQUAL(result.Total, expectedTotal);
            UNIT_ASSERT(!result.UnknownSlotSize);
        };
        pdisk.ClearEnforcedDynamicSlotSize();
        check(400);
        pdisk.SetEnforcedDynamicSlotSize(100);
        check(400);
        pdisk.SetTotalSize(350);
        check(400);
        pdisk.SetUserChunkPoolSize(300);
        check(300);
        pdisk.SetEnforcedDynamicSlotSize(ui64{1} << 40);
        check(300, ui32{1} << 24);
        pdisk.ClearUserChunkPoolSize();
        check(Max<ui64>(), Max<ui32>());
        pdisk.SetUserChunkPoolSize(0);
        check(0);
    }

    Y_UNIT_TEST(DatabaseStatsStorageLimitWithDynamicSlotSize)
    {
        TDatabaseStorageStats stats;
        NKikimrWhiteboard::TVDiskStateInfo vdisk;
        NKikimrWhiteboard::TPDiskStateInfo pdisk;
        pdisk.SetEnforcedDynamicSlotSize(100);
        pdisk.SetExpectedSlotCount(10);
        pdisk.SetTotalSize(10000);
        pdisk.SetSlotSizeInUnits(2);

        stats.AddVDisk(vdisk, pdisk, 4);

        UNIT_ASSERT_VALUES_EQUAL(stats.Total, 200);
        UNIT_ASSERT(!stats.UnknownSlotSize);
    }

    Y_UNIT_TEST(DatabaseStatsStorageLimitWithExpectedSlotCount)
    {
        TDatabaseStorageStats stats;
        NKikimrWhiteboard::TVDiskStateInfo vdisk;
        NKikimrWhiteboard::TPDiskStateInfo pdisk;
        pdisk.SetExpectedSlotCount(10);
        pdisk.SetTotalSize(1000);
        pdisk.SetSlotSizeInUnits(3);

        stats.AddVDisk(vdisk, pdisk, 5);

        UNIT_ASSERT_VALUES_EQUAL(stats.Total, 200);
        UNIT_ASSERT(!stats.UnknownSlotSize);
    }

    Y_UNIT_TEST(DatabaseStatsStorageLimitWithUnknownSlotSize)
    {
        TDatabaseStorageStats stats;
        NKikimrWhiteboard::TVDiskStateInfo vdisk;
        vdisk.SetAvailableSize(75);
        NKikimrWhiteboard::TPDiskStateInfo pdisk;
        pdisk.SetTotalSize(1000);

        stats.AddVDisk(vdisk, pdisk, 1);

        UNIT_ASSERT_VALUES_EQUAL(stats.Total, 75);
        UNIT_ASSERT(stats.UnknownSlotSize);
    }

    Y_UNIT_TEST(StorageGroupDiskSpaceDoesNotDependOnUsage)
    {
        TStorageGroups::TGroup group;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 99;
        vdisk.AvailableSize = 1;
        vdisk.DiskSpace = NKikimrViewer::EFlag::Green;

        TStorageGroups::TPDisk pdisk;
        pdisk.EnforcedDynamicSlotSize = 100;

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});

        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 99.0, 1e-6);
        UNIT_ASSERT_VALUES_EQUAL(NKikimrViewer::EFlag_Name(group.DiskSpace), "Green");
    }

    Y_UNIT_TEST(StorageGroupUsageWithDynamicSlotSize)
    {
        // In this test vdisk.AvailableSize is intentionally inconsistent with pdisk.EnforcedDynamicSlotSize
        // The test checks that EnforcedDynamicSlotSize takes the precedence and that vdisk weight is accounted

        TStorageGroups::TGroup group;
        group.GroupSizeInUnits = 2;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 100;
        vdisk.AvailableSize = 900;

        TStorageGroups::TPDisk pdisk;
        pdisk.EnforcedDynamicSlotSize = 100;
        pdisk.SlotSizeInUnits = 1;
        pdisk.TotalSize = 10000;
        pdisk.AvailableSize = 9000;
        pdisk.SlotCount = 10;

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 200);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 50.0, 1e-6);
    }

    Y_UNIT_TEST(StorageGroupUsageWithExpectedSlotSize)
    {
        TStorageGroups::TGroup group;
        group.GroupSizeInUnits = 2;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 25;
        vdisk.AvailableSize = 900;

        TStorageGroups::TPDisk pdisk;
        pdisk.ExpectedSlotSize = 100;
        pdisk.EnforcedDynamicSlotSize = 96;
        pdisk.SlotSizeInUnits = 2;
        pdisk.TotalSize = 10000;
        pdisk.AvailableSize = 9000;
        pdisk.SlotCount = 10;

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 192);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 167);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 100.0 * 25 / 192, 1e-6);

        pdisk.EnforcedDynamicSlotSize = 0;
        vdisk.AvailableSize = 900;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 200);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 175);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 12.5, 1e-6);

        pdisk.TotalSize = 180;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 200);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 175);
        pdisk.UserChunkPoolSize = 150;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 150);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 125);
        group.GroupSizeInUnits = ui32{1} << 24;
        pdisk.EnforcedDynamicSlotSize = ui64{1} << 40;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 150);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 125);
        pdisk.UserChunkPoolSize.reset();
        vdisk.AvailableSize = 900;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 900);
        pdisk.UserChunkPoolSize = 0;
        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 0);
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 0);
    }

    Y_UNIT_TEST(StorageGroupUsageWithoutDynamicSlotSize)
    {
        TStorageGroups::TGroup group;
        group.GroupSizeInUnits = 2;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 100;
        vdisk.AvailableSize = 1; // intentionally inconsistent, doesn't matter

        TStorageGroups::TPDisk pdisk;
        pdisk.EnforcedDynamicSlotSize = 0;
        pdisk.TotalSize = 10000;
        pdisk.AvailableSize = 1; // intentionally inconsistent, doesn't matter
        pdisk.SlotCount = 10;

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 2000);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 5.0, 1e-6);
    }

    Y_UNIT_TEST(StorageGroupUsageAboveHundredWhenVDiskOvergrowsSlot)
    {
        // A VDisk can overgrow its nominal per-slot share (soft-partitioned PDisk with
        // empty neighbour slots). Usage is intentionally allowed to exceed 100% as an
        // over-subscription signal, and the disk's real AvailableSize must be preserved
        // (not clobbered to 0). nominal slot = 1890/10 = 189, weight = GetOwnerWeight(0,0) = 1.
        TStorageGroups::TGroup group;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 346;   // overgrown past the 189 nominal slot
        vdisk.AvailableSize = 100;   // real headroom the disk still reports

        TStorageGroups::TPDisk pdisk;
        pdisk.TotalSize = 1890;
        pdisk.SlotCount = 10;

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});

        // Usage stays honest and above 100% (346/189 ~= 183%).
        UNIT_ASSERT_VALUES_EQUAL(group.Used, 346);
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 189);
        UNIT_ASSERT_GT(group.Usage, 100.0);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 100.0 * 346 / 189, 1e-3);
        // Bug fix: real headroom preserved instead of forced to 0.
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 100);
    }

    Y_UNIT_TEST(StorageGroupUsageAtNominalSlotBoundary)
    {
        // Boundary: AllocatedSize == nominal slotSize. Fully-used slot: Usage == 100%.
        TStorageGroups::TGroup group;
        auto& vdisk = group.VDisks.emplace_back();
        vdisk.VSlotId = TVSlotId(1, 1, 1);
        vdisk.AllocatedSize = 189;
        vdisk.AvailableSize = 0;

        TStorageGroups::TPDisk pdisk;
        pdisk.TotalSize = 1890;
        pdisk.SlotCount = 10;   // slot = 189

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pdisk}});

        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 189);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 100.0, 1e-6);
    }

    Y_UNIT_TEST(StorageGroupUsageAboveHundredWithMixedVDisks)
    {
        // Aggregate case: one overgrown vdisk (alloc 900 > slot 100, real avail 50) and one
        // under-filled (alloc 10, avail 90). Usage stays honest: Limit=200, Used=910 -> 455%.
        // Group Available sums real headroom (50 + 90), with the overgrown disk's 50 kept.
        TStorageGroups::TGroup group;
        auto& v0 = group.VDisks.emplace_back();
        v0.VSlotId = TVSlotId(1, 1, 1);
        v0.AllocatedSize = 900;   // overgrown
        v0.AvailableSize = 50;    // real headroom kept (was clobbered to 0)
        auto& v1 = group.VDisks.emplace_back();
        v1.VSlotId = TVSlotId(1, 2, 1);
        v1.AllocatedSize = 10;    // under-filled
        v1.AvailableSize = 90;

        TStorageGroups::TPDisk pd0;
        pd0.TotalSize = 1000;
        pd0.SlotCount = 10;       // slot = 100
        TStorageGroups::TPDisk pd1;
        pd1.TotalSize = 1000;
        pd1.SlotCount = 10;       // slot = 100

        group.CalcAvailableAndDiskSpace({{TPDiskId(1, 1), pd0}, {TPDiskId(1, 2), pd1}});

        UNIT_ASSERT_VALUES_EQUAL(group.Used, 910);
        UNIT_ASSERT_VALUES_EQUAL(group.Limit, 200);
        UNIT_ASSERT_GT(group.Usage, 100.0);
        UNIT_ASSERT_DOUBLES_EQUAL(group.Usage, 100.0 * 910 / 200, 1e-6);
        // Bug fix: overgrown disk's real 50 preserved -> Available = 50 + 90.
        UNIT_ASSERT_VALUES_EQUAL(group.Available, 140);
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest("GET /viewer/json/nodes?database=/Root/serverless&tablets=true&enums=true&sort=&direct=1 HTTP/1.1\r\n\r\n", endpoint, {});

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        Ctest << "result: " << result->Response->Body << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(result->Response->Body, &json, true);
        }
        catch (yexception ex) {
            Ctest << ex.what() << Endl;
        }
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalNodes"), "1");
        UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundNodes"), "1");
    }

    Y_UNIT_TEST(DDiskViewerRequestKeepsNodeIdentity) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateRequest) {
                UNIT_ASSERT(ev->Get<TEvWhiteboard::TEvPDiskStateRequest>()->Record.GetIncludeDDiskState());
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateResponse) {
                auto& record = ev->Get<TEvWhiteboard::TEvPDiskStateResponse>()->Record;
                record.ClearDDiskStateInfo();
                auto* disk = record.AddDDiskStateInfo();
                disk->SetPDiskId(1000);
                disk->SetDDiskSlotId(1010);
                disk->SetDDiskOccupancy(0.25 * ev->Sender.NodeId());
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        auto request = MakeHolder<TEvViewer::TEvViewerRequest>();
        request->Record.MutablePDiskRequest()->SetIncludeDDiskState(true);
        request->Record.SetTimeout(10000);
        for (ui32 index = 0; index < 2; ++index) {
            request->Record.MutableLocation()->AddNodeId(runtime.GetNodeId(index));
        }
        runtime.Send(new IEventHandle(MakeViewerID(0), sender, request.Release()));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<TEvViewer::TEvViewerResponse>(handle);
        const auto& disks = result->Record.GetPDiskResponse().GetDDiskStateInfo();
        UNIT_ASSERT_VALUES_EQUAL(disks.size(), 2);
        THashSet<ui32> nodes;
        for (const auto& disk : disks) {
            nodes.insert(disk.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(disk.GetDDiskOccupancy(), 0.25 * disk.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(disk.GetPDiskId(), 1000);
            UNIT_ASSERT_VALUES_EQUAL(disk.GetDDiskSlotId(), 1010);
        }
        UNIT_ASSERT(nodes.contains(runtime.GetNodeId(0)));
        UNIT_ASSERT(nodes.contains(runtime.GetNodeId(1)));
    }

    Y_UNIT_TEST(PDiskReportsDDisksSeparately) {
        using TDDiskState = NKikimrWhiteboard::TDDiskStateInfo;
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        const auto bscActor = ResolveTablet(runtime, MakeBSControllerID());
        const auto sender = runtime.AllocateEdgeActor();
        const auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        bool withSample = true;
        bool includeDDisks = false;
        bool returnDDiskPoolNames = false;
        bool legacyController = false;
        std::optional<TDDiskState::EComponentStatus> bufferStatus;
        ui32 storagePoolRequests = 0;
        ui32 groupRequests = 0;
        std::shared_ptr<NSysView::TEvSysView::TEvGetVSlotsResponse> cachedVSlots;
        std::shared_ptr<NSysView::TEvSysView::TEvGetStoragePoolsResponse> cachedPools;
        std::shared_ptr<NSysView::TEvSysView::TEvGetGroupsResponse> cachedGroups;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (ev->GetRecipientRewrite() == bscActor) {
                // The controller forwards these requests to its system views collector.
                storagePoolRequests += type == NSysView::TEvSysView::EvGetStoragePoolsRequest;
                groupRequests += type == NSysView::TEvSysView::EvGetGroupsRequest;
            }
            if (type == NSysView::TEvSysView::EvGetVSlotsRequest) {
                const auto& request = ev->Get<NSysView::TEvSysView::TEvGetVSlotsRequest>()->Record;
                returnDDiskPoolNames = request.GetIncludeDDiskPoolNames();
                UNIT_ASSERT_VALUES_EQUAL(returnDDiskPoolNames, includeDDisks);
            }
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetVSlotsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetVSlotsResponse>()->Record;
                record.ClearEntries();
                for (ui32 slot : {1012, 1010, 1011}) {
                    auto* entry = record.AddEntries();
                    entry->MutableKey()->SetNodeId(runtime.GetNodeId(0));
                    entry->MutableKey()->SetPDiskId(1);
                    entry->MutableKey()->SetVSlotId(slot);
                    entry->MutableInfo()->SetGroupId(42);
                    entry->MutableInfo()->SetDDisk(true);
                    if (returnDDiskPoolNames && !legacyController) {
                        entry->MutableInfo()->SetStoragePoolName("ddisk-pool");
                    }
                }
                auto* ordinary = record.AddEntries();
                ordinary->MutableKey()->SetNodeId(runtime.GetNodeId(0));
                ordinary->MutableKey()->SetPDiskId(1);
                ordinary->MutableKey()->SetVSlotId(1001);
                ordinary->MutableInfo()->SetGroupId(43);
                if (legacyController) {
                    cachedVSlots = std::make_shared<NSysView::TEvSysView::TEvGetVSlotsResponse>();
                    cachedVSlots->Record.CopyFrom(record);
                }
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                record.ClearEntries();
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetBoxId(1);
                entry->MutableKey()->SetStoragePoolId(7);
                entry->MutableInfo()->SetName("ddisk-pool");
                cachedPools = std::make_shared<NSysView::TEvSysView::TEvGetStoragePoolsResponse>();
                cachedPools->Record.CopyFrom(record);
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                record.ClearEntries();
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetGroupId(42);
                entry->MutableInfo()->SetBoxId(1);
                entry->MutableInfo()->SetStoragePoolId(7);
                cachedGroups = std::make_shared<NSysView::TEvSysView::TEvGetGroupsResponse>();
                cachedGroups->Record.CopyFrom(record);
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateRequest) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvWhiteboard::TEvPDiskStateRequest>()->Record.GetIncludeDDiskState(), includeDDisks);
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateResponse) {
                auto& record = ev->Get<TEvWhiteboard::TEvPDiskStateResponse>()->Record;
                record.ClearDDiskStateInfo();
                if (bufferStatus) {
                    record.ClearPDiskStateInfo();
                    auto* pdisk = record.AddPDiskStateInfo();
                    pdisk->SetPDiskId(1);
                    pdisk->SetState(NKikimrBlobStorage::TPDiskState::Normal);
                    pdisk->SetTotalSize(1000);
                    pdisk->SetAvailableSize(900);
                }
                if (withSample) {
                    for (auto [pdisk, slot] : {std::make_pair(2u, 1009u), {1u, 1012u}, {1u, 1010u}, {1u, 1011u}}) {
                        auto* sample = record.AddDDiskStateInfo();
                        sample->SetPDiskId(pdisk);
                        sample->SetDDiskSlotId(slot);
                        if (slot == 1012) {
                            sample->SetHasWhiteboardData(false);
                            sample->SetDDiskStatus(TDDiskState::Ready);
                            continue;
                        }
                        sample->SetDDiskOccupancy(0.25);
                        sample->SetPersistentBufferOccupancy(0.5);
                        sample->SetAllocatedSize(1024);
                        if (slot == 1010) {
                            sample->SetPersistentBufferId("whiteboard-buffer-id");
                            if (bufferStatus) {
                                sample->SetPersistentBufferStatus(*bufferStatus);
                                sample->SetPersistentBufferOccupancy(0.95);
                            }
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                ev->Get<TEvWhiteboard::TEvVDiskStateResponse>()->Record.ClearVDiskStateInfo();
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        auto queryNodes = [&](TStringBuf params) {
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /viewer/nodes?" << params << " HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(result->Response->Body, &json));
            return json;
        };
        auto queryPDisk = [&](const TString& mode) {
            THttpRequest httpReq(HTTP_METHOD_GET);
            httpReq.CgiParameters.emplace("node_id", ToString(runtime.GetNodeId(0)));
            httpReq.CgiParameters.emplace("pdisk_id", "1");
            if (!mode.empty()) {
                httpReq.CgiParameters.emplace("include_ddisks", mode);
            }
            auto page = MakeHolder<TMonPage>("pdisk", "title");
            TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/info", nullptr);
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NMon::TEvHttpInfo>(monReq)));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);
            const auto bodyPos = result->Answer.find("\r\n\r\n");
            UNIT_ASSERT_C(bodyPos != TString::npos, result->Answer);
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(result->Answer.substr(bodyPos + 4), &json), result->Answer);
            return json;
        };
        auto checkDisks = [&](const NJson::TJsonValue& disks, bool sample, bool fallback) {
            const auto& vdisks = disks["VDisks"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(vdisks.size(), fallback ? (includeDDisks ? 1 : 4) : 0);
            THashSet<ui32> groups;
            for (const auto& disk : vdisks) {
                groups.insert(disk["VDiskId"]["GroupID"].GetUInteger());
            }
            UNIT_ASSERT_VALUES_EQUAL(groups.contains(43), fallback);
            UNIT_ASSERT_VALUES_EQUAL(groups.contains(42), fallback && !includeDDisks);
            if (!includeDDisks) {
                UNIT_ASSERT(!disks.Has("DDisks"));
                return;
            }
            const auto& ddisks = disks["DDisks"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(ddisks.size(), 3 + (!fallback && sample ? 1 : 0));
            for (ui32 i = 0; i < 3; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(ddisks[i]["PDiskId"].GetUInteger(), 1);
                UNIT_ASSERT_VALUES_EQUAL(ddisks[i]["DDiskSlotId"].GetUInteger(), 1010 + i);
                UNIT_ASSERT_VALUES_EQUAL(ddisks[i]["GroupId"].GetUInteger(), 42);
            }
            if (!fallback && sample) {
                // A whiteboard-only disk has no controller group identity.
                UNIT_ASSERT_VALUES_EQUAL(ddisks[3]["PDiskId"].GetUInteger(), 2);
                UNIT_ASSERT_VALUES_EQUAL(ddisks[3]["DDiskSlotId"].GetUInteger(), 1009);
                UNIT_ASSERT(!ddisks[3].Has("GroupId"));
            }
            UNIT_ASSERT_VALUES_EQUAL(ddisks[1]["PersistentBufferId"].GetString(),
                MakeBlobStoragePersistentBufferId(runtime.GetNodeId(0), 1, 1011).ToString());
            const auto& disk = disks["DDisks"][0];
            UNIT_ASSERT_VALUES_EQUAL(disk["HasWhiteboardData"].GetBoolean(), sample);
            UNIT_ASSERT_VALUES_EQUAL(disk["NodeId"].GetUInteger(), runtime.GetNodeId(0));
            UNIT_ASSERT_VALUES_EQUAL(disk["DDiskSlotId"].GetUInteger(), 1010);
            UNIT_ASSERT_VALUES_EQUAL(disk["DDiskPath"].GetString(), "actors/ddisks/ddisk_p000000001_s000001010");
            UNIT_ASSERT_VALUES_EQUAL(disk["PersistentBufferId"].GetString(),
                sample ? TString("whiteboard-buffer-id") : MakeBlobStoragePersistentBufferId(runtime.GetNodeId(0), 1, 1010).ToString());
            UNIT_ASSERT_VALUES_EQUAL(disk.Has("DDiskOccupancy"), sample);
            UNIT_ASSERT_VALUES_EQUAL(disk.Has("AllocatedSize"), sample);
            const auto& healthOnly = ddisks[2];
            UNIT_ASSERT(healthOnly.Has("HasWhiteboardData"));
            UNIT_ASSERT(!healthOnly["HasWhiteboardData"].GetBoolean());
            UNIT_ASSERT_VALUES_EQUAL(healthOnly.Has("DDiskStatus"), sample);
            UNIT_ASSERT(!healthOnly.Has("DDiskOccupancy"));
            UNIT_ASSERT(!healthOnly.Has("AllocatedSize"));
        };
        for (const TString& mode : {TString(), TString("false"), TString("true")}) {
            includeDDisks = mode == "true";
            TString extraParams;
            if (!mode.empty()) {
                extraParams = TStringBuilder() << "&include_ddisks=" << mode;
            }
            for (bool sample : {true, false}) {
                withSample = sample;
                storagePoolRequests = 0;
                groupRequests = 0;
                const auto json = queryPDisk(mode);
                checkDisks(json["Whiteboard"], sample, true);
                UNIT_ASSERT_VALUES_EQUAL(storagePoolRequests, 0);
                UNIT_ASSERT_VALUES_EQUAL(groupRequests, 0);
                if (includeDDisks) {
                    for (const auto& disk : json["Whiteboard"]["DDisks"].GetArray()) {
                        UNIT_ASSERT_VALUES_EQUAL(disk["StoragePoolName"].GetString(), "ddisk-pool");
                    }
                }
                for (bool offload : {false, true}) {
                    storagePoolRequests = 0;
                    groupRequests = 0;
                    const auto minimalJson = queryNodes(TStringBuilder() << "type=static&fields_required=NodeId"
                        << extraParams << "&offload_merge=" << (offload ? "true" : "false"));
                    UNIT_ASSERT_VALUES_EQUAL(minimalJson["Nodes"].GetArray().size(), 1);
                    UNIT_ASSERT(!minimalJson["Nodes"][0].Has("DDisks"));
                    UNIT_ASSERT_VALUES_EQUAL(minimalJson["FieldsAvailable"].GetString().size(), 37);
                    UNIT_ASSERT_VALUES_EQUAL(minimalJson["FieldsRequired"].GetString().size(), 37);
                    UNIT_ASSERT_VALUES_EQUAL(storagePoolRequests, 0);
                    UNIT_ASSERT_VALUES_EQUAL(groupRequests, 0);
                    for (bool useCache : {false, true}) {
                        storagePoolRequests = 0;
                        groupRequests = 0;
                        const auto nodesJson = queryNodes(TStringBuilder() << "type=static&fields_required=NodeId,VDisks"
                            << extraParams << "&offload_merge=" << (offload ? "true" : "false")
                            << "&use_cache=" << (useCache ? "true" : "false"));
                        const auto& nodes = nodesJson["Nodes"].GetArray();
                        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 1);
                        // A successful empty whiteboard response does not trigger the nodes VDisk fallback.
                        checkDisks(nodes[0], sample, false);
                        const auto& required = nodesJson["FieldsRequired"].GetString();
                        const auto& available = nodesJson["FieldsAvailable"].GetString();
                        UNIT_ASSERT_VALUES_EQUAL(required.size(), includeDDisks ? 38 : 37);
                        UNIT_ASSERT_VALUES_EQUAL(available.size(), required.size());
                        if (includeDDisks) {
                            UNIT_ASSERT_VALUES_EQUAL(required.front(), '1');
                            UNIT_ASSERT_VALUES_EQUAL(available.front(), '1');
                            for (ui32 i = 0; i < 3; ++i) {
                                UNIT_ASSERT_VALUES_EQUAL(nodes[0]["DDisks"][i]["StoragePoolName"].GetString(), "ddisk-pool");
                            }
                        }
                        UNIT_ASSERT_VALUES_EQUAL(storagePoolRequests, 0);
                        UNIT_ASSERT_VALUES_EQUAL(groupRequests, 0);
                    }
                }
            }
        }

        includeDDisks = true;
        legacyController = true;
        for (bool useCache : {false, true}) {
            if (useCache) {
                // Install completed legacy snapshots to exercise fallback without additional controller requests.
                UNIT_ASSERT(cachedVSlots && cachedPools && cachedGroups);
                runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<TEvViewer::TEvUpdateSharedCacheTabletResponse>(cachedVSlots)));
                runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<TEvViewer::TEvUpdateSharedCacheTabletResponse>(cachedPools)));
                runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<TEvViewer::TEvUpdateSharedCacheTabletResponse>(cachedGroups)));
            }
            storagePoolRequests = 0;
            groupRequests = 0;
            const auto json = queryNodes(useCache ? "type=static&fields_required=DDisks&use_cache=true"
                                                  : "type=static&fields_required=DDisks&use_cache=false");
            const auto& disks = json["Nodes"][0]["DDisks"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(disks.size(), 3);
            for (const auto& disk : disks) {
                UNIT_ASSERT_VALUES_EQUAL(disk["StoragePoolName"].GetString(), "ddisk-pool");
            }
            UNIT_ASSERT_VALUES_EQUAL(storagePoolRequests, useCache ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(groupRequests, useCache ? 0 : 1);
        }

        withSample = false;
        storagePoolRequests = 0;
        groupRequests = 0;
        const auto legacyPDisk = queryPDisk("true");
        checkDisks(legacyPDisk["Whiteboard"], false, true);
        for (const auto& disk : legacyPDisk["Whiteboard"]["DDisks"].GetArray()) {
            UNIT_ASSERT_VALUES_EQUAL(disk["StoragePoolName"].GetString(), "ddisk-pool");
        }
        UNIT_ASSERT_VALUES_EQUAL(storagePoolRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(groupRequests, 1);

        legacyController = false;
        withSample = true;
        for (const auto status : {TDDiskState::Broken, TDDiskState::Stopping}) {
            bufferStatus = status;
            for (TStringBuf filter : {"missing", "space"}) {
                const auto json = queryNodes(TStringBuilder() << "type=static&fields_required=DDisks&offload_merge=false&with=" << filter);
                const bool expectedNode = status == TDDiskState::Broken || filter == "space";
                UNIT_ASSERT(json.Has("FoundNodes"));
                UNIT_ASSERT_VALUES_EQUAL(json["FoundNodes"].GetUIntegerRobust(), expectedNode ? 1 : 0);
                if (expectedNode) {
                    const auto& node = json["Nodes"][0];
                    UNIT_ASSERT(!node.Has("PDisks"));
                    UNIT_ASSERT(!node.Has("VDisks"));
                    UNIT_ASSERT_VALUES_EQUAL(node["DDisks"].GetArray().size(), 4);
                    UNIT_ASSERT_VALUES_EQUAL(node["DDisks"][0]["PersistentBufferStatus"].GetString(),
                        status == TDDiskState::Broken ? "Broken" : "Stopping");
                }
            }
        }
    }

    Y_UNIT_TEST(PDiskMergesMixedSlotsFromWhiteboardAndBSC) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const ui32 nodeId = runtime.GetNodeId(0);
        bool hasWhiteboardPDisk = true;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetPDisksResponse>()->Record;
                    record.ClearEntries();
                    auto* entry = record.AddEntries();
                    entry->MutableKey()->SetNodeId(nodeId);
                    entry->MutableKey()->SetPDiskId(1);
                    entry->MutableInfo()->SetExpectedSlotCount(7);
                    entry->MutableInfo()->SetNumActiveSlots(3);
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto& record = ev->Get<NSysView::TEvSysView::TEvGetVSlotsResponse>()->Record;
                    record.ClearEntries();
                    for (ui32 slotId : {1001, 1002, 1010}) {
                        auto* entry = record.AddEntries();
                        entry->MutableKey()->SetNodeId(nodeId);
                        entry->MutableKey()->SetPDiskId(1);
                        entry->MutableKey()->SetVSlotId(slotId);
                        entry->MutableInfo()->SetGroupId(slotId);
                        entry->MutableInfo()->SetGroupGeneration(1);
                        entry->MutableInfo()->SetDDisk(slotId == 1010);
                    }
                    break;
                }
                case TEvWhiteboard::EvPDiskStateResponse: {
                    auto& record = ev->Get<TEvWhiteboard::TEvPDiskStateResponse>()->Record;
                    record.ClearPDiskStateInfo();
                    record.ClearDDiskStateInfo();
                    if (hasWhiteboardPDisk) {
                        auto* disk = record.AddPDiskStateInfo();
                        disk->SetPDiskId(1);
                        disk->SetExpectedSlotCount(9);
                    }
                    auto* disk = record.AddDDiskStateInfo();
                    disk->SetPDiskId(1);
                    disk->SetDDiskSlotId(1010);
                    disk->SetHasWhiteboardData(false);
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto& record = ev->Get<TEvWhiteboard::TEvVDiskStateResponse>()->Record;
                    record.ClearVDiskStateInfo();
                    for (ui32 slotId : {1001, 1010}) {
                        auto* vdisk = record.AddVDiskStateInfo();
                        vdisk->SetPDiskId(1);
                        vdisk->SetVDiskSlotId(slotId);
                        vdisk->MutableVDiskId()->SetGroupID(slotId);
                        vdisk->MutableVDiskId()->SetGroupGeneration(1);
                        vdisk->SetAllocatedSize(123);
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (const bool withPDisk : {true, false}) {
            hasWhiteboardPDisk = withPDisk;
            THttpRequest httpReq(HTTP_METHOD_GET);
            httpReq.CgiParameters.emplace("node_id", ToString(nodeId));
            httpReq.CgiParameters.emplace("pdisk_id", "1");
            httpReq.CgiParameters.emplace("include_ddisks", "true");
            auto page = MakeHolder<TMonPage>("pdisk", "title");
            TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/info", nullptr);
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NMon::TEvHttpInfo>(monReq)));
            TAutoPtr<IEventHandle> handle;
            const auto* result = runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle);
            const auto bodyPos = result->Answer.find("\r\n\r\n");
            UNIT_ASSERT_C(bodyPos != TString::npos, result->Answer);
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(result->Answer.substr(bodyPos + 4), &json), result->Answer);
            const auto& whiteboard = json["Whiteboard"];
            UNIT_ASSERT_VALUES_EQUAL(whiteboard["PDisk"]["ExpectedSlotCount"].GetUInteger(), withPDisk ? 9 : 7);
            UNIT_ASSERT_VALUES_EQUAL(whiteboard["PDisk"]["NumActiveSlots"].GetUInteger(), 3);

            const auto& vdisks = whiteboard["VDisks"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(vdisks.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(vdisks[0]["VDiskSlotId"].GetUInteger(), 1001);
            UNIT_ASSERT_VALUES_EQUAL(vdisks[0]["AllocatedSize"].GetString(), "123");
            UNIT_ASSERT_VALUES_EQUAL(vdisks[1]["VDiskSlotId"].GetUInteger(), 1002);
            UNIT_ASSERT_VALUES_EQUAL(vdisks[1]["NodeId"].GetUInteger(), nodeId);
            UNIT_ASSERT(vdisks[1].Has("HasWhiteboardData"));
            UNIT_ASSERT(!vdisks[1]["HasWhiteboardData"].GetBoolean());

            const auto& ddisks = whiteboard["DDisks"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(ddisks.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(ddisks[0]["DDiskSlotId"].GetUInteger(), 1010);
            UNIT_ASSERT(ddisks[0].Has("HasWhiteboardData"));
            UNIT_ASSERT(!ddisks[0]["HasWhiteboardData"].GetBoolean());
        }
    }

    enum class EStorageStatsScenario : ui8 {
        Complete = 0,
        MissingBatch,
        TimeoutBeforeBatch,
        TimeoutAfterBatch,
        BlockedPipe,
    };

    TActorId GetStorageStatsScheduler(TTestActorRuntime& runtime) {
        const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(0), 0);
        const IViewer* viewer = dynamic_cast<const IViewer*>(runtime.FindActor(viewerId));
        UNIT_ASSERT(viewer);
        runtime.WaitFor("viewer storage stats scheduler", [&] { return static_cast<bool>(viewer->StorageStatsScheduler); }, TDuration::Seconds(1));
        return viewer->StorageStatsScheduler;
    }

    void CheckStorageStatsStream(EStorageStatsScenario scenario) {
        TPortManager ports;
        const TServerSettings settings = TServerSettings(ports.GetPort())
            .SetNodeCount(1).SetUseRealThreads(false).SetDomainName("Root").SetUseSectorMap(true).InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId client = runtime.AllocateEdgeActor();
        server.SetupRootStoragePools(client);

        const ui32 nodeId = runtime.GetNodeId();
        const TActorId vdisks = runtime.AllocateEdgeActor();
        const TActorId scan = runtime.AllocateEdgeActor();
        for (ui32 slot : {1001u, 1002u}) {
            runtime.RegisterService(MakeBlobStorageVDiskID(nodeId, 42, slot), vdisks);
        }
        using TSysView = NSysView::TEvSysView;
        const auto& pool = settings.StoragePoolTypes.at("test");
        const TTestActorRuntime::TEventObserverHolder pools = runtime.AddObserver<TSysView::TEvGetStoragePoolsResponse>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            auto* entry = record.AddEntries();
            entry->MutableKey()->SetBoxId(pool.GetBoxId());
            entry->MutableKey()->SetStoragePoolId(pool.GetStoragePoolId());
            entry->MutableInfo()->SetName(pool.GetName());
        });
        const TTestActorRuntime::TEventObserverHolder groups = runtime.AddObserver<TSysView::TEvGetGroupsResponse>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            auto* group = record.AddEntries();
            group->MutableKey()->SetGroupId(17);
            group->MutableInfo()->SetBoxId(pool.GetBoxId());
            group->MutableInfo()->SetStoragePoolId(pool.GetStoragePoolId());
        });
        const TTestActorRuntime::TEventObserverHolder slots = runtime.AddObserver<TSysView::TEvGetVSlotsResponse>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            for (ui32 slot : {1001u, 1002u}) {
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetNodeId(nodeId);
                entry->MutableKey()->SetPDiskId(42);
                entry->MutableKey()->SetVSlotId(slot);
                entry->MutableInfo()->SetGroupId(17);
            }
        });
        const TTestActorRuntime::TEventObserverHolder board = runtime.AddObserver<TEvStateStorage::TEvBoardInfo>([&](auto& ev) {
            if (ev->Get()->Path == MakeEndpointsBoardPath("/Root") && ev->Get()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                runtime.Send(IEventHandle::Create(ev->Recipient, ev->Sender, NActors::NewEvent<TEvStateStorage::TEvBoardInfo>(
                    TEvStateStorage::TEvBoardInfo::EStatus::Ok, ev->Get()->Path), 0, ev->Cookie));
                ev.Reset();
            }
        });

        const bool timeOut = scenario == EStorageStatsScenario::TimeoutBeforeBatch || scenario == EStorageStatsScenario::TimeoutAfterBatch;
        const bool blockedPipe = scenario == EStorageStatsScenario::BlockedPipe;
        const TActorId scheduler = GetStorageStatsScheduler(runtime);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->ViewerControls.StorageStatsMaxStreamsInFlight);
        const TActorId otherClient = runtime.AllocateEdgeActor();
        const TActorId otherVDisk = runtime.AllocateEdgeActor();
        using TGrant = TEvViewer::TEvStartStorageStatsVDisk;
        const auto queueOtherGroup = [&] {
            std::unique_ptr<TEvViewer::TEvQueueStorageStats> queue = NActors::MakeEventUnique<TEvViewer::TEvQueueStorageStats>();
            queue->VDisks.push_back(otherVDisk);
            runtime.Send(IEventHandle::Create(scheduler, otherClient, queue.release(), 0, 18), 0, true);
        };
        TActorId describeClient;
        const TTestActorRuntime::TEventObserverHolder describe = runtime.AddObserver<TEvTxUserProxy::TEvNavigate>([&](auto& ev) {
            const auto& path = ev->Get()->Record.GetDescribePath();
            if (path.GetPath() == "/Root" && path.GetOptions().GetReturnPartitionStats()) {
                describeClient = ev->Sender;
            }
        });
        TBlockEvents<TEvSchemeShard::TEvDescribeSchemeResult> heldDescribe(runtime, [&](const auto& ev) {
            return blockedPipe && ev->GetRecipientRewrite() == describeClient;
        });
        THttpRequest http(HTTP_METHOD_GET);
        http.CgiParameters.emplace("database", "/Root");
        http.CgiParameters.emplace("direct", "true");
        http.CgiParameters.emplace("path", "/Root");
        if (timeOut) {
            http.CgiParameters.emplace("timeout", "1000");
        }
        if (blockedPipe) {
            http.CgiParameters.emplace("max_requests_in_flight", "1");
        }
        TMonPage page("viewer", "viewer");
        TMonService2HttpRequest request(nullptr, &http, nullptr, &page, "/storage_stats", nullptr);
        runtime.Send(IEventHandle::Create(MakeViewerID(0), client, NActors::NewEvent<NMon::TEvHttpInfo>(request)));
        const TDuration timeout = TDuration::Seconds(5);
        if (blockedPipe) {
            runtime.WaitFor("scheme describe occupying the only HTTP slot", [&] { return !heldDescribe.empty(); }, timeout);
            queueOtherGroup();
            const TGrant::TPtr independent = runtime.GrabEdgeEventRethrow<TGrant>(otherClient, timeout);
            UNIT_ASSERT(independent);
            UNIT_ASSERT_VALUES_EQUAL(independent->Get()->VDisk, otherVDisk);
            UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatRequest>(vdisks, TDuration::Zero()));
            runtime.Send(IEventHandle::Create(scheduler, otherClient, NActors::NewEvent<TEvViewer::TEvStorageStatsVDiskFinished>(), 0, independent->Cookie), 0, true);
            heldDescribe.Stop().Unblock();
        }
        const TEvGetLogoBlobIndexStatRequest::TPtr streamed = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatRequest>(vdisks, timeout);
        UNIT_ASSERT(streamed);
        UNIT_ASSERT(streamed->Get()->Record.stream());

        const auto sendBatch = [&](const TEvGetLogoBlobIndexStatRequest::TPtr& disk, ui64 sequence, bool hasMore, ui64 bytes) {
            std::unique_ptr<TEvGetLogoBlobIndexStatResponse> response = std::make_unique<TEvGetLogoBlobIndexStatResponse>();
            auto& record = response->Record;
            record.set_status(NKikimrProto::EReplyStatus_Name(NKikimrProto::OK));
            record.set_sequence_id(sequence);
            record.set_has_more(hasMore);
            auto* tablet = record.mutable_stat()->add_tablets();
            tablet->set_tablet_id(MakeBSControllerID());
            auto* channel = tablet->add_channels();
            channel->set_data_size(bytes);
            channel->set_count(1);
            runtime.Send(new IEventHandle(disk->Sender, scan, response.release(), 0, disk->Cookie));
        };
        if (timeOut) {
            if (scenario == EStorageStatsScenario::TimeoutAfterBatch) {
                sendBatch(streamed, 1, true, 10);
                const TEvGetLogoBlobIndexStatResponseAck::TPtr ack = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatResponseAck>(scan, timeout);
                UNIT_ASSERT(ack);
                UNIT_ASSERT(!ack->Get()->Record.cancel());
            }
            queueOtherGroup();
            UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TGrant>(otherClient, TDuration::Zero()));
            TAutoPtr<IEventHandle> handle;
            const NMon::TEvHttpInfoRes* expired = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle, timeout);
            UNIT_ASSERT(expired);
            UNIT_ASSERT_C(expired->Answer.StartsWith("HTTP/1.1 504"), expired->Answer);
            const TGrant::TPtr next = runtime.GrabEdgeEventRethrow<TGrant>(otherClient, timeout);
            UNIT_ASSERT(next);
            UNIT_ASSERT_VALUES_EQUAL(next->Get()->VDisk, otherVDisk);
            if (scenario == EStorageStatsScenario::TimeoutAfterBatch) {
                const TEvGetLogoBlobIndexStatResponseAck::TPtr cancel = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatResponseAck>(scan, timeout);
                UNIT_ASSERT(cancel);
                UNIT_ASSERT(cancel->Get()->Record.cancel());
                UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, streamed->Cookie);
            }
            UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatRequest>(vdisks, TDuration::Zero()));
            return;
        }
        sendBatch(streamed, 1, true, 10);
        const TEvGetLogoBlobIndexStatResponseAck::TPtr ack = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatResponseAck>(scan, timeout);
        UNIT_ASSERT(ack);
        UNIT_ASSERT_VALUES_EQUAL(ack->Sender, streamed->Sender);
        UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, streamed->Cookie);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.sequence_id(), 1);
        UNIT_ASSERT(!ack->Get()->Record.cancel());
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatRequest>(vdisks, TDuration::Zero()));
        sendBatch(streamed, 1, true, 10); // Duplicate delivery must not inflate totals.
        if (scenario == EStorageStatsScenario::MissingBatch) {
            sendBatch(streamed, 3, true, 30);
            const TEvGetLogoBlobIndexStatResponseAck::TPtr cancel = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatResponseAck>(scan, timeout);
            UNIT_ASSERT(cancel);
            UNIT_ASSERT_VALUES_EQUAL(cancel->Cookie, streamed->Cookie);
            UNIT_ASSERT(cancel->Get()->Record.cancel());
        } else {
            sendBatch(streamed, 2, false, 30);
        }
        const TEvGetLogoBlobIndexStatRequest::TPtr legacy = runtime.GrabEdgeEventRethrow<TEvGetLogoBlobIndexStatRequest>(vdisks, timeout);
        UNIT_ASSERT(legacy);
        UNIT_ASSERT(legacy->Get()->Record.stream());
        UNIT_ASSERT_UNEQUAL(legacy->Cookie, streamed->Cookie);
        sendBatch(legacy, 0, false, 20);

        TAutoPtr<IEventHandle> resultHandle;
        const NMon::TEvHttpInfoRes* result = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(resultHandle, timeout);
        UNIT_ASSERT(result);
        const TString& answer = result->Answer;
        const size_t bodyPos = answer.find("\r\n\r\n");
        UNIT_ASSERT_C(bodyPos != TString::npos, answer);
        NJson::TJsonValue json;
        UNIT_ASSERT_C(NJson::ReadJsonTree(answer.substr(bodyPos + 4), &json), answer);
        if (scenario == EStorageStatsScenario::MissingBatch) {
            UNIT_ASSERT_VALUES_EQUAL_C(json["Problems"][0].GetString(), "data-incomplete", answer);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Paths"][0]["StorageSize"].GetUInteger(), 30, answer);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Paths"][0]["StorageCount"].GetUInteger(), 2, answer);
        } else {
            UNIT_ASSERT_C(!json.Has("Problems"), answer);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Paths"][0]["StorageSize"].GetUInteger(), 60, answer);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Paths"][0]["StorageCount"].GetUInteger(), 3, answer);
        }
    }

    Y_UNIT_TEST(StorageStatsStreamsVDiskBatches) {
        CheckStorageStatsStream(EStorageStatsScenario::Complete);
    }

    Y_UNIT_TEST(StorageStatsStreamMissingBatch) {
        CheckStorageStatsStream(EStorageStatsScenario::MissingBatch);
    }

    Y_UNIT_TEST(StorageStatsStreamTimeoutBeforeFirstBatch) {
        CheckStorageStatsStream(EStorageStatsScenario::TimeoutBeforeBatch);
    }

    Y_UNIT_TEST(StorageStatsStreamTimeoutCancelsKnownProducer) {
        CheckStorageStatsStream(EStorageStatsScenario::TimeoutAfterBatch);
    }

    Y_UNIT_TEST(StorageStatsStreamBlockedPipeLeavesPermitAvailable) {
        CheckStorageStatsStream(EStorageStatsScenario::BlockedPipe);
    }

    Y_UNIT_TEST(StorageStatsStreamLimitSharedAcrossRequests) {
        TPortManager ports;
        TServer server(TServerSettings(ports.GetPort())
            .SetNodeCount(1).SetUseRealThreads(false).SetDomainName("Root").SetUseSectorMap(true).InitKikimrRunConfig());
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId scheduler = GetStorageStatsScheduler(runtime);
        const TActorId first = runtime.AllocateEdgeActor();
        const TActorId second = runtime.AllocateEdgeActor();
        const TActorId third = runtime.AllocateEdgeActor();
        THotSwap<TControl>& limit = runtime.GetAppData().Icb->ViewerControls.StorageStatsMaxStreamsInFlight;
        TControlBoard::SetValue(2, limit);
        const auto enqueue = [&](TActorId client, ui32 group) {
            std::unique_ptr<TEvViewer::TEvQueueStorageStats> queue = NActors::MakeEventUnique<TEvViewer::TEvQueueStorageStats>();
            queue->VDisks.push_back(MakeBlobStorageVDiskID(runtime.GetNodeId(), group, 1));
            runtime.Send(IEventHandle::Create(scheduler, client, queue.release(), 0, group), 0, true);
        };
        using TGrant = TEvViewer::TEvStartStorageStatsVDisk;
        const auto expectGrant = [&](TActorId client, ui32 group) {
            const TGrant::TPtr grant = runtime.GrabEdgeEventRethrow<TGrant>(client, TDuration::Seconds(1));
            UNIT_ASSERT(grant);
            UNIT_ASSERT_VALUES_EQUAL(grant->Cookie, group);
        };
        enqueue(first, 1);
        expectGrant(first, 1);
        enqueue(second, 1);
        enqueue(second, 2);
        expectGrant(second, 2);
        enqueue(third, 3);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TGrant>(third, TDuration::Zero()));

        // A lower limit takes effect as current scans finish. Cancelling also drops queued work.
        TControlBoard::SetValue(1, limit);
        runtime.Send(IEventHandle::Create(scheduler, second, NActors::NewEvent<TEvViewer::TEvCancelStorageStats>()), 0, true);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TGrant>(third, TDuration::Zero()));
        runtime.Send(IEventHandle::Create(scheduler, first, NActors::NewEvent<TEvViewer::TEvStorageStatsVDiskFinished>(), 0, 1), 0, true);
        expectGrant(third, 3);
        runtime.Send(IEventHandle::Create(scheduler, third, NActors::NewEvent<TEvViewer::TEvStorageStatsVDiskFinished>(), 0, 3), 0, true);
        UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TGrant>(second, TDuration::Zero()));
    }

    Y_UNIT_TEST(StorageGroupsExcludeDDisks) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        runtime.SetObserverFunc([](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                auto* response = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>();
                response->Record.ClearEntries();
                for (ui32 id = 0; id < 4; ++id) {
                    auto* group = response->Record.AddEntries();
                    group->MutableKey()->SetGroupId(id);
                    auto* info = group->MutableInfo();
                    info->SetGeneration(1);
                    info->SetErasureSpeciesV2("none");
                    // Also cover an absent DDisk field from an older controller.
                    if (id != 0) {
                        info->SetDDisk(id != 2);
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        for (bool paginate : {false, true}) {
            const TString path = paginate
                ? "/storage/groups?sort=GroupId&offset=1&limit=1"
                : "/storage/groups?sort=GroupId";
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(result->Response->Body, &json, true);
            UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("TotalGroups").GetUInteger(), 2);
            UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("FoundGroups").GetUInteger(), 2);
            const auto& groups = json.GetMap().at("StorageGroups").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), paginate ? 1 : 2);
            UNIT_ASSERT_VALUES_EQUAL(groups.back().GetMap().at("GroupId"), "2");
            if (!paginate) {
                UNIT_ASSERT_VALUES_EQUAL(groups.front().GetMap().at("GroupId"), "0");
            }
        }
    }

    Y_UNIT_TEST(StorageGroupsExcludeDDisksFromWhiteboard) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(2)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        bool useController = false;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (useController && ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                record.ClearEntries();
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetGroupId(11);
                entry->MutableInfo()->SetDDisk(true);
            } else if (useController && ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse) {
                // Trigger Whiteboard fallback after the controller has supplied the group types.
                return TTestActorRuntime::EEventAction::DROP;
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateRequest) {
                const auto& fields = ev->Get<TEvWhiteboard::TEvBSGroupStateRequest>()->Record.GetFieldsRequired();
                UNIT_ASSERT(std::ranges::find(fields, NKikimrWhiteboard::TBSGroupStateInfo::kDDiskFieldNumber) != fields.end());
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateResponse) {
                auto& record = ev->Get<TEvWhiteboard::TEvBSGroupStateResponse>()->Record;
                record.ClearBSGroupStateInfo();
                const ui32 nodeId = ev->Sender.NodeId();
                for (ui32 groupId : {10, 11, 12}) {
                    NKikimrBlobStorage::TGroupInfo group;
                    group.SetGroupID(groupId);
                    group.SetGroupGeneration(1);
                    group.SetErasureSpecies(TBlobStorageGroupType::ErasureNone);
                    group.SetStoragePoolName(groupId == 11 ? "nbs-ddisk" : "nbs-metadata");
                    auto* slot = group.AddRings()->AddFailDomains()->AddVDiskLocations();
                    slot->SetNodeID(nodeId);
                    slot->SetPDiskID(1);
                    slot->SetVDiskSlotID(groupId);
                    if (!useController && nodeId == runtime.GetNodeId(0) && groupId != 10) {
                        group.SetDDisk(groupId == 11);
                    }
                    TEvWhiteboard::TEvBSGroupStateUpdate update(TBlobStorageGroupInfo::Parse(group, nullptr, nullptr));
                    record.AddBSGroupStateInfo()->Swap(&update.Record);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        for (bool withController : {false, true}) {
            useController = withController;
            const TString path = useController
                ? "/storage/groups?fields_required=GroupId,PoolName&use_cache=false"
                : "/storage/groups?whiteboard_only=true";
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender,
                NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            const auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(result->Response->Body, &json), result->Response->Body);
            UNIT_ASSERT_VALUES_EQUAL(json["TotalGroups"].GetUInteger(), 2);
            const auto& groups = json["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
            THashSet<TString> groupIds;
            for (const auto& group : groups) {
                groupIds.insert(group["GroupId"].GetString());
            }
            UNIT_ASSERT_C(groupIds.contains("10") && groupIds.contains("12"), result->Response->Body);
        }
    }

    void CheckVDiskReplicationStatus(bool groups) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();
        bool requestedDetailedStatus = false;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NSysView::TEvSysView::EvGetGroupsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetGroupsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    auto* group = record.AddEntries();
                    group->MutableKey()->SetGroupId(0);
                    group->MutableInfo()->SetGeneration(1);
                    group->MutableInfo()->SetErasureSpeciesV2("none");
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    for (ui32 i = 0; i < 5; ++i) {
                        AddSysViewVDisk(x, runtime.GetNodeId(0), 1, i + 1, "READY");
                        record.MutableEntries(i)->MutableInfo()->SetVDisk(i);
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateRequest: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateRequest::TPtr*>(&ev);
                    for (int field : (*x)->Get()->Record.GetFieldsRequired()) {
                        requestedDetailedStatus |= field == TVDiskStateInfo::kDetailedReplicationStatusFieldNumber || field == -1;
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearVDiskStateInfo();
                    for (ui32 i = 0; i < 5; ++i) {
                        auto* vdisk = record.AddVDiskStateInfo();
                        vdisk->MutableVDiskId()->SetGroupID(0);
                        vdisk->MutableVDiskId()->SetGroupGeneration(1);
                        vdisk->MutableVDiskId()->SetVDisk(i);
                        vdisk->SetPDiskId(1);
                        vdisk->SetVDiskSlotId(i + 1);
                        vdisk->SetVDiskState(EVDiskState::OK);
                        vdisk->SetReplicated(i == 0);
                        // The last disk represents an older node without the field.
                        if (i < 4) {
                            vdisk->SetDetailedReplicationStatus(static_cast<TVDiskDetailedReplicationStatus::E>(i));
                        }
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        TString path = groups ? "/storage/groups?fields_required=VDisk,Read" :
            "/viewer/json/nodes?type=static&fields_required=NodeId,VDisks&offload_merge=false";
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        UNIT_ASSERT_C(requestedDetailedStatus, NJson::WriteJson(json, false));
        const auto& items = json.GetMap().at(groups ? "StorageGroups" : "Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(items.size(), 1);
        const auto& vdisks = items[0].GetMap().at("VDisks").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(vdisks.size(), 5);
        const std::array<TString, 4> statuses = {"Replicated", "WaitingForToken", "InProgress", "PhantomsOnly"};
        for (const auto& vdisk : vdisks) {
            const auto& whiteboard = groups ? vdisk.GetMap().at("Whiteboard") : vdisk;
            const auto& fields = whiteboard.GetMap();
            const ui32 slotId = fields.at("VDiskSlotId").GetUInteger();
            if (slotId <= statuses.size()) {
                UNIT_ASSERT_VALUES_EQUAL(fields.at("DetailedReplicationStatus").GetString(), statuses[slotId - 1]);
            } else {
                UNIT_ASSERT(!fields.contains("DetailedReplicationStatus"));
            }
            if (groups) {
                UNIT_ASSERT_VALUES_EQUAL(vdisk.GetMap().at("Status").GetString(), slotId == 1 ? "READY" : "REPLICATING");
            }
        }
    }

    Y_UNIT_TEST(NodesPageVDiskReplicationStatus) {
        CheckVDiskReplicationStatus(false);
    }

    Y_UNIT_TEST(StorageGroupsVDiskReplicationStatus) {
        CheckVDiskReplicationStatus(true);
    }

    Y_UNIT_TEST(StorageGroupsStateInfo) {
        using TStatus = NKikimrBlobStorage::EVDiskStatus;
        struct TCase {
            TErasureType::EErasureSpecies Erasure;
            std::vector<std::pair<ui8, TStatus>> Disks;
            TString State;
            TString Status;
            std::optional<ui32> Count;
            std::vector<ui32> FailedDomains;
        };
        const TCase cases[] = {
            {TErasureType::ErasureNone, {{0, TStatus::READY}}, "ok", "ok", {}, {}},
            {TErasureType::ErasureNone, {{0, TStatus::INIT_PENDING}}, "starting:1", "starting", 1, {}},
            {TErasureType::ErasureNone, {{0, TStatus::ERROR}}, "dead:1", "dead", 1, {}},
            {TErasureType::Erasure4Plus2Block, {{0, TStatus::INIT_PENDING}}, "starting:1", "starting", 1, {}},
            {TErasureType::Erasure4Plus2Block, {{0, TStatus::REPLICATING}}, "replicating:1", "replicating", 1, {}},
            {TErasureType::Erasure4Plus2Block, {{0, TStatus::ERROR}}, "degraded:1", "degraded", 1, {}},
            {TErasureType::Erasure4Plus2Block, {{0, TStatus::ERROR}, {0, TStatus::ERROR}}, "degraded:2", "degraded", 2, {}},
            {TErasureType::Erasure4Plus2Block, {{0, TStatus::ERROR}, {0, TStatus::ERROR}, {0, TStatus::ERROR}}, "dead:3", "dead", 3, {}},
            {TErasureType::Erasure8Plus2Block, {{0, TStatus::INIT_PENDING}}, "starting:1", "starting", 1, {}},
            {TErasureType::Erasure8Plus2Block, {{0, TStatus::REPLICATING}}, "replicating:1", "replicating", 1, {}},
            {TErasureType::Erasure8Plus2Block, {{0, TStatus::ERROR}}, "degraded:1", "degraded", 1, {}},
            {TErasureType::Erasure8Plus2Block, {{0, TStatus::ERROR}, {0, TStatus::ERROR}}, "degraded:2", "degraded", 2, {}},
            {TErasureType::Erasure8Plus2Block, {{0, TStatus::ERROR}, {0, TStatus::ERROR}, {0, TStatus::ERROR}}, "dead:3", "dead", 3, {}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::REPLICATING}, {0, TStatus::REPLICATING}}, "replicating:1(2)", "replicating", 1, {2}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::INIT_PENDING}, {0, TStatus::REPLICATING}}, "starting:1(2)", "starting", 1, {2}},
            {TErasureType::ErasureMirror3dc, {{2, TStatus::ERROR}}, "degraded:1(1)", "degraded", 1, {1}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::ERROR}, {0, TStatus::ERROR}, {0, TStatus::ERROR}, {2, TStatus::ERROR}}, "degraded:2(3,1)", "degraded", 2, {3, 1}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::ERROR}, {0, TStatus::ERROR}, {1, TStatus::ERROR}, {1, TStatus::ERROR}}, "dead:2(2,2)", "dead", 2, {2, 2}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::ERROR}, {1, TStatus::ERROR}, {2, TStatus::ERROR}}, "dead:3(1,1,1)", "dead", 3, {1, 1, 1}},
            {TErasureType::ErasureMirror3dc, {{0, TStatus::READY}}, "ok", "ok", {}, {}},
        };
        TStorageGroups::TGroup group;
        for (const auto& test : cases) {
            group.ErasureSpecies = test.Erasure;
            group.VDisks.clear();
            for (const auto& [realm, status] : test.Disks) {
                auto& disk = group.VDisks.emplace_back();
                disk.VDiskId.FailRealm = realm;
                disk.VDiskStatus = status;
                disk.Present = true;
            }
            group.CalcState();
            UNIT_ASSERT_VALUES_EQUAL(group.State, test.State);
            UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.GetStatus(), test.Status);
            UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.HasCount(), test.Count.has_value());
            if (test.Count) {
                const auto& count = group.StateInfo.GetCount();
                if (test.Erasure == TErasureType::ErasureMirror3dc) {
                    UNIT_ASSERT(count.HasFailRealms());
                    UNIT_ASSERT(!count.HasDisks());
                    UNIT_ASSERT_VALUES_EQUAL(count.GetFailRealms().GetValue(), *test.Count);
                } else {
                    UNIT_ASSERT(count.HasDisks());
                    UNIT_ASSERT(!count.HasFailRealms());
                    UNIT_ASSERT_VALUES_EQUAL(count.GetDisks().GetValue(), *test.Count);
                }
            }
            const auto& domains = group.StateInfo.GetFailedDomainsPerRealm();
            UNIT_ASSERT_VALUES_EQUAL(std::vector<ui32>(domains.begin(), domains.end()), test.FailedDomains);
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
                UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.GetStatus(), failed == 3 ? "dead" : failed ? "degraded" : "ok");
                UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.HasCount(), failed != 0);
                if (failed) {
                    UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.GetCount().GetDisks().GetValue(), failed);
                }
            }
        }
    }

    Y_UNIT_TEST(StorageGroupsStateInfoUnknownState) {
        for (auto erasure : {TErasureType::ErasureMirror3dc, TErasureType::ErasureMirror3of4}) {
            TStorageGroups::TGroup group;
            group.ErasureSpecies = erasure;
            auto& disk = group.VDisks.emplace_back();
            disk.VDiskId.FailRealm = 1;
            // Preserve legacy behavior when a pre-created disk has no Whiteboard status.
            group.CalcState();
            UNIT_ASSERT_VALUES_EQUAL(group.MissingDisks, 1);
            UNIT_ASSERT_VALUES_EQUAL(group.State, erasure == TErasureType::ErasureMirror3dc ? ":0()" : "");
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(group.Overall), static_cast<int>(NKikimrViewer::Grey));
            UNIT_ASSERT(group.StateInfo.GetStatus().empty());
            UNIT_ASSERT(!group.StateInfo.HasCount());
            UNIT_ASSERT_VALUES_EQUAL(group.StateInfo.FailedDomainsPerRealmSize(), 0);
        }
    }

    Y_UNIT_TEST(StorageGroupsStateInfoSwagger) {
        const auto swagger = TStorageGroups::GetSwagger()["get"];
        const auto schema = swagger["responses"]["200"]["content"]["application/json"]["schema"];
        const auto stateInfo = schema["properties"]["StorageGroups"]["items"]["properties"]["StateInfo"];
        UNIT_ASSERT(stateInfo["description"].as<std::string>().find("Can be omitted") != std::string::npos);
        const auto count = stateInfo["properties"]["Count"];
        UNIT_ASSERT_VALUES_EQUAL(count["type"].as<std::string>(), "object");
        UNIT_ASSERT(!count["properties"]["Kind"]);
        UNIT_ASSERT_VALUES_EQUAL(count["oneOf"].size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(count["oneOf"][0]["required"][0].as<std::string>(), "Disks");
        UNIT_ASSERT_VALUES_EQUAL(count["oneOf"][1]["required"][0].as<std::string>(), "FailRealms");
        for (const char* kind : {"Disks", "FailRealms"}) {
            const auto variant = count["properties"][kind];
            UNIT_ASSERT_VALUES_EQUAL(variant["type"].as<std::string>(), "object");
            UNIT_ASSERT_VALUES_EQUAL(variant["properties"]["Value"]["type"].as<std::string>(), "integer");
            UNIT_ASSERT_VALUES_EQUAL(variant["properties"]["Value"]["format"].as<std::string>(), "uint32");
        }
        const auto countDescription = count["description"].as<std::string>();
        UNIT_ASSERT(countDescription.find("none/block-4-2") != std::string::npos);
        UNIT_ASSERT(countDescription.find("mirror-3-dc") != std::string::npos);
        ui32 checkedParameters = 0;
        for (const auto& parameter : swagger["parameters"]) {
            const auto name = parameter["name"].as<std::string>();
            if (name == "sort" || name == "group" || name == "filter_group_by" || name == "fields_required") {
                UNIT_ASSERT(parameter["description"].as<std::string>().find("`StateInfo`") != std::string::npos);
                ++checkedParameters;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(checkedParameters, 4);
    }

    Y_UNIT_TEST(StorageGroupsBridgeSync) {
        TPortManager ports;
        auto settings = TServerSettings(ports.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        auto observer = runtime.AddObserver<NSysView::TEvSysView::TEvGetGroupsResponse>([](auto& ev) {
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            for (ui32 id : {1, 2, 3, 4, 5}) {
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetGroupId(id);
                entry->MutableInfo()->SetErasureSpeciesV2("none");
            }
            auto* syncing = record.MutableEntries(0)->MutableInfo();
            syncing->SetBridgeSyncStatus(NKikimrBridge::SYNCING);
            syncing->SetBridgeSyncStage("BLOCKS");
            syncing->SetBridgeSyncLastError("Synchronization failed");
            syncing->SetBridgeSyncLastProgressTimestamp(2'000'000);
            syncing->SetBridgeSyncCopyBytesPerSecond(80'000'000);
            syncing->SetBridgeSyncRemainingBytes(120'000'000'000);
            syncing->SetBridgeSyncRemainingBytesComplete(true);
            syncing->SetBridgeSyncRunning(true);
            syncing->SetBridgeSyncLastErrorTimestamp(1'000'000);
            syncing->SetBridgeSyncErrorCount(2);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncStage("SYNCED");
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncStatus(NKikimrBridge::SYNCED);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncLastProgressTimestamp(3'000'000);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncCopyBytesPerSecond(0);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncRemainingBytes(0);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncRemainingBytesComplete(true);
            record.MutableEntries(1)->MutableInfo()->SetBridgeSyncRunning(false);
            auto* partial = record.MutableEntries(3)->MutableInfo();
            partial->SetBridgeSyncStatus(NKikimrBridge::PENDING);
            partial->SetBridgeSyncRemainingBytes(120'000'000'000);
            partial->SetBridgeSyncRemainingBytesComplete(false);
            partial->SetBridgeSyncCopyBytesPerSecond(80'000'000);
            auto* unavailable = record.MutableEntries(4)->MutableInfo();
            unavailable->SetBridgeSyncStatus(NKikimrBridge::UNKNOWN);
            unavailable->SetBridgeSyncRemainingBytes(100);
            unavailable->SetBridgeSyncRemainingBytesComplete(true);
            unavailable->SetBridgeSyncCopyBytesPerSecond(10);
        });

        auto get = [&](TStringBuf params) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /storage/groups" << params << " HTTP/1.1\r\n\r\n", endpoint, {});
            const auto sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, "200", response->Response->Body);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            return json;
        };
        const auto json = get("");
        UNIT_ASSERT_VALUES_EQUAL(json["Version"].GetUInteger(), 20);
        const auto& groups = json["StorageGroups"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncStatus"].GetString(), "SYNCING");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncStage"].GetString(), "BLOCKS");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncLastError"].GetString(), "Synchronization failed");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncLastProgressTimestamp"].GetString(), "2000000");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncCopyBytesPerSecond"].GetString(), "80000000");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncRemainingBytes"].GetString(), "120000000000");
        UNIT_ASSERT(groups[0].Has("BridgeSyncRemainingBytesComplete"));
        UNIT_ASSERT(groups[0]["BridgeSyncRemainingBytesComplete"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncSecondsLeft"].GetString(), "1500");
        UNIT_ASSERT(groups[0]["BridgeSyncRunning"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncLastErrorTimestamp"].GetString(), "1000000");
        UNIT_ASSERT_VALUES_EQUAL(groups[0]["BridgeSyncErrorCount"].GetUInteger(), 2);
        UNIT_ASSERT_VALUES_EQUAL(groups[1]["BridgeSyncStage"].GetString(), "SYNCED");
        UNIT_ASSERT_VALUES_EQUAL(groups[1]["BridgeSyncStatus"].GetString(), "SYNCED");
        UNIT_ASSERT_VALUES_EQUAL(groups[1]["BridgeSyncLastProgressTimestamp"].GetString(), "3000000");
        UNIT_ASSERT_VALUES_EQUAL(groups[1]["BridgeSyncCopyBytesPerSecond"].GetString(), "0");
        UNIT_ASSERT(!groups[1].Has("BridgeSyncSecondsLeft"));
        UNIT_ASSERT(!groups[3].Has("BridgeSyncSecondsLeft"));
        UNIT_ASSERT(!groups[4].Has("BridgeSyncSecondsLeft"));
        UNIT_ASSERT(groups[1].Has("BridgeSyncRunning"));
        UNIT_ASSERT(!groups[1]["BridgeSyncRunning"].GetBoolean());
        UNIT_ASSERT(!groups[1].Has("BridgeSyncLastError"));
        UNIT_ASSERT(!groups[2].Has("BridgeSyncStage"));
        UNIT_ASSERT(!groups[2].Has("BridgeSyncStatus"));
        UNIT_ASSERT(!groups[2].Has("BridgeSyncLastError"));
        for (const char* field : {"BridgeSyncLastProgressTimestamp", "BridgeSyncCopyBytesPerSecond", "BridgeSyncRemainingBytes",
                "BridgeSyncRemainingBytesComplete", "BridgeSyncRunning", "BridgeSyncLastErrorTimestamp", "BridgeSyncErrorCount", "BridgeSyncSecondsLeft"}) {
            UNIT_ASSERT_C(!groups[2].Has(field), field);
        }

        const std::pair<const char*, EGroupFields> bridgeFields[] = {
            {"BridgeSyncStatus", EGroupFields::BridgeSyncStatus},
            {"BridgeSyncStage", EGroupFields::BridgeSyncStage},
            {"BridgeSyncLastError", EGroupFields::BridgeSyncLastError},
            {"BridgeSyncLastProgressTimestamp", EGroupFields::BridgeSyncLastProgressTimestamp},
            {"BridgeSyncCopyBytesPerSecond", EGroupFields::BridgeSyncCopyBytesPerSecond},
            {"BridgeSyncRemainingBytes", EGroupFields::BridgeSyncRemainingBytes},
            {"BridgeSyncRemainingBytesComplete", EGroupFields::BridgeSyncRemainingBytesComplete},
            {"BridgeSyncSecondsLeft", EGroupFields::BridgeSyncSecondsLeft},
            {"BridgeSyncRunning", EGroupFields::BridgeSyncRunning},
            {"BridgeSyncLastErrorTimestamp", EGroupFields::BridgeSyncLastErrorTimestamp},
            {"BridgeSyncErrorCount", EGroupFields::BridgeSyncErrorCount},
        };
        const auto onlyIds = get("?fields_required=GroupId");
        for (const auto& group : onlyIds["StorageGroups"].GetArray()) {
            UNIT_ASSERT(group.Has("GroupId"));
            for (const auto& [name, field] : bridgeFields) {
                Y_UNUSED(field);
                UNIT_ASSERT_C(!group.Has(name), name);
            }
        }
        for (const auto& [requestedName, requestedField] : bridgeFields) {
            const auto selected = get(TStringBuilder() << "?fields_required=" << requestedName);
            const TStorageGroups::TFieldsType required(selected["FieldsRequired"].GetString().c_str());
            const TStorageGroups::TFieldsType available(selected["FieldsAvailable"].GetString().c_str());
            UNIT_ASSERT(required.test(+requestedField));
            UNIT_ASSERT(available.test(+requestedField));
            const auto& selectedGroups = selected["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(selectedGroups.size(), 5);
            for (const auto& [name, field] : bridgeFields) {
                UNIT_ASSERT_VALUES_EQUAL_C(selectedGroups[0].Has(name), field == requestedField, name);
                UNIT_ASSERT_C(!selectedGroups[2].Has(name), name);
            }
        }
        for (TStringBuf params : {"?fields_required=", "?fields_required=all"}) {
            const auto all = get(params);
            const auto& allGroups = all["StorageGroups"].GetArray();
            for (const auto& [name, field] : bridgeFields) {
                Y_UNUSED(field);
                UNIT_ASSERT_C(allGroups[0].Has(name), name);
                UNIT_ASSERT_C(!allGroups[2].Has(name), name);
            }
            UNIT_ASSERT(allGroups[1].Has("BridgeSyncCopyBytesPerSecond"));
            UNIT_ASSERT_VALUES_EQUAL(allGroups[1]["BridgeSyncCopyBytesPerSecond"].GetString(), "0");
            UNIT_ASSERT(allGroups[1].Has("BridgeSyncRunning"));
            UNIT_ASSERT(!allGroups[1]["BridgeSyncRunning"].GetBoolean());
            UNIT_ASSERT(allGroups[3].Has("BridgeSyncRemainingBytesComplete"));
            UNIT_ASSERT(!allGroups[3]["BridgeSyncRemainingBytesComplete"].GetBoolean());
        }
        bool fieldsDocumented = false;
        const auto swagger = TStorageGroups::GetSwagger()["get"];
        for (const auto& parameter : swagger["parameters"]) {
            if (parameter["name"].as<std::string>() == "fields_required") {
                fieldsDocumented = true;
                const auto description = parameter["description"].as<std::string>();
                for (const auto& [name, field] : bridgeFields) {
                    Y_UNUSED(field);
                    UNIT_ASSERT(description.find("`" + std::string(name) + "`") != std::string::npos);
                }
            }
        }
        UNIT_ASSERT(fieldsDocumented);
    }

    Y_UNIT_TEST(StorageGroupsBridgeNavigation) {
        TPortManager ports;
        TServer server(TServerSettings(ports.GetPort(2134)).SetNodeCount(1).SetUseRealThreads(false)
            .SetDomainName("Root").SetUseSectorMap(true).InitKikimrRunConfig());
        auto& runtime = *server.GetRuntime();
        auto bridgeInfo = std::make_shared<TBridgeInfo>();
        for (ui32 i = 0; i < 3; ++i) {
            auto& pile = bridgeInfo->Piles.emplace_back();
            pile.BridgePileId = TBridgePileId::FromPileIndex(i);
            pile.Name = TStringBuilder() << "pile" << i;
        }
        auto configObserver = runtime.AddObserver<TEvNodeWardenQueryStorageConfig>([&](auto& ev) {
            if (dynamic_cast<TStorageGroups*>(runtime.FindActor(ev->Sender))) {
                runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                    NActors::NewEvent<TEvNodeWardenStorageConfig>(nullptr, false, bridgeInfo), 0, ev->Cookie));
                ev.Reset();
            }
        });
        bool pool1Bridged = true;
        bool reportPoolMode = true;
        bool inlinePeersRemoved = false;
        bool proxyPeersRemoved = false;
        THashSet<ui32> pool2Groups{8};
        auto isPoolBridged = [&](ui64 poolId) { return poolId == 1 && pool1Bridged; };
        auto poolsObserver = runtime.AddObserver<NSysView::TEvSysView::TEvGetStoragePoolsResponse>([&](auto& ev) {
            if (dynamic_cast<TStorageGroups*>(runtime.FindActor(ev->GetRecipientRewrite()))) {
                auto& record = ev->Get()->Record;
                record.ClearEntries();
                for (ui64 poolId : {1, 2}) {
                    auto* pool = record.AddEntries();
                    pool->MutableKey()->SetBoxId(1);
                    pool->MutableKey()->SetStoragePoolId(poolId);
                    pool->MutableInfo()->SetName(TStringBuilder() << "pool" << poolId);
                    if (reportPoolMode) {
                        pool->MutableInfo()->SetBridgeMode(isPoolBridged(poolId));
                    }
                }
            }
        });
        auto groupsObserver = runtime.AddObserver<NSysView::TEvSysView::TEvGetGroupsResponse>([&](auto& ev) {
            if (!dynamic_cast<TStorageGroups*>(runtime.FindActor(ev->GetRecipientRewrite()))) {
                return;
            }
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            // Inline group 1 with parts 2/3; separate proxy 4 with parts 5/6/7; ordinary group 8.
            for (ui32 id = 1; id <= 8; ++id) {
                if ((inlinePeersRemoved && (id == 2 || id == 3)) || (proxyPeersRemoved && (id == 5 || id == 7))) {
                    continue;
                }
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetGroupId(id);
                auto* info = entry->MutableInfo();
                info->SetBoxId(1);
                info->SetStoragePoolId(pool2Groups.contains(id) ? 2 : 1);
                info->SetErasureSpeciesV2("none");
                if (id <= 3) {
                    info->SetBridgePileId(id);
                    if (id != 1) {
                        info->SetProxyGroupId(1);
                    }
                    if (id == 1) {
                        info->SetBridgeSyncStatus(NKikimrBridge::SYNCED);
                    } else if (id == 2) {
                        info->SetBridgeSyncStatus(NKikimrBridge::SYNCING);
                    }
                } else if (id >= 5 && id <= 7) {
                    info->SetBridgePileId(id - 4);
                    info->SetProxyGroupId(4);
                }
                if (!isPoolBridged(info->GetStoragePoolId())) {
                    info->SetBridgeSyncStatus(NKikimrBridge::NOT_REQUIRED);
                }
            }
        });
        auto get = [&](TStringBuf params) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /storage/groups" << params << " HTTP/1.1\r\n\r\n", endpoint, {});
            const auto sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, "200", response->Response->Body);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            return json;
        };
        // Bootstrap BSC before bridge mode makes NodeWarden wait for a real bridge configuration.
        const auto onlyIds = get("?fields_required=GroupId");
        UNIT_ASSERT_VALUES_EQUAL(onlyIds["StorageGroups"].GetArray().size(), 8);
        for (const auto& row : onlyIds["StorageGroups"].GetArray()) {
            UNIT_ASSERT(!row.Has("BridgeMode"));
            UNIT_ASSERT(!row.Has("BridgeGroups"));
        }
        auto checkModeOrder = [&](const THashSet<TString>& ordinaryIds, size_t numGroups) {
            for (bool reverse : {false, true}) {
                const auto sorted = get(reverse ? "?sort=-BridgeMode" : "?sort=BridgeMode");
                UNIT_ASSERT(!sorted.Has("NeedSort"));
                const auto& rows = sorted["StorageGroups"].GetArray();
                UNIT_ASSERT_VALUES_EQUAL(rows.size(), numGroups);
                for (size_t i = 0; i < rows.size(); ++i) {
                    const auto& row = rows[i];
                    const bool bridged = !ordinaryIds.contains(row["GroupId"].GetString());
                    UNIT_ASSERT(row.Has("BridgeMode"));
                    UNIT_ASSERT_VALUES_EQUAL(row["BridgeMode"].GetBoolean(), bridged);
                    UNIT_ASSERT_VALUES_EQUAL(bridged, reverse ? i < numGroups - ordinaryIds.size() : i >= ordinaryIds.size());
                }
            }
        };
        runtime.GetAppData().BridgeModeEnabled = true;
        checkModeOrder({"8"}, 8);
        for (ui32 id = 1; id <= 8; ++id) {
            const auto json = get(TStringBuilder() << "?group_id=" << id << "&fields_required=BridgeMode,BridgeGroups,PileName");
            const auto& rows = json["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL_C(rows.size(), 1, TStringBuilder() << "group_id=" << id << ": " << NJson::WriteJson(json, false));
            UNIT_ASSERT(rows[0].Has("BridgeMode"));
            UNIT_ASSERT_VALUES_EQUAL(rows[0]["BridgeMode"].GetBoolean(), id != 8);
            THashSet<TString> peers;
            for (const auto& peer : rows[0]["BridgeGroups"].GetArray()) {
                peers.insert(peer["GroupId"].GetString());
                const ui32 peerId = FromString<ui32>(peer["GroupId"].GetString());
                UNIT_ASSERT_VALUES_EQUAL(peer["PileName"].GetString(), TStringBuilder() << "pile" << (peerId <= 3 ? peerId - 1 : peerId - 5));
                if (peerId == 1 || peerId == 2) {
                    UNIT_ASSERT_VALUES_EQUAL(peer["BridgeSyncStatus"].GetString(), peerId == 1 ? "SYNCED" : "SYNCING");
                } else {
                    UNIT_ASSERT(!peer.Has("BridgeSyncStatus"));
                }
            }
            THashSet<TString> expected;
            for (ui32 peerId : id <= 3 ? TVector<ui32>{1, 2, 3} : id <= 7 ? TVector<ui32>{5, 6, 7} : TVector<ui32>{}) {
                if (peerId != id) {
                    expected.insert(ToString(peerId));
                }
            }
            UNIT_ASSERT(peers == expected);
        }

        const TStringBuf inlineGroup = "?group_id=1&fields_required=BridgeMode,BridgeGroups,PileName,BridgeSyncStatus";
        pool1Bridged = false;
        const auto dropping = get(inlineGroup);
        const auto& inlineRow = dropping["StorageGroups"].GetArray().at(0);
        UNIT_ASSERT(inlineRow["BridgeMode"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(inlineRow["BridgeGroups"].GetArray().size(), 2);

        proxyPeersRemoved = true;
        checkModeOrder({"4", "6", "8"}, 6);
        const auto proxy = get("?group_id=4&fields_required=BridgeMode,BridgeGroups");
        const auto& proxyRow = proxy["StorageGroups"].GetArray().at(0);
        UNIT_ASSERT(proxyRow.Has("BridgeMode"));
        UNIT_ASSERT(!proxyRow["BridgeMode"].GetBoolean());
        const auto& links = proxyRow["BridgeGroups"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(links.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(links[0]["GroupId"].GetString(), "6");
        UNIT_ASSERT_VALUES_EQUAL(links[0]["PileName"].GetString(), "pile1");

        inlinePeersRemoved = true;
        const auto settled = get(inlineGroup);
        const auto& retained = settled["StorageGroups"].GetArray().at(0);
        UNIT_ASSERT(retained.Has("BridgeMode"));
        UNIT_ASSERT(!retained["BridgeMode"].GetBoolean());
        UNIT_ASSERT(retained["BridgeGroups"].GetArray().empty());
        UNIT_ASSERT_VALUES_EQUAL(retained["PileName"].GetString(), "pile0");
        UNIT_ASSERT_VALUES_EQUAL(retained["BridgeSyncStatus"].GetString(), "NOT_REQUIRED");
        checkModeOrder({"1", "4", "6", "8"}, 4);

        pool1Bridged = true;
        checkModeOrder({"8"}, 4);

        // A proxy and its retained part can belong to different pools after a group move.
        pool2Groups.insert(4);
        for (ui32 id : {4, 6}) {
            const auto json = get(TStringBuilder() << "?group_id=" << id << "&fields_required=BridgeMode,PoolName");
            const auto& rows = json["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            const auto& row = rows.front();
            UNIT_ASSERT_VALUES_EQUAL(row["GroupId"].GetString(), ToString(id));
            UNIT_ASSERT_VALUES_EQUAL(row["PoolName"].GetString(), id == 4 ? "pool2" : "pool1");
            UNIT_ASSERT(row.Has("BridgeMode"));
            UNIT_ASSERT_C(!row["BridgeMode"].GetBoolean(), id);
        }
        checkModeOrder({"4", "6", "8"}, 4);

        pool2Groups.erase(4);
        pool2Groups.insert(6);
        checkModeOrder({"8"}, 4);

        pool1Bridged = false;
        reportPoolMode = false;
        checkModeOrder({"8"}, 4);
    }

    Y_UNIT_TEST(StorageGroupsBridgeSyncStatusGrouping) {
        TPortManager ports;
        auto settings = TServerSettings(ports.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        auto& runtime = *server.GetRuntime();
        auto observer = runtime.AddObserver<NSysView::TEvSysView::TEvGetGroupsResponse>([](auto& ev) {
            const NKikimrBridge::ESynchronizationStatus statuses[] = {
                NKikimrBridge::NOT_REQUIRED, NKikimrBridge::SYNCED, NKikimrBridge::SYNCING,
                NKikimrBridge::UNKNOWN, NKikimrBridge::PENDING, NKikimrBridge::SYNCING,
            };
            auto& record = ev->Get()->Record;
            record.ClearEntries();
            for (ui32 id = 1; id <= 7; ++id) {
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetGroupId(id);
                entry->MutableInfo()->SetErasureSpeciesV2("none");
                if (id <= std::size(statuses)) {
                    entry->MutableInfo()->SetBridgeSyncStatus(statuses[id - 1]);
                }
            }
        });
        auto get = [&](TStringBuf params, const TString& userToken = {}) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /storage/groups" << params << " HTTP/1.1\r\n\r\n", endpoint, {});
            const auto sender = runtime.AllocateEdgeActor();
            auto event = NActors::MakeEventUnique<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request);
            event->UserToken = userToken;
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, event.release(), 0));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Response->Status, "200", response->Response->Body);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            return json;
        };

        const auto flat = get("?fields_required=BridgeSyncStatus");
        UNIT_ASSERT_VALUES_EQUAL(flat["Version"].GetUInteger(), 20);
        const TStorageGroups::TFieldsType required(flat["FieldsRequired"].GetString().c_str());
        UNIT_ASSERT(required.test(+EGroupFields::BridgeSyncStatus));
        const auto& groups = flat["StorageGroups"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 7);
        const char* statuses[] = {"NOT_REQUIRED", "SYNCED", "SYNCING", "UNKNOWN", "PENDING", "SYNCING"};
        for (size_t i = 0; i < std::size(statuses); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(groups[i]["BridgeSyncStatus"].GetString(), statuses[i]);
        }
        UNIT_ASSERT(!groups[6].Has("BridgeSyncStatus"));

        const auto grouped = get("?group=BridgeSyncStatus");
        UNIT_ASSERT(!grouped.Has("NeedGroup"));
        const auto& buckets = grouped["StorageGroupGroups"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL(buckets.size(), 5);
        for (const auto& bucket : buckets) {
            const auto& status = bucket["GroupName"].GetString();
            const auto expected = status == "SYNCING" || status == "UNKNOWN" ? "2" : "1";
            UNIT_ASSERT_VALUES_EQUAL(bucket["GroupCount"].GetStringRobust(), expected);
        }
        const char* groupedStatuses[] = {"SYNCED", "SYNCING", "PENDING", "NOT_REQUIRED", "UNKNOWN"};
        for (size_t i = 0; i < std::size(groupedStatuses); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(buckets[i]["GroupName"].GetString(), groupedStatuses[i]);
        }

        for (const char* status : {"SYNCING", "UNKNOWN"}) {
            const auto filtered = get(TStringBuilder() << "?filter_group_by=BridgeSyncStatus&filter_group=" << status);
            UNIT_ASSERT(!filtered.Has("NeedFilter"));
            const auto& matches = filtered["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(matches.size(), 2);
            for (const auto& group : matches) {
                const auto actual = group.Has("BridgeSyncStatus") ? group["BridgeSyncStatus"].GetString() : TString("UNKNOWN");
                UNIT_ASSERT_VALUES_EQUAL(actual, status);
            }
        }

        const char* sortedStatuses[] = {"SYNCED", "SYNCING", "SYNCING", "PENDING", "NOT_REQUIRED", "UNKNOWN", "UNKNOWN"};
        for (bool reverse : {false, true}) {
            const auto sorted = get(reverse ? "?sort=-BridgeSyncStatus" : "?sort=BridgeSyncStatus");
            UNIT_ASSERT(!sorted.Has("NeedSort"));
            const auto& rows = sorted["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), std::size(sortedStatuses));
            for (size_t i = 0; i < rows.size(); ++i) {
                const auto actual = rows[i].Has("BridgeSyncStatus") ? rows[i]["BridgeSyncStatus"].GetString() : TString("UNKNOWN");
                UNIT_ASSERT_VALUES_EQUAL(actual, sortedStatuses[reverse ? rows.size() - 1 - i : i]);
            }
        }
        const auto numeric = get("?enums=false");
        UNIT_ASSERT_VALUES_EQUAL(numeric["StorageGroups"][2]["BridgeSyncStatus"].GetUInteger(),
            static_cast<ui32>(NKikimrBridge::SYNCING));

        const auto swagger = TStorageGroups::GetSwagger()["get"];
        ui32 documentedParameters = 0;
        for (const auto& parameter : swagger["parameters"]) {
            const auto name = parameter["name"].as<std::string>();
            if (name == "sort" || name == "group" || name == "filter_group_by" || name == "fields_required") {
                UNIT_ASSERT(parameter["description"].as<std::string>().find("`BridgeSyncStatus`") != std::string::npos);
                ++documentedParameters;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(documentedParameters, 4);

        auto& appData = runtime.GetAppData();
        auto& security = *appData.DomainsConfig.MutableSecurityConfig();
        security.AddAdministrationAllowedSIDs("admin");
        security.AddMonitoringAllowedSIDs("monitoring");
        security.AddViewerAllowedSIDs("viewer");
        security.AddDatabaseAllowedSIDs("database-user");
        appData.AdministrationAllowedSIDs = {"admin"};
        appData.FeatureFlags.SetEnableExtraSidsControlForHttpViewer(true);
        const TPathId rootKey(appData.DomainsInfo->GetDomain()->SchemeRoot, 1);
        THashSet<TActorId> scopedActors;
        auto navigate = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
            if (!dynamic_cast<TStorageGroups*>(runtime.FindActor(ev->Sender))) {
                return;
            }
            scopedActors.insert(ev->Sender);
            auto result = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
            result->ResultSet.resize(1);
            auto& entry = result->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.Path = SplitPath("/Root");
            entry.DomainInfo = new NSchemeCache::TDomainInfo(rootKey, rootKey);
            runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(TAutoPtr(result.release())), 0, ev->Cookie));
            ev.Reset();
        });
        auto board = runtime.AddObserver<TEvStateStorage::TEvBoardInfo>([&](auto& ev) {
            if (scopedActors.contains(ev->GetRecipientRewrite()) &&
                    ev->Get()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                runtime.Send(IEventHandle::Create(ev->GetRecipientRewrite(), ev->Sender,
                    NActors::NewEvent<TEvStateStorage::TEvBoardInfo>(TEvStateStorage::TEvBoardInfo::EStatus::Ok, ev->Get()->Path),
                    0, ev->Cookie));
                ev.Reset();
            }
        });
        const NACLib::TUserToken token({.UserSID = "database-user"});
        const auto scopedSort = get("?database=/Root&direct=true&sort=BridgeMode", token.SerializeAsString());
        UNIT_ASSERT(scopedSort["NeedSort"].GetBoolean());
        for (const auto& row : scopedSort["StorageGroups"].GetArray()) {
            UNIT_ASSERT(!row.Has("BridgeMode"));
            UNIT_ASSERT(!row.Has("BridgeGroups"));
        }
        for (const char* status : {"SYNCING", "PENDING"}) {
            const auto scoped = get(TStringBuilder()
                << "?database=/Root&direct=true&filter_group_by=BridgeSyncStatus&filter_group=" << status,
                token.SerializeAsString());
            UNIT_ASSERT(scoped["NeedFilter"].GetBoolean());
            UNIT_ASSERT_VALUES_EQUAL(scoped["FoundGroups"].GetStringRobust(), "7");
            const auto& rows = scoped["StorageGroups"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 7);
            std::set<TString> ids;
            for (const auto& row : rows) {
                UNIT_ASSERT(!row.Has("BridgeSyncStatus"));
                ids.insert(row["GroupId"].GetString());
            }
            UNIT_ASSERT(ids == std::set<TString>({"1", "2", "3", "4", "5", "6", "7"}));
        }
    }

    void CheckStorageGroupsStateInfoFieldsRequired(bool whiteboard, bool missingStatuses = false) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                auto* event = reinterpret_cast<NSysView::TEvSysView::TEvGetGroupsResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearEntries();
                for (ui32 id : {1, 2}) {
                    auto* group = record.AddEntries();
                    group->MutableKey()->SetGroupId(id);
                    group->MutableInfo()->SetGeneration(1);
                    group->MutableInfo()->SetErasureSpeciesV2("mirror-3-dc");
                }
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetVSlotsResponse) {
                auto* event = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearEntries();
                for (ui32 id : {1, 2}) {
                    for (ui32 slot = 0; slot < 5; ++slot) {
                        AddSysViewVDisk(event, runtime.GetNodeId(0), id, slot + 1, slot == 4 ? "READY" : "ERROR");
                        auto* info = record.MutableEntries(record.EntriesSize() - 1)->MutableInfo();
                        info->SetGroupId(id);
                        info->SetFailRealm(slot < 3 ? 0 : (slot == 3 ? 2 : 1));
                        info->SetFailDomain(slot < 3 ? slot : 0);
                    }
                }
            } else if (whiteboard && ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateResponse) {
                auto* event = reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearBSGroupStateInfo();
                for (ui32 id : {1, 2}) {
                    auto* group = record.AddBSGroupStateInfo();
                    group->SetGroupID(id);
                    group->SetGroupGeneration(1);
                    group->SetErasureSpecies("mirror-3-dc");
                    group->SetStoragePoolName("state-info-pool");
                    group->AddVDiskNodeIds(runtime.GetNodeId(0));
                    for (ui32 slot = 0; slot < 5; ++slot) {
                        auto* disk = group->AddVDiskIds();
                        disk->SetGroupID(id);
                        disk->SetGroupGeneration(1);
                        disk->SetRing(slot < 3 ? 0 : (slot == 3 ? 2 : 1));
                        disk->SetDomain(slot < 3 ? slot : 0);
                        disk->SetVDisk(0);
                    }
                }
            } else if (whiteboard && ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                auto* event = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearVDiskStateInfo();
                for (ui32 id : {1, 2}) {
                    for (ui32 slot = 0; slot < 5; ++slot) {
                        if (missingStatuses && slot != 4) {
                            continue;
                        }
                        auto* disk = record.AddVDiskStateInfo();
                        disk->MutableVDiskId()->SetGroupID(id);
                        disk->MutableVDiskId()->SetGroupGeneration(1);
                        disk->MutableVDiskId()->SetRing(slot < 3 ? 0 : (slot == 3 ? 2 : 1));
                        disk->MutableVDiskId()->SetDomain(slot < 3 ? slot : 0);
                        disk->MutableVDiskId()->SetVDisk(0);
                        disk->SetPDiskId(id);
                        disk->SetVDiskSlotId(slot + 1);
                        disk->SetVDiskState(slot == 4 ? EVDiskState::OK : EVDiskState::LocalRecoveryError);
                        disk->SetReplicated(true);
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        for (TString fields : {"State", "StateInfo", "GroupId"}) {
            const TActorId sender = runtime.AllocateEdgeActor();
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /storage/groups?group_id=2&fields_required=" << fields
                    << (whiteboard ? "&whiteboard_only=true" : "") << " HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(response->Response->Body, &json, true);
            const auto& groups = json.GetMap().at("StorageGroups").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(json.GetMap().at("Version").GetUInteger(), 20);
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
            const auto& group = groups[0].GetMap();
            UNIT_ASSERT_VALUES_EQUAL(group.at("GroupId").GetString(), "2");
            UNIT_ASSERT_VALUES_EQUAL(group.contains("StateInfo"), fields != "GroupId" && !missingStatuses);
            UNIT_ASSERT_VALUES_EQUAL(group.contains("State"), fields != "GroupId");
            if (fields != "GroupId") {
                UNIT_ASSERT_VALUES_EQUAL(group.at("State").GetString(), missingStatuses ? ":0()" : "degraded:2(3,1)");
            }
            if (fields != "GroupId" && !missingStatuses) {
                const auto& state = group.at("StateInfo").GetMap();
                UNIT_ASSERT_VALUES_EQUAL(state.at("Status").GetString(), "degraded");
                const auto& count = state.at("Count").GetMap();
                UNIT_ASSERT_VALUES_EQUAL(count.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(count.at("FailRealms").GetMap().at("Value").GetUInteger(), 2);
                const auto& domains = state.at("FailedDomainsPerRealm").GetArray();
                UNIT_ASSERT_VALUES_EQUAL(domains.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(domains[0].GetUInteger(), 3);
                UNIT_ASSERT_VALUES_EQUAL(domains[1].GetUInteger(), 1);
            }
        }
    }

    Y_UNIT_TEST(StorageGroupsStateInfoFieldsRequired) {
        CheckStorageGroupsStateInfoFieldsRequired(false);
    }

    Y_UNIT_TEST(StorageGroupsStateInfoWhiteboardFieldsRequired) {
        CheckStorageGroupsStateInfoFieldsRequired(true);
    }

    Y_UNIT_TEST(StorageGroupsStateInfoWhiteboardMissingStatus) {
        CheckStorageGroupsStateInfoFieldsRequired(true, true);
    }

    bool HasProblem(const NJson::TJsonValue& json, TStringBuf problem) {
        for (const auto& item : json["Problems"].GetArray()) {
            if (item.GetString() == problem) {
                return true;
            }
        }
        return false;
    }

    void SetWhiteboardGroupsForTest(TEvWhiteboard::TEvBSGroupStateResponse::TPtr* ev, TNodeId nodeId) {
        auto& record = (*ev)->Get()->Record;
        record.ClearBSGroupStateInfo();
        for (ui32 id : {1, 2}) {
            auto* group = record.AddBSGroupStateInfo();
            group->SetGroupID(id);
            group->SetGroupGeneration(1);
            group->SetErasureSpecies("mirror-3-dc");
            group->SetStoragePoolName("whiteboard-pool");
            group->AddVDiskNodeIds(nodeId);
            for (ui32 slot = 0; slot < 5; ++slot) {
                auto* disk = group->AddVDiskIds();
                disk->SetGroupID(id);
                disk->SetGroupGeneration(1);
                disk->SetRing(slot < 3 ? 0 : (slot == 3 ? 2 : 1));
                disk->SetDomain(slot < 3 ? slot : 0);
                disk->SetVDisk(0);
            }
        }
    }

    void SetWhiteboardVDisksForTest(TEvWhiteboard::TEvVDiskStateResponse::TPtr* ev) {
        auto& record = (*ev)->Get()->Record;
        record.ClearVDiskStateInfo();
        for (ui32 id : {1, 2}) {
            for (ui32 slot = 0; slot < 5; ++slot) {
                auto* disk = record.AddVDiskStateInfo();
                disk->MutableVDiskId()->SetGroupID(id);
                disk->MutableVDiskId()->SetGroupGeneration(1);
                disk->MutableVDiskId()->SetRing(slot < 3 ? 0 : (slot == 3 ? 2 : 1));
                disk->MutableVDiskId()->SetDomain(slot < 3 ? slot : 0);
                disk->MutableVDiskId()->SetVDisk(0);
                disk->SetPDiskId(id);
                disk->SetVDiskSlotId(slot + 1);
                disk->SetVDiskState(EVDiskState::OK);
                disk->SetReplicated(true);
            }
        }
    }

    enum class EStorageGroupsDisconnect {
        FallbackGroupsRequest, // BSC is not used, the node is lost before it reports its groups
        FallbackDisksRequest, // BSC is not used, the node is lost before it reports its disks
        ControllerDisksRequest, // BSC data is available, the node is lost before it reports its disks
    };

    void CheckStorageGroupsNodeDisconnect(EStorageGroupsDisconnect disconnectCase) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TNodeId nodeId = runtime.GetNodeId(0);
        const bool fallback = disconnectCase != EStorageGroupsDisconnect::ControllerDisksRequest;
        const bool disconnectOnGroups = disconnectCase == EStorageGroupsDisconnect::FallbackGroupsRequest;
        ui32 disconnects = 0;

        auto disconnectNode = [&](TAutoPtr<IEventHandle>& ev) {
            ++disconnects;
            runtime.Send(IEventHandle::Create(
                ev->Sender,
                ev->Recipient,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(nodeId),
                0,
                0));
            return TTestActorRuntime::EEventAction::DROP;
        };

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NSysView::TEvSysView::EvGetGroupsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetGroupsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    auto* group = record.AddEntries();
                    group->MutableKey()->SetGroupId(0);
                    group->MutableInfo()->SetGeneration(1);
                    group->MutableInfo()->SetErasureSpeciesV2("none");
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    for (ui32 i = 0; i < 5; ++i) {
                        AddSysViewVDisk(x, nodeId, 1, i + 1, "READY");
                        record.MutableEntries(i)->MutableInfo()->SetVDisk(i);
                    }
                    break;
                }
                case TEvWhiteboard::EvBSGroupStateRequest: {
                    if (disconnectOnGroups) {
                        return disconnectNode(ev);
                    }
                    break;
                }
                case TEvWhiteboard::EvBSGroupStateResponse: {
                    SetWhiteboardGroupsForTest(reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev), nodeId);
                    break;
                }
                case TEvWhiteboard::EvVDiskStateRequest:
                case TEvWhiteboard::EvPDiskStateRequest: {
                    if (!disconnectOnGroups) {
                        return disconnectNode(ev);
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const TActorId sender = runtime.AllocateEdgeActor();
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /storage/groups?" << (fallback ? "whiteboard_only=true" : "fields_required=VDisk,Read")
                << " HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(response->Response->Body, &json, true);
        const TString context = NJson::WriteJson(json, false);

        UNIT_ASSERT_C(disconnects > 0, context);
        UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "wb-incomplete-groups"), disconnectOnGroups, context);
        UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "wb-incomplete-disks"),
            disconnectCase == EStorageGroupsDisconnect::FallbackDisksRequest, context);
        if (!disconnectOnGroups) {
            UNIT_ASSERT_VALUES_EQUAL_C(json["StorageGroups"].GetArray().size(), fallback ? 2 : 1, context);
        }
    }

    Y_UNIT_TEST(StorageGroupsReportsNodeLostBeforeGroupsInWhiteboardFallback) {
        CheckStorageGroupsNodeDisconnect(EStorageGroupsDisconnect::FallbackGroupsRequest);
    }

    Y_UNIT_TEST(StorageGroupsReportsNodeLostBeforeDisksInWhiteboardFallback) {
        CheckStorageGroupsNodeDisconnect(EStorageGroupsDisconnect::FallbackDisksRequest);
    }

    Y_UNIT_TEST(StorageGroupsKeepsQuietAboutNodeLostWithControllerData) {
        CheckStorageGroupsNodeDisconnect(EStorageGroupsDisconnect::ControllerDisksRequest);
    }

    void CheckStorageGroupsNotAppliedCase(TTestActorRuntime& runtime, const TString& query,
                                          bool needFilter, bool needGroup, bool needSort) {
        const TActorId sender = runtime.AllocateEdgeActor();
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /storage/groups?whiteboard_only=true" << query << " HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(response->Response->Body, &json, true);
        const TString context = TStringBuilder() << query << ": " << NJson::WriteJson(json, false);
        UNIT_ASSERT_VALUES_EQUAL_C(json["NeedFilter"].GetBoolean(), needFilter, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["NeedGroup"].GetBoolean(), needGroup, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["NeedSort"].GetBoolean(), needSort, context);
        UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "filter-not-applied"), needFilter, context);
        UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "group-not-applied"), needGroup, context);
        UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "sort-not-applied"), needSort, context);
    }

    Y_UNIT_TEST(StorageGroupsReportsNotAppliedOperations) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TNodeId nodeId = runtime.GetNodeId(0);
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateResponse) {
                SetWhiteboardGroupsForTest(reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev), nodeId);
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                SetWhiteboardVDisksForTest(reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev));
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        CheckStorageGroupsNotAppliedCase(runtime, "&filter_group_by=Kind&filter_group=ssd", true, false, false);
        CheckStorageGroupsNotAppliedCase(runtime, "&group=Kind", false, true, false);
        CheckStorageGroupsNotAppliedCase(runtime, "&sort=Kind", false, false, true);
        CheckStorageGroupsNotAppliedCase(runtime, "&filter_group_by=PoolName&filter_group=whiteboard-pool", false, false, false);
        CheckStorageGroupsNotAppliedCase(runtime, "&group=PoolName", false, false, false);
        CheckStorageGroupsNotAppliedCase(runtime, "&sort=GroupId", false, false, false);
    }

    Y_UNIT_TEST(StorageGroupsReportsNoNotAppliedOperationsForEmptyList) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateResponse) {
                auto* event = reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev);
                (*event)->Get()->Record.ClearBSGroupStateInfo();
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                auto* event = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                (*event)->Get()->Record.ClearVDiskStateInfo();
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (const TString& query : {TString("&filter_group_by=Kind&filter_group=ssd"), TString("&group=Kind"), TString("&sort=Kind")}) {
            const TActorId sender = runtime.AllocateEdgeActor();
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /storage/groups?whiteboard_only=true" << query << " HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            const TString context = TStringBuilder() << query << ": " << response->Response->Body;
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(response->Response->Body, &json), context);
            UNIT_ASSERT_VALUES_EQUAL_C(json["TotalGroups"].GetUIntegerRobust(), 0, context);
            UNIT_ASSERT_C(json["NeedFilter"].GetBoolean() || json["NeedGroup"].GetBoolean() || json["NeedSort"].GetBoolean(), context);
            UNIT_ASSERT_C(!HasProblem(json, "filter-not-applied"), context);
            UNIT_ASSERT_C(!HasProblem(json, "group-not-applied"), context);
            UNIT_ASSERT_C(!HasProblem(json, "sort-not-applied"), context);
        }
    }

    Y_UNIT_TEST(StorageGroupsReportsDatabaseWithoutDescription) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TNodeId nodeId = runtime.GetNodeId(0);
        bool descriptionAvailable = true;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvBSGroupStateResponse) {
                auto* event = reinterpret_cast<TEvWhiteboard::TEvBSGroupStateResponse::TPtr*>(&ev);
                SetWhiteboardGroupsForTest(event, nodeId);
                (*event)->Get()->Record.MutableBSGroupStateInfo(1)->SetStoragePoolName("other-pool");
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse) {
                SetWhiteboardVDisksForTest(reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev));
            } else if (ev->GetTypeRewrite() == TEvStateStorage::EvBoardInfo) {
                // a request with a database is rejected while the endpoints board of the database is not available
                using EStatus = TEvStateStorage::TEvBoardInfo::EStatus;
                const auto* info = ev->Get<TEvStateStorage::TEvBoardInfo>();
                if (info->Path == "gpc+/Root" && info->Status != EStatus::Ok) {
                    auto available = NActors::MakeEventUnique<TEvStateStorage::TEvBoardInfo>(EStatus::Ok, info->Path);
                    available->InfoEntries = info->InfoEntries;
                    ev.Reset(IEventHandle::Create(ev->GetRecipientRewrite(), ev->Sender, available.release(),
                        ev->Flags, ev->Cookie));
                }
            } else if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySetResult) {
                auto* event = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                auto& resultSet = (*event)->Get()->Request->ResultSet;
                if (!resultSet.empty() && CanonizePath(resultSet.front().Path) == "/Root") {
                    TSchemeCacheNavigate::TEntry& entry(resultSet.front());
                    if (descriptionAvailable) {
                        auto description = MakeIntrusive<TSchemeCacheNavigate::TDomainDescription>();
                        if (entry.DomainDescription) {
                            description->Kind = entry.DomainDescription->Kind;
                            description->Description = entry.DomainDescription->Description;
                        }
                        description->Description.ClearStoragePools();
                        description->Description.AddStoragePools()->SetName("whiteboard-pool");
                        entry.DomainDescription = description;
                    } else {
                        entry.DomainDescription = TIntrusiveConstPtr<TSchemeCacheNavigate::TDomainDescription>();
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto checkRequest = [&](bool expectDatabaseInfo) {
            const TActorId sender = runtime.AllocateEdgeActor();
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                "GET /storage/groups?whiteboard_only=true&database=/Root&direct=1 HTTP/1.1\r\n\r\n", endpoint, {});
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            const TString context = TStringBuilder() << (expectDatabaseInfo ? "with" : "without")
                << " the description: " << response->Response->Body;
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(response->Response->Body, &json), context);
            std::set<TString> groupIds;
            for (const auto& group : json["StorageGroups"].GetArray()) {
                groupIds.insert(group["GroupId"].GetStringRobust());
            }
            if (expectDatabaseInfo) {
                UNIT_ASSERT_C(groupIds == std::set<TString>{"1"}, context);
                UNIT_ASSERT_VALUES_EQUAL_C(json["TotalGroups"].GetUIntegerRobust(), 1, context);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "no-database-info"), !expectDatabaseInfo, context);
            // the group of another database may be returned only together with filter-not-applied
            const bool hasForeignGroup = groupIds.count("2") > 0;
            UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "filter-not-applied"), hasForeignGroup, context);
        };

        checkRequest(true);
        descriptionAvailable = false;
        checkRequest(false);
    }

    void CheckPDiskControllerStatuses(bool groups, bool whiteboardAvailable = true, TStringBuf pdisksSort = {}) {
        // Controller statuses are joined by NodeId/PDiskId even when GUIDs differ.
        // The response keeps the Whiteboard disk identity and the BSC statuses.
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        const TActorId sender = runtime.AllocateEdgeActor();

        const ui32 groupCount = whiteboardAvailable ? 6 : 1;
        bool requestedDetailedStatus = false;
        ui32 droppedVDiskResponses = 0;
        ui32 droppedPDiskResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NSysView::TEvSysView::EvGetGroupsResponse: {
                    if (!groups) {
                        break;
                    }
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetGroupsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    for (ui32 pdiskId = 1; pdiskId <= groupCount; ++pdiskId) {
                        auto* group = record.AddEntries();
                        group->MutableKey()->SetGroupId(pdiskId);
                        group->MutableInfo()->SetGeneration(1);
                        group->MutableInfo()->SetErasureSpeciesV2("none");
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    if (!groups) {
                        break;
                    }
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    for (ui32 pdiskId = 1; pdiskId <= groupCount; ++pdiskId) {
                        AddSysViewVDisk(x, runtime.GetNodeId(0), pdiskId, 1, "READY");
                        record.MutableEntries(record.EntriesSize() - 1)->MutableInfo()->SetGroupId(pdiskId);
                    }
                    break;
                }
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetPDisksResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    // Deliberately use a different order from Whiteboard.
                    AddSysViewPDisk(x, runtime.GetNodeId(0), 2);
                    auto* info = record.MutableEntries(0)->MutableInfo();
                    info->SetStatusV2("INACTIVE");
                    info->SetDecommitStatus("DECOMMIT_PENDING");
                    info->SetMaintenanceStatus("LONG_TERM_MAINTENANCE_PLANNED");
                    AddSysViewPDisk(x, runtime.GetNodeId(0), 1);
                    info = record.MutableEntries(1)->MutableInfo();
                    info->SetGuid(1001);
                    info->SetDecommitStatus("DECOMMIT_NONE");
                    info->SetMaintenanceStatus("NO_NEW_VDISKS");
                    AddSysViewPDisk(x, runtime.GetNodeId(0), 3);
                    record.MutableEntries(2)->MutableInfo()->ClearStatusV2();
                    for (ui32 pdiskId : {5, 6}) {
                        AddSysViewPDisk(x, runtime.GetNodeId(0), pdiskId);
                        info = record.MutableEntries(record.EntriesSize() - 1)->MutableInfo();
                        info->SetDecommitStatus("DECOMMIT_NONE");
                        info->SetMaintenanceStatus("NO_NEW_VDISKS");
                        if (pdiskId == 5) {
                            info->SetGuid(5000); // Whiteboard describes a different disk.
                        } else {
                            info->ClearGuid(); // Keep matching by PDiskId when BSC has no Guid.
                        }
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateRequest: {
                    if (!groups) {
                        break;
                    }
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateRequest::TPtr*>(&ev);
                    for (int field : (*x)->Get()->Record.GetFieldsRequired()) {
                        requestedDetailedStatus |= field == TVDiskStateInfo::kDetailedReplicationStatusFieldNumber || field == -1;
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    if (!groups) {
                        break;
                    }
                    if (!whiteboardAvailable) {
                        ++droppedVDiskResponses;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearVDiskStateInfo();
                    for (ui32 pdiskId = 1; pdiskId <= groupCount; ++pdiskId) {
                        auto* vdisk = record.AddVDiskStateInfo();
                        vdisk->MutableVDiskId()->SetGroupID(pdiskId);
                        vdisk->MutableVDiskId()->SetGroupGeneration(1);
                        vdisk->MutableVDiskId()->SetVDisk(0);
                        vdisk->SetPDiskId(pdiskId);
                        vdisk->SetVDiskSlotId(1);
                        vdisk->SetVDiskState(EVDiskState::OK);
                        vdisk->SetReplicated(true);
                        vdisk->SetDetailedReplicationStatus(TVDiskDetailedReplicationStatus::Replicated);
                        vdisk->SetAllocatedSize(100);
                        vdisk->SetAvailableSize(900);
                    }
                    break;
                }
                case TEvWhiteboard::EvPDiskStateResponse: {
                    if (!whiteboardAvailable) {
                        ++droppedPDiskResponses;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvPDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearPDiskStateInfo();
                    for (ui32 pdiskId : {1, 2, 3, 4, 5, 6}) {
                        auto* pdisk = record.AddPDiskStateInfo();
                        pdisk->SetPDiskId(pdiskId);
                        pdisk->SetPath(Sprintf("/dev/whiteboard-%u", groups ? pdiskId : 7 - pdiskId));
                        pdisk->SetState(NKikimrBlobStorage::TPDiskState::Normal);
                        if (groups) {
                            pdisk->SetTotalSize(2048);
                            pdisk->SetAvailableSize(1536);
                        }
                        if (pdiskId == 1 || pdiskId == 5 || pdiskId == 6) {
                            pdisk->SetGuid(pdiskId * 1000 + 1);
                        }
                    }
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        TString path = groups ? "/storage/groups?fields_required=VDisk,PDisk,Read" :
            "/viewer/json/nodes?type=static&fields_required=NodeId,PDisks&offload_merge=false";
        if (!groups && pdisksSort) {
            path += "&pdisks_sort=";
            path += pdisksSort;
        }
        if (!whiteboardAvailable) {
            path += "&timeout=100";
        }
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        if (groups) {
            UNIT_ASSERT_C(requestedDetailedStatus, NJson::WriteJson(json, false));
        }
        if (!whiteboardAvailable) {
            UNIT_ASSERT(droppedVDiskResponses > 0);
            UNIT_ASSERT(droppedPDiskResponses > 0);
        }
        const auto& items = json.GetMap().at(groups ? "StorageGroups" : "Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(items.size(), groups ? groupCount : 1);
        std::vector<ui32> pdiskIds;
        for (const auto& item : items) {
            const auto& disks = item.GetMap().at(groups ? "VDisks" : "PDisks").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(disks.size(), groups ? 1 : 6);
            for (const auto& disk : disks) {
                const auto& fields = groups ? disk.GetMap().at("PDisk").GetMap() : disk.GetMap();
                ui32 pdiskId;
                if (groups && !whiteboardAvailable) {
                    // Without Whiteboard, /groups preserves the controller's PDisk data.
                    pdiskId = 1;
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("Guid").GetString(), "1001");
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("Path").GetString(), Sprintf("/dev/pdisk-%u-1", runtime.GetNodeId(0)));
                    UNIT_ASSERT(!fields.contains("Whiteboard"));
                    UNIT_ASSERT(!disk.GetMap().contains("Whiteboard"));
                } else {
                    const auto& whiteboard = groups ? fields.at("Whiteboard").GetMap() : fields;
                    pdiskId = whiteboard.at("PDiskId").GetUInteger();
                    UNIT_ASSERT_VALUES_EQUAL(whiteboard.at("State").GetString(), "Normal");
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("Path").GetString(), Sprintf("/dev/whiteboard-%u", groups ? pdiskId : 7 - pdiskId));
                    if (!groups) {
                        pdiskIds.push_back(pdiskId);
                    }
                    if (pdiskId == 1) {
                        UNIT_ASSERT_VALUES_EQUAL(fields.at("Guid").GetString(), "1001");
                    } else if (pdiskId == 5) {
                        UNIT_ASSERT_VALUES_EQUAL(fields.at("Guid").GetString(), "5001");
                        UNIT_ASSERT_VALUES_EQUAL(whiteboard.at("Guid").GetString(), "5001");
                    } else if (pdiskId == 6) {
                        UNIT_ASSERT_VALUES_EQUAL(fields.at("Guid").GetString(), "6001");
                    } else if (pdiskId == 2) {
                        UNIT_ASSERT(!whiteboard.contains("Guid"));
                        if (groups) {
                            // /groups materializes the missing numeric GUID as a string.
                            UNIT_ASSERT_VALUES_EQUAL(fields.at("Guid").GetString(), "0");
                        }
                    }
                    if (groups) {
                        const auto& vdiskWhiteboard = disk.GetMap().at("Whiteboard").GetMap();
                        UNIT_ASSERT_VALUES_EQUAL(vdiskWhiteboard.at("DetailedReplicationStatus").GetString(), "Replicated");
                    }
                }
                if (pdiskId == 3 || pdiskId == 4) {
                    UNIT_ASSERT(!fields.contains("Status"));
                    UNIT_ASSERT(!fields.contains("DecommitStatus"));
                    UNIT_ASSERT(!fields.contains("MaintenanceStatus"));
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("Status").GetString(), pdiskId == 2 ? "INACTIVE" : "ACTIVE");
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("DecommitStatus").GetString(), pdiskId == 2 ? "DECOMMIT_PENDING" : "DECOMMIT_NONE");
                    UNIT_ASSERT_VALUES_EQUAL(fields.at("MaintenanceStatus").GetString(), pdiskId == 2 ? "LONG_TERM_MAINTENANCE_PLANNED" : "NO_NEW_VDISKS");
                }
            }
        }
        if (!groups) {
            const std::array<ui32, 6> expected = pdisksSort == "PDiskId"
                ? std::array<ui32, 6>{1, 2, 3, 4, 5, 6}
                : std::array<ui32, 6>{6, 5, 4, 3, 2, 1};
            UNIT_ASSERT_VALUES_EQUAL(pdiskIds.size(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(pdiskIds[i], expected[i]);
            }
        }
    }

    Y_UNIT_TEST(NodesPagePDiskControllerStatuses) {
        CheckPDiskControllerStatuses(false);
    }

    Y_UNIT_TEST(NodesPagePDiskSortById) {
        CheckPDiskControllerStatuses(false, true, "PDiskId");
    }

    Y_UNIT_TEST(StorageGroupsPDiskControllerStatuses) {
        CheckPDiskControllerStatuses(true);
    }

    Y_UNIT_TEST(StorageGroupsKeepsPDiskControllerStatusesWithoutWhiteboard) {
        CheckPDiskControllerStatuses(true, false);
    }

    void AssertHasWhiteboardData(const NJson::TJsonValue& disk, bool expected) {
        const auto& flag = disk.GetMap().at("HasWhiteboardData");
        UNIT_ASSERT_C(flag.IsBoolean(), NJson::WriteJson(disk, false));
        UNIT_ASSERT_VALUES_EQUAL_C(flag.GetBoolean(), expected, NJson::WriteJson(disk, false));
    }

    void CheckNodesPDiskWhiteboardFallback(bool offloadMerge, bool allResponsesLost = false) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(4)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        const TNodeId whiteboardNodeId = runtime.GetNodeId(0);
        const TNodeId fallbackNodeId = runtime.GetNodeId(1);
        const TNodeId emptyResponseNodeId = runtime.GetNodeId(2);
        const TNodeId noDataNodeId = runtime.GetNodeId(3);
        bool receivedControllerResponse = false;
        std::unordered_set<TNodeId> droppedPDiskResponses;
        ui32 pdiskViewerResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    SetNodesLocation(x, "dc-1");
                    break;
                }
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    receivedControllerResponse = true;
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetPDisksResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearEntries();
                    for (TNodeId nodeId : {whiteboardNodeId, fallbackNodeId, emptyResponseNodeId}) {
                        AddSysViewPDisk(x, nodeId, 1);
                        auto* info = record.MutableEntries(record.EntriesSize() - 1)->MutableInfo();
                        info->SetStatusV2("INACTIVE");
                        info->SetDecommitStatus("DECOMMIT_PENDING");
                        info->SetMaintenanceStatus("LONG_TERM_MAINTENANCE_PLANNED");
                    }
                    break;
                }
                case TEvWhiteboard::EvPDiskStateResponse: {
                    if (allResponsesLost || ev->Cookie == fallbackNodeId || ev->Cookie == noDataNodeId) {
                        droppedPDiskResponses.insert(ev->Cookie);
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvPDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearPDiskStateInfo();
                    if (ev->Cookie == whiteboardNodeId) {
                        auto* pdisk = record.AddPDiskStateInfo();
                        pdisk->SetPDiskId(1);
                        pdisk->SetPath("/dev/whiteboard");
                        pdisk->SetGuid(1001);
                        pdisk->SetState(NKikimrBlobStorage::TPDiskState::Normal);
                        pdisk->SetTotalSize(2048);
                        pdisk->SetAvailableSize(1536);
                    }
                    break;
                }
                case TEvViewer::EvViewerResponse: {
                    auto* x = reinterpret_cast<TEvViewer::TEvViewerResponse::TPtr*>(&ev);
                    pdiskViewerResponses += (*x)->Get()->Record.HasPDiskResponse();
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/nodes?type=static&fields_required=NodeId,PDisks,SystemState"
            << "&offload_merge=" << (offloadMerge ? "true" : "false")
            << "&offload_merge_attempts=1&timeout=100 HTTP/1.1\r\n\r\n", endpoint, {});
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);

        UNIT_ASSERT_C(receivedControllerResponse, result->Response->Body);
        UNIT_ASSERT(droppedPDiskResponses.contains(fallbackNodeId));
        UNIT_ASSERT(droppedPDiskResponses.contains(noDataNodeId));
        UNIT_ASSERT_VALUES_EQUAL(droppedPDiskResponses.size(), allResponsesLost ? 4 : 2);
        UNIT_ASSERT_VALUES_EQUAL_C(pdiskViewerResponses, offloadMerge && !allResponsesLost ? 1 : 0, result->Response->Body);
        const auto& nodes = json.GetMap().at("Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 4);
        for (const auto& node : nodes) {
            const auto& fields = node.GetMap();
            const TNodeId nodeId = fields.at("NodeId").GetUInteger();
            UNIT_ASSERT_C(!node["Disconnected"].GetBoolean(), NJson::WriteJson(node, false));
            if (nodeId == noDataNodeId || (nodeId == emptyResponseNodeId && !allResponsesLost)) {
                UNIT_ASSERT_C(!fields.contains("PDisks"), NJson::WriteJson(node, false));
                continue;
            }
            UNIT_ASSERT_C(fields.contains("PDisks"), NJson::WriteJson(node, false));
            const auto& pdisks = fields.at("PDisks").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(pdisks.size(), 1);
            const bool hasWhiteboard = nodeId == whiteboardNodeId && !allResponsesLost;
            AssertHasWhiteboardData(pdisks[0], hasWhiteboard);
            const auto& pdisk = pdisks[0].GetMap();
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("PDiskId").GetUInteger(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("Path").GetString(),
                                     hasWhiteboard ? TString("/dev/whiteboard") : Sprintf("/dev/pdisk-%u-1", nodeId));
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("Guid").GetString(), ToString(hasWhiteboard ? 1001 : nodeId * 100 + 1));
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("TotalSize").GetString(), hasWhiteboard ? "2048" : "1024");
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("AvailableSize").GetString(), hasWhiteboard ? "1536" : "512");
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("Status").GetString(), "INACTIVE");
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("DecommitStatus").GetString(), "DECOMMIT_PENDING");
            UNIT_ASSERT_VALUES_EQUAL(pdisk.at("MaintenanceStatus").GetString(), "LONG_TERM_MAINTENANCE_PLANNED");
        }
    }

    Y_UNIT_TEST(NodesPagePDiskWhiteboardFallbackDirect) {
        CheckNodesPDiskWhiteboardFallback(false);
    }

    Y_UNIT_TEST(NodesPagePDiskWhiteboardFallbackOffloaded) {
        CheckNodesPDiskWhiteboardFallback(true);
    }

    Y_UNIT_TEST(NodesPagePDiskWhiteboardUnavailableDirect) {
        CheckNodesPDiskWhiteboardFallback(false, true);
    }

    Y_UNIT_TEST(NodesPagePDiskWhiteboardUnavailableOffloaded) {
        CheckNodesPDiskWhiteboardFallback(true, true);
    }

    void AssertStorageVDiskWhiteboardData(const NJson::TJsonValue& vdisk, bool hasVDiskWhiteboard, bool hasPDiskWhiteboard) {
        AssertHasWhiteboardData(vdisk, hasVDiskWhiteboard);
        AssertHasWhiteboardData(vdisk["PDisk"], hasPDiskWhiteboard);
        UNIT_ASSERT_VALUES_EQUAL(vdisk.GetMap().contains("Whiteboard"), hasVDiskWhiteboard);
        UNIT_ASSERT_VALUES_EQUAL(vdisk["PDisk"].GetMap().contains("Whiteboard"), hasPDiskWhiteboard);
    }

    struct TStorageGroupsForTest : TStorageGroups {
        using TStorageGroups::TStorageGroups;
        using TStorageGroups::Proto2Json;
    };

    std::unique_ptr<TStorageGroupsForTest> MakeStorageGroupsForTest() {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /storage/groups HTTP/1.1\r\n\r\n", endpoint, {});
        auto ev = IEventHandle::Downcast<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(
            IEventHandle::Create(TActorId(), TActorId(), NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        auto handler = std::make_unique<TStorageGroupsForTest>(nullptr, ev);
        handler->FieldsRequested.set(+EGroupFields::PDisk);
        return handler;
    }

    Y_UNIT_TEST(StorageGroupsHaveWhiteboardData) {
        for (bool hasPDiskWhiteboard : {false, true}) {
            for (bool hasVDiskWhiteboard : {false, true}) {
                auto handler = MakeStorageGroupsForTest();
                NKikimrSysView::TVSlotInfo vslotInfo;
                vslotInfo.SetGroupId(1);
                vslotInfo.SetGroupGeneration(1);
                vslotInfo.SetStatusV2("READY");
                vslotInfo.SetAllocatedSize(100);
                vslotInfo.SetAvailableSize(900);

                TStorageGroups::TVDisk vdisk;
                handler->FillVDiskFromVSlotInfo(vdisk, TVSlotId(1, 1, 1000), vslotInfo);
                const TVSlotId donorId(1, 2, 1001);
                vdisk.Donors.push_back(donorId);
                handler->VSlotsByVSlotId[donorId] = &vslotInfo;

                NKikimrWhiteboard::TPDiskStateInfo pdiskWhiteboard;
                pdiskWhiteboard.SetState(NKikimrBlobStorage::TPDiskState::Normal);
                NKikimrWhiteboard::TVDiskStateInfo vdiskWhiteboard;
                vdiskWhiteboard.MutableVDiskId()->SetGroupID(1);
                vdiskWhiteboard.MutableVDiskId()->SetGroupGeneration(1);
                vdiskWhiteboard.SetVDiskState(NKikimrWhiteboard::EVDiskState::LocalRecoveryError);
                vdiskWhiteboard.SetAllocatedSize(100);

                for (const auto& id : {vdisk.VSlotId, donorId}) {
                    auto& pdisk = handler->PDisks[id];
                    pdisk.NodeId = id.NodeId;
                    pdisk.PDiskId = id.PDiskId;
                    pdisk.Status = "ACTIVE";
                    pdisk.TotalSize = 1024;
                    pdisk.AvailableSize = 512;
                }
                handler->PDisksByPDiskId[hasPDiskWhiteboard ? vdisk.VSlotId : donorId] = &pdiskWhiteboard;
                handler->VDisksByVSlotId[hasVDiskWhiteboard ? vdisk.VSlotId : donorId] = &vdiskWhiteboard;

                NKikimrViewer::TStorageVDisk rendered;
                handler->RenderVDisk(rendered, vdisk);
                NJson::TJsonValue json;
                handler->Proto2Json(rendered, json);
                AssertStorageVDiskWhiteboardData(json, hasVDiskWhiteboard, hasPDiskWhiteboard);
                UNIT_ASSERT_VALUES_EQUAL(json["Status"].GetString(), "READY");
                UNIT_ASSERT_VALUES_EQUAL(json["AllocatedSize"].GetString(), "100");
                UNIT_ASSERT_VALUES_EQUAL(json["PDisk"]["Status"].GetString(), "ACTIVE");
                UNIT_ASSERT_VALUES_EQUAL(json["PDisk"]["AvailableSize"].GetString(), "512");

                const auto& donors = json.GetMap().at("Donors").GetArray();
                UNIT_ASSERT_VALUES_EQUAL(donors.size(), 1);
                AssertStorageVDiskWhiteboardData(donors[0], !hasVDiskWhiteboard, !hasPDiskWhiteboard);
            }
        }
    }

    Y_UNIT_TEST(StorageGroupsDonorWithoutVDiskData) {
        auto handler = MakeStorageGroupsForTest();
        TStorageGroups::TVDisk vdisk;
        vdisk.VDiskId = TVDiskID(1, 1, 0, 0, 0);
        vdisk.VSlotId = TVSlotId(1, 1, 1000);
        const TVSlotId donorId(2, 1, 1001);
        vdisk.Donors.push_back(donorId);

        auto& pdisk = handler->PDisks[donorId];
        pdisk.NodeId = donorId.NodeId;
        pdisk.PDiskId = donorId.PDiskId;
        NKikimrWhiteboard::TPDiskStateInfo pdiskWhiteboard;
        handler->PDisksByPDiskId[donorId] = &pdiskWhiteboard;

        NKikimrViewer::TStorageVDisk rendered;
        handler->RenderVDisk(rendered, vdisk);
        NJson::TJsonValue json;
        handler->Proto2Json(rendered, json);
        const auto& donors = json.GetMap().at("Donors").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(donors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(donors[0]["NodeId"].GetUInteger(), donorId.NodeId);
        AssertStorageVDiskWhiteboardData(donors[0], false, true);
    }

    template <typename TDisk>
    void CheckWhiteboardDataJsonPresence(TStorageGroupsForTest& handler) {
        TDisk disk;
        NJson::TJsonValue json;
        handler.Proto2Json(disk, json);
        UNIT_ASSERT(!json.GetMap().contains("HasWhiteboardData"));
        for (bool hasWhiteboardData : {false, true}) {
            disk.SetHasWhiteboardData(hasWhiteboardData);
            handler.Proto2Json(disk, json);
            AssertHasWhiteboardData(json, hasWhiteboardData);
        }
    }

    Y_UNIT_TEST(DiskHasWhiteboardDataJsonPresence) {
        auto handler = MakeStorageGroupsForTest();
        CheckWhiteboardDataJsonPresence<NKikimrWhiteboard::TPDiskStateInfo>(*handler);
        CheckWhiteboardDataJsonPresence<NKikimrWhiteboard::TVDiskStateInfo>(*handler);
        CheckWhiteboardDataJsonPresence<NKikimrViewer::TStoragePDisk>(*handler);
        CheckWhiteboardDataJsonPresence<NKikimrViewer::TStorageVDisk>(*handler);
    }

    void TestNodesWhiteboardData(bool offloadMerge) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        const TNodeId bothDisksNodeId = runtime.GetNodeId(0);
        const TNodeId vdiskOnlyNodeId = runtime.GetNodeId(1);
        const TNodeId pdiskOnlyNodeId = runtime.GetNodeId(2);
        size_t pdiskViewerResponses = 0;
        size_t vdiskViewerResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    SetNodesLocation(x, "dc-1");
                    break;
                }
                case NSysView::TEvSysView::EvGetPDisksResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetPDisksResponse::TPtr*>(&ev);
                    (*x)->Get()->Record.ClearEntries();
                    AddSysViewPDisk(x, vdiskOnlyNodeId, 1);
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    (*x)->Get()->Record.ClearEntries();
                    AddSysViewVDisk(x, pdiskOnlyNodeId, 1, 1000, "READY", "OK");
                    AddSysViewVDisk(x, pdiskOnlyNodeId, 1, 1001, "REPLICATING", "OK");
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse:
                    // Trigger BSC fallback while the disk responses still arrive successfully.
                    if (ev->Cookie != bothDisksNodeId) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                case TEvWhiteboard::EvPDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvPDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearPDiskStateInfo();
                    if (ev->Cookie != vdiskOnlyNodeId) {
                        auto* pdisk = record.AddPDiskStateInfo();
                        pdisk->SetPDiskId(1);
                        pdisk->SetState(NKikimrBlobStorage::TPDiskState::Normal);
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    auto& record = (*x)->Get()->Record;
                    record.ClearVDiskStateInfo();
                    if (ev->Cookie != pdiskOnlyNodeId) {
                        for (ui32 slotId : {1000, 1001}) {
                            auto* vdisk = record.AddVDiskStateInfo();
                            vdisk->MutableVDiskId()->SetGroupID(0);
                            vdisk->MutableVDiskId()->SetGroupGeneration(1);
                            vdisk->SetPDiskId(1);
                            vdisk->SetVDiskSlotId(slotId);
                            vdisk->SetVDiskState(NKikimrWhiteboard::EVDiskState::LocalRecoveryError);
                            vdisk->SetDonorMode(slotId == 1001);
                        }
                    }
                    break;
                }
                case TEvViewer::EvViewerResponse: {
                    auto* x = reinterpret_cast<TEvViewer::TEvViewerResponse::TPtr*>(&ev);
                    pdiskViewerResponses += (*x)->Get()->Record.HasPDiskResponse();
                    vdiskViewerResponses += (*x)->Get()->Record.HasVDiskResponse();
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/nodes?type=static&fields_required=NodeId,PDisks,VDisks,SystemState"
            << "&storage=true&offload_merge=" << (offloadMerge ? "true" : "false")
            << "&offload_merge_attempts=1&timeout=10 HTTP/1.1\r\n\r\n", endpoint, {});
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);

        UNIT_ASSERT_VALUES_EQUAL_C(pdiskViewerResponses, offloadMerge ? 1 : 0, result->Response->Body);
        UNIT_ASSERT_VALUES_EQUAL_C(vdiskViewerResponses, offloadMerge ? 1 : 0, result->Response->Body);
        const auto& nodes = json.GetMap().at("Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL(nodes.size(), 3);
        for (const auto& node : nodes) {
            const auto& nodeMap = node.GetMap();
            const auto nodeId = nodeMap.at("NodeId").GetUInteger();
            const auto& pdisks = nodeMap.at("PDisks").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(pdisks.size(), 1);
            AssertHasWhiteboardData(pdisks[0], nodeId != vdiskOnlyNodeId);
            UNIT_ASSERT_VALUES_EQUAL(pdisks[0].GetMap().at("State").GetString(), "Normal");

            const auto& vdisks = nodeMap.at("VDisks").GetArray();
            UNIT_ASSERT_VALUES_EQUAL(vdisks.size(), 2);
            for (const auto& vdisk : vdisks) {
                AssertHasWhiteboardData(vdisk, nodeId != pdiskOnlyNodeId);
                const auto& vdiskMap = vdisk.GetMap();
                if (nodeId == pdiskOnlyNodeId) {
                    UNIT_ASSERT_VALUES_EQUAL(vdiskMap.at("VDiskState").GetString(), "OK");
                    UNIT_ASSERT_VALUES_EQUAL(vdiskMap.at("AllocatedSize").GetString(), "100");
                    if (vdiskMap.at("VDiskSlotId").GetUInteger() == 1001) {
                        UNIT_ASSERT(!vdiskMap.at("Replicated").GetBoolean());
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(vdiskMap.at("VDiskState").GetString(), "LocalRecoveryError");
                    UNIT_ASSERT_VALUES_EQUAL(vdiskMap.at("DonorMode").GetBoolean(),
                                             vdiskMap.at("VDiskSlotId").GetUInteger() == 1001);
                }
            }
        }
    }

    Y_UNIT_TEST(NodesPageHasWhiteboardDataDirect) {
        TestNodesWhiteboardData(false);
    }

    Y_UNIT_TEST(NodesPageHasWhiteboardDataOffloaded) {
        TestNodesWhiteboardData(true);
    }

    void CheckNodesStorageFilterCase(TTestActorRuntime& runtime, size_t& vslotsResponses, bool vslotsAvailable,
                                    const TString& query, const std::vector<TNodeId>& expectedNodeIds, bool expectVSlots,
                                    bool storageFilter = false) {
        vslotsResponses = 0;
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/nodes?type=static&sort=NodeId&offload_merge=false"
                << "&use_cache=false&timeout=1000&limit=20&offset=0&with=all" << query << " HTTP/1.1\r\n\r\n", endpoint, {});
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        const TString context = TStringBuilder() << query << ": " << result->Response->Body;
        NJson::TJsonValue json;
        // a rejected request is answered with plain text: show it instead of a bare parse error
        UNIT_ASSERT_C(NJson::ReadJsonTree(result->Response->Body, &json), context);
        UNIT_ASSERT_VALUES_EQUAL_C(vslotsResponses > 0, expectVSlots, context);
        bool hasVSlotsError = false;
        bool hasBscTimeout = false;
        bool hasFilterNotApplied = false;
        bool hasGroupOrSortNotApplied = false;
        for (const auto& problem : json["Problems"].GetArray()) {
            hasVSlotsError |= problem.GetString() == "bsc-storage-slots-no-data";
            hasBscTimeout |= problem.GetString() == "bsc-timeout";
            hasFilterNotApplied |= problem.GetString() == "filter-not-applied";
            hasGroupOrSortNotApplied |= problem.GetString() == "group-not-applied" || problem.GetString() == "sort-not-applied";
        }
        UNIT_ASSERT_VALUES_EQUAL_C(hasVSlotsError, expectVSlots && !vslotsAvailable, context);
        UNIT_ASSERT_VALUES_EQUAL_C(hasBscTimeout, expectVSlots && !vslotsAvailable, context);
        UNIT_ASSERT_VALUES_EQUAL_C(hasFilterNotApplied, storageFilter && !vslotsAvailable, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["TotalNodes"].GetString(), ToString(expectedNodeIds.size()), context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["FoundNodes"].GetString(), ToString(expectedNodeIds.size()), context);
        UNIT_ASSERT_C(!json["NeedFilter"].GetBoolean(), context);
        UNIT_ASSERT_C(!json["NeedSort"].GetBoolean(), context);
        UNIT_ASSERT_C(!hasGroupOrSortNotApplied, context);
        const auto& nodes = json["Nodes"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), expectedNodeIds.size(), context);
        for (size_t i = 0; i < nodes.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(nodes[i]["NodeId"].GetUInteger(), expectedNodeIds[i], context);
        }
    }

    // What the database of the request tells about its storage pools
    enum class ENodesDatabasePools {
        TestPool, // the description lists the only mocked pool
        Empty, // the description is received, but the database has no storage pools of its own
        NoDescription, // the database has no domain description
    };

    // A database that gives no storage pools to filter by: the handler must go on without the pool filter
    // instead of waiting for the pools forever, so the reply is still filtered by type, sorted and limited.
    void CheckNodesDatabaseWithoutPoolsCase(TTestActorRuntime& runtime, const TString& fields,
                                            const std::vector<TNodeId>& nodeIdsDescending, bool page) {
        // a nonzero offset with a limit shorter than the rest: the page is one node from the middle of the sorted list,
        // which checks the order, the offset and the cut by the limit at once
        const std::vector<TNodeId> expectedNodeIds = page
            ? std::vector<TNodeId>(nodeIdsDescending.begin() + 1, nodeIdsDescending.begin() + 2)
            : nodeIdsDescending;
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/nodes?type=static&sort=-NodeId&offload_merge=false"
                << "&use_cache=false&timeout=1000&with=all&database=/Root&direct=1" << fields
                << (page ? "&offset=1&limit=1" : "&offset=0&limit=20") << " HTTP/1.1\r\n\r\n", endpoint, {});
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        const TString context = TStringBuilder() << fields << (page ? " (page)" : "") << ": " << result->Response->Body;
        NJson::TJsonValue json;
        UNIT_ASSERT_C(NJson::ReadJsonTree(result->Response->Body, &json), context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["TotalNodes"].GetString(), ToString(nodeIdsDescending.size()), context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["FoundNodes"].GetString(), ToString(nodeIdsDescending.size()), context);
        // a handler that is still waiting for the pools leaves these flags set and returns the nodes as they are
        UNIT_ASSERT_C(!json["NeedFilter"].GetBoolean(), context);
        UNIT_ASSERT_C(!json["NeedSort"].GetBoolean(), context);
        // the nodes are not limited to the database, and this is the only sign of it
        bool hasFilterNotApplied = false;
        for (const auto& problem : json["Problems"].GetArray()) {
            hasFilterNotApplied |= problem.GetString() == "filter-not-applied";
        }
        UNIT_ASSERT_C(hasFilterNotApplied, context);
        const auto& nodes = json["Nodes"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), expectedNodeIds.size(), context);
        for (size_t i = 0; i < nodes.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(nodes[i]["NodeId"].GetUInteger(), expectedNodeIds[i], context);
        }
    }

    // What BSC does not answer about while the pools of a database are resolved to nodes
    enum class ENodesLostPoolData {
        None,
        Pools,
        PoolsLate, // the answer comes after the timeout of BSC
        Groups,
    };

    // The pools of the database could not be resolved to groups, but the VSlots were received: the pool filter
    // is dropped, and the VSlots still give the disks of a node that does not answer itself.
    void CheckNodesKeepBscVDisksWithoutPoolFilterCase(TTestActorRuntime& runtime, const TString& problem,
                                                      const std::vector<TNodeId>& allNodeIds, TNodeId silentNodeId,
                                                      const std::function<void()>& beforeReply = {}) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/nodes?type=static&sort=NodeId&offload_merge=false"
                // SystemState: a node is known as disconnected by its missing system state
                << "&use_cache=false&timeout=1000&limit=20&offset=0&with=all&fields_required=NodeId,VDisks,SystemState"
                << "&database=/Root&direct=1 HTTP/1.1\r\n\r\n", endpoint, {});
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
        if (beforeReply) {
            beforeReply();
        }
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        const TString context = TStringBuilder() << problem << ": " << result->Response->Body;
        NJson::TJsonValue json;
        UNIT_ASSERT_C(NJson::ReadJsonTree(result->Response->Body, &json), context);
        bool hasProblem = false;
        bool hasVSlotsError = false;
        for (const auto& item : json["Problems"].GetArray()) {
            hasProblem |= item.GetString() == problem;
            hasVSlotsError |= item.GetString() == "bsc-storage-slots-no-data";
        }
        UNIT_ASSERT_C(hasProblem, context);
        UNIT_ASSERT_C(!hasVSlotsError, context);
        // without the pools there is nothing to filter by
        const auto& nodes = json["Nodes"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), allNodeIds.size(), context);
        const NJson::TJsonValue* silentNode = nullptr;
        for (size_t i = 0; i < nodes.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(nodes[i]["NodeId"].GetUInteger(), allNodeIds[i], context);
            if (nodes[i]["NodeId"].GetUInteger() == silentNodeId) {
                silentNode = &nodes[i];
            }
        }
        UNIT_ASSERT_C(silentNode, context);
        // the only source of the disks of this node is the VSlots response
        const auto& vdisks = (*silentNode)["VDisks"].GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(vdisks.size(), 1, context);
        UNIT_ASSERT_VALUES_EQUAL_C(vdisks[0]["VDiskSlotId"].GetUIntegerRobust(), 1000, context);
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
        ENodesDatabasePools databasePools = ENodesDatabasePools::TestPool;
        ENodesLostPoolData lostPoolData = ENodesLostPoolData::None;
        TNodeId silentNodeId = 0; // the whiteboard of this node does not answer
        TActorId poolsRequester; // the handler of the request with the late answer about the pools
        bool poolsRequesterTimeout = false;
        TAutoPtr<IEventHandle> latePoolsReply;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (lostPoolData == ENodesLostPoolData::PoolsLate) {
                if (!poolsRequester && ev->Type == NSysView::TEvSysView::EvGetStoragePoolsRequest) {
                    poolsRequester = ev->Sender;
                } else if (poolsRequester && ev->GetTypeRewrite() == TEvents::TSystem::Wakeup
                        && ev->GetRecipientRewrite() == poolsRequester) {
                    // the first timeout of the handler fails its BSC requests
                    poolsRequesterTimeout = true;
                }
            }
            if (silentNodeId && ev->Cookie == silentNodeId
                    && (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateResponse
                        || ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse
                        || ev->GetTypeRewrite() == TEvWhiteboard::EvPDiskStateResponse)) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetVSlotsResponse) {
                ++vslotsResponses;
                if (!vslotsAvailable) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto* event = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                auto& record = (*event)->Get()->Record;
                record.ClearEntries();
                for (ui32 i = 0; i < 2; ++i) {
                    AddSysViewVDisk(event, runtime.GetNodeId(i), 1, 1000, "READY", "OK");
                    record.MutableEntries(i)->MutableInfo()->SetGroupId(10 + i);
                }
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetStoragePoolsResponse) {
                if (lostPoolData == ENodesLostPoolData::Pools) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                if (lostPoolData == ENodesLostPoolData::PoolsLate) {
                    if (!latePoolsReply) {
                        auto reply = std::make_unique<NSysView::TEvSysView::TEvGetStoragePoolsResponse>();
                        reply->Record.CopyFrom(ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record);
                        latePoolsReply.Reset(new IEventHandle(poolsRequester, ev->Sender, reply.release()));
                    }
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetStoragePoolsResponse>()->Record;
                record.ClearEntries();
                auto* entry = record.AddEntries();
                entry->MutableKey()->SetBoxId(1);
                entry->MutableKey()->SetStoragePoolId(7);
                entry->MutableInfo()->SetName("test-pool");
            } else if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetGroupsResponse) {
                if (lostPoolData == ENodesLostPoolData::Groups) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto& record = ev->Get<NSysView::TEvSysView::TEvGetGroupsResponse>()->Record;
                record.ClearEntries();
                for (ui32 i = 0; i < 2; ++i) {
                    auto* entry = record.AddEntries();
                    entry->MutableKey()->SetGroupId(10 + i);
                    entry->MutableInfo()->SetBoxId(1);
                    entry->MutableInfo()->SetStoragePoolId(7 + i);
                }
            } else if (ev->GetTypeRewrite() == TEvStateStorage::EvBoardInfo) {
                // A request with a database first resolves the endpoints board of the database and is
                // rejected when the board is not available, which it is not for the root in this test.
                using EStatus = TEvStateStorage::TEvBoardInfo::EStatus;
                const auto* info = ev->Get<TEvStateStorage::TEvBoardInfo>();
                if (info->Path == "gpc+/Root" && info->Status != EStatus::Ok) {
                    // the status is a const member: the event is replaced, not changed
                    auto available = NActors::MakeEventUnique<TEvStateStorage::TEvBoardInfo>(EStatus::Ok, info->Path);
                    available->InfoEntries = info->InfoEntries;
                    ev.Reset(IEventHandle::Create(ev->GetRecipientRewrite(), ev->Sender, available.release(),
                        ev->Flags, ev->Cookie));
                }
            } else if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySetResult) {
                auto* event = reinterpret_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr*>(&ev);
                auto& resultSet = (*event)->Get()->Request->ResultSet;
                if (!resultSet.empty() && CanonizePath(resultSet.front().Path) == "/Root") {
                    TSchemeCacheNavigate::TEntry& entry(resultSet.front());
                    if (databasePools == ENodesDatabasePools::NoDescription) {
                        entry.DomainDescription = TIntrusiveConstPtr<TSchemeCacheNavigate::TDomainDescription>();
                    } else {
                        auto description = MakeIntrusive<TSchemeCacheNavigate::TDomainDescription>();
                        if (entry.DomainDescription) {
                            description->Kind = entry.DomainDescription->Kind;
                            description->Description = entry.DomainDescription->Description;
                        }
                        description->Description.ClearStoragePools();
                        if (databasePools == ENodesDatabasePools::TestPool) {
                            // the database owns the only mocked storage pool
                            description->Description.AddStoragePools()->SetName("test-pool");
                        }
                        entry.DomainDescription = description;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        const std::vector<TNodeId> allNodeIds = {firstNodeId, secondNodeId, nodeWithoutVSlotsId};
        const std::vector<TNodeId> selectedNodeIds = {firstNodeId, secondNodeId};
        const std::vector<TNodeId> groupNodeIds = {firstNodeId};
        const std::vector<TNodeId> noNodeIds;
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
                    fields + filter, vslotsAvailable ? groupNodeIds : allNodeIds, true, true);
                CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                    TStringBuilder() << fields << filter << "&node_id=" << firstNodeId << ',' << secondNodeId,
                    vslotsAvailable ? groupNodeIds : selectedNodeIds, true, true);
                // A requested node outside the groups leaves no nodes, which is not the same as no filter.
                CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                    TStringBuilder() << fields << filter << "&node_id=" << secondNodeId,
                    vslotsAvailable ? noNodeIds : std::vector<TNodeId>{secondNodeId}, true, true);
                // A node that does not exist leaves no nodes: nothing is reported as not applied for an empty list.
                CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                    TStringBuilder() << fields << filter << "&node_id=" << (nodeWithoutVSlotsId + 1000),
                    noNodeIds, true, false);
            }
            // The storage nodes of a database are the nodes of its storage pools, whether disks are requested or not:
            // requesting VSlots for the disks must not replace the pool filter of the database.
            // direct=1: the request is not redirected to a node of the database.
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                fields + "&database=/Root&direct=1", vslotsAvailable ? groupNodeIds : allNodeIds, true, true);
            // The same for a requested node that is not a node of the pools of the database.
            CheckNodesStorageFilterCase(runtime, vslotsResponses, vslotsAvailable,
                TStringBuilder() << fields << "&database=/Root&direct=1&node_id=" << secondNodeId,
                vslotsAvailable ? noNodeIds : std::vector<TNodeId>{secondNodeId}, true, true);
        }

        // A database without a description or without storage pools has nothing to filter the nodes by:
        // all static nodes are returned, sorted and paged as requested, with and without disks requested.
        const std::vector<TNodeId> allNodeIdsDescending(allNodeIds.rbegin(), allNodeIds.rend());
        for (const ENodesDatabasePools pools : {ENodesDatabasePools::Empty, ENodesDatabasePools::NoDescription}) {
            databasePools = pools;
            for (const auto& fieldCase : fieldCases) {
                for (const bool page : {false, true}) {
                    CheckNodesDatabaseWithoutPoolsCase(runtime, fieldCase.first, allNodeIdsDescending, page);
                }
            }
        }

        if (vslotsAvailable) {
            // BSC answers about the VSlots, but not about the pools or the groups of the database
            databasePools = ENodesDatabasePools::TestPool;
            silentNodeId = secondNodeId;
            lostPoolData = ENodesLostPoolData::Pools;
            CheckNodesKeepBscVDisksWithoutPoolFilterCase(runtime, "bsc-storage-pools-no-data", allNodeIds, silentNodeId);
            lostPoolData = ENodesLostPoolData::Groups;
            CheckNodesKeepBscVDisksWithoutPoolFilterCase(runtime, "bsc-storage-groups-no-data", allNodeIds, silentNodeId);
            // the answer about the pools comes after the timeout of BSC, while the handler still waits for the silent node
            lostPoolData = ENodesLostPoolData::PoolsLate;
            CheckNodesKeepBscVDisksWithoutPoolFilterCase(runtime, "bsc-storage-pools-no-data", allNodeIds, silentNodeId, [&] {
                TDispatchOptions options;
                options.CustomFinalCondition = [&] {
                    return poolsRequesterTimeout && bool(latePoolsReply);
                };
                runtime.DispatchEvents(options, TDuration::Seconds(10));
                UNIT_ASSERT(poolsRequesterTimeout);
                UNIT_ASSERT(latePoolsReply);
                lostPoolData = ENodesLostPoolData::None;
                runtime.Send(latePoolsReply.Release(), 0, true);
            });
        }
    }

    Y_UNIT_TEST(NodesPageKeepsNodeIdFilterWithStorageDetails) {
        CheckNodesStorageFilter(true);
    }

    Y_UNIT_TEST(NodesPageKeepsNodeIdFilterWhenVSlotsUnavailable) {
        CheckNodesStorageFilter(false);
    }

    void CheckNodesNotAppliedOperations(bool pdisksAvailable) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        size_t pdisksResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSysView::TEvSysView::EvGetPDisksResponse) {
                ++pdisksResponses;
                if (!pdisksAvailable) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetPDisksResponse::TPtr*>(&ev);
                (*x)->Get()->Record.ClearEntries();
                AddSysViewPDisk(x, runtime.GetNodeId(0), 1);
                AddSysViewPDisk(x, runtime.GetNodeId(1), 1);
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (const bool group : {false, true}) {
            pdisksResponses = 0;
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /viewer/json/nodes?type=storage&fields_required=NodeId&offload_merge=false"
                    << "&use_cache=false&timeout=1000&limit=20&offset=0" << (group ? "&group=NodeId" : "&sort=NodeId")
                    << " HTTP/1.1\r\n\r\n", endpoint, {});
            const TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request)));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(result->Response->Body, &json, true);
            const TString context = TStringBuilder() << (group ? "group: " : "sort: ") << NJson::WriteJson(json, false);

            UNIT_ASSERT_C(pdisksResponses > 0, context);
            UNIT_ASSERT_VALUES_EQUAL_C(json["NeedFilter"].GetBoolean(), !pdisksAvailable, context);
            if (pdisksAvailable) {
                UNIT_ASSERT_C(!json["NeedGroup"].GetBoolean(), context);
                UNIT_ASSERT_C(!json["NeedSort"].GetBoolean(), context);
            }
            UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "filter-not-applied"), !pdisksAvailable, context);
            UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "group-not-applied"), json["NeedGroup"].GetBoolean(), context);
            UNIT_ASSERT_VALUES_EQUAL_C(HasProblem(json, "sort-not-applied"), json["NeedSort"].GetBoolean(), context);
            if (!group) {
                const size_t nodes = json["Nodes"].GetArray().size();
                if (pdisksAvailable) {
                    UNIT_ASSERT_VALUES_EQUAL_C(nodes, 2, context);
                } else {
                    UNIT_ASSERT_C(nodes > 2, context);
                }
            }
        }
    }

    Y_UNIT_TEST(NodesPageReportsNotAppliedOperations) {
        CheckNodesNotAppliedOperations(false);
    }

    Y_UNIT_TEST(NodesPageAppliesOperationsWithStorageData) {
        CheckNodesNotAppliedOperations(true);
    }

    void TestNodesCpuSortWithMissingStats(bool offloadMerge) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        THashMap<TActorId, TNodeId> whiteboardNodes;
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            const TNodeId nodeId = runtime.GetNodeId(nodeIndex);
            runtime.RegisterService(MakeViewerID(nodeId), viewerId, nodeIndex);
            const TActorId whiteboardId = runtime.GetLocalServiceId(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), nodeIndex);
            whiteboardNodes.emplace(whiteboardId, nodeId);
        }
        TString missingStatsPool;
        size_t offloadedResponses = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateResponse) {
                const auto itNode = whiteboardNodes.find(ev->Sender);
                if (itNode == whiteboardNodes.end() || ev->Cookie != itNode->second) {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                auto* response = ev->Get<TEvWhiteboard::TEvSystemStateResponse>();
                for (auto& info : *response->Record.MutableSystemStateInfo()) {
                    info.ClearCoresUsed();
                    info.ClearCoresTotal();
                    info.ClearPoolStats();
                    if (itNode->second == runtime.GetNodeId(0)) {
                        if (!missingStatsPool.empty()) {
                            auto* pool = info.AddPoolStats();
                            pool->SetName(missingStatsPool);
                            pool->SetUsage(0.5);
                            pool->SetThreads(missingStatsPool == "IO" ? 2 : 0);
                        }
                    } else if (itNode->second == runtime.GetNodeId(1)) {
                        info.SetCoresUsed(1);
                        info.SetCoresTotal(4);
                    } else {
                        auto* pool = info.AddPoolStats();
                        pool->SetName("System");
                        pool->SetUsage(0.375);
                        pool->SetThreads(2);
                        pool->SetLimit(4);
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse
                    && ev->Get<TEvViewer::TEvViewerResponse>()->Record.Response_case() == NKikimrViewer::TEvViewerResponse::ResponseCase::kSystemResponse) {
                ++offloadedResponses;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto makeRequest = [&](const TString& sort) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET /viewer/json/nodes?type=static&fields_required=NodeId,CPU"
                    << "&offload_merge=" << (offloadMerge ? "true" : "false")
                    << "&offload_merge_attempts=1&timeout=1000&sort=" << sort << " HTTP/1.1\r\n\r\n", endpoint, {});
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(result->Response->Body, &json, true);
            return json;
        };

        for (const TString& pool : {TString(), TString("System"), TString("IO")}) {
            missingStatsPool = pool;
            // Check the value before CPU sorting: an invalid comparator need not crash on every input.
            for (const TString& sort : {TString("NodeId"), TString("CPU"), TString("-CPU")}) {
                const size_t responsesBefore = offloadedResponses;
                const auto json = makeRequest(sort);
                UNIT_ASSERT_VALUES_EQUAL(offloadedResponses > responsesBefore, offloadMerge);
                const auto& nodes = json["Nodes"].GetArray();
                UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), 3, NJson::WriteJson(json, false));
                UNIT_ASSERT(!json["NeedSort"].GetBoolean());
                for (size_t i = 0; i < nodes.size(); ++i) {
                    const size_t nodeIndex = sort == "-CPU" ? 2 - i : i;
                    UNIT_ASSERT_VALUES_EQUAL(nodes[i]["NodeId"].GetUInteger(), runtime.GetNodeId(nodeIndex));
                    if (nodeIndex == 0) {
                        UNIT_ASSERT_C(!nodes[i].Has("CpuUsage"), NJson::WriteJson(json, false));
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(nodes[i]["CpuUsage"].GetDouble(), nodeIndex == 1 ? 0.25 : 0.75);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(NodesPageCpuSortWithMissingStatsDirect) {
        TestNodesCpuSortWithMissingStats(false);
    }

    Y_UNIT_TEST(NodesPageCpuSortWithMissingStatsOffloaded) {
        TestNodesCpuSortWithMissingStats(true);
    }

    void TestNodesAliveFilter(bool offloadMerge) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        THashMap<TActorId, TNodeId> whiteboardNodes;
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            const TNodeId nodeId = runtime.GetNodeId(nodeIndex);
            runtime.RegisterService(MakeViewerID(nodeId), viewerId, nodeIndex);
            const TActorId whiteboardId = runtime.GetLocalServiceId(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), nodeIndex);
            whiteboardNodes.emplace(whiteboardId, nodeId);
        }
        const TNodeId disconnectedNodeId = runtime.GetNodeId(1);
        bool disconnected = true;
        bool disconnectAll = false;
        EFlag otherConnectedNodeState = EFlag::Red;
        size_t offloadedResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateResponse) {
                const auto itNode = whiteboardNodes.find(ev->Sender);
                if (itNode == whiteboardNodes.end() || ev->Cookie != itNode->second) {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                if (disconnectAll || (disconnected && ev->Cookie == disconnectedNodeId)) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                auto* response = ev->Get<TEvWhiteboard::TEvSystemStateResponse>();
                for (auto& info : *response->Record.MutableSystemStateInfo()) {
                    info.SetSystemState(ev->Cookie == runtime.GetNodeId(0) ? EFlag::Yellow : otherConnectedNodeState);
                }
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse) {
                ++offloadedResponses;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto requestPage = [&](const TString& path) {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                TStringBuilder() << "GET " << path << " HTTP/1.1\r\n\r\n", endpoint, {});
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(result->Response->Body, &json, true);
            return json;
        };
        auto makeRequest = [&](const TString& query, const TString& fields = "NodeId") {
            return requestPage(TStringBuilder() << "/viewer/json/nodes?type=static&fields_required=" << fields
                << "&offload_merge=" << (offloadMerge ? "true" : "false") << "&offload_merge_attempts=1&timeout=1000&enums=true" << query);
        };
        auto assertCounts = [](const NJson::TJsonValue& json, size_t total, size_t found) {
            UNIT_ASSERT_VALUES_EQUAL_C(json["TotalNodes"].GetString(), ToString(total), NJson::WriteJson(json, false));
            UNIT_ASSERT_VALUES_EQUAL_C(json["FoundNodes"].GetString(), ToString(found), NJson::WriteJson(json, false));
            UNIT_ASSERT_C(!json["NeedFilter"].GetBoolean(), NJson::WriteJson(json, false));
        };

        const auto capabilities = requestPage("/viewer/capabilities");
        UNIT_ASSERT_VALUES_EQUAL(capabilities["Capabilities"]["/viewer/nodes/alive"].GetInteger(), 1);

        for (const TString& query : {TString(""), TString("&alive=false")}) {
            const auto json = makeRequest(query + "&sort=NodeId", "NodeId,SystemState");
            assertCounts(json, 3, 3);
            UNIT_ASSERT_VALUES_EQUAL(json["Nodes"].GetArray().size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(json["Nodes"][1]["NodeId"].GetUInteger(), disconnectedNodeId);
            UNIT_ASSERT(json["Nodes"][1]["Disconnected"].GetBoolean());
            UNIT_ASSERT_C(json["Nodes"][1]["ResponseTimeout"].GetBoolean(), NJson::WriteJson(json, false));
            UNIT_ASSERT_C(!json["Nodes"][0].Has("ResponseTimeout"), NJson::WriteJson(json, false));
            UNIT_ASSERT_C(!json["Nodes"][2].Has("ResponseTimeout"), NJson::WriteJson(json, false));
        }

        const auto minimal = makeRequest("&alive=true&sort=NodeId");
        assertCounts(minimal, 3, 2);
        UNIT_ASSERT_VALUES_EQUAL(minimal["Nodes"].GetArray().size(), 2);
        for (const auto& node : minimal["Nodes"].GetArray()) {
            UNIT_ASSERT(!node.Has("SystemState"));
        }

        const auto defaults = makeRequest("&alive=true", "");
        assertCounts(defaults, 3, 2);
        for (const auto& node : defaults["Nodes"].GetArray()) {
            UNIT_ASSERT(node.Has("SystemState"));
        }

        const auto alive = makeRequest("&alive=true&sort=NodeId", "NodeId,SystemState");
        assertCounts(alive, 3, 2);
        UNIT_ASSERT_VALUES_EQUAL(alive["Nodes"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(alive["Nodes"][0]["NodeId"].GetUInteger(), runtime.GetNodeId(0));
        UNIT_ASSERT_VALUES_EQUAL(alive["Nodes"][1]["NodeId"].GetUInteger(), runtime.GetNodeId(2));
        UNIT_ASSERT_VALUES_EQUAL(alive["Nodes"][0]["SystemState"]["SystemState"].GetString(), "Yellow");
        UNIT_ASSERT_VALUES_EQUAL(alive["Nodes"][1]["SystemState"]["SystemState"].GetString(), "Red");

        const auto page = makeRequest("&alive=true&sort=NodeId&offset=1&limit=1");
        assertCounts(page, 3, 2);
        UNIT_ASSERT_VALUES_EQUAL(page["Nodes"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(page["Nodes"][0]["NodeId"].GetUInteger(), runtime.GetNodeId(2));

        const auto emptyPage = makeRequest("&alive=true&sort=NodeId&offset=2&limit=1");
        assertCounts(emptyPage, 3, 2);
        UNIT_ASSERT(emptyPage["Nodes"].GetArray().empty());

        const auto grouped = makeRequest("&alive=true&group=SystemState");
        assertCounts(grouped, 3, 2);
        UNIT_ASSERT_VALUES_EQUAL(grouped["NodeGroups"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(grouped["NodeGroups"][0]["GroupName"].GetString(), "Red");
        UNIT_ASSERT_VALUES_EQUAL(grouped["NodeGroups"][1]["GroupName"].GetString(), "Yellow");
        for (const auto& group : grouped["NodeGroups"].GetArray()) {
            UNIT_ASSERT_VALUES_EQUAL(group["NodeCount"].GetString(), "1");
        }

        otherConnectedNodeState = EFlag::Green;
        const auto problems = makeRequest("&alive=true&problems_only=true");
        assertCounts(problems, 3, 1);
        UNIT_ASSERT_VALUES_EQUAL(problems["Nodes"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(problems["Nodes"][0]["NodeId"].GetUInteger(), runtime.GetNodeId(0));
        otherConnectedNodeState = EFlag::Red;

        const auto selected = makeRequest(TStringBuilder() << "&alive=true&node_id=" << disconnectedNodeId);
        assertCounts(selected, 1, 0);
        UNIT_ASSERT(selected["Nodes"].GetArray().empty());

        disconnected = false;
        const auto recovered = makeRequest("&alive=true&sort=NodeId");
        assertCounts(recovered, 3, 3);
        UNIT_ASSERT_VALUES_EQUAL(recovered["Nodes"].GetArray().size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(recovered["Nodes"][1]["NodeId"].GetUInteger(), disconnectedNodeId);
        UNIT_ASSERT(!recovered["Nodes"][1]["Disconnected"].GetBoolean());
        UNIT_ASSERT(!recovered["Nodes"][1].Has("ResponseTimeout"));

        disconnectAll = true;
        const auto empty = makeRequest("&alive=true&group=SystemState");
        assertCounts(empty, 3, 0);
        UNIT_ASSERT(empty["NodeGroups"].GetArray().empty());
        UNIT_ASSERT_VALUES_EQUAL(offloadedResponses > 0, offloadMerge);
    }

    Y_UNIT_TEST(NodesPageAliveFilterDirect) {
        TestNodesAliveFilter(false);
    }

    Y_UNIT_TEST(NodesPageAliveFilterOffloaded) {
        TestNodesAliveFilter(true);
    }

    Y_UNIT_TEST(NodesPageReportsTimeoutOfOffloadedBatch) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        bool dropOffloadedResponses = true;
        size_t droppedResponses = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                // one data center, so all the nodes get into one batch with one proxy
                SetNodesLocation(reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev), "dc-1");
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse
                    && ev->Get<TEvViewer::TEvViewerResponse>()->Record.Response_case() == NKikimrViewer::TEvViewerResponse::ResponseCase::kSystemResponse) {
                if (dropOffloadedResponses) {
                    ++droppedResponses;
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto makeRequest = [&]() {
            auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
            NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
                "GET /viewer/json/nodes?type=static&fields_required=NodeId,SystemState&sort=NodeId"
                "&offload_merge=true&offload_merge_attempts=1&timeout=1000&enums=true HTTP/1.1\r\n\r\n", endpoint, {});
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
            NJson::TJsonValue json;
            NJson::ReadJsonTree(result->Response->Body, &json, true);
            return json;
        };

        {
            const auto json = makeRequest();
            const TString context = NJson::WriteJson(json, false);
            UNIT_ASSERT_C(droppedResponses > 0, context);
            UNIT_ASSERT_C(HasProblem(json, "wb-incomplete"), context);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Nodes"].GetArray().size(), 3, context);
            size_t disconnectedNodes = 0;
            for (const auto& node : json["Nodes"].GetArray()) {
                UNIT_ASSERT_C(node["ResponseTimeout"].GetBoolean(), context);
                disconnectedNodes += node["Disconnected"].GetBoolean() ? 1 : 0;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(disconnectedNodes, 1, context);
        }

        dropOffloadedResponses = false;
        {
            const auto json = makeRequest();
            const TString context = NJson::WriteJson(json, false);
            UNIT_ASSERT_VALUES_EQUAL_C(json["Nodes"].GetArray().size(), 3, context);
            for (const auto& node : json["Nodes"].GetArray()) {
                UNIT_ASSERT_C(!node.Has("ResponseTimeout"), context);
                UNIT_ASSERT_C(!node["Disconnected"].GetBoolean(), context);
            }
        }
    }

    Y_UNIT_TEST(NodesPageReportsTimeoutFromEmptyProxyReply) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        size_t droppedSystemStates = 0;
        size_t tabletProxyReplies = 0;
        size_t emptyProxyReplies = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                // one data center, so all the nodes get into one batch with one proxy
                SetNodesLocation(reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev), "dc-1");
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateResponse) {
                ++droppedSystemStates;
                return TTestActorRuntime::EEventAction::DROP;
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse) {
                switch (ev->Get<TEvViewer::TEvViewerResponse>()->Record.Response_case()) {
                    case NKikimrViewer::TEvViewerResponse::ResponseCase::kTabletResponse:
                        ++tabletProxyReplies;
                        break;
                    case NKikimrViewer::TEvViewerResponse::ResponseCase::RESPONSE_NOT_SET:
                        ++emptyProxyReplies;
                        break;
                    default:
                        break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,SystemState,Tablets&sort=NodeId"
            "&offload_merge=true&offload_merge_attempts=1&timeout=1000&enums=true HTTP/1.1\r\n\r\n", endpoint, {});
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const TString context = NJson::WriteJson(json, false);

        UNIT_ASSERT_C(droppedSystemStates > 0, context);
        UNIT_ASSERT_C(tabletProxyReplies > 0, context);
        UNIT_ASSERT_C(emptyProxyReplies > 0, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["Nodes"].GetArray().size(), 3, context);
        size_t disconnectedNodes = 0;
        for (const auto& node : json["Nodes"].GetArray()) {
            UNIT_ASSERT_C(node["ResponseTimeout"].GetBoolean(), context);
            disconnectedNodes += node["Disconnected"].GetBoolean() ? 1 : 0;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(disconnectedNodes, 1, context);
    }

    Y_UNIT_TEST(NodesPageIgnoresTimeoutOfOtherProxyRequests) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        size_t droppedTabletStates = 0;
        size_t strippedSystemProxyReplies = 0;
        size_t emptyProxyReplies = 0;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                // one data center, so all the nodes get into one batch with one proxy
                SetNodesLocation(reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev), "dc-1");
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvTabletStateResponse) {
                ++droppedTabletStates;
                return TTestActorRuntime::EEventAction::DROP;
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse) {
                auto& record = ev->Get<TEvViewer::TEvViewerResponse>()->Record;
                switch (record.Response_case()) {
                    case NKikimrViewer::TEvViewerResponse::ResponseCase::kSystemResponse:
                        record.MutableSystemResponse()->ClearSystemStateInfo();
                        record.ClearLocationResponded();
                        record.ClearLocationTimedOut();
                        ++strippedSystemProxyReplies;
                        break;
                    case NKikimrViewer::TEvViewerResponse::ResponseCase::RESPONSE_NOT_SET:
                        ++emptyProxyReplies;
                        break;
                    default:
                        break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,SystemState,Tablets&sort=NodeId"
            "&offload_merge=true&offload_merge_attempts=1&timeout=1000&enums=true HTTP/1.1\r\n\r\n", endpoint, {});
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const TString context = NJson::WriteJson(json, false);

        UNIT_ASSERT_C(droppedTabletStates > 0, context);
        UNIT_ASSERT_C(strippedSystemProxyReplies > 0, context);
        UNIT_ASSERT_C(emptyProxyReplies > 0, context);
        UNIT_ASSERT_VALUES_EQUAL_C(json["Nodes"].GetArray().size(), 3, context);
        for (const auto& node : json["Nodes"].GetArray()) {
            UNIT_ASSERT_C(!node.Has("ResponseTimeout"), context);
        }
    }

    void CheckNodesTimeoutFromEmptyProxyReplies(bool tabletReplyFirst) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort())
                .SetNodeCount(3)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();
        // TServer registers viewers by node index; offload requests address them by node ID.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const TActorId viewerId = runtime.GetLocalServiceId(MakeViewerID(nodeIndex), nodeIndex);
            runtime.RegisterService(MakeViewerID(runtime.GetNodeId(nodeIndex)), viewerId, nodeIndex);
        }
        bool holdEmptyReplies = true;
        size_t diskProxyReplies = 0;
        bool emptyReplyBeforeDiskReply = false;
        TAutoPtr<IEventHandle> emptySystemReply;
        TAutoPtr<IEventHandle> emptyTabletReply;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                // one data center, so all the nodes get into one batch with one proxy
                SetNodesLocation(reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev), "dc-1");
            } else if (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateResponse
                    || ev->GetTypeRewrite() == TEvWhiteboard::EvTabletStateResponse) {
                return TTestActorRuntime::EEventAction::DROP;
            } else if (ev->GetTypeRewrite() == TEvViewer::EvViewerResponse) {
                const auto& record = ev->Get<TEvViewer::TEvViewerResponse>()->Record;
                if (record.Response_case() == NKikimrViewer::TEvViewerResponse::ResponseCase::kPDiskResponse) {
                    ++diskProxyReplies;
                } else if (holdEmptyReplies
                        && record.Response_case() == NKikimrViewer::TEvViewerResponse::ResponseCase::RESPONSE_NOT_SET) {
                    TAutoPtr<IEventHandle>* held = nullptr;
                    if (record.GetAnsweredRequest() == static_cast<ui32>(NKikimrViewer::TEvViewerRequest::kSystemRequest)) {
                        held = &emptySystemReply;
                    } else if (record.GetAnsweredRequest() == static_cast<ui32>(NKikimrViewer::TEvViewerRequest::kTabletRequest)) {
                        held = &emptyTabletReply;
                    }
                    if (held && !*held) {
                        emptyReplyBeforeDiskReply |= diskProxyReplies == 0;
                        held->Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,SystemState,Tablets,PDisks&sort=NodeId"
            "&offload_merge=true&offload_merge_attempts=1&timeout=1000&enums=true HTTP/1.1\r\n\r\n", endpoint, {});
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));

        // the proxy gives up at half of the timeout of the request, long before the handler does
        TDispatchOptions options;
        options.CustomFinalCondition = [&]() {
            return bool(emptySystemReply) && bool(emptyTabletReply);
        };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_C(emptySystemReply && emptyTabletReply, "the proxy must answer both requests without a payload");
        UNIT_ASSERT(diskProxyReplies > 0);
        UNIT_ASSERT(!emptyReplyBeforeDiskReply);

        holdEmptyReplies = false;
        const ui32 handlerNodeIndex = 0;
        if (tabletReplyFirst) {
            runtime.Send(emptyTabletReply.Release(), handlerNodeIndex, true);
            runtime.Send(emptySystemReply.Release(), handlerNodeIndex, true);
        } else {
            runtime.Send(emptySystemReply.Release(), handlerNodeIndex, true);
            runtime.Send(emptyTabletReply.Release(), handlerNodeIndex, true);
        }

        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);
        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        const TString context = NJson::WriteJson(json, false);

        UNIT_ASSERT_VALUES_EQUAL_C(json["Nodes"].GetArray().size(), 3, context);
        for (const auto& node : json["Nodes"].GetArray()) {
            UNIT_ASSERT_C(node["ResponseTimeout"].GetBoolean(), context);
        }
    }

    Y_UNIT_TEST(NodesPageReportsTimeoutWhenEmptySystemProxyReplyIsFirst) {
        CheckNodesTimeoutFromEmptyProxyReplies(false);
    }

    Y_UNIT_TEST(NodesPageReportsTimeoutWhenEmptyTabletProxyReplyIsFirst) {
        CheckNodesTimeoutFromEmptyProxyReplies(true);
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,PDisks,SystemState,Memory&storage=true&limit=2&offset=0"
            "&offload_merge=true&offload_merge_attempts=1&dump_original_node_batches=true&timeout=10 HTTP/1.1\r\n\r\n",
            endpoint,
            {});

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
                    auto* info = (*x)->Get()->Record.MutableEntries(1)->MutableInfo();
                    info->SetDecommitStatus("DECOMMIT_PENDING");
                    info->SetMaintenanceStatus("NO_NEW_VDISKS");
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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);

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
        const auto& pdisk = disconnectedNodeMap.at("PDisks").GetArray()[0].GetMap();
        UNIT_ASSERT_VALUES_EQUAL(pdisk.at("Status").GetString(), "ACTIVE");
        UNIT_ASSERT_VALUES_EQUAL(pdisk.at("DecommitStatus").GetString(), "DECOMMIT_PENDING");
        UNIT_ASSERT_VALUES_EQUAL(pdisk.at("MaintenanceStatus").GetString(), "NO_NEW_VDISKS");
        AssertHasWhiteboardData(disconnectedNodeMap.at("PDisks").GetArray()[0], false);
    }

    Y_UNIT_TEST(NodesPageNoLocalRecoveryErrorForDisconnectedNode)
    {
        // A disconnected node (e.g. a whole datacenter taken offline during a failover
        // drill) has BSC StatusV2=ERROR forced on every VSlot. RemapDisks must NOT
        // fabricate a LocalRecoveryError for such a merely-unreachable disk: it must
        // leave VDiskState unset so the disk renders as unavailable/unknown (grey).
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
        size_t vslotsSysViewResponses = 0;
        size_t droppedSystemStateResponses = 0;
        size_t vdiskStateResponses = 0;

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,VDisks,SystemState&storage=true&limit=2&offset=0"
            "&offload_merge=true&offload_merge_attempts=1&dump_original_node_batches=true&timeout=10 HTTP/1.1\r\n\r\n",
            endpoint,
            {});

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    SetNodesLocation(x, "dc-1");
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    ++vslotsSysViewResponses;
                    (*x)->Get()->Record.ClearEntries();
                    // Connected node: healthy, freshly reporting.
                    AddSysViewVDisk(x, runtime.GetNodeId(0), 1, 1000, "READY", "OK");
                    // Disconnected node: BSC forced StatusV2=ERROR, no fresh self-reported
                    // State (the disk was healthy before the DC dropped).
                    AddSysViewVDisk(x, runtime.GetNodeId(1), 1, 1000, "ERROR");
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvSystemStateResponse::TPtr*>(&ev);
                    if ((*x)->Cookie == disconnectedNodeId) {
                        ++droppedSystemStateResponses;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    ++vdiskStateResponses;
                    // Force the disconnected node's VDisks to come from sysview (RemapDisks):
                    // clearing the whiteboard VDisk info keeps node->VDisks empty so the
                    // RemapDisks VDisks.empty() gate holds.
                    (*x)->Get()->Record.ClearVDiskStateInfo();
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);

        const auto& nodes = json.GetMap().at("Nodes").GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(nodes.size(), 2, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(vslotsSysViewResponses, 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_VALUES_EQUAL_C(droppedSystemStateResponses, 1, NJson::WriteJson(json, false));
        UNIT_ASSERT_C(vdiskStateResponses >= 1, NJson::WriteJson(json, false));

        const NJson::TJsonValue* disconnectedNode = nullptr;
        for (const auto& node : nodes) {
            if (node.GetMap().at("NodeId").GetUInteger() == disconnectedNodeId) {
                disconnectedNode = &node;
                break;
            }
        }
        UNIT_ASSERT_C(disconnectedNode, NJson::WriteJson(json, false));
        const auto& disconnectedNodeMap = disconnectedNode->GetMap();
        UNIT_ASSERT_C(disconnectedNodeMap.at("Disconnected").GetBoolean(), NJson::WriteJson(*disconnectedNode, false));
        // RemapDisks must have populated VDisks from sysview (whiteboard was cleared).
        UNIT_ASSERT_C(disconnectedNodeMap.contains("VDisks"), NJson::WriteJson(*disconnectedNode, false));
        const auto& vdisks = disconnectedNodeMap.at("VDisks").GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(vdisks.size(), 1, NJson::WriteJson(*disconnectedNode, false));
        const auto& vdiskMap = vdisks[0].GetMap();
        // Prove the entry came through RemapDisks (sysview-derived slot id present).
        UNIT_ASSERT_C(vdiskMap.contains("VDiskSlotId"), NJson::WriteJson(vdisks[0], false));
        // Core assertion: a merely-unreachable disk must carry NO VDiskState at all
        // (and specifically not the fabricated LocalRecoveryError). Fails on current
        // code (VDiskState=="LocalRecoveryError"); passes after the fix.
        UNIT_ASSERT_C(!vdiskMap.contains("VDiskState"), NJson::WriteJson(vdisks[0], false));
        AssertHasWhiteboardData(vdisks[0], false);
    }

    Y_UNIT_TEST(NodesPageKeepsRealVDiskErrorForDisconnectedNode)
    {
        // No-regression guard: if the VDisk itself last reported a genuine hard failure
        // (sysview State=LocalRecoveryError), RemapDisks must still surface it even though
        // the node is disconnected and StatusV2=ERROR.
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/json/nodes?type=static&fields_required=NodeId,VDisks,SystemState&storage=true&limit=2&offset=0"
            "&offload_merge=true&offload_merge_attempts=1&dump_original_node_batches=true&timeout=10 HTTP/1.1\r\n\r\n",
            endpoint,
            {});

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvInterconnect::EvNodesInfo: {
                    auto* x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                    SetNodesLocation(x, "dc-1");
                    break;
                }
                case NSysView::TEvSysView::EvGetVSlotsResponse: {
                    auto* x = reinterpret_cast<NSysView::TEvSysView::TEvGetVSlotsResponse::TPtr*>(&ev);
                    (*x)->Get()->Record.ClearEntries();
                    AddSysViewVDisk(x, runtime.GetNodeId(0), 1, 1000, "READY", "OK");
                    // Genuine local-recovery failure that the VDisk itself reported.
                    AddSysViewVDisk(x, runtime.GetNodeId(1), 1, 1000, "ERROR", "LocalRecoveryError");
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvSystemStateResponse::TPtr*>(&ev);
                    if ((*x)->Cookie == disconnectedNodeId) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;
                }
                case TEvWhiteboard::EvVDiskStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvVDiskStateResponse::TPtr*>(&ev);
                    (*x)->Get()->Record.ClearVDiskStateInfo();
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);

        const auto& nodes = json.GetMap().at("Nodes").GetArray();
        const NJson::TJsonValue* disconnectedNode = nullptr;
        for (const auto& node : nodes) {
            if (node.GetMap().at("NodeId").GetUInteger() == disconnectedNodeId) {
                disconnectedNode = &node;
                break;
            }
        }
        UNIT_ASSERT_C(disconnectedNode, NJson::WriteJson(json, false));
        const auto& disconnectedNodeMap = disconnectedNode->GetMap();
        UNIT_ASSERT_C(disconnectedNodeMap.contains("VDisks"), NJson::WriteJson(*disconnectedNode, false));
        const auto& vdisks = disconnectedNodeMap.at("VDisks").GetArray();
        UNIT_ASSERT_VALUES_EQUAL_C(vdisks.size(), 1, NJson::WriteJson(*disconnectedNode, false));
        const auto& vdiskMap = vdisks[0].GetMap();
        UNIT_ASSERT_C(vdiskMap.contains("VDiskState"), NJson::WriteJson(vdisks[0], false));
        UNIT_ASSERT_VALUES_EQUAL_C(vdiskMap.at("VDiskState").GetString(), "LocalRecoveryError", NJson::WriteJson(vdisks[0], false));
    }

    NJson::TJsonValue GetTabletInfo(TTestActorRuntime& runtime, const TActorId& sender) {
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            "GET /viewer/tabletinfo?enums=true&direct=1 HTTP/1.1\r\n\r\n", endpoint, {});

        TAutoPtr<IEventHandle> handle;
        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        auto* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        NJson::TJsonValue json;
        NJson::ReadJsonTree(result->Response->Body, &json, true);
        return json;
    }

    std::optional<NJson::TJsonValue> FindTabletInfo(const NJson::TJsonValue& json, ui64 tabletId) {
        const NJson::TJsonValue* tablets = nullptr;
        if (!json.GetValuePointer("TabletStateInfo", &tablets) || !tablets->IsArray()) {
            return std::nullopt;
        }
        for (const auto& tablet : tablets->GetArray()) {
            if (tablet["TabletId"].GetStringRobust() == ToString(tabletId)) {
                return tablet;
            }
        }
        return std::nullopt;
    }

    NJson::TJsonValue WaitTabletInfoActive(TTestActorRuntime& runtime, const TActorId& sender, ui64 tabletId) {
        NJson::TJsonValue json;
        for (int i = 0; i < 60; ++i) {
            json = GetTabletInfo(runtime, sender);
            auto tablet = FindTabletInfo(json, tabletId);
            if (tablet && (*tablet)["State"].GetStringRobust() == "Active") {
                return *tablet;
            }
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Tablet " << tabletId << " never became active: " << NJson::WriteJson(json, false));
        return {};
    }

    void RunOutdatedBootAttempt(TTestActorRuntime& runtime, ui64 tabletId) {
        auto launcher = runtime.AllocateEdgeActor(0);
        auto setup = MakeIntrusive<TTabletSetupInfo>(&CreateSimpleTablet,
            TMailboxType::Simple, ui32(0), TMailboxType::Simple, ui32(0));

        runtime.Register(CreateTablet(launcher,
                CreateTestTabletInfo(tabletId, TTabletTypes::Hive),
                setup.Get(), /* suggestedGeneration */ 1),
            0);

        auto dead = runtime.GrabEdgeEvent<TEvTablet::TEvTabletDead>(launcher);
        UNIT_ASSERT_VALUES_EQUAL(dead->Get()->TabletID, tabletId);
        UNIT_ASSERT_VALUES_EQUAL(dead->Get()->Reason, TEvTablet::TEvTabletDead::ReasonBootSuggestOutdated);

        // wait for whiteboard update
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }

    Y_UNIT_TEST(TestTabletInfoAfterOutdatedBoot)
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

        ui64 tabletId = runtime.GetAppData().DomainsInfo->GetHive();
        auto running = WaitTabletInfoActive(runtime, sender, tabletId);

        RunOutdatedBootAttempt(runtime, tabletId);

        auto current = FindTabletInfo(GetTabletInfo(runtime, sender), tabletId);
        UNIT_ASSERT(current);
        UNIT_ASSERT_VALUES_EQUAL_C((*current)["State"].GetStringRobust(), "Active",
            NJson::WriteJson(*current, false));
        UNIT_ASSERT_VALUES_EQUAL_C((*current)["Generation"].GetStringRobust(),
            running["Generation"].GetStringRobust(), NJson::WriteJson(*current, false));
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest("GET /viewer/json/nodes?database=/Root/serverless&direct=1&fields_required=SystemState HTTP/1.1\r\n\r\n", endpoint, {});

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
                        NActorsInterconnect::TNodeLocation location;
                        location.SetBridgePileName("pile0");
                        location.SetDataCenter("az-2");
                        location.SetRack("eu-north1-c-13ct2");
                        location.SetUnit("1");
                        nodeInfo.Location = TNodeLocation(location);
                    }
                    auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
                        IEventHandle::Create((*x)->Recipient, (*x)->Sender, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes))
                    );
                    x->Swap(newEv);
                    break;
                }
                case TEvWhiteboard::EvSystemStateResponse: {
                    auto* x = reinterpret_cast<TEvWhiteboard::TEvSystemStateResponse::TPtr*>(&ev);
                    for (auto& systemStateInfo : *(*x)->Get()->Record.MutableSystemStateInfo()) {
                        systemStateInfo.MutableLocation()->ClearBridgePileName();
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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        Ctest << "result: " << result->Response->Body << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(result->Response->Body, &json, true);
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
        UNIT_ASSERT_VALUES_EQUAL(location.at("BridgePileName").GetStringSafe(), "pile0");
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest("GET /viewer/json/nodes?database=/Root/shared&direct=1 HTTP/1.1\r\n\r\n", endpoint, {});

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        Ctest << "result: " << result->Response->Body << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(result->Response->Body, &json, true);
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

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest("GET /viewer/json/nodes?database=/Root/serverless&direct=1&path=/Root/serverless/users&tablets=true HTTP/1.1\r\n\r\n", endpoint, {});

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request), 0));
        NHttp::TEvHttpProxy::TEvHttpOutgoingResponse* result = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(handle);

        Ctest << "result: " << result->Response->Body << Endl;
        NJson::TJsonValue json;
        try {
            NJson::ReadJsonTree(result->Response->Body, &json, true);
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
        auto request = THolder(NActors::NewEvent<NMon::TEvHttpInfo>(monReq));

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

        runtime.Send(IEventHandle::Create(NKikimr::NViewer::MakeViewerID(0), sender, request.Release(), 0));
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
        GrantRead(client);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericWrite);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);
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

        GrantRead(client);

        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericWrite);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);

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

        GrantRead(client);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericWrite);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);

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

        GrantRead(client);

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

    Y_UNIT_TEST(AutocompleteRequiresDescribeSchema) {
        TPortManager tp;
        const ui16 grpcPort = tp.GetPort(2135);
        const ui16 monPort = tp.GetPort(8765);
        auto settings = TServerSettings(tp.GetPort(2134));
        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetUseSectorMap(true)
                .SetMonitoringPortOffset(monPort, true);
        settings.FeatureFlags.SetEnableExtraSidsControlForHttpViewer(true);
        settings.FeatureFlags.SetEnableDatabaseAccessCheckForHttpMonitoring(true);
        auto& securityConfig = *settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        securityConfig.SetEnforceUserTokenCheckRequirement(true);
        securityConfig.AddDatabaseAllowedSIDs("username");
        settings.CreateTicketParser = CreateFakeTicketParser;

        TServer server(settings);
        server.EnableGRpc(grpcPort);
        TClient client(settings);
        client.InitRootScheme();
        CreateUser(client);
        client.TestGrantConnect("username");

        // Database resolution requires DescribeSchema on /Root. Do not inherit it so that
        // autocomplete reaches its own access check for /Root/dir without access to that path.
        NACLib::TDiffACL rootAccess;
        rootAccess.AddAccess(
            NACLib::EAccessType::Allow,
            NACLib::DescribeSchema,
            "username",
            NACLib::EInheritanceType::InheritNone);
        client.TestModifyACL("/", "Root", rootAccess.SerializeAsString());
        client.TestMkDir("/Root", "dir");
        client.TestMkDir("/Root/dir", "dir2");

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);

        TKeepAliveHttpClient::THeaders headers;
        headers["Authorization"] = VALID_TOKEN;
        const auto requestAutocomplete = [&] {
            TStringStream responseStream;
            const auto statusCode = httpClient.DoGet(
                "/viewer/autocomplete?database=%2FRoot&prefix=dir%2F",
                &responseStream,
                headers);
            const TString response = responseStream.ReadAll();
            UNIT_ASSERT_VALUES_EQUAL_C(statusCode, HTTP_OK, response);

            NJson::TJsonValue json;
            NJson::ReadJsonTree(response, &json, /* throwOnError = */ true);
            return std::pair(std::move(json), response);
        };

        auto [denied, deniedResponse] = requestAutocomplete();
        UNIT_ASSERT_C(!denied["Success"].GetBoolean(), deniedResponse);
        UNIT_ASSERT_C(!denied.Has("Result") || !denied["Result"].Has("Entities"), deniedResponse);

        NACLib::TDiffACL grant;
        grant.AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, "username");
        client.TestModifyACL("/Root", "dir", grant.SerializeAsString());

        auto [allowed, allowedResponse] = requestAutocomplete();
        UNIT_ASSERT_C(allowed["Success"].GetBoolean(), allowedResponse);
        UNIT_ASSERT_VALUES_EQUAL_C(allowed["Result"]["Total"].GetUInteger(), 1, allowedResponse);
        UNIT_ASSERT_VALUES_EQUAL_C(
            allowed["Result"]["Entities"][0]["Name"].GetString(),
            "dir2",
            allowedResponse);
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

    Y_UNIT_TEST(LongQueryFetchesPagesThroughProxy) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134));
        const ui16 grpcPort = tp.GetPort(2135);
        const ui16 monPort = tp.GetPort(8765);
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
        GrantRead(client);

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        const auto response = PostQuery(httpClient, {
            .Query = R"(
                $rows = ListMap(ListFromRange(0, 1001), ($value) -> { RETURN <|Value: $value|>; });
                SELECT * FROM AS_TABLE($rows) ORDER BY Value;
                SELECT 42 AS OtherValue;
            )",
            .Action = "execute-long-query",
        });
        const auto operationId = response["operation_id"].GetString();
        const auto executionId = response["execution_id"].GetString();
        UNIT_ASSERT_C(!operationId.empty(), NJson::WriteJson(response));
        UNIT_ASSERT_C(!executionId.empty(), NJson::WriteJson(response));
        UNIT_ASSERT_VALUES_EQUAL_C(response["result"].GetArray().size(), 1002,
            NJson::WriteJson(response) << " operation: " << GetOperation(httpClient, operationId));

        for (size_t i = 0; i < 1001; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(response["result"][i]["Value"].GetIntegerSafe(), i);
        }

        UNIT_ASSERT_VALUES_EQUAL(response["result"][1001]["OtherValue"].GetIntegerSafe(), 42);

        const auto byOperation = PostQuery(httpClient, {
            .Action = "fetch-long-query",
            .OperationId = operationId,
        });
        UNIT_ASSERT_VALUES_EQUAL(byOperation["result"], response["result"]);

        const auto byExecution = PostQuery(httpClient, {
            .Action = "fetch-long-query",
            .ExecutionId = executionId,
        });
        UNIT_ASSERT_VALUES_EQUAL(byExecution["result"], response["result"]);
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

        GrantRead(client);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericWrite);
        client.Grant("/", "Root", "username", NACLib::EAccessRights::GenericRead);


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
        // Successful execution may report automatic optimizer fallback, but no
        // other issue (including unrelated informational diagnostics) is expected.
        for (const auto& issue : json["issues"].GetArray()) {
            UNIT_ASSERT_VALUES_EQUAL_C(issue["severity"].GetIntegerSafe(), 3, response);
            UNIT_ASSERT_VALUES_EQUAL_C(issue["issue_code"].GetIntegerSafe(0), 0, response);
            UNIT_ASSERT_C(issue["message"].GetStringSafe().StartsWith("Compilation with the new RBO failed: "), response);
        }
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

    Y_UNIT_TEST(ComputationGraphPost) {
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

        TString plan = R"json({
    "meta": {"version": "0.2", "type": "query"},
    "Plan": {
        "Node Type": "Query",
        "PlanNodeType": "Query",
        "Plans": [{
            "PlanNodeId": 5,
            "Node Type": "Sink",
            "Operators": [{"Name": "Write pq", "SinkType": "pq", "ExternalDataSource": "pq", "Inputs": []}],
            "Stats": {
                "Tasks": 1, "FinishedTasks": 1,
                "EgressRows":  {"Min": 40, "Max": 60, "Sum": 100, "Count": 2},
                "EgressBytes": {"Min": 400, "Max": 600, "Sum": 1000, "Count": 2}
            },
            "Plans": [{
                "PlanNodeId": 4,
                "Node Type": "Stage",
                "Stats": {"Tasks": 0, "FinishedTasks": 0},
                "Plans": [{
                    "PlanNodeId": 3,
                    "Node Type": "HashShuffle",
                    "PlanNodeType": "Connection",
                    "Plans": [{
                        "PlanNodeId": 2,
                        "Node Type": "Stage",
                        "Stats": {
                            "Tasks": 2, "FinishedTasks": 0,
                            "OutputRows":  {"Min": 40, "Max": 60, "Sum": 100, "Count": 2},
                            "OutputBytes": {"Min": 400, "Max": 600, "Sum": 1000, "Count": 2},
                            "CpuTimeUs":   {"Min": 1000, "Max": 3000, "Sum": 4000, "Count": 2}
                        },
                        "Plans": [{
                            "PlanNodeId": 1,
                            "Node Type": "Source",
                            "Operators": [{"Name": "Read pq", "SourceType": "pq", "ExternalDataSource": "pq", "Inputs": []}],
                            "Stats": {
                                "Tasks": 2, "FinishedTasks": 0,
                                "IngressRows":  {"Min": 40, "Max": 60, "Sum": 100, "Count": 2},
                                "IngressBytes": {"Min": 400, "Max": 600, "Sum": 1000, "Count": 2}
                            }
                        }]
                    }]
                }]
            }]
        }]
    }
})json";

        TKeepAliveHttpClient httpClient("localhost", monPort);
        WaitForHttpReady(httpClient);
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = VALID_TOKEN;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/computation_graph", plan, &responseStream, headers);
        const TString response = responseStream.ReadAll();
        UNIT_ASSERT_EQUAL_C(statusCode, HTTP_OK, statusCode << ": " << response);
        UNIT_ASSERT_C(response.StartsWith("<svg"), response);
        UNIT_ASSERT_C(response.Contains("Read pq"), response);
        UNIT_ASSERT_C(response.Contains("<circle"), response);
    }

    Y_UNIT_TEST(CommitOffsetTest) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);

        auto settings = NKikimr::NPersQueueTests::PQSettings(port, 1);
        settings.PQConfig.MutableQuotingConfig()->SetEnableQuoting(false);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);

        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;
        auto& securityConfig = *settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        securityConfig.SetEnforceUserTokenCheckRequirement(true);
        securityConfig.AddAdministrationAllowedSIDs(ROOT_TOKEN);
        securityConfig.AddViewerAllowedSIDs("username");
        securityConfig.AddRegisterDynamicNodeAllowedSIDs(ROOT_TOKEN);

        auto grpcSettings = NYdbGrpc::TServerOptions().SetHost("[::1]").SetPort(grpcPort);
        TServer server{settings};
        server.EnableGRpc(grpcSettings);
        auto pqClient = MakeHolder<NKikimr::NPersQueueTests::TFlatMsgBusPQClient>(settings, grpcPort);
        pqClient->SetSecurityToken(ROOT_TOKEN);
        pqClient->InitRoot();
        pqClient->InitSourceIds();
        NYdb::TDriverConfig driverCfg;
        TString topicPath = "/Root/topic1";
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << grpcPort)
            .SetDatabase("/Root")
            .SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend("cerr", ELogPriority::TLOG_DEBUG).Release()));

        TString consumerName = "consumer1";

        driverCfg.SetAuthToken(ROOT_TOKEN);
        NYdb::TDriver ydbDriver{driverCfg};

        auto topicClient = NYdb::NTopic::TTopicClient(ydbDriver);

        auto res = topicClient.CreateTopic(topicPath, NYdb::NTopic::TCreateTopicSettings()
                        .BeginAddConsumer(consumerName).EndAddConsumer().RetentionPeriod(TDuration::Seconds(1))).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        auto writeData = [&](NYdb::NPersQueue::ECodec codec, ui64 count, const TString& producerId) {
            NYdb::NPersQueue::TWriteSessionSettings wsSettings;
            wsSettings.Path(topicPath);
            wsSettings.MessageGroupId(producerId);
            wsSettings.Codec(codec);

            auto writer = TPersQueueClient(ydbDriver).CreateSimpleBlockingWriteSession(TWriteSessionSettings(wsSettings).ClusterDiscoveryMode(EClusterDiscoveryMode::Off));
            TString dataFiller{400u, 'a'};

            for (auto i = 0u; i < count; ++i) {
                writer->Write(TStringBuilder() << "Message " << i << " : " << dataFiller);
            }
            writer->Close();
        };

        writeData(ECodec::RAW, 20000, "producer1");


        TKeepAliveHttpClient httpClient("localhost", monPort);
        NKikimr::NViewerTests::WaitForHttpReady(httpClient);

        TClient client(settings);
        client.SetSecurityToken(ROOT_TOKEN);
        CreateUser(client);

        // checking that user with correct token but no connect right cannot commit to the topic
        auto postReturnCode1 = PostOffsetCommit(httpClient, VALID_TOKEN);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode1, HTTP_FORBIDDEN);

        GrantConnect(client);
        Sleep(TDuration::MilliSeconds(200));

        // client without required AccessRights can't commit offsets
        auto postReturnCode2 = PostOffsetCommit(httpClient, VALID_TOKEN);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode2, HTTP_FORBIDDEN);


        client.Grant("/", "Root", "username", NACLib::EAccessRights::SelectRow);
        Sleep(TDuration::MilliSeconds(200));

        // checking that user with rights and correct token can commit successfully
        auto postReturnCode3 = PostOffsetCommit(httpClient, VALID_TOKEN);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode3, HTTP_OK);


        // checking that user with invalid token cannot commit
        TString invalid_token = "abracadabra";
        auto postReturnCode4 = PostOffsetCommit(httpClient, invalid_token);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode4, HTTP_FORBIDDEN);

        // checking that commiting with consumer without read rule is forbidden
        auto postReturnCode5 = PostOffsetCommit(httpClient, VALID_TOKEN, "/Root", "/Root/topic1", "consumer2", 0, 55000);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode5, HTTP_BAD_REQUEST);

        auto describeTopicResult = topicClient.DescribeTopic(topicPath).GetValueSync();
        UNIT_ASSERT(describeTopicResult.IsSuccess());
        const auto& consumers = describeTopicResult.GetTopicDescription().GetConsumers();
        UNIT_ASSERT_EQUAL(consumers.size(), 1);
        UNIT_ASSERT_EQUAL(consumers[0].GetConsumerName(), consumerName);

        writeData(ECodec::RAW, 20000, "producer2");

        Sleep(TDuration::Seconds(1));

        // now messages are deleted because of retention
        // check that if we commit offset less than start offset in strict mode, start offset is committed
        auto postReturnCode6 = PostOffsetCommit(httpClient, VALID_TOKEN, "/Root", "/Root/topic1", "consumer1", 0, 1000);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode6, HTTP_OK);
        // check that offset commit works correctly if start offset is non-zero and offset is greater that start offset
        auto postReturnCode7 = PostOffsetCommit(httpClient, VALID_TOKEN, "/Root", "/Root/topic1", "consumer1", 0, 15000);
        UNIT_ASSERT_VALUES_EQUAL(postReturnCode7, HTTP_OK);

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

    TKeepAliveHttpClient::THttpCode PostPutRecord(TKeepAliveHttpClient& httpClient,
                                                    const TString& token,
                                                    const TString& database,
                                                    const TString& path,
                                                    const TString message,
                                                    const std::optional<i32> partition = std::nullopt,
                                                    const std::optional<TString> key = std::nullopt) {
        NJson::TJsonValue jsonRequest;
        NJson::TJsonArray metadataArray;
        NJson::TJsonValue header1;
        NJson::TJsonValue header2;
        header1["key"] = "grey";
        header1["value"] = "bird";
        header2["key"] = "only_key";
        metadataArray.AppendValue(header1);
        metadataArray.AppendValue(header2);

        jsonRequest["database"] = database;
        jsonRequest["path"] = path;
        if (partition.has_value()) {
            jsonRequest["partition"] = *partition;
        }
        if (key.has_value()) {
            jsonRequest["key"] = *key;
        }
        jsonRequest["message"] = message;
        jsonRequest["metadata"] = metadataArray;
        TStringStream responseStream;
        TKeepAliveHttpClient::THeaders headers;
        headers["Content-Type"] = "application/json";
        headers["Authorization"] = token;
        const TKeepAliveHttpClient::THttpCode statusCode = httpClient.DoPost("/viewer/put_record", NJson::WriteJson(jsonRequest, false), &responseStream, headers);
        return statusCode;
    }
    std::vector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> GetMessagesCount(std::shared_ptr<NYdb::NTopic::IReadSession> readSession) {
        auto getMessagesFromTopic = [&](auto& reader) {
            TMaybe<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent> result;
            while (true) {
                auto event = reader->GetEvent(false);
                if (!event)
                    return result;
                if (auto dataEvent = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                    dataEvent->Commit();
                    result = *dataEvent;

                    break;
                } else if (auto *lockEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                    lockEv->Confirm();
                } else if (auto *releaseEv = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                    releaseEv->Confirm();
                } else if (auto *closeSessionEvent = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                    Cerr << "Session closed event\n";
                    return result;
                }
            }
            return result;
        };
        ui64 totalTries = 5;
        std::vector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> messages;
        while(totalTries) {
            auto result = getMessagesFromTopic(readSession);
            if (!result) {
                --totalTries;
                Sleep(TDuration::MilliSeconds(500));
                continue;
            } else {
                totalTries = 5;
                for (const auto& message : result->GetMessages()) {
                    messages.push_back(message);
                }
            }
        }
        return messages;
    }

    Y_UNIT_TEST(PutRecordViewer) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);

        auto settings = NKikimr::NPersQueueTests::PQSettings(port, 1);
        settings.PQConfig.MutableQuotingConfig()->SetEnableQuoting(false);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);

        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;
        auto grpcSettings = NYdbGrpc::TServerOptions().SetHost("[::1]").SetPort(grpcPort);
        TServer server{settings};
        server.EnableGRpc(grpcSettings);
        auto client = MakeHolder<NKikimr::NPersQueueTests::TFlatMsgBusPQClient>(settings, grpcPort);
        client->InitRoot();
        client->InitSourceIds();
        NYdb::TDriverConfig driverCfg;
        TString topicPath = "/Root/topic1";
        TString message = "message_test";
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << grpcPort)
                .SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend("cerr", ELogPriority::TLOG_DEBUG).Release()));
        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::PERSQUEUE, NLog::PRI_DEBUG);
        TClient client1(settings);
        client1.InitRootScheme();
        CreateUser(client1);
        GrantConnect(client1);
        TKeepAliveHttpClient httpClient("localhost", monPort);
        TString consumerName = "consumer1";
        NYdb::TDriver ydbDriver{driverCfg};

        auto topicClient = NYdb::NTopic::TTopicClient(ydbDriver);
        auto res = topicClient.CreateTopic(topicPath, NYdb::NTopic::TCreateTopicSettings()
                        .BeginAddConsumer(consumerName).EndAddConsumer().BeginConfigurePartitioningSettings()
                    .MinActivePartitions(5).EndConfigurePartitioningSettings()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        NKikimr::NViewerTests::WaitForHttpReady(httpClient);

        // checking that user with no UpdateRow rights cannot put record to topic
        auto postReturnCode1 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, 0);
        UNIT_ASSERT_EQUAL(postReturnCode1, HTTP_BAD_REQUEST);

        client1.Grant("/", "Root", "username", NACLib::EAccessRights::UpdateRow);
        auto postReturnCode2 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, 0, "some_key");
        UNIT_ASSERT_EQUAL(postReturnCode2, HTTP_OK);

        // checking put record with partition chooser
        auto postReturnCode3 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message);
        UNIT_ASSERT_EQUAL(postReturnCode3, HTTP_OK);


        NYdb::NTopic::TReadSessionSettings rSSettings{.ConsumerName_ = consumerName};
        rSSettings.AppendTopics({topicPath});
        auto readSession = topicClient.CreateReadSession(rSSettings);
        std::vector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> messages = GetMessagesCount(readSession);
        ui64 messageCount = static_cast<ui64>(messages.size());
        Cerr << "Total messages: " << messageCount << Endl;
        UNIT_ASSERT_EQUAL(messageCount, 2);
        for (size_t i = 0; i < messages.size(); i++) {
            auto& messageItem = messages[i];
            auto metaFields = messageItem.GetMessageMeta()->Fields;
            for (size_t j = 0; j < metaFields.size(); j++) {
                const auto& [key, value] = metaFields[j];
                if (j == 0) {
                    UNIT_ASSERT_EQUAL(key, "grey");
                    UNIT_ASSERT_EQUAL(value, "bird");
                } else if (j == 1) {
                    UNIT_ASSERT_EQUAL(key, "only_key");
                    UNIT_ASSERT_EQUAL(value, "");
                } else {
                    UNIT_ASSERT_EQUAL(key, "__key");
                    UNIT_ASSERT_EQUAL(value, "some_key");
                }
            }
        }
    }

    Y_UNIT_TEST(PutRecordViewerAutosplitTopic) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        ui16 grpcPort = tp.GetPort(2135);
        ui16 monPort = tp.GetPort(8765);

        auto settings = NKikimr::NPersQueueTests::PQSettings(port, 1);
        settings.PQConfig.MutableQuotingConfig()->SetEnableQuoting(false);
        settings.PQConfig.SetTopicsAreFirstClassCitizen(true);

        settings.InitKikimrRunConfig()
                .SetNodeCount(1)
                .SetUseRealThreads(true)
                .SetDomainName("Root")
                .SetMonitoringPortOffset(monPort, true);
        settings.CreateTicketParser = CreateFakeTicketParser;
        auto grpcSettings = NYdbGrpc::TServerOptions().SetHost("[::1]").SetPort(grpcPort);
        TServer server{settings};
        server.EnableGRpc(grpcSettings);
        auto client = MakeHolder<NKikimr::NPersQueueTests::TFlatMsgBusPQClient>(settings, grpcPort);
        client->InitRoot();
        client->InitSourceIds();
        NYdb::TDriverConfig driverCfg;
        TString topicPath = "/Root/topic1";
        TString topicName = "topic1";
        TString message = "message_test";
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << grpcPort)
                .SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend("cerr", ELogPriority::TLOG_DEBUG).Release()));
        TTestActorRuntime& runtime = *server.GetRuntime();
        runtime.SetLogPriority(NKikimrServices::PERSQUEUE, NLog::PRI_DEBUG);
        TClient client1(settings);
        client1.InitRootScheme();
        CreateUser(client1);
        GrantConnect(client1);
        TKeepAliveHttpClient httpClient("localhost", monPort);
        TString consumerName = "consumer1";
        NYdb::TDriver ydbDriver{driverCfg};

        auto topicClient = NYdb::NTopic::TTopicClient(ydbDriver);

        i64 partitionCount = 1;
        i64 maxPartitionCount = 10;
        NYdb::NTopic::TCreateTopicSettings topicSettings;
        topicSettings.BeginConfigurePartitioningSettings()
            .MinActivePartitions(partitionCount)
            .MaxActivePartitions(maxPartitionCount);
        topicSettings.BeginConfigurePartitioningSettings()
                .BeginConfigureAutoPartitioningSettings()
                .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp);
        topicSettings.BeginAddConsumer(consumerName).EndAddConsumer();

        auto status = topicClient.CreateTopic(topicPath, topicSettings).GetValueSync();
        Y_ENSURE_BT(status.IsSuccess(), status);

        ui64 txId = 1006;
        NKikimr::NPQ::NTest::SplitPartition(runtime, ++txId, topicName, 0, "a");

        auto describeTopicResult1 = topicClient.DescribeTopic(topicPath).GetValueSync();
        UNIT_ASSERT(describeTopicResult1.IsSuccess());
        UNIT_ASSERT_EQUAL(describeTopicResult1.GetTopicDescription().GetPartitions().size(), 3);

        // checking that user with no UpdateRow rights cannot put record to topic
        auto postReturnCode1 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, 0, "some_key");
        UNIT_ASSERT_EQUAL(postReturnCode1, HTTP_BAD_REQUEST);

        // checking that write to inactive partition after split returns error
        client1.Grant("/", "Root", "username", NACLib::EAccessRights::UpdateRow);
        auto postReturnCode2 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, 0, "some_key");
        UNIT_ASSERT_EQUAL(postReturnCode2, HTTP_BAD_REQUEST);

        // checking that write to active partition is successfull
        auto postReturnCode3 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, 1, "some_key");
        UNIT_ASSERT_EQUAL(postReturnCode3, HTTP_OK);

        // checking that write with partition chooser by key is successfull
        auto postReturnCode4 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, std::nullopt, "some_key");
        UNIT_ASSERT_EQUAL(postReturnCode4, HTTP_OK);

        // checking that write with partition chooser without key is successfull
        auto postReturnCode5 = PostPutRecord(httpClient, VALID_TOKEN, "/Root", topicPath, message, std::nullopt);
        UNIT_ASSERT_EQUAL(postReturnCode5, HTTP_OK);

        NYdb::NTopic::TReadSessionSettings rSSettings{.ConsumerName_ = consumerName};
        rSSettings.AppendTopics({topicPath});
        auto readSession = topicClient.CreateReadSession(rSSettings);
        std::vector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> messages = GetMessagesCount(readSession);
        ui64 messageCount = static_cast<ui64>(messages.size());
        Cerr << "Total messages: " << messageCount << Endl;
        UNIT_ASSERT_EQUAL(messageCount, 3);
        for (size_t i = 0; i < messages.size(); i++) {
            auto& messageItem = messages[i];
            Cerr << "Message partition Id: " << messageItem.GetPartitionSession()->GetPartitionId() << Endl;
            auto metaFields = messageItem.GetMessageMeta()->Fields;
            for (size_t j = 0; j < metaFields.size(); j++) {
                const auto& [key, value] = metaFields[j];
                if (j == 0) {
                    UNIT_ASSERT_EQUAL(key, "grey");
                    UNIT_ASSERT_EQUAL(value, "bird");
                } else if (j == 1) {
                    UNIT_ASSERT_EQUAL(key, "only_key");
                    UNIT_ASSERT_EQUAL(value, "");
                } else {
                    UNIT_ASSERT_EQUAL(key, "__key");
                    UNIT_ASSERT_EQUAL(value, "some_key");
                }
            }
        }
    }

    Y_UNIT_TEST(PipeClientIgnoresLateCancelUndelivered) {
        TPortManager tp;
        ui16 port = tp.GetPort(2134);
        auto settings = TServerSettings(port)
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .InitKikimrRunConfig();
        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        TActorId sender = runtime.AllocateEdgeActor();
        const ui32 nodeId = runtime.GetNodeId(0);

        std::shared_ptr<NHttp::THttpEndpointInfo> endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "GET /viewer/json/sysinfo?node_id=" << nodeId << " HTTP/1.1\r\n\r\n",
            endpoint,
            {});

        auto observerFunc = [&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvSystemStateRequest) {
                // Reproduce issue #43676: TEvUndelivered for EvSubscribeForCancel was
                // mishandled as a whiteboard node failure while DataRequests > 0, causing
                // ReplyAndPassAway and then Cancelled to each call PassAway().
                runtime.Send(new IEventHandle(
                    ev->Sender,
                    ev->Recipient,
                    new TEvents::TEvUndelivered(
                        NHttp::TEvHttpProxy::EvSubscribeForCancel,
                        TEvents::TEvUndelivered::ReasonActorUnknown),
                    0,
                    0));
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        runtime.SetObserverFunc(observerFunc);

        runtime.Send(IEventHandle::Create(
            NKikimr::NViewer::MakeViewerID(0),
            sender,
            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingRequest>(request),
            0));
        runtime.DispatchEvents(TDispatchOptions(), TDuration::Seconds(10));
    }

    Y_UNIT_TEST(GetAclRejectsMutations) {
        TPortManager tp;
        auto settings = TServerSettings(tp.GetPort(2134))
                .SetNodeCount(1)
                .SetUseRealThreads(false)
                .SetDomainName("Root")
                .InitKikimrRunConfig();

        TServer server(settings);
        TTestActorRuntime& runtime = *server.GetRuntime();

        auto sendAclRequest = [&](HTTP_METHOD method, const TString& body = TString(), bool listPermissions = false) {
            TActorId sender = runtime.AllocateEdgeActor();
            THttpRequest httpReq(method);
            httpReq.CgiParameters.emplace("path", "/Root");
            if (listPermissions) {
                httpReq.CgiParameters.emplace("list_permissions", "true");
            }
            if (!body.empty()) {
                httpReq.HttpHeaders.AddHeader("Content-Type", "application/json");
                httpReq.PostContent = body;
            }

            auto page = MakeHolder<TMonPage>("viewer", "title");
            TMonService2HttpRequest monReq(nullptr, &httpReq, nullptr, page.Get(), "/acl", nullptr);

            runtime.Send(IEventHandle::Create(MakeViewerID(0), sender, NActors::NewEvent<NMon::TEvHttpInfo>(monReq)));

            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEvent<NMon::TEvHttpInfoRes>(handle)->Answer;
        };

        const TString getAclResponse = sendAclRequest(HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(getAclResponse, "HTTP/1.1 200 ");
        UNIT_ASSERT_STRING_CONTAINS(getAclResponse, "\"Path\":\"/Root\"");

        const TString addAccessBody = R"({"AddAccess":[{"Subject":"test-user","AccessRights":["Read"]}]})";
        const TString removeAccessBody = R"({"RemoveAccess":[{"Subject":"test-user","AccessRights":["Read"]}]})";
        for (const TString& body : {addAccessBody, removeAccessBody,
                                    TString(R"({"ChangeOwnership":{"Subject":"test-user"}})"),
                                    TString(R"({"AddAccess":[]})"), TString(R"({"RemoveAccess":null})"),
                                    TString(R"({"ChangeOwnership":null})")})
        {
            for (bool listPermissions : {false, true}) {
                const TString response = sendAclRequest(HTTP_METHOD_GET, body, listPermissions);
                UNIT_ASSERT_STRING_CONTAINS(response, "400 Bad Request");
                UNIT_ASSERT_STRING_CONTAINS(response, "ACL changes are not allowed in GET requests");
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(sendAclRequest(HTTP_METHOD_GET), getAclResponse);
        UNIT_ASSERT_STRING_CONTAINS(sendAclRequest(HTTP_METHOD_GET, {}, true), "HTTP/1.1 200 ");

        UNIT_ASSERT_STRING_CONTAINS(sendAclRequest(HTTP_METHOD_POST, addAccessBody), "HTTP/1.1 200 ");
        UNIT_ASSERT_STRING_CONTAINS(sendAclRequest(HTTP_METHOD_GET), "test-user");
        UNIT_ASSERT_STRING_CONTAINS(sendAclRequest(HTTP_METHOD_POST, removeAccessBody), "HTTP/1.1 200 ");
        UNIT_ASSERT_VALUES_EQUAL(sendAclRequest(HTTP_METHOD_GET), getAclResponse);
    }

}

namespace NKikimr::NViewerTests {
namespace {

namespace NIam = yandex::cloud::priv::accessservice::v2;

constexpr TStringBuf Batch = R"({"databases":[
    {"database_id":"db-1","folder_id":"folder-1"},
    {"database_id":"db-2","folder_id":"folder-1"},
    {"database_id":"db-3","folder_id":"folder-2"}
]})";

struct TSetup {
    TPortManager Ports;
    TTicketParserAccessServiceMock AccessService;
    std::unique_ptr<grpc::Server> AccessServer;
    std::unique_ptr<Tests::TServer> Server;
    const ui16 MonPort = Ports.GetPort();
    TKeepAliveHttpClient Http{"localhost", MonPort};
    NJson::TJsonValue Result;

    explicit TSetup(bool enableExtraSidsControl = true, bool configureMonitoring = true) {
        AccessService.AllowedServiceTokens = {{"viewer", "folder"}};
        AccessService.AllowedUserTokens = {"database", "monitoring", "admin"};
        AccessService.AllowedServicePermissions = {{"viewer-ydb.developerApi.get", "folder"}};
        AccessService.AllowedUserPermissions = {"database-ydb.developerApi.get", "monitoring-ydb.developerApi.get",
            "admin-ydb.developerApi.get", "subject-ydb.schemas.getMetadata"};
        AccessService.AllowedResourceIds = {"gizmo", "db-2", "allowed-folder"};
        // Exclude the monitoring service's authorization of the caller.
        AccessService.CaptureBulkAuthorizePermission = "ydb.schemas.getMetadata";

        auto& responses = AccessService.BulkAuthorizeData;
        responses["anonymous"].Response.mutable_subject()->mutable_anonymous_account();
        responses["timeout"].Status = grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "Timeout");
        responses["Bearer subject"].Response.mutable_unauthenticated_error()->set_message("Invalid token");

        const TString endpoint = "localhost:" + ToString(Ports.GetPort());
        grpc::ServerBuilder builder;
        builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
        builder.RegisterService(&AccessService);
        AccessServer = builder.BuildAndStart();
        UNIT_ASSERT(AccessServer);

        Tests::TServerSettings settings(Ports.GetPort());
        settings.InitKikimrRunConfig().SetUseRealThreads(true).SetDomainName("Root")
            .SetUseSectorMap(true).SetMonitoringPortOffset(MonPort, true);
        settings.AuthConfig.SetUseAccessService(true);
        settings.AuthConfig.SetAccessServiceType("Yandex_v2");
        settings.AuthConfig.SetAccessServiceEndpoint(endpoint);
        settings.AuthConfig.SetUseAccessServiceTLS(false);
        settings.FeatureFlags.SetEnableExtraSidsControlForHttpViewer(enableExtraSidsControl);
        auto* security = settings.AppConfig->MutableDomainsConfig()->MutableSecurityConfig();
        security->SetEnforceUserTokenCheckRequirement(true);
        security->ClearDefaultUserSIDs();
        security->AddAdministrationAllowedSIDs("root@builtin");
        security->AddAdministrationAllowedSIDs("admin@as");
        if (configureMonitoring) {
            security->AddMonitoringAllowedSIDs("monitoring@as");
        }
        security->AddViewerAllowedSIDs("viewer@as");
        security->AddViewerAllowedSIDs("viewer@builtin");
        security->AddViewerAllowedSIDs("anonymous@as");
        security->AddDatabaseAllowedSIDs("database@as");

        Server = std::make_unique<Tests::TServer>(settings);
        Server->EnableGRpc(Ports.GetPort());
        Tests::TClient client(settings);
        client.SetSecurityToken("root@builtin");
        client.InitRootScheme();
        WaitForHttpReady(Http);
    }

    unsigned Post(TStringBuf body, const char* subject = "subject", const char* authorization = "Bearer viewer",
                  TStringBuf url = "/viewer/tenantinfo") {
        TKeepAliveHttpClient::THeaders headers{{"Content-Type", "application/json"}};
        if (authorization) {
            headers["Authorization"] = authorization;
        }
        if (subject) {
            headers["X-YaCloud-SubjectToken"] = subject;
        }
        TStringStream response;
        const auto status = Http.DoPost(url, body, &response, headers);
        if (status == HTTP_OK) {
            Result = NJson::ReadJsonTree(&response, true);
        }
        return status;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(ViewerTenantInfo) {
    Y_UNIT_TEST(PostPreflight) {
        TSetup setup;
        const TKeepAliveHttpClient::THeaders headers{
            {"Origin", "https://example.org"},
            {"Access-Control-Request-Method", "POST"},
            {"Access-Control-Request-Headers", "Authorization,X-YaCloud-SubjectToken"},
        };
        for (TStringBuf url : {"/viewer/tenantinfo", "/viewer/json/tenantinfo"}) {
            THttpHeaders response;
            const auto status = setup.Http.DoRequest("OPTIONS", url, "", nullptr, headers, &response);
            UNIT_ASSERT_VALUES_EQUAL_C(status, HTTP_NO_CONTENT, url);
            const auto* allowed = response.FindHeader("Access-Control-Allow-Headers");
            UNIT_ASSERT_C(allowed, url);
            UNIT_ASSERT_STRING_CONTAINS(allowed->Value(), "Authorization");
            UNIT_ASSERT_STRING_CONTAINS(allowed->Value(), "X-YaCloud-SubjectToken");
        }
    }

    Y_UNIT_TEST(CallerAccess) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", nullptr), HTTP_UNAUTHORIZED);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer invalid"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database", "/viewer/tenantinfo?database=/Root"), HTTP_FORBIDDEN);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database", "/viewer/json/tenantinfo"), HTTP_FORBIDDEN);
        for (const auto* url : {"/viewer/tenantinfo?database=", "/viewer/tenantinfo?tenant=/Root",
                                "/viewer/json/tenantinfo?path=/Root"}) {
            TStringStream response;
            UNIT_ASSERT_VALUES_EQUAL_C(setup.Http.DoGet(url, &response, {{"Authorization", "Bearer database"}}), HTTP_BAD_REQUEST, url);
        }
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }
        for (const auto* caller : {"viewer@builtin", "Bearer anonymous", "root@builtin", "Bearer monitoring", "Bearer admin"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(setup.Post(Batch, "subject", caller), HTTP_OK, caller);
        }
    }

    Y_UNIT_TEST(InvalidTraceHeaders) {
        TSetup setup;
        TStringStream response;
        const auto status = setup.Http.DoPost("/viewer/tenantinfo", Batch, &response, {
            {"Content-Type", "application/json"},
            {"Authorization", "viewer@builtin"},
            {"X-YaCloud-SubjectToken", "subject"},
            {"X-Request-Id", "request\tid"},
            {"X-Forwarded-For", "127.0.\t0.1"},
        });
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_OK);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            UNIT_ASSERT(setup.AccessService.CapturedRequestId.empty());
            UNIT_ASSERT(setup.AccessService.CapturedXUserIP.empty());
        }
    }

    Y_UNIT_TEST(CallerAccessWithoutExtraSidsControl) {
        TSetup setup(/* enableExtraSidsControl */ false);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_FORBIDDEN);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer viewer", "/viewer/json/tenantinfo"), HTTP_OK);
    }

    Y_UNIT_TEST(EmptyMonitoringSIDsAllowGetAndPost) {
        TSetup setup(/* enableExtraSidsControl */ true, /* configureMonitoring */ false);
        TStringStream response;
        UNIT_ASSERT_VALUES_EQUAL(setup.Http.DoGet("/viewer/tenantinfo?direct=true", &response,
            {{"Authorization", "Bearer database"}}), HTTP_OK);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer database"), HTTP_OK);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
        }
    }

    Y_UNIT_TEST(DatabasePermissions) {
        TSetup setup;
        const TString url = "/viewer/tenantinfo?direct=true";
        TStringStream response;
        UNIT_ASSERT_VALUES_EQUAL(setup.Http.DoGet(url, &response, {
            {"Authorization", "Bearer viewer"}, {"X-YaCloud-SubjectToken", "subject"}}), HTTP_OK);
        const auto info = NJson::ReadJsonTree(&response, true);
        UNIT_ASSERT(info.Has("Version"));
        UNIT_ASSERT(!info.Has("allowed_database_ids"));
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT(setup.AccessService.Batches.empty());
        }

        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "subject", "Bearer viewer", url), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{"db-2"});
        UNIT_ASSERT(!setup.Result.Has("TenantInfo"));
        UNIT_ASSERT(!setup.Result.Has("Version"));
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            const auto& request = setup.AccessService.Batches.front();
            UNIT_ASSERT_VALUES_EQUAL(request.iam_token(), "subject");
            UNIT_ASSERT(request.result_filter() == NIam::BulkAuthorizeRequest::ALL_FAILED);
            UNIT_ASSERT_VALUES_EQUAL(request.actions().items_size(), 3);
            for (int i = 0; i < 3; ++i) {
                const auto& action = request.actions().items(i);
                UNIT_ASSERT_VALUES_EQUAL(action.permission(), "ydb.schemas.getMetadata");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(0).type(), "ydb.database");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(0).id(), "db-" + ToString(i + 1));
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(1).type(), "resource-manager.folder");
                UNIT_ASSERT_VALUES_EQUAL(action.resource_path(1).id(), i == 2 ? "folder-2" : "folder-1");
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "denied"), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{});

        UNIT_ASSERT_VALUES_EQUAL(setup.Post(R"({"databases":[
            {"database_id":"db-1","folder_id":"denied-folder"},
            {"database_id":"db-1","folder_id":"allowed-folder"},
            {"database_id":"db-2","folder_id":"folder-1"},
            {"database_id":"db-2","folder_id":"folder-1"},
            {"database_id":"db-2","folder_id":"folder-2"}
        ]})"), HTTP_OK);
        UNIT_ASSERT(setup.Result["allowed_database_ids"] == NJson::TJsonArray{"db-2"});
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.back().actions().items_size(), 4);
        }
    }

    Y_UNIT_TEST(BatchValidation) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, nullptr), HTTP_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, ""), HTTP_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, " \t "), HTTP_BAD_REQUEST);
        for (const auto* body : {"{", "{}", R"({"databases":{}})", R"({"databases":[]})",
                R"({"databases":[null]})", R"({"databases":[{"folder_id":"folder"}]})",
                R"({"databases":[{"database_id":"db"}]})", R"({"databases":[{"database_id":"db","folder_id":""}]})",
                R"({"databases":[{"database_id":1,"folder_id":"folder"}]})"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(setup.Post(body), HTTP_BAD_REQUEST, body);
        }
        NJson::TJsonValue batch;
        for (size_t i = 0; i < 1001; ++i) {
            batch["databases"].AppendValue(NJson::TJsonMap{{"database_id", "db-" + ToString(i)}, {"folder_id", "folder"}});
        }
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(NJson::WriteJson(batch, false)), HTTP_BAD_REQUEST);
        batch["databases"].GetArraySafe().pop_back();
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(NJson::WriteJson(batch, false)), HTTP_OK);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.front().actions().items_size(), 1000);
        }
    }

    Y_UNIT_TEST(BatchErrors) {
        TSetup setup;
        UNIT_ASSERT_VALUES_EQUAL(setup.Post(Batch, "Bearer subject"), HTTP_BAD_GATEWAY);
        with_lock (setup.AccessService.MetadataMutex) {
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(setup.AccessService.Batches.front().iam_token(), "Bearer subject");
        }
        TStringStream body;
        THttpHeaders headers;
        const auto status = setup.Http.DoPost("/viewer/tenantinfo", Batch, &body, {
            {"Content-Type", "application/json"},
            {"Authorization", "Bearer viewer"},
            {"X-YaCloud-SubjectToken", "timeout"},
            {"Origin", "https://example.org"},
        }, &headers);
        UNIT_ASSERT_VALUES_EQUAL(status, HTTP_BAD_GATEWAY);
        const auto* origin = headers.FindHeader("Access-Control-Allow-Origin");
        const auto* credentials = headers.FindHeader("Access-Control-Allow-Credentials");
        UNIT_ASSERT(origin && credentials);
        UNIT_ASSERT_VALUES_EQUAL(origin->Value(), "https://example.org");
        UNIT_ASSERT_VALUES_EQUAL(credentials->Value(), "true");
    }

    Y_UNIT_TEST(BatchTimeoutWithoutTicketParserReply) {
        TPortManager ports;
        Tests::TServerSettings settings(ports.GetPort());
        settings.SetNodeCount(1).SetUseRealThreads(false).SetDomainName("Root").SetUseSectorMap(true).InitKikimrRunConfig();
        Tests::TServer server(settings);
        auto& runtime = *server.GetRuntime();
        TBlockEvents<TEvTicketParser::TEvBulkAuthorizeTicket> pending(runtime);

        const auto sender = runtime.AllocateEdgeActor();
        auto endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
        NHttp::THttpIncomingRequestPtr request = new NHttp::THttpIncomingRequest(
            TStringBuilder() << "POST /viewer/tenantinfo HTTP/1.1\r\n"
                "Content-Type: application/json\r\n"
                "X-Forwarded-For: 127.0.0.1\r\n"
                "X-YaCloud-SubjectToken: subject\r\n"
                "Content-Length: " << Batch.size() << "\r\n\r\n" << Batch,
            endpoint, {});
        runtime.Send(new IEventHandle(MakeViewerID(0), sender, new NHttp::TEvHttpProxy::TEvHttpIncomingRequest(request)));
        auto reply = runtime.GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(
            sender, TEvTicketParser::TEvBulkAuthorizeTicket::Timeout + TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(pending.size(), 1);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Response->Status, "504");
    }
}

} // namespace NKikimr::NViewerTests
