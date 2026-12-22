#include <ydb/services/persqueue_cluster_discovery/counters.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>

#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/mind/address_classification/net_classifier.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/testlib/test_pq_client.h>

#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>

#include <ydb/library/actors/http/http_proxy.h>

#include <library/cpp/testing/unittest/tests_data.h>
#include <library/cpp/testing/unittest/registar.h>
#include <google/protobuf/text_format.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>

#include <util/generic/algorithm.h>
#include <util/stream/file.h>
#include <util/system/tempfile.h>

namespace NKikimr::NPQCDTests {

using namespace Tests;
using namespace NKikimrClient;
using namespace Ydb::PersQueue::ClusterDiscovery;

struct TFancyGRpcWrapper {
    TFancyGRpcWrapper(const ui16 grpcPort) {
        Channel_ = grpc::CreateChannel("localhost:" + ToString(grpcPort), grpc::InsecureChannelCredentials());
        Stub_ = Ydb::PersQueue::V1::ClusterDiscoveryService::NewStub(Channel_);
    }

    auto PerformRpc(
            const DiscoverClustersRequest& request, DiscoverClustersResult& result,
            const TString& authority = {}, const TString& database = {}
    ) {
        grpc::ClientContext context;
        if (!authority.empty()) {
            context.set_authority(authority.c_str());
        }
        if (!database.empty()) {
            context.AddMetadata("x-ydb-database", std::string(database));
        }
        DiscoverClustersResponse response;

        const auto status = Stub_->DiscoverClusters(&context, request, &response);

        UNIT_ASSERT(status.ok());
        UNIT_ASSERT(response.operation().ready());

        const auto opStatus = response.operation().status();

        if (opStatus == Ydb::StatusIds::SUCCESS) {
            response.operation().result().UnpackTo(&result);
        }

        return opStatus;
    }

    void Wait() const {
        Sleep(TDuration::MilliSeconds(100));
    }

    void EnsureServiceUnavailability() {
        DiscoverClustersRequest request;
        DiscoverClustersResult result;

        UNIT_ASSERT_VALUES_EQUAL(PerformRpc(request, result), Ydb::StatusIds::UNAVAILABLE);
    }

    void WaitForExactClustersDataVersion(const i64 requiredVersion) {
        while (true) {
            DiscoverClustersRequest request;
            DiscoverClustersResult result;

            if (PerformRpc(request, result) == Ydb::StatusIds::SUCCESS && result.version() == requiredVersion) {
                break;
            }

            UNIT_ASSERT(result.version() < requiredVersion);

            Wait();
        }
    }

private:
    std::shared_ptr<grpc::Channel> Channel_;
    std::unique_ptr<Ydb::PersQueue::V1::ClusterDiscoveryService::Stub> Stub_;
};

static void VerifyClusterInfo(const ClusterInfo& clusterInfo, const TString& name, const TString& endpoint, bool isAvailable) {
    UNIT_ASSERT_STRINGS_EQUAL(clusterInfo.name(), name);
    UNIT_ASSERT_STRINGS_EQUAL(clusterInfo.endpoint(), endpoint);
    UNIT_ASSERT_VALUES_EQUAL(clusterInfo.available(), isAvailable);
}

static void VerifyEqualClusterInfo(const ClusterInfo& c1, const ClusterInfo& c2) {
    VerifyClusterInfo(c1, c2.name(), c2.endpoint(), c2.available());
}

static void CallPQCDAndAssert(TFancyGRpcWrapper& wrapper,
                              const DiscoverClustersRequest& request,
                              DiscoverClustersResult& result,
                              const i64 expectedVersion,
                              const size_t expectedWriteSessionsClusters,
                              const size_t expectedReadSessionsClusters)
{
    UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(result.version(), expectedVersion);

    UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters_size(), expectedWriteSessionsClusters);
    UNIT_ASSERT_VALUES_EQUAL(result.read_sessions_clusters_size(), expectedReadSessionsClusters);
}

static void CheckReadDiscoveryHandlers(TFancyGRpcWrapper& wrapper,
                                       const ClusterInfo& c1Info,
                                       const ClusterInfo& c2Info,
                                       i64 expectedVersion)
{
    {
        // EMPTY
        DiscoverClustersRequest request;
        DiscoverClustersResult result;

        CallPQCDAndAssert(wrapper, request, result, expectedVersion, 0, 0);
    }
    {
       // READ ALL ORIGINAL
       DiscoverClustersRequest request;
       auto* readSessionParams = request.add_read_sessions();
       readSessionParams->mutable_all_original();

       DiscoverClustersResult result;

       CallPQCDAndAssert(wrapper, request, result, expectedVersion, 0, 1);

       const auto& readSessionClusters = result.read_sessions_clusters(0);

       UNIT_ASSERT_VALUES_EQUAL(readSessionClusters.clusters_size(), 2);

       VerifyEqualClusterInfo(readSessionClusters.clusters(0), c1Info);
       VerifyEqualClusterInfo(readSessionClusters.clusters(1), c2Info);
   }
   {
       // READ MIRRORED
       DiscoverClustersRequest request;
       auto* readSessionParams = request.add_read_sessions();
       readSessionParams->set_mirror_to_cluster("dc2");
       readSessionParams->set_topic("megatopic");

       DiscoverClustersResult result;

       CallPQCDAndAssert(wrapper, request, result, expectedVersion, 0, 1);

       const auto& readSessionClusters = result.read_sessions_clusters(0);

       UNIT_ASSERT_VALUES_EQUAL(readSessionClusters.clusters_size(), 1);

       VerifyEqualClusterInfo(readSessionClusters.clusters(0), c2Info);
   }
   {
       // READ MIRRORED INEXISTING
       DiscoverClustersRequest request;
       auto* readSessionParams = request.add_read_sessions();
       readSessionParams->set_mirror_to_cluster("trololo");

       DiscoverClustersResult result;

       UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
   }
}

static void CheckWriteDiscoveryHandlers(TFancyGRpcWrapper& wrapper,
                                        const ClusterInfo& c1Info,
                                        const ClusterInfo& c2Info,
                                        i64 expectedVersion)
{
   {
       // WRITE SIMPLE
       DiscoverClustersRequest request;
       {
           // causes the clusters to be arranged in the following order: #1, #2
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic12");
           writeSessionParams->set_source_id("topic1.log");
           writeSessionParams->set_partition_group(42);
       }
       {
           // causes the clusters to be arranged in the following order: #2, #1
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic1");
           writeSessionParams->set_source_id("topic1.log");
           writeSessionParams->set_partition_group(42);
       }
       {
           // preferred cluster option causes the clusters to be arranged in the following order: #2, #1
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic12");
           writeSessionParams->set_source_id("topic1.log");
           writeSessionParams->set_partition_group(42);
           writeSessionParams->set_preferred_cluster_name("dc2");
       }

       DiscoverClustersResult result;

       CallPQCDAndAssert(wrapper, request, result, expectedVersion, 3, 0);

       {
           const auto& writeSessionClusters = result.write_sessions_clusters(0);
           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 2);

           VerifyEqualClusterInfo(writeSessionClusters.clusters(0), c1Info);
           VerifyEqualClusterInfo(writeSessionClusters.clusters(1), c2Info);

           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.primary_cluster_selection_reason(), WriteSessionClusters::CONSISTENT_DISTRIBUTION);
       }
       {
           const auto& writeSessionClusters = result.write_sessions_clusters(1);
           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 2);

           VerifyEqualClusterInfo(writeSessionClusters.clusters(0), c2Info);
           VerifyEqualClusterInfo(writeSessionClusters.clusters(1), c1Info);

           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.primary_cluster_selection_reason(), WriteSessionClusters::CONSISTENT_DISTRIBUTION);
       }
       {
           const auto& writeSessionClusters = result.write_sessions_clusters(2);
           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 2);

           VerifyEqualClusterInfo(writeSessionClusters.clusters(0), c2Info);
           VerifyEqualClusterInfo(writeSessionClusters.clusters(1), c1Info);

           UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.primary_cluster_selection_reason(), WriteSessionClusters::CLIENT_PREFERENCE);
       }
   }
   {
       // WRITE INEXISTENT PREFERRED CLUSTER
       DiscoverClustersRequest request;
       {
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic");
           writeSessionParams->set_source_id("topic1.log");
           writeSessionParams->set_preferred_cluster_name("dc777");
       }

       DiscoverClustersResult result;

       UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
   }
}

class TPQCDServer {
public:
    TPQCDServer(bool enablePQCD = true)
        : PortManager_()
        , BusPort_(PortManager_.GetPort(2134))
        , GrpcPort_(PortManager_.GetPort(2135))
        , Settings_(NPersQueueTests::PQSettings(BusPort_, 1))
        , Sensors_(std::make_shared<NMonitoring::TMetricRegistry>())
    {
        Settings_.PQConfig.SetClustersUpdateTimeoutSec(1);

        Settings_.PQClusterDiscoveryConfig.SetEnabled(enablePQCD);
        Settings_.PQClusterDiscoveryConfig.SetTimedCountersUpdateIntervalSeconds(1);
    }

    ui16 BusPort() const {
        return BusPort_;
    }

    ui16 MonPort() const {
        return Server_->GetRuntime()->GetMonPort();
    }

    ui16 GrpcPort() const {
        return GrpcPort_;
    }

    TServerSettings& MutableSettings() {
        return Settings_;
    }

    void SetNetDataViaFile(const TString& netDataTsv) {
        UNIT_ASSERT(!Server_);

        NetDataFile = MakeHolder<TTempFileHandle>();
        NetDataFile->Write(netDataTsv.data(), netDataTsv.size());
        NetDataFile->FlushData();

        Settings_.NetClassifierConfig.SetNetDataFilePath(NetDataFile->Name());
    }

    void Run(bool enableGrpc = true) {
        Server_ = MakeHolder<TServer>(Settings_);
        if (enableGrpc) {
            Server_->EnableGRpc(NYdbGrpc::TServerOptions().SetHost("localhost").SetPort(GrpcPort_));
        }
    }

    NPersQueueTests::TFlatMsgBusPQClient& PQClient() {
        UNIT_ASSERT(Server_);

        if (!PQClient_) {
            PQClient_ = MakeHolder<NPersQueueTests::TFlatMsgBusPQClient>(Settings_, GrpcPort_);
        }

        return *PQClient_;
    }

    auto& ActorSystem() {
        UNIT_ASSERT(Server_);
        UNIT_ASSERT(Server_->GetRuntime());

        return *Server_->GetRuntime();
    }

    NHttp::TEvHttpProxy::TEvHttpIncomingResponse::TPtr HttpRequest(const TString& path) {
        UNIT_ASSERT(Server_);

        if (!HttpProxyId_) {
            IActor* proxy = NHttp::CreateHttpProxy(Sensors_);
            HttpProxyId_ = ActorSystem().Register(proxy);
        }

        TActorId clientId = ActorSystem().AllocateEdgeActor();
        NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestGet("http://[::1]:" + ToString(MonPort()) + path);
        ActorSystem().Send(NActors::IEventHandle::Create(HttpProxyId_, clientId, NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest)), 0, true);

        return ActorSystem().GrabEdgeEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(clientId);
    }

    void Wait() {
        Sleep(TDuration::MilliSeconds(100));
    }

    auto ServiceCounters() const {
        UNIT_ASSERT(Server_);
        UNIT_ASSERT(Server_->GetGRpcServerRootCounters());

        return GetServiceCounters(Server_->GetGRpcServerRootCounters(), "persqueue")->GetSubgroup("subsystem", "cluster_discovery");
    }

    auto GetTimesResolvedByClassifier(const TString& datacenterLabel) const {
        return ServiceCounters()->GetSubgroup("resolved_dc", datacenterLabel)->GetCounter("TimesResolvedByClassifier", true)->GetAtomic();
    }

    bool CheckServiceHealth() {
        UNIT_ASSERT(Server_);

        while (true) {
            auto responsePtr = HttpRequest("/actors/pqcd/health");
            const auto& response = *responsePtr->Get();

            if (!response.Error && (response.Response->Status == "200") || (response.Response->Status == "418")) {
                UNIT_ASSERT(response.Response->Body);
                return response.Response->Status == "200";
            }

            Wait();
        }

        return false;
    }

    void WaitUntilHealthy() {
        while (true) {
            if (CheckServiceHealth()) {
                return;
            }

            Wait();
        }
    }

    void EnsureServiceUnavailability() {
        // check the response for 3 seconds
        for (size_t i = 0; i < 30; ++i) {
            UNIT_ASSERT(!CheckServiceHealth());
            Wait();
        }

        TFancyGRpcWrapper(GrpcPort_).EnsureServiceUnavailability();
    }

private:
    TPortManager PortManager_;
    ui16 BusPort_;
    ui16 GrpcPort_;
    TServerSettings Settings_;

    std::shared_ptr<NMonitoring::TMetricRegistry> Sensors_;
    THolder<TServer> Server_;
    THolder<NPersQueueTests::TFlatMsgBusPQClient> PQClient_;

    TActorId HttpProxyId_;

    THolder<TTempFileHandle> NetDataFile;
};

Y_UNIT_TEST_SUITE(TPQCDTest) {
    Y_UNIT_TEST(TestRelatedServicesAreRunning) {
        TPQCDServer server(false);

        const TString datacenterLabel = "fancy_datacenter";

        server.SetNetDataViaFile("2a0d:d6c0::/29\t" + datacenterLabel);

        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();

        auto& actorSystem = server.ActorSystem();
        // check that NetClassifier is up and running
        {
            const TActorId sender = actorSystem.AllocateEdgeActor();

            actorSystem.Send(
                IEventHandle::Create(NNetClassifier::MakeNetClassifierID(), sender,
                    NActors::NewEvent<NNetClassifier::TEvNetClassifier::TEvSubscribe>()
            ));

            TAutoPtr<IEventHandle> handle;
            const auto event = actorSystem.GrabEdgeEvent<NNetClassifier::TEvNetClassifier::TEvClassifierUpdate>(handle);

            UNIT_ASSERT(event->NetDataUpdateTimestamp);
            UNIT_ASSERT(*event->NetDataUpdateTimestamp > TInstant::Zero());

            UNIT_ASSERT(event->Classifier);
            {
                const auto classificationResult = event->Classifier->ClassifyAddress("2a0d:d6c0:bbbb:bbbb:bbbb:bbbb:bbbb:bbbb");

                UNIT_ASSERT(classificationResult);
                UNIT_ASSERT_STRINGS_EQUAL(*classificationResult, datacenterLabel);
            }

            {
                const auto classificationResult = event->Classifier->ClassifyAddress("2b0d:d6c0:bbbb:bbbb:bbbb:bbbb:bbbb:bbbb");
                UNIT_ASSERT(!classificationResult);
            }
        }

        // check that ClusterTracker is up and running
        {
            const TActorId sender = actorSystem.AllocateEdgeActor();

            actorSystem.Send(
                IEventHandle::Create(NPQ::NClusterTracker::MakeClusterTrackerID(), sender,
                    NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe>()
            ));

            TAutoPtr<IEventHandle> handle;
            const auto event = actorSystem.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>(handle);

            UNIT_ASSERT(event->ClustersList);
            UNIT_ASSERT(event->ClustersList->Clusters.size());

            UNIT_ASSERT(event->ClustersListUpdateTimestamp);
            UNIT_ASSERT(*event->ClustersListUpdateTimestamp > TInstant::Zero());

            UNIT_ASSERT_STRINGS_EQUAL(event->ClustersList->Clusters.front().Name, "dc1");
        }
    }

    Y_UNIT_TEST(TestBaselineReturnsAllClusters) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tfancy_datacenter");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        {
            auto& actorSystem = server.ActorSystem();
            const TActorId sender = actorSystem.AllocateEdgeActor();
            actorSystem.Send(IEventHandle::Create(
                NPQ::NClusterTracker::MakeClusterTrackerID(),
                sender,
                NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe>()));
            TAutoPtr<IEventHandle> handle;
            const auto event = actorSystem.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate>(handle);
            UNIT_ASSERT(event->ClustersList);
            UNIT_ASSERT_VALUES_EQUAL(event->ClustersList->Clusters.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(event->ClustersList->Version, 1);

            const auto& dc1 = event->ClustersList->Clusters[0];
            UNIT_ASSERT_STRINGS_EQUAL(dc1.Name, "dc1");
            UNIT_ASSERT_STRINGS_EQUAL(dc1.Datacenter, "dc1");
            UNIT_ASSERT_STRINGS_EQUAL(dc1.Balancer, "localhost");
            UNIT_ASSERT(dc1.IsEnabled);
            UNIT_ASSERT(dc1.IsLocal);
            UNIT_ASSERT(!dc1.IsFnx);
            UNIT_ASSERT_VALUES_EQUAL(dc1.Weight, 1000);

            const auto& dc2 = event->ClustersList->Clusters[1];
            UNIT_ASSERT_STRINGS_EQUAL(dc2.Name, "dc2");
            UNIT_ASSERT_STRINGS_EQUAL(dc2.Datacenter, "dc2");
            UNIT_ASSERT_STRINGS_EQUAL(dc2.Balancer, "dc2.logbroker.yandex.net");
            UNIT_ASSERT(dc2.IsEnabled);
            UNIT_ASSERT(!dc2.IsLocal);
            UNIT_ASSERT(!dc2.IsFnx);
            UNIT_ASSERT_VALUES_EQUAL(dc2.Weight, 1000);
        }

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);

        ClusterInfo c1Info;
        c1Info.set_name("dc1");
        c1Info.set_endpoint("localhost");
        c1Info.set_available(true);

        ClusterInfo c2Info;
        c2Info.set_name("dc2");
        c2Info.set_endpoint("dc2.logbroker.yandex.net");
        c2Info.set_available(true);

        CheckReadDiscoveryHandlers(wrapper, c1Info, c2Info, 1);
        CheckWriteDiscoveryHandlers(wrapper, c1Info, c2Info, 1);

        {
            DiscoverClustersRequest request;
            request.add_read_sessions()->mutable_all_original();
            DiscoverClustersResult defaultResult;
            DiscoverClustersResult localhostResult;
            DiscoverClustersResult unknownResult;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, defaultResult), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, localhostResult, "localhost"), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, unknownResult, "sas.logbroker.yandex.net"), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(defaultResult.read_sessions_clusters(0).clusters_size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(localhostResult.read_sessions_clusters(0).clusters_size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(unknownResult.read_sessions_clusters(0).clusters_size(), 2);
        }

        server.PQClient().UpdateDC("dc1", true, false);
        wrapper.WaitForExactClustersDataVersion(2);

        {
            DiscoverClustersRequest request;
            request.add_read_sessions()->mutable_all_original();
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic12");
            writeSessionParams->set_source_id("topic1.log");
            writeSessionParams->set_partition_group(42);

            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.read_sessions_clusters_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters(0).clusters_size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(result.read_sessions_clusters(0).clusters_size(), 2);
            UNIT_ASSERT(!result.write_sessions_clusters(0).clusters(0).available() ||
                        !result.write_sessions_clusters(0).clusters(1).available());
            UNIT_ASSERT(result.read_sessions_clusters(0).clusters(0).available());
            UNIT_ASSERT(result.read_sessions_clusters(0).clusters(1).available());
        }
    }

    Y_UNIT_TEST(TestDiscoverClusters) {
        TPQCDServer server;

        const TString datacenterLabel = "fancy_datacenter";

        server.SetNetDataViaFile("::1/128\t" + datacenterLabel);

        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();

        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());

        constexpr i64 dcTestIterations = 4; // it's signed to avoid warnings
        for (size_t i = 1; i <= dcTestIterations; ++i) {
            wrapper.WaitForExactClustersDataVersion(i);

            ClusterInfo c1Info;
            c1Info.set_name("dc1");
            c1Info.set_endpoint("localhost");
            c1Info.set_available(true);

            ClusterInfo c2Info;
            c2Info.set_name("dc2");
            c2Info.set_endpoint("dc2.logbroker.yandex.net");
            c2Info.set_available(true);

            // atm it's impossible to disable reading
            CheckReadDiscoveryHandlers(wrapper, c1Info, c2Info, i);

            c1Info.set_available(i % 2);

            // only write discovery is affected
            CheckWriteDiscoveryHandlers(wrapper, c1Info, c2Info, i);

            server.PQClient().UpdateDC("dc1", true, !(i % 2));
        }
        {
            // test handle viewer
            auto responsePtr = server.HttpRequest("/actors/pqcd");
            const auto& response = *responsePtr->Get();

            UNIT_ASSERT(!response.Error);
            UNIT_ASSERT_STRINGS_EQUAL(response.Response->Status, "200");
            UNIT_ASSERT(response.Response->Body.Contains("dc1"));
            UNIT_ASSERT(response.Response->Body.Contains("dc2"));
            UNIT_ASSERT(response.Response->Body.Contains("NetClassifier"));
            UNIT_ASSERT(response.Response->Body.Contains("Clusters list"));
            UNIT_ASSERT(response.Response->Body.Contains("GOOD"));
        }

        UNIT_ASSERT_VALUES_EQUAL(server.ActorSystem().GetNodeCount(), 1);

        // counters values might be somehow higher since WaitForExactClustersDataVersion calls number is unpredictable
        // read check performs 4 calls, write check performs 2 calls. Also for each iteration WaitForExactClustersDataVersion is called at least once
        // therefore the final minimal expected calls number is (4 + 2 + 1) * dcTestIterations
        NPQ::NClusterDiscovery::NCounters::TClusterDiscoveryCounters counters(server.ServiceCounters(), nullptr, nullptr);
        UNIT_ASSERT_GE(counters.TotalRequestsCount->GetAtomic(), (4 + 2 + 1) * dcTestIterations);
        UNIT_ASSERT_GE(counters.SuccessfulRequestsCount->GetAtomic(), (3 + 1 + 1) * dcTestIterations);

        UNIT_ASSERT_VALUES_EQUAL(counters.DroppedRequestsCount->GetAtomic(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.HealthProbe->GetAtomic(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.FailedRequestsCount->GetAtomic(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.BadRequestsCount->GetAtomic(), 2 * dcTestIterations);

        UNIT_ASSERT_VALUES_EQUAL(counters.WriteDiscoveriesCount->GetAtomic(), 4 * dcTestIterations);
        UNIT_ASSERT_VALUES_EQUAL(counters.ReadDiscoveriesCount->GetAtomic(), 3 * dcTestIterations);

        auto getTimesPrioritized = [&server](const TString& clusterName) {
            return server.ServiceCounters()->GetSubgroup("prioritized_cluster", clusterName)->GetCounter("TimesPrioritizedForWrite", true)->GetAtomic();
        };

        UNIT_ASSERT_VALUES_EQUAL(getTimesPrioritized("dc1"), 1 * dcTestIterations);
        UNIT_ASSERT_VALUES_EQUAL(getTimesPrioritized("dc2"), 2 * dcTestIterations);

        // all requests are expected to come from a certain dc since the locality of the test
        UNIT_ASSERT_VALUES_EQUAL(server.GetTimesResolvedByClassifier(datacenterLabel), counters.TotalRequestsCount->GetAtomic());

        auto snapshot = counters.DiscoveryWorkingDurationMs->Snapshot();

        size_t total = 0;
        for (size_t i = 0; i < snapshot->Count(); ++i) {
            total += snapshot->Value(i);
        }
        UNIT_ASSERT_VALUES_EQUAL(total, counters.TotalRequestsCount->GetAtomic() - counters.DroppedRequestsCount->GetAtomic());

        UNIT_ASSERT_VALUES_EQUAL(counters.InfracloudRequestsCount->GetAtomic(), 0);

        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CLIENT_PREFERENCE]->GetAtomic(), 1 * dcTestIterations);
        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CLIENT_LOCATION]->GetAtomic(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CONSISTENT_DISTRIBUTION]->GetAtomic(), 2 * dcTestIterations);
    }

    Y_UNIT_TEST(TestPrioritizeLocalDatacenter) {
        TPQCDServer server;

        const TString datacenterLabel = "dc2";

        server.SetNetDataViaFile("::1/128\t" + datacenterLabel);

        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();

        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());

        DiscoverClustersRequest request;
        {
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic");
           writeSessionParams->set_source_id("topic1.log");
           writeSessionParams->set_partition_group(42);
        }

        DiscoverClustersResult result;

        CallPQCDAndAssert(wrapper, request, result, 1, 1, 0);

        const auto& writeSessionClusters = result.write_sessions_clusters(0);
        UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 2);

        UNIT_ASSERT_STRINGS_EQUAL(writeSessionClusters.clusters(0).name(), datacenterLabel);

        UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.primary_cluster_selection_reason(), WriteSessionClusters::CLIENT_LOCATION);

        NPQ::NClusterDiscovery::NCounters::TClusterDiscoveryCounters counters(server.ServiceCounters(), nullptr, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CLIENT_LOCATION]->GetAtomic(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CONSISTENT_DISTRIBUTION]->GetAtomic(), 0);
    }

    Y_UNIT_TEST(TestUnavailableWithoutNetClassifier) {
        TPQCDServer server;

        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();

        auto& actorSystem = server.ActorSystem();
        // check that NetClassifier instance is initialized with null
        {
            const TActorId sender = actorSystem.AllocateEdgeActor();

            actorSystem.Send(
                IEventHandle::Create(NNetClassifier::MakeNetClassifierID(), sender,
                    NActors::NewEvent<NNetClassifier::TEvNetClassifier::TEvSubscribe>()
            ));

            TAutoPtr<IEventHandle> handle;
            const auto event = actorSystem.GrabEdgeEvent<NNetClassifier::TEvNetClassifier::TEvClassifierUpdate>(sender);
            UNIT_ASSERT(!event->Get()->Classifier);
        }

        server.EnsureServiceUnavailability();
    }

    Y_UNIT_TEST(TestUnavailableWithoutClustersList) {
        TPQCDServer server;

        server.SetNetDataViaFile("::1/128\tdc1");

        server.Run();

        server.EnsureServiceUnavailability();
    }

    Y_UNIT_TEST(TestUnavailableWithoutBoth) {
        TPQCDServer server;

        server.Run();

        server.EnsureServiceUnavailability();
    }

    Y_UNIT_TEST(TestCloudClientsAreConsistentlyDistributed) {
        TPQCDServer server;

        auto& cloudNets = *server.MutableSettings().PQClusterDiscoveryConfig.MutableCloudNetData();
        auto& subnet = *cloudNets.AddSubnets();
        subnet.SetMask("::1/128");
        subnet.SetLabel("cloudnets");

        server.SetNetDataViaFile("::1/128\tdc2");

        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();

        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());

        DiscoverClustersRequest request;
        {
           auto* writeSessionParams = request.add_write_sessions();
           writeSessionParams->set_topic("topic12");
           writeSessionParams->set_source_id("topic1.log");
        }

        DiscoverClustersResult result;

        CallPQCDAndAssert(wrapper, request, result, 1, 1, 0);

        const auto& writeSessionClusters = result.write_sessions_clusters(0);
        UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 2);

        UNIT_ASSERT_STRINGS_EQUAL(writeSessionClusters.clusters(0).name(), "dc1");

        UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.primary_cluster_selection_reason(), WriteSessionClusters::CONSISTENT_DISTRIBUTION);

        NPQ::NClusterDiscovery::NCounters::TClusterDiscoveryCounters counters(server.ServiceCounters(), nullptr, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(counters.InfracloudRequestsCount->GetAtomic(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.GetTimesResolvedByClassifier("dc2"), 1);

        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CLIENT_LOCATION]->GetAtomic(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PrimaryClusterSelectionReasons[WriteSessionClusters::CONSISTENT_DISTRIBUTION]->GetAtomic(), 1);
    }

    static TVector<TString> ReadClusterNames(const DiscoverClustersResult& result) {
        TVector<TString> names;
        UNIT_ASSERT_VALUES_EQUAL(result.read_sessions_clusters_size(), 1);
        for (const auto& cluster : result.read_sessions_clusters(0).clusters()) {
            names.push_back(cluster.name());
        }
        Sort(names);
        return names;
    }

    static DiscoverClustersRequest AllOriginalRequest() {
        DiscoverClustersRequest request;
        request.add_read_sessions()->mutable_all_original();
        return request;
    }

    static bool RequestGetClustersListSuccess(TTestActorRuntime& actorSystem) {
        const TActorId sender = actorSystem.AllocateEdgeActor();
        actorSystem.Send(IEventHandle::Create(
            NPQ::NClusterTracker::MakeClusterTrackerID(),
            sender,
            NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList>()));
        TAutoPtr<IEventHandle> handle;
        const auto* event = actorSystem.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse>(handle);
        UNIT_ASSERT(event);
        return event->Success;
    }

    static bool WaitForGetClustersListFailure(TTestActorRuntime& actorSystem, size_t attempts = 40) {
        for (size_t i = 0; i < attempts; ++i) {
            if (!RequestGetClustersListSuccess(actorSystem)) {
                return true;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        return false;
    }

    // Version 1 is published in the same handler that starts CREATE TABLE Balancer.
    static void WaitUntilBalancerTableCreated(TPQCDServer& server) {
        for (size_t i = 0; i < 40; ++i) {
            if (server.PQClient().TryRunYqlDataQuery("SELECT name, clusters FROM `/Root/PQ/Config/V2/Balancer`;").Defined()) {
                return;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Balancer table was not created");
    }

    // In-flight list can take ~4s to report the drop; recreation starts only after that.
    static void WaitUntilDroppedTableRecreated(TPQCDServer& server, const TString& selectQuery, const char* failureMessage) {
        for (size_t i = 0; i < 200; ++i) {
            if (server.PQClient().TryRunYqlDataQuery(selectQuery).Defined()) {
                UNIT_ASSERT(WaitForGetClustersListFailure(server.ActorSystem()));
                return;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL(failureMessage);
    }

    Y_UNIT_TEST(TestTrackerCreatesMissingClusterTable) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().MkDir("/Root/PQ", "Config");
        server.PQClient().MkDir("/Root/PQ/Config", "V2");

        for (size_t i = 0; i < 40; ++i) {
            auto clusterTable = server.PQClient().TryRunYqlDataQuery(
                "SELECT name, balancer, local, enabled, weight FROM `/Root/PQ/Config/V2/Cluster`;");
            auto versionsTable = server.PQClient().TryRunYqlDataQuery(
                "SELECT name, version FROM `/Root/PQ/Config/V2/Versions`;");
            if (clusterTable.Defined() && versionsTable.Defined()) {
                auto kikimrHost = server.PQClient().TryRunYqlDataQuery(
                    "SELECT kikimrHost FROM `/Root/PQ/Config/V2/Cluster`;");
                UNIT_ASSERT(kikimrHost.Defined());
                UNIT_ASSERT(WaitForGetClustersListFailure(server.ActorSystem()));

                server.PQClient().InitDCs();
                server.WaitUntilHealthy();

                TFancyGRpcWrapper wrapper(server.GrpcPort());
                wrapper.WaitForExactClustersDataVersion(1);
                DiscoverClustersResult result;
                UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
                return;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("Cluster or Versions table was not created");
    }

    Y_UNIT_TEST(TestTrackerMigratesOldClusterSchema) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        auto clusterTable = server.PQClient().RunYqlDataQuery("SELECT name, balancer, local, enabled, weight FROM `/Root/PQ/Config/V2/Cluster`;");
        UNIT_ASSERT(clusterTable.Defined());
        auto fnxColumn = server.PQClient().TryRunYqlDataQuery("SELECT fnx FROM `/Root/PQ/Config/V2/Cluster`;");
        UNIT_ASSERT(!fnxColumn.Defined());
        auto balancerTable = server.PQClient().RunYqlDataQuery("SELECT name, clusters FROM `/Root/PQ/Config/V2/Balancer`;");
        UNIT_ASSERT(balancerTable.Defined());

        server.PQClient().CheckClustersList(&server.ActorSystem(), false);

        {
            auto& actorSystem = server.ActorSystem();
            const TActorId sender = actorSystem.AllocateEdgeActor();
            actorSystem.Send(IEventHandle::Create(
                NPQ::NClusterTracker::MakeClusterTrackerID(),
                sender,
                NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList>()));
            TAutoPtr<IEventHandle> handle;
            const auto event = actorSystem.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse>(handle);
            UNIT_ASSERT(event->Success);
            UNIT_ASSERT(event->ClustersList);
            UNIT_ASSERT_VALUES_EQUAL(event->ClustersList->Clusters.size(), 2);
            UNIT_ASSERT(event->ClustersList->DebugString().Contains("dc1"));
        }

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestTrackerAcceptsPreMigratedSchema) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().MkDir("/Root/PQ", "Config");
        server.PQClient().MkDir("/Root/PQ/Config", "V2");
        server.PQClient().RunYqlSchemeQuery(R"___(
            CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Cluster` (
                name Utf8,
                balancer Utf8,
                local Bool,
                enabled Bool,
                weight Uint64,
                PRIMARY KEY (name)
            );
            CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Balancer` (
                name Utf8,
                clusters Utf8,
                PRIMARY KEY (name)
            );
            CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Versions` (
                name Utf8,
                version Int64,
                PRIMARY KEY (name)
            );
        )___");
        server.PQClient().RunYqlDataQuery(R"___(
            UPSERT INTO `/Root/PQ/Config/V2/Cluster` (name, balancer, local, enabled, weight) VALUES
                ("dc1", "localhost", true, true, 1000),
                ("dc2", "dc2.logbroker.yandex.net", false, true, 1000);
            UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) VALUES ("Cluster", 1), ("Topics", 0);
        )___");

        server.WaitUntilHealthy();
        server.PQClient().CheckClustersList(&server.ActorSystem(), false);

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestFnxHiddenUnlessBalancerMatches) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);

        server.PQClient().UpsertCluster("myt", "myt.logbroker.yandex.net", false, true, 1000);
        wrapper.WaitForExactClustersDataVersion(2);

        auto assertOrdinaryOnly = [&](const TString& authority) {
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result, authority), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL_C(
                ReadClusterNames(result),
                (TVector<TString>{"dc1", "dc2"}),
                TStringBuilder() << "authority=" << authority << " version=" << result.version());
        };
        auto assertWithMyt = [&](const TString& authority) {
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result, authority), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2", "myt"}));
        };

        // A balancer list does not make a cluster FNX.
        assertWithMyt({});
        assertWithMyt("localhost");
        server.PQClient().UpsertBalancer("logbroker-fnx.yandex.net", "myt", 1);
        wrapper.WaitForExactClustersDataVersion(3);
        assertWithMyt({});
        assertWithMyt("logbroker-fnx.yandex.net");

        server.PQClient().RunYqlSchemeQuery("ALTER TABLE `/Root/PQ/Config/V2/Cluster` ADD COLUMN fnx Bool;");
        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Cluster` SET fnx = true WHERE name = \"myt\";\n"
            "UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) "
            "SELECT name, version + 1 FROM `/Root/PQ/Config/V2/Versions` WHERE name == \"Cluster\";");
        wrapper.WaitForExactClustersDataVersion(4);

        assertOrdinaryOnly("logbroker.yandex.net");
        assertOrdinaryOnly("localhost");
        assertOrdinaryOnly("sas.logbroker.yandex.net");
        assertOrdinaryOnly({});
        // Reads follow the account, not :authority. Without a database, FNX stays hidden.
        assertOrdinaryOnly("logbroker-fnx.yandex.net");
        assertOrdinaryOnly("LOGBROKER-FNX.YANDEX.NET:2135");

        server.PQClient().RunYqlSchemeQuery(
            "CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Account` ("
            "name Utf8, readClusters Utf8, writeClusters Utf8, version Int64, PRIMARY KEY (name));");
        server.PQClient().RunYqlDataQuery(
            "UPSERT INTO `/Root/PQ/Config/V2/Account` (name, readClusters, writeClusters, version) "
            "VALUES (\"prod\", \"\", \"myt\", 1);");
        wrapper.WaitForExactClustersDataVersion(5);
        {
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(
                wrapper.PerformRpc(AllOriginalRequest(), result, "localhost", "/Root/prod"),
                Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2", "myt"}));
            UNIT_ASSERT_VALUES_EQUAL(
                wrapper.PerformRpc(AllOriginalRequest(), result, "logbroker-fnx.yandex.net"),
                Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
        }

        {
            DiscoverClustersRequest request;
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic");
            writeSessionParams->set_source_id("topic1.log");
            writeSessionParams->set_preferred_cluster_name("myt");
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result, "logbroker-fnx.yandex.net"), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters(0).clusters(0).name(), "myt");
            UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters(0).clusters_size(), 3);
        }

        server.PQClient().UpsertBalancer("logbroker-fnx.yandex.net", "", 2);
        wrapper.WaitForExactClustersDataVersion(6);
        // Empty CSV leaves the fnx column set, so myt stays hidden.
        assertOrdinaryOnly("logbroker-fnx.yandex.net");
        assertOrdinaryOnly({});

        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Cluster` SET fnx = false WHERE name = \"myt\";\n"
            "UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) "
            "SELECT name, version + 1 FROM `/Root/PQ/Config/V2/Versions` WHERE name == \"Cluster\";");
        wrapper.WaitForExactClustersDataVersion(7);
        assertWithMyt("logbroker-fnx.yandex.net");
        assertWithMyt({});
    }

    Y_UNIT_TEST(TestGetClustersListWhileTrackerIsWaiting) {
        TPQCDServer server(false);
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run(false);

        UNIT_ASSERT(WaitForGetClustersListFailure(server.ActorSystem()));
    }

    Y_UNIT_TEST(TestWakeupsWhileQueryInFlight) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        auto& actorSystem = server.ActorSystem();
        const TActorId sender = actorSystem.AllocateEdgeActor();
        for (size_t i = 0; i < 32; ++i) {
            actorSystem.Send(IEventHandle::Create(
                NPQ::NClusterTracker::MakeClusterTrackerID(),
                sender,
                NActors::NewEvent<TEvents::TEvWakeup>()));
        }

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestUnexpectedQueryResponseIsIgnored) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        auto& actorSystem = server.ActorSystem();
        const TActorId sender = actorSystem.AllocateEdgeActor();
        auto resp = THolder<NKqp::TEvKqp::TEvQueryResponse>(NActors::NewEvent<NKqp::TEvKqp::TEvQueryResponse>());
        resp->Record.SetYdbStatus(Ydb::StatusIds::GENERIC_ERROR);
        actorSystem.Send(IEventHandle::Create(
            NPQ::NClusterTracker::MakeClusterTrackerID(),
            sender,
            resp.Release()));

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestGetClustersListWithoutClusterTable) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        UNIT_ASSERT(WaitForGetClustersListFailure(server.ActorSystem()));
        server.EnsureServiceUnavailability();
    }

    Y_UNIT_TEST(TestEmptyClusterTableKeepsServiceUnavailable) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs({});
        server.EnsureServiceUnavailability();

        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestTrackerDoesNotAlterClusterSchema) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        auto fnxColumn = server.PQClient().TryRunYqlDataQuery("SELECT fnx FROM `/Root/PQ/Config/V2/Cluster`;");
        UNIT_ASSERT(!fnxColumn.Defined());

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
    }

    Y_UNIT_TEST(TestTrackerRecreatesDroppedBalancerTable) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);
        WaitUntilBalancerTableCreated(server);

        server.PQClient().UpsertBalancer("logbroker-fnx.yandex.net", "myt", 1);
        wrapper.WaitForExactClustersDataVersion(2);

        DiscoverClustersResult beforeDrop;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), beforeDrop), Ydb::StatusIds::SUCCESS);
        const i64 versionBeforeDrop = beforeDrop.version();
        UNIT_ASSERT(versionBeforeDrop >= 2);

        server.PQClient().RunYqlSchemeQuery("DROP TABLE `/Root/PQ/Config/V2/Balancer`;");

        for (size_t i = 0; i < 40; ++i) {
            DiscoverClustersResult result;
            const auto status = wrapper.PerformRpc(AllOriginalRequest(), result);
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
            auto balancerTable = server.PQClient().TryRunYqlDataQuery("SELECT name, clusters FROM `/Root/PQ/Config/V2/Balancer`;");
            if (balancerTable.Defined()) {
                return;
            }
            UNIT_ASSERT(result.version() >= versionBeforeDrop);
            wrapper.Wait();
        }
        UNIT_FAIL("Balancer table was not recreated");
    }

    Y_UNIT_TEST(TestDroppedClusterTableFailsGetClustersList) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        server.PQClient().RunYqlSchemeQuery("DROP TABLE `/Root/PQ/Config/V2/Cluster`;");
        WaitUntilDroppedTableRecreated(
            server,
            "SELECT name, balancer, local, enabled, weight FROM `/Root/PQ/Config/V2/Cluster`;",
            "Cluster table was not recreated after DROP TABLE");
    }

    Y_UNIT_TEST(TestDroppedVersionsTableIsRecreated) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        server.PQClient().RunYqlSchemeQuery("DROP TABLE `/Root/PQ/Config/V2/Versions`;");
        WaitUntilDroppedTableRecreated(
            server,
            "SELECT name, version FROM `/Root/PQ/Config/V2/Versions`;",
            "Versions table was not recreated after DROP TABLE");
    }

    Y_UNIT_TEST(TestAllFnxClustersHiddenWithoutBalancer) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);
        WaitUntilBalancerTableCreated(server);

        server.PQClient().RunYqlSchemeQuery("ALTER TABLE `/Root/PQ/Config/V2/Cluster` ADD COLUMN fnx Bool;");
        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Cluster` SET fnx = true;\n"
            "UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) "
            "SELECT name, version + 1 FROM `/Root/PQ/Config/V2/Versions` WHERE name == \"Cluster\";");
        wrapper.WaitForExactClustersDataVersion(2);

        {
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.read_sessions_clusters(0).clusters_size(), 0);
        }
        {
            DiscoverClustersRequest request;
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic");
            writeSessionParams->set_source_id("topic1.log");
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters(0).clusters_size(), 0);
        }
        {
            DiscoverClustersRequest request;
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic");
            writeSessionParams->set_source_id("topic1.log");
            writeSessionParams->set_preferred_cluster_name("dc1");
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(TestClusterFnxColumnWithoutBalancer) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);

        server.PQClient().RunYqlSchemeQuery("ALTER TABLE `/Root/PQ/Config/V2/Cluster` ADD COLUMN fnx Bool;");
        server.PQClient().UpsertCluster("myt", "myt.logbroker.yandex.net", false, true, 1000);
        wrapper.WaitForExactClustersDataVersion(2);
        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Cluster` SET fnx = true WHERE name = \"myt\";\n"
            "UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) "
            "SELECT name, version + 1 FROM `/Root/PQ/Config/V2/Versions` WHERE name == \"Cluster\";");
        wrapper.WaitForExactClustersDataVersion(3);

        {
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(AllOriginalRequest(), result), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc1", "dc2"}));
        }

        server.PQClient().RunYqlSchemeQuery(
            "CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Account` ("
            "name Utf8, readClusters Utf8, writeClusters Utf8, version Int64, PRIMARY KEY (name));");
        server.PQClient().RunYqlDataQuery(
            "UPSERT INTO `/Root/PQ/Config/V2/Account` (name, readClusters, writeClusters, version) "
            "VALUES (\"prod\", \"dc2,myt\", \"myt\", 1);");
        wrapper.WaitForExactClustersDataVersion(4);
        {
            // myt from readClusters alone is ignored; it is readable through writeClusters.
            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(
                wrapper.PerformRpc(AllOriginalRequest(), result, {}, "/Root/prod"),
                Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ReadClusterNames(result), (TVector<TString>{"dc2", "myt"}));
        }
    }

    using TWriteWeights = absl::flat_hash_map<TString, ui64>;

    // Polls the tracker until the account has the expected write lists and weights.
    static void WaitForAccountWriteWeights(
        TTestActorRuntime& actorSystem, const TString& account, const TWriteWeights& expected)
    {
        TWriteWeights last;
        for (size_t i = 0; i < 100; ++i) {
            const TActorId sender = actorSystem.AllocateEdgeActor();
            actorSystem.Send(IEventHandle::Create(
                NPQ::NClusterTracker::MakeClusterTrackerID(),
                sender,
                NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList>()));
            TAutoPtr<IEventHandle> handle;
            const auto* event = actorSystem.GrabEdgeEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse>(handle);
            UNIT_ASSERT(event);
            if (event->Success && event->ClustersList) {
                const auto it = event->ClustersList->Accounts.find(account);
                if (it != event->ClustersList->Accounts.end()) {
                    UNIT_ASSERT(it->second.Write.contains("dc1"));
                    last = it->second.WriteWeights;
                    if (last == expected) {
                        return;
                    }
                }
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("account " << account << " write weights were not updated, last size " << last.size());
    }

    Y_UNIT_TEST(TestTrackerReadsAccountWriteWeights) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);

        // An Account table that CM has not migrated yet: lists are read, weights stay empty.
        server.PQClient().RunYqlSchemeQuery(
            "CREATE TABLE IF NOT EXISTS `/Root/PQ/Config/V2/Account` ("
            "name Utf8, readClusters Utf8, writeClusters Utf8, version Int64, PRIMARY KEY (name));");
        server.PQClient().RunYqlDataQuery(
            "UPSERT INTO `/Root/PQ/Config/V2/Account` (name, readClusters, writeClusters, version) "
            "VALUES (\"prod\", \"dc1,dc2\", \"dc1,dc2\", 1);");
        wrapper.WaitForExactClustersDataVersion(2);
        WaitForAccountWriteWeights(server.ActorSystem(), "prod", {});

        server.PQClient().RunYqlSchemeQuery("ALTER TABLE `/Root/PQ/Config/V2/Account` ADD COLUMN writeWeights Utf8;");
        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Account` SET writeWeights = \"dc1:2,dc2:4\", version = 2 "
            "WHERE name = \"prod\";");
        wrapper.WaitForExactClustersDataVersion(3);
        WaitForAccountWriteWeights(server.ActorSystem(), "prod", {{"dc1", 2}, {"dc2", 4}});

        // A change of the weights alone is published too.
        server.PQClient().RunYqlDataQuery(
            "UPDATE `/Root/PQ/Config/V2/Account` SET writeWeights = \"dc1:8,dc2:4\" WHERE name = \"prod\";");
        WaitForAccountWriteWeights(server.ActorSystem(), "prod", {{"dc1", 8}, {"dc2", 4}});

        // A populated Account table without version used to fail the explicit query and keep the cache.
        // SELECT A.* must do the same instead of parsing a missing column.
        server.PQClient().RunYqlSchemeQuery("DROP TABLE `/Root/PQ/Config/V2/Account`;");
        server.PQClient().RunYqlSchemeQuery(
            "CREATE TABLE `/Root/PQ/Config/V2/Account` ("
            "name Utf8, readClusters Utf8, writeClusters Utf8, PRIMARY KEY (name));");
        server.PQClient().RunYqlDataQuery(
            "UPSERT INTO `/Root/PQ/Config/V2/Account` (name, readClusters, writeClusters) "
            "VALUES (\"other\", \"dc1\", \"dc1\");\n"
            "UPSERT INTO `/Root/PQ/Config/V2/Versions` (name, version) "
            "SELECT name, version + 1 FROM `/Root/PQ/Config/V2/Versions` WHERE name == \"Cluster\";");
        wrapper.WaitForExactClustersDataVersion(4);
        WaitForAccountWriteWeights(server.ActorSystem(), "prod", {{"dc1", 8}, {"dc2", 4}});
        {
            const TActorId sender = server.ActorSystem().AllocateEdgeActor();
            server.ActorSystem().Send(IEventHandle::Create(
                NPQ::NClusterTracker::MakeClusterTrackerID(),
                sender,
                NActors::NewEvent<NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList>()));
            TAutoPtr<IEventHandle> handle;
            const auto* event = server.ActorSystem().GrabEdgeEvent<
                NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse>(handle);
            UNIT_ASSERT(event && event->Success && event->ClustersList);
            UNIT_ASSERT(!event->ClustersList->Accounts.contains("other"));
        }
    }

    Y_UNIT_TEST(TestPreferredClusterAlreadyFirst) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        DiscoverClustersRequest request;
        auto* writeSessionParams = request.add_write_sessions();
        writeSessionParams->set_topic("topic");
        writeSessionParams->set_source_id("topic1.log");
        writeSessionParams->set_preferred_cluster_name("dc1");

        DiscoverClustersResult result;
        UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(result.write_sessions_clusters(0).clusters(0).name(), "dc1");
        UNIT_ASSERT_VALUES_EQUAL(
            result.write_sessions_clusters(0).primary_cluster_selection_reason(),
            WriteSessionClusters::CLIENT_PREFERENCE);
    }

    Y_UNIT_TEST(TestLocalClusterOnly) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tfancy_datacenter");
        server.MutableSettings().FeatureFlags.SetEnablePQClusterDiscoveryLocalOnly(true);
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs(NPersQueueTests::DEFAULT_CLUSTERS_LIST, "dc1");
        server.WaitUntilHealthy();

        TFancyGRpcWrapper wrapper(server.GrpcPort());
        wrapper.WaitForExactClustersDataVersion(1);

        ClusterInfo c1Info;
        c1Info.set_name("dc1");
        c1Info.set_endpoint("localhost");
        c1Info.set_available(true);

        {
            DiscoverClustersRequest request;
            request.add_read_sessions()->mutable_all_original();
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic12");
            writeSessionParams->set_source_id("topic1.log");
            writeSessionParams->set_partition_group(42);

            DiscoverClustersResult result;
            CallPQCDAndAssert(wrapper, request, result, 1, 1, 1);

            const auto& writeSessionClusters = result.write_sessions_clusters(0);
            UNIT_ASSERT_VALUES_EQUAL(writeSessionClusters.clusters_size(), 1);
            VerifyEqualClusterInfo(writeSessionClusters.clusters(0), c1Info);

            const auto& readSessionClusters = result.read_sessions_clusters(0);
            UNIT_ASSERT_VALUES_EQUAL(readSessionClusters.clusters_size(), 1);
            VerifyEqualClusterInfo(readSessionClusters.clusters(0), c1Info);
        }
        {
            DiscoverClustersRequest request;
            auto* writeSessionParams = request.add_write_sessions();
            writeSessionParams->set_topic("topic");
            writeSessionParams->set_source_id("topic1.log");
            writeSessionParams->set_preferred_cluster_name("dc2");

            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
        }
        {
            DiscoverClustersRequest request;
            auto* readSessionParams = request.add_read_sessions();
            readSessionParams->set_mirror_to_cluster("dc2");
            readSessionParams->set_topic("megatopic");

            DiscoverClustersResult result;
            UNIT_ASSERT_VALUES_EQUAL(wrapper.PerformRpc(request, result), Ydb::StatusIds::BAD_REQUEST);
        }
    }

    Y_UNIT_TEST(TestHealthAndPingPages) {
        TPQCDServer server;
        server.SetNetDataViaFile("::1/128\tdc1");
        server.Run();

        server.PQClient().InitRoot();
        server.PQClient().InitDCs();
        server.WaitUntilHealthy();

        {
            auto responsePtr = server.HttpRequest("/actors/pqcd/ping");
            const auto& response = *responsePtr->Get();
            UNIT_ASSERT(!response.Error);
            UNIT_ASSERT_STRINGS_EQUAL(response.Response->Status, "200");
        }
        {
            auto responsePtr = server.HttpRequest("/actors/pqcd/health");
            const auto& response = *responsePtr->Get();
            UNIT_ASSERT(!response.Error);
            UNIT_ASSERT_STRINGS_EQUAL(response.Response->Status, "200");
        }

        server.PQClient().UpdateDC("dc1", true, false);
        for (size_t i = 0; i < 40; ++i) {
            auto responsePtr = server.HttpRequest("/actors/pqcd/ping");
            const auto& response = *responsePtr->Get();
            if (!response.Error && response.Response->Status == "418") {
                return;
            }
            server.Wait();
        }
        UNIT_FAIL("local-disabled ping did not return 418");
    }
}

} // namespace NKikimr::NPQCDTests
