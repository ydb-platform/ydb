#include "dst_creator.h"
#include "private_events.h"
#include "topic_mirror.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(DstTopicCreator) {
    void CheckTopicPreparation(bool federated, bool localClusterKnown = true, bool leadingSlash = true) {
        using namespace NPQ::NClusterTracker;

        TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(!federated);
        runtime.GetAppData().FeatureFlags.SetEnableRelativePaths(true);

        const auto parent = runtime.AllocateEdgeActor();
        const auto schemeCache = runtime.AllocateEdgeActor();
        const auto proxy = runtime.AllocateEdgeActor();
        const auto tracker = runtime.AllocateEdgeActor();
        const auto allocator = runtime.AllocateEdgeActor();
        const auto pipeCache = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), schemeCache);
        runtime.RegisterService(MakeClusterTrackerID(), tracker);
        runtime.RegisterService(MakeTxProxyID(), allocator);

        const TPathId domain(1, 1);
        NKikimrReplication::TConnectionParams connection;
        connection.SetEndpoint("source:2135");
        connection.SetDatabase("/Root/src");
        const auto creator = runtime.Register(CreateDstTopicCreator(parent, domain.OwnerId, proxy,
            "/Root/dst", domain, 1, 1, "/Root/src/topic",
            leadingSlash ? "/Root/dst/nested/topic" : "Root/dst/nested/topic",
            TTopicMirrorSettings(connection, "/Root/src/topic", "mirror-consumer")));

        auto navigate = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(schemeCache);
        auto request = std::move(navigate->Get()->Request);
        auto& entry = request->ResultSet.front();
        entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
        entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(domain, domain);
        runtime.Send(creator, schemeCache, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(std::move(request)));

        auto describe = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeTopicRequest>(proxy);
        Ydb::Topic::DescribeTopicResult topic;
        (*topic.mutable_attributes())["_federation_account"] = "account";
        topic.mutable_partitioning_settings()->set_min_active_partitions(2);
        topic.mutable_retention_period()->set_seconds(3600);
        topic.set_partition_write_speed_bytes_per_second(1048576);
        topic.set_partition_total_read_speed_bytes_per_second(2097152);
        topic.add_consumers()->set_name(federated ? "shared/application" : "application");
        const TString publicMirrorConsumer = federated ? "shared/mirror-consumer" : "mirror-consumer";
        auto* mirrorConsumer = topic.add_consumers();
        mirrorConsumer->set_name(publicMirrorConsumer);
        mirrorConsumer->set_important(true);
        (*topic.mutable_attributes())["_ydb_replication_consumer"] = publicMirrorConsumer;
        runtime.Send(new IEventHandle(creator, proxy,
            new TEvYdbProxy::TEvDescribeTopicResponse(NYdb::NTopic::TDescribeTopicResult(
                NYdb::TStatus(NYdb::EStatus::SUCCESS, {}), std::move(topic))),
            0, describe->Cookie));

        if (federated) {
            auto getClusters = runtime.GrabEdgeEvent<TEvClusterTracker::TEvGetClustersList>(tracker);
            auto clusters = MakeIntrusive<TClustersList>();
            clusters->Clusters.push_back({.Name = "source-dc", .IsLocal = false});
            clusters->Clusters.push_back({.Name = "destination-dc", .IsLocal = true});
            if (localClusterKnown) {
                clusters->LocalCluster = &clusters->Clusters.back();
            }
            auto response = MakeHolder<TEvClusterTracker::TEvGetClustersListResponse>();
            response->ClustersList = std::move(clusters);
            runtime.Send(getClusters->Sender, tracker, response.Release());
        }

        if (!localClusterKnown) {
            auto result = runtime.GrabEdgeEvent<TEvPrivate::TEvCreateDstResult>(parent);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrScheme::StatusInvalidParameter);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Error, "Local DC option is mandatory");
            return;
        }

        runtime.GrabEdgeEvent<TEvTxUserProxy::TEvAllocateTxId>(allocator);
        NTxProxy::TTxProxyServices services;
        services.LeaderPipeCache = pipeCache;
        runtime.Send(creator, allocator, new TEvTxUserProxy::TEvAllocateTxIdResult(100, services, {}));

        auto proposal = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipeCache);
        UNIT_ASSERT_VALUES_EQUAL(proposal->Get()->Ev->Type(),
            NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType);
        const auto& tx = static_cast<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction*>(
            proposal->Get()->Ev.Get())->Record.GetTransaction(0);
        UNIT_ASSERT_VALUES_EQUAL(tx.GetWorkingDir(), "/Root/dst/nested");
        UNIT_ASSERT(tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreatePersQueueGroup);
        const auto& destination = tx.GetCreatePersQueueGroup();
        UNIT_ASSERT_VALUES_EQUAL(destination.GetName(), "topic");
        UNIT_ASSERT_VALUES_EQUAL(destination.GetTotalGroupCount(), 2);
        const auto& config = destination.GetPQTabletConfig();
        if (federated) {
            UNIT_ASSERT(config.GetLocalDC());
            UNIT_ASSERT_VALUES_EQUAL(config.GetDC(), "destination-dc");
        }
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationSourceConsumer(), "mirror-consumer");
        UNIT_ASSERT_VALUES_EQUAL(config.ConsumersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetConsumers(0).GetName(), "application");
        UNIT_ASSERT(!config.GetPartitionConfig().HasMirrorFrom());

        runtime.Send(creator, parent, new TEvents::TEvPoison());
    }

    Y_UNIT_TEST_TWIN(PrepareFederatedTopic, leadingSlash) {
        CheckTopicPreparation(true, true, leadingSlash);
    }

    Y_UNIT_TEST_TWIN(PrepareFirstClassTopic, leadingSlash) {
        CheckTopicPreparation(false, true, leadingSlash);
    }

    Y_UNIT_TEST(MissingLocalCluster) {
        CheckTopicPreparation(true, false);
    }

    Y_UNIT_TEST_TWIN(ExcludesReplicationConsumer, federated) {
        Ydb::Topic::DescribeTopicResult topic;
        const TString publicName = federated ? "shared/mirror-consumer" : "mirror-consumer";
        (*topic.mutable_attributes())["_ydb_replication_consumer"] = publicName;
        auto* replicationConsumer = topic.add_consumers();
        replicationConsumer->set_name(publicName);
        replicationConsumer->set_important(true);
        auto* applicationConsumer = topic.add_consumers();
        applicationConsumer->set_name("application");
        applicationConsumer->set_important(true);
        if (!federated) {
            // In first-class mode shared/ is a literal part of an unrelated name.
            topic.add_consumers()->set_name("shared/mirror-consumer");
        }

        const auto request = BuildTopicMirrorRequest(NYdb::NTopic::TTopicDescription(std::move(topic)), "mirror-consumer");
        UNIT_ASSERT(!request.attributes().contains("_ydb_replication_consumer"));
        UNIT_ASSERT_VALUES_EQUAL(request.consumers_size(), federated ? 1 : 2);
        UNIT_ASSERT_VALUES_EQUAL(request.consumers(0).name(), "application");
        UNIT_ASSERT(request.consumers(0).important());
        if (!federated) {
            UNIT_ASSERT_VALUES_EQUAL(request.consumers(1).name(), "shared/mirror-consumer");
        }
    }
}

} // namespace NKikimr::NReplication::NController
