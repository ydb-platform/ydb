#include "topic_mirror.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(TopicMirror) {
    Y_UNIT_TEST_TWIN(ExcludesReplicationConsumerFromDescribeTopic, federated) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.PQConfig.SetTopicsAreFirstClassCitizen(!federated);

        const TString consumerName = "418f679f-30956441-c9607242-dbe280db";
        const TString publicName = federated ? "shared/" + consumerName : consumerName;

        // Check both positions: copying the last consumer is what was observed
        // on the cluster; removing the first must preserve the following readers.
        for (const bool replicationFirst : {false, true}) {
            NKikimrSchemeOp::TPersQueueGroupDescription source;
            auto* config = source.MutablePQTabletConfig();
            const auto addReplicationConsumer = [&] {
                auto* consumer = config->AddConsumers();
                consumer->SetName(consumerName);
                consumer->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);
                consumer->SetImportant(true);
            };
            if (replicationFirst) {
                addReplicationConsumer();
            }
            auto* reader = config->AddConsumers();
            reader->SetName("application");
            reader->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_STREAMING);
            reader->SetImportant(true);
            if (!federated) {
                // In first-class mode this is a distinct, ordinary consumer.
                auto* other = config->AddConsumers();
                other->SetName("shared/" + consumerName);
                other->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_STREAMING);
            }
            if (!replicationFirst) {
                addReplicationConsumer();
            }

            // Use the server's real conversion, rather than inventing the public
            // consumer name or replication attribute in a mocked SDK response.
            Ydb::Topic::DescribeTopicResult described;
            Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(FillTopicDescription(described, source, {}, Nothing(), status, error), error);
            const auto replication = described.attributes().find("_ydb_replication_consumer");
            UNIT_ASSERT(replication != described.attributes().end());
            UNIT_ASSERT_VALUES_EQUAL(replication->second, publicName);

            const auto request = BuildTopicMirrorRequest(
                NYdb::NTopic::TTopicDescription(std::move(described)), consumerName);

            UNIT_ASSERT(!request.attributes().contains("_ydb_replication_consumer"));
            UNIT_ASSERT_VALUES_EQUAL(request.consumers_size(), federated ? 1 : 2);
            UNIT_ASSERT_VALUES_EQUAL(request.consumers(0).name(), federated ? "shared/application" : "application");
            UNIT_ASSERT(request.consumers(0).important());
            UNIT_ASSERT(request.consumers(0).has_streaming_consumer_type());
            if (!federated) {
                UNIT_ASSERT_VALUES_EQUAL(request.consumers(1).name(), "shared/" + consumerName);
            }
        }
    }
}

} // namespace NKikimr::NReplication::NController
