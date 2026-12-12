#include <ydb/services/sqs_topic/consumer_attributes.h>
#include <ydb/services/sqs_topic/queue_url/arn.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>

using namespace NKikimr::NSqsTopic;

Y_UNIT_TEST_SUITE(SqsTopicConsumerAttributes) {
    Y_UNIT_TEST_TWIN(CompareDeadLetterQueuePaths, enableRelativePaths) {
        NKikimr::TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableRelativePaths(enableRelativePaths);
        NKikimrPQ::TPQTabletConfig config;
        config.SetYdbDatabasePath("Root");
        NKikimrPQ::TPQTabletConfig::TConsumer consumer;
        consumer.SetMaxProcessingAttempts(5);
        const auto parse = [&](const TString& path) {
            const auto arn = MakeQueueArn(true, "region", "", {.Database = "Root", .TopicPath = path, .Consumer = "c"});
            google::protobuf::Map<TString, TString> attributes;
            attributes["RedrivePolicy"] = TStringBuilder() << R"({"maxReceiveCount":5,"deadLetterTargetArn":")" << arn << R"("})";
            return V1::ParseQueueAttributes(attributes, "q", "c", "Root", V1::EConsumerAttributeUsageTarget::Create);
        };
        const auto attributes = parse("dlq");
        UNIT_ASSERT_C(attributes, attributes.error());
        const auto encoded = parse("sqs://account/queue");
        UNIT_ASSERT_C(encoded, encoded.error());
        UNIT_ASSERT_VALUES_EQUAL(*encoded->DeadLetterQueue, "sqs://account/queue");
        const auto other = parse("/Other/dlq");
        UNIT_ASSERT_C(other, other.error());
        UNIT_ASSERT_VALUES_EQUAL(*other->DeadLetterQueue, "/Other/dlq");

        // CreateQueue describes the existing topic between parsing and comparing.
        actorSystem.AppData.FeatureFlags.SetEnableRelativePaths(!enableRelativePaths);
        consumer.SetDeadLetterQueue("dlq");
        UNIT_ASSERT(V1::CompareWithExistingQueueAttributes(config, consumer, *attributes).has_value());
        consumer.SetDeadLetterQueue("/Root/dlq");
        UNIT_ASSERT_VALUES_EQUAL(V1::CompareWithExistingQueueAttributes(config, consumer, *attributes).has_value(), enableRelativePaths);
        consumer.SetDeadLetterQueue("Root/dlq");
        UNIT_ASSERT_VALUES_EQUAL(V1::CompareWithExistingQueueAttributes(config, consumer, *attributes).has_value(), enableRelativePaths);
        consumer.SetDeadLetterQueue("/Other/dlq");
        UNIT_ASSERT(!V1::CompareWithExistingQueueAttributes(config, consumer, *attributes).has_value());
        consumer.SetDeadLetterQueue("/Root/Other/dlq");
        UNIT_ASSERT_VALUES_EQUAL(V1::CompareWithExistingQueueAttributes(config, consumer, *other).has_value(), enableRelativePaths);
    }
}
