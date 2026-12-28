#include <ydb/core/ymq/actor/create_topic_tx.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {

    Y_UNIT_TEST_SUITE(BuildCreateTopicTxTest) {
        Y_UNIT_TEST(AutopartitioningLimits) {
            TTopicParams params;
            params.MessageRetentionPeriod = 60;
            const auto request = BuildCreateTopicTx("/Root/SQS/user/queue", "v1", false, params);
            const auto& settings = request.partitioning_settings();
            UNIT_ASSERT_VALUES_EQUAL(settings.min_active_partitions(), 1);
            UNIT_ASSERT_VALUES_EQUAL(settings.max_active_partitions(), 100);
            UNIT_ASSERT_VALUES_EQUAL(settings.auto_partitioning_settings().strategy(), Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);
        }

        Y_UNIT_TEST(ProcessingTimeout) {
            const auto build = [](TMaybe<ui64> timeout) {
                TTopicParams params;
                params.MessageRetentionPeriod = 60;
                params.DefaultProcessingTimeoutSeconds = timeout;
                const auto request = BuildCreateTopicTx("/Root/SQS/user/queue", "v1", false, params);
                UNIT_ASSERT_VALUES_EQUAL(request.consumers_size(), 1);
                return request.consumers(0).shared_consumer_type();
            };

            UNIT_ASSERT(!build(Nothing()).has_default_processing_timeout());
            for (const ui64 timeout : {0, 45}) {
                const auto type = build(timeout);
                UNIT_ASSERT(type.has_default_processing_timeout());
                UNIT_ASSERT_VALUES_EQUAL(type.default_processing_timeout().seconds(), timeout);
            }
        }
    } // Y_UNIT_TEST_SUITE(BuildCreateTopicTxTest)

} // namespace NKikimr::NSQS
