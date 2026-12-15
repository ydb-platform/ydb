#include <ydb/public/sdk/cpp/src/client/persqueue_public/impl/persqueue_impl.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/control_plane.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::inline Dev::NPersQueue {
    namespace {

        template <class TRequest, class TSettings>
        void CheckWriteMode() {
            TSettings settings;
            for (const char* mode : {"prohibited", "available", "unavailable"}) {
                Ydb::PersQueue::V1::TopicSettings proto;
                (*proto.mutable_attributes())["_write_mode"] = mode;
                settings.SetSettings(TDescribeTopicResult::TTopicSettings(proto));

                const auto request = TPersQueueClient::TImpl::MakePropsCreateOrAlterRequest<TRequest>("topic", settings);
                UNIT_ASSERT_VALUES_EQUAL(request.settings().attributes().at("_write_mode"), mode);
            }

            // Reusing settings must not carry a previous mode into an unrelated request.
            settings.SetSettings(TDescribeTopicResult::TTopicSettings(Ydb::PersQueue::V1::TopicSettings{}));
            const auto request = TPersQueueClient::TImpl::MakePropsCreateOrAlterRequest<TRequest>("topic", settings);
            UNIT_ASSERT(!request.settings().attributes().contains("_write_mode"));
        }

    } // namespace

    Y_UNIT_TEST_SUITE(TPersQueueWriteMode) {
        Y_UNIT_TEST(CreateTopicPreservesWriteMode) {
            CheckWriteMode<Ydb::PersQueue::V1::CreateTopicRequest, TCreateTopicSettings>();
        }

        Y_UNIT_TEST(AlterTopicPreservesWriteMode) {
            CheckWriteMode<Ydb::PersQueue::V1::AlterTopicRequest, TAlterTopicSettings>();
        }

        Y_UNIT_TEST(ExplicitlyReopenTopic) {
            TAlterTopicSettings settings;
            settings.WriteMode("available");
            const auto request = TPersQueueClient::TImpl::MakePropsCreateOrAlterRequest<Ydb::PersQueue::V1::AlterTopicRequest>("topic", settings);
            UNIT_ASSERT_VALUES_EQUAL(request.settings().attributes().at("_write_mode"), "available");
        }
    } // Y_UNIT_TEST_SUITE(TPersQueueWriteMode)

} // namespace NYdb::inline Dev::NPersQueue
