#include <ydb/public/sdk/cpp/src/client/persqueue_public/impl/persqueue_impl.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/control_plane.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::inline Dev::NPersQueue {
    namespace {

        template <class TRequest, class TSettings>
        void CheckTopicId() {
            Ydb::PersQueue::V1::TopicSettings proto;
            (*proto.mutable_attributes())["_id"] = "4294967297";
            const TDescribeTopicResult::TTopicSettings description(proto);
            UNIT_ASSERT(description.TopicId().has_value());
            UNIT_ASSERT_VALUES_EQUAL(*description.TopicId(), 4294967297ULL);

            TSettings settings;
            settings.SetSettings(description);
            const auto request = TPersQueueClient::TImpl::MakePropsCreateOrAlterRequest<TRequest>("topic", settings);
            UNIT_ASSERT_VALUES_EQUAL(request.settings().attributes().at("_id"), "4294967297");

            // Reusing settings for a topic without an ID must clear the previous binding.
            proto.clear_attributes();
            settings.SetSettings(TDescribeTopicResult::TTopicSettings(proto));
            const auto withoutId = TPersQueueClient::TImpl::MakePropsCreateOrAlterRequest<TRequest>("other", settings);
            UNIT_ASSERT(!withoutId.settings().attributes().contains("_id"));
        }

    } // namespace

    Y_UNIT_TEST_SUITE(TPersQueueTopicId) {
        Y_UNIT_TEST(CreateTopicPreservesTopicId) {
            CheckTopicId<Ydb::PersQueue::V1::CreateTopicRequest, TCreateTopicSettings>();
        }

        Y_UNIT_TEST(AlterTopicPreservesTopicId) {
            CheckTopicId<Ydb::PersQueue::V1::AlterTopicRequest, TAlterTopicSettings>();
        }

        Y_UNIT_TEST(EmptyTopicIdIsAbsent) {
            Ydb::PersQueue::V1::TopicSettings proto;
            (*proto.mutable_attributes())["_id"] = "";
            const TDescribeTopicResult::TTopicSettings description(proto);
            UNIT_ASSERT(!description.TopicId().has_value());
        }
    }

} // namespace NYdb::inline Dev::NPersQueue
