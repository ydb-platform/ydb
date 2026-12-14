#include <ydb/core/ymq/actor/message_group_id.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {

    Y_UNIT_TEST_SUITE(MessageGroupIdForTopicWrite) {
        Y_UNIT_TEST(UnsetIsNotAPartitionKey) {
            TSendMessageRequest request;
            request.SetMessageBody("body");
            const auto groupId = MessageGroupIdForTopicWrite(request);
            UNIT_ASSERT(!groupId.has_value());
        }

        Y_UNIT_TEST(ExplicitValueIsAPartitionKey) {
            TSendMessageRequest request;
            request.SetMessageGroupId("group-a");
            const auto groupId = MessageGroupIdForTopicWrite(request);
            UNIT_ASSERT(groupId.has_value());
            UNIT_ASSERT_VALUES_EQUAL(*groupId, "group-a");
        }

        Y_UNIT_TEST(ExplicitEmptyStringIsAPartitionKey) {
            TSendMessageRequest request;
            request.SetMessageGroupId("");
            const auto groupId = MessageGroupIdForTopicWrite(request);
            UNIT_ASSERT(groupId.has_value());
            UNIT_ASSERT_VALUES_EQUAL(*groupId, "");
        }
    } // Y_UNIT_TEST_SUITE(MessageGroupIdForTopicWrite)

} // namespace NKikimr::NSQS
