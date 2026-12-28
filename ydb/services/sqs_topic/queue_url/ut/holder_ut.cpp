#include <ydb/services/sqs_topic/queue_url/holder/queue_url_holder.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr::NSqsTopic;

Y_UNIT_TEST_SUITE(SqsTopicQueueUrlHolder) {
    TString FullTopicPath(TString database, TString topicPath) {
        return MakeFullTopicPath({.Database = std::move(database), .TopicPath = std::move(topicPath), .Consumer = "c"});
    }

    Y_UNIT_TEST(RelativeTopicIsJoinedToDatabase) {
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root", "q"), "/Root/q");
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root", "dir/q"), "/Root/dir/q");
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root/db", "q"), "/Root/db/q");
    }

    Y_UNIT_TEST(AbsoluteTopicInsideDatabaseIsKept) {
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root", "/Root/q"), "/Root/q");
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root/db", "/Root/db/dir/q"), "/Root/db/dir/q");
    }

    Y_UNIT_TEST(AbsoluteTopicOutsideDatabaseStaysInDatabase) {
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root", "/Root2/q"), "/Root/Root2/q");
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root", "/Other/q"), "/Root/Other/q");
        UNIT_ASSERT_VALUES_EQUAL(FullTopicPath("/Root/db", "/Root/q"), "/Root/db/Root/q");
    }
}
