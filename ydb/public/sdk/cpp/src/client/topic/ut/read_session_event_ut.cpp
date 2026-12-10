#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using TDataReceivedEvent = TReadSessionEvent::TDataReceivedEvent;

TDataReceivedEvent::TMessageInformation MessageInformation(uint64_t offset, uint64_t logicalMessageCount = 1) {
    return {offset, "", 0, TInstant::Zero(), TInstant::Zero(), nullptr, nullptr, 0, "", logicalMessageCount};
}

} // namespace

Y_UNIT_TEST_SUITE(DataReceivedEvent) {
    Y_UNIT_TEST(LogicalMessagesCountOfDecompressedEventIsItsSize) {
        std::vector<TDataReceivedEvent::TMessage> messages;
        for (const uint64_t offset : {0u, 1u, 5u, 6u}) {
            messages.emplace_back("", nullptr, MessageInformation(offset), nullptr);
        }
        const TDataReceivedEvent event(std::move(messages), {}, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(event.GetLogicalMessagesCount(), 4u);
    }

    Y_UNIT_TEST(LogicalMessagesCountOfCompressedEventSumsRangesAcrossGaps) {
        std::vector<TDataReceivedEvent::TCompressedMessage> messages;
        messages.emplace_back(ECodec::GZIP, "", MessageInformation(0), nullptr); // service message
        messages.emplace_back(ECodec::GZIP, "", MessageInformation(10, 3), nullptr);
        messages.emplace_back(ECodec::GZIP, "", MessageInformation(20, 5), nullptr);
        messages.emplace_back(ECodec::GZIP, "", MessageInformation(0), nullptr); // service message
        const TDataReceivedEvent event({}, std::move(messages), nullptr);

        UNIT_ASSERT_VALUES_EQUAL(event.GetMessagesCount(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetLogicalMessagesCount(), 10u);
    }

    Y_UNIT_TEST(LogicalMessagesCountOfEmptyEventIsZero) {
        const TDataReceivedEvent event({}, {}, nullptr);

        UNIT_ASSERT_VALUES_EQUAL(event.GetLogicalMessagesCount(), 0u);
    }
}

} // namespace NYdb::NTopic::NTests
