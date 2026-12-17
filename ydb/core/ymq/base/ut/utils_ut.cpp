#include <ydb/core/persqueue/public/mlp/mlp.h>
#include <ydb/core/ymq/base/utils.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {

    Y_UNIT_TEST_SUITE(ToMessageIdTest) {
        Y_UNIT_TEST(TopicIdentitySeparatesSameOffset) {
            const NPQ::NMLP::TMessageId messageId{
                .PartitionId = 3,
                .Offset = 17,
            };
            const TString first = ToMessageId(messageId, 11, 22);
            UNIT_ASSERT_VALUES_EQUAL(first, "m-11-22-3-17");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, 11, 22), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, 11, 99), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, 77, 22), first);
        }
    } // Y_UNIT_TEST_SUITE(ToMessageIdTest)

} // namespace NKikimr::NSQS
