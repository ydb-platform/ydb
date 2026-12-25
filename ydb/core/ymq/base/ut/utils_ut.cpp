#include <ydb/core/persqueue/public/mlp/mlp.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/ymq/base/utils.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {

    namespace {

        NPQ::NMLP::TTopicIdentity TopicIdentity(ui64 schemeshardId, ui64 pathId) {
            NKikimrSchemeOp::TDirEntry entry;
            entry.SetSchemeshardId(schemeshardId);
            entry.SetPathId(pathId);
            return NPQ::NMLP::TTopicIdentity::FromDirEntry(entry);
        }

    } // namespace

    Y_UNIT_TEST_SUITE(ToMessageIdTest) {
        Y_UNIT_TEST(TopicIdentitySeparatesSameOffset) {
            const NPQ::NMLP::TMessageId messageId{
                .PartitionId = 3,
                .Offset = 17,
            };
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, TopicIdentity(11, 22)), "85662e59-21a45d33-30000-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, TopicIdentity(11, 99)), "5774699-f72e21a5-30000-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, TopicIdentity(77, 22)), "33039062-1641f611-30000-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 4,
                .Offset = 17,
            }, TopicIdentity(11, 22)), "85662e59-21a45d33-40000-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = 18,
            }, TopicIdentity(11, 22)), "85662e59-21a45d33-30000-12");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = (1ULL << 32) + 17,
            }, TopicIdentity(11, 22)), "85662e59-21a45d33-30001-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = (1ULL << 48) + 17,
            }, TopicIdentity(11, 22)), "2a5eefc8-e898fed-30000-11");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = (1U << 16) + 3,
                .Offset = 17,
            }, TopicIdentity(11, 22)), "5b8ed6d9-2e15fec0-30000-11");
        }
    } // Y_UNIT_TEST_SUITE(ToMessageIdTest)

} // namespace NKikimr::NSQS
