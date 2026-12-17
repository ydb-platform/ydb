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
            const TString first = ToMessageId(messageId, TopicIdentity(11, 22));
            UNIT_ASSERT_VALUES_EQUAL(first, "m-11-22-3-17");
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, TopicIdentity(11, 22)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, TopicIdentity(11, 99)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, TopicIdentity(77, 22)), first);
        }
    } // Y_UNIT_TEST_SUITE(ToMessageIdTest)

} // namespace NKikimr::NSQS
