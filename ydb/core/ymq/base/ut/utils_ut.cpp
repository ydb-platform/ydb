#include <ydb/core/persqueue/public/mlp/mlp.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/ymq/base/utils.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/guid.h>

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
            TGUID guid;
            UNIT_ASSERT(GetGuid(first, guid));
            UNIT_ASSERT_VALUES_EQUAL(guid.AsGuidString(), first);
            UNIT_ASSERT_VALUES_EQUAL(ToMessageId(messageId, TopicIdentity(11, 22)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, TopicIdentity(11, 99)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(messageId, TopicIdentity(77, 22)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 4,
                .Offset = 17,
            }, TopicIdentity(11, 22)), first);
            UNIT_ASSERT_VALUES_UNEQUAL(ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = 18,
            }, TopicIdentity(11, 22)), first);
        }
    } // Y_UNIT_TEST_SUITE(ToMessageIdTest)

} // namespace NKikimr::NSQS
