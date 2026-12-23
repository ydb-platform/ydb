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
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[2], 0x00030000);
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[3], 17);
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
            const TString highOffset = ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = (1ULL << 32) + 17,
            }, TopicIdentity(11, 22));
            UNIT_ASSERT(GetGuid(highOffset, guid));
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[2], 0x00030001);
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[3], 17);
            const TString wideOffset = ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = 3,
                .Offset = (1ULL << 48) + 17,
            }, TopicIdentity(11, 22));
            UNIT_ASSERT(GetGuid(wideOffset, guid));
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[2], 0x00030000);
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[3], 17);
            UNIT_ASSERT_VALUES_UNEQUAL(wideOffset, first);
            const TString widePartition = ToMessageId(NPQ::NMLP::TMessageId{
                .PartitionId = (1U << 16) + 3,
                .Offset = 17,
            }, TopicIdentity(11, 22));
            UNIT_ASSERT(GetGuid(widePartition, guid));
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[2], 0x00030000);
            UNIT_ASSERT_VALUES_EQUAL(guid.dw[3], 17);
            UNIT_ASSERT_VALUES_UNEQUAL(widePartition, first);
        }
    } // Y_UNIT_TEST_SUITE(ToMessageIdTest)

} // namespace NKikimr::NSQS
