#include "ddisk_helpers.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage {

namespace {

////////////////////////////////////////////////////////////////////////////////

using TDDiskId = NKikimrBlobStorage::NDDisk::TDDiskId;
using TReplyStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;

TDDiskId MakeId(ui32 nodeId)
{
    TDDiskId id;
    id.SetNodeId(nodeId);
    id.SetPDiskId(1);
    id.SetDDiskSlotId(1);
    return id;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDDiskHelpersTest)
{
    Y_UNIT_TEST(ShouldBlameOnlyCoordinatorThatHasNotReplied)
    {
        const TSet<TDDiskId, TDDiskIdLess> waiting = {
            MakeId(1),
            MakeId(2),
            MakeId(3)};

        const auto response = MakeFailedIndirectWriteResult(
            TReplyStatus::OUTDATED,
            SessionBrokenErrorMessage,
            MakeId(2),
            waiting);

        UNIT_ASSERT_VALUES_EQUAL(3, response->Record.ResultSize());
        for (const auto& single: response->Record.GetResult()) {
            const auto& result = single.GetResult();
            if (single.GetPersistentBufferId().GetNodeId() == 2) {
                UNIT_ASSERT(result.GetStatus() == TReplyStatus::OUTDATED);
                UNIT_ASSERT_STRINGS_EQUAL(
                    SessionBrokenErrorMessage,
                    result.GetErrorReason());
            } else {
                UNIT_ASSERT(result.GetStatus() == TReplyStatus::ERROR);
                UNIT_ASSERT_STRINGS_EQUAL(
                    CoordinatorFailedErrorMessage,
                    result.GetErrorReason());
            }
        }
    }

    Y_UNIT_TEST(ShouldKeepReasonWhenCoordinatorReplied)
    {
        const TSet<TDDiskId, TDDiskIdLess> waiting = {MakeId(1), MakeId(3)};

        const auto response = MakeFailedIndirectWriteResult(
            TReplyStatus::OUTDATED,
            SessionBrokenErrorMessage,
            MakeId(2),
            waiting);

        UNIT_ASSERT_VALUES_EQUAL(2, response->Record.ResultSize());
        for (const auto& single: response->Record.GetResult()) {
            const auto& result = single.GetResult();
            UNIT_ASSERT(result.GetStatus() == TReplyStatus::OUTDATED);
            UNIT_ASSERT_STRINGS_EQUAL(
                SessionBrokenErrorMessage,
                result.GetErrorReason());
        }
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage
