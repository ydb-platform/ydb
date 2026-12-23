#include "ddisk_helpers.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

namespace NYdb::NBS::NBlockStore::NStorage {

bool TDDiskIdLess::operator()(const TDDiskId& lh, const TDDiskId& rh) const
{
    auto makeTuple = [](const TDDiskId& item)
    {
        return std::make_tuple(
            item.GetNodeId(),
            item.GetPDiskId(),
            item.GetDDiskSlotId());
    };
    return makeTuple(lh) < makeTuple(rh);
}

std::unique_ptr<NKikimr::NDDisk::TEvWritePersistentBuffersResult>
MakeWritePersistentBuffersResult(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E status,
    TStringBuf reason,
    std::span<const NKikimrBlobStorage::NDDisk::TDDiskId> pbufferIds)
{
    auto errorResponse =
        std::make_unique<NKikimr::NDDisk::TEvWritePersistentBuffersResult>();
    for (const auto& pbufferId: pbufferIds) {
        auto* res = errorResponse->Record.AddResult();
        *res->MutablePersistentBufferId() = pbufferId;
        SetErrorStatus(status, reason, *res->MutableResult());
    }
    return errorResponse;
}

std::unique_ptr<NKikimr::NDDisk::TEvWritePersistentBuffersResult>
MakeFailedIndirectWriteResult(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E status,
    TStringBuf reason,
    const NKikimrBlobStorage::NDDisk::TDDiskId& coordinatorId,
    const TSet<NKikimrBlobStorage::NDDisk::TDDiskId, TDDiskIdLess>& waitingIds)
{
    // The coordinator is among the waiting disks: it has not replied yet.
    const auto coordinator = waitingIds.find(coordinatorId);
    const bool coordinatorHasNotReplied = coordinator != waitingIds.end();

    auto errorResponse =
        std::make_unique<NKikimr::NDDisk::TEvWritePersistentBuffersResult>();
    for (auto it = waitingIds.begin(); it != waitingIds.end(); ++it) {
        auto* res = errorResponse->Record.AddResult();
        *res->MutablePersistentBufferId() = *it;

        // Without the coordinator's reply the disk gets "coordinator failed".
        if (coordinatorHasNotReplied && it != coordinator) {
            SetErrorStatus(
                NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
                CoordinatorFailedErrorMessage,
                *res->MutableResult());
        } else {
            SetErrorStatus(status, reason, *res->MutableResult());
        }
    }
    return errorResponse;
}

}   // namespace NYdb::NBS::NBlockStore::NStorage
