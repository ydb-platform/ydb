#pragma once

#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/protos/blobstorage_ddisk.pb.h>

#include <util/generic/set.h>

#include <span>

namespace NYdb::NBS::NBlockStore::NStorage {

struct TDDiskIdLess
{
    using TDDiskId = NKikimrBlobStorage::NDDisk::TDDiskId;
    bool operator()(const TDDiskId& lhs, const TDDiskId& rhs) const;
};

////////////////////////////////////////////////////////////////////////////////

[[nodiscard]] std::unique_ptr<NKikimr::NDDisk::TEvWritePersistentBuffersResult>
MakeWritePersistentBuffersResult(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E status,
    TStringBuf reason,
    std::span<const NKikimrBlobStorage::NDDisk::TDDiskId> pbufferIds);

// Fails the waiting disks. If the coordinator has not replied, the others get
// "coordinator failed".
[[nodiscard]] std::unique_ptr<NKikimr::NDDisk::TEvWritePersistentBuffersResult>
MakeFailedIndirectWriteResult(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E status,
    TStringBuf reason,
    const NKikimrBlobStorage::NDDisk::TDDiskId& coordinatorId,
    const TSet<NKikimrBlobStorage::NDDisk::TDDiskId, TDDiskIdLess>& waitingIds);

}   // namespace NYdb::NBS::NBlockStore::NStorage
