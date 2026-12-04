#pragma once

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_write_quorum.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

namespace NKikimr {

inline bool IsVDiskLeaderElectionRealmEligible(const TBlobStorageGroupInfo& info, ui32 realm) {
    // Realm roles are defined only for three-realm mirror-3-dc groups.
    return info.GetTopology().GetTotalFailRealmsNum() != 3 || !info.IsFailRealmExcluded(realm);
}

inline bool IsVDiskLeaderElectionEligible(const TBlobStorageGroupInfo& info, const TVDiskID& id,
        NKikimrBlobStorage::EVDiskStatus status) {
    return (status == NKikimrBlobStorage::READY || status == NKikimrBlobStorage::REPLICATING)
        && IsVDiskLeaderElectionRealmEligible(info, id.FailRealm);
}

inline bool HasVDiskLeaderQuorum(const TBlobStorageGroupInfo& info,
        const TBlobStorageGroupInfo::TGroupVDisks& connected) {
    const auto& topology = info.GetTopology();
    if (connected.GetTopology() != &topology) {
        return false;
    }

    const bool hasStorageQuorum = info.Type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc
            && topology.GetTotalFailRealmsNum() == 3
        ? TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, connected)
        : topology.GetQuorumChecker().CheckQuorumForGroup(connected);
    if (!hasStorageQuorum) {
        return false;
    }

    ui32 eligible = 0;
    ui32 votes = 0;
    for (const auto& disk : info.GetVDisks()) {
        const TVDiskID id = info.GetVDiskId(disk.OrderNumber);
        if (!IsVDiskLeaderElectionRealmEligible(info, id.FailRealm)) {
            continue;
        }
        ++eligible;
        votes += connected[disk.OrderNumber];
    }
    return votes * 2 > eligible;
}

} // namespace NKikimr
