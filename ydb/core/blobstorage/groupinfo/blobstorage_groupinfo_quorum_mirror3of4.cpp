#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

namespace NKikimr::NQuorum {

TBlobStorageGroupInfo::EBlobState GetMirror3of4BlobState(const TBlobStorageGroupInfo::TTopology& topology,
        const TSubgroupPartLayout& parts, const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) {
    if (!topology.CheckFailModelForSubgroup(failedDisks)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    } else if (auto [data, any] = parts.GetMirror3of4State(); data >= 3 && any >= 5) {
        return TBlobStorageGroupInfo::EBS_FULL;
    } else if (data) {
        return TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
    } else {
        return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
    }
}

ui32 GetMirror3of4PartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) {
    auto [data, any] = parts.GetMirror3of4State();
    if (!data) {
        return 0; // nowhere to restore from
    } else if (data < 3) {
        // not enough data parts -- we must restore them first
        if ((parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1)) & (1 << idxInSubgroup)) {
            return 0; // this disk already has data part and we can't help the group
        }
        return 1 << (idxInSubgroup & 1); // to fit this possible layout of parts over disks: 0 1 0 1 01 01 01 01
    } else if (any < 5) {
        // enough data parts, but not enough metadata ones
        if ((parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1) | parts.GetDisksWithPart(2)) & (1 << idxInSubgroup)) {
            return 0; // this disk already contains one part
        }
        return 1 << 2;
    } else {
        // full quorum
        return 0;
    }
}

} // NKikimr::NQuorum
