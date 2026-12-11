#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

namespace NKikimr::NQuorum {

TBlobStorageGroupInfo::EBlobState GetOrdinaryBlobState(const TSubgroupPartLayout& parts,
        const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) {
    if (!TBlobStorageGroupInfo::CheckGeometryFailModelForSubgroup(failedDisks)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    }
    const TBlobStorageGroupType type = failedDisks.GetTopology()->GType;
    const ui32 effectiveReplicas = parts.CountEffectiveReplicas(type);
    return TBlobStorageGroupInfo::BlobState(type, effectiveReplicas, failedDisks.GetNumSetItems());
}

TBlobStorageGroupInfo::EBlobState GetOrdinaryBlobStateWithoutLayoutCheck(const TSubgroupPartLayout& parts,
        const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) {
    if (!TBlobStorageGroupInfo::CheckGeometryFailModelForSubgroup(failedDisks)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    }

    const TBlobStorageGroupType type = failedDisks.GetTopology()->GType;
    const ui32 effectiveReplicas = parts.CountEffectiveReplicas(type);
    const auto state = TBlobStorageGroupInfo::BlobState(type, effectiveReplicas, failedDisks.GetNumSetItems());
    if (state == TBlobStorageGroupInfo::EBS_FULL) {
        return state;
    }

    const ui32 distinctParts = parts.CountDistinctParts(type);
    if (distinctParts < type.MinimalRestorablePartCount()) {
        return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
    }

    return TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
}

ui32 GetOrdinaryPartsToResurrect(const TBlobStorageGroupInfo::TTopology& topology,
        const TSubgroupPartLayout& parts, ui32 idxInSubgroup) {
    const TBlobStorageGroupType type = topology.GType;
    const ui32 effectiveReplicas = parts.CountEffectiveReplicas(type);
    if (effectiveReplicas == type.TotalPartCount()) {
        return 0; // full quorum of records
    } else if (effectiveReplicas < type.MinimalRestorablePartCount()) {
        return 0; // no chance to restore this blob
    }

    // iterate over all possible parts and see if adding extra part increases effective replica count
    auto addsEffectiveReplicas = [&](ui32 part) {
        TSubgroupPartLayout temp(parts);
        temp.AddItem(idxInSubgroup, part, type);
        const ui32 newEffectiveReplicas = temp.CountEffectiveReplicas(type);
        Y_ABORT_UNLESS(newEffectiveReplicas == effectiveReplicas || newEffectiveReplicas == effectiveReplicas + 1);
        return newEffectiveReplicas > effectiveReplicas;
    };
    if (idxInSubgroup < type.TotalPartCount()) {
        return addsEffectiveReplicas(idxInSubgroup) ? 1 << idxInSubgroup : 0;
    } else {
        for (ui32 part = 0; part < type.TotalPartCount(); ++part) {
            if (addsEffectiveReplicas(part)) {
                return 1 << part;
            }
        }
        return 0;
    }
}

} // NKikimr::NQuorum
