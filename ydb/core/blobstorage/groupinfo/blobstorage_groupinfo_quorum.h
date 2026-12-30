#pragma once

#include "blobstorage_groupinfo_sets.h"

namespace NKikimr::NQuorum {

using TTopology = TBlobStorageGroupInfo::TTopology;
using TSubgroupVDisks = TBlobStorageGroupInfo::TSubgroupVDisks;
using TGroupVDisks = TBlobStorageGroupInfo::TGroupVDisks;
using TGroupFailDomains = TBlobStorageGroupInfo::TGroupFailDomains;
using EBlobState = TBlobStorageGroupInfo::EBlobState;

EBlobState GetOrdinaryBlobState(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
EBlobState GetOrdinaryBlobStateWithoutLayoutCheck(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
ui32 GetOrdinaryPartsToResurrect(const TTopology& topology, const TSubgroupPartLayout& parts, ui32 idxInSubgroup);

EBlobState GetMirror3of4BlobState(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
ui32 GetMirror3of4PartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup);

bool CheckMirror3dcFailModelForSubgroup(const TSubgroupVDisks& failedDisks);
bool CheckMirror3dcFailModelForGroupDomains(const TGroupFailDomains& failedDomains);
bool CheckMirror3dcQuorumForSubgroup(const TSubgroupVDisks& disks);
// Without incremental source history the ReadWrite quorum must cover inherited metadata too.
bool CheckMirror3dcSnapshotQuorum(const TBlobStorageGroupInfo& info, const TGroupVDisks& peers,
        const TGroupVDisks& lostHull);
bool IsMirror3dcDegraded(const TGroupVDisks& failedDisks);
EBlobState GetMirror3dcBlobState(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);

} // NKikimr::NQuorum
