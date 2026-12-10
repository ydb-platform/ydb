#pragma once

#include "blobstorage_groupinfo_sets.h"

namespace NKikimr::NQuorum {

using TTopology = TBlobStorageGroupInfo::TTopology;
using TSubgroupVDisks = TBlobStorageGroupInfo::TSubgroupVDisks;
using TGroupVDisks = TBlobStorageGroupInfo::TGroupVDisks;
using TGroupFailDomains = TBlobStorageGroupInfo::TGroupFailDomains;
using EBlobState = TBlobStorageGroupInfo::EBlobState;

EBlobState GetOrdinaryBlobState(const TTopology& topology, const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
EBlobState GetOrdinaryBlobStateWithoutLayoutCheck(const TTopology& topology, const TSubgroupPartLayout& parts,
    const TSubgroupVDisks& failedDisks);
ui32 GetOrdinaryPartsToResurrect(const TTopology& topology, const TSubgroupPartLayout& parts, ui32 idxInSubgroup);

EBlobState GetMirror3of4BlobState(const TTopology& topology, const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
ui32 GetMirror3of4PartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup);

bool CheckMirror3dcFailModelForSubgroup(const TSubgroupVDisks& failedDisks);
bool CheckMirror3dcFailModelForGroupDomains(const TGroupFailDomains& failedDomains);
bool CheckMirror3dcQuorumForSubgroup(const TSubgroupVDisks& disks);
bool IsMirror3dcDegraded(const TGroupVDisks& failedDisks);
EBlobState GetMirror3dcBlobState(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks);
ui32 GetMirror3dcPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup);

} // NKikimr::NQuorum
