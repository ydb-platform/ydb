#pragma once

#include "blobstorage_groupinfo_sets.h"

namespace NKikimr {

class TQuorumCheckerBase : public TBlobStorageGroupInfo::IQuorumChecker {
public:
    bool CheckFailModelForGroup(const TBlobStorageGroupInfo::TGroupVDisks& failedGroupDisks) const override {
        return CheckFailModelForGroupDomains(TBlobStorageGroupInfo::TGroupFailDomains::CreateFromGroupDiskSet(
                failedGroupDisks, TBlobStorageGroupInfo::TGroupFailDomains::EDiskCondition::ANY));
    }

    bool CheckQuorumForGroup(const TBlobStorageGroupInfo::TGroupVDisks& groupDisks) const override {
        return CheckQuorumForGroupDomains(TBlobStorageGroupInfo::TGroupFailDomains::CreateFromGroupDiskSet(
                groupDisks, TBlobStorageGroupInfo::TGroupFailDomains::EDiskCondition::ALL));
    }
};

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateOrdinaryQuorumChecker(TBlobStorageGroupType type);
const TBlobStorageGroupInfo::IQuorumChecker& GetOrdinaryQuorumChecker(TBlobStorageGroupType type);

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateMirror3of4QuorumChecker();
const TBlobStorageGroupInfo::IQuorumChecker& GetMirror3of4QuorumChecker();

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateMirror3dcQuorumChecker(
        const TBlobStorageGroupInfo::TTopology& topology, const TMirror3dcGroupState& state);
const TBlobStorageGroupInfo::IQuorumChecker& GetMirror3dcQuorumChecker();

} // NKikimr
