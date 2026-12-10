#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

namespace NKikimr {
namespace {

class TQuorumCheckerMirror3of4 : public TQuorumCheckerBase {
public:
    bool CheckFailModelForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& failedSubgroupDisks) const override {
        return failedSubgroupDisks.GetNumSetItems() <= 2;
    }

    bool CheckFailModelForGroupDomains(const TBlobStorageGroupInfo::TGroupFailDomains& failedDomains) const override {
        return failedDomains.GetNumSetItems() <= 2;
    }

    bool CheckQuorumForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& subgroupDisks) const override {
        return CheckFailModelForSubgroup(~subgroupDisks);
    }

    bool CheckQuorumForGroupDomains(const TBlobStorageGroupInfo::TGroupFailDomains& domains) const override {
        return CheckFailModelForGroupDomains(~domains);
    }

    bool IsDegraded(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        const auto& domains = TBlobStorageGroupInfo::TGroupFailDomains::CreateFromGroupDiskSet(failedDisks,
            TBlobStorageGroupInfo::TGroupFailDomains::EDiskCondition::ANY);
        return domains.GetNumSetItems() == 2;
    }

    bool OneStepFromDegradedOrWorse(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        const auto& domains = TBlobStorageGroupInfo::TGroupFailDomains::CreateFromGroupDiskSet(failedDisks,
            TBlobStorageGroupInfo::TGroupFailDomains::EDiskCondition::ANY);
        return domains.GetNumSetItems() + 1 >= 2;
    }

    TBlobStorageGroupInfo::EBlobState GetBlobState(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        if (!CheckFailModelForSubgroup(failedDisks)) {
            return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
        } else if (auto [data, any] = parts.GetMirror3of4State(); data >= 3 && any >= 5) {
            return TBlobStorageGroupInfo::EBS_FULL;
        } else if (data) {
            return TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
        } else {
            return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
        }
    }

    TBlobStorageGroupInfo::EBlobState GetBlobStateWithoutLayoutCheck(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        return GetBlobState(parts, failedDisks);
    }

    ui32 GetPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const override {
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
};

} // anonymous namespace

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateMirror3of4QuorumChecker() {
    return std::make_unique<TQuorumCheckerMirror3of4>();
}

const TBlobStorageGroupInfo::IQuorumChecker& GetMirror3of4QuorumChecker() {
    static const TQuorumCheckerMirror3of4 checker;
    return checker;
}

} // NKikimr
