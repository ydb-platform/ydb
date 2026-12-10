#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

namespace NKikimr {
namespace {

class TQuorumCheckerOrdinary : public TQuorumCheckerBase {
    const TBlobStorageGroupType Type;

public:
    explicit TQuorumCheckerOrdinary(TBlobStorageGroupType type)
        : Type(type)
    {}

    bool CheckFailModelForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& failedSubgroupDisks) const override {
        return failedSubgroupDisks.GetNumSetItems() <= Type.Handoff();
    }

    bool CheckFailModelForGroupDomains(const TBlobStorageGroupInfo::TGroupFailDomains& failedDomains) const override {
        return failedDomains.GetNumSetItems() <= Type.Handoff();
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
        return domains.GetNumSetItems() == Type.Handoff();
    }

    bool OneStepFromDegradedOrWorse(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        const auto& domains = TBlobStorageGroupInfo::TGroupFailDomains::CreateFromGroupDiskSet(failedDisks,
            TBlobStorageGroupInfo::TGroupFailDomains::EDiskCondition::ANY);
        return domains.GetNumSetItems() + 1 >= Type.Handoff();
    }

    TBlobStorageGroupInfo::EBlobState GetBlobState(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        if (!CheckFailModelForSubgroup(failedDisks)) {
            return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
        } else {
            ui32 effectiveReplicas = parts.CountEffectiveReplicas(Type);
            return failedDisks.GetTopology()->BlobState(effectiveReplicas, failedDisks.GetNumSetItems());
        }
    }

    TBlobStorageGroupInfo::EBlobState GetBlobStateWithoutLayoutCheck(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        if (!CheckFailModelForSubgroup(failedDisks)) {
            return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
        }

        ui32 effectiveReplicas = parts.CountEffectiveReplicas(Type);
        auto state = failedDisks.GetTopology()->BlobState(effectiveReplicas, failedDisks.GetNumSetItems());
        if (state == TBlobStorageGroupInfo::EBS_FULL) {
            return state;
        }

        ui32 distinctParts = parts.CountDistinctParts(Type);
        if (distinctParts < Type.MinimalRestorablePartCount()) {
            return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
        }

        return TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
    }

    ui32 GetPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const override {
        const ui32 effectiveReplicas = parts.CountEffectiveReplicas(Type);
        if (effectiveReplicas == Type.TotalPartCount()) {
            return 0; // full quorum of records
        } else if (effectiveReplicas < Type.MinimalRestorablePartCount()) {
            return 0; // no chance to restore this blob
        }

        // iterate over all possible parts and see if adding extra part increases effective replica count
        auto addsEffectiveReplicas = [&](ui32 part) {
            TSubgroupPartLayout temp(parts);
            temp.AddItem(idxInSubgroup, part, Type);
            const ui32 newEffectiveReplicas = temp.CountEffectiveReplicas(Type);
            Y_ABORT_UNLESS(newEffectiveReplicas == effectiveReplicas || newEffectiveReplicas == effectiveReplicas + 1);
            return newEffectiveReplicas > effectiveReplicas;
        };
        if (idxInSubgroup < Type.TotalPartCount()) {
            return addsEffectiveReplicas(idxInSubgroup) ? 1 << idxInSubgroup : 0;
        } else {
            for (ui32 part = 0; part < Type.TotalPartCount(); ++part) {
                if (addsEffectiveReplicas(part)) {
                    return 1 << part;
                }
            }
            return 0;
        }
    }
};

} // anonymous namespace

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateOrdinaryQuorumChecker(TBlobStorageGroupType type) {
    return std::make_unique<TQuorumCheckerOrdinary>(type);
}

const TBlobStorageGroupInfo::IQuorumChecker& GetOrdinaryQuorumChecker(TBlobStorageGroupType type) {
    switch (type.GetErasure()) {
        case TBlobStorageGroupType::ErasureNone: {
            static const TQuorumCheckerOrdinary checker(TBlobStorageGroupType::ErasureNone);
            return checker;
        }
        case TBlobStorageGroupType::Erasure4Plus2Block: {
            static const TQuorumCheckerOrdinary checker(TBlobStorageGroupType::Erasure4Plus2Block);
            return checker;
        }
        case TBlobStorageGroupType::Erasure8Plus2Block: {
            static const TQuorumCheckerOrdinary checker(TBlobStorageGroupType::Erasure8Plus2Block);
            return checker;
        }
        case TBlobStorageGroupType::Erasure4Plus3Block: {
            static const TQuorumCheckerOrdinary checker(TBlobStorageGroupType::Erasure4Plus3Block);
            return checker;
        }
        case TBlobStorageGroupType::Erasure3Plus3Block: {
            static const TQuorumCheckerOrdinary checker(TBlobStorageGroupType::Erasure3Plus3Block);
            return checker;
        }
        default:
            Y_ABORT("unexpected ordinary quorum checker erasure type %u", static_cast<ui32>(type.GetErasure()));
    }
}

} // NKikimr
