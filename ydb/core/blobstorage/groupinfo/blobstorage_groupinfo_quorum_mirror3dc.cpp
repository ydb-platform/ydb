#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

#include <bit>

namespace NKikimr {
namespace {

bool IsValidLayout(EMirror3dcLayout layout) {
    switch (layout) {
        case EMirror3dcLayout::LAYOUT_111_22:
        case EMirror3dcLayout::LAYOUT_11_2:
        case EMirror3dcLayout::LAYOUT_11:
        case EMirror3dcLayout::LAYOUT_22:
        case EMirror3dcLayout::LAYOUT_1:
        case EMirror3dcLayout::LAYOUT_2:
        case EMirror3dcLayout::LAYOUT_111:
            return true;
    }
    return false;
}

std::array<ui32, 3> CountFailedDomainsByRealm(const TBlobStorageGroupInfo::TGroupVDisks& disks) {
    using TFailDomains = TBlobStorageGroupInfo::TGroupFailDomains;
    const TFailDomains domains = TFailDomains::CreateFromGroupDiskSet(disks, TFailDomains::EDiskCondition::ANY);
    std::array<ui32, 3> counts{};
    for (ui32 realm = 0; realm < counts.size(); ++realm) {
        for (const auto& domain : disks.GetTopology()->FailRealms[realm].FailDomains) {
            counts[realm] += domains[domain.FailDomainOrderNumber];
        }
    }
    return counts;
}

std::array<ui32, 3> CountParts(const TSubgroupPartLayout& parts) {
    std::array<ui32, 3> copies{};
    for (ui32 part = 0; part < 3; ++part) {
        // GetDisksWithPart(part): bit d means subgroup disk d has this part.
        // Zero-based part indices match subgroup realm columns:
        //   part 0 -> disks 0, 3, 6 -> 0b001001001
        //   part 1 -> disks 1, 4, 7 -> 0b010010010
        //   part 2 -> disks 2, 5, 8 -> 0b100100100
        // Binary masks are shown from bit 8 (left) to bit 0 (right).
        // Shifting by part aligns its three valid positions with bits 0, 3, 6.
        // The mask removes other positions; popcount counts distinct valid copies.
        copies[part] = std::popcount((parts.GetDisksWithPart(part) >> part) & 0b001001001);
    }
    return copies;
}

} // anonymous namespace

TBlobStorageGroupInfo::TBlobQuorum::TBlobQuorum(const TMirror3dcFailRealmStates& realms,
        EMirror3dcGroupState state, TMirror3dcGroupLayouts layouts)
    : Realms(realms)
    , State(state)
    , Layouts(layouts)
{}

std::optional<TBlobStorageGroupInfo::TBlobQuorum> TBlobStorageGroupInfo::TBlobQuorum::TryCreate(
        const TMirror3dcFailRealmStates& realms, EMirror3dcGroupState state,
        EMirror3dcLayout writeLayout, EMirror3dcLayout ensuredLayout) {
    if (!IsValidMirror3dcGroupConfiguration({state, realms}) || !IsValidLayout(writeLayout) || !IsValidLayout(ensuredLayout)) {
        return std::nullopt;
    }
    auto layouts = *GetMirror3dcGroupLayouts(state);
    layouts.Write = writeLayout;
    layouts.Ensured = ensuredLayout;
    return TBlobQuorum(realms, state, layouts);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckCounts(const std::array<ui32, 3>& copies, EMirror3dcLayout layout, EParticipants participants) const {
    // Index is the required copy count; index 0 counts all realms of that role.
    std::array<ui32, 3> normal{};
    std::array<ui32, 3> recovering{};
    for (ui32 realm = 0; realm < 3; ++realm) {
        EMirror3dcFailRealmState role = Realms[realm];
        bool participates = participants == EParticipants::Read ? IsReadable(role) : IsWritable(role);
        if (!participates) {
            continue;
        }
        std::array<ui32, 3>& counts = IsRecovering(role) ? recovering : normal;
        for (ui32 minimum = 0; minimum <= 2; ++minimum) {
            counts[minimum] += copies[realm] >= minimum;
        }
    }
    const auto check = [&](ui32 requiredRealms, ui32 requiredCopies) {
        if (normal[0] >= requiredRealms) {
            // A layout that fits in included realms must be satisfied entirely by them.
            return normal[requiredCopies] >= requiredRealms;
        }
        // Otherwise every included realm must participate; recovering realms supply the rest.
        return normal[requiredCopies] == normal[0]
            && recovering[requiredCopies] >= requiredRealms - normal[0];
    };
    switch (layout) {
        case EMirror3dcLayout::LAYOUT_111_22:
            return check(3, 1) || check(2, 2);
        case EMirror3dcLayout::LAYOUT_11_2:
            return check(2, 1) || check(1, 2);
        case EMirror3dcLayout::LAYOUT_11:
            return check(2, 1);
        case EMirror3dcLayout::LAYOUT_22:
            return check(2, 2);
        case EMirror3dcLayout::LAYOUT_1:
            return check(1, 1);
        case EMirror3dcLayout::LAYOUT_2:
            return check(1, 2);
        case EMirror3dcLayout::LAYOUT_111:
            return check(3, 1);
    }
    Y_ABORT("Invalid layout"); // The factory rejects unknown enum values.
}

bool TBlobStorageGroupInfo::TBlobQuorum::HasStartupQuorum(const std::array<ui32, 3>& failed) const {
    if (CheckCounts(failed, Layouts.Ensured, EParticipants::Read)) {
        return false;
    }

    // Check the least available blob subgroup: up to three failed domains per realm.
    std::array<ui32, 3> available{};
    for (ui32 realm = 0; realm < Realms.size(); ++realm) {
        available[realm] = 3 - Min<ui32>(3, failed[realm]);
        if (State == NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1 && IsRecovering(Realms[realm])) {
            available[realm] = 0; // Startup requires both Included realms.
        }
    }
    return CheckCounts(available, Layouts.Write, EParticipants::Write);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckQuorumForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& disks) const {
    if (disks.GetNumBits() != 9) {
        return false;
    }
    std::array<ui32, 3> copies{};
    for (ui32 disk = 0; disk < 9; ++disk) {
        copies[disk % 3] += disks[disk];
    }
    return CheckCounts(copies, Layouts.Write, EParticipants::Write);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckFailModelForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const {
    if (failedDisks.GetNumBits() != 9) {
        return false;
    }
    std::array<ui32, 3> failed{};
    for (ui32 disk = 0; disk < 9; ++disk) {
        failed[disk % 3] += failedDisks[disk];
    }
    return HasStartupQuorum(failed);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckQuorumForLayout(const TSubgroupPartLayout& parts) const {
    // Existing copies in Leaving realms still contribute to the blob layout.
    if (State == NKikimrBlobStorage::TGroupState::DC_FAILURE) {
        return CheckCounts(CountParts(parts), Layouts.Write, EParticipants::Read);
    }
    return CheckWriteQuorumForLayout(parts);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckWriteQuorumForLayout(const TSubgroupPartLayout& parts) const {
    return CheckCounts(CountParts(parts), Layouts.Write, EParticipants::Write);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckEnsuredLayout(const TSubgroupPartLayout& parts, const TBlobStorageGroupInfo::TSubgroupVDisks& unknownDisks) const {
    if (unknownDisks.GetNumBits() != 9) {
        return false;
    }
    std::array<ui32, 3> possible = CountParts(parts);
    for (ui32 disk = 0; disk < 9; ++disk) {
        ui32 part = disk % 3;
        if (unknownDisks[disk] && !(parts.GetDisksWithPart(part) & (1u << disk))) {
            ++possible[part];
        }
    }
    return CheckCounts(possible, Layouts.Ensured, EParticipants::Read);
}

ui32 TBlobStorageGroupInfo::TBlobQuorum::GetPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const {
    Y_ABORT_UNLESS(idxInSubgroup < 9);
    EMirror3dcLayout durability = Layouts.Durability;
    std::array<ui32, 3> copies = CountParts(parts);
    ui32 localRealm = idxInSubgroup % 3;
    // Single-copy recovery states explicitly target R even when I already has a copy.
    bool durabilitySatisfied = !IsRecovering(Realms[localRealm]) && CheckCounts(copies, durability, EParticipants::Write);
    bool localPartAlreadyPresent = (parts.GetDisksWithPart(localRealm) & (1u << idxInSubgroup)) != 0;
    if (!IsMirror3dcReplicationTarget(State, Realms[localRealm]) || durabilitySatisfied || localPartAlreadyPresent) {
        return 0;
    }

    ui32 requiredRealms = 0;
    ui32 requiredCopies = 0;
    switch (durability) {
        case EMirror3dcLayout::LAYOUT_111:
            requiredRealms = 3;
            requiredCopies = 1;
            break;
        case EMirror3dcLayout::LAYOUT_11:
            requiredRealms = 2;
            requiredCopies = 1;
            break;
        case EMirror3dcLayout::LAYOUT_22:
            requiredRealms = 2;
            requiredCopies = 2;
            break;
        case EMirror3dcLayout::LAYOUT_1:
            requiredRealms = 1;
            requiredCopies = 1;
            break;
        case EMirror3dcLayout::LAYOUT_2:
            requiredRealms = 1;
            requiredCopies = 2;
            break;
        default:
            Y_ABORT("Unsupported mirror-3-dc durability layout");
    }
    ui32 diskIndexInRealm = idxInSubgroup / 3;
    if (diskIndexInRealm >= requiredCopies) {
        return 0;
    }
    ui32 includedRealms = 0;
    ui32 activeDisks = 0;
    for (ui32 realm = 0; realm < 3; ++realm) {
        includedRealms += IsIncluded(Realms[realm]);
        if (IsReadable(Realms[realm])) {
            activeDisks |= 0b001001001u << realm;
        }
    }
    bool includedRealmsCoverLayout = includedRealms >= requiredRealms;
    bool layoutRequiresMultipleRealms = requiredRealms > 1;
    bool skipRecoveringRealm = IsRecovering(Realms[localRealm])
        && layoutRequiresMultipleRealms && includedRealmsCoverLayout;
    ui32 present = parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1) | parts.GetDisksWithPart(2);
    bool hasActiveSource = (present & activeDisks) != 0;
    if (!hasActiveSource || skipRecoveringRealm) {
        return 0;
    }
    return copies[localRealm] < requiredCopies ? 1u << localRealm : 0;
}

// Uncertain disks include errors and NOT_YET replies.
TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::TBlobQuorum::GetBlobState(const TSubgroupPartLayout& parts,
        const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const {
    if (failedDisks.GetNumBits() != 9) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    }
    const ui32 present = parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1) | parts.GetDisksWithPart(2);
    bool hasCopy = false;
    std::array<ui32, 3> uncertain{};
    for (ui32 disk = 0; disk < 9; ++disk) {
        const ui32 realm = disk % 3;
        if (IsReadable(Realms[realm])) {
            // A mirror part can recover the blob even when stored in the wrong position.
            hasCopy |= bool(present & (1u << disk));
            uncertain[realm] += failedDisks[disk];
        }
    }

    // Absence is proved only if no minimum guaranteed layout fits on uncertain disks.
    if (CheckCounts(uncertain, Layouts.Ensured, EParticipants::Read)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    } else if (!hasCopy) {
        return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
    }

    return CheckQuorumForLayout(parts) ? TBlobStorageGroupInfo::EBS_FULL : TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
}

class TQuorumCheckerMirror3dc : public TQuorumCheckerBase {
    static bool CheckFailModel(ui32 num1, ui32 num2) {
        return num1 <= 2 && num2 <= 1;
    }

    static void CountSubgroupRealmStat(const auto& hasDisk, ui32 *num1, ui32 *num2) {
        for (ui32 realm = 0; realm < 3; ++realm) {
            ui32 num = 0;
            for (ui32 domain = 0; domain < 3; ++domain) {
                const ui32 nodeId = realm + domain * 3; // nodeId for blob must be consistent with blob mapper
                num += hasDisk(nodeId);
            }
            *num1 += num >= 1;
            *num2 += num >= 2;
        }
    }

    bool CheckFailModelForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& failedSubgroupDisks) const override {
        ui32 num1 = 0; // number of realms with at least one fail domain set
        ui32 num2 = 0; // number of realms with at least two fail domains set
        CountSubgroupRealmStat([&](ui32 disk) { return failedSubgroupDisks[disk]; }, &num1, &num2);
        return CheckFailModel(num1, num2);
    }

    bool CheckFailModelForGroupDomains(const TBlobStorageGroupInfo::TGroupFailDomains& failedDomains) const override {
        ui32 num1 = 0; // number of realms with at least one fail domain set
        ui32 num2 = 0; // number of realms with at least two fail domains set
        const auto* topology = failedDomains.GetTopology();
        for (const auto& realm : topology->FailRealms) {
            ui32 num = 0;
            for (const TBlobStorageGroupInfo::TFailDomain& domain : realm.FailDomains) {
                num += failedDomains[domain.FailDomainOrderNumber];
            }
            num1 += num >= 1;
            num2 += num >= 2;
        }
        return CheckFailModel(num1, num2);
    }

    static bool CheckSubgroupQuorum(const auto& hasDisk) {
        ui32 num1 = 0; // number of realms with at least one fail domain set
        ui32 num2 = 0; // number of realms with at least two fail domains set
        CountSubgroupRealmStat(hasDisk, &num1, &num2);
        return num1 == 3 || num2 == 2;
    }

    bool CheckQuorumForSubgroup(const TBlobStorageGroupInfo::TSubgroupVDisks& subgroupDisks) const override {
        return CheckSubgroupQuorum([&](ui32 disk) { return subgroupDisks[disk]; });
    }

    bool CheckQuorumForGroupDomains(const TBlobStorageGroupInfo::TGroupFailDomains& domains) const override {
        // treat all unset domains as failed ones -- and check if the subset fits the failure model
        return CheckFailModelForGroupDomains(~domains);
    }

    bool IsDegraded(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        ui32 num1 = 0; // number of realms with at least one fail domain
        for (const auto& realm : failedDisks.GetTopology()->FailRealms) {
            for (const auto& domain : realm.FailDomains) {
                for (const auto& disk : domain.VDisks) {
                    if (failedDisks[disk.OrderNumber]) {
                        ++num1;
                        goto quitIter;
                    }
                }
            }
quitIter:   ;
        }
        return num1 == 2; // two realms have faulty disks
    }

    bool OneStepFromDegradedOrWorse(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        return failedDisks.GetNumSetItems();
    }

    TBlobStorageGroupInfo::EBlobState GetBlobState(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        if (!CheckFailModelForSubgroup(failedDisks)) {
            return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
        } else {
            const TBlobStorageGroupInfo::TSubgroupVDisks& disksWithReplica = parts.GetInvolvedDisks(failedDisks.GetTopology());

            if (CheckQuorumForSubgroup(disksWithReplica)) {
                // we have all required replicas present in the parts set, so the blob is fully written
                return TBlobStorageGroupInfo::EBS_FULL;
            } else if (disksWithReplica) {
                // we have some disks with replicas, so data could be easily recovered if needed
                return TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
            } else {
                // we can't recover data
                return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
            }
        }
    }

    TBlobStorageGroupInfo::EBlobState GetBlobStateWithoutLayoutCheck(const TSubgroupPartLayout& parts,
            const TBlobStorageGroupInfo::TSubgroupVDisks& failedDisks) const override {
        return GetBlobState(parts, failedDisks);
    }

    ui32 GetPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const override {
        const ui32 disksWithReplica = parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1) | parts.GetDisksWithPart(2);
        const ui32 myRing = idxInSubgroup % 3;
        const ui32 disksWithPart = parts.GetDisksWithPart(myRing);
        if (!disksWithReplica) {
            return 0; // nowhere to resurrect from
        } else if (CheckSubgroupQuorum([&](ui32 disk) { return (disksWithReplica >> disk) & 1; })) {
            return 0; // full quorum of writes
        } else if (parts.GetDisksWithPart(myRing) & (1 << idxInSubgroup)) {
            return 0; // we already have a part
        }
        // filter out only parts on their respective disks to filter out possibly incorrectly written parts
        const ui32 numDisksWithPartInMyRing = std::popcount((disksWithPart >> myRing) & 0x49); // binary stencil 001001001
        // resurrect matching part if there are less than 2 parts in our datacenter
        return numDisksWithPartInMyRing < 2 ? 1 << myRing : 0;
    }

    const TBlobStorageGroupInfo::TTopology* Top = nullptr;
    std::optional<TBlobStorageGroupInfo::TBlobQuorum> GroupQuorum;

    bool CheckReadFailModelForGroup(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        if (Top && failedDisks.GetTopology() != Top) {
            return false;
        }
        if (!Top || Top->GetTotalFailRealmsNum() != 3) {
            return CheckFailModelForGroup(failedDisks);
        }
        using EParticipants = TBlobStorageGroupInfo::TBlobQuorum::EParticipants;
        return GroupQuorum && !GroupQuorum->CheckCounts(CountFailedDomainsByRealm(failedDisks),
            GroupQuorum->GetEnsuredLayout(), EParticipants::Read);
    }

    bool CheckStartupFailModelForGroup(const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) const override {
        if (Top && failedDisks.GetTopology() != Top) {
            return false;
        }
        if (!Top || Top->GetTotalFailRealmsNum() != 3) {
            return CheckFailModelForGroup(failedDisks);
        }
        return GroupQuorum && GroupQuorum->HasStartupQuorum(CountFailedDomainsByRealm(failedDisks));
    }

    bool CheckQuorumForFullSync(const TBlobStorageGroupInfo::TGroupVDisks& syncedDisks) const override {
        return GroupQuorum && syncedDisks.GetTopology() == Top && CheckStartupFailModelForGroup(~syncedDisks);
    }

    std::optional<TBlobStorageGroupInfo::TBlobQuorum> TryPrepareBlobQuorum(ui32 blobHash) const override {
        if (!GroupQuorum) {
            return std::nullopt;
        }
        auto quorum = *GroupQuorum;
        TBlobStorageGroupInfo::TOrderNums subgroup;
        Top->PickSubgroup(blobHash, subgroup);
        for (ui32 part = 0; part < quorum.Realms.size(); ++part) {
            quorum.Realms[part] = GroupQuorum->Realms[Top->GetVDiskId(subgroup[part]).FailRealm];
        }
        return quorum;
    }

public:
    TQuorumCheckerMirror3dc() = default;

    TQuorumCheckerMirror3dc(const TBlobStorageGroupInfo::TTopology& topology, const TMirror3dcGroupState& state)
        : Top(&topology)
    {
        if (topology.GetTotalFailRealmsNum() == 3 && IsValidMirror3dcGroupConfiguration({state.State, state.FailRealmStates})) {
            GroupQuorum = TBlobStorageGroupInfo::TBlobQuorum(state.FailRealmStates, state.State,
                *GetMirror3dcGroupLayouts(state.State));
        }
    }

    static bool CanHideEnsuredLayout(const TMirror3dcGroupConfiguration& config,
            const TBlobStorageGroupInfo::TGroupVDisks& uncertainDisks) {
        const auto* topology = uncertainDisks.GetTopology();
        if (topology->GType.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc
                || topology->GetTotalFailRealmsNum() != 3 || !IsValidMirror3dcGroupConfiguration(config)) {
            return true;
        }
        const TBlobStorageGroupInfo::TBlobQuorum quorum(config.Realms, config.State, *GetMirror3dcGroupLayouts(config.State));
        return quorum.CheckCounts(CountFailedDomainsByRealm(uncertainDisks), quorum.GetEnsuredLayout(),
            TBlobStorageGroupInfo::TBlobQuorum::EParticipants::Read);
    }
};

std::unique_ptr<TBlobStorageGroupInfo::IQuorumChecker> CreateMirror3dcQuorumChecker(
        const TBlobStorageGroupInfo::TTopology& topology, const TMirror3dcGroupState& state) {
    return std::make_unique<TQuorumCheckerMirror3dc>(topology, state);
}

const TBlobStorageGroupInfo::IQuorumChecker& GetMirror3dcQuorumChecker() {
    static const TQuorumCheckerMirror3dc checker;
    return checker;
}

bool TBlobStorageGroupInfo::CanHideMirror3dcEnsuredLayout(const TMirror3dcGroupConfiguration& config,
        const TGroupVDisks& uncertainDisks) {
    return TQuorumCheckerMirror3dc::CanHideEnsuredLayout(config, uncertainDisks);
}

} // NKikimr
