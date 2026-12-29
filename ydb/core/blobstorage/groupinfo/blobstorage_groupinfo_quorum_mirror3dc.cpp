#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_partlayout.h"

#include <algorithm>
#include <bit>

namespace NKikimr {
namespace {

struct TCopyRequirement {
    ui32 Realms;
    ui32 CopiesPerRealm;
};

// A zero realm count marks an unused alternative.
constexpr std::array<TCopyRequirement, 2> GetLayoutRequirements(EMirror3dcLayout layout) {
    switch (layout) {
        case EMirror3dcLayout::LAYOUT_111_22: return {{{3, 1}, {2, 2}}};
        case EMirror3dcLayout::LAYOUT_11_2:   return {{{2, 1}, {1, 2}}};
        case EMirror3dcLayout::LAYOUT_11:     return {{{2, 1}}};
        case EMirror3dcLayout::LAYOUT_22:     return {{{2, 2}}};
        case EMirror3dcLayout::LAYOUT_1:      return {{{1, 1}}};
        case EMirror3dcLayout::LAYOUT_2:      return {{{1, 2}}};
        case EMirror3dcLayout::LAYOUT_111:    return {{{3, 1}}};
    }
    return {};
}

constexpr bool IsValidLayout(EMirror3dcLayout layout) {
    return GetLayoutRequirements(layout).front().Realms != 0;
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

bool CheckFailModel(ui32 num1, ui32 num2) {
    return num1 <= 2 && num2 <= 1;
}

void CountSubgroupRealmStat(const TBlobStorageGroupInfo::TSubgroupVDisks& disks, ui32 *num1, ui32 *num2) {
    for (ui32 realm = 0; realm < 3; ++realm) {
        ui32 num = 0;
        for (ui32 domain = 0; domain < 3; ++domain) {
            const ui32 nodeId = realm + domain * 3; // nodeId for blob must be consistent with blob mapper
            num += disks[nodeId];
        }
        *num1 += num >= 1;
        *num2 += num >= 2;
    }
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
    if (!IsValidMirror3dcGroupConfiguration({state, realms})
            || !IsValidLayout(writeLayout) || !IsValidLayout(ensuredLayout)) {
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
    for (const auto& requirement : GetLayoutRequirements(layout)) {
        if (requirement.Realms && check(requirement.Realms, requirement.CopiesPerRealm)) {
            return true;
        }
    }
    return false;
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckEnsuredLayout(const std::array<ui32, 3>& copies) const {
    return CheckCounts(copies, Layouts.Ensured, EParticipants::Read);
}

bool TBlobStorageGroupInfo::TBlobQuorum::CheckFailureModel(const std::array<ui32, 3>& failed, EQuorum quorum) const {
    if (CheckEnsuredLayout(failed)) {
        return false;
    }
    if (quorum == EQuorum::Read) {
        return true;
    }

    // Check the least available blob subgroup: up to three failed domains per realm.
    std::array<ui32, 3> available{};
    for (ui32 realm = 0; realm < Realms.size(); ++realm) {
        available[realm] = 3 - Min<ui32>(3, failed[realm]);
        if (State == NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1 && IsRecovering(Realms[realm])) {
            available[realm] = 0; // Both Included realms must remain available.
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
    return CheckFailureModel(failed);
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
    return CheckEnsuredLayout(possible);
}

ui32 TBlobStorageGroupInfo::TBlobQuorum::GetPartsToResurrect(const TSubgroupPartLayout& parts, ui32 idxInSubgroup,
        bool allowNormalOsiris22) const {
    Y_ABORT_UNLESS(idxInSubgroup < 9);
    const bool use111Or22 = allowNormalOsiris22 && State == NKikimrBlobStorage::TGroupState::NORMAL;
    const EMirror3dcLayout durability = use111Or22 ? EMirror3dcLayout::LAYOUT_111_22 : Layouts.Durability;
    std::array<ui32, 3> copies = CountParts(parts);
    ui32 localRealm = idxInSubgroup % 3;
    // Single-copy recovery states explicitly target R even when I already has a copy.
    bool durabilitySatisfied = !IsRecovering(Realms[localRealm]) && CheckCounts(copies, durability, EParticipants::Write);
    bool localPartAlreadyPresent = (parts.GetDisksWithPart(localRealm) & (1u << idxInSubgroup)) != 0;
    if (!IsMirror3dcReplicationTarget(State, Realms[localRealm]) || durabilitySatisfied || localPartAlreadyPresent) {
        return 0;
    }

    const ui32 present = parts.GetDisksWithPart(0) | parts.GetDisksWithPart(1) | parts.GetDisksWithPart(2);
    if (use111Or22) {
        // In NORMAL all realms are readable. Until either layout is complete,
        // any missing disk (including a handoff) can supply a first or second copy.
        return present && copies[localRealm] < 2 ? 1u << localRealm : 0;
    }

    const auto [requirement, alternative] = GetLayoutRequirements(durability);
    Y_ABORT_UNLESS(requirement.Realms && !alternative.Realms, "Unsupported mirror-3-dc durability layout");
    const auto [requiredRealms, requiredCopies] = requirement;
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
    bool hasActiveSource = (present & activeDisks) != 0;
    if (!hasActiveSource || skipRecoveringRealm) {
        return 0;
    }
    return copies[localRealm] < requiredCopies ? 1u << localRealm : 0;
}

// The others may have never learned about a copy written right before its VDisk lost the data. Without this copy a confirmed
// blob may look like an unconfirmed one, and Discover skips such blobs. So the VDisk adds the copy again, wherever its place
// in the subgroup is, unless the known copies are enough for a confirmed blob.
ui32 TBlobStorageGroupInfo::TBlobQuorum::GetForgottenParts(const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const {
    Y_ABORT_UNLESS(idxInSubgroup < 9);
    const std::array<ui32, 3> copies = CountParts(parts);
    const ui32 localRealm = idxInSubgroup % 3;
    const bool localPartPresent = parts.GetDisksWithPart(localRealm) & (1u << idxInSubgroup);
    if (!IsIncluded(Realms[localRealm]) || localPartPresent || copies[localRealm] >= 2 || CheckEnsuredLayout(copies)) {
        return 0; // no layout needs more than two copies in a realm
    }
    for (ui32 realm = 0; realm < 3; ++realm) {
        if (copies[realm] && IsReadable(Realms[realm])) { // there is a source to restore the copy from
            return 1u << localRealm;
        }
    }
    return 0;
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
    if (CheckEnsuredLayout(uncertain)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    } else if (!hasCopy) {
        return TBlobStorageGroupInfo::EBS_UNRECOVERABLE_FRAGMENTARY;
    }

    return CheckQuorumForLayout(parts) ? TBlobStorageGroupInfo::EBS_FULL : TBlobStorageGroupInfo::EBS_RECOVERABLE_FRAGMENTARY;
}

namespace NQuorum {

bool CheckMirror3dcFailModelForSubgroup(const TSubgroupVDisks& failedSubgroupDisks) {
    ui32 num1 = 0; // number of realms with at least one fail domain set
    ui32 num2 = 0; // number of realms with at least two fail domains set
    CountSubgroupRealmStat(failedSubgroupDisks, &num1, &num2);
    return CheckFailModel(num1, num2);
}

bool CheckMirror3dcFailModelForGroupDomains(const TGroupFailDomains& failedDomains) {
    ui32 num1 = 0; // number of realms with at least one fail domain set
    ui32 num2 = 0; // number of realms with at least two fail domains set
    for (const auto& realm : failedDomains.GetTopology()->FailRealms) {
        ui32 num = 0;
        for (const TBlobStorageGroupInfo::TFailDomain& domain : realm.FailDomains) {
            num += failedDomains[domain.FailDomainOrderNumber];
        }
        num1 += num >= 1;
        num2 += num >= 2;
    }
    return CheckFailModel(num1, num2);
}

bool CheckMirror3dcQuorumForSubgroup(const TSubgroupVDisks& subgroupDisks) {
    ui32 num1 = 0; // number of realms with at least one fail domain set
    ui32 num2 = 0; // number of realms with at least two fail domains set
    CountSubgroupRealmStat(subgroupDisks, &num1, &num2);
    return num1 == 3 || num2 == 2;
}

bool CheckMirror3dcSnapshotQuorum(const TBlobStorageGroupInfo& info, const TGroupVDisks& peers,
        const TGroupVDisks& lostHull) {
    if (!info.GetTopology().IsMirror3dc3x3() || lostHull.GetTopology() != &info.GetTopology()
            || !info.CheckQuorumForConfiguredGroup(peers)) {
        return false;
    }
    const auto& state = info.GetMirror3dcState();
    const TMirror3dcGroupConfiguration config{state.State, state.FailRealmStates};
    // Confirmed destinations at promotion contain E and intersect every E.
    // Either condition on snapshot sources guarantees an overlap with them.
    const auto missing = ~peers | lostHull;
    return !TBlobStorageGroupInfo::CanHideMirror3dcEnsuredLayout(config, missing)
        || TBlobStorageGroupInfo::HasMirror3dcEnsuredLayout(config, missing);
}

bool IsMirror3dcDegraded(const TGroupVDisks& failedDisks) {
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

EBlobState GetMirror3dcBlobState(const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks) {
    if (!CheckMirror3dcFailModelForSubgroup(failedDisks)) {
        return TBlobStorageGroupInfo::EBS_DISINTEGRATED;
    } else {
        const auto disksWithReplica = parts.GetInvolvedDisks(failedDisks.GetTopology());

        if (CheckMirror3dcQuorumForSubgroup(disksWithReplica)) {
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

} // NQuorum

std::optional<TBlobStorageGroupInfo::TBlobQuorum> TBlobStorageGroupInfo::PrepareMirror3dcGroupQuorum() const {
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc || Topology->GetTotalFailRealmsNum() != 3) {
        return std::nullopt;
    }
    const auto& state = GetMirror3dcState();
    if (!IsValidMirror3dcGroupConfiguration({state.State, state.FailRealmStates})) {
        return std::nullopt;
    }
    return TBlobQuorum(state.FailRealmStates, state.State, *GetMirror3dcGroupLayouts(state.State));
}

bool TBlobStorageGroupInfo::CheckFailureModelForGroup(const TGroupVDisks& failedDisks, EQuorum quorum) const {
    Y_ABORT_UNLESS(!IsBridged() || IsInlinePile());
    if (failedDisks.GetTopology() != Topology.get()) {
        return false;
    }
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc || Topology->GetTotalFailRealmsNum() != 3) {
        return CheckGeometryFailModelForGroup(failedDisks);
    }
    return Mirror3dcQuorum && Mirror3dcQuorum->CheckFailureModel(CountFailedDomainsByRealm(failedDisks), quorum);
}

bool TBlobStorageGroupInfo::CheckFailureModelForGroup(const TGroupVDisks& failedDisks, const TGroupVDisks& unreadableDisks) const {
    return CheckFailureModelForGroup(failedDisks) && unreadableDisks.GetTopology() == Topology.get()
        && (unreadableDisks == failedDisks || CheckFailureModelForGroup(unreadableDisks, EQuorum::Read));
}

bool TBlobStorageGroupInfo::CheckQuorumForGroup(const TGroupVDisks& disks, EQuorum quorum) const {
    return CheckFailureModelForGroup(~disks, quorum);
}

bool TBlobStorageGroupInfo::CheckQuorumForGuid(const TGroupVDisks& disks) const {
    // Only mirror-3-dc restarts the GUID survey when the generation changes.
    // Other schemes finish the survey on its original topology.
    return Type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc
        ? CheckQuorumForGroup(disks)
        : CheckGeometryQuorumForGroup(disks);
}

bool TBlobStorageGroupInfo::CheckMetadataQuorumForGroup(const TGroupVDisks& disks, ui32 sourceRealms) const {
    if (!Topology->IsMirror3dc3x3() || disks.GetTopology() != Topology.get()) {
        return false;
    }
    // Incremental sync restricts sources to surviving Included realms.
    // Complete snapshots may use all current Included realms.
    sourceRealms &= Mirror3dcIncludedRealms(GetMirror3dcState().FailRealmStates);
    TGroupVDisks sources(Topology.get());
    for (const auto& disk : GetVDisks()) {
        const auto id = Topology->GetVDiskId(disk.OrderNumber);
        if (disks[disk.OrderNumber] && (sourceRealms & (1u << id.FailRealm))) {
            sources |= TGroupVDisks(Topology.get(), id);
        }
    }
    return CheckQuorumForGroup(sources, EQuorum::Read);
}

bool TBlobStorageGroupInfo::CheckQuorumForConfiguredGroup(const TGroupVDisks& disks) const {
    return (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc || Mirror3dcQuorum) && CheckQuorumForGroup(disks);
}

std::optional<TBlobStorageGroupInfo::TBlobQuorum> TBlobStorageGroupInfo::TryPrepareBlobQuorum(ui32 blobHash) const {
    Y_ABORT_UNLESS(!IsBridged() || IsInlinePile());
    if (!Mirror3dcQuorum || Mirror3dcQuorum->State == NKikimrBlobStorage::TGroupState::NORMAL) {
        return Mirror3dcQuorum;
    }
    auto quorum = *Mirror3dcQuorum;
    // The subgroup mapper assigns successive physical realms to the three part columns.
    const ui32 firstRealm = Topology->GetVDiskInSubgroup(0, blobHash).FailRealm;
    std::rotate(quorum.Realms.begin(), quorum.Realms.begin() + firstRealm, quorum.Realms.end());
    return quorum;
}

bool TBlobStorageGroupInfo::CheckFailureModelForSubgroup(ui32 blobHash, const TSubgroupVDisks& failedDisks) const {
    if (failedDisks.GetTopology() != Topology.get()) {
        return false;
    }
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
        return CheckGeometryFailModelForSubgroup(failedDisks);
    }
    const auto quorum = TryPrepareBlobQuorum(blobHash);
    return quorum && quorum->CheckFailModelForSubgroup(failedDisks);
}

bool TBlobStorageGroupInfo::CheckQuorumForSubgroup(ui32 blobHash, const TSubgroupVDisks& disks) const {
    if (disks.GetTopology() != Topology.get()) {
        return false;
    }
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
        return CheckGeometryQuorumForSubgroup(disks);
    }
    const auto quorum = TryPrepareBlobQuorum(blobHash);
    return quorum && quorum->CheckQuorumForSubgroup(disks);
}

bool TBlobStorageGroupInfo::CheckQuorumForLayout(ui32 blobHash, const TSubgroupPartLayout& parts, EQuorum mode) const {
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
        return GetGeometryBlobState(parts, TSubgroupVDisks(Topology.get())) == EBS_FULL;
    }
    const auto quorum = TryPrepareBlobQuorum(blobHash);
    return quorum && (mode == EQuorum::Read ? quorum->CheckQuorumForLayout(parts) : quorum->CheckWriteQuorumForLayout(parts));
}

TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::GetBlobState(ui32 blobHash, const TSubgroupPartLayout& parts,
        const TSubgroupVDisks& failedDisks, const TGroupVDisks* failedGroupDisks) const {
    if (failedDisks.GetTopology() != Topology.get() || (failedGroupDisks && failedGroupDisks->GetTopology() != Topology.get())) {
        return EBS_DISINTEGRATED;
    }
    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
        return GetGeometryBlobState(parts, failedDisks);
    }
    const auto quorum = TryPrepareBlobQuorum(blobHash);
    if (!quorum) {
        return EBS_DISINTEGRATED;
    }
    auto uncertain = failedDisks;
    if (failedGroupDisks && *failedGroupDisks) {
        TOrderNums subgroup;
        Topology->PickSubgroup(blobHash, subgroup);
        for (ui32 i = 0; i < subgroup.size(); ++i) {
            if ((*failedGroupDisks)[subgroup[i]]) {
                uncertain |= TSubgroupVDisks(Topology.get(), i);
            }
        }
    }
    return quorum->GetBlobState(parts, uncertain);
}

TStackVec<std::array<ui32, 3>, 7> TBlobStorageGroupInfo::TBlobQuorum::GetWriteQuorums(
        const std::array<ui32, 3>& capacity) const {
    TStackVec<std::array<ui32, 3>, 7> result;
    for (const auto& [realms, copies] : GetLayoutRequirements(Layouts.Write)) {
        if (!realms) {
            break;
        }
        // The planner uses the first of equally ranked layouts.
        for (ui32 mask = 0b111; mask; --mask) {
            if (static_cast<ui32>(std::popcount(mask)) != realms) {
                continue;
            }
            const std::array<ui32, 3> candidate{
                mask & 1 ? copies : 0, mask & 2 ? copies : 0, mask & 4 ? copies : 0};
            if (candidate[0] <= capacity[0] && candidate[1] <= capacity[1] && candidate[2] <= capacity[2]
                    && CheckCounts(candidate, Layouts.Write, EParticipants::Write)) {
                result.push_back(candidate);
            }
        }
    }
    return result;
}

bool TBlobStorageGroupInfo::HasMirror3dcEnsuredLayout(const TMirror3dcGroupConfiguration& config,
        const TGroupVDisks& unconfirmed) {
    // Consider the least available three domains in each realm of any subgroup.
    auto available = CountFailedDomainsByRealm(unconfirmed);
    for (ui32& count : available) {
        count = 3 - Min<ui32>(3, count);
    }
    const TBlobQuorum quorum(config.Realms, config.State, *GetMirror3dcGroupLayouts(config.State));
    return quorum.CheckEnsuredLayout(available);
}

bool TBlobStorageGroupInfo::CanHideMirror3dcEnsuredLayout(const TMirror3dcGroupConfiguration& config,
        const TGroupVDisks& uncertainDisks) {
    const auto* topology = uncertainDisks.GetTopology();
    if (topology->GType.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc
            || topology->GetTotalFailRealmsNum() != 3 || !IsValidMirror3dcGroupConfiguration(config)) {
        return true;
    }
    const TBlobQuorum quorum(config.Realms, config.State, *GetMirror3dcGroupLayouts(config.State));
    return quorum.CheckEnsuredLayout(CountFailedDomainsByRealm(uncertainDisks));
}

} // NKikimr
