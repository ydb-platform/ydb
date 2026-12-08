#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_quorum.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <vector>

namespace NKikimr {
namespace {

using TGroupState = NKikimrBlobStorage::TGroupState;
using TDataCenterState = NKikimrBlobStorage::TDataCenterState;
using TGroupVDisks = TBlobStorageGroupInfo::TGroupVDisks;

TBlobStorageGroupInfo MakeMirrorInfo(EMirror3dcGroupState state, const TMirror3dcFailRealmStates& realms,
        ui32 numFailDomains) {
    TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), 1);
    dynamic.Mirror3dcState = {state, realms};
    return TBlobStorageGroupInfo(TBlobStorageGroupInfo::TTopology(
        TBlobStorageGroupType::ErasureMirror3dc, 3, numFailDomains, 1), std::move(dynamic), "");
}

TGroupVDisks MakeDisks(const TBlobStorageGroupInfo& info, ui64 mask) {
    return TGroupVDisks::CreateFromMask(&info.GetTopology(), mask);
}

TGroupVDisks MakeRealmDisks(const TBlobStorageGroupInfo& info, ui32 realm, ui32 count) {
    TGroupVDisks result(&info.GetTopology());
    for (ui32 orderNumber = 0; orderNumber < info.GetTotalVDisksNum() && count; ++orderNumber) {
        const TVDiskID id = info.GetVDiskId(orderNumber);
        if (id.FailRealm == realm) {
            result += TGroupVDisks(&info.GetTopology(), id);
            --count;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(count, 0u);
    return result;
}

ui32 CountEligibleVotes(const TBlobStorageGroupInfo& info, const TGroupVDisks& disks) {
    ui32 votes = 0;
    for (ui32 orderNumber = 0; orderNumber < info.GetTotalVDisksNum(); ++orderNumber) {
        const TVDiskID id = info.GetVDiskId(orderNumber);
        if (!info.IsFailRealmExcluded(id.FailRealm)) {
            votes += disks[orderNumber];
        }
    }
    return votes;
}

void CheckPairwiseIntersections(const std::vector<ui64>& accepted, EMirror3dcGroupState state, ui32 numFailDomains) {
    for (size_t i = 0; i < accepted.size(); ++i) {
        for (size_t j = i + 1; j < accepted.size(); ++j) {
            UNIT_ASSERT_C(accepted[i] & accepted[j],
                "state# " << static_cast<ui32>(state) << " domains# " << numFailDomains
                << " first# " << accepted[i] << " second# " << accepted[j]);
        }
    }
}

void CheckMirrorConfiguration(EMirror3dcGroupState state, const TMirror3dcFailRealmStates& realms,
        ui32 numFailDomains) {
    const auto info = MakeMirrorInfo(state, realms, numFailDomains);
    const ui32 total = info.GetTotalVDisksNum();
    const ui64 fullMask = (1ULL << total) - 1;
    std::vector<ui64> accepted;
    for (ui64 mask = 0; mask <= fullMask; ++mask) {
        const auto disks = MakeDisks(info, mask);
        ui32 eligible = 0;
        ui32 votes = 0;
        for (ui32 orderNumber = 0; orderNumber < total; ++orderNumber) {
            const TVDiskID id = info.GetVDiskId(orderNumber);
            if (realms[id.FailRealm] == TDataCenterState::EXCLUDED) {
                continue;
            }
            ++eligible;
            votes += disks[orderNumber];
        }
        const bool expected = TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, disks)
            && votes * 2 > eligible;
        const bool actual = HasVDiskLeaderQuorum(info, disks);
        UNIT_ASSERT_VALUES_EQUAL_C(actual, expected,
            "state# " << static_cast<ui32>(state) << " domains# " << numFailDomains << " mask# " << mask);
        if (actual && numFailDomains == 3) {
            accepted.push_back(mask);
        }
    }
    if (numFailDomains == 3) {
        CheckPairwiseIntersections(accepted, state, numFailDomains);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(VDiskLeaderQuorum) {

Y_UNIT_TEST(OrdinaryErasuresRequireStorageQuorumAndMajority) {
    for (auto erasure : {TBlobStorageGroupType::Erasure4Plus2Block, TBlobStorageGroupType::ErasureMirror3of4}) {
        const TBlobStorageGroupInfo info(erasure);
        const ui32 total = info.GetTotalVDisksNum();
        const ui64 fullMask = (1ULL << total) - 1;
        std::vector<ui64> accepted;
        for (ui64 mask = 0; mask <= fullMask; ++mask) {
            const auto disks = MakeDisks(info, mask);
            const bool expected = info.GetTopology().GetQuorumChecker().CheckQuorumForGroup(disks)
                && disks.GetNumSetItems() * 2 > total;
            UNIT_ASSERT_VALUES_EQUAL_C(HasVDiskLeaderQuorum(info, disks), expected,
                "erasure# " << erasure << " mask# " << mask);
            if (expected) {
                accepted.push_back(mask);
            }
        }
        CheckPairwiseIntersections(accepted, TGroupState::NORMAL, total);
    }
}

Y_UNIT_TEST(AllMirrorDynamicStatesAndRealmPermutations) {
    const auto* descriptor = TGroupState::EState_descriptor();
    for (int index = 0; index < descriptor->value_count(); ++index) {
        const auto state = static_cast<EMirror3dcGroupState>(descriptor->value(index)->number());
        const auto canonicalRealms = GetMirror3dcRealmStates(state);
        UNIT_ASSERT(canonicalRealms);
        auto realms = *canonicalRealms;
        std::sort(realms.begin(), realms.end());
        do {
            for (ui32 numFailDomains : {3u, 4u}) {
                CheckMirrorConfiguration(state, realms, numFailDomains);
            }
        } while (std::next_permutation(realms.begin(), realms.end()));
    }
}

Y_UNIT_TEST(Normal3x4FullSyncQuorumsHaveStrictMajority) {
    const auto info = MakeMirrorInfo(TGroupState::NORMAL,
        {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}, 4);
    const ui32 total = info.GetTotalVDisksNum();
    const ui64 fullMask = (1ULL << total) - 1;
    ui32 minimalSize = total + 1;
    std::vector<ui64> storageQuorums;
    for (ui64 mask = 0; mask <= fullMask; ++mask) {
        const auto disks = MakeDisks(info, mask);
        if (!TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, disks)) {
            continue;
        }
        minimalSize = std::min(minimalSize, disks.GetNumSetItems());
        storageQuorums.push_back(mask);
        UNIT_ASSERT(HasVDiskLeaderQuorum(info, disks));
    }
    UNIT_ASSERT_VALUES_EQUAL(minimalSize, 7u);
    CheckPairwiseIntersections(storageQuorums, TGroupState::NORMAL, 4);

    const auto minimal = MakeRealmDisks(info, 0, 4) | MakeRealmDisks(info, 1, 3);
    UNIT_ASSERT_VALUES_EQUAL(minimal.GetNumSetItems(), 7u);
    UNIT_ASSERT(TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, minimal));
    UNIT_ASSERT(HasVDiskLeaderQuorum(info, minimal));
}

Y_UNIT_TEST(DynamicInfoChangesQuorum) {
    const auto normal = MakeMirrorInfo(TGroupState::NORMAL,
        {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}, 4);
    TBlobStorageGroupInfo::TDynamicInfo dynamic(normal.GroupID, normal.GroupGeneration + 1);
    dynamic.Mirror3dcState = {TGroupState::DC_SOLO_INV2,
        {TDataCenterState::INCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}};
    const TBlobStorageGroupInfo solo(normal.PickTopology(), std::move(dynamic), "", {},
        NPDisk::DEVICE_TYPE_UNKNOWN);
    const auto disks = MakeDisks(normal, 0x007);

    UNIT_ASSERT(!TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(normal, disks));
    UNIT_ASSERT(!HasVDiskLeaderQuorum(normal, disks));
    UNIT_ASSERT(TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(solo, disks));
    UNIT_ASSERT(HasVDiskLeaderQuorum(solo, disks));
}

Y_UNIT_TEST(ExcludedRealmsDoNotContributeToMajority) {
    const auto info = MakeMirrorInfo(TGroupState::DC_SOLO_RECOVERY_INV1_PENDING,
        {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}, 4);
    const auto storageQuorum = MakeRealmDisks(info, 0, 4);
    const auto withExcluded = storageQuorum | MakeRealmDisks(info, 2, 4);
    const auto withAdditionalEligible = withExcluded | MakeRealmDisks(info, 1, 1);

    UNIT_ASSERT_VALUES_EQUAL(CountEligibleVotes(info, storageQuorum), 4u);
    UNIT_ASSERT(TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, storageQuorum));
    UNIT_ASSERT(!HasVDiskLeaderQuorum(info, storageQuorum));

    UNIT_ASSERT_VALUES_EQUAL(withExcluded.GetNumSetItems(), 8u);
    UNIT_ASSERT_VALUES_EQUAL(CountEligibleVotes(info, withExcluded), 4u);
    UNIT_ASSERT(TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, withExcluded));
    UNIT_ASSERT(!HasVDiskLeaderQuorum(info, withExcluded));

    UNIT_ASSERT_VALUES_EQUAL(CountEligibleVotes(info, withAdditionalEligible), 5u);
    UNIT_ASSERT(TMirror3dcWriteQuorumChecker::CheckQuorumForFullSync(info, withAdditionalEligible));
    UNIT_ASSERT(HasVDiskLeaderQuorum(info, withAdditionalEligible));
}

Y_UNIT_TEST(FourRealmMirrorCanElectWithOneRealmOffline) {
    const TBlobStorageGroupInfo info(TBlobStorageGroupInfo::TTopology(
        TBlobStorageGroupType::ErasureMirror3dc, 4, 3, 1),
        TBlobStorageGroupInfo::TDynamicInfo(TGroupId::Zero(), 1), "");
    for (ui32 realm = 0; realm < 4; ++realm) {
        const auto offline = MakeRealmDisks(info, realm, 3);
        UNIT_ASSERT(HasVDiskLeaderQuorum(info, ~offline));
        UNIT_ASSERT(!HasVDiskLeaderQuorum(info, offline));
    }
}

Y_UNIT_TEST(RejectsTopologyMismatchAndInvalidDynamicState) {
    const auto info = MakeMirrorInfo(TGroupState::NORMAL,
        {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}, 3);
    const auto other = MakeMirrorInfo(TGroupState::NORMAL,
        {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}, 3);
    UNIT_ASSERT(!HasVDiskLeaderQuorum(info, ~TGroupVDisks(&other.GetTopology())));

    const auto invalid = MakeMirrorInfo(TGroupState::NORMAL,
        {TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED, TDataCenterState::EXCLUDED}, 3);
    UNIT_ASSERT(!HasVDiskLeaderQuorum(invalid, ~TGroupVDisks(&invalid.GetTopology())));
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderQuorum)

} // namespace NKikimr
