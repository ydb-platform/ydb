#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_quorum_tracker.h>

#include <library/cpp/testing/unittest/registar.h>

using TDataCenterState = NKikimrBlobStorage::TDataCenterState;

using namespace NKikimr;

void RunCheckFailModel(TBlobStorageGroupType::EErasureSpecies erasure) {
    TBlobStorageGroupType gtype(erasure);
    const bool m3dc = erasure == TBlobStorageGroupType::ErasureMirror3dc;
    const ui32 numVDisksPerFailDomain = m3dc ? 1 : 2;
    const ui32 numFailDomainsPerFailRealm = m3dc ? 4 : gtype.BlobSubgroupSize() + 2;
    const ui32 numFailRealms = m3dc ? 3 : 1;
    TBlobStorageGroupInfo info(erasure, numVDisksPerFailDomain, numFailDomainsPerFailRealm, numFailRealms);

    const ui32 numDisks = info.GetTotalVDisksNum();
    for (ui64 failedMask = 0; failedMask != (ui64)1 << numDisks; ++failedMask) {
        TGroupQuorumTracker tracker(&info);

        NKikimrProto::EReplyStatus status = NKikimrProto::UNKNOWN;
        for (const auto& vdisk : info.GetVDisks()) {
            const TVDiskID& vdiskId = info.GetVDiskId(vdisk.OrderNumber);
            NKikimrProto::EReplyStatus diskStatus = (failedMask >> vdisk.OrderNumber) & 1
                ? NKikimrProto::ERROR : NKikimrProto::OK;
            status = tracker.ProcessReply(vdiskId, diskStatus);
        }

        NKikimrProto::EReplyStatus expectedStatus = TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(
                TBlobStorageGroupInfo::TGroupVDisks::CreateFromMask(&info.GetTopology(), failedMask))
            ? NKikimrProto::OK
            : NKikimrProto::ERROR;

        UNIT_ASSERT_VALUES_EQUAL(status, expectedStatus);
    }
}

namespace {

TBlobStorageGroupInfo MakeMirror3dcInfo(const TMirror3dcGroupState& realms) {
    TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), 1);
    dynamic.Mirror3dcState = realms;
    return TBlobStorageGroupInfo(TBlobStorageGroupInfo::TTopology(TBlobStorageGroupType::ErasureMirror3dc, 3, 4, 1), std::move(dynamic), "");
}

} // namespace

Y_UNIT_TEST_SUITE(TDsProxyQuorumTracker) {
    Y_UNIT_TEST(NormalMatchesLegacyAfterEveryReply) {
        const auto info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::INCLUDED}});
        for (ui32 mask = 0; mask < (1u << 12); ++mask) {
            TGroupQuorumTracker tracker(&info);
            TBlobStorageGroupInfo::TGroupVDisks failed(&info.GetTopology());
            TBlobStorageGroupInfo::TGroupVDisks successful(&info.GetTopology());
            UNIT_ASSERT_VALUES_EQUAL(tracker.CalculateStatus(), NKikimrProto::UNKNOWN);
            for (const auto& disk : info.GetVDisks()) {
                const auto vd = info.GetVDiskId(disk.OrderNumber);
                const bool error = mask & (1u << disk.OrderNumber);
                (error ? failed : successful) += TBlobStorageGroupInfo::TGroupVDisks(&info.GetTopology(), vd);
                const auto expected = !TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(failed) ? NKikimrProto::ERROR
                    : TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(successful) ? NKikimrProto::OK : NKikimrProto::UNKNOWN;
                UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(vd, error ? NKikimrProto::ERROR : NKikimrProto::OK),
                    expected);
            }
        }
    }

    Y_UNIT_TEST(RecoveryRealmCannotReplaceNormalRealmInEnsuredPair) {
        const TBlobStorageGroupInfo info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::DC_RECOVERY_INV1, {TDataCenterState::INCLUDED, TDataCenterState::INCLUDED, TDataCenterState::RECOVERING}});
        for (const auto failures : {std::array{1u, 1u, 1u}, std::array{1u, 0u, 2u}}) {
            TGroupQuorumTracker tracker(&info);
            for (const auto& disk : info.GetVDisks()) {
                const auto vd = info.GetVDiskId(disk.OrderNumber);
                tracker.ProcessReply(vd, vd.FailDomain < failures[vd.FailRealm]
                    ? NKikimrProto::ERROR : NKikimrProto::OK);
            }
            UNIT_ASSERT_VALUES_EQUAL(tracker.CalculateStatus(),
                failures[1] ? NKikimrProto::ERROR : NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST(EnsuredOneRequiresEveryNormalDomain) {
        const auto info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1_PENDING, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}});
        TGroupQuorumTracker tracker(&info);
        for (ui32 disk = 4; disk < 12; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(disk), NKikimrProto::ERROR),
                NKikimrProto::UNKNOWN);
        }
        for (ui32 disk = 0; disk < 4; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK),
                disk == 3 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(0), NKikimrProto::ERROR), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(0), NKikimrProto::OK), NKikimrProto::OK);
    }

    Y_UNIT_TEST(EnsuredTwoAllowsOneMissingNormalDomain) {
        const auto info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV2_PENDING, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}});
        TGroupQuorumTracker tracker(&info);
        for (ui32 disk = 0; disk < 3; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK),
                disk == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(3), NKikimrProto::ERROR), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(2), NKikimrProto::ERROR), NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(MetadataWriteQuorumFitsInItsRecipients) {
        using TState = NKikimrBlobStorage::TGroupState;
        for (auto state : {TState::DC_FAILURE, TState::DC_FAILURE_INV1, TState::DC_FAILURE_INV2, TState::DC_SOLO_RECOVERY_INV2}) {
            auto roles = *GetMirror3dcRealmStates(state);
            const auto info = MakeMirror3dcInfo({state, roles});
            TGroupQuorumTracker tracker(&info);
            for (const auto& disk : info.GetVDisks()) {
                auto vd = info.GetVDiskId(disk.OrderNumber);
                if (!info.IsWriteTargetRealm(vd.FailRealm)) {
                    tracker.ExcludeDisk(vd);
                }
            }
            ui32 needed = state == TState::DC_FAILURE_INV2 || state == TState::DC_SOLO_RECOVERY_INV2 ? 3 : 4;
            for (ui32 disk = 0; disk < needed; ++disk) {
                UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK), NKikimrProto::UNKNOWN);
            }
            for (ui32 domain = 0; domain < 3; ++domain) {
                UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(4 + domain), NKikimrProto::OK),
                    domain == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
            }
        }
    }

    Y_UNIT_TEST(InvalidStateFailsImmediately) {
        const auto info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::NORMAL, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::RECOVERING}});
        TGroupQuorumTracker tracker(&info);
        UNIT_ASSERT_VALUES_EQUAL(tracker.CalculateStatus(), NKikimrProto::ERROR);
        for (ui32 disk = 0; disk < 12; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK),
                NKikimrProto::ERROR);
        }
    }

    Y_UNIT_TEST(CooldownRechecksNormalRealmQuorum) {
        const auto info = MakeMirror3dcInfo({NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV2_PENDING, {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}});
        TGroupQuorumTracker tracker(&info);
        const auto now = TInstant::Seconds(1);
        std::vector<TVDiskID> queryStatus;
        std::vector<TVDiskID> resend;
        for (ui32 disk = 0; disk < 3; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK,
                now, 1, queryStatus, resend), disk == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
        const auto expired = now + VDiskCooldownTimeoutOnProxy;
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(4), NKikimrProto::ERROR,
            expired, 1, queryStatus, resend), NKikimrProto::UNKNOWN);
        UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), 3);
        UNIT_ASSERT(resend.empty());
        for (ui32 disk = 0; disk < 3; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK,
                expired, 1, queryStatus, resend), disk == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
    }

#define UNIT_TEST_FOR_ERASURE(ERASURE) \
    Y_UNIT_TEST(CheckFailModel##ERASURE) { \
        RunCheckFailModel(TBlobStorageGroupType::ERASURE); \
    }

    UNIT_TEST_FOR_ERASURE(ErasureNone)
    UNIT_TEST_FOR_ERASURE(Erasure4Plus2Block)
    UNIT_TEST_FOR_ERASURE(ErasureMirror3dc)

}
