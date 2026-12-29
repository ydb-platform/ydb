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
    Y_UNIT_TEST(BarrierRepairNeedsBothQuorums) {
        TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), 1);
        dynamic.Mirror3dcState = {NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV2,
            {TDataCenterState::INCLUDED, TDataCenterState::RECOVERING, TDataCenterState::EXCLUDED}};
        const TBlobStorageGroupInfo info(TBlobStorageGroupInfo::TTopology(TBlobStorageGroupType::ErasureMirror3dc,
            3, 3, 1), std::move(dynamic), "");
        TGroupQuorumTracker ordinary(&info), repair(&info);
        UNIT_ASSERT(repair.RequirePromotionQuorum());
        // 2A+2B confirms a current write, but would lose its quorum after promotion to FAILURE_INV1.
        for (ui32 disk : {0u, 1u, 3u, 4u}) {
            ordinary.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(repair.ProcessReply(info.GetVDiskId(disk), NKikimrProto::OK), NKikimrProto::UNKNOWN);
        }
        UNIT_ASSERT_VALUES_EQUAL(ordinary.CalculateStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(repair.ProcessReply(info.GetVDiskId(2), NKikimrProto::OK), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(repair.ProcessReply(info.GetVDiskId(2), NKikimrProto::ERROR), NKikimrProto::UNKNOWN);
        UNIT_ASSERT_VALUES_EQUAL(repair.ProcessReply(info.GetVDiskId(5), NKikimrProto::ERROR), NKikimrProto::ERROR);
    }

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
        const auto now = TMonotonic::Seconds(1);
        std::vector<TVDiskID> queryStatus;
        std::vector<TVDiskID> resend;
        for (ui32 disk = 0; disk < 3; ++disk) {
            tracker.RequestSent(info.GetVDiskId(disk), now);
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK,
                now, 1, queryStatus, resend), disk == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
        const auto expired = now + VDiskCooldownTimeoutOnProxy;
        UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(4), NKikimrProto::ERROR,
            expired, 1, queryStatus, resend), NKikimrProto::UNKNOWN);
        UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), 3);
        UNIT_ASSERT(resend.empty());
        for (ui32 disk = 0; disk < 3; ++disk) {
            tracker.RequestSent(info.GetVDiskId(disk), expired);
            UNIT_ASSERT_VALUES_EQUAL(tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK,
                expired, 1, queryStatus, resend), disk == 2 ? NKikimrProto::OK : NKikimrProto::UNKNOWN);
        }
    }

    Y_UNIT_TEST(CooldownStartsWhenRequestIsSent) {
        const TBlobStorageGroupInfo info(TBlobStorageGroupType::Erasure4Plus2Block, 1, 8, 1);
        const ui32 quorum = 6;
        const ui32 wiped = 0;
        TGroupQuorumTracker tracker(&info);
        std::vector<TVDiskID> queryStatus;
        std::vector<TVDiskID> resend;
        auto send = [&](ui32 disk, TMonotonic now) {
            tracker.RequestSent(info.GetVDiskId(disk), now);
        };
        auto reply = [&](ui32 disk, TMonotonic now, ui64 incarnationGuid) {
            return tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK, now, incarnationGuid,
                queryStatus, resend);
        };

        // the reply of the first VDisk has been delayed, and the others receive their requests much later
        const auto start = TMonotonic::Seconds(1);
        const auto now = start + VDiskCooldownTimeoutOnProxy;
        send(wiped, start);
        for (ui32 disk = 1; disk < quorum; ++disk) {
            send(disk, now);
        }
        for (ui32 disk = 0; disk < quorum; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(reply(disk, now, 1), NKikimrProto::UNKNOWN);
        }
        UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(queryStatus.front(), info.GetVDiskId(wiped));
        UNIT_ASSERT(resend.empty());

        // the status shows that the VDisk has restarted since then
        send(wiped, now);
        UNIT_ASSERT_VALUES_EQUAL(reply(wiped, now, 2), NKikimrProto::UNKNOWN);
        UNIT_ASSERT_VALUES_EQUAL(resend.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resend.front(), info.GetVDiskId(wiped));
        send(wiped, now);
        UNIT_ASSERT_VALUES_EQUAL(reply(wiped, now + TDuration::Seconds(1), 2), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), 1);
    }

    Y_UNIT_TEST(RecoveryEpochMismatchRequiresConfirmation) {
        const TBlobStorageGroupInfo info(TBlobStorageGroupType::Erasure4Plus2Block, 1, 8, 1);
        const ui32 quorum = 6;
        TGroupQuorumTracker tracker(&info);
        const auto now = TMonotonic::Seconds(1);
        ui32 numMismatches = 0;
        std::vector<TVDiskID> queryStatus;
        std::vector<TVDiskID> resend;
        auto send = [&](ui32 disk) {
            tracker.RequestSent(info.GetVDiskId(disk), now, numMismatches);
        };
        auto reply = [&](ui32 disk, ui64 incarnationGuid) {
            queryStatus.clear();
            resend.clear();
            return tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK, now, incarnationGuid, queryStatus,
                resend, numMismatches);
        };

        // one more mismatch is received during every round, but this doesn't exhaust the limit of the status requests
        for (ui32 round = 0; round < 10; ++round) {
            for (ui32 disk = 0; disk < quorum; ++disk) {
                send(disk);
            }
            for (ui32 disk = 0; disk < quorum; ++disk) {
                numMismatches += disk == quorum / 2;
                UNIT_ASSERT_VALUES_EQUAL(reply(disk, 1), NKikimrProto::UNKNOWN);
                UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), disk + 1 == quorum ? quorum : 0);
            }
        }

        // the first disk has lost its data, so it gets the command again
        for (ui32 disk = 0; disk < quorum; ++disk) {
            send(disk);
        }
        for (ui32 disk = 0; disk < quorum; ++disk) {
            UNIT_ASSERT_VALUES_EQUAL(reply(disk, disk ? 1 : 2), NKikimrProto::UNKNOWN);
            UNIT_ASSERT(queryStatus.empty());
            UNIT_ASSERT_VALUES_EQUAL(resend.size(), disk ? 0 : 1);
        }
        send(0);
        UNIT_ASSERT_VALUES_EQUAL(reply(0, 2), NKikimrProto::OK);
    }

    // VDisks of older versions reply so to a command that they have already executed
    Y_UNIT_TEST(ReplyWithoutIncarnationGuidIsRequestedAgain) {
        const TBlobStorageGroupInfo info(TBlobStorageGroupType::Erasure4Plus2Block, 1, 8, 1);
        const ui32 quorum = 6;
        for (const bool mismatch : {false, true}) {
            TGroupQuorumTracker tracker(&info);
            auto now = TMonotonic::Seconds(1);
            ui32 numMismatches = 0;
            std::vector<TVDiskID> queryStatus;
            std::vector<TVDiskID> resend;
            auto send = [&] {
                for (ui32 disk = 0; disk < quorum; ++disk) {
                    tracker.RequestSent(info.GetVDiskId(disk), now, numMismatches);
                }
            };
            auto reply = [&](ui32 disk) { // the last one has no GUID
                return tracker.ProcessReplyWithCooldown(info.GetVDiskId(disk), NKikimrProto::OK, now,
                    disk + 1 < quorum ? std::make_optional<ui64>(1) : std::nullopt, queryStatus, resend, numMismatches);
            };

            send();
            if (mismatch) {
                ++numMismatches;
            } else {
                now += VDiskCooldownTimeoutOnProxy;
            }
            for (ui32 disk = 0; disk < quorum; ++disk) {
                UNIT_ASSERT_VALUES_EQUAL(reply(disk), NKikimrProto::UNKNOWN);
            }
            UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), quorum - 1);
            UNIT_ASSERT_VALUES_EQUAL(resend.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resend.front(), info.GetVDiskId(quorum - 1));

            send();
            for (ui32 disk = 0; disk < quorum; ++disk) {
                UNIT_ASSERT_VALUES_EQUAL(reply(disk), disk + 1 < quorum ? NKikimrProto::UNKNOWN : NKikimrProto::OK);
            }
            UNIT_ASSERT_VALUES_EQUAL(queryStatus.size(), quorum - 1);
            UNIT_ASSERT_VALUES_EQUAL(resend.size(), 1);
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
