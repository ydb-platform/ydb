#include "blobstorage_syncquorum.h"
#include <library/cpp/testing/unittest/registar.h>
#include <util/random/shuffle.h>
#include <util/stream/null.h>

#define STR Cnull

using namespace NKikimr::NSync;

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TQuorumTrackerTests) {

        TVector<TVDiskID> GetDisks(TBlobStorageGroupInfo *groupInfo) {
            TVector<TVDiskID> vdisks;
            for (const auto &x : groupInfo->GetVDisks()) {
                auto vd = groupInfo->GetVDiskId(x.OrderNumber);
                vdisks.push_back(vd);
            }
            return vdisks;
        }

        void Check(TQuorumTracker tracker,              // quorum tracker
                   const TVector<TVDiskID> &vdisks,     // array of vdisks
                   const TVector<int> &notYetQuorum,    // array of vdisks pos to apply before achieving quorum
                   int q)                               // last vdisk pos that leads to quorum
        {
            for (const auto &x : notYetQuorum) {
                tracker.Update(vdisks[x]);
                UNIT_ASSERT(!tracker.HasQuorum());
            }
            tracker.Update(vdisks[q]);
            UNIT_ASSERT(tracker.HasQuorum());
        }

        Y_UNIT_TEST(SoloMirror3dcQuorumInSurvivingRealm) {
            using TDC = NKikimrBlobStorage::TDataCenterState;
            TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), 1);
            dynamic.Mirror3dcState = {NKikimrBlobStorage::TGroupState::DC_SOLO_INV1,
                {TDC::INCLUDED, TDC::EXCLUDED, TDC::EXCLUDED}};
            TBlobStorageGroupInfo info(TBlobStorageGroupInfo::TTopology(
                TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1), std::move(dynamic), "");
            TQuorumTracker tracker(info.GetVDiskId(0), info.PickTopology(), true);
            for (const auto& vdisk : GetDisks(&info)) {
                if (vdisk.FailRealm == 0) {
                    UNIT_ASSERT(!tracker.HasQuorum(info));
                    tracker.Update(vdisk);
                }
            }
            UNIT_ASSERT(tracker.HasQuorum(info));
            UNIT_ASSERT(!tracker.HasQuorum());
            tracker.ResetTopology(info);
            UNIT_ASSERT(!tracker.HasQuorum(info));
        }

        Y_UNIT_TEST(ErasureNoneNeverHasQuorum_4_1) {
            TBlobStorageGroupInfo groupInfo(TBlobStorageGroupType::ErasureNone, 1, 4);

            auto vdisks = GetDisks(&groupInfo);
            Shuffle(vdisks.begin(), vdisks.end());
            auto self = vdisks[0];

            TQuorumTracker tracker(self, groupInfo.PickTopology(), false);
            for (unsigned i = 1; i < vdisks.size(); i++) {
                tracker.Update(vdisks[i]);
                UNIT_ASSERT(!tracker.HasQuorum(groupInfo));
                STR << tracker.ToString() << "\n";
            }
            UNIT_ASSERT(!tracker.HasQuorum());
        }

        Y_UNIT_TEST(Erasure4Plus2BlockIncludingMyFailDomain_8_2) {
            TBlobStorageGroupInfo groupInfo(TBlobStorageGroupType::Erasure4Plus2Block, 2, 8);

            auto vdisks = GetDisks(&groupInfo);
            const TVDiskID& self = vdisks[0];

            TQuorumTracker tracker(self, groupInfo.PickTopology(), true);
            for (unsigned i = 0; i < vdisks.size(); i++) {
                tracker.Update(vdisks[i]);
                if (i + 1 >= 2 * 6) {
                    UNIT_ASSERT(tracker.HasQuorum());
                } else {
                    UNIT_ASSERT(!tracker.HasQuorum());
                }
            }
        }

        Y_UNIT_TEST(BlockQuorumSurvivesGenerationChangeDuringGuidSurvey) {
            TBlobStorageGroupInfo initial(TBlobStorageGroupType::Erasure4Plus2Block, 1, 8);
            TBlobStorageGroupInfo next(TBlobStorageGroupInfo::TTopology(initial.Type, 1, 8, 1),
                TBlobStorageGroupInfo::TDynamicInfo(initial.GroupID, initial.GroupGeneration + 1), "");
            TQuorumTracker tracker(initial.GetVDiskId(0), initial.PickTopology(), true);
            for (ui32 i = 0; i < 5; ++i) {
                tracker.Update(initial.GetVDiskId(i));
            }
            UNIT_ASSERT(!tracker.HasQuorum(next));
            tracker.Update(next.GetVDiskId(5));
            UNIT_ASSERT(tracker.HasQuorum(next));
        }

        Y_UNIT_TEST(Erasure4Plus2BlockNotIncludingMyFailDomain_8_2) {
            TBlobStorageGroupInfo groupInfo(TBlobStorageGroupType::Erasure4Plus2Block, 2, 8);

            auto vdisks = GetDisks(&groupInfo);
            const TVDiskID& self = vdisks[0];

            TQuorumTracker tracker(self, groupInfo.PickTopology(), false);
            for (unsigned i = 0; i < vdisks.size(); i++) {
                tracker.Update(vdisks[i]);
                if (i + 1 >= 2 * (6 + 1)) {
                    UNIT_ASSERT(tracker.HasQuorum());
                } else {
                    UNIT_ASSERT(!tracker.HasQuorum());
                }
            }
        }
    }

} // NKikimr
