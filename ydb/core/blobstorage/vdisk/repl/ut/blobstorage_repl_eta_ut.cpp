#include <ydb/core/blobstorage/vdisk/repl/blobstorage_repl.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

#include <library/cpp/testing/unittest/registar.h>

#include <bit>

namespace NKikimr::NRepl {

    namespace {
        TBlobStorageGroupInfo::TGroupVDisks MakeFailedDisks(const TBlobStorageGroupInfo& info,
                std::initializer_list<ui32> orderNumbers) {
            auto failed = TBlobStorageGroupInfo::TGroupVDisks(&info.GetTopology());
            for (const ui32 orderNumber : orderNumbers) {
                failed += TBlobStorageGroupInfo::TGroupVDisks(&info.GetTopology(), info.GetVDiskId(orderNumber));
            }
            return failed;
        }

        ui32 CalculateReplTokenPriorityByEnumeration(
                const TBlobStorageGroupInfo::TTopology& topology,
                const TBlobStorageGroupInfo::TGroupVDisks& failedDisks) {
            const auto& checker = topology.GetQuorumChecker();
            if (!checker.CheckFailModelForGroup(failedDisks)) {
                return 0;
            }

            const ui32 numDisks = topology.GetTotalVDisksNum();
            ui64 failedMask = 0;
            for (ui32 i = 0; i < numDisks; ++i) {
                failedMask |= static_cast<ui64>(failedDisks[i]) << i;
            }
            const ui64 healthyMask = ((ui64{1} << numDisks) - 1) & ~failedMask;
            ui32 tokenPriority = Max<ui32>();
            for (ui64 additional = healthyMask; additional; additional = (additional - 1) & healthyMask) {
                const auto failures = TBlobStorageGroupInfo::TGroupVDisks::CreateFromMask(
                    &topology, failedMask | additional);
                if (!checker.CheckFailModelForGroup(failures)) {
                    tokenPriority = Min(tokenPriority, static_cast<ui32>(std::popcount(additional)));
                }
            }
            return tokenPriority;
        }

        void CheckReplTokenPriorityForEveryFailureSet(const TBlobStorageGroupInfo& info) {
            const auto& topology = info.GetTopology();
            const auto& checker = topology.GetQuorumChecker();
            const ui64 endMask = ui64{1} << topology.GetTotalVDisksNum();
            for (ui64 mask = 0; mask < endMask; ++mask) {
                const auto failedDisks = TBlobStorageGroupInfo::TGroupVDisks::CreateFromMask(&topology, mask);
                UNIT_ASSERT_VALUES_EQUAL_C(checker.GetReplTokenPriority(failedDisks),
                    CalculateReplTokenPriorityByEnumeration(topology, failedDisks), "mask# " << mask);
            }
        }
    }

    Y_UNIT_TEST_SUITE(TBlobStorageReplEta) {
        Y_UNIT_TEST(ReplTokenPriorityForBlock42) {
            const TBlobStorageGroupInfo info(TBlobStorageGroupType::Erasure4Plus2Block);
            const auto& topology = info.GetTopology();
            const auto& checker = topology.GetQuorumChecker();

            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {})), 3);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0})), 2);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0, 1})), 1);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0, 1, 2})), 0);
        }

        Y_UNIT_TEST(ReplTokenPriorityAccountsForFailureDomains) {
            const TBlobStorageGroupInfo info(TBlobStorageGroupType::ErasureMirror3dc, 1, 3, 3);
            const auto& topology = info.GetTopology();
            const auto& checker = topology.GetQuorumChecker();

            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {})), 3);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0})), 2);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0, 3})), 1);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {0, 1})), 2);
        }

        Y_UNIT_TEST(ReplTokenPriorityIsBoundedForWideMirror3dcGroups) {
            const TBlobStorageGroupInfo info(TBlobStorageGroupType::ErasureMirror3dc, 1, 20, 3);
            const auto& topology = info.GetTopology();
            const auto& checker = topology.GetQuorumChecker();
            const ui32 first = topology.FailRealms[0].FailDomains[0].VDisks[0].OrderNumber;
            const ui32 second = topology.FailRealms[1].FailDomains[0].VDisks[0].OrderNumber;

            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {})), 3);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {first})), 2);
            UNIT_ASSERT_VALUES_EQUAL(checker.GetReplTokenPriority(MakeFailedDisks(info, {first, second})), 1);
        }

        Y_UNIT_TEST(ReplTokenPriorityMatchesFailureModelForEveryFailureSet) {
            CheckReplTokenPriorityForEveryFailureSet(
                TBlobStorageGroupInfo(TBlobStorageGroupType::Erasure4Plus2Block));
            CheckReplTokenPriorityForEveryFailureSet(
                TBlobStorageGroupInfo(TBlobStorageGroupType::ErasureMirror3of4));
            CheckReplTokenPriorityForEveryFailureSet(
                TBlobStorageGroupInfo(TBlobStorageGroupType::ErasureMirror3dc, 1, 3, 3));
        }
    }

} // namespace NKikimr::NRepl
