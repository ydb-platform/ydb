#include "global_write_txs.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NReplication::NController {

namespace {

TRowVersion Version(ui64 step) {
    return TRowVersion(step, 0);
}

TPendingWriteVersions Pending(std::initializer_list<TRowVersion> versions) {
    TPendingWriteVersions pending;
    for (const auto& version : versions) {
        pending.emplace(version, THashSet<ui32>());
    }
    return pending;
}

TAllocatedTxIds::TPtr MakeAllocatedTxIds(const TVector<ui64>& txIds) {
    auto allocatedTxIds = MakeIntrusive<TAllocatedTxIds>(TAllocatedTxIdsConfig{.MinTxIds = 1});
    allocatedTxIds->Add(txIds);
    return allocatedTxIds;
}

TGlobalWriteTxs MakeWriteTxsWithAllocatedTxIds(ui64 maxOpenWriteTxs, TAllocatedTxIds::TPtr allocatedTxIds) {
    return TGlobalWriteTxs(TGlobalWriteTxsConfig{.MaxOpenWriteTxs = maxOpenWriteTxs}, std::move(allocatedTxIds));
}

TGlobalWriteTxs MakeWriteTxs(ui64 maxOpenWriteTxs, const TVector<ui64>& txIds) {
    return MakeWriteTxsWithAllocatedTxIds(maxOpenWriteTxs, MakeAllocatedTxIds(txIds));
}

}

Y_UNIT_TEST_SUITE(GlobalWriteTxs) {
    Y_UNIT_TEST(ShouldReturnAssignedWriteTxWhenVersionWasAssigned) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(20)), 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldExtendLastWriteTxToPendingVersionWhenLimitIsReached) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(30)), 1);
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TooManyOpenTxIds);
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first, Version(30));
    }

    Y_UNIT_TEST(ShouldAssignByNextVersionWhenLimitIsReachedBelowLastVersion) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, false);
        writeTxs.ExtractChanges();

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(20)), 1);
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT(changes.Inserted.empty());
        UNIT_ASSERT(changes.Deleted.empty());
    }

    Y_UNIT_TEST(ShouldOpenSeparateWriteTxWhenExtensionCrossesBoundary) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {Version(30)}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(40)), 2);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldLeaveVersionUnassignedWhenBoundaryNeedsWriteTxAndTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {Version(30)}, false);

        // then
        UNIT_ASSERT(assignment.PendingVersionToWriteTxId.empty());
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TooManyOpenTxIds);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldAssignEveryOverflowVersionToExtendedWriteTxWhenLimitIsReached) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(30), Version(40)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(30)), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(40)), 1);
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(40)), 1);
    }

    Y_UNIT_TEST(ShouldAssignEveryOverflowVersionToSeparateWriteTxWhenExtensionCrossesBoundary) {
        // given
        auto writeTxs = MakeWriteTxs(2, {1, 2, 3});
        writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(25), Version(40)}), {Version(30)}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(25)), 3);
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(40)), 3);
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(20)), 2);
    }

    Y_UNIT_TEST(ShouldReportTxIdsExhaustedWhenNoTxIdsAreAllocated) {
        // given
        auto writeTxs = MakeWriteTxs(5, TVector<ui64>{});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // then
        UNIT_ASSERT(assignment.PendingVersionToWriteTxId.empty());
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TxIdsExhausted);
    }

    Y_UNIT_TEST(ShouldAssignPendingVersionsUntilTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(10)), 1);
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TxIdsExhausted);
    }

    Y_UNIT_TEST(ShouldAssignLaterWriteTxWhenLaterMatchIsRequested) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, false);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, true);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(20)), 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldWriteOnlyExtendedVersionWhenWriteTxIsOpenedAndExtendedInOneAssignment) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20), Version(30)}), {}, false);

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(20)), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingVersionToWriteTxId.at(Version(30)), 1);
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.at(Version(30)), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(0), Version(20));
    }

    Y_UNIT_TEST(ShouldDeleteEveryExtendedVersionWhenLastWriteTxIsExtendedTwiceBeforeSave) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);
        writeTxs.ExtractChanges();
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, false);

        // when
        writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {}, false);

        // then
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.at(Version(40)), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(0), Version(20));
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(1), Version(30));
    }

    Y_UNIT_TEST(ShouldReturnWriteTxWithSmallestEndWhenCommitIsRequested) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20), Version(30)}), {}, false);

        // when
        const auto writeTx = writeTxs.GetWriteTxToCommit();

        // then
        UNIT_ASSERT(writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->WriteTxId, 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->Version, Version(20));
    }

    Y_UNIT_TEST(ShouldDeleteVersionWhenWriteTxCommitIsConfirmed) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);
        writeTxs.ExtractChanges();

        // when
        writeTxs.ConfirmWriteTxCommit(1);

        // then
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT(changes.Inserted.empty());
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(0), Version(20));
        UNIT_ASSERT(writeTxs.GetAssignedTxIds().empty());
    }

    Y_UNIT_TEST(ShouldStartWithoutChangesWhenCreatedFromSavedWriteTxs) {
        // given
        TMap<TRowVersion, ui64> savedWriteTxs{{Version(50), 7}};

        // when
        TGlobalWriteTxs writeTxs(TGlobalWriteTxsConfig{.MaxOpenWriteTxs = 5}, MakeAllocatedTxIds({}), std::move(savedWriteTxs));

        // then
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT(changes.Inserted.empty());
        UNIT_ASSERT(changes.Deleted.empty());
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(50)), 7);
    }

    Y_UNIT_TEST(ShouldReturnFoundVersionForIndexWhenLaterWriteTxExists) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, false);

        // when
        const auto writeTx = writeTxs.AssignIndexWriteTx(Version(20), Version(10), 0);

        // then
        UNIT_ASSERT(writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->WriteTxId, 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->Version, Version(30));
    }

    Y_UNIT_TEST(ShouldExtendLastWriteTxForIndexWhenItEndsAfterJoin) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto writeTx = writeTxs.AssignIndexWriteTx(Version(30), Version(10), 0);

        // then
        UNIT_ASSERT(writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->WriteTxId, 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->Version, Version(30));
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldOpenWriteTxForIndexWhenLastWriteTxIsCommitting) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto writeTx = writeTxs.AssignIndexWriteTx(Version(30), Version(10), 1);

        // then
        UNIT_ASSERT(writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->WriteTxId, 2);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldNotAssignIndexWriteTxWhenLastWriteTxEndsBeforeJoinAndTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);

        // when
        const auto writeTx = writeTxs.AssignIndexWriteTx(Version(30), Version(25), 0);

        // then
        UNIT_ASSERT(!writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldNotAssignIndexWriteTxWhenOpenWriteTxsAreAboveLimit) {
        // given
        const auto allocatedTxIds = MakeAllocatedTxIds({1, 2, 3});
        auto writeTxs = MakeWriteTxsWithAllocatedTxIds(1, allocatedTxIds);
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, false);
        writeTxs.AssignIndexWriteTx(Version(30), Version(10), 1);

        // when
        const auto writeTx = writeTxs.AssignIndexWriteTx(Version(40), Version(35), 1);

        // then
        UNIT_ASSERT(!writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(allocatedTxIds->Count(), 1);
    }

    Y_UNIT_TEST(ShouldOpenWriteTxAtJoinWhenIndexJoinStarts) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});

        // when
        const bool started = writeTxs.StartIndexJoin(Version(30));

        // then
        UNIT_ASSERT(started);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().at(Version(30)), 1);
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.at(Version(30)), 1);
    }

    Y_UNIT_TEST(ShouldNotStartIndexJoinWhenTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(5, TVector<ui64>{});

        // when
        const bool started = writeTxs.StartIndexJoin(Version(30));

        // then
        UNIT_ASSERT(!started);
        UNIT_ASSERT(writeTxs.GetAssignedTxIds().empty());
        UNIT_ASSERT(writeTxs.ExtractChanges().Inserted.empty());
    }
}

}
