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

TIndexBuilds IndexBuildWithoutJoin() {
    TIndexBuilds indexBuilds;
    indexBuilds[{1, 1}] = NKikimrReplication::TIndexBuildState();
    return indexBuilds;
}

TIndexBuilds IndexBuildWithJoin(const TRowVersion& joinVersion) {
    auto indexBuilds = IndexBuildWithoutJoin();
    joinVersion.ToProto(indexBuilds[{1, 1}].MutableJoinVersion());
    return indexBuilds;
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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldExtendLastWriteTxToPendingVersionWhenLimitIsReached) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TooManyOpenTxIds);
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first.To, Version(30));
    }

    Y_UNIT_TEST(ShouldAssignByNextVersionWhenLimitIsReachedBelowLastVersion) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());
        writeTxs.ExtractChanges();

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.begin()->first.From, Version(20));
        UNIT_ASSERT(changes.Deleted.empty());
    }

    Y_UNIT_TEST(ShouldOpenSeparateWriteTxWhenExtensionCrossesIndexJoin) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), IndexBuildWithJoin(Version(30)), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldOpenSeparateWriteTxWhenLastWriteTxEndsAtIndexJoin) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.StartIndexJoin(Version(30));

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), IndexBuildWithJoin(Version(30)), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldExtendLastWriteTxWhenIndexJoinIsBeforeLastWriteTx) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), IndexBuildWithJoin(Version(10)), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(40)), 1);
    }

    Y_UNIT_TEST(ShouldLeaveVersionUnassignedWhenIndexJoinNeedsWriteTxAndTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), IndexBuildWithJoin(Version(30)), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT(assignment.PendingWriteTxIds.empty());
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TooManyOpenTxIds);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldAssignEveryOverflowVersionToExtendedWriteTxWhenLimitIsReached) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(30), Version(40)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>({1, 1}));
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(40)), 1);
    }

    Y_UNIT_TEST(ShouldAssignEveryOverflowVersionToSeparateWriteTxWhenExtensionCrossesIndexJoin) {
        // given
        auto writeTxs = MakeWriteTxs(2, {1, 2, 3});
        writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(25), Version(40)}), IndexBuildWithJoin(Version(30)), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>({3, 3}));
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(20)), 2);
    }

    Y_UNIT_TEST(ShouldKeepCommittingWriteTxEndWhenOverflowVersionArrivesAfterReplay) {
        // given
        auto writeTxs = MakeWriteTxs(2, {1, 2, 3});
        writeTxs.AssignTableWriteTxs(Pending({Version(50)}), {}, 0, TRowVersion::Min());
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 1, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(60)}), {}, 1, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{3});
        const auto committingWriteTx = writeTxs.FindWriteTx(1);
        UNIT_ASSERT(committingWriteTx);
        UNIT_ASSERT_VALUES_EQUAL(committingWriteTx->Version, Version(50));
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 3);
    }

    Y_UNIT_TEST(ShouldReportTxIdsExhaustedWhenNoTxIdsAreAllocated) {
        // given
        auto writeTxs = MakeWriteTxs(5, TVector<ui64>{});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT(assignment.PendingWriteTxIds.empty());
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TxIdsExhausted);
    }

    Y_UNIT_TEST(ShouldAssignPendingVersionsUntilTxIdsAreExhausted) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        UNIT_ASSERT(assignment.StopReason == EWriteTxAssignStop::TxIdsExhausted);
    }

    Y_UNIT_TEST(ShouldExtendOneWriteTxWhenSharedVersionsAreLowerAndHigher) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignSharedWriteTx(Pending({Version(20)}));

        // when
        const auto assignment = writeTxs.AssignSharedWriteTx(Pending({Version(10), Version(30)}));

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>({1, 1}));
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first.From, Version(10));
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first.To, Version(30));
    }

    Y_UNIT_TEST(ShouldJoinEarliestWriteTxOnlyDownWhenPendingVersionsAreLowerAndHigher) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // when
        writeTxs.JoinEarliestWriteTx(Pending({Version(10), Version(40)}));

        // then
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first.From, Version(10));
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.begin()->first.To, Version(30));
    }

    Y_UNIT_TEST(ShouldAssignLaterWriteTxWhenIndexBuildExists) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), IndexBuildWithoutJoin(), 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldAssignExtendedVersionToItsWriteTxWhenLimitIsNoLongerReached) {
        // given
        auto writeTxs = MakeWriteTxs(2, {1, 2, 3});
        writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, 0, TRowVersion::Min());
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());
        writeTxs.ConfirmWriteTxCommit(1);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldAssignVersionToWriteTxWhenVersionIsInsideItsRange) {
        // given
        auto writeTxs = MakeWriteTxs(2, {1, 2, 3});
        writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20)}), {}, 0, TRowVersion::Min());
        writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {}, 0, TRowVersion::Min());
        writeTxs.ConfirmWriteTxCommit(1);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldOpenWriteTxWhenUnassignedVersionIsBelowOpenWriteTx) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldSaveFirstVersionWhenLastWriteTxIsExtended) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());
        writeTxs.ExtractChanges();

        // when
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // then
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.begin()->first.From, Version(20));
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.begin()->first.To, Version(30));
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(0), Version(20));
    }

    Y_UNIT_TEST(ShouldWriteOnlyExtendedVersionWhenWriteTxIsOpenedAndExtendedInOneAssignment) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20), Version(30)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>({1, 1}));
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Inserted.at(Version(30)), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.Deleted.at(0), Version(20));
    }

    Y_UNIT_TEST(ShouldDeleteEveryExtendedVersionWhenLastWriteTxIsExtendedTwiceBeforeSave) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());
        writeTxs.ExtractChanges();
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

        // when
        writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20), Version(30)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());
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

    Y_UNIT_TEST(ShouldReuseEarliestWriteTxWhenVersionIsAlreadyCommitted) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, Version(10));

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(10)}), {}, 0, Version(10));

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
    }

    Y_UNIT_TEST(ShouldOpenWriteTxWhenAlreadyCommittedVersionArrivesDuringCommit) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, Version(10));

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(10)}), {}, 1, Version(10));

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldFindCommittingWriteTxWhenEarlierWriteTxIsOpened) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        const auto writeTx = writeTxs.FindWriteTx(1);

        // then
        UNIT_ASSERT(writeTx);
        UNIT_ASSERT_VALUES_EQUAL(writeTx->Version, Version(30));
    }

    Y_UNIT_TEST(ShouldConfirmCommitWhenEarlierWriteTxIsOpenedDuringIt) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // when
        writeTxs.ConfirmWriteTxCommit(1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetWriteTxToCommit()->WriteTxId, 2);
    }

    Y_UNIT_TEST(ShouldStartWithoutChangesWhenCreatedFromSavedWriteTxs) {
        // given
        TAssignedTxIds savedWriteTxs{{TWriteTxRange{.From = Version(40), .To = Version(50)}, 7}};

        // when
        TGlobalWriteTxs writeTxs(TGlobalWriteTxsConfig{.MaxOpenWriteTxs = 5}, MakeAllocatedTxIds({}), std::move(savedWriteTxs));

        // then
        const auto changes = writeTxs.ExtractChanges();
        UNIT_ASSERT(changes.Inserted.empty());
        UNIT_ASSERT(changes.Deleted.empty());
        const auto& assignedTxIds = writeTxs.GetAssignedTxIds();
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(50)), 7);
        UNIT_ASSERT_VALUES_EQUAL(assignedTxIds.at(Version(45)), 7);
    }

    Y_UNIT_TEST(ShouldReturnFoundVersionForIndexWhenLaterWriteTxExists) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1});
        writeTxs.AssignTableWriteTxs(Pending({Version(30)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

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
        writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());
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

    Y_UNIT_TEST(ShouldOpenWriteTxWhenLimitIsRaised) {
        // given
        auto writeTxs = MakeWriteTxs(1, {1, 2});
        writeTxs.AssignTableWriteTxs(Pending({Version(10)}), {}, 0, TRowVersion::Min());
        writeTxs.SetMaxOpenWriteTxs(2);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(20)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{2});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 2);
    }

    Y_UNIT_TEST(ShouldExtendLastWriteTxWhenLimitIsLoweredBelowOpenOnes) {
        // given
        auto writeTxs = MakeWriteTxs(5, {1, 2, 3, 4});
        writeTxs.AssignTableWriteTxs(Pending({Version(10), Version(20), Version(30)}), {}, 0, TRowVersion::Min());
        writeTxs.SetMaxOpenWriteTxs(1);

        // when
        const auto assignment = writeTxs.AssignTableWriteTxs(Pending({Version(40)}), {}, 0, TRowVersion::Min());

        // then
        UNIT_ASSERT_VALUES_EQUAL(assignment.PendingWriteTxIds, TVector<ui64>{3});
        UNIT_ASSERT_VALUES_EQUAL(writeTxs.GetAssignedTxIds().size(), 3);
    }
}

}
