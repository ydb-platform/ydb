#include "lock_change_records_backlog.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>

namespace NKikimr::NDataShard {

namespace {

using TChange = TLockChangeRecordsBacklog::TChange;
using TRecordInfo = TLockChangeRecordsBacklog::TRecordInfo;

const TPathId IndexPathId(1, 10);
const TPathId OtherIndexPathId(1, 20);

TVector<TChange> MakeChanges(ui64 firstOrder, ui64 lastOrder, const TPathId& pathId = IndexPathId, ui64 bodySize = 1) {
    TVector<TChange> changes;
    for (ui64 order = firstOrder; order <= lastOrder; ++order) {
        changes.push_back(TChange{
            .Order = order,
            .Group = 0,
            .Step = 0,
            .TxId = 0,
            .PathId = pathId,
            .BodySize = bodySize,
            .TableId = TPathId(1, 2),
            .SchemaVersion = 1,
        });
    }
    return changes;
}

template <typename TItem>
TString JoinOrders(const TVector<TItem>& items) {
    TVector<ui64> orders;
    for (const auto& item : items) {
        orders.push_back(item.Order);
    }
    return JoinSeq(",", orders);
}

void EnqueuePage(TLockChangeRecordsBacklog& backlog, const TVector<TChange>& page) {
    for (const auto& change : page) {
        backlog.CompleteEnqueue(change.PathId, change.Order);
    }
}

void DeliverPage(TLockChangeRecordsBacklog& backlog, const TVector<TChange>& page) {
    for (const auto& change : page) {
        backlog.CompleteDelivery(change.PathId, change.BodySize);
    }
}

}

Y_UNIT_TEST_SUITE(LockChangeRecordsBacklog) {
    Y_UNIT_TEST(ShouldExtractChangesInOrderWhenPageCoversTwoCommits) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 3));
        backlog.AddCommit(MakeChanges(4, 6));

        // when
        const auto page = backlog.ExtractPage(5, 100);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(page), "1,2,3,4,5");
        UNIT_ASSERT_VALUES_EQUAL(backlog.GetItems(), 1);
        UNIT_ASSERT_VALUES_EQUAL(backlog.GetBytes(), 1);
    }

    Y_UNIT_TEST(ShouldExtractNextPageOnlyWhenPreviousOneIsDelivered) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 4));
        const auto page = backlog.ExtractPage(2, 100);
        EnqueuePage(backlog, page);
        UNIT_ASSERT(backlog.ExtractPage(2, 100).empty());

        // when
        DeliverPage(backlog, page);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(backlog.ExtractPage(2, 100)), "3,4");
    }

    Y_UNIT_TEST(ShouldLimitPageByBytes) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 3, IndexPathId, 10));

        // when
        const auto page = backlog.ExtractPage(100, 25);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(page), "1,2");
    }

    Y_UNIT_TEST(ShouldExtractOneChangeWhenItIsLargerThanPage) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 2, IndexPathId, 100));

        // when
        const auto page = backlog.ExtractPage(100, 10);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(page), "1");
    }

    Y_UNIT_TEST(ShouldExtractChangesOfOneIndexWhenAnotherIsNotDelivered) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 4));
        backlog.AddCommit(MakeChanges(5, 8, OtherIndexPathId));
        EnqueuePage(backlog, backlog.ExtractPage(4, 100));

        // when
        backlog.CompleteDelivery(OtherIndexPathId, 1);
        backlog.CompleteDelivery(OtherIndexPathId, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(backlog.ExtractPage(4, 100)), "7,8");
    }

    Y_UNIT_TEST(ShouldPostponeRecordUntilExtractedPageIsEnqueued) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 2));
        const auto page = backlog.ExtractPage(100, 100);
        UNIT_ASSERT(backlog.TryPostpone(TRecordInfo(3, IndexPathId, 1)));
        UNIT_ASSERT(backlog.ExtractUnblockedRecords().empty());

        // when
        EnqueuePage(backlog, page);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(backlog.ExtractUnblockedRecords()), "3");
        UNIT_ASSERT(!backlog.TryPostpone(TRecordInfo(4, IndexPathId, 1)));
    }

    Y_UNIT_TEST(ShouldReleaseRecordsOfOneIndexWhenAnotherHasEarlierChanges) {
        // given
        TLockChangeRecordsBacklog backlog;
        backlog.AddCommit(MakeChanges(1, 2));
        backlog.AddCommit(MakeChanges(3, 3, OtherIndexPathId));
        const auto page = backlog.ExtractPage(2, 100);
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(page), "1,3");
        UNIT_ASSERT(backlog.TryPostpone(TRecordInfo(4, IndexPathId, 1)));
        UNIT_ASSERT(backlog.TryPostpone(TRecordInfo(5, OtherIndexPathId, 1)));

        // when
        EnqueuePage(backlog, page);

        // then
        UNIT_ASSERT_VALUES_EQUAL(JoinOrders(backlog.ExtractUnblockedRecords()), "5");
    }

    Y_UNIT_TEST(ShouldNotPostponeRecordWhenItIsEarlierOrBelongsToAnotherIndex) {
        // given
        TLockChangeRecordsBacklog backlog;

        // when
        backlog.AddCommit(MakeChanges(5, 6));

        // then
        UNIT_ASSERT(!backlog.TryPostpone(TRecordInfo(4, IndexPathId, 1)));
        UNIT_ASSERT(!backlog.TryPostpone(TRecordInfo(7, OtherIndexPathId, 1)));
    }
}

}
