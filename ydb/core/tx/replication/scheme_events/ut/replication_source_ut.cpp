#include "mocks.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/replication_source.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

NKikimrScheme::TEvTxEventsBatch MakeBatch(const TVector<NKikimrScheme::TTxEvent>& txEvents) {
    NKikimrScheme::TEvTxEventsBatch batch;
    batch.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
    for (const auto& txEvent : txEvents) {
        *batch.AddItems() = txEvent;
    }
    return batch;
}

NKikimrScheme::TEvTxEventsBatch MakeResyncRequired() {
    NKikimrScheme::TEvTxEventsBatch batch;
    batch.SetStatus(NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    return batch;
}

class TReplicationSourceFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.GetAppData().Icb->CreateConfigControls(true);
        Runtime.SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
    }

    void StartReplicationSource() {
        Runtime.Register(CreateReplicationSource({
            .SchemeCache = SchemeCache,
            .SchemeShard = SchemeShard,
            .TopicWriter = TopicWriter,
        }));
    }

    auto& GetSettings() {
        return Runtime.GetAppData().Icb->ReplicationControls.SchemeEvents;
    }

    void WaitForReads(size_t count) {
        Runtime.WaitFor("journal reads", [&] {
            return SchemeShard->ConfirmedSeqNos.size() >= count;
        });
    }

    void WaitForWrites(size_t count) {
        Runtime.WaitFor("topic writes", [&] {
            return TopicWriter->Writes.size() >= count;
        });
    }

    TTestBasicRuntime Runtime;
    const std::shared_ptr<TSchemeCacheClientMock> SchemeCache = std::make_shared<TSchemeCacheClientMock>();
    const std::shared_ptr<TSchemeShardClientMock> SchemeShard = std::make_shared<TSchemeShardClientMock>();
    const std::shared_ptr<TTopicWriterMock> TopicWriter = std::make_shared<TTopicWriterMock>();
};

}

Y_UNIT_TEST_SUITE_F(TReplicationSourceTest, TReplicationSourceFixture) {
    Y_UNIT_TEST(ShouldPublishEventWithHeaderAndConfirmItWithNextRead) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeTxEvent(7, NSchemeShard::TxDropResourcePool)}));
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].SeqNo, 7u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].Batch.EventsSize(), 1u);
        const auto& event = TopicWriter->Writes[0].Batch.GetEvents(0);
        UNIT_ASSERT(event.HasResourcePoolDropped());
        UNIT_ASSERT_VALUES_EQUAL(event.GetSeqNo(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPath(), PoolPath);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetPathOwnerId(), PoolPathId.OwnerId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetEntity().GetLocalPathId(), PoolPathId.LocalPathId);
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion().GetTxId(), 560u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion().GetPlanStep(), 9100u);
        UNIT_ASSERT_VALUES_EQUAL(event.GetVersion().GetObjectVersion(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[0], 0u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldConfirmWithoutPublishingWhenHandlerRegistersNothing) {
        // given
        SchemeShard->Batches.Push(MakeBatch({
            MakeTxEvent(7, NSchemeShard::TxSplitTablePartition),
            MakeTxEvent(8, NSchemeShard::TxMergeTablePartition),
        }));

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 8u);
    }

    Y_UNIT_TEST(ShouldNotTakeNextEventUntilFailedOneIsHandled) {
        // given
        TControlBoard::SetValue(1, GetSettings().HandlerAttempts);
        SchemeShard->Batches.Push(MakeBatch({
            MakeTxEvent(7, NSchemeShard::TxAlterResourcePool),
            MakeTxEvent(8, NSchemeShard::TxDropResourcePool),
        }));
        SchemeCache->Results.Push(MakeUnavailable());
        SchemeCache->Results.Push(MakePoolEntry("2"));
        TopicWriter->Results.Push(TOk{});
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].SeqNo, 7u);
        UNIT_ASSERT_VALUES_EQUAL(GetQueryLimit(TopicWriter->Writes[0].Batch.GetEvents(0)), "2");
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[1].SeqNo, 8u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 8u);
    }

    Y_UNIT_TEST(ShouldRepeatOnlyPublicationWhenTopicFails) {
        // given
        SchemeShard->Batches.Push(MakeBatch({MakeTxEvent(7, NSchemeShard::TxAlterResourcePool)}));
        SchemeCache->Results.Push(MakePoolEntry("2"));
        TopicWriter->Results.Push(MakeUnavailable());
        TopicWriter->Results.Push(TOk{});

        // when
        StartReplicationSource();
        WaitForReads(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].SeqNo, 7u);
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[1].SeqNo, 7u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->ConfirmedSeqNos[1], 7u);
    }

    Y_UNIT_TEST(ShouldNotConfirmAnythingWhenResyncIsRequired) {
        // given
        SchemeShard->Batches.Push(MakeResyncRequired());
        SchemeShard->Batches.Push(MakeResyncRequired());

        // when
        StartReplicationSource();
        WaitForReads(3);

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
        for (const ui64 confirmedSeqNo : SchemeShard->ConfirmedSeqNos) {
            UNIT_ASSERT_VALUES_EQUAL(confirmedSeqNo, 0u);
        }
    }

    Y_UNIT_TEST(ShouldNotReadWhenDisabled) {
        // given
        TControlBoard::SetValue(0, GetSettings().Enabled);

        // when
        StartReplicationSource();
        Runtime.SimulateSleep(TDuration::Seconds(10));

        // then
        UNIT_ASSERT(SchemeShard->ConfirmedSeqNos.empty());
    }

    Y_UNIT_TEST(ShouldNotHandleReadEventsWhenDisabledAfterReading) {
        // given
        SchemeShard->Batches.Push(MakeBatch({
            MakeTxEvent(7, NSchemeShard::TxAlterResourcePool),
            MakeTxEvent(8, NSchemeShard::TxDropResourcePool),
        }));
        StartReplicationSource();
        Runtime.WaitFor("the first event to be read", [&] {
            return !SchemeCache->Calls.empty();
        });
        TControlBoard::SetValue(0, GetSettings().Enabled);

        // when
        SchemeCache->Results.Push(MakePoolEntry("2"));
        TopicWriter->Results.Push(TOk{});
        Runtime.SimulateSleep(TDuration::Seconds(30));

        // then
        UNIT_ASSERT(TopicWriter->Writes.empty());
    }

    Y_UNIT_TEST(ShouldStartReadingWhenEnabledAtRuntime) {
        // given
        TControlBoard::SetValue(0, GetSettings().Enabled);
        SchemeShard->Batches.Push(MakeBatch({MakeTxEvent(7, NSchemeShard::TxDropResourcePool)}));
        TopicWriter->Results.Push(TOk{});
        StartReplicationSource();
        Runtime.SimulateSleep(TDuration::Seconds(10));

        // when
        TControlBoard::SetValue(1, GetSettings().Enabled);
        WaitForWrites(1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(TopicWriter->Writes[0].SeqNo, 7u);
    }
}

}
