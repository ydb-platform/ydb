#include "flat_executor_ut_common.h"
#include "flat_part_iter.h"

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

namespace NKikimr::NTable {

using namespace NTabletFlatExecutor;

enum : ui32  {
    KeyColumnId = 1,
    ValueColumnId = 2,
    ValueFamily2ColumnId = 3,
    ValueFamily3ColumnId = 4,
};

enum : ui32  {
    FamilyId2Channel = 2,
    FamilyId3Channel = 3,
    RoomId2 = 102,
    RoomId3 = 103,
    FamilyId2 = 202,
    FamilyId3 = 205,
};

class TTxInitSchema : public ITransaction {
public:
    TTxInitSchema(const TVector<ui32>& tableIds, bool addColumnsInFamily = false, bool allowLogBatching = false)
        : TableIds(tableIds)
        , AddColumnsInFamily(addColumnsInFamily)
        , AllowLogBatching(allowLogBatching)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        TCompactionPolicy policy;
        policy.MinBTreeIndexNodeSize = 128;

        for (const auto& tableId : TableIds) {
            if (txc.DB.GetScheme().GetTableInfo(tableId)) {
                continue;
            }

            auto alter = txc.DB.Alter()
                .AddTable("test" + ToString(tableId), tableId)
                .AddColumn(tableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(tableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(tableId, KeyColumnId)
                .SetCompactionPolicy(tableId, policy)
                .SetExecutorAllowLogBatching(AllowLogBatching);

            if (AddColumnsInFamily) {
                txc.DB.Alter()
                    .SetRoom(tableId, RoomId2, FamilyId2Channel, {FamilyId2Channel}, FamilyId2Channel)
                    .AddFamily(tableId, FamilyId2, RoomId2)
                    .AddColumn(tableId, "value_family_2", ValueFamily2ColumnId, NScheme::TString::TypeId, false, false)
                    .AddColumnToFamily(tableId, ValueFamily2ColumnId, FamilyId2);

                txc.DB.Alter()
                    .SetRoom(tableId, RoomId3, FamilyId3Channel, {FamilyId3Channel}, FamilyId3Channel)
                    .AddFamily(tableId, FamilyId3, RoomId3)
                    .AddColumn(tableId, "value_family_3", ValueFamily3ColumnId, NScheme::TString::TypeId, false, false)
                    .AddColumnToFamily(tableId, ValueFamily3ColumnId, FamilyId3);
            }
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    const TVector<ui32> TableIds;
    const bool AddColumnsInFamily;
    const bool AllowLogBatching;
};

class TTxWriteRow : public ITransaction {
public:
    TTxWriteRow(ui32 tableId, i64 key, TString value, ui32 valueColumnId = ValueColumnId,
                TRowVersion version = TRowVersion::Min())
        : TableId(tableId)
        , Key(key)
        , Value(std::move(value))
        , ValueColumnId_(valueColumnId)
        , Version(version)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = NScheme::TInt64::TInstance(Key);

        const auto val = NScheme::TString::TInstance(Value);
        NTable::TUpdateOp ops{ ValueColumnId_, NTable::ECellOp::Set, val };

        txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops }, Version);
        
        return true;
    }

    void Complete(const TActorContext&ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    ui32 TableId;
    i64 Key;
    TString Value;
    ui32 ValueColumnId_;
    TRowVersion Version;
};

class TTxDeleteRow : public ITransaction {
public:
    TTxDeleteRow(ui32 tableId, i64 key)
        : TableId(tableId)
        , Key(key)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = NScheme::TInt64::TInstance(Key);

        txc.DB.Update(TableId, NTable::ERowOp::Erase, { key }, {});
        
        return true;
    }

    void Complete(const TActorContext&ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    ui32 TableId;
    i64 Key;
};

struct TTxDropTable : ITransaction {
    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        txc.DB.Alter().DropTable(101);
        return true;
    }
    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

class TTxFullScan : public ITransaction {
public:
    TTxFullScan(ui32 tableId, int& readRows)
        : TableId(tableId)
        , ReadRows(readRows)
    {
        ReadRows = 0;
    }

    bool Execute(TTransactionContext &txc, const TActorContext &) override
    {
        TVector<NTable::TTag> tags{ { KeyColumnId, ValueColumnId } };

        auto iter = txc.DB.IterateRange(TableId, { }, tags);

        ReadRows = 0;
        while (iter->Next(ENext::Data) == EReady::Data) {
            ReadRows++;
        }

        if (iter->Last() != EReady::Page) {
            return true;
        }

        return false;
    }

    void Complete(const TActorContext &ctx) override
    {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    ui32 TableId;
    int& ReadRows;
};

int BlobStorageValueCount(TMyEnvBase& env, const TString& value, ui32 channel) {
    int count = 0;
    env.SendEvToBSProxy(channel, new NFake::TEvBlobStorageContainsRequest(value));
    auto ev = env.GrabEdgeEvent<NFake::TEvBlobStorageContainsResponse>();
    for (const auto& blobInfo : ev->Get()->Contains) {
        UNIT_ASSERT(blobInfo.BlobId.Channel() == channel);
        if (!blobInfo.DoNotKeep) {
            ++count;
        }
    }
    return count;
}

int BlobStorageValueCountInAllGroups(TMyEnvBase& env, const TString& value) {
    int count = 0;
    for (auto group : xrange(env.StorageGroupCount)) {
        count += BlobStorageValueCount(env, value, group);
    }
    return count;
}

enum : ui32 {
    ExternalBlobEdge = 1024,
    RevisionColumnId = 5,
    MarkerColumnId = 6,
};

class TTxConfigureExternalBlobs : public ITransaction {
public:
    explicit TTxConfigureExternalBlobs(ui32 tableId, ui32 largeEdge = ExternalBlobEdge)
        : TableId(tableId)
        , LargeEdge(largeEdge)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (!txc.DB.GetScheme().GetTableInfo(TableId)) {
            TCompactionPolicy policy;
            policy.MinBTreeIndexNodeSize = 128;
            txc.DB.Alter()
                .AddTable("test" + ToString(TableId), TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "revision", RevisionColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "marker", MarkerColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId)
                .SetRoom(TableId, 0, 1, {2}, 1)
                .SetCompactionPolicy(TableId, policy);
        }
        txc.DB.Alter().SetFamilyBlobs(TableId, NTable::TColumn::LeaderFamily, 16, LargeEdge);

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    const ui32 TableId;
    const ui32 LargeEdge;
};

Y_UNIT_TEST_SUITE(Vacuum) {
    ui32 TestTabletFlags = ui32(NFake::TDummy::EFlg::Comp) | ui32(NFake::TDummy::EFlg::Vac);

    void CheckCompletionMayStopTablet(bool moveData) {
        class TContextCheckingTablet : public NFake::TDummy {
        public:
            TContextCheckingTablet(const TActorId& tablet, TTabletStorageInfo* info, const TActorId& edge)
                : TDummy(tablet, info, edge)
                , Edge(edge)
            {}

            void VacuumComplete(ui64 generation, const TActorContext& ctx) override {
                UNIT_ASSERT_VALUES_EQUAL(ctx.SelfID, SelfId());
                ctx.Send(Edge, new NFake::TEvDataCleaned(generation));
                HandlePoison(ctx);
            }

            const TActorId Edge;
        };

        TMyEnvBase env;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TContextCheckingTablet(tablet, info, env.Edge);
        });
        env.WaitFor<NFake::TEvReady>();
        const ui32 expectedSnapshots = moveData ? 6 : 3;
        ui32 snapshots = 0;
        ui32 finalSnapshotStep = 0;
        auto commits = env->AddObserver<TEvTablet::TEvCommit>([&](auto& ev) {
            if (ev->Get()->IsSnapshot && ++snapshots == expectedSnapshots) {
                finalSnapshotStep = ev->Get()->Step;
            }
        });
        auto results = env->AddObserver<TEvTablet::TEvCommitResult>([&](auto& ev) {
            if (finalSnapshotStep && ev->Get()->Step == finalSnapshotStep) {
                ev->Get()->YellowMoveChannels.push_back(1);
            }
        });
        env.SendSync(new NFake::TEvCall{[moveData](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            if (moveData) {
                // Both owner notifications are due when the last run completes.
                executor->StartMoveDataVacuumFromOwner({4});
            }
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, expectedSnapshots);
    }

    Y_UNIT_TEST(CompletionMayStopTablet) {
        CheckCompletionMayStopTablet(false);
    }

    Y_UNIT_TEST(CompletionMayStopTabletBeforeMoveDataNotification) {
        CheckCompletionMayStopTablet(true);
    }

    Y_UNIT_TEST(StartVacuumNoTables) {
        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);
    }

    Y_UNIT_TEST(StartVacuumNoTablesWithRestart) {
        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev1 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->VacuumGeneration, 234);

        env.RestartTablet(TestTabletFlags);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } }, true);
        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 235);
    }

    Y_UNIT_TEST(StartVacuumLog) {
        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }, true) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, "Some_value") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, "Some_other_value", ValueFamily2ColumnId) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        // short string should be present uncompressed in log and sst
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, "Some_value", 1), 2);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, "Some_other_value", 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, "Some_other_value", 2), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, "Some_value"), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, "Some_other_value"), 0);
    }

    Y_UNIT_TEST(StartVacuum) {
        TString value42(size_t(100 * 1024), 'a');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
    }

    Y_UNIT_TEST(StartVacuumMultipleFamilies) {
        TString value42(size_t(100 * 1024), 'a');
        TString value43(size_t(100 * 1024), 'b');
        TString value44(size_t(100 * 1024), 'c');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }, true) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, value43, ValueFamily2ColumnId) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 44, value44, ValueFamily3ColumnId) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 2), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value44, 3), 1);

        // delete row with value in family 3 and cleanup

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 44) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 2);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev1 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 2), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value44), 0);

        // restart and delete other rows with deffered GC in family 2

        env.RestartTablet(TestTabletFlags);

        readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) }, true);
        UNIT_ASSERT_EQUAL(readRows, 2);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 2), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value44), 0);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) });

        // defer GC after compaction in channel 2
        TBlockEvents<TEvBlobStorage::TEvCollectGarbage> gcEvents(*env, [](const auto& ev) {
            return ev->Get()->Channel == 2;
        });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        env->WaitFor("gc events", [&gcEvents]{ return gcEvents.size() >= 1; });

        // should not be cleaned without GC
        UNIT_ASSERT(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(10)));

        gcEvents.Stop().Unblock();
        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 235);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value44), 0);
    }

    Y_UNIT_TEST(StartVacuumMultipleTables) {
        TString value42(size_t(100 * 1024), 'a');
        TString value43(size_t(100 * 1024), 'b');
        TString value44(size_t(100 * 1024), 'c');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101, 102, 103 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(102, 43, value43) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(103, 44, value44) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new NFake::TEvCompact(102));
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new NFake::TEvCompact(103));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value44, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(102, 43) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(103, 44) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(102, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(103, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value44), 0);
    }

    Y_UNIT_TEST(StartVacuumWithFollowers) {
        TString value41(size_t(100 * 1024), 'a');
        TString value42(size_t(100 * 1024), 'b');
        TString value43(size_t(100 * 1024), 'c');

        TMyEnvBase env;
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
        env->SetLogPriority(NKikimrServices::TABLET_MAIN, NActors::NLog::PRI_TRACE);
        env.FireDummyTablet(TestTabletFlags);

        env.FireDummyFollower(1);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 41, value41) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        env.FireDummyFollower(2);
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, value43) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value41, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 41) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value41), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
    }

    Y_UNIT_TEST(StartVacuumMultipleTimes) {
        TString value42(size_t(100 * 1024), 'b');
        TString value43(size_t(90 * 1024), 'f');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev1 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->VacuumGeneration, 235); // only last genration should be present

        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, value43) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) });
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendAsync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(236ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        env.SendAsync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(237ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 237); // only last genration should be present

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
    }

    Y_UNIT_TEST(StartVacuumEmptyTable) {
        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        auto ev = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->VacuumGeneration, 234);
    }

    Y_UNIT_TEST(StartVacuumWithRestarts) {
        TString value42(size_t(100 * 1024), 'a');
        TString value43(size_t(100 * 1024), 'b');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, value43) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 1), 1);

        env.RestartTablet(TestTabletFlags);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) }, true);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev1 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->VacuumGeneration, 234);

        env.RestartTablet(TestTabletFlags);

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) }, true);
        UNIT_ASSERT_EQUAL(readRows, 1);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        // defer GC after compaction in channel 1
        TBlockEvents<TEvBlobStorage::TEvCollectGarbage> gcEvents(*env, [](const auto& ev) {
            return ev->Get()->Channel == 1;
        });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        env->WaitFor("gc events", [&gcEvents]{ return gcEvents.size() >= 1; });

        // should not be cleaned without GC
        UNIT_ASSERT(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(10)));

        gcEvents.Stop().Unblock();
        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 235);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
    }

    Y_UNIT_TEST(StartVacuumRetryWithNotGreaterGenerations) {
        TString value42(size_t(100 * 1024), 'a');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev1 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev1->Get()->VacuumGeneration, 234);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(115ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 234);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev3 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev3->Get()->VacuumGeneration, 234);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
    }

    Y_UNIT_TEST(StartVacuumWithTabletGCErrors) {
        TString value42(size_t(100 * 1024), 'a');
        TString value43(size_t(100 * 1024), 'b');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }, true) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 43, value43, ValueFamily2ColumnId) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 2), 1);

        env.RestartTablet(TestTabletFlags);

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) }, true);
        UNIT_ASSERT_EQUAL(readRows, 2);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value43, 2), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 43) });

        // channel 2 contains only compacted table data
        TBlockEvents<TEvBlobStorage::TEvCollectGarbageResult> gcResults(*env, [](const auto& ev) {
            return ev->Get()->Channel == 2;
        });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        env->WaitFor("gc results", [&gcResults]{ return gcResults.size() >= 1; });

        // should not be cleaned without GC
        UNIT_ASSERT(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(10)));

        // convert all caught results to errors that should be retried
        TWaitForFirstEvent<TEvBlobStorage::TEvCollectGarbageResult> retriedGcResults(*env, [](const auto& ev) {
            return ev->Get()->Channel == 2 && ev->Get()->Status == NKikimrProto::OK;
        });
        for (auto& gcResult : gcResults) {
            gcResult->Get()->Status = NKikimrProto::ERROR;
        }
        gcResults.Stop().Unblock();
        retriedGcResults.Wait();
        retriedGcResults.Stop();

        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 235);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value43), 0);
    }

    Y_UNIT_TEST(EmptyGcRetryResumesVacuum) {
        struct TStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) override {
                auto* info = NFake::TStarter::MakeTabletInfo(tablet, channels);
                // All test blobs belong to the latest entry; the old group is empty.
                info->Channels[2].History.emplace_back(1, 3);
                return info;
            }
        } starter;
        TMyEnvBase env;
        auto fire = [&] {
            // Enable history tracking at boot, then pause cutting until S2.
            env->GetAppData().FeatureFlags.SetEnableCutHistory(true);
            auto bootCommits = env->AddObserver<TEvTablet::TEvCommit>([&](auto& ev) {
                if (ev->Get()->IsSnapshot) {
                    env->GetAppData().FeatureFlags.SetEnableCutHistory(false);
                }
            });
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
                return new NFake::TDummy(tablet, info, env.Edge, TestTabletFlags);
            }, 0, &starter);
            env.WaitFor<NFake::TEvReady>();
            env->GetAppData().FeatureFlags.SetEnableCutHistory(false);
        };
        fire();
        env.SendSync(new NFake::TEvExecute{new TTxInitSchema({101}, true)});
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 42, TString(100 * 1024, 'a'), ValueFamily2ColumnId)});
        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new NFake::TEvExecute{new TTxDropTable});
        env.SendSync(new TEvents::TEvPoison, false, true);

        ui32 ordinaryRequests = 0;
        ui32 hardRequests = 0;
        auto collections = env->AddObserver<TEvBlobStorage::TEvCollectGarbage>([&](auto& ev) {
            const auto* gc = ev->Get();
            if (gc->Channel != 2) {
                return;
            }
            if (gc->Hard) {
                ++hardRequests;
                UNIT_ASSERT_VALUES_EQUAL(gc->CollectGeneration, 0);
                UNIT_ASSERT_VALUES_EQUAL(gc->CollectStep, Max<ui32>());
                UNIT_ASSERT(!gc->Keep && !gc->DoNotKeep);
            } else {
                ++ordinaryRequests;
                UNIT_ASSERT_VALUES_EQUAL(gc->CollectGeneration, gc->RecordGeneration);
            }
        });
        TBlockEvents<TEvBlobStorage::TEvCollectGarbageResult> ordinaryResults(*env, [](const auto& ev) {
            return ev->Get()->Channel == 2;
        });
        fire();
        env->WaitFor("ordinary GC after restart", [&] { return !ordinaryResults.empty(); });

        ui32 snapshots = 0;
        ui32 firstSnapshot = 0;
        ui32 secondSnapshot = 0;
        ui32 requestsBeforeFinalSnapshot = 0;
        auto commits = env->AddObserver<TEvTablet::TEvCommit>([&](auto& ev) {
            if (ev->Get()->IsSnapshot) {
                if (++snapshots == 1) {
                    firstSnapshot = ev->Get()->Step;
                } else if (snapshots == 2) {
                    secondSnapshot = ev->Get()->Step;
                    env->GetAppData().FeatureFlags.SetEnableCutHistory(true);
                } else if (snapshots == 3) {
                    requestsBeforeFinalSnapshot = ordinaryRequests + hardRequests;
                }
            }
        });
        TBlockEvents<TEvTablet::TEvCommitResult> firstCommit(*env, [&](const auto& ev) {
            return firstSnapshot && ev->Get()->Step == firstSnapshot;
        });
        TBlockEvents<TEvTablet::TEvSnapshotConfirmed> confirmations(*env);
        TBlockEvents<TEvTablet::TEvGcForStepAckResponse> tabletGc(*env);
        env.SendSync(new NFake::TEvCall{[](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        env->WaitFor("first vacuum snapshot", [&] { return !firstCommit.empty(); });

        // S1 was generated with ordinary GC in flight. Finish it before S1 commits,
        // leaving an empty channel with a committed current-generation barrier.
        ordinaryResults.Stop().Unblock();
        env->SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(ordinaryRequests > 0);
        UNIT_ASSERT_VALUES_EQUAL(hardRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 1);

        TBlockEvents<TEvBlobStorage::TEvCollectGarbageResult> hardResults(*env, [](const auto& ev) {
            return ev->Get()->Channel == 2;
        });
        firstCommit.Stop().Unblock();
        env->WaitFor("hard barrier from second snapshot", [&] { return !hardResults.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 2);
        UNIT_ASSERT_VALUES_EQUAL(hardRequests, 1);
        UNIT_ASSERT_VALUES_EQUAL(hardResults.size(), 1);
        const auto executorId = hardResults.front()->GetRecipientRewrite();

        // Retain the actual timer scheduled by the failed GC response. Its event
        // type is private to the executor, so select its short self-timer instead.
        TAutoPtr<IEventHandle> retry;
        const auto failedAt = env->GetCurrentTime();
        TTestActorRuntimeBase::TScheduledEventsSelector previousSelector;
        previousSelector = env->SetScheduledEventsSelectorFunc([&](auto& runtime, auto& scheduled, auto& queue) {
            if (!retry) {
                for (auto it = scheduled.begin(); it != scheduled.end(); ++it) {
                    if (it->Event->GetRecipientRewrite() == executorId &&
                        it->Deadline > failedAt && it->Deadline < failedAt + TDuration::MilliSeconds(10))
                    {
                        if (it->Cookie->Get()) {
                            UNIT_ASSERT(it->Cookie->Detach());
                        }
                        retry = it->Event;
                        scheduled.erase(it);
                        return;
                    }
                }
            }
            previousSelector(runtime, scheduled, queue);
        });
        Y_DEFER { env->SetScheduledEventsSelectorFunc(std::move(previousSelector)); };
        hardResults.front()->Get()->Status = NKikimrProto::ERROR;
        hardResults.Stop().Unblock();
        env->WaitFor("GC retry scheduled", [&] { return bool(retry); });
        env->SetScheduledEventsSelectorFunc(previousSelector);
        env->WaitFor("second snapshot confirmation", [&] {
            for (const auto& ev : confirmations) {
                if (ev->Get()->Step == secondSnapshot) {
                    return true;
                }
            }
            return false;
        });
        env->WaitFor("tablet GC acknowledgement", [&] { return !tabletGc.empty(); });
        confirmations.Stop().Unblock();
        tabletGc.Stop().Unblock();
        UNIT_ASSERT_C(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(1)),
            "vacuum must still wait while the empty channel has a pending retry");
        const ui32 requestsBeforeRetry = ordinaryRequests + hardRequests;

        // All confirmations, acknowledgements and progress events have drained.
        // This retry sends no request, but must itself resume vacuum progress.
        env->Send(retry.Release(), 0, true);
        auto completed = env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(1));
        UNIT_ASSERT_C(completed, "an empty GC retry must resume and complete idle vacuum");
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->VacuumGeneration, 234);
        UNIT_ASSERT_VALUES_EQUAL(requestsBeforeFinalSnapshot, requestsBeforeRetry);
        UNIT_ASSERT_VALUES_EQUAL(snapshots, 3);
    }

    Y_UNIT_TEST(StartVacuumWithSysTabletGCErrors) {
        TString value42 = "Some_value";

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }, false, true) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) }, true);
        UNIT_ASSERT_EQUAL(readRows, 1);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 0), 1);

        // make all log GC responses failed
        auto obs = env->AddObserver<TEvBlobStorage::TEvCollectGarbageResult>([](auto& ev) {
            if (ev->Get()->Channel == 0) {
                ev->Get()->Status = NKikimrProto::ERROR;
            }
        });

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(235ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        // should not be cleaned without successful log GC
        UNIT_ASSERT(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(10)));

        // make all subsequent log GC responses OK
        obs.Remove();

        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 235);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
    }

    Y_UNIT_TEST(NoTag) {
        TString value42(size_t(100 * 1024), 'a');

        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });

        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value42, 1), 1);

        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(101, readRows) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 0);

        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(TNoTag());
            executor->StartVacuum(TVacuumGeneration(555));
            executor->StartVacuum(TNoTag());
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev2 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev2->Get()->VacuumGeneration, 555);


        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(101, 42, value42) });
        env.SendSync(new NFake::TEvExecute{ new TTxDeleteRow(101, 42) });
        env.SendSync(new NFake::TEvCall{ [](auto* executor, const auto& ctx) {
            executor->StartVacuum(TNoTag());
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });
        auto ev3 = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(ev3->Get()->VacuumGeneration, 555);

        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCountInAllGroups(env, value42), 0);
    }
}

Y_UNIT_TEST_SUITE(MoveData) {

    ui32 TestTabletFlags = ui32(NFake::TDummy::EFlg::Comp) | ui32(NFake::TDummy::EFlg::Vac);

    NKikimrTabletBase::TEvMoveDataResponse::EStatus MoveData(TMyEnvBase& env, const std::vector<ui32>& groups) {
        env.SendAsync(new TEvTablet::TEvMoveData(groups));

        return env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>()->Get()->Record.GetStatus();
    }

    TVector<TLogoBlobID> LiveExternalBlobs(TMyEnvBase& env, ui32 group, const TString& value) {
        env.SendEvToBSProxy(group, new NFake::TEvBlobStorageContainsRequest(value));
        auto response = env.GrabEdgeEvent<NFake::TEvBlobStorageContainsResponse>();
        TVector<TLogoBlobID> ids;
        for (const auto& blob : response->Get()->Contains) {
            UNIT_ASSERT_VALUES_EQUAL(blob.BlobId.Channel(), 2u);
            if (!blob.DoNotKeep) {
                ids.push_back(blob.BlobId);
            }
        }
        return ids;
    }

    Y_UNIT_TEST(MoveCurrentGroup) {
        TMyEnvBase env;
        env.Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema({ 101 }) });

        // Channel 1 still writes to group 1 in the default fake storage layout
        UNIT_ASSERT_EQUAL(MoveData(env, { 1 }),
            NKikimrTabletBase::TEvMoveDataResponse::ErrorGroupIdMismatch);
    }

    Y_UNIT_TEST(MoveCurrentGroupWithFutureAssignment) {
        struct TStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32) override {
                auto* info = NFake::TStarter::MakeTabletInfo(tablet, 3);
                // At generation 2, channel 2 still writes to group 2.
                info->Channels[2].History.emplace_back(3, 3);
                return info;
            }
        } starter;

        TMyEnvBase env;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new NFake::TDummy(tablet, info, env.Edge, TestTabletFlags);
        }, 0, &starter);
        env.WaitFor<NFake::TEvReady>();

        UNIT_ASSERT_EQUAL(MoveData(env, {2}), NKikimrTabletBase::TEvMoveDataResponse::ErrorGroupIdMismatch);
        UNIT_ASSERT_EQUAL(MoveData(env, {3}), NKikimrTabletBase::TEvMoveDataResponse::ErrorGroupIdMismatch);
    }

    Y_UNIT_TEST(MoveIntermediateFutureGroup) {
        struct TStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32) override {
                auto* info = NFake::TStarter::MakeTabletInfo(tablet, 3);
                auto& history = info->Channels[2].History;
                // Group 2 is historical at generation 2 but returns at generation 3.
                history.emplace_back(2, 3);
                history.emplace_back(3, 2);
                history.emplace_back(4, 1);
                return info;
            }
        } starter;

        TMyEnvBase env;
        auto boot = [&] {
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
                return new NFake::TDummy(tablet, info, env.Edge, TestTabletFlags);
            }, 0, &starter);
            env.WaitFor<NFake::TEvReady>();
        };
        auto checkWriteGroup = [&](i64 key, const TString& value, ui32 group, ui32 generation) {
            env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, key, value)});
            env.SendSync(new NFake::TEvCompact(101));
            env.WaitFor<NFake::TEvCompacted>();
            const auto blobs = LiveExternalBlobs(env, group, value);
            UNIT_ASSERT_VALUES_EQUAL(blobs.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(blobs.front().Generation(), generation);
        };

        boot();
        // Keep the values inline in the redo log and externalize them during compaction.
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101, 64)});
        checkWriteGroup(1, TString(300, 'a'), 3, 2);
        UNIT_ASSERT_EQUAL(MoveData(env, {2}), NKikimrTabletBase::TEvMoveDataResponse::ErrorGroupIdMismatch);

        env.SendSync(new TEvents::TEvPoison, false, true);
        boot();
        checkWriteGroup(2, TString(300, 'b'), 2, 3);
        UNIT_ASSERT_EQUAL(MoveData(env, {3}), NKikimrTabletBase::TEvMoveDataResponse::Success);
    }

    Y_UNIT_TEST(DropTableWithPendingCompaction) {
        TMyEnvBase env;
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{new TTxInitSchema({101})});
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 42, "a")});

        TBlockEvents<NResourceBroker::TEvResourceBroker::TEvResourceAllocated> compaction(*env);
        env.SendAsync(new TEvTablet::TEvMoveData({4}));
        env->WaitFor("pending vacuum compaction", [&] { return !compaction.empty(); });
        env.SendSync(new NFake::TEvExecute{new TTxDropTable});
        compaction.Stop().Unblock();

        auto response = env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>();
        UNIT_ASSERT_EQUAL(response->Get()->Record.GetStatus(), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT_EQUAL(MoveData(env, {4}), NKikimrTabletBase::TEvMoveDataResponse::Success);
    }

    Y_UNIT_TEST(RepeatedGroupsShareVacuum) {
        TMyEnvBase env;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new NFake::TDummy(tablet, info, env.Edge, TestTabletFlags);
        });
        const auto tablet = env.GrabEdgeEvent<NFake::TEvReady>()->Get()->ActorId;

        ui32 gcRequests = 0;
        auto countGc = env->AddObserver<TEvTablet::TEvGcForStepAckRequest>([&](auto&) { ++gcRequests; });
        TBlockEvents<TEvTablet::TEvGcForStepAckResponse> gcAck(*env);
        env.SendEv(tablet, new TEvTablet::TEvMoveData({4, 5}));
        env->WaitFor("first vacuum GC acknowledgement", [&] { return !gcAck.empty(); });

        const auto secondSubscriber = env->AllocateEdgeActor();
        env->Send(new IEventHandle(tablet, secondSubscriber, new TEvTablet::TEvMoveData({5})));
        env.SendEv(tablet, new NFake::TEvCall{[](auto*, const auto& ctx) {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        env.WaitForWakeUp();
        gcAck.Stop().Unblock();

        for (const auto subscriber : {env.Edge, secondSubscriber}) {
            auto response = env->GrabEdgeEventRethrow<TEvTablet::TEvMoveDataResponse>(subscriber);
            UNIT_ASSERT_EQUAL(response->Get()->Record.GetStatus(), NKikimrTabletBase::TEvMoveDataResponse::Success);
        }
        UNIT_ASSERT_VALUES_EQUAL(gcRequests, 1u);
    }

    class TTxCheckBlobVersions : public ITransaction {
    public:
        TTxCheckBlobVersions(i64 key, const TString& value, TVector<TString> revisions = {"2", "3"})
            : Key(key), Value(value), Revisions(std::move(revisions))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto key = NScheme::TInt64::TInstance(Key);
            for (ui64 step = 1; step <= 1 + Revisions.size(); ++step) {
                TRowState row;
                const auto ready = txc.DB.Select(101, {key}, {ValueColumnId, RevisionColumnId},
                    row, 0, TRowVersion(step, 1));
                if (ready == EReady::Page) {
                    return false;
                }
                UNIT_ASSERT_EQUAL(ready, EReady::Data);
                UNIT_ASSERT_VALUES_EQUAL(row.Get(0).AsBuf(), Value);
                if (step == 1) {
                    UNIT_ASSERT(row.Get(1).IsNull());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(row.Get(1).AsBuf(), Revisions[step - 2]);
                }
            }
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        const i64 Key;
        const TString Value;
        const TVector<TString> Revisions;
    };

    TActorId RestartWithReassignedBlobChannel(TMyEnvBase& env) {
        struct TReassignedStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) override {
                auto* info = TStarter::MakeTabletInfo(tablet, channels);
                // Generation 2 wrote external blobs to group 2. Generation 3 writes to group 3.
                info->Channels[2].History.emplace_back(3, 3);
                return info;
            }
        } starter;

        env.SendSync(new TEvents::TEvPoison, false, true);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new NFake::TDummy(tablet, info, env.Edge, TestTabletFlags);
        }, 0, &starter);
        return env.GrabEdgeEvent<NFake::TEvReady>()->Get()->ActorId;
    }

    Y_UNIT_TEST(SnapshotMovedIntoCompactedTable) {
        struct TSnapshot : NFake::TDummySnapshotContext {
            const ui32 Source = 102;

            TConstArrayRef<ui32> TablesToSnapshot() const override {
                return {&Source, 1};
            }

            NFake::TEvExecute* OnFinished() override {
                return new NFake::TEvExecute{[](auto*, const auto& ctx) {
                    ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                }};
            }
        };
        struct TTxSnapshot : ITransaction {
            TTxSnapshot(TSnapshot* snapshot, bool move)
                : Snapshot(snapshot), Move(move)
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                if (Move) {
                    txc.Env.MoveSnapshot(*Snapshot, Snapshot->Source, 101);
                    txc.Env.DropSnapshot(Snapshot);
                } else {
                    txc.Env.MakeSnapshot(Snapshot);
                }
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                if (Move) {
                    ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                }
            }

            TSnapshot* const Snapshot;
            const bool Move;
        };

        TMyEnvBase env;
        const TString value(100 * 1024, 's');
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101)});
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(102)});
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(102, 1, value, ValueColumnId, TRowVersion(1, 1))});
        env.SendSync(new NFake::TEvCompact(102));
        env.WaitFor<NFake::TEvCompacted>();
        const auto tablet = RestartWithReassignedBlobChannel(env);

        TIntrusivePtr<TSnapshot> snapshot = new TSnapshot;
        env.SendSync(new NFake::TEvExecute{new TTxSnapshot(snapshot.Get(), false)});
        UNIT_ASSERT_VALUES_EQUAL(env.GrabEdgeEvent<NFake::TEvCompacted>()->Get()->Table, 102u);
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 2, value).size(), 1u);

        // Finish the destination pass while the source still owns its old-group part.
        TBlockEvents<NResourceBroker::TEvResourceBroker::TEvSubmitTask> source(*env, [](const auto& ev) {
            return ev->Get()->Task.Name.StartsWith("gen0-table-102-");
        });
        env.SendEv(tablet, new TEvTablet::TEvMoveData({2}));
        env->WaitFor("source compaction submission", [&] { return !source.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(env.GrabEdgeEvent<NFake::TEvCompacted>()->Get()->Table, 101u);
        env.SendSync(new NFake::TEvExecute{new TTxSnapshot(snapshot.Get(), true)});
        source.Stop().Unblock();

        auto response = env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>();
        UNIT_ASSERT_EQUAL(response->Get()->Record.GetStatus(), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT(LiveExternalBlobs(env, 2, value).empty());
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 3, value).size(), 1u);
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(1, value, {})});
    }

    void WriteBlobVersions(TMyEnvBase& env, i64 key, const TString& value) {
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, key, value, ValueColumnId, TRowVersion(1, 1))});
        // Each retained version references the same external blob.
        for (ui64 step : {2, 3}) {
            env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, key, ToString(step), RevisionColumnId, TRowVersion(step, 1))});
        }
    }

    void RaiseBlobThresholdAfterRestart(TMyEnvBase& env, const TString& value, ui32 largeEdge) {
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101)});
        WriteBlobVersions(env, 1, value);
        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        RestartWithReassignedBlobChannel(env);
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101, largeEdge)});
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 2, value).size(), 1u);
    }

    Y_UNIT_TEST(SharedBlobAfterThresholdChange) {
        constexpr ui32 largeEdge = 128 * 1024;
        // The payload is below the new edge, but its eight-byte label puts the stored blob above it.
        const TString value(largeEdge - 4, 'v');
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableLocalDBMoveDataCrossFrameBlobSharing(true);
        RaiseBlobThresholdAfterRestart(env, value, largeEdge);
        const auto original = LiveExternalBlobs(env, 2, value);

        UNIT_ASSERT_EQUAL(MoveData(env, {}), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT(LiveExternalBlobs(env, 2, value) == original);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value, 1), 0);

        UNIT_ASSERT_EQUAL(MoveData(env, {2}), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT(LiveExternalBlobs(env, 2, value).empty());
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 3, value).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(BlobStorageValueCount(env, value, 1), 0);
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(1, value)});
    }

    class TTxCheckLegacyBlobReadOrder : public ITransaction {
    public:
        explicit TTxCheckLegacyBlobReadOrder(size_t versions)
            : Versions(versions)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto parts = txc.DB.GetTableParts(101);
            UNIT_ASSERT_VALUES_EQUAL(parts.size(), 1u);
            const auto& part = *parts.front();
            UNIT_ASSERT(part.Large);
            ui32 frameBegin = 0;
            for (bool history : {false, true}) {
                const NPage::TGroupId group(0, history);
                TPartGroupRowIter iter(&part, txc.DB.GetPagesEnv(), group);
                for (size_t row = 0; row < (history ? Versions - 1 : 1); ++row) {
                    const auto ready = iter.Seek(row);
                    if (ready == EReady::Page) {
                        return false;
                    }
                    UNIT_ASSERT_EQUAL(ready, EReady::Data);
                    const auto* record = iter.GetRecord();
                    for (const auto& column : part.Scheme->GetLayout(group).Columns) {
                        if (record->GetCellOp(column) == ELargeObj::Extern) {
                            const auto ref = record->Cell(column).AsValue<ui64>();
                            UNIT_ASSERT_LT(ref, part.Large->Stats().Items);
                            // The previous reader accepts unordered refs only inside its current frame.
                            UNIT_ASSERT_GE_C(ref, frameBegin, "history=" << history << " row=" << row << " column=" << column.Tag);
                            frameBegin = Min<ui32>(ref, part.Large->Relation(ref).AbsRef(ref));
                        }
                    }
                }
            }
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        const size_t Versions;
    };

    void CheckFullCompactionAfterMovingSharedBlob(bool enableSharing, bool compactBeforeMove = false) {
        TMyEnvBase env;
        if (enableSharing) {
            env->GetAppData().FeatureFlags.SetEnableLocalDBMoveDataCrossFrameBlobSharing(true);
        }
        const TString value(100 * 1024, 'v');
        TVector<TString> revisions = {TString(100 * 1024, 'a'), TString(100 * 1024, 'b'), TString(100 * 1024, 'c')};
        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101)});
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 1, value, ValueColumnId, TRowVersion(1, 1))});
        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();

        RestartWithReassignedBlobChannel(env);
        // Each version inherits the same old-group blob and adds a distinct current-group blob.
        TVector<TLogoBlobID> currentGroupIds;
        for (size_t i = 0; i < revisions.size(); ++i) {
            env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 1, revisions[i], RevisionColumnId, TRowVersion(i + 2, 1))});
            const auto blobs = LiveExternalBlobs(env, 3, revisions[i]);
            UNIT_ASSERT_VALUES_EQUAL(blobs.size(), 1u);
            currentGroupIds.push_back(blobs.front());
        }
        // The newest version inherits both external values, including the one in the current group.
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 1, "x", MarkerColumnId, TRowVersion(5, 1))});
        revisions.push_back(revisions.back());
        if (compactBeforeMove) {
            // Exercise the on-disk reader when the newest version keeps a
            // current-group blob and the next version needs a physical copy.
            env.SendSync(new NFake::TEvCompact(101));
            env.WaitFor<NFake::TEvCompacted>();
        }
        UNIT_ASSERT_EQUAL(MoveData(env, {2}), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT(LiveExternalBlobs(env, 2, value).empty());
        const auto relocated = LiveExternalBlobs(env, 3, value);
        UNIT_ASSERT_VALUES_EQUAL(relocated.size(), enableSharing ? 1u : 1 + revisions.size());
        for (size_t i = 0; i < currentGroupIds.size(); ++i) {
            UNIT_ASSERT(IsIn(LiveExternalBlobs(env, 3, revisions[i]), currentGroupIds[i]));
        }
        if (!enableSharing) {
            env.SendSync(new NFake::TEvExecute{new TTxCheckLegacyBlobReadOrder(1 + revisions.size())});
        }

        // Parts written with sharing enabled must stay readable after the writer flag is turned off.
        env->GetAppData().FeatureFlags.SetEnableLocalDBMoveDataCrossFrameBlobSharing(false);

        // Vacuum may have left compaction notifications on the edge actor. Wait for this full compaction's id.
        ui64 compactionId = 0;
        env.SendSync(new NFake::TEvCall{[&](auto* executor, const auto& ctx) {
            compactionId = executor->CompactTable(101);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        UNIT_ASSERT(compactionId);
        ui64 finishedId = 0;
        do {
            env.WaitFor<NFake::TEvCompacted>();
            env.SendSync(new NFake::TEvCall{[&](auto* executor, const auto& ctx) {
                finishedId = executor->GetFinishedCompactionInfo(101).Edge;
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }});
        } while (finishedId < compactionId);

        UNIT_ASSERT(LiveExternalBlobs(env, 3, value) == relocated);
        UNIT_ASSERT(IsIn(LiveExternalBlobs(env, 3, revisions.back()), currentGroupIds.back()));
        if (!enableSharing) {
            env.SendSync(new NFake::TEvExecute{new TTxCheckLegacyBlobReadOrder(1 + revisions.size())});
        }
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(1, value, revisions)});
    }

    Y_UNIT_TEST(FullCompactionAfterMovingSharedBlob) {
        CheckFullCompactionAfterMovingSharedBlob(true);
    }

    Y_UNIT_TEST(FullCompactionAfterMovingSharedBlobWithDefaultFlags) {
        CheckFullCompactionAfterMovingSharedBlob(false);
    }

    Y_UNIT_TEST(RetainedOnDiskBlobSurvivesMoveDataAndFullCompaction) {
        CheckFullCompactionAfterMovingSharedBlob(false, true);
    }

    Y_UNIT_TEST(RepackSmallBlobDuringMoveData) {
        constexpr ui32 largeEdge = 128 * 1024;
        const TString value(largeEdge / 2, 's');
        TMyEnvBase env;
        RaiseBlobThresholdAfterRestart(env, value, largeEdge);

        UNIT_ASSERT_EQUAL(MoveData(env, {2}), NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT(LiveExternalBlobs(env, 2, value).empty());
        UNIT_ASSERT(LiveExternalBlobs(env, 3, value).empty());
        UNIT_ASSERT_GT(BlobStorageValueCount(env, value, 1), 0);
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(1, value)});
    }

    void CheckMoveExternalBlobs(bool queueMoveData) {
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableLocalDBMoveDataCrossFrameBlobSharing(true);
        const TString compactedValue(100 * 1024, 'a');
        const TString memTableValue(100 * 1024, 'b');
        const TString currentValue(100 * 1024, 'c');

        env.FireDummyTablet(TestTabletFlags);
        env.SendSync(new NFake::TEvExecute{new TTxConfigureExternalBlobs(101)});
        WriteBlobVersions(env, 1, compactedValue);
        env.SendSync(new NFake::TEvCompact(101));
        env.WaitFor<NFake::TEvCompacted>();
        WriteBlobVersions(env, 2, memTableValue);
        const auto tablet = RestartWithReassignedBlobChannel(env);
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 2, compactedValue).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 2, memTableValue).size(), 1u);

        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(101, 3, currentValue)});
        const auto currentBlobs = LiveExternalBlobs(env, 3, currentValue);
        UNIT_ASSERT_VALUES_EQUAL(currentBlobs.size(), 1u);

        if (queueMoveData) {
            // Hold the first vacuum before its compaction scan captures the groups.
            TBlockEvents<NResourceBroker::TEvResourceBroker::TEvResourceAllocated> compaction(*env);
            TBlockEvents<TEvTablet::TEvGcForStepAckResponse> gcAck(*env);
            env.SendEv(tablet, new TEvTablet::TEvMoveData({4}));
            env->WaitFor("first vacuum compaction allocation", [&] { return !compaction.empty(); });
            env.SendEv(tablet, new TEvTablet::TEvMoveData({4, 2}));
            env.SendEv(tablet, new NFake::TEvCall{[](auto* executor, const auto& ctx) {
                executor->StartVacuum(235ull);
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }});
            env.WaitForWakeUp();
            compaction.Stop().Unblock();
            env->WaitFor("GC acknowledgement for the first vacuum", [&] { return !gcAck.empty(); });
            // Group 2 belongs to the next pass, even though its request preceded the first scan.
            UNIT_ASSERT(LiveExternalBlobs(env, 3, compactedValue).empty());
            UNIT_ASSERT(LiveExternalBlobs(env, 3, memTableValue).empty());
            gcAck.Stop().Unblock();
        } else {
            env.SendAsync(new TEvTablet::TEvMoveData({2}));
        }
        auto response = env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>();
        UNIT_ASSERT_EQUAL(response->Get()->Record.GetStatus(), NKikimrTabletBase::TEvMoveDataResponse::Success);

        UNIT_ASSERT(LiveExternalBlobs(env, 2, compactedValue).empty());
        UNIT_ASSERT(LiveExternalBlobs(env, 2, memTableValue).empty());
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 3, compactedValue).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(LiveExternalBlobs(env, 3, memTableValue).size(), 1u);
        UNIT_ASSERT(LiveExternalBlobs(env, 3, currentValue) == currentBlobs);
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(1, compactedValue)});
        env.SendSync(new NFake::TEvExecute{new TTxCheckBlobVersions(2, memTableValue)});
        if (queueMoveData) {
            auto cleaned = env.GrabEdgeEvent<NFake::TEvDataCleaned>();
            UNIT_ASSERT_VALUES_EQUAL(cleaned->Get()->VacuumGeneration, 235ull);
        }

        int readRows = 0;
        env.SendSync(new NFake::TEvExecute{new TTxFullScan(101, readRows)});
        UNIT_ASSERT_VALUES_EQUAL(readRows, 3);
    }

    Y_UNIT_TEST(MoveExternalBlobs) {
        CheckMoveExternalBlobs(false);
    }

    Y_UNIT_TEST(QueuedMoveExternalBlobs) {
        CheckMoveExternalBlobs(true);
    }
}
} // namespace NKikimr::NTable
