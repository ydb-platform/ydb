#include <ydb/core/tablet_flat/flat_dbase_scheme.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tablet_flat/test/libs/rows/cook.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/file.h>

namespace NKikimr::NTable {

Y_UNIT_TEST_SUITE(DBRowLocks) {

    using namespace NTest;

    class TTestLockObserver : public NTable::ITransactionObserver {
    public:
        TVector<ui64> Skips;

        TTestLockObserver() {
        }

        void OnSkipUncommitted(ui64 txId) override {
            Skips.push_back(txId);
        }

        void OnSkipCommitted(const TRowVersion&) override {
            Y_ENSURE(false, "unreachable");
        }

        void OnSkipCommitted(const TRowVersion&, ui64) override {
            Y_ENSURE(false, "unreachable");
        }

        void OnApplyCommitted(const TRowVersion&) override {
            Y_ENSURE(false, "unreachable");
        }

        void OnApplyCommitted(const TRowVersion&, ui64) override {
            Y_ENSURE(false, "unreachable");
        }
    };

    Y_UNIT_TEST(SelectDistinguishesMissingKeysFromInvisibleRows) {
        TDbExec me;
        const ui32 table = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
            .AddTable("test", table)
            .AddColumn(table, "key", 1, ETypes::Uint64, false, false)
            .AddColumnToKey(table, 1));
        me.ToLine().WriteTx(101).LockRowN(table, ELockMode::Exclusive, 1_u64);
        me.ToLine().WriteTx(102).PutN(table, 3_u64);
        me.ToLine().WriteVer({2, 1}).PutN(table, 4_u64);
        me.ToLine().WriteVer({1, 1}).EraseN(table, 5_u64);
        me.ToLine().Commit();

        auto check = [&] {
            me.ToLine().Begin();
            // Reuse stats so the lock on key 1 must not mask the miss on key 2.
            TSelectStats stats;
            for (ui64 key = 1; key <= 5; ++key) {
                const TRawTypeValue cell(&key, sizeof(key), ETypes::Uint64);
                TRowState row;
                UNIT_ASSERT_VALUES_EQUAL(me->Select(table, {&cell, 1}, {}, row, stats, 0, {1, 2}), EReady::Gone);
                // Only key 2 has no physical record.
                UNIT_ASSERT_VALUES_EQUAL(stats.KeyFound, key != 2);
            }
            me.ToLine().Commit();
        };

        check();
        me.ToLine().Snap(table);
        check();
        me.ToLine().Compact(table, false);
        check();
    }

    Y_UNIT_TEST(LockSurvivesCompactions) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r1 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r1.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r1.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r1.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r1.LockTxId, 123u);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        {
            auto r2 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r2.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r2.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r2.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r2.LockTxId, 123u);
        }
        me.ToLine().Commit();

        me.ToLine().Compact(table1);

        me.ToLine().Begin();
        {
            auto r3 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r3.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r3.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r3.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r3.LockTxId, 123u);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(PointReadsAcrossMemTables) {
        TDbExec me;
        const ui32 table = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
            .AddTable("test", table)
            .AddColumn(table, "key", 1, ETypes::Uint64, false, false)
            .AddColumn(table, "value", 2, ETypes::Uint64, false, false)
            .AddColumnToKey(table, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table, 1_u64, 42_u64);
        me.ToLine().Commit();
        me.ToLine().Snap(table);

        // The lock is in the mutable memtable and the committed row is frozen.
        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().Select(table).HasN(1_u64, 42_u64);
        me.ToLine().Select(table).NoKeyN(2_u64);
        auto result = me.ToLine().SelectRowVersionN(table, 1_u64);
        UNIT_ASSERT_VALUES_EQUAL(result.Ready, EReady::Data);
        UNIT_ASSERT_VALUES_EQUAL(result.RowVersion, TRowVersion(1, 11));
        UNIT_ASSERT_VALUES_EQUAL(result.LockMode, ELockMode::Exclusive);
        UNIT_ASSERT_VALUES_EQUAL(result.LockTxId, 123u);
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(LockOverCompactedErase) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 11}).EraseN(table1, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        {
            auto r1 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r1.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r1.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r1.LockTxId, 123u);
        }
        me.ToLine().Commit();

        me.ToLine().Compact(table1, true);

        me.ToLine().Begin();
        {
            auto r2 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r2.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r2.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r2.RowOp, ERowOp::Erase);
            UNIT_ASSERT_VALUES_EQUAL(r2.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r2.LockTxId, 123u);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(CommitTxAfterLockThenCompact) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(234).PutN(table1, 1_u64, 22_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 123u);
        }
        me.ToLine().WriteVer({2, 22}).CommitTx(table1, 234u);
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(2, 22));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(2, 22));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(CommitLockThenCompactRowVersion) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r1 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r1.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r1.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r1.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r1.LockTxId, 123u);
        }
        me.ToLine().WriteVer({2, 22}).CommitTx(table1, 123);
        {
            auto r2 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r2.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r2.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r2.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1);

        me.ToLine().Begin();
        {
            auto r3 = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r3.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r3.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r3.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(OverwriteLockThenCompact) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 123u);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(234).LockRowN(table1, ELockMode::Multi, 1_u64);
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 234u);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 234u);
        }
        me.ToLine().Commit();

        me.ToLine().Compact(table1);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 234u);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(LockOpenTxAndTxDataAccounting) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(123).LockRowN(table1, ELockMode::Exclusive, 1_u64);
        me.ToLine().Commit();

        UNIT_ASSERT(me->HasOpenTx(table1, 123u));
        UNIT_ASSERT(me->HasTxData(table1, 123u));

        me.ToLine().Snap(table1).Compact(table1);

        UNIT_ASSERT(me->HasOpenTx(table1, 123u));
        UNIT_ASSERT(me->HasTxData(table1, 123u));
    }

    Y_UNIT_TEST(MultipleCommittedRowLocks) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(101).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(102).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(103).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(104).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(105).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(106).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1);

        me.ToLine().Begin();
        me.ToLine().WriteTx(107).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(108).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Gone);
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 108u);
        }
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 101}).CommitTx(table1, 101);
        me.ToLine().WriteVer({1, 102}).CommitTx(table1, 102);
        me.ToLine().WriteVer({1, 103}).CommitTx(table1, 103);
        me.ToLine().WriteVer({1, 104}).CommitTx(table1, 104);
        me.ToLine().WriteVer({1, 105}).CommitTx(table1, 105);
        me.ToLine().WriteVer({1, 106}).CommitTx(table1, 106);
        me.ToLine().WriteVer({1, 107}).CommitTx(table1, 107);
        me.ToLine().WriteVer({1, 108}).CommitTx(table1, 108);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Gone);
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, true);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Gone);
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(LocksCommittedRemovedIteration) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().WriteVer({1, 12}).PutN(table1, 5_u64, 13_u64, 14_u64);
        me.ToLine().WriteVer({1, 13}).PutN(table1, 9_u64, 15_u64, 16_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(101).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(102).LockRowN(table1, ELockMode::Multi, 6_u64);
        me.ToLine().WriteTx(103).LockRowN(table1, ELockMode::Multi, 9_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(104).PutN(table1, 5_u64, 17_u64, 18_u64);
        me.ToLine().WriteTx(105).LockRowN(table1, ELockMode::Multi, 9_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        me.ToLine().Begin();
        me.ToLine().WriteTx(106).LockRowN(table1, ELockMode::Multi, 5_u64);
        me.ToLine().WriteTx(107).PutN(table1, 5_u64, 19_u64, 20_u64);
        me.ToLine().WriteTx(108).LockRowN(table1, ELockMode::Multi, 5_u64);
        me.ToLine().WriteTx(109).PutN(table1, 5_u64, 21_u64, 22_u64);
        me.ToLine().WriteTx(110).LockRowN(table1, ELockMode::Multi, 9_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 14}).CommitTx(table1, 101);
        me.ToLine().WriteVer({1, 15}).CommitTx(table1, 102);
        me.ToLine().WriteVer({1, 16}).CommitTx(table1, 103);
        me.ToLine().WriteVer({1, 17}).CommitTx(table1, 104);
        me.ToLine().WriteVer({1, 18}).CommitTx(table1, 105);
        me.ToLine().WriteVer({1, 19}).RemoveTx(table1, 106);
        me.ToLine().WriteVer({1, 20}).CommitTx(table1, 107);
        me.ToLine().WriteVer({1, 21}).CommitTx(table1, 108);
        me.ToLine().WriteVer({1, 22}).CommitTx(table1, 109);
        me.ToLine().WriteVer({1, 23}).RemoveTx(table1, 110);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto it = me.ToLine().ReadVer({1, 16}).Iter(table1, false);
            it.ToLine().Seek({ }, ESeek::Lower)
                .IsOpN(ERowOp::Upsert, 1_u64, 11_u64, 12_u64)
                .IsVer({1, 11});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 5_u64, 13_u64, 14_u64)
                .IsVer({1, 12});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 9_u64, 15_u64, 16_u64)
                .IsVer({1, 13});
            it.ToLine().Next().Is(EReady::Gone);
        }
        {
            auto it = me.ToLine().ReadVer({1, 21}).Iter(table1, false);
            it.ToLine().Seek({ }, ESeek::Lower)
                .IsOpN(ERowOp::Upsert, 1_u64, 11_u64, 12_u64)
                .IsVer({1, 11});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 5_u64, 19_u64, 20_u64)
                .IsVer({1, 20});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 9_u64, 15_u64, 16_u64)
                .IsVer({1, 13});
            it.ToLine().Next().Is(EReady::Gone);
        }
        {
            auto it = me.ToLine().ReadVer(TRowVersion::Max()).Iter(table1, false);
            it.ToLine().Seek({ }, ESeek::Lower)
                .IsOpN(ERowOp::Upsert, 1_u64, 11_u64, 12_u64)
                .IsVer({1, 11});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 5_u64, 21_u64, 22_u64)
                .IsVer({1, 22});
            it.ToLine().Next()
                .IsOpN(ERowOp::Upsert, 9_u64, 15_u64, 16_u64)
                .IsVer({1, 13});
            it.ToLine().Next().Is(EReady::Gone);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(LocksReplay) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(101).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Replay(EPlay::Boot);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 101u);
        }
        me.ToLine().Commit();

        me.ToLine().Replay(EPlay::Redo);

        me.ToLine().Begin();
        {
            auto r = me.ToLine().SelectRowVersionN(table1, 1_u64);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Multi);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 101u);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(LocksMvccCompact) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
                .AddTable("me_1", table1)
                .AddColumn(table1, "key",    1, ETypes::Uint64, false, false)
                .AddColumn(table1, "arg1",   4, ETypes::Uint64, false, false, Cimple(10004_u64))
                .AddColumn(table1, "arg2",   5, ETypes::Uint64, false, false, Cimple(10005_u64))
                .AddColumnToKey(table1, 1));
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 11_u64, 12_u64);
        me.ToLine().WriteVer({2, 11}).PutN(table1, 1_u64, 21_u64, 22_u64);
        me.ToLine().WriteVer({1, 12}).PutN(table1, 3_u64, 13_u64, 14_u64);
        me.ToLine().WriteVer({2, 12}).PutN(table1, 3_u64, 23_u64, 24_u64);
        me.ToLine().WriteVer({1, 13}).PutN(table1, 5_u64, 15_u64, 16_u64);
        me.ToLine().WriteVer({2, 13}).PutN(table1, 5_u64, 25_u64, 26_u64);
        me.ToLine().WriteTx(101).LockRowN(table1, ELockMode::Multi, 1_u64);
        me.ToLine().WriteTx(102).LockRowN(table1, ELockMode::Multi, 3_u64);
        me.ToLine().WriteTx(103).LockRowN(table1, ELockMode::Multi, 5_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        // Note: intentionally overwrite locked keys. This should force locks
        // to become implicitly removed, and should not break full compaction
        // later. In other words scan should not feed locks after the first
        // committed row for a given key.
        me.ToLine().Begin();
        me.ToLine().WriteVer({3, 11}).PutN(table1, 1_u64, 31_u64, 32_u64);
        me.ToLine().WriteVer({3, 12}).PutN(table1, 3_u64, 33_u64, 34_u64);
        me.ToLine().WriteVer({3, 13}).PutN(table1, 5_u64, 35_u64, 36_u64);
        me.ToLine().Commit();

        me.ToLine().Snap(table1).Compact(table1, false);

        UNIT_ASSERT(me->HasTxData(table1, 101u));
        UNIT_ASSERT(me->HasTxData(table1, 102u));
        UNIT_ASSERT(me->HasTxData(table1, 103u));

        me.ToLine().Compact(table1, true);

        UNIT_ASSERT(!me->HasTxData(table1, 101u));
        UNIT_ASSERT(!me->HasTxData(table1, 102u));
        UNIT_ASSERT(!me->HasTxData(table1, 103u));
    }

    Y_UNIT_TEST(UniqueIndexLockOverCompactedErase) {
        TDbExec me;
        constexpr ui32 table = 1;
        constexpr ui64 lockTxId = 101;
        const TRowVersion erased(1, 11);

        me.ToLine().Begin().Apply(*TAlter()
            .AddTable("index", table)
            .AddColumn(table, "uniq", 1, ETypes::Uint64, false, false)
            .AddColumn(table, "pk", 2, ETypes::Uint64, false, false)
            .AddColumnToKey(table, 1)
            .AddColumnToKey(table, 2));
        me.ToLine().WriteVer(erased).EraseN(table, 1_u64, 2_u64).Commit();
        me.ToLine().Begin().WriteTx(lockTxId).LockRowN(table, ELockMode::Exclusive, 1_u64, 2_u64).Commit();

        const TVector<TCell> prefix{TCell::Make(1_u64)};
        auto lookupPrefix = [&] {
            return me.ToLine()->SelectRowVersionByKeyPrefix(table, prefix, nullptr);
        };
        me.ToLine().Begin();
        auto before = lookupPrefix();
        UNIT_ASSERT_VALUES_EQUAL(before.LockMode, ELockMode::Exclusive);
        UNIT_ASSERT_VALUES_EQUAL(before.LockTxId, lockTxId);
        me.ToLine().Commit();

        me.ToLine().Snap(table).Compact(table, true);

        me.ToLine().Begin();
        auto fullKey = me.ToLine().SelectRowVersionN(table, 1_u64, 2_u64);
        UNIT_ASSERT_VALUES_EQUAL(fullKey.RowOp, ERowOp::Erase);
        UNIT_ASSERT_VALUES_EQUAL(fullKey.RowVersion, erased);
        UNIT_ASSERT_VALUES_EQUAL(fullKey.LockTxId, lockTxId);
        auto after = lookupPrefix();
        UNIT_ASSERT_VALUES_EQUAL(after.RowOp, ERowOp::Erase);
        UNIT_ASSERT_VALUES_EQUAL(after.RowVersion, erased);
        UNIT_ASSERT_VALUES_EQUAL(after.LockMode, ELockMode::Exclusive);
        UNIT_ASSERT_VALUES_EQUAL(after.LockTxId, lockTxId);
        me.ToLine().RemoveTx(table, lockTxId).Commit();

        me.ToLine().Begin();
        auto released = lookupPrefix();
        UNIT_ASSERT_VALUES_EQUAL(released.Ready, EReady::Gone);
        UNIT_ASSERT_VALUES_EQUAL(released.LockMode, ELockMode::None);
        UNIT_ASSERT_VALUES_EQUAL(released.LockTxId, 0u);
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(UniqueIndexLockOnlyKeyPreservesCommittedPrefixVersion) {
        TDbExec me;
        constexpr ui32 table = 1;
        constexpr ui64 rowTxId = 101;
        constexpr ui64 lockTxId = 102;
        const TRowVersion version(1, 11);

        me.ToLine().Begin().Apply(*TAlter()
            .AddTable("index", table)
            .AddColumn(table, "uniq", 1, ETypes::Uint64, false, false)
            .AddColumn(table, "pk", 2, ETypes::Uint64, false, false)
            .AddColumnToKey(table, 1)
            .AddColumnToKey(table, 2));
        me.ToLine().WriteTx(rowTxId).PutN(table, 1_u64, 1_u64).Commit();
        me.ToLine().Begin().WriteVer(version).CommitTx(table, rowTxId).Commit();
        me.ToLine().Begin().WriteTx(lockTxId).LockRowN(table, ELockMode::Exclusive, 1_u64, 2_u64).Commit();

        me.ToLine().Begin();
        const TVector<TCell> prefix{TCell::Make(1_u64)};
        const auto row = me.ToLine()->SelectRowVersionByKeyPrefix(table, prefix, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(row.Ready, EReady::Gone);
        UNIT_ASSERT_VALUES_EQUAL(row.RowVersion, version);
        UNIT_ASSERT_VALUES_EQUAL(row.RowTxId, rowTxId);
        UNIT_ASSERT_VALUES_EQUAL(row.RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(row.LockMode, ELockMode::Exclusive);
        UNIT_ASSERT_VALUES_EQUAL(row.LockTxId, lockTxId);
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(UniqueIndexLockedErasePreservesLiveRowAfterCompaction) {
        TDbExec me;
        constexpr ui32 table = 1;
        constexpr ui64 lockTxId = 101;
        const TRowVersion liveVersion(100, 1);
        const TRowVersion newerErase(150, 1);

        me.ToLine().Begin().Apply(*TAlter()
            .AddTable("index", table)
            .AddColumn(table, "uniq", 1, ETypes::Uint64, false, false)
            .AddColumn(table, "pk", 2, ETypes::Uint64, false, false)
            .AddColumnToKey(table, 1)
            .AddColumnToKey(table, 2));
        // Prefixes 1 and 2 place the older erase on opposite sides of the live row.
        // Prefix 3 has a newer erase whose version is still needed for conflict checks.
        me.ToLine().WriteVer({10, 1}).EraseN(table, 1_u64, 2_u64).EraseN(table, 2_u64, 1_u64);
        me.ToLine().WriteVer(liveVersion)
            .PutN(table, 1_u64, 1_u64).PutN(table, 2_u64, 2_u64).PutN(table, 3_u64, 1_u64);
        me.ToLine().WriteVer(newerErase).EraseN(table, 3_u64, 2_u64);
        me.ToLine().WriteTx(lockTxId)
            .LockRowN(table, ELockMode::Exclusive, 1_u64, 2_u64)
            .LockRowN(table, ELockMode::Exclusive, 2_u64, 1_u64)
            .LockRowN(table, ELockMode::Exclusive, 3_u64, 2_u64).Commit();
        me.ToLine().Snap(table).Compact(table, true);

        me.ToLine().Begin();
        for (ui64 uniq : {1_u64, 2_u64, 3_u64}) {
            const TVector<TCell> prefix{TCell::Make(uniq)};
            const auto row = me.ToLine()->SelectRowVersionByKeyPrefix(table, prefix, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(row.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(row.RowVersion, uniq == 3 ? newerErase : liveVersion);
            UNIT_ASSERT_VALUES_EQUAL(row.RowTxId, 0u);
            UNIT_ASSERT_VALUES_EQUAL(row.RowOp, ERowOp::Upsert);
            UNIT_ASSERT_VALUES_EQUAL(row.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(row.LockTxId, lockTxId);
        }
        me.ToLine().Commit();
    }

    Y_UNIT_TEST(UniqueIndexRowLocks) {
        TDbExec me;

        const ui32 table1 = 1;

        me.ToLine().Begin();
        me.ToLine().Apply(*TAlter()
            .AddTable("me_1", table1)
            .AddColumn(table1, "uniq", 1, ETypes::Uint64, false, false)
            .AddColumn(table1, "pk",   2, ETypes::Uint64, false, false)
            .AddColumnToKey(table1, 1)
            .AddColumnToKey(table1, 2));
        me.ToLine().Commit();

        // Uncommitted row lock

        me.ToLine().Begin();
        me.ToLine().WriteTx(101).LockRowN(table1, ELockMode::Exclusive, 1_u64, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r = me.ToLine()->SelectRowVersionByKeyPrefix(table1, TVector<TCell>{TCell::Make(1_u64)}, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Gone);
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::Exclusive);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 101u);
        }
        me.ToLine().Commit();

        // Simple committed version

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 11}).PutN(table1, 1_u64, 1_u64).CommitTx(table1, 101u);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r = me.ToLine()->SelectRowVersionByKeyPrefix(table1, TVector<TCell>{TCell::Make(1_u64)}, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 11));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 0);
        }
        me.ToLine().Commit();

        // Delete + add row

        me.ToLine().Begin();
        me.ToLine().WriteTx(102).LockRowN(table1, ELockMode::Exclusive, 1_u64, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(103).EraseN(table1, 1_u64, 1_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteTx(104).PutN(table1, 1_u64, 2_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        me.ToLine().WriteVer({1, 12}).CommitTx(table1, 102u);
        me.ToLine().WriteVer({1, 13}).CommitTx(table1, 103u);
        me.ToLine().WriteVer({1, 14}).CommitTx(table1, 104u);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto r = me.ToLine()->SelectRowVersionByKeyPrefix(table1, TVector<TCell>{TCell::Make(1_u64)}, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 14));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 0);
        }
        me.ToLine().Commit();

        // Uncommitted delta + observer

        me.ToLine().Begin();
        me.ToLine().WriteTx(105).EraseN(table1, 1_u64, 2_u64);
        me.ToLine().Commit();

        me.ToLine().Begin();
        {
            auto observer = MakeIntrusive<TTestLockObserver>();
            auto r = me.ToLine()->SelectRowVersionByKeyPrefix(table1, TVector<TCell>{TCell::Make(1_u64)}, observer);
            UNIT_ASSERT_VALUES_EQUAL(observer->Skips, TVector<ui64>{105});
            UNIT_ASSERT_VALUES_EQUAL(r.Ready, EReady::Data);
            UNIT_ASSERT_VALUES_EQUAL(r.RowVersion, TRowVersion(1, 14));
            UNIT_ASSERT_VALUES_EQUAL(r.LockMode, ELockMode::None);
            UNIT_ASSERT_VALUES_EQUAL(r.LockTxId, 0);
        }
        me.ToLine().Commit();
    }

} // Y_UNIT_TEST_SUITE(DBRowLocks)

} // namespace NKikimr::NTable
