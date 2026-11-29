#include <ydb/core/tablet_flat/flat_dbase_scheme.h>
#include <ydb/core/tablet_flat/flat_redo_layout.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tablet_flat/flat_redo_writer.h>
#include <library/cpp/testing/unittest/registar.h>
#include <cstring>
#include <type_traits>

namespace NKikimr::NTable {
Y_UNIT_TEST_SUITE(RedoCommitCopy) {
    using namespace NTest;

    static_assert(!std::is_copy_constructible_v<NRedo::TWriter>);
    static_assert(!std::is_copy_assignable_v<NRedo::TWriter>);
    static_assert(!std::is_move_constructible_v<NRedo::TWriter>);
    static_assert(!std::is_move_assignable_v<NRedo::TWriter>);
    constexpr ui32 Rows = 2200;
    const TString Payload(1000, 'v');

    TAlter Schema(ui32 table) {
        TAlter alter;
        alter.AddTable(Sprintf("copy_%u", table), table)
             .AddColumn(table, "key", 1, NScheme::NTypeIds::Uint64, false, false)
             .AddColumn(table, "value", 2, NScheme::NTypeIds::String, false, false)
             .AddColumnToKey(table, 1);
        return alter;
    }

    void Prepare(TDbExec& db) {
        auto first = Schema(1);
        first.SetRedo(32).SetFamilyBlobs(1, 0, Max<ui32>(), Max<ui32>());
        auto second = Schema(2);
        second.SetFamilyBlobs(2, 0, Max<ui32>(), 24);
        auto third = Schema(3);
        db.Begin().Apply(*first.Flush()).Apply(*second.Flush()).Apply(*third.Flush()).Commit();
        db.Begin().PutN(2, ui64(1), TString("seed")).PutN(3, ui64(1), TString("flush-seed")).Commit();
    }

    void Body(TDbExec& db) {
        for (ui32 i = 1; i <= Rows; ++i) {
            db.PutN(1, ui64(i), Payload);
        }
        UNIT_ASSERT(db->HasChanges());
        UNIT_ASSERT(db->GetCommitRedoBytes() > 2 * 1024 * 1024);
    }

    void CheckRows(TDbExec& db, bool annex) {
        for (ui32 key = 1; key <= Rows; ++key) {
            db.Select(1).HasN(ui64(key), Payload);
        }
        db.Select(1).HasN(ui64(Rows + 1), TString("callback"));
        if (annex) {
            db.Select(2).HasN(ui64(2), Payload);
        } else {
            db.Select(2).NoKeyN(ui64(2));
        }
        db.Select(3).HasN(ui64(1), TString("flush-seed"));
        db.Cleanup();
    }

    size_t CheckPrefix(const TString& bytes, bool annex, bool flush) {
        size_t pos = 0;
        bool begin = false, sawAnnex = false, sawFlush = false;
        while (pos < bytes.size()) {
            UNIT_ASSERT(bytes.size() - pos >= sizeof(NRedo::TChunk));
            NRedo::TChunk chunk;
            std::memcpy(&chunk, bytes.data() + pos, sizeof(chunk));
            UNIT_ASSERT(chunk.Size >= sizeof(chunk) && chunk.Size <= bytes.size() - pos);
            if (chunk.Event == NRedo::ERedo::Begin) {
                UNIT_ASSERT(!pos && !begin && chunk.Size == sizeof(NRedo::TEvBegin_v1));
                begin = true;
            } else if (chunk.Event == NRedo::ERedo::Annex) {
                UNIT_ASSERT(begin && !sawAnnex && !sawFlush);
                sawAnnex = true;
            } else if (chunk.Event == NRedo::ERedo::Flush) {
                UNIT_ASSERT(begin);
                sawFlush = true;
            } else {
                UNIT_ASSERT(begin);
                break;
            }
            pos += chunk.Size;
        }
        UNIT_ASSERT_VALUES_EQUAL(sawAnnex, annex);
        UNIT_ASSERT_VALUES_EQUAL(sawFlush, flush);
        UNIT_ASSERT(pos < bytes.size());
        return pos;
    }

    void LargeCommit(bool annex, bool flush) {
        TDbExec db;
        Prepare(db);
        db.Begin();
        Body(db);
        if (annex) db.PutN(2, ui64(2), Payload);
        if (flush) db.Snapshot(3);
        ui64 logical = 0;
        unsigned commits = 0, persistent = 0;
        db->OnCommit([&] {
            ++commits;
            db.PutN(1, ui64(Rows + 1), TString("callback"));
            logical = db->GetCommitRedoBytes();
        });
        db->OnPersistent([&] { ++persistent; });
        db.Commit();
        UNIT_ASSERT_VALUES_EQUAL(commits, 1u);
        UNIT_ASSERT_VALUES_EQUAL(persistent, 1u);
        UNIT_ASSERT_VALUES_EQUAL(db.BackLog().Annex.size(), size_t(annex));
        auto prefix = CheckPrefix(db.BackLog().Redo, annex, flush);
        UNIT_ASSERT_VALUES_EQUAL(db.BackLog().Redo.size(), prefix + logical);
        CheckRows(db, annex);
        db.Replay(EPlay::Boot); CheckRows(db, annex);
        db.Replay(EPlay::Redo); CheckRows(db, annex);
    }

    Y_UNIT_TEST(LargeBeginOnly) { LargeCommit(false, false); }
    Y_UNIT_TEST(LargeAnnex) { LargeCommit(true, false); }
    Y_UNIT_TEST(LargeFlush) { LargeCommit(false, true); }
    Y_UNIT_TEST(LargeCombined) { LargeCommit(true, true); }

    Y_UNIT_TEST(LargeRollbackRetry) {
        TDbExec db;
        Prepare(db);
        auto n = db.GetLog().size();
        unsigned rolledBack = 0, unexpected = 0;
        db.Begin(); Body(db);
        db->OnRollback([&] { ++rolledBack; });
        db->OnCommit([&] { ++unexpected; });
        db.Reject();
        UNIT_ASSERT_VALUES_EQUAL(db.GetLog().size(), n);
        UNIT_ASSERT_VALUES_EQUAL(rolledBack, 1u);
        UNIT_ASSERT_VALUES_EQUAL(unexpected, 0u);
        db.Select(1).NoKeyN(ui64(1)); db.Cleanup();
        db.Begin(); Body(db);
        db.RollbackChanges();
        UNIT_ASSERT(!db->HasChanges());
        UNIT_ASSERT_VALUES_EQUAL(db->GetCommitRedoBytes(), 0u);
        db.PutN(1, ui64(1), TString("retry"));
        auto logical = db->GetCommitRedoBytes();
        db.Commit();
        UNIT_ASSERT_VALUES_EQUAL(db.BackLog().Redo.size(), logical + sizeof(NRedo::TEvBegin_v1));
        db.Replay(EPlay::Boot); db.Select(1).HasN(ui64(1), TString("retry")).NoKeyN(ui64(2)); db.Cleanup();
        db.Replay(EPlay::Redo); db.Select(1).HasN(ui64(1), TString("retry")).NoKeyN(ui64(2)); db.Cleanup();
    }
}
}
