#include "conflicts_cache.h"

#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/flat_database.h>

namespace NKikimr {
namespace NDataShard {

namespace {

struct TTestEnv : NTable::IPages {
    TResult Locate(const NTable::TMemTable*, ui64, ui32) override {
        return { false, nullptr };
    }

    TResult Locate(const NTable::TPart*, ui64, ELargeObj) override {
        return { false, nullptr };
    }

    const TSharedData* TryGetPage(const NTable::TPart*, TPageId, TGroupId) override {
        return nullptr;
    }
};

struct TTestSchema : NIceDb::Schema {
    struct Table1 : Table<1> {
        struct Key : Column<1, NScheme::NTypeIds::String> {};

        using TKey = TableKey<Key>;
        using TColumns = TableColumns<Key>;
    };

    using TTables = SchemaTables<Table1>;
};

} // namespace

Y_UNIT_TEST_SUITE(TConflictsCacheTest) {
    Y_UNIT_TEST(UnregisterDistributedWritesRollback) {
        NTable::TDatabase db;
        TTestEnv env;
        ui64 stamp = 1;

        {
            db.Begin(stamp, env);
            NIceDb::TNiceDb niceDb(db);
            niceDb.Materialize<TTestSchema>();
            db.Commit(stamp, true);
        }

        TTableConflictsCache cache(1);
        TCell keyCell("key", 3);
        TVector<TCell> keyCells{keyCell};
        TOwnedCellVec key(keyCells);

        {
            db.Begin(++stamp, env);
            UNIT_ASSERT(cache.RegisterDistributedWrite(400, key, db));
            cache.AddUncommittedWrite(keyCells, 500, db);
            db.Commit(stamp, true);
        }

        {
            db.Begin(++stamp, env);
            cache.AddUncommittedWrite(keyCells, 600, db);
            cache.UnregisterDistributedWrites(400, db);
            UNIT_ASSERT(cache.FindUncommittedWrites(keyCells) == nullptr);
            db.Commit(stamp, false);
        }

        {
            auto* writes = cache.FindUncommittedWrites(keyCells);
            UNIT_ASSERT(writes);
            UNIT_ASSERT(writes->contains(500));
            UNIT_ASSERT(!writes->contains(600));
        }

        {
            db.Begin(++stamp, env);
            cache.UnregisterDistributedWrites(400, db);
            UNIT_ASSERT(cache.FindUncommittedWrites(keyCells) == nullptr);
            db.Commit(stamp, true);
        }
    }
}

} // namespace NDataShard
} // namespace NKikimr
