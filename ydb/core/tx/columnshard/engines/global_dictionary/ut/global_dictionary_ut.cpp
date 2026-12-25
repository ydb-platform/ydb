#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tablet_flat/test/libs/table/test_envs.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/global_dictionary.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NOlap::NGlobalDictionary {

namespace {

using TSchema = NColumnShard::Schema;
using TEntries = TSchema::DictionaryEntries;

struct TTestSchema: NIceDb::Schema {
    using TTables = SchemaTables<TSchema::Value, TEntries, TSchema::DictionaryLookup>;
};

void AssertReady(const TConclusion<bool>& result) {
    UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
    UNIT_ASSERT(result.GetResult());
}

class TTestDb {
public:
    NTable::NTest::TDbExec Storage;

    TTestDb() {
        Storage.Begin();
        NIceDb::TNiceDb(Database()).Materialize<TTestSchema>();
        Storage.Commit();
    }

    NTable::TDatabase& Database() {
        return *Storage.operator->();
    }

    TDb Access() {
        return TDb(Database());
    }

    TDictionaryAddress Create(const ui64 pathId = 1, const ui32 columnId = 1, const TString& metadata = "metadata") {
        Storage.Begin();
        ui64 dictionaryId = 0;
        AssertReady(Access().CreateDictionary(TInternalPathId::FromRawValue(pathId), columnId, metadata, dictionaryId));
        Storage.Commit();
        return { TInternalPathId::FromRawValue(pathId), columnId, dictionaryId };
    }

    std::vector<ui64> Register(const TDictionaryAddress& address, const std::vector<TString>& values) {
        Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(Access().RegisterValues(address, values, ids));
        Storage.Commit();
        return ids;
    }

    std::optional<TDictionaryInfo> Info(const TDictionaryAddress& address) {
        Storage.Begin();
        std::optional<TDictionaryInfo> result;
        UNIT_ASSERT(Access().LoadDictionary(address, result));
        Storage.Commit();
        return result;
    }

    std::vector<std::optional<ui64>> Find(const TDictionaryAddress& address, const std::vector<TString>& values) {
        Storage.Begin();
        std::vector<std::optional<ui64>> result;
        UNIT_ASSERT(Access().FindEntityIds(address, values, result));
        Storage.Commit();
        return result;
    }

    std::vector<std::optional<TString>> Load(const TDictionaryAddress& address, const std::vector<ui64>& ids) {
        Storage.Begin();
        std::vector<std::optional<TString>> result;
        UNIT_ASSERT(Access().LoadValues(address, ids, result));
        Storage.Commit();
        return result;
    }

    void SetLastEntityId(const TDictionaryAddress& address, const ui64 lastEntityId) {
        Storage.Begin();
        NIceDb::TNiceDb(Database())
            .Table<TEntries>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, ui64(0))
            .Update(NIceDb::TUpdate<TEntries::LastEntityId>(lastEntityId));
        Storage.Commit();
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TGlobalDictionaryDb) {
    Y_UNIT_TEST(RoundTripAndBatchDeduplication) {
        TTestDb env;
        const TString metadata("codec\0settings", 14);
        const auto address = env.Create(10, 20, metadata);
        const auto initial = env.Info(address);
        UNIT_ASSERT(initial);
        UNIT_ASSERT_VALUES_EQUAL(initial->Metadata, metadata);
        UNIT_ASSERT_VALUES_EQUAL(initial->LastEntityId, 0);

        const auto ids = env.Register(address, { "a", "b", "a", "c", "b" });
        UNIT_ASSERT(ids == std::vector<ui64>({ 1, 2, 1, 3, 2 }));
        UNIT_ASSERT(env.Register(address, { "c", "a", "d", "d" }) == std::vector<ui64>({ 3, 1, 4, 4 }));

        const auto found = env.Find(address, { "d", "missing", "a", "d" });
        UNIT_ASSERT(found == std::vector<std::optional<ui64>>({ 4, std::nullopt, 1, 4 }));
        const auto loaded = env.Load(address, { 3, 99, 1, 3 });
        UNIT_ASSERT(loaded == std::vector<std::optional<TString>>({ "c", std::nullopt, "a", "c" }));

        const auto info = env.Info(address);
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL(info->Metadata, metadata);
        UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 4);
    }

    Y_UNIT_TEST(EmptyAndBinaryValues) {
        TTestDb env;
        const auto address = env.Create();
        const std::vector<TString> values = { TString(), TString("\0", 1), TString("a\0b", 3), TString("\xff\0", 2), "a" };
        const auto ids = env.Register(address, values);
        UNIT_ASSERT(ids == std::vector<ui64>({ 1, 2, 3, 4, 5 }));
        const auto loaded = env.Load(address, ids);
        const auto found = env.Find(address, values);
        for (size_t i = 0; i < values.size(); ++i) {
            UNIT_ASSERT(loaded[i]);
            UNIT_ASSERT_VALUES_EQUAL(*loaded[i], values[i]);
            UNIT_ASSERT(found[i]);
            UNIT_ASSERT_VALUES_EQUAL(*found[i], ids[i]);
        }
        UNIT_ASSERT(env.Register(address, { TString(), TString("a\0b", 3), TString() }) == std::vector<ui64>({ 1, 3, 1 }));
    }

    Y_UNIT_TEST(IndependentNamespaces) {
        TTestDb env;
        const auto first = env.Create(1, 1);
        const auto second = env.Create(1, 1);
        const auto otherColumn = env.Create(1, 2);
        const auto otherPath = env.Create(2, 1);
        UNIT_ASSERT_VALUES_EQUAL(first.DictionaryId, 1);
        UNIT_ASSERT_VALUES_EQUAL(second.DictionaryId, 2);
        UNIT_ASSERT_VALUES_EQUAL(otherColumn.DictionaryId, 3);
        UNIT_ASSERT_VALUES_EQUAL(otherPath.DictionaryId, 4);

        UNIT_ASSERT(env.Register(first, { "shared" }) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Register(second, { "prefix", "shared" }) == std::vector<ui64>({ 1, 2 }));
        UNIT_ASSERT(env.Register(otherColumn, { "column" }) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Register(otherPath, { "path" }) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Find(otherColumn, { "shared" }) == std::vector<std::optional<ui64>>({ std::nullopt }));
        UNIT_ASSERT(env.Load(otherPath, { 1 }) == std::vector<std::optional<TString>>({ "path" }));

        const TDictionaryAddress wrongColumn{ first.InternalPathId, 2, first.DictionaryId };
        const TDictionaryAddress wrongPath{ TInternalPathId::FromRawValue(2), first.ColumnId, first.DictionaryId };
        UNIT_ASSERT(!env.Info(wrongColumn));
        UNIT_ASSERT(!env.Info(wrongPath));
        UNIT_ASSERT(env.Load(wrongColumn, { 1 }) == std::vector<std::optional<TString>>({ std::nullopt }));
        UNIT_ASSERT(env.Find(wrongPath, { "shared" }) == std::vector<std::optional<ui64>>({ std::nullopt }));
    }

    Y_UNIT_TEST(EmptyAndExistingBatchesDoNotWrite) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "a", "b" });

        env.Storage.Begin();
        auto db = env.Access();
        std::vector<ui64> ids{ 100 };
        AssertReady(db.RegisterValues(address, {}, ids));
        UNIT_ASSERT(ids.empty());
        AssertReady(db.RegisterValues(address, { "b", "a", "b" }, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 1, 2 }));

        std::vector<std::optional<ui64>> found{ 100 };
        UNIT_ASSERT(db.FindEntityIds(address, {}, found));
        UNIT_ASSERT(found.empty());
        std::vector<std::optional<TString>> loaded{ "sentinel" };
        UNIT_ASSERT(db.LoadValues(address, {}, loaded));
        UNIT_ASSERT(loaded.empty());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 2);
    }

    Y_UNIT_TEST(MissingDictionaryDoesNotChangeOutputs) {
        TTestDb env;
        const TDictionaryAddress address{ TInternalPathId::FromRawValue(1), 1, 50 };
        env.Storage.Begin();
        auto db = env.Access();
        std::vector<ui64> ids{ 100, 200 };
        const auto batch = db.RegisterValues(address, { "a", "b" }, ids);
        UNIT_ASSERT(batch.IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100, 200 }));
        const auto empty = db.RegisterValues(address, {}, ids);
        UNIT_ASSERT(empty.IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100, 200 }));
        ui64 id = 100;
        UNIT_ASSERT(db.RegisterValue(address, "a", id).IsFail());
        UNIT_ASSERT_VALUES_EQUAL(id, 100);

        std::optional<ui64> found = 100;
        UNIT_ASSERT(db.FindEntityId(address, "a", found));
        UNIT_ASSERT(!found);
        std::optional<TString> loaded = "sentinel";
        UNIT_ASSERT(db.LoadValue(address, 1, loaded));
        UNIT_ASSERT(!loaded);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(RepeatedCallsInOneTransaction) {
        TTestDb env;
        env.Storage.Begin();
        auto db = env.Access();
        const auto pathId = TInternalPathId::FromRawValue(1);
        ui64 first = 0;
        ui64 second = 0;
        AssertReady(db.CreateDictionary(pathId, 1, "first", first));
        AssertReady(db.CreateDictionary(pathId, 1, "second", second));
        UNIT_ASSERT_VALUES_EQUAL(first, 1);
        UNIT_ASSERT_VALUES_EQUAL(second, 2);
        const TDictionaryAddress address{ pathId, 1, first };

        ui64 a = 0;
        ui64 b = 0;
        ui64 sameA = 0;
        AssertReady(db.RegisterValue(address, "a", a));
        AssertReady(db.RegisterValue(address, "b", b));
        AssertReady(db.RegisterValue(address, "a", sameA));
        UNIT_ASSERT_VALUES_EQUAL(a, 1);
        UNIT_ASSERT_VALUES_EQUAL(b, 2);
        UNIT_ASSERT_VALUES_EQUAL(sameA, a);
        std::vector<ui64> ids;
        AssertReady(db.RegisterValues(address, { "b", "c", "a" }, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 3, 1 }));
        env.Storage.Commit();

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 3);
        UNIT_ASSERT_VALUES_EQUAL(env.Create().DictionaryId, 3);
    }

    Y_UNIT_TEST(RollbackIsAtomicAcrossIndexesAndAllocators) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "committed" });

        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(env.Access().RegisterValues(address, { "new-a", "new-b" }, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 3 }));
        ui64 rolledBackDictionaryId = 0;
        AssertReady(env.Access().CreateDictionary(address.InternalPathId, address.ColumnId, "rolled back", rolledBackDictionaryId));
        env.Storage.Reject();

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT(env.Find(address, { "new-a", "new-b" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(env.Load(address, { 2, 3 }) == std::vector<std::optional<TString>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(!env.Info({ address.InternalPathId, address.ColumnId, rolledBackDictionaryId }));
        UNIT_ASSERT(env.Register(address, { "new-c" }) == std::vector<ui64>({ 2 }));
        UNIT_ASSERT_VALUES_EQUAL(env.Create().DictionaryId, rolledBackDictionaryId);
    }

    Y_UNIT_TEST(AllocatorsAndValuesSurviveReplay) {
        for (const auto replay : { NTable::NTest::EPlay::Boot, NTable::NTest::EPlay::Redo }) {
            TTestDb env;
            const auto first = env.Create(10, 20, "persisted");
            const auto second = env.Create(30, 40);
            env.Register(first, { "a", "b", "a" });
            env.Storage.Replay(replay);

            const auto info = env.Info(first);
            UNIT_ASSERT(info);
            UNIT_ASSERT_VALUES_EQUAL(info->Metadata, "persisted");
            UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 2);
            UNIT_ASSERT(env.Register(first, { "b", "c" }) == std::vector<ui64>({ 2, 3 }));
            UNIT_ASSERT(env.Load(first, { 1, 2, 3 }) == std::vector<std::optional<TString>>({ "a", "b", "c" }));
            UNIT_ASSERT_VALUES_EQUAL(env.Create().DictionaryId, second.DictionaryId + 1);
        }
    }

    Y_UNIT_TEST(EntityIdOverflowDoesNotPartiallyRegisterBatch) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "existing" });
        const ui64 maxId = std::numeric_limits<ui64>::max();
        env.SetLastEntityId(address, maxId - 1);

        env.Storage.Begin();
        std::vector<ui64> ids{ 100 };
        const auto result = env.Access().RegisterValues(address, { "first-new", "second-new" }, ids);
        UNIT_ASSERT(result.IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100 }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, maxId - 1);
        UNIT_ASSERT(env.Find(address, { "first-new", "second-new" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(env.Load(address, { maxId }) == std::vector<std::optional<TString>>({ std::nullopt }));

        UNIT_ASSERT(env.Register(address, { "last", "last" }) == std::vector<ui64>({ maxId, maxId }));
        UNIT_ASSERT(env.Load(address, { maxId }) == std::vector<std::optional<TString>>({ "last" }));
        env.Storage.Begin();
        ui64 id = 100;
        UNIT_ASSERT(env.Access().RegisterValue(address, "overflow", id).IsFail());
        UNIT_ASSERT_VALUES_EQUAL(id, 100);
        AssertReady(env.Access().RegisterValues(address, { "last", "existing" }, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ maxId, 1 }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(DictionaryIdOverflowDoesNotCreateHeader) {
        TTestDb env;
        const ui64 maxId = std::numeric_limits<ui64>::max();
        env.Storage.Begin();
        NIceDb::TNiceDb db(env.Database());
        TSchema::SaveSpecialValue(db, TSchema::EValueIds::LastDictionaryId, maxId - 1);
        env.Storage.Commit();
        const auto last = env.Create();
        UNIT_ASSERT_VALUES_EQUAL(last.DictionaryId, maxId);
        UNIT_ASSERT(env.Info(last));

        env.Storage.Begin();
        ui64 dictionaryId = 100;
        const auto result = env.Access().CreateDictionary(last.InternalPathId, last.ColumnId, "overflow", dictionaryId);
        UNIT_ASSERT(result.IsFail());
        UNIT_ASSERT_VALUES_EQUAL(dictionaryId, 100);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(env.Info(last)->Metadata, "metadata");
    }

    Y_UNIT_TEST(LookupPageFaultPreservesOutputsAndDoesNotWrite) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "existing" });
        env.Storage.Snap(TSchema::DictionaryLookup::TableId).Compact(TSchema::DictionaryLookup::TableId);

        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        auto db = env.Access();
        std::optional<TDictionaryInfo> info;
        UNIT_ASSERT(db.LoadDictionary(address, info));
        UNIT_ASSERT(info);

        std::vector<ui64> ids{ 100, 200 };
        const auto registered = db.RegisterValues(address, { "new", "existing" }, ids);
        UNIT_ASSERT(registered.IsSuccess());
        UNIT_ASSERT(!registered.GetResult());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100, 200 }));
        std::vector<std::optional<ui64>> found{ 100 };
        UNIT_ASSERT(!db.FindEntityIds(address, { "new", "existing" }, found));
        UNIT_ASSERT(found == std::vector<std::optional<ui64>>({ std::optional<ui64>(100) }));
        std::optional<ui64> id = 100;
        UNIT_ASSERT(!db.FindEntityId(address, "existing", id));
        UNIT_ASSERT_VALUES_EQUAL(*id, 100);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Database().Commit(stamp, false);

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT(env.Register(address, { "new", "existing", "new" }) == std::vector<ui64>({ 2, 1, 2 }));
        UNIT_ASSERT(env.Load(address, { 1, 2 }) == std::vector<std::optional<TString>>({ "existing", "new" }));
    }

    Y_UNIT_TEST(HeaderAndCounterPageFaultPreserveOutputs) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "existing" });
        env.Storage.Snap(TEntries::TableId).Compact(TEntries::TableId);
        env.Storage.Snap(TSchema::Value::TableId).Compact(TSchema::Value::TableId);

        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        auto db = env.Access();
        ui64 dictionaryId = 100;
        const auto created = db.CreateDictionary(address.InternalPathId, address.ColumnId, "new", dictionaryId);
        UNIT_ASSERT(created.IsSuccess());
        UNIT_ASSERT(!created.GetResult());
        UNIT_ASSERT_VALUES_EQUAL(dictionaryId, 100);

        std::optional<TDictionaryInfo> info = TDictionaryInfo{ "sentinel", 100 };
        UNIT_ASSERT(!db.LoadDictionary(address, info));
        UNIT_ASSERT_VALUES_EQUAL(info->Metadata, "sentinel");
        UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 100);
        std::vector<std::optional<TString>> values{ "sentinel" };
        UNIT_ASSERT(!db.LoadValues(address, { 1, 2 }, values));
        UNIT_ASSERT(values == std::vector<std::optional<TString>>({ "sentinel" }));
        std::optional<TString> value = "sentinel";
        UNIT_ASSERT(!db.LoadValue(address, 1, value));
        UNIT_ASSERT_VALUES_EQUAL(*value, "sentinel");
        ui64 entityId = 100;
        const auto registered = db.RegisterValue(address, "existing", entityId);
        UNIT_ASSERT(registered.IsSuccess());
        UNIT_ASSERT(!registered.GetResult());
        UNIT_ASSERT_VALUES_EQUAL(entityId, 100);
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Database().Commit(stamp, false);

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Create().DictionaryId, address.DictionaryId + 1);
    }
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
