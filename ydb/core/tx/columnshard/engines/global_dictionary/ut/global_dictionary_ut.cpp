#include <ydb/core/protos/config.pb.h>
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
using TLookup = TSchema::DictionaryLookup;
using TMetadata = TSchema::DictionaryMetadata;

struct TTestSchema: NIceDb::Schema {
    using TTables = SchemaTables<TEntries, TLookup, TMetadata>;
};

const TDictionaryAddress DefaultAddress{ TInternalPathId::FromRawValue(1), 1, 1 };

NKikimrConfig::TColumnShardConfig MakeConfig(const ui64 maxBytes, const ui64 maxEntries) {
    NKikimrConfig::TColumnShardConfig config;
    config.SetGlobalDictionaryMaxSizeBytes(maxBytes);
    config.SetGlobalDictionaryMaxEntriesCount(maxEntries);
    return config;
}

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

    TDictionaryAddress Create(const TDictionaryAddress& address = DefaultAddress, const TString& metadata = "metadata") {
        Storage.Begin();
        NIceDb::TNiceDb(Database())
            .Table<TMetadata>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
            .Update(NIceDb::TUpdate<TMetadata::Metadata>(metadata), NIceDb::TUpdate<TMetadata::LastEntityId>(ui64(0)),
                NIceDb::TUpdate<TMetadata::TotalValueBytes>(ui64(0)));
        Storage.Commit();
        return address;
    }

    std::vector<ui64> Register(
        const TDictionaryAddress& address, const std::vector<TString>& values, const NKikimrConfig::TColumnShardConfig& config = {}) {
        Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(Access().RegisterValues(address, values, config, ids));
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
        NIceDb::TNiceDb db(Database());
        for (const auto& value : values) {
            auto row = db.Table<TLookup>()
                           .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, value)
                           .Select<TLookup::EntityId>();
            UNIT_ASSERT(row.IsReady());
            result.emplace_back(row.IsValid() ? std::optional<ui64>(row.GetValue<TLookup::EntityId>()) : std::nullopt);
        }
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
            .Table<TMetadata>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
            .Update(NIceDb::TUpdate<TMetadata::LastEntityId>(lastEntityId));
        Storage.Commit();
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TGlobalDictionaryDb) {
    Y_UNIT_TEST(RoundTripDeduplicationAndNoOpRegistration) {
        TTestDb env;
        const TString metadata("codec\0settings", 14);
        const TString binary("a\0b", 3);
        const TString zero("\0", 1);
        const TString bytes("\xff\0", 2);
        const auto address = env.Create({ TInternalPathId::FromRawValue(10), 20, 1 }, metadata);
        const auto initial = env.Info(address);
        UNIT_ASSERT(initial);
        UNIT_ASSERT_VALUES_EQUAL(initial->Metadata, metadata);
        UNIT_ASSERT_VALUES_EQUAL(initial->LastEntityId, 0);
        UNIT_ASSERT_VALUES_EQUAL(initial->TotalValueBytes, 0);
        UNIT_ASSERT(
            env.Register(address, { binary, zero, binary, "", bytes, "a" }, MakeConfig(7, 5)) == std::vector<ui64>({ 1, 2, 1, 3, 4, 5 }));
        UNIT_ASSERT(env.Load(address, { 1, 2, 3, 4, 5 }) == std::vector<std::optional<TString>>({ binary, zero, "", bytes, "a" }));
        UNIT_ASSERT(env.Find(address, { binary, zero, "", bytes, "a" }) == std::vector<std::optional<ui64>>({ 1, 2, 3, 4, 5 }));
        UNIT_ASSERT(env.Register(address, { "a", binary, "b", "b" }, MakeConfig(8, 6)) == std::vector<ui64>({ 5, 1, 6, 6 }));
        UNIT_ASSERT(env.Find(address, { "b", "missing", binary, "b" }) == std::vector<std::optional<ui64>>({ 6, std::nullopt, 1, 6 }));
        UNIT_ASSERT(env.Load(address, { 3, 99, 1, 3 }) == std::vector<std::optional<TString>>({ "", std::nullopt, binary, "" }));
        const auto info = env.Info(address);
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL(info->Metadata, metadata);
        UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 6);
        UNIT_ASSERT_VALUES_EQUAL(info->TotalValueBytes, 8);
        env.Storage.Begin();
        std::vector<ui64> ids{ 100 };
        AssertReady(env.Access().RegisterValues(address, { "b", binary, "b" }, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 6, 1, 6 }));
        AssertReady(env.Access().RegisterValues(address, {}, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids.empty());
        std::vector<std::optional<TString>> loaded{ "sentinel" };
        UNIT_ASSERT(env.Access().LoadValues(address, {}, loaded));
        UNIT_ASSERT(loaded.empty());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(IndependentNamespaces) {
        TTestDb env;
        const auto first = env.Create();
        const ui64 maxId = std::numeric_limits<ui64>::max();
        const auto second = env.Create({ TInternalPathId::FromRawValue(1), 1, maxId });
        const auto otherColumn = env.Create({ TInternalPathId::FromRawValue(1), 2, 1 });
        const auto otherPath = env.Create({ TInternalPathId::FromRawValue(2), 1, 1 });
        UNIT_ASSERT_VALUES_EQUAL(first.DictionaryId, 1);
        UNIT_ASSERT_VALUES_EQUAL(second.DictionaryId, maxId);
        UNIT_ASSERT_VALUES_EQUAL(otherColumn.DictionaryId, 1);
        UNIT_ASSERT_VALUES_EQUAL(otherPath.DictionaryId, 1);

        UNIT_ASSERT(env.Register(first, { "shared" }, MakeConfig(12, 2)) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Register(second, { "prefix", "shared" }, MakeConfig(12, 2)) == std::vector<ui64>({ 1, 2 }));
        UNIT_ASSERT(env.Register(otherColumn, { "column" }, MakeConfig(12, 2)) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Register(otherPath, { "path" }, MakeConfig(12, 2)) == std::vector<ui64>({ 1 }));
        UNIT_ASSERT(env.Find(otherColumn, { "shared" }) == std::vector<std::optional<ui64>>({ std::nullopt }));
        UNIT_ASSERT(env.Load(otherPath, { 1 }) == std::vector<std::optional<TString>>({ "path" }));

        const TDictionaryAddress wrongColumn{ first.InternalPathId, 3, first.DictionaryId };
        const TDictionaryAddress wrongPath{ TInternalPathId::FromRawValue(3), first.ColumnId, first.DictionaryId };
        UNIT_ASSERT(!env.Info(wrongColumn));
        UNIT_ASSERT(!env.Info(wrongPath));
        UNIT_ASSERT(env.Load(wrongColumn, { 1 }) == std::vector<std::optional<TString>>({ std::nullopt }));
        UNIT_ASSERT(env.Find(wrongPath, { "shared" }) == std::vector<std::optional<ui64>>({ std::nullopt }));
        UNIT_ASSERT_VALUES_EQUAL(env.Info(second)->Metadata, "metadata");
        UNIT_ASSERT(env.Register(second, { "shared", "prefix" }, MakeConfig(0, 0)) == std::vector<ui64>({ 2, 1 }));
        env.Storage.Begin();
        auto reserved = NIceDb::TNiceDb(env.Database()).Table<TLookup>().Prefix(ui64(1), ui32(1), ui64(0)).Select<TLookup::EntityId>();
        UNIT_ASSERT(reserved.IsReady() && !reserved.IsValid());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(CreationAndRepeatedCallsInOneTransaction) {
        TTestDb env;
        env.Storage.Begin();
        auto db = env.Access();
        const auto pathId = TInternalPathId::FromRawValue(1);
        const TDictionaryAddress address{ pathId, 1, 7 };
        const TDictionaryAddress second{ pathId, 1, 9 };
        std::vector<std::optional<TString>> loaded{ "sentinel" };
        UNIT_ASSERT(db.LoadValues(address, { 1 }, loaded));
        UNIT_ASSERT(loaded == std::vector<std::optional<TString>>({ std::nullopt }));
        std::vector<ui64> ids{ 100 };
        AssertReady(db.RegisterValues(address, {}, {}, ids));
        UNIT_ASSERT(ids.empty());
        UNIT_ASSERT(!env.Database().HasChanges());
        AssertReady(db.RegisterValues(second, { "second" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 1 }));
        AssertReady(db.RegisterValues(address, { "a" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 1 }));
        AssertReady(db.RegisterValues(address, { "b" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2 }));
        AssertReady(db.RegisterValues(address, { "a" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 1 }));
        AssertReady(db.RegisterValues(address, { "b", "c", "a" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 3, 1 }));
        env.Storage.Commit();

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 3);
        UNIT_ASSERT(env.Load(second, { 1 }) == std::vector<std::optional<TString>>({ "second" }));
    }

    Y_UNIT_TEST(RollbackIsAtomicAcrossIndexesAndMetadata) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "committed" });

        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(env.Access().RegisterValues(address, { "new-a", "new-b" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 3 }));
        const TDictionaryAddress rolledBack{ address.InternalPathId, address.ColumnId, 2 };
        AssertReady(env.Access().RegisterValues(rolledBack, { "rolled back" }, {}, ids));
        env.Storage.Reject();

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 9);
        UNIT_ASSERT(env.Find(address, { "new-a", "new-b" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(env.Load(address, { 2, 3 }) == std::vector<std::optional<TString>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(!env.Info(rolledBack));
        UNIT_ASSERT(env.Register(address, { "new-c" }) == std::vector<ui64>({ 2 }));
        UNIT_ASSERT(env.Register(rolledBack, { "retry" }) == std::vector<ui64>({ 1 }));
    }

    Y_UNIT_TEST(EntityIdOverflowDoesNotPartiallyRegisterValues) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "existing" });
        const ui64 maxId = std::numeric_limits<ui64>::max();
        env.SetLastEntityId(address, maxId - 1);
        const auto config = MakeConfig(maxId, maxId);

        env.Storage.Begin();
        std::vector<ui64> ids{ 100 };
        const auto result = env.Access().RegisterValues(address, { "first-new", "second-new" }, config, ids);
        UNIT_ASSERT(result.IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100 }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, maxId - 1);
        UNIT_ASSERT(env.Find(address, { "first-new", "second-new" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(env.Load(address, { maxId }) == std::vector<std::optional<TString>>({ std::nullopt }));

        UNIT_ASSERT(env.Register(address, { "last", "last" }, config) == std::vector<ui64>({ maxId, maxId }));
        UNIT_ASSERT(env.Load(address, { maxId }) == std::vector<std::optional<TString>>({ "last" }));
        env.Storage.Begin();
        ids = { 100 };
        UNIT_ASSERT(env.Access().RegisterValues(address, { "overflow" }, config, ids).IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 100 }));
        AssertReady(env.Access().RegisterValues(address, { "last", "existing" }, config, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ maxId, 1 }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(CapacityFailureLeavesDictionaryUnchanged) {
        for (const auto& config : { MakeConfig(3, 10), MakeConfig(100, 2) }) {
            TTestDb env;
            const TDictionaryAddress address{ TInternalPathId::FromRawValue(10), 20, 30 };
            UNIT_ASSERT(env.Register(address, { "a" }, config) == std::vector<ui64>({ 1 }));
            env.Storage.Begin();
            std::vector<ui64> ids{ 77, 88 };
            const auto rejected = env.Access().RegisterValues(address, { "b", "cc" }, config, ids);
            UNIT_ASSERT(rejected.IsFail());
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetErrorMessage(), "GlobalDictionary limit");
            UNIT_ASSERT_STRING_CONTAINS(
                rejected.GetErrorMessage(), config.GetGlobalDictionaryMaxSizeBytes() == 3 ? "value bytes" : "entries count");
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetErrorMessage(), "path=10, column=20, dictionary_id=30");
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetErrorMessage(), config.GetGlobalDictionaryMaxSizeBytes() == 3 ? "limit=3" : "limit=2");
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 1);
            UNIT_ASSERT(env.Find(address, { "b", "cc" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
            UNIT_ASSERT(env.Load(address, { 2, 3 }) == std::vector<std::optional<TString>>({ std::nullopt, std::nullopt }));
            UNIT_ASSERT(env.Register(address, { "b" }, config) == std::vector<ui64>({ 2 }));
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 2);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 2);
        }
    }

    Y_UNIT_TEST(OversizedFreshDictionaryAndZeroLimitsDoNotCreateMetadata) {
        TTestDb env;
        const auto& address = DefaultAddress;
        env.Storage.Begin();
        std::vector<ui64> ids{ 77, 88 };
        UNIT_ASSERT(env.Access().RegisterValues(address, { "abcd" }, MakeConfig(3, 10), ids).IsFail());
        UNIT_ASSERT(env.Access().RegisterValues(address, { "a", "b", "c" }, MakeConfig(100, 2), ids).IsFail());
        UNIT_ASSERT(env.Access().RegisterValues(address, { "" }, MakeConfig(0, 0), ids).IsFail());
        UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
        AssertReady(env.Access().RegisterValues(address, {}, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids.empty());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
        UNIT_ASSERT(!env.Info(address));
    }

    Y_UNIT_TEST(InvalidAddressesLeaveOutputsUnchanged) {
        TTestDb env;
        std::vector<ui64> ids{ 77, 88 };
        for (const auto& invalid : std::vector<TDictionaryAddress>{ { TInternalPathId::FromRawValue(0), 1, 1 },
                 { TInternalPathId::FromRawValue(1), 0, 1 }, { TInternalPathId::FromRawValue(1), 1, 0 } }) {
            env.Storage.Begin();
            UNIT_ASSERT(env.Access().RegisterValues(invalid, { "a" }, MakeConfig(10, 10), ids).IsFail());
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(env.Access().RegisterValues(invalid, {}, MakeConfig(10, 10), ids).IsFail());
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
        }
        UNIT_ASSERT(!env.Info(DefaultAddress));
    }

    Y_UNIT_TEST(LimitedRegistrationPageFaultsPreserveOutputsAndDoNotWrite) {
        for (const ui32 table : { TMetadata::TableId, TSchema::DictionaryLookup::TableId }) {
            TTestDb env;
            const auto& address = DefaultAddress;
            env.Register(address, { "existing" }, MakeConfig(100, 100));
            env.Storage.Snap(table).Compact(table);
            NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
            const NTable::TTxStamp stamp(1, 100);
            env.Database().Begin(stamp, pages);
            std::vector<ui64> ids{ 77, 88 };
            const auto registered = env.Access().RegisterValues(address, { "addition", "existing" }, MakeConfig(100, 100), ids);
            UNIT_ASSERT_C(registered.IsSuccess(), registered.GetErrorMessage());
            UNIT_ASSERT(!registered.GetResult());
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Database().Commit(stamp, false);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 8);
            UNIT_ASSERT(env.Register(address, { "addition", "existing" }, MakeConfig(100, 100)) == std::vector<ui64>({ 2, 1 }));
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 2);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 16);
        }
    }

    Y_UNIT_TEST(MetadataIsStoredSeparatelyFromValues) {
        TTestDb env;
        const TString metadata("codec\0settings", 14);
        const TString binary("a\0b", 3);
        const auto address = env.Create({ TInternalPathId::FromRawValue(10), 20, 1 }, metadata);
        env.Storage.Begin();
        {
            NIceDb::TNiceDb db(env.Database());
            auto emptyEntries = db.Table<TEntries>()
                                    .Prefix(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                                    .Select<TEntries::EntityId>();
            UNIT_ASSERT(emptyEntries.IsReady());
            UNIT_ASSERT(!emptyEntries.IsValid());
        }
        env.Storage.Commit();
        UNIT_ASSERT(env.Register(address, { "", binary, binary }) == std::vector<ui64>({ 1, 2, 2 }));
        for (const auto replay : { NTable::NTest::EPlay::Boot, NTable::NTest::EPlay::Redo }) {
            env.Storage.Replay(replay);
            env.Storage.Begin();
            NIceDb::TNiceDb db(env.Database());
            auto info = db.Table<TMetadata>()
                            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                            .Select<TMetadata::Metadata, TMetadata::LastEntityId, TMetadata::TotalValueBytes>();
            UNIT_ASSERT(info.IsReady() && info.IsValid());
            UNIT_ASSERT_VALUES_EQUAL(info.GetValue<TMetadata::Metadata>(), metadata);
            UNIT_ASSERT_VALUES_EQUAL(info.GetValue<TMetadata::LastEntityId>(), 2);
            UNIT_ASSERT_VALUES_EQUAL(info.GetValue<TMetadata::TotalValueBytes>(), binary.size());
            auto entries = db.Table<TEntries>()
                               .Prefix(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                               .Select<TEntries::EntityId, TEntries::Data>();
            UNIT_ASSERT(entries.IsReady());
            ui64 entityId = 1;
            for (const auto& value : { TString(), binary }) {
                UNIT_ASSERT(entries.IsValid());
                UNIT_ASSERT_VALUES_EQUAL(entries.GetValue<TEntries::EntityId>(), entityId++);
                UNIT_ASSERT_VALUES_EQUAL(entries.GetValue<TEntries::Data>(), value);
                UNIT_ASSERT(entries.Next());
            }
            UNIT_ASSERT(!entries.IsValid());
            env.Storage.Commit();
        }
    }

    Y_UNIT_TEST(LimitedRegistrationRollbackAndReplay) {
        for (const auto replay : { NTable::NTest::EPlay::Boot, NTable::NTest::EPlay::Redo }) {
            TTestDb env;
            const auto& address = DefaultAddress;
            env.Storage.Begin();
            std::vector<ui64> ids;
            AssertReady(env.Access().RegisterValues(address, { "ab", "ab" }, MakeConfig(4, 2), ids));
            UNIT_ASSERT(ids == std::vector<ui64>({ 1, 1 }));
            env.Storage.Reject();
            env.Storage.Replay(replay);
            UNIT_ASSERT(!env.Info(address));
            UNIT_ASSERT(env.Register(address, { "ab" }, MakeConfig(4, 2)) == std::vector<ui64>({ 1 }));

            env.Storage.Begin();
            AssertReady(env.Access().RegisterValues(address, { "cd", "ab" }, MakeConfig(4, 2), ids));
            UNIT_ASSERT(ids == std::vector<ui64>({ 2, 1 }));
            env.Storage.Reject();
            env.Storage.Replay(replay);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 2);
            UNIT_ASSERT(env.Find(address, { "cd" }) == std::vector<std::optional<ui64>>({ std::nullopt }));
            UNIT_ASSERT(env.Register(address, { "cd", "ab" }, MakeConfig(4, 2)) == std::vector<ui64>({ 2, 1 }));
            env.Storage.Replay(replay);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 2);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 4);
            UNIT_ASSERT(env.Register(address, { "cd", "ab" }, MakeConfig(0, 0)) == std::vector<ui64>({ 2, 1 }));
            env.Storage.Begin();
            ids = { 77, 88 };
            UNIT_ASSERT(env.Access().RegisterValues(address, { "z" }, MakeConfig(4, 2), ids).IsFail());
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
        }
    }

    Y_UNIT_TEST(MetadataAndValuesPageFaultPreserveOutputs) {
        TTestDb env;
        const auto address = env.Create();
        env.Register(address, { "existing" });
        env.Storage.Snap(TMetadata::TableId).Compact(TMetadata::TableId);
        env.Storage.Snap(TEntries::TableId).Compact(TEntries::TableId);

        NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
        const NTable::TTxStamp stamp(1, 100);
        env.Database().Begin(stamp, pages);
        auto db = env.Access();
        std::optional<TDictionaryInfo> info = TDictionaryInfo{ "sentinel", 100, 200 };
        UNIT_ASSERT(!db.LoadDictionary(address, info));
        UNIT_ASSERT_VALUES_EQUAL(info->Metadata, "sentinel");
        UNIT_ASSERT_VALUES_EQUAL(info->LastEntityId, 100);
        UNIT_ASSERT_VALUES_EQUAL(info->TotalValueBytes, 200);
        std::vector<std::optional<TString>> values{ "sentinel" };
        UNIT_ASSERT(!db.LoadValues(address, { 1, 2 }, values));
        UNIT_ASSERT(values == std::vector<std::optional<TString>>({ "sentinel" }));
        std::vector<ui64> entityIds{ 100 };
        const auto registered = db.RegisterValues(address, { "existing" }, {}, entityIds);
        UNIT_ASSERT(registered.IsSuccess());
        UNIT_ASSERT(!registered.GetResult());
        UNIT_ASSERT(entityIds == std::vector<ui64>({ 100 }));
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Database().Commit(stamp, false);

        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT(env.Register({ TInternalPathId::FromRawValue(1), 1, 2 }, { "new" }) == std::vector<ui64>({ 1 }));
    }
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
