#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tablet_flat/test/libs/table/test_envs.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/global_dictionary.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NGlobalDictionary {

namespace {

using TSchema = NColumnShard::Schema;
using TEntries = TSchema::DictionaryEntries;
using TLookup = TSchema::DictionaryLookup;
using TMetadata = TSchema::DictionaryMetadata;

struct TDictionaryInfo {
    ui64 LastEntityId;
    ui64 TotalValueBytes;
};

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
        NIceDb::TNiceDb db(Database());
        auto row = db.Table<TMetadata>()
                       .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                       .Select<TMetadata::LastEntityId, TMetadata::TotalValueBytes>();
        UNIT_ASSERT(row.IsReady());
        std::optional<TDictionaryInfo> result;
        if (row.IsValid()) {
            result = TDictionaryInfo{ row.GetValue<TMetadata::LastEntityId>(), row.GetValue<TMetadata::TotalValueBytes>() };
        }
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
};

}   // namespace

Y_UNIT_TEST_SUITE(TGlobalDictionaryDb) {
    Y_UNIT_TEST(RoundTripDeduplicationAndNoOpRegistration) {
        TTestDb env;
        const auto& address = DefaultAddress;
        const TString binary("a\0b", 3);
        UNIT_ASSERT(env.Register(address, { binary, "", binary, "a" }, MakeConfig(4, 3)) == std::vector<ui64>({ 1, 2, 1, 3 }));
        UNIT_ASSERT(env.Load(address, { 3, 2, 1, 99 }) == std::vector<std::optional<TString>>({ "a", "", binary, std::nullopt }));
        UNIT_ASSERT(env.Find(address, { binary, "", "a", "missing" }) == std::vector<std::optional<ui64>>({ 1, 2, 3, std::nullopt }));
        UNIT_ASSERT(env.Register(address, { "a", binary, "b", "b" }, MakeConfig(5, 4)) == std::vector<ui64>({ 3, 1, 4, 4 }));
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 4);
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 5);
        env.Storage.Begin();
        std::vector<ui64> ids{ 100 };
        AssertReady(env.Access().RegisterValues(address, { "b", binary, "b" }, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 4, 1, 4 }));
        AssertReady(env.Access().RegisterValues(address, {}, MakeConfig(0, 0), ids));
        UNIT_ASSERT(ids.empty());
        UNIT_ASSERT(!env.Database().HasChanges());
        env.Storage.Commit();
    }

    Y_UNIT_TEST(CapacityFailureLeavesDictionaryUnchanged) {
        for (const auto& config : { MakeConfig(3, 10), MakeConfig(100, 2) }) {
            TTestDb env;
            const auto& address = DefaultAddress;
            UNIT_ASSERT(env.Register(address, { "a" }, config) == std::vector<ui64>({ 1 }));
            env.Storage.Begin();
            std::vector<ui64> ids{ 77, 88 };
            const auto rejected = env.Access().RegisterValues(address, { "b", "cc" }, config, ids);
            UNIT_ASSERT(rejected.IsFail());
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetErrorMessage(), "GlobalDictionary limit");
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Storage.Commit();
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 1);
            UNIT_ASSERT(env.Find(address, { "b", "cc" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
            UNIT_ASSERT(env.Load(address, { 2, 3 }) == std::vector<std::optional<TString>>({ std::nullopt, std::nullopt }));
            UNIT_ASSERT(env.Register(address, { "b" }, config) == std::vector<ui64>({ 2 }));
        }
    }

    Y_UNIT_TEST(RollbackIsAtomicAcrossIndexesAndMetadata) {
        TTestDb env;
        const auto& address = DefaultAddress;
        env.Register(address, { "committed" });
        env.Storage.Begin();
        std::vector<ui64> ids;
        AssertReady(env.Access().RegisterValues(address, { "new-a", "new-b" }, {}, ids));
        UNIT_ASSERT(ids == std::vector<ui64>({ 2, 3 }));
        const TDictionaryAddress rolledBack{ address.InternalPathId, address.ColumnId, 2 };
        AssertReady(env.Access().RegisterValues(rolledBack, { "rolled back" }, {}, ids));
        env.Storage.Reject();
        env.Storage.Replay(NTable::NTest::EPlay::Boot);
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->TotalValueBytes, 9);
        UNIT_ASSERT(env.Find(address, { "new-a", "new-b" }) == std::vector<std::optional<ui64>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(env.Load(address, { 2, 3 }) == std::vector<std::optional<TString>>({ std::nullopt, std::nullopt }));
        UNIT_ASSERT(!env.Info(rolledBack));
        UNIT_ASSERT(env.Register(address, { "new-c" }) == std::vector<ui64>({ 2 }));
        UNIT_ASSERT(env.Register(rolledBack, { "retry" }) == std::vector<ui64>({ 1 }));
    }

    Y_UNIT_TEST(LimitedRegistrationPageFaultsPreserveOutputsAndDoNotWrite) {
        for (const ui32 table : { TMetadata::TableId, TLookup::TableId }) {
            TTestDb env;
            const auto& address = DefaultAddress;
            env.Register(address, { "existing" });
            env.Storage.Snap(table).Compact(table);
            NTable::NTest::TNoEnv pages(false, NTable::NTest::ELargeObjNeed::Has);
            const NTable::TTxStamp stamp(1, 100);
            env.Database().Begin(stamp, pages);
            std::vector<ui64> ids{ 77, 88 };
            const auto result = env.Access().RegisterValues(address, { "addition", "existing" }, {}, ids);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
            UNIT_ASSERT(!result.GetResult());
            UNIT_ASSERT(ids == std::vector<ui64>({ 77, 88 }));
            UNIT_ASSERT(!env.Database().HasChanges());
            env.Database().Commit(stamp, false);
            UNIT_ASSERT_VALUES_EQUAL(env.Info(address)->LastEntityId, 1);
            UNIT_ASSERT(env.Register(address, { "addition", "existing" }) == std::vector<ui64>({ 2, 1 }));
        }
    }
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
