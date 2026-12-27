#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/granule/granule.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

class TAccessorsProbe: public NOlap::NDataAccessorControl::IAccessorCallback {
    void OnAccessorsFetched(
        std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>&& accessors, THashMap<NOlap::TPortionAddress, TString>&& errors) override {
        UNIT_ASSERT(errors.empty());
        Result = std::move(accessors);
    }

public:
    std::optional<std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>> Result;
};

struct TStoredFormats {
    ui64 V1Rows = 0;
    ui64 V2Rows = 0;
    bool HasKeyPaths = false;
    bool HasOtherPaths = false;
    std::set<ui64> DictionaryIds;
};

class TSubColumnsV2Test {
    using TController = NYDBTest::NColumnShard::TController;
    using EBackground = NYDBTest::ICSController::EBackground;

    static TKikimrSettings MakeSettings() {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableWritePortionsOnInsert(true);
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName("SIMPLE");
        return settings;
    }

public:
    NYDBTest::TControllers::TGuard<TController> Controller;
    TKikimrRunner Kikimr;
    TTestActorRuntime& Runtime;
    const TActorId Sender;

    TSubColumnsV2Test()
        : Controller(NYDBTest::TControllers::RegisterCSControllerGuard<TController>())
        , Kikimr(MakeSettings())
        , Runtime(*Kikimr.GetTestServer().GetRuntime())
        , Sender(Runtime.AllocateEdgeActor())
    {
        Controller->DisableBackground(EBackground::Compaction);
        Controller->DisableBackground(EBackground::Cleanup);
        Controller->DisableBackground(EBackground::CleanupSchemas);
        Controller->DisableBackground(EBackground::TTL);
        Controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
    }

    void Execute(const TString& query) {
        const auto result = Kikimr.RunCall([&] {
            return Kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void Read(const TString& query, const TString& expected) {
        const auto result = Kikimr.RunCall([&] {
            return Kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    void Create(const ui32 formatVersion) {
        Execute(R"(
            CREATE TABLE `/Root/ColumnTable` (
                Id Uint64 NOT NULL,
                Document JsonDocument,
                PRIMARY KEY (Id)
            )
            PARTITION BY HASH(Id)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (
                ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`, `SCAN_READER_POLICY_NAME`=`SIMPLE`);
        )");
        SetFormatVersion(formatVersion);
    }

    void SetFormatVersion(const ui32 version) {
        Execute(TStringBuilder() << R"(
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (
                ACTION=ALTER_COLUMN, NAME=Document, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
                `FORMAT_VERSION`=`)"
                                 << version << R"(`, `COLUMNS_LIMIT`=`1`, `OTHERS_ALLOWED_FRACTION`=`0`,
                `ENABLE_NATIVE_COLUMNS`=`true`, `DICTIONARY_UNIQUE_FRACTION`=`1`, `DENSE_ENCODING_VERSION`=`1`);
        )");
    }

    TStoredFormats ReadStoredFormats() {
        Runtime.WaitFor("ColumnShard is ready", [&] {
            return Controller->GetShardActualsCount() == 1 &&
                   Controller->GetTheOnlyShard()->GetIndexAs<NOlap::TColumnEngineForLogs>().AreAllPortionsLoaded(std::nullopt);
        }, TDuration::Seconds(30));
        const auto* shard = Controller->GetTheOnlyShard();
        const auto& index = shard->GetIndexAs<NOlap::TColumnEngineForLogs>();
        const auto schema = index.GetVersionedSchemas().GetDefaultVersionedIndex().GetLastSchema();
        const ui32 columnId = schema->GetColumnIdVerified("Document");
        THashMap<NColumnShard::TInternalPathId, NOlap::NDataAccessorControl::TPortionsByConsumer> portions;
        ui32 expectedPortions = 0;
        for (const auto& [pathId, granule] : index.GetTables()) {
            for (const auto& [portionId, portion] : granule->GetPortions()) {
                if (!portion->HasRemoveSnapshot()) {
                    portions[pathId].UpsertConsumer(NOlap::NBlobOperations::EConsumer::FETCH_ON_LOAD).AddPortion(portionId);
                    ++expectedPortions;
                }
            }
        }
        UNIT_ASSERT(expectedPortions);
        const auto probe = std::make_shared<TAccessorsProbe>();
        Runtime.Send(shard->SelfId(), Sender, new NColumnShard::TEvPrivate::TEvAskTabletDataAccessors(std::move(portions), probe));
        Runtime.WaitFor("persisted portion metadata", [&] {
            return probe->Result.has_value();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(probe->Result->size(), expectedPortions);
        TStoredFormats result;
        for (const auto& portion : *probe->Result) {
            for (const auto& record : portion->GetRecordsVerified()) {
                if (record.GetColumnId() != columnId) {
                    continue;
                }
                const auto* metadata =
                    dynamic_cast<const NArrow::NAccessor::TSubColumnsAccessorData*>(record.GetMeta().GetAdditionalAccessorData().get());
                if (!metadata) {
                    UNIT_ASSERT(!record.GetMeta().HasAdditionalAccessorData());
                    result.V1Rows += record.GetMeta().GetRecordsCount();
                    continue;
                }
                UNIT_ASSERT(metadata->GetPathNames());
                const auto& proto = metadata->GetProto();
                UNIT_ASSERT(proto.GetDictionaryId());
                const auto* bindings =
                    shard->GetTablesManager().GetDictionaryIds().FindPtr(portion->GetPortionInfo().GetSchemaVersionVerified());
                UNIT_ASSERT(bindings);
                const auto* dictionaryId = bindings->FindPtr(columnId);
                UNIT_ASSERT(dictionaryId);
                UNIT_ASSERT_VALUES_EQUAL(proto.GetDictionaryId(), *dictionaryId);
                result.DictionaryIds.emplace(proto.GetDictionaryId());
                result.V2Rows += record.GetMeta().GetRecordsCount();
                result.HasKeyPaths |= !proto.GetKeySubColumns().empty();
                result.HasOtherPaths |= !proto.GetOtherSubColumns().empty();
                for (const auto& path : proto.GetKeySubColumns()) {
                    UNIT_ASSERT(path.GetGlobalPathId());
                    UNIT_ASSERT(path.GetSize());
                }
                for (const auto& path : proto.GetOtherSubColumns()) {
                    UNIT_ASSERT(path.GetGlobalPathId());
                }
            }
        }
        return result;
    }

    void Compact() {
        const auto before = Controller->GetCompactionFinishedCounter().Val();
        Controller->EnableBackground(EBackground::Compaction);
        Kikimr.RunCall([&] {
            CompactColumnTable(Kikimr, "/Root/ColumnTable");
            return true;
        });
        Runtime.WaitFor("SubColumns compaction committed", [&] {
            return Controller->GetCompactionFinishedCounter().Val() > before;
        }, TDuration::Seconds(30));
        Controller->DisableBackground(EBackground::Compaction);
    }

    void Reboot() {
        const auto oldActor = Controller->GetTheOnlyShard()->SelfId();
        Runtime.Send(oldActor, Sender, new TEvents::TEvPoisonPill());
        Runtime.WaitFor("ColumnShard restarted", [&] {
            return Controller->GetShardActualsCount() == 1 && Controller->GetTheOnlyShard()->SelfId() != oldActor;
        }, TDuration::Seconds(30));
    }

    void CheckDocuments() {
        Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;",
            R"([[1u;["{\"kind\":\"v1\",\"n\":1,\"nested\":{\"x\":\"v1\"}}"]];[2u;["{\"kind\":\"v2\",\"n\":2,\"nested\":{\"x\":\"fresh\"},\"rare\":\"R\"}"]];[3u;["{\"kind\":\"v2\",\"n\":3,\"nested\":{\"x\":\"other\"}}"]]])");
        Read(R"(
            SELECT Id, JSON_VALUE(Document, "$.n"), JSON_VALUE(Document, "$.nested.x"), JSON_VALUE(Document, "$.rare")
            FROM `/Root/ColumnTable` WHERE JSON_VALUE(Document, "$.kind") = "v2" ORDER BY Id;
        )", R"([[2u;["2"];["fresh"];["R"]];[3u;["3"];["other"];#]])");
        Read(R"(
            SELECT Document FROM `/Root/ColumnTable` WHERE JSON_VALUE(Document, "$.n") = "2";
        )", R"([[["{\"kind\":\"v2\",\"n\":2,\"nested\":{\"x\":\"fresh\"},\"rare\":\"R\"}"]]])");
    }
};

}

Y_UNIT_TEST_SUITE(KqpOlapSubColumnsV2) {
    Y_UNIT_TEST(WriteReadCompactAndRestart) {
        TSubColumnsV2Test test;
        test.Create(1);
        test.Execute(R"(
            REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES
                (1u, JsonDocument('{"kind":"v1","n":1,"nested":{"x":"v1"}}'));
        )");
        test.SetFormatVersion(2);
        test.Execute(R"(
            REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES
                (2u, JsonDocument('{"kind":"v2","n":2,"nested":{"x":"fresh"},"rare":"R"}'));
        )");
        test.Execute(R"(
            REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES
                (3u, JsonDocument('{"kind":"v2","n":3,"nested":{"x":"other"}}'));
        )");
        const auto mixed = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(mixed.V1Rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(mixed.V2Rows, 2);
        UNIT_ASSERT(mixed.HasKeyPaths);
        UNIT_ASSERT(mixed.HasOtherPaths);
        UNIT_ASSERT_VALUES_EQUAL(mixed.DictionaryIds.size(), 1);
        test.CheckDocuments();

        test.Compact();
        const auto compacted = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(compacted.V1Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(compacted.V2Rows, 3);
        UNIT_ASSERT(compacted.DictionaryIds == mixed.DictionaryIds);
        test.CheckDocuments();

        ui32 accessorRequests = 0;
        auto accessorObserver = test.Runtime.AddObserver<NColumnShard::TEvPrivate::TEvAskTabletDataAccessors>([&](auto&) {
            ++accessorRequests;
        });
        test.Reboot();
        const auto persisted = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(persisted.V1Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(persisted.V2Rows, 3);
        UNIT_ASSERT(persisted.DictionaryIds == compacted.DictionaryIds);
        test.CheckDocuments();
        UNIT_ASSERT(accessorRequests);
        const auto firstReadRequests = accessorRequests;
        test.CheckDocuments();
        UNIT_ASSERT_VALUES_EQUAL(accessorRequests, firstReadRequests);
    }

    Y_UNIT_TEST(FormatVersionTransitionsRotateDictionary) {
        TSubColumnsV2Test test;
        test.Create(2);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (1u, JsonDocument('{"a":"first"}'));)");
        const auto initial = test.ReadStoredFormats().DictionaryIds;
        UNIT_ASSERT_VALUES_EQUAL(initial.size(), 1);

        test.SetFormatVersion(2);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"a":"same-version"}'));)");
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == initial);
        test.SetFormatVersion(1);
        test.SetFormatVersion(2);
        test.Reboot();
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (3u, JsonDocument('{"a":"new-dictionary"}'));)");
        const auto rotated = test.ReadStoredFormats().DictionaryIds;
        UNIT_ASSERT_VALUES_EQUAL(rotated.size(), 2);
        UNIT_ASSERT(rotated.contains(*initial.begin()));
        const auto checkRead = [&] {
            test.Read(R"(SELECT Id, JSON_VALUE(Document, "$.a") FROM `/Root/ColumnTable` ORDER BY Id;)",
                R"([[1u;["first"]];[2u;["same-version"]];[3u;["new-dictionary"]]])");
        };
        checkRead();
        test.Compact();
        const auto compacted = test.ReadStoredFormats().DictionaryIds;
        UNIT_ASSERT_VALUES_EQUAL(compacted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(*compacted.begin(), *rotated.rbegin());
        checkRead();
        test.Reboot();
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == compacted);
        checkRead();
    }
}

}   // namespace NKikimr::NKqp
