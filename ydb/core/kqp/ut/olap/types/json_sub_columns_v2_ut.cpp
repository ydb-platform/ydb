#include <ydb/core/base/tablet.h>
#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/kqp/ut/common/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/global_dictionary.h>
#include <ydb/core/tx/columnshard/engines/storage/granule/granule.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>

#include <ydb/public/lib/value/value.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/printf.h>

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

struct TDictionaryState {
    ui64 LastId = 0;
    NOlap::NGlobalDictionary::TDictionaryIds Bindings;
};

struct TStoredFormats {
    ui32 PortionsCount = 0;
    ui64 V1Rows = 0;
    ui64 V2Rows = 0;
    bool HasKeyPaths = false;
    bool HasOtherPaths = false;
    std::set<ui64> PortionIds;
    std::set<ui64> DictionaryIds;
};

class TSubColumnsV2Test {
    using TController = NYDBTest::NColumnShard::TController;
    using EBackground = NYDBTest::ICSController::EBackground;

    static TKikimrSettings MakeSettings(const std::optional<ui64> maxEntries, const std::optional<ui64> maxBytes, const bool buffered) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableWritePortionsOnInsert(true);
        auto& config = *settings.AppConfig.MutableColumnShardConfig();
        config.SetReaderClassName("SIMPLE");
        if (buffered) {
            config.SetWritingBufferDurationMs(60000);
            config.SetWritingBufferVolumeBytes(32 * 1024 * 1024);
            config.SetOnlyBulkUpsertWritingBuffer(false);
            config.SetBulkUpsertRequireAllColumns(true);
        }
        if (maxEntries) {
            config.SetGlobalDictionaryMaxEntriesCount(*maxEntries);
        }
        if (maxBytes) {
            config.SetGlobalDictionaryMaxSizeBytes(*maxBytes);
        }
        return settings;
    }

public:
    NYDBTest::TControllers::TGuard<TController> Controller;
    TKikimrRunner Kikimr;
    TTestActorRuntime& Runtime;
    const TActorId Sender;

    TSubColumnsV2Test(const std::optional<ui64> maxEntries = {}, const std::optional<ui64> maxBytes = {}, const bool buffered = false)
        : Controller(NYDBTest::TControllers::RegisterCSControllerGuard<TController>())
        , Kikimr(MakeSettings(maxEntries, maxBytes, buffered))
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

    void ExpectDictionaryLimit(const TString& query) {
        const auto result = Kikimr.RunCall([&] {
            return Kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "GlobalDictionary limit");
    }

    void Read(const TString& query, const TString& expected) {
        const auto result = Kikimr.RunCall([&] {
            return Kikimr.GetQueryClient().ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    std::vector<NYdb::NTable::TBulkUpsertResult> WriteBufferedPack(const std::vector<std::pair<ui64, TString>>& documents) {
        ui32 bufferedWrites = 0;
        TActorId bufferActor;
        auto observer = Runtime.AddObserver<NOlap::NWritingPortions::TEvAddInsertedDataToBuffer>([&](auto& ev) {
            ++bufferedWrites;
            bufferActor = ev->GetRecipientRewrite();
        });
        auto writes = Kikimr.RunCall([&] {
            std::vector<NYdb::NTable::TAsyncBulkUpsertResult> results;
            auto client = Kikimr.GetTableClient();
            for (const auto& [id, document] : documents) {
                NYdb::TValueBuilder rows;
                rows.BeginList()
                    .AddListItem()
                    .BeginStruct()
                    .AddMember("Id")
                    .Uint64(id)
                    .AddMember("Document")
                    .JsonDocument(document)
                    .EndStruct()
                    .EndList();
                results.emplace_back(client.BulkUpsert("/Root/ColumnTable", rows.Build()));
            }
            return results;
        });
        Runtime.WaitFor("buffered bulk upserts", [&] {
            return bufferedWrites == documents.size();
        }, TDuration::Seconds(30));
        Runtime.Send(bufferActor, Sender, new NOlap::NWritingPortions::TEvFlushBuffer());
        return Kikimr.RunCall([&] {
            std::vector<NYdb::NTable::TBulkUpsertResult> results;
            for (auto& write : writes) {
                results.emplace_back(write.ExtractValueSync());
            }
            return results;
        });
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

    TDictionaryState ReadDictionaryState() {
        Runtime.WaitFor("ColumnShard is ready", [&] {
            return Controller->GetShardActualsCount() == 1;
        }, TDuration::Seconds(30));
        auto request = std::make_unique<TEvTablet::TEvLocalMKQL>();
        request->Record.MutableProgram()->MutableProgram()->SetText(Sprintf(R"(
            (
                (let key '('('Id (Uint32 '%u))))
                (let range '(
                    '('Id (Null) (Void))
                    '('SinceStep (Null) (Void))
                    '('SinceTxId (Null) (Void))
                ))
                (return (AsList
                    (SetResult 'Counter (SelectRow 'Value key '('Digit)))
                    (SetResult 'Bindings (SelectRange 'SchemaPresetVersionInfo range '('InfoProto) '()))
                ))
            )
        )", static_cast<ui32>(NColumnShard::Schema::EValueIds::LastDictionaryId)));
        ForwardToTablet(Runtime, Controller->GetTheOnlyShard()->TabletID(), Sender, request.release());
        const auto response = Runtime.GrabEdgeEvent<TEvTablet::TEvLocalMKQLResponse>(Sender);
        UNIT_ASSERT(response);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(
            record.GetStatus(), NKikimrProto::OK, record.GetMiniKQLErrors() << record.GetCompileResults().ShortDebugString());
        const auto values = NClient::TValue::Create(record.GetExecutionEngineEvaluatedResponse());
        TDictionaryState result;
        if (values["Counter"].HaveValue()) {
            result.LastId = ui64(values["Counter"]["Digit"]);
        }
        const auto rows = values["Bindings"]["List"];
        THashMap<ui64, THashMap<ui32, ui64>> previousByPreset;
        for (ui32 i = 0; i < rows.Size(); ++i) {
            NKikimrTxColumnShard::TSchemaPresetVersionInfo info;
            UNIT_ASSERT(info.ParseFromString(TString(rows[i]["InfoProto"])));
            const ui64 version = info.HasDiff() ? info.GetDiff().GetVersion() : info.GetSchema().GetVersion();
            UNIT_ASSERT(version);
            const auto readColumns = [&](const auto& columns, auto& bindings) {
                for (const auto& column : columns) {
                    const auto& constructor = column.GetDataAccessorConstructor();
                    const auto& settings = constructor.GetSubColumns().GetSettings();
                    const ui64 dictionaryId = settings.GetDictionaryId();
                    if (constructor.HasSubColumns() && settings.GetFormatVersion() == 2) {
                        UNIT_ASSERT(column.GetId() && dictionaryId && dictionaryId <= result.LastId);
                        bindings[column.GetId()] = dictionaryId;
                    } else {
                        UNIT_ASSERT(!dictionaryId);
                        bindings.erase(column.GetId());
                    }
                }
            };
            THashMap<ui32, ui64> bindings;
            if (info.HasSchema()) {
                readColumns(info.GetSchema().GetColumns(), bindings);
            }
            if (info.HasDiff()) {
                const auto* previous = previousByPreset.FindPtr(info.GetId());
                UNIT_ASSERT(previous);
                auto fromDiff = *previous;
                for (const ui32 columnId : info.GetDiff().GetDropColumns()) {
                    fromDiff.erase(columnId);
                }
                readColumns(info.GetDiff().GetUpsertColumns(), fromDiff);
                if (info.HasSchema()) {
                    UNIT_ASSERT(fromDiff == bindings);
                } else {
                    bindings = std::move(fromDiff);
                }
            }
            previousByPreset[info.GetId()] = bindings;
            const auto [it, inserted] = result.Bindings.emplace(version, bindings);
            UNIT_ASSERT(inserted || it->second == bindings);
        }
        UNIT_ASSERT(result.Bindings == Controller->GetTheOnlyShard()->GetTablesManager().GetDictionaryIds());
        return result;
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
        result.PortionsCount = expectedPortions;
        for (const auto& portion : *probe->Result) {
            result.PortionIds.emplace(portion->GetPortionInfo().GetPortionId());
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

void CheckDictionaryLimit(const bool byteLimit) {
    TSubColumnsV2Test test(byteLimit ? std::nullopt : std::optional<ui64>(1), byteLimit ? std::optional<ui64>(8) : std::nullopt);
    test.Create(2);
    test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (1u, JsonDocument('{"a":"first"}'));)");
    const auto first = test.ReadStoredFormats();
    UNIT_ASSERT_VALUES_EQUAL(first.V2Rows, 1);
    UNIT_ASSERT_VALUES_EQUAL(first.V1Rows, 0);
    UNIT_ASSERT_VALUES_EQUAL(first.DictionaryIds.size(), 1);

    const TString secondPath = byteLimit ? "long_dictionary_path" : "b";
    test.ExpectDictionaryLimit(Sprintf(
        R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"a":"second","%s":"second"}'));)", secondPath.c_str()));
    const auto rejected = test.ReadStoredFormats();
    UNIT_ASSERT(rejected.PortionIds == first.PortionIds);
    UNIT_ASSERT_VALUES_EQUAL(rejected.V2Rows, 1);
    UNIT_ASSERT_VALUES_EQUAL(rejected.V1Rows, 0);
    UNIT_ASSERT(rejected.DictionaryIds == first.DictionaryIds);
    test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;", R"([[1u;["{\"a\":\"first\"}"]]])");
    test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (3u, JsonDocument('{"a":"third"}'));)");
    const auto accepted = test.ReadStoredFormats();
    UNIT_ASSERT_VALUES_EQUAL(accepted.V2Rows, 2);
    UNIT_ASSERT_VALUES_EQUAL(accepted.V1Rows, 0);
    UNIT_ASSERT(accepted.DictionaryIds == first.DictionaryIds);
    const auto checkRead = [&] {
        test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;", R"([[1u;["{\"a\":\"first\"}"]];[3u;["{\"a\":\"third\"}"]]])");
        test.Read(TStringBuilder() << "SELECT Id, JSON_VALUE(Document, \"$.a\"), JSON_VALUE(Document, \"$." << secondPath
                                   << "\") FROM `/Root/ColumnTable` ORDER BY Id;", R"([[1u;["first"];#];[3u;["third"];#]])");
    };
    checkRead();
    test.Compact();
    const auto compacted = test.ReadStoredFormats();
    UNIT_ASSERT_VALUES_EQUAL(compacted.V2Rows, 2);
    UNIT_ASSERT_VALUES_EQUAL(compacted.V1Rows, 0);
    UNIT_ASSERT(compacted.DictionaryIds == first.DictionaryIds);
    checkRead();
    test.Reboot();
    const auto persisted = test.ReadStoredFormats();
    UNIT_ASSERT_VALUES_EQUAL(persisted.V2Rows, 2);
    UNIT_ASSERT_VALUES_EQUAL(persisted.V1Rows, 0);
    UNIT_ASSERT(persisted.DictionaryIds == first.DictionaryIds);
    checkRead();
}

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
        const auto allocated = test.ReadDictionaryState();
        UNIT_ASSERT_VALUES_EQUAL(allocated.LastId, 1);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (1u, JsonDocument('{"a":"first"}'));)");
        const auto initial = test.ReadStoredFormats();
        UNIT_ASSERT(initial.DictionaryIds == std::set<ui64>{ allocated.LastId });

        test.SetFormatVersion(2);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadDictionaryState().LastId, allocated.LastId);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"a":"same-version"}'));)");
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == initial.DictionaryIds);
        test.Execute("ALTER TABLE `/Root/ColumnTable` ADD COLUMN Extra Uint64;");
        UNIT_ASSERT_VALUES_EQUAL(test.ReadDictionaryState().LastId, allocated.LastId);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (3u, JsonDocument('{"a":"schema-change"}'));)");
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == initial.DictionaryIds);

        test.SetFormatVersion(1);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadDictionaryState().LastId, allocated.LastId);
        test.SetFormatVersion(2);
        const auto reentered = test.ReadDictionaryState();
        UNIT_ASSERT_VALUES_EQUAL(reentered.LastId, allocated.LastId + 1);
        test.Reboot();
        const auto persisted = test.ReadDictionaryState();
        UNIT_ASSERT_VALUES_EQUAL(persisted.LastId, reentered.LastId);
        UNIT_ASSERT(persisted.Bindings == reentered.Bindings);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (4u, JsonDocument('{"a":"new-generation"}'));)");
        const auto rotated = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(rotated.DictionaryIds.size(), 2);
        auto currentDictionary = rotated.DictionaryIds;
        UNIT_ASSERT_VALUES_EQUAL(currentDictionary.erase(*initial.DictionaryIds.begin()), 1);
        UNIT_ASSERT(currentDictionary == std::set<ui64>{ reentered.LastId });
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.ReadDictionaryState().LastId, reentered.LastId);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (5u, JsonDocument('{"a":"after-restart"}'));)");
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == rotated.DictionaryIds);
        const auto checkRead = [&] {
            test.Read(R"(SELECT Id, JSON_VALUE(Document, "$.a") FROM `/Root/ColumnTable` ORDER BY Id;)",
                R"([[1u;["first"]];[2u;["same-version"]];[3u;["schema-change"]];[4u;["new-generation"]];[5u;["after-restart"]]])");
        };
        checkRead();
        test.Compact();
        const auto compacted = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(compacted.V1Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(compacted.V2Rows, 5);
        UNIT_ASSERT(compacted.DictionaryIds == currentDictionary);
        checkRead();
        test.Reboot();
        UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == currentDictionary);
        checkRead();
        test.SetFormatVersion(1);
        test.SetFormatVersion(2);
        const auto next = test.ReadDictionaryState();
        UNIT_ASSERT_VALUES_EQUAL(next.LastId, reentered.LastId + 1);
        test.Reboot();
        const auto nextPersisted = test.ReadDictionaryState();
        UNIT_ASSERT_VALUES_EQUAL(nextPersisted.LastId, next.LastId);
        UNIT_ASSERT(nextPersisted.Bindings == next.Bindings);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (6u, JsonDocument('{"a":"next-dictionary"}'));)");
        const auto nextWritten = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(nextWritten.DictionaryIds.size(), 2);
        UNIT_ASSERT(nextWritten.DictionaryIds.contains(reentered.LastId));
        UNIT_ASSERT(nextWritten.DictionaryIds.contains(next.LastId));
        test.Read(R"(SELECT JSON_VALUE(Document, "$.a") FROM `/Root/ColumnTable` WHERE Id = 6u;)", R"([[["next-dictionary"]]])");
    }

    Y_UNIT_TEST(FormatVersionTransitionStartsWithIndependentDictionaryLimits) {
        TSubColumnsV2Test test(1);
        test.Create(2);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (1u, JsonDocument('{"a":"old"}'));)");
        const auto initial = test.ReadStoredFormats();
        test.ExpectDictionaryLimit(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"b":"new"}'));)");
        test.SetFormatVersion(1);
        test.SetFormatVersion(2);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"b":"new"}'));)");
        const auto rotated = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(rotated.DictionaryIds.size(), 2);
        UNIT_ASSERT(rotated.DictionaryIds.contains(*initial.DictionaryIds.begin()));
        test.SetFormatVersion(2);
        test.ExpectDictionaryLimit(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (3u, JsonDocument('{"c":"rejected"}'));)");
        const auto checkRead = [&] {
            UNIT_ASSERT(test.ReadStoredFormats().DictionaryIds == rotated.DictionaryIds);
            test.Read(R"(SELECT Id, JSON_VALUE(Document, "$.a"), JSON_VALUE(Document, "$.b") FROM `/Root/ColumnTable` ORDER BY Id;)",
                R"([[1u;["old"];#];[2u;#;["new"]]])");
        };
        checkRead();
        test.Reboot();
        checkRead();
    }

    Y_UNIT_TEST(EntryLimitRejectsNewPathsAndPreservesExistingWrites) {
        CheckDictionaryLimit(false);
    }

    Y_UNIT_TEST(CompactionDictionaryLimitPreservesV1AndV2Sources) {
        TSubColumnsV2Test test(1);
        test.Create(1);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (1u, JsonDocument('{"b":"v1"}'));)");
        test.SetFormatVersion(2);
        test.Execute(R"(REPLACE INTO `/Root/ColumnTable` (Id, Document) VALUES (2u, JsonDocument('{"a":"v2"}'));)");
        const auto sources = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(sources.PortionsCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(sources.V1Rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(sources.V2Rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(sources.DictionaryIds.size(), 1);
        test.Execute(R"(
            ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (
                ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`,
                `COMPACTION_PLANNER.FEATURES`=`{
                    "accumulator_trigger_portions": 2,
                    "accumulator_compaction_portions": 2,
                    "aging_enabled": false
                }`);
        )");
        const auto before = test.Controller->GetCompactionFinishedCounter().Val();
        std::shared_ptr<NOlap::TColumnEngineChanges> failedChanges;
        auto observer = test.Runtime.AddObserver<NColumnShard::TEvPrivate::TEvWriteIndex>([&](auto& ev) {
            if (ev->Get()->GetPutStatus() == NKikimrProto::OK) {
                failedChanges = ev->Get()->IndexChanges;
                test.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
            }
        });
        test.Controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        test.Runtime.Send(test.Controller->GetTheOnlyShard()->SelfId(), test.Sender, new NColumnShard::TEvPrivate::TEvPeriodicWakeup(true));
        test.Runtime.WaitFor("compaction rejected by dictionary limit", [&] {
            return failedChanges && test.Controller->GetCompactionFinishedCounter().Val() > before;
        }, TDuration::Seconds(30));
        UNIT_ASSERT(failedChanges->IsAborted());
        const auto checkSources = [&] {
            const auto stored = test.ReadStoredFormats();
            UNIT_ASSERT(stored.PortionIds == sources.PortionIds);
            UNIT_ASSERT_VALUES_EQUAL(stored.V1Rows, 1);
            UNIT_ASSERT_VALUES_EQUAL(stored.V2Rows, 1);
            UNIT_ASSERT(stored.DictionaryIds == sources.DictionaryIds);
            test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;", R"([[1u;["{\"b\":\"v1\"}"]];[2u;["{\"a\":\"v2\"}"]]])");
            test.Read(R"(
                SELECT Id, JSON_VALUE(Document, "$.a"), JSON_VALUE(Document, "$.b")
                FROM `/Root/ColumnTable` ORDER BY Id;
            )", R"([[1u;#;["v1"]];[2u;["v2"];#]])");
        };
        checkSources();
        test.Reboot();
        checkSources();
    }

    Y_UNIT_TEST(BufferedBulkUpsertsWriteOneV2Portion) {
        TSubColumnsV2Test test({}, {}, true);
        test.Create(2);
        for (const auto& result : test.WriteBufferedPack({ { 1, R"({"n":1,"name":"bulk1"})" }, { 2, R"({"n":2,"name":"bulk2"})" } })) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        const auto stored = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(stored.PortionsCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(stored.V2Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(stored.V1Rows, 0);
        UNIT_ASSERT(stored.HasKeyPaths && stored.HasOtherPaths);
        UNIT_ASSERT_VALUES_EQUAL(stored.DictionaryIds.size(), 1);
        test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;",
            R"([[1u;["{\"n\":1,\"name\":\"bulk1\"}"]];[2u;["{\"n\":2,\"name\":\"bulk2\"}"]]])");
        test.Read(R"(
            SELECT Id, JSON_VALUE(Document, "$.name"), JSON_VALUE(Document, "$.n")
            FROM `/Root/ColumnTable` ORDER BY Id;
        )", R"([[1u;["bulk1"];["1"]];[2u;["bulk2"];["2"]]])");
    }

    Y_UNIT_TEST(BufferedDictionaryLimitRejectsWholePackAndAllowsRetry) {
        TSubColumnsV2Test test(1, {}, true);
        test.Create(2);
        for (const auto& result : test.WriteBufferedPack({ { 1, R"({"a":"first"})" }, { 2, R"({"b":"second"})" } })) {
            UNIT_ASSERT(!result.IsSuccess());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "GlobalDictionary limit");
        }
        test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;", "[]");
        for (const auto& result : test.WriteBufferedPack({ { 1, R"({"a":"first"})" }, { 2, R"({"a":"second"})" } })) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        const auto stored = test.ReadStoredFormats();
        UNIT_ASSERT_VALUES_EQUAL(stored.PortionsCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(stored.V2Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(stored.V1Rows, 0);
        UNIT_ASSERT_VALUES_EQUAL(stored.DictionaryIds.size(), 1);
        test.Read("SELECT Id, Document FROM `/Root/ColumnTable` ORDER BY Id;", R"([[1u;["{\"a\":\"first\"}"]];[2u;["{\"a\":\"second\"}"]]])");
        test.Read(R"(
            SELECT Id, JSON_VALUE(Document, "$.a"), JSON_VALUE(Document, "$.b")
            FROM `/Root/ColumnTable` ORDER BY Id;
        )", R"([[1u;["first"];#];[2u;["second"];#]])");
    }

    Y_UNIT_TEST(ByteLimitRejectsNewPathsAndPreservesExistingWrites) {
        CheckDictionaryLimit(true);
    }
}

}
