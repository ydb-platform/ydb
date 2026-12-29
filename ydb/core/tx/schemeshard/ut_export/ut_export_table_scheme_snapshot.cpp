#include <ydb/core/protos/data_format_settings.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_table_scheme_snapshot.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/lib/value/value.h>
#include <yql/essentials/ast/yql_ast_escaping.h>

#include <google/protobuf/text_format.h>

#include <string>
#include <utility>
#include <vector>

#include <util/folder/tempdir.h>
#include <util/random/fast.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

using namespace NSchemeShardUT_Private;
using namespace NKikimr::NWrappers::NTestHelpers;

namespace {

enum class ETableKind {
    Row,
    Column,
};

enum class EWideTableFeature {
    Sequence,
    SplitIndexes,
    FullCoverage,
    RandomColumnNames,
};

// Substitute YT storage with the existing S3 mock, keeping backup execution and the data scan real.
class TYtExportToS3MockFactory : public TDataShardExportFactory {
public:
    TString Endpoint;

    NDataShard::IExport* CreateExportToYt(const NDataShard::IExport::TTask& task,
            const NDataShard::IExport::TTableColumns& columns) const override {
        auto mockTask = task;
        const auto& yt = task.GetYTSettings();
        mockTask.ClearYTSettings();
        // The real YT uploader exports data without reading CDC metadata.
        mockTask.MutableTable()->MutableTable()->ClearCdcStreams();
        mockTask.ClearChangefeedUnderlyingTopics();
        auto& s3 = *mockTask.MutableS3Settings();
        s3.SetEndpoint(Endpoint);
        s3.SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
        s3.SetObjectKeyPattern(yt.GetTablePattern().substr(2));
        return new NDataShard::TS3Export(mockTask, columns);
    }
};

struct TExportEnv {
    TTestBasicRuntime Runtime;
    TTestEnv Env;
    TTempDir Directory;
    TPortManager Ports;
    const ui16 Port = Ports.GetPort();
    TS3Mock S3{{}, TS3Mock::TSettings(Port)};
    const bool IsFs;
    ui64 TxId = 100;

    explicit TExportEnv(bool isFs, TTestEnv::TSchemeShardFactory ssFactory = &CreateFlatTxSchemeShard,
            const TTestEnvOptions& envOptions = {}, std::vector<std::string>* auditLines = nullptr)
        : Runtime(1, 1, false, auditLines ? NKikimr::Tests::CreateTestAuditLogBackends(*auditLines) : NKikimr::NAudit::TAuditLogBackends{})
        , Env(Runtime, envOptions, std::move(ssFactory))
        , IsFs(isFs)
    {
        Runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);
        if (IsFs) {
            Runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        } else {
            UNIT_ASSERT(S3.Start());
        }
    }

    void ConfigureBackupConcurrency(ui32 limit) {
        for (ui32 nodeIdx = 0; nodeIdx < Runtime.GetNodeCount(); ++nodeIdx) {
            const auto sender = Runtime.AllocateEdgeActor(nodeIdx);
            const auto broker = Runtime.GetLocalServiceId(NResourceBroker::MakeResourceBrokerID(), nodeIdx);
            auto event = MakeHolder<NResourceBroker::TEvResourceBroker::TEvConfigure>();
            event->Merge = true;
            auto* queue = event->Record.AddQueues();
            queue->SetName("queue_backup");
            queue->MutableLimit()->SetCpu(limit);

            Runtime.Send(new IEventHandle(broker, sender, event.Release()), nodeIdx);
            TAutoPtr<IEventHandle> handle;
            const auto* reply = Runtime.GrabEdgeEventRethrow<NResourceBroker::TEvResourceBroker::TEvConfigureResult>(handle);
            UNIT_ASSERT(reply->Record.GetSuccess());
        }
    }

    static TString RowTableDescription(const TString& name = "Table") {
        return Sprintf(R"(
            Name: "%s"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8"   }
            KeyColumnNames: ["key"]
        )", name.c_str());
    }

    void CreateKeyTable(const TString& name) {
        TestCreateTable(Runtime, ++TxId, "/MyRoot", Sprintf(R"(
            Name: "%s"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )", name.c_str()));
        Env.TestWaitNotification(Runtime, TxId);
    }

    void WriteColumnRows() {
        const auto description = DescribePath(Runtime, "/MyRoot/Table");
        const ui64 pathId = description.GetPathId();
        const ui64 shardId = description.GetPathDescription().GetColumnTableDescription().GetSharding().GetColumnShards(0);
        auto sender = Runtime.AllocateEdgeActor();

        const std::vector<NArrow::NTest::TTestColumn> schema = {
            NArrow::NTest::TTestColumn("key", NScheme::TTypeInfo(NScheme::NTypeIds::Uint32)).SetNullable(false),
            NArrow::NTest::TTestColumn("value", NScheme::TTypeInfo(NScheme::NTypeIds::Utf8)),
        };
        const auto data = NTxUT::MakeTestBlob({0, 100}, schema, {}, {"key"});

        ui64 writeId = 0;
        std::vector<ui64> writeIds;
        ++TxId;

        NTxUT::WriteData(Runtime, sender, shardId, ++writeId, pathId, data, schema, &writeIds, NEvWrite::EModificationType::Upsert, TxId);
        const auto step = NTxUT::ProposeCommit(Runtime, sender, shardId, TxId, writeIds, TxId);
        NTxUT::PlanCommit(Runtime, sender, shardId, step, {TxId});
    }

    void CreateTable(ETableKind kind = ETableKind::Row) {
        if (kind == ETableKind::Column) {
            CreateColumnTable();
            return;
        }

        TestCreateTable(Runtime, ++TxId, "/MyRoot", RowTableDescription());
        Env.TestWaitNotification(Runtime, TxId);
        WriteRow(Runtime, ++TxId, "/MyRoot/Table", 0, 1, "before");
    }

    void CreateIndexedTable() {
        Runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
        TestCreateIndexedTable(Runtime, ++TxId, "/MyRoot", Sprintf(R"(
            TableDescription { %s }
            IndexDescription { Name: "index" KeyColumnNames: ["value"] }
        )", RowTableDescription().c_str()));
        Env.TestWaitNotification(Runtime, TxId);
        WriteRow(Runtime, ++TxId, "/MyRoot/Table", 0, 1, "before");
    }

    void BuildGlobalIndex(const TString& name) {
        Ydb::Table::TableIndex index;
        index.set_name(name);
        index.mutable_global_index();
        index.add_index_columns("value");

        TestBuildIndex(Runtime, ++TxId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        Env.TestWaitNotification(Runtime, TxId);
    }

    void CreateWideIndexedTable(const TString& name, ui32 indexCount, EWideTableFeature feature) {
        NKikimrSchemeOp::TIndexedTableCreationConfig indexed;
        auto& table = *indexed.MutableTableDescription();
        table.SetName(name);
        auto& key = *table.AddColumns();
        key.SetName("key");
        key.SetType("Uint32");
        table.AddKeyColumnNames("key");

        if (feature == EWideTableFeature::Sequence) {
            key.SetType("Int64");
            key.SetDefaultFromSequence("seq");
            indexed.AddSequenceDescription()->SetName("seq");
        }

        TFastRng64 rng(42);
        const bool fullCoverage = feature == EWideTableFeature::FullCoverage || feature == EWideTableFeature::RandomColumnNames;
        const ui32 columnCount = fullCoverage ? 199 : 180;
        for (ui32 i = 0; i < columnCount; ++i) {
            auto& column = *table.AddColumns();
            const TString prefix = TStringBuilder() << "column" << i << '_';
            TString suffix(fullCoverage ? 255 - prefix.size() : 230, 'x');
            if (feature == EWideTableFeature::RandomColumnNames) {
                for (auto& ch : suffix) {
                    ch = 'a' + rng.Uniform(26);
                }
            }
            column.SetName(prefix + suffix);
            column.SetType("Utf8");
        }

        for (ui32 i = 0; i < indexCount; ++i) {
            auto& index = *indexed.AddIndexDescription();
            index.SetName(TStringBuilder() << "index" << i);
            index.AddKeyColumnNames(table.GetColumns(i + 1).GetName());
            const ui32 firstDataColumn = fullCoverage ? 1 : indexCount + 1;
            for (ui32 j = firstDataColumn; j < table.ColumnsSize(); ++j) {
                if (j != i + 1) {
                    index.AddDataColumnNames(table.GetColumns(j).GetName());
                }
            }

            if (feature == EWideTableFeature::SplitIndexes) {
                auto& impl = *index.AddIndexImplTableDescriptions();
                impl.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetText("M");
            }
        }

        TestCreateIndexedTable(Runtime, ++TxId, "/MyRoot", indexed.ShortDebugString());
        Env.TestWaitNotification(Runtime, TxId);
    }

    void CreateColumnTable() {
        Runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        TestCreateColumnTable(Runtime, ++TxId, "/MyRoot", R"(
            Name: "Table"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "key" Type: "Uint32" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "key"
            }
        )");
        Env.TestWaitNotification(Runtime, TxId);
        WriteColumnRows();
    }

    void CreateChangefeed(const TString& name = "feed", ui64 retentionSeconds = 86400) {
        Runtime.GetAppData().FeatureFlags.SetEnableChangefeedsExport(true);
        TestCreateCdcStream(Runtime, ++TxId, "/MyRoot", Sprintf(R"(
            TableName: "Table"
            RetentionPeriodSeconds: %lu
            StreamDescription {
                Name: "%s"
                Mode: ECdcStreamModeUpdate
                Format: ECdcStreamFormatJson
                State: ECdcStreamStateReady
            }
        )", retentionSeconds, name.c_str()));
        Env.TestWaitNotification(Runtime, TxId);
    }

    void Reboot() {
        RebootTablet(Runtime, TTestTxConfig::SchemeShard, Runtime.AllocateEdgeActor());
    }

    TString TableCopyPath(ui64 exportId) const {
        return Sprintf("/MyRoot/export-%lu/0", exportId);
    }

    ui64 TableCopyPathId(ui64 exportId) {
        return DescribePrivatePath(Runtime, TableCopyPath(exportId)).GetPathId();
    }

    TVector<TString> ReadRows(const TString& path) {
        return ReadShards(Runtime, TTestTxConfig::SchemeShard, path);
    }

    Ydb::Table::CreateTableRequest ReadScheme(const TString& file = "scheme.pb", const TString& table = "backup") {
        const auto text = ReadFile(file, table);
        Ydb::Table::CreateTableRequest scheme;
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(text, &scheme), text);
        return scheme;
    }

    auto GetExportEntry(ui64 exportId, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        return TestGetExport(Runtime, exportId, "/MyRoot", status).GetResponse().GetEntry();
    }

    auto WaitForExport(ui64 exportId, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        Env.TestWaitNotification(Runtime, exportId);
        return GetExportEntry(exportId, status);
    }

    ui64 Export(const TString& settings = "", const TVector<TString>& extraTables = {}, const TString& sourceTable = "Table") {
        TStringBuilder extraItems;

        for (const auto& name : extraTables) {
            extraItems << "items { source_path: \"/MyRoot/" << name << "\" "
                << (IsFs ? "destination_path" : "destination_prefix") << ": \"" << name << "\" }\n";
        }

        const TString request = IsFs
            ? Sprintf(R"(
                ExportToFsSettings {
                    base_path: "%s"
                    items { source_path: "/MyRoot/%s" destination_path: "backup" }
                    %s %s
                }
            )", Directory.Path().c_str(), sourceTable.c_str(), settings.c_str(), extraItems.c_str())
            : Sprintf(R"(
                ExportToS3Settings {
                    endpoint: "localhost:%u"
                    scheme: HTTP
                    items { source_path: "/MyRoot/%s" destination_prefix: "backup" }
                    %s %s
                }
            )", Port, sourceTable.c_str(), settings.c_str(), extraItems.c_str());
        TestExport(Runtime, ++TxId, "/MyRoot", request);
        return TxId;
    }

    void ImportWithSchemeShardReboot() {
        const TString request = IsFs
            ? Sprintf(R"(
                ImportFromFsSettings {
                    base_path: "%s"
                    items { source_path: "backup" destination_path: "/MyRoot/Restored" }
                    index_population_mode: INDEX_POPULATION_MODE_IMPORT
                }
            )", Directory.Path().c_str())
            : Sprintf(R"(
                ImportFromS3Settings {
                    endpoint: "localhost:%u"
                    scheme: HTTP
                    items { source_prefix: "backup" destination_path: "/MyRoot/Restored" }
                    index_population_mode: INDEX_POPULATION_MODE_IMPORT
                }
            )", Port);

        const ui64 importId = TxId + 1;
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(Runtime, [=](const auto& ev) {
            return ev->Cookie == importId;
        });

        TestImport(Runtime, ++TxId, "/MyRoot", request);
        Runtime.WaitFor("import allocation", [&] { return !allocations.empty(); });

        allocations.clear();
        Reboot();
        allocations.Stop().Unblock();

        Env.TestWaitNotification(Runtime, importId);
        TestGetImport(Runtime, importId, "/MyRoot");
    }

    TString ReadFile(const TString& name, const TString& table = "backup") {
        if (IsFs) {
            return TFileInput(Directory.Path() / table / name).ReadAll();
        }

        const auto& data = S3.GetData();
        const auto* content = data.FindPtr("/" + table + "/" + name);
        UNIT_ASSERT_C(content, "Missing backup file: " << name);
        return *content;
    }

    bool HasFile(const TString& name, const TString& table = "backup") {
        return IsFs ? (Directory.Path() / table / name).Exists()
            : S3.GetData().contains("/" + table + "/" + name);
    }

    bool HasExportCompletionMarker() {
        return !IsFs && AnyOf(S3.GetData(), [](const auto& object) {
            return object.first.EndsWith("/export_complete.json");
        });
    }

    ui64 SnapshotCount() {
        const auto result = LocalMiniKQL(Runtime, TTestTxConfig::SchemeShard, R"(
            (
                (let range '(
                    '('OwnerPathId (Null) (Void))
                    '('LocalPathId (Null) (Void))
                ))
                (let fields '('OwnerPathId))
                (return (AsList
                    (SetResult 'Result (SelectRange 'TableSchemeSnapshots range fields '()))
                ))
            )
        )");
        return NClient::TValue::Create(result)[0]["List"].Size();
    }

    void Forget(ui64 exportId) {
        TestForgetExport(Runtime, ++TxId, "/MyRoot", exportId);
        Env.TestWaitNotification(Runtime, exportId);

        TestGetExport(Runtime, exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(SnapshotCount(), 0);
    }
};

TVector<TStringBuf> FindExportAuditRecords(const std::vector<std::string>& auditLines, ui64 exportId, TStringBuf operation) {
    const TString id = Sprintf(", id=%lu,", exportId);
    const TString finalId = Sprintf(", id=%lu\n", exportId);
    const TString operationPart = TStringBuilder() << ", operation=EXPORT " << operation << ",";

    TVector<TStringBuf> records;
    for (const auto& auditLine : auditLines) {
        const TStringBuf line(auditLine);
        if ((line.Contains(id) || line.EndsWith(finalId)) && line.Contains(operationPart)) {
            records.push_back(line);
        }
    }
    return records;
}

void CheckCancelledExportAudit(TExportEnv& test, const std::vector<std::string>& auditLines, const NKikimrExport::TExport& entry,
        TStringBuf reason = {}) {
    const ui64 exportId = entry.GetId();
    test.Runtime.WaitFor("export end audit record", [&] {
        return !FindExportAuditRecords(auditLines, exportId, "END").empty();
    }, TDuration::Seconds(10));
    test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));

    const auto starts = FindExportAuditRecords(auditLines, exportId, "START");
    const auto ends = FindExportAuditRecords(auditLines, exportId, "END");
    UNIT_ASSERT_VALUES_EQUAL(starts.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(ends.size(), 1);
    const auto end = ends.front();
    UNIT_ASSERT_STRING_CONTAINS(end, "component=schemeshard");
    UNIT_ASSERT_STRING_CONTAINS(end, "status=ERROR");
    UNIT_ASSERT_STRING_CONTAINS(end, "detailed_status=CANCELLED");
    if (!reason) {
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        reason = entry.GetIssues(0).message();
    }
    UNIT_ASSERT_STRING_CONTAINS(end, TStringBuilder() << "reason=" << reason);

    const auto checkTimestamp = [&](TStringBuf field, ui64 expected) {
        const size_t pos = end.find(field);
        UNIT_ASSERT(pos != TStringBuf::npos);
        const auto value = end.SubStr(pos + field.size()).Before(',').Before('\n');
        UNIT_ASSERT_VALUES_EQUAL(TInstant::ParseIso8601(value).Seconds(), expected);
    };
    UNIT_ASSERT(entry.HasStartTime());
    UNIT_ASSERT(entry.HasEndTime());
    checkTimestamp(", start_time=", entry.GetStartTime().seconds());
    checkTimestamp(", end_time=", entry.GetEndTime().seconds());
}

TString ReadTableSchemeSnapshotField(TExportEnv& test, ui64 pathId, const TString& field) {
    const auto result = LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let range '(
                '('OwnerPathId (Uint64 '%lu) (Uint64 '%lu))
                '('LocalPathId (Uint64 '%lu) (Uint64 '%lu))
            ))
            (return (AsList (SetResult 'Result (SelectRange 'TableSchemeSnapshots range '('%s) '()))))
        )
    )", TTestTxConfig::SchemeShard, TTestTxConfig::SchemeShard, pathId, pathId, field.c_str()));
    const auto rows = NClient::TValue::Create(result)[0]["List"];
    UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1);
    return static_cast<TString>(rows[0][field]);
}

NKikimrSchemeOp::TPathDescription ReadTableSchemeSnapshot(TExportEnv& test, ui64 pathId) {
    NKikimrSchemeOp::TPathDescription snapshot;
    UNIT_ASSERT(NSchemeShard::ParseTableSchemeSnapshotField(ReadTableSchemeSnapshotField(test, pathId, "TableDescription"), snapshot));
    return snapshot;
}

void UpdateTableSchemeSnapshot(TExportEnv& test, ui64 pathId, const TString& field, const TString& value) {
    TStringStream escaped;
    NYql::EscapeArbitraryAtom(value, '"', &escaped);
    LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let key '(
                '('OwnerPathId (Uint64 '%lu))
                '('LocalPathId (Uint64 '%lu))
            ))
            (let value '('%s (String '%s)))
            (return (AsList (UpdateRow 'TableSchemeSnapshots key '(value))))
        )
    )", TTestTxConfig::SchemeShard, pathId, field.c_str(), escaped.Str().c_str()));
}

void CorruptTableSchemeSnapshot(TExportEnv& test, ui64 pathId, bool topics = false) {
    UpdateTableSchemeSnapshot(test, pathId, topics ? "ChangefeedUnderlyingTopics" : "TableDescription", "!");
}

NSchemeShard::TExportInfo::EState ReadExportItemState(TExportEnv& test, ui64 exportId, ui32 itemIdx) {
    const auto result = LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let range '(
                '('ExportId (Uint64 '%lu) (Uint64 '%lu))
                '('Index (Uint32 '%u) (Uint32 '%u))
            ))
            (return (AsList (SetResult 'Result (SelectRange 'ExportItems range '('State) '()))))
        )
    )", exportId, exportId, itemIdx, itemIdx));
    const auto rows = NClient::TValue::Create(result)[0]["List"];
    UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1);
    return static_cast<NSchemeShard::TExportInfo::EState>(static_cast<ui8>(rows[0]["State"]));
}

TVector<ui64> ReadExportBackupTxIds(TExportEnv& test, ui64 exportId) {
    const auto result = LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let range '(
                '('ExportId (Uint64 '%lu) (Uint64 '%lu))
                '('Index (Null) (Void))
            ))
            (return (AsList (SetResult 'Result (SelectRange 'ExportItems range '('BackupTxId) '()))))
        )
    )", exportId, exportId));
    const auto rows = NClient::TValue::Create(result)[0]["List"];
    TVector<ui64> txIds;

    for (ui32 i = 0; i < rows.Size(); ++i) {
        txIds.push_back(static_cast<ui64>(rows[i]["BackupTxId"]));
    }

    return txIds;
}

void WaitForBackupPlanWithoutSettings(TExportEnv& test, ui64 exportId, ui64 backupTxId) {
    const auto pathId = test.TableCopyPathId(exportId);
    test.Runtime.WaitFor("backup plan persisted and settings removed", [&] {
        const auto result = LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let txKey '('('TxId (Uint64 '%lu)) '('TxPartId (Uint32 '0))))
                (let tableKey '('('PathId (Uint64 '%lu))))
                (return (AsList
                    (SetResult 'Transaction (SelectRow 'TxInFlightV2 txKey '('State)))
                    (SetResult 'Settings (SelectRow 'BackupSettings tableKey '('PathId)))
                ))
            )
        )", backupTxId, pathId));
        const auto values = NClient::TValue::Create(result);
        const auto state = values["Transaction"]["State"];
        return state.HaveValue() && static_cast<ui8>(state) == NSchemeShard::TTxState::ProposedWaitParts
            && values["Settings"].IsNull();
    }, TDuration::Seconds(10));
}

void EmulateLegacyExportWithLostBackupReply(TExportEnv& test, ui64 exportId, bool keepCopyTxId = false) {
    // A downgrade after the copy leaves its ID intact. The old version saves the backup ID only on reply.
    LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
        (
            (let exportKey '('('Id (Uint64 '%lu))))
            (let itemKey '('('ExportId (Uint64 '%lu)) '('Index (Uint32 '0))))
            (let copyTxId '('CopyTxId (Uint64 '0)))
            (let backupTxId '('BackupTxId (Uint64 '0)))
            (return (AsList
                %s
                (UpdateRow 'ExportItems itemKey '(backupTxId))
            ))
        )
    )", exportId, exportId, keepCopyTxId ? "" : "(UpdateRow 'Exports exportKey '(copyTxId))"));
}

enum class ESnapshotCapture {
    Enabled,
    Disabled,
};

class TDelayedCopy {
    TExportEnv& Test;
    ui64 CopyTxId = 0;
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> Proposal;
    TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> Completion;

public:
    explicit TDelayedCopy(TExportEnv& test)
        : Test(test)
        , Proposal(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables;
        })
        , Completion(test.Runtime, [this](const auto& ev) {
            return CopyTxId && ev->Get()->Record.GetTxId() == CopyTxId;
        })
    {}

    ui64 WaitForProposal() {
        Test.Runtime.WaitFor("consistent copy proposal", [&] { return !Proposal.empty(); });
        return Proposal.front()->Get()->Record.GetTxId();
    }

    void ReleaseProposal() {
        Proposal.Stop().Unblock();
    }

    void WaitForCopy(ESnapshotCapture capture = ESnapshotCapture::Enabled) {
        CopyTxId = WaitForProposal();
        if (capture == ESnapshotCapture::Disabled) {
            // An old SchemeShard does not request scheme capture.
            auto& transaction = *Proposal.front()->Get()->Record.MutableTransaction(0);
            auto& copies = *transaction.MutableCreateConsistentCopyTables()->MutableCopyTableDescriptions();

            for (auto& copy : copies) {
                copy.ClearCaptureTableSchemeSnapshot();
            }
        }

        ReleaseProposal();
        Test.Runtime.WaitFor("consistent copy completion", [&] { return !Completion.empty(); });
    }

    void Reboot() {
        Completion.clear();
        Test.Reboot();
        Test.Runtime.WaitFor("consistent copy completion after reboot", [&] { return !Completion.empty(); });
    }

    void Resume() {
        Completion.Stop().Unblock();
    }

    void RebootAndResume() {
        Reboot();
        Resume();
    }
};

void ReplaceExportCopy(TExportEnv& test, ui64 exportId) {
    const auto originalId = test.TableCopyPathId(exportId);
    const auto directory = Sprintf("/MyRoot/export-%lu", exportId);

    TestDropTable(test.Runtime, ++test.TxId, directory, "0");
    test.Env.TestWaitNotification(test.Runtime, test.TxId);
    TestCreateTable(test.Runtime, ++test.TxId, directory, TExportEnv::RowTableDescription("0"));
    test.Env.TestWaitNotification(test.Runtime, test.TxId);
    WriteRow(test.Runtime, ++test.TxId, test.TableCopyPath(exportId), 0, 1, "replacement");

    UNIT_ASSERT_VALUES_UNEQUAL(test.TableCopyPathId(exportId), originalId);
}

void RebootTableShards(TExportEnv& test, const TString& path) {
    const auto description = DescribePrivatePath(test.Runtime, path, true, true);
    const auto& partitions = description.GetPathDescription().GetTablePartitions();
    UNIT_ASSERT_C(!partitions.empty(), path);

    for (const auto& partition : partitions) {
        RebootTablet(test.Runtime, partition.GetDatashardId(), test.Runtime.AllocateEdgeActor());
    }
}

template <typename TEv>
THashSet<TString> GetObjectKeys(const TBlockEvents<TEv>& requests) {
    THashSet<TString> keys;

    for (const auto& request : requests) {
        keys.insert(TString(request->Get()->Request.GetKey()));
    }

    return keys;
}

template <typename TEv>
THashSet<ui64> GetCancellationTargets(const TBlockEvents<TEv>& requests) {
    THashSet<ui64> targets;

    for (const auto& request : requests) {
        targets.insert(request->Get()->Record.GetTargetTxId());
    }

    return targets;
}

struct TBackupReplies {
    TExportEnv& Test;
    THashSet<ui64> TxIds;
    TTestActorRuntime::TEventObserverHolder Proposals;
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> Replies;

    explicit TBackupReplies(TExportEnv& test, bool blockReplies = true)
        : Test(test)
        , Proposals(test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([this](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup()) {
                TxIds.insert(record.GetTxId());
            }
        }))
        , Replies(test.Runtime, [this, blockReplies](const auto& ev) {
            return blockReplies && TxIds.contains(ev->Get()->Record.GetTxId());
        })
    {}

    void CheckAccepted() {
        for (const auto& reply : Replies) {
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        }
    }

    void DiscardReplies() {
        Proposals.Remove();
        Replies.clear();
        Replies.Stop();
    }

    void CheckSavedTxIds(ui64 exportId) {
        const auto ids = ReadExportBackupTxIds(Test, exportId);
        const THashSet<ui64> saved(ids.begin(), ids.end());
        UNIT_ASSERT_VALUES_EQUAL(ids.size(), TxIds.size());
        UNIT_ASSERT(saved == TxIds);
    }
};

void RejectSchemeProposal(TExportEnv& test, TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction>& proposals) {
    auto proposal = std::move(proposals.front());
    const ui64 txId = proposal->Get()->Record.GetTxId();
    proposals.pop_front();
    proposals.Stop();

    auto rejected = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
        NKikimrScheme::StatusSchemeError, txId, TTestTxConfig::SchemeShard);
    rejected->Record.SetReason("Injected proposal rejection");
    test.Runtime.Send(new IEventHandle(proposal->Sender, proposal->Recipient, rejected.Release()), 0, true);
}

struct TProposedBackups {
    TExportEnv& Test;
    ui64 FirstTxId = 0;
    TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> Allocations;
    TBlockEvents<TEvDataShard::TEvSchemaChanged> SchemaChanged;
    TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> Subscriptions;
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> SecondProposal;
    TBlockEvents<TEvSchemeShard::TEvCancelTxResult> Acknowledgements;

    TProposedBackups(TExportEnv& test, ui64 exportId)
        : Test(test)
        , Allocations(test.Runtime, [exportId](const auto& ev) { return ev->Cookie == exportId; })
        , SchemaChanged(test.Runtime, [this](const auto& ev) {
            return FirstTxId && ev->Get()->Record.GetTxId() == FirstTxId;
        })
        , Subscriptions(test.Runtime, [this](const auto& ev) {
            return FirstTxId && ev->Get()->Record.GetTxId() == FirstTxId;
        })
        , SecondProposal(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup()
                && record.GetTransaction(0).GetBackup().GetTableName() == "1";
        })
        , Acknowledgements(test.Runtime)
    {}

    void StartFirst() {
        Test.Runtime.WaitFor("three backup allocations", [&] { return Allocations.size() == 3; });
        FirstTxId = Allocations.front()->Get()->TxIds.front();
        Allocations.Unblock(1);
        Test.Runtime.WaitFor("first backup accepted", [&] { return !Subscriptions.empty(); });
    }

    ui64 StartSecond() {
        Allocations.Unblock(1);
        Test.Runtime.WaitFor("second backup proposed", [&] { return !SecondProposal.empty(); });
        return SecondProposal.front()->Get()->Record.GetTxId();
    }

    void FailThird() {
        Allocations.Stop().Unblock();
        Test.Runtime.WaitFor("first backup cancellation", [&] { return !Acknowledgements.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(Acknowledgements.front()->Get()->Record.GetTargetTxId(), FirstTxId);
        Acknowledgements.Unblock(1);
    }

    void AcceptSecond(ui64 txId) {
        SecondProposal.Stop().Unblock();
        Test.Runtime.WaitFor("second backup cancellation", [&] {
            return GetCancellationTargets(Acknowledgements).contains(txId);
        });
    }
};

struct TDelayedDataUpload {
    TBlockEvents<NWrappers::TEvExternalStorage::TEvPutObjectRequest> Requests;

    explicit TDelayedDataUpload(TExportEnv& test)
        : Requests(test.Runtime, [](const auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith(".csv");
        })
    {}
};

enum class EAcceptanceReplies {
    LoseAll,
    DeliverOne,
};

void ManualCancelWithLostAcceptanceReplies(bool isFs, ui32 tableCount, EAcceptanceReplies replies, bool reboot) {
    TExportEnv test(isFs);
    test.CreateTable();
    TVector<TString> extraTables;

    if (tableCount == 2) {
        TestCreateTable(test.Runtime, ++test.TxId, "/MyRoot", TExportEnv::RowTableDescription("Other"));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Other", 0, 1, "before");
        extraTables.push_back("Other");
    }

    TBackupReplies backups(test);
    TDelayedDataUpload upload(test);
    test.ConfigureBackupConcurrency(tableCount);
    TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
    TBlockEvents<TEvSchemeShard::TEvCancelTxResult> acknowledgements(test.Runtime);

    const ui64 exportId = test.Export("", extraTables);
    test.Runtime.WaitFor("accepted backups uploading without replies", [&] {
        return GetObjectKeys(upload.Requests).size() == tableCount && backups.Replies.size() == tableCount;
    }, TDuration::Minutes(5));
    backups.CheckAccepted();
    UNIT_ASSERT_VALUES_EQUAL(backups.TxIds.size(), tableCount);
    backups.CheckSavedTxIds(exportId);

    if (replies == EAcceptanceReplies::DeliverOne) {
        const ui64 acceptedTxId = backups.Replies.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> subscriptions(test.Runtime, [acceptedTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == acceptedTxId;
        });
        backups.Replies.Unblock(1);
        test.Runtime.WaitFor("one acceptance reply processed", [&] { return !subscriptions.empty(); }, TDuration::Seconds(10));
        subscriptions.Stop().Unblock();
    }

    TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
    test.Runtime.SimulateSleep(TDuration::Seconds(1));

    auto checkCancellationRequests = [&] {
        const auto targets = GetCancellationTargets(cancellations);
        UNIT_ASSERT_VALUES_EQUAL(targets.size(), tableCount);
        for (ui64 txId : backups.TxIds) {
            UNIT_ASSERT(targets.contains(txId));
        }
        const auto entry = test.GetExportEntry(exportId);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(!entry.HasEndTime());
    };
    checkCancellationRequests();

    if (reboot) {
        cancellations.clear();
        backups.DiscardReplies();
        test.Reboot();
        test.Runtime.WaitFor("all backup cancellations after restart", [&] {
            return GetCancellationTargets(cancellations).size() == tableCount;
        }, TDuration::Seconds(10));
        checkCancellationRequests();
    }

    cancellations.Stop().Unblock();
    test.Runtime.WaitFor("all backup cancellation acknowledgements", [&] {
        return GetCancellationTargets(acknowledgements).size() == tableCount;
    }, TDuration::Seconds(10));
    for (const auto& ack : acknowledgements) {
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
    }
    acknowledgements.Stop().Unblock();
    upload.Requests.clear();
    upload.Requests.Stop();
    test.Runtime.SimulateSleep(TDuration::Seconds(1));

    const auto entry = test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT(entry.HasEndTime());
    UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).message(), "Cancelled manually");

    // Acceptance replies arriving after cancellation must not reactivate the export.
    backups.Replies.Stop().Unblock();
    test.Runtime.SimulateSleep(TDuration::Seconds(1));
    test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT(!test.HasFile("data_complete.json"));
    UNIT_ASSERT(!test.HasFile("data_complete.json", "Other"));
    UNIT_ASSERT(!test.HasExportCompletionMarker());

    for (auto txId : backups.TxIds) {
        test.Env.TestWaitNotification(test.Runtime, txId);
    }
    test.Forget(exportId);
}

void ManualCancelPendingProposal(bool isFs, bool reject, const TString& settings = "") {
    TExportEnv test(isFs);
    test.CreateTable();
    TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(test.Runtime, [](const auto& ev) {
        const auto& record = ev->Get()->Record;
        return record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup();
    });
    TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
    TDelayedDataUpload upload(test);

    const auto exportId = test.Export(settings);
    test.Runtime.WaitFor("pending backup proposal", [&] { return !proposals.empty(); }, TDuration::Seconds(10));
    const ui64 txId = proposals.front()->Get()->Record.GetTxId();
    UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0}));

    TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
    const auto entry = test.GetExportEntry(exportId);
    UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
    UNIT_ASSERT(!entry.HasEndTime());
    UNIT_ASSERT(cancellations.empty());

    if (reject) {
        RejectSchemeProposal(test, proposals);
    } else {
        proposals.Stop().Unblock();
        test.Runtime.WaitFor("late accepted backup cancellation", [&] {
            return GetCancellationTargets(cancellations).contains(txId);
        }, TDuration::Seconds(10));
        cancellations.Stop().Unblock();
    }

    test.Runtime.SimulateSleep(TDuration::Seconds(1));
    test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT(!test.HasFile("data_complete.json"));
    UNIT_ASSERT(!test.HasExportCompletionMarker());
    upload.Requests.clear();
    upload.Requests.Stop();
    test.Forget(exportId);
}

enum class ESourceChange {
    AddColumn,
    DropTable,
};

void ChangeSourceTable(TExportEnv& test, ETableKind kind, ESourceChange change) {
    if (change == ESourceChange::DropTable) {
        if (kind == ETableKind::Column) {
            TestDropColumnTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        } else {
            TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        }
    } else if (kind == ETableKind::Column) {
        TestAlterColumnTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema { AddColumns { Name: "extra" Type: "Utf8" } }
        )");
    } else {
        WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Table", 0, 1, "after");
        TestAlterTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Utf8" }
        )");
    }
    test.Env.TestWaitNotification(test.Runtime, test.TxId);
}

void SchemeMatchesDataSnapshot(bool isFs, bool reboot, ETableKind kind, ESourceChange change) {
    TExportEnv test(isFs);
    test.CreateTable(kind);

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export();
    copy.WaitForCopy();
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

    ChangeSourceTable(test, kind, change);

    if (reboot) {
        copy.RebootAndResume();
    } else {
        copy.Resume();
    }
    test.WaitForExport(exportId);

    const auto scheme = test.ReadScheme();
    UNIT_ASSERT_VALUES_EQUAL(scheme.columns_size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(scheme.columns(0).name(), "key");
    UNIT_ASSERT_VALUES_EQUAL(scheme.columns(1).name(), "value");

    if (kind == ETableKind::Column) {
        UNIT_ASSERT(!test.ReadFile("data_00.csv").empty());
    } else {
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
    }

    test.Forget(exportId);
    test.Reboot();
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
}

template <typename TSchema>
void RemoveValueColumn(TSchema& schema) {
    UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(), 2);
    const int valueIdx = schema.GetColumns(0).GetName() == "value" ? 0 : 1;
    UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(valueIdx).GetName(), "value");
    schema.MutableColumns()->DeleteSubrange(valueIdx, 1);
}

void IncompleteTableSchemeSnapshotCancelsExport(bool isFs, ETableKind kind) {
    TExportEnv test(isFs);
    test.CreateTable(kind);

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export();
    copy.WaitForCopy();
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

    const auto pathId = test.TableCopyPathId(exportId);
    auto snapshot = ReadTableSchemeSnapshot(test, pathId);
    if (kind == ETableKind::Column) {
        RemoveValueColumn(*snapshot.MutableColumnTableDescription()->MutableSchema());
    } else {
        RemoveValueColumn(*snapshot.MutableTable());
    }
    UpdateTableSchemeSnapshot(test, pathId, "TableDescription", snapshot.SerializeAsString());

    copy.RebootAndResume();
    const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
    UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Table scheme snapshot does not match the copied table layout");
    UNIT_ASSERT(!test.HasFile("scheme.pb"));
    UNIT_ASSERT(!test.HasFile("data_00.csv"));
    UNIT_ASSERT(!test.HasExportCompletionMarker());

    test.Forget(exportId);
}

enum class EColumnLayoutMutation {
    Duplicate,
    Reorder,
};

template <typename TSchema>
void MutateSnapshotColumns(TSchema& schema, EColumnLayoutMutation mutation) {
    UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(), 3);
    TVector<size_t> nonKeyColumns;
    for (size_t i : xrange(schema.ColumnsSize())) {
        if (schema.GetColumns(i).GetName() != "key") {
            nonKeyColumns.push_back(i);
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(nonKeyColumns.size(), 2);

    if (mutation == EColumnLayoutMutation::Duplicate) {
        schema.MutableColumns(nonKeyColumns[1])->CopyFrom(schema.GetColumns(nonKeyColumns[0]));
    } else {
        schema.MutableColumns()->SwapElements(nonKeyColumns[0], nonKeyColumns[1]);
    }
}

void ExportWithMutatedColumnLayout(bool isFs, ETableKind kind, EColumnLayoutMutation mutation) {
    TExportEnv test(isFs);
    test.CreateTable(kind);
    ChangeSourceTable(test, kind, ESourceChange::AddColumn);

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export();
    copy.WaitForCopy();

    const auto pathId = test.TableCopyPathId(exportId);
    auto snapshot = ReadTableSchemeSnapshot(test, pathId);
    if (kind == ETableKind::Column) {
        MutateSnapshotColumns(*snapshot.MutableColumnTableDescription()->MutableSchema(), mutation);
    } else {
        MutateSnapshotColumns(*snapshot.MutableTable(), mutation);
    }
    UpdateTableSchemeSnapshot(test, pathId, "TableDescription", snapshot.SerializeAsString());

    copy.RebootAndResume();
    if (mutation == EColumnLayoutMutation::Duplicate) {
        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Table scheme snapshot does not match the copied table layout");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());
    } else {
        test.WaitForExport(exportId);
        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.columns_size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(scheme.columns(0).name(), "key");
        UNIT_ASSERT_VALUES_EQUAL(scheme.columns(1).name(), "value");
        UNIT_ASSERT_VALUES_EQUAL(scheme.columns(2).name(), "extra");
        UNIT_ASSERT(!test.ReadFile("data_00.csv").empty());
    }

    test.Forget(exportId);
}

enum class EChangefeedTopicMutation {
    Swap,
    Duplicate,
    DuplicateIdentity,
    Empty,
    MissingDescription,
    WrongParent,
};

void InvalidChangefeedTopicsCancelExport(bool isFs, EChangefeedTopicMutation mutation) {
    TExportEnv test(isFs);
    test.CreateTable();
    test.CreateChangefeed("feed", 86400);
    test.CreateChangefeed("second_feed", 172800);

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export();
    copy.WaitForCopy();
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

    const auto pathId = test.TableCopyPathId(exportId);
    NKikimrSchemeOp::TChangefeedUnderlyingTopics snapshot;
    UNIT_ASSERT(NSchemeShard::ParseTableSchemeSnapshotField(ReadTableSchemeSnapshotField(test, pathId, "ChangefeedUnderlyingTopics"), snapshot));
    auto& topics = *snapshot.MutableChangefeedUnderlyingTopics();
    UNIT_ASSERT_VALUES_EQUAL(topics.size(), 2);
    UNIT_ASSERT(topics.Get(0).GetSelf().GetParentPathId() != topics.Get(1).GetSelf().GetParentPathId());

    switch (mutation) {
        case EChangefeedTopicMutation::Swap:
            topics.SwapElements(0, 1);
            break;
        case EChangefeedTopicMutation::Duplicate:
            topics.Mutable(1)->CopyFrom(topics.Get(0));
            break;
        case EChangefeedTopicMutation::DuplicateIdentity: {
            const auto parentId = topics.Get(1).GetSelf().GetParentPathId();
            topics.Mutable(1)->CopyFrom(topics.Get(0));
            topics.Mutable(1)->MutableSelf()->SetParentPathId(parentId);
            break;
        }
        case EChangefeedTopicMutation::Empty:
            topics.Mutable(0)->Clear();
            break;
        case EChangefeedTopicMutation::MissingDescription:
            topics.Mutable(0)->ClearPersQueueGroup();
            break;
        case EChangefeedTopicMutation::WrongParent:
            topics.Mutable(0)->MutableSelf()->SetParentPathId(0);
            break;
    }

    UpdateTableSchemeSnapshot(test, pathId, "ChangefeedUnderlyingTopics", snapshot.SerializeAsString());
    copy.RebootAndResume();

    const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT(entry.HasEndTime());
    UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
    UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "changefeed topics");
    if (mutation == EChangefeedTopicMutation::DuplicateIdentity) {
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "duplicate changefeed topics");
    }
    UNIT_ASSERT(!test.HasFile("scheme.pb"));
    UNIT_ASSERT(!test.HasFile("feed/topic_description.pb"));
    UNIT_ASSERT(!test.HasFile("second_feed/topic_description.pb"));
    UNIT_ASSERT(!test.HasExportCompletionMarker());

    test.Reboot();
    test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
    test.Forget(exportId);
}

enum class ESnapshotMutation {
    IndexType,
    TableKeyIds,
    IndexKeyIds,
    IndexKeyBuildInProgress,
    TableAcl,
    Sequence,
};

void MalformedTableSchemeSnapshotCancelsExport(bool isFs, ESnapshotMutation mutation, bool includeIndexData = false) {
    TExportEnv test(isFs);
    test.Runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);
    TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
        TableDescription {
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 10 } } } }
        }
        IndexDescription {
            Name: "index"
            KeyColumnNames: ["value"]
            IndexImplTableDescriptions {
                SplitBoundary { KeyPrefix { Tuple { Optional { Text: "A" } } } }
            }
        }
    )");
    test.Env.TestWaitNotification(test.Runtime, test.TxId);
    WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Table", 0, 1, "before");

    TDelayedCopy copy(test);
    const TString settings = includeIndexData ? "include_index_data: true" : "";
    const ui64 exportId = test.Export(settings);
    copy.WaitForCopy();
    const auto pathId = test.TableCopyPathId(exportId);
    auto snapshot = ReadTableSchemeSnapshot(test, pathId);
    auto& table = *snapshot.MutableTable();
    UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);

    TStringBuf expectedError;
    switch (mutation) {
        case ESnapshotMutation::IndexType:
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetType(), NKikimrSchemeOp::EIndexTypeGlobal);
            table.MutableTableIndexes(0)->ClearType();
            expectedError = "invalid type of index 'index'";
            break;
        case ESnapshotMutation::TableKeyIds:
            UNIT_ASSERT(table.SplitBoundarySize());
            table.SetKeyColumnIds(0, Max<ui32>());
            expectedError = "invalid primary key column IDs in row table description";
            break;
        case ESnapshotMutation::IndexKeyIds: {
            auto& implTable = *table.MutableTableIndexes(0)->MutableIndexImplTableDescriptions(0);
            UNIT_ASSERT(implTable.SplitBoundarySize());
            implTable.SetKeyColumnIds(0, Max<ui32>());
            expectedError = "invalid primary key column IDs in implementation table for index 'index'";
            break;
        }
        case ESnapshotMutation::IndexKeyBuildInProgress: {
            auto& implTable = *table.MutableTableIndexes(0)->MutableIndexImplTableDescriptions(0);
            UNIT_ASSERT(implTable.SplitBoundarySize());
            const auto keyId = implTable.GetKeyColumnIds(0);
            auto* columns = implTable.MutableColumns();
            auto key = FindIf(*columns, [keyId](const auto& column) { return column.GetId() == keyId; });
            UNIT_ASSERT(key != columns->end());
            key->SetIsBuildInProgress(true);
            expectedError = "invalid primary key column IDs in implementation table for index 'index'";
            break;
        }
        case ESnapshotMutation::TableAcl:
            snapshot.MutableSelf()->SetACL("!");
            expectedError = "malformed table ACL";
            break;
        case ESnapshotMutation::Sequence:
            UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(1).GetName(), "value");
            table.MutableColumns(1)->SetDefaultFromSequence("missing");
            expectedError = "missing sequence 'missing' referenced by column 'value'";
            break;
    }
    UpdateTableSchemeSnapshot(test, pathId, "TableDescription", snapshot.SerializeAsString());
    copy.RebootAndResume();

    const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
    UNIT_ASSERT(entry.HasEndTime());
    UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
    UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Invalid persisted table scheme snapshot");
    UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), expectedError);
    UNIT_ASSERT(!test.HasFile("scheme.pb"));
    UNIT_ASSERT(!test.HasFile("data_00.csv"));
    UNIT_ASSERT(!test.HasExportCompletionMarker());

    for (ui32 restart = 0; restart < 2; ++restart) {
        test.Reboot();
        const auto cancelled = test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(cancelled.GetIssues(0).message(), expectedError);
    }

    const ui64 healthyExportId = test.Export(settings);
    test.WaitForExport(healthyExportId, Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
    TestForgetExport(test.Runtime, ++test.TxId, "/MyRoot", healthyExportId);
    test.Env.TestWaitNotification(test.Runtime, healthyExportId);
    test.GetExportEntry(healthyExportId, Ydb::StatusIds::NOT_FOUND);

    test.Forget(exportId);
}

enum class ERecoveryBackupMode {
    Plain,
    Compressed,
    Encrypted,
    Checksum,
};

void ResumePendingBackupsAfterRestart(bool isFs, ERecoveryBackupMode mode) {
    const bool checksum = mode == ERecoveryBackupMode::Checksum;
    TExportEnv test(isFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableChecksumsExport(checksum));
    auto& flags = test.Runtime.GetAppData().FeatureFlags;
    flags.SetEnableBackupTableChecksum(checksum);

    TString settings;
    TString dataFile = "data_00.csv";
    TString basePrefix;
    if (mode == ERecoveryBackupMode::Compressed) {
        settings = R"(compression: "zstd")";
        dataFile += ".zst";
    } else if (mode == ERecoveryBackupMode::Encrypted) {
        flags.SetEnableEncryptedExport(true);
        flags.SetEnableExportFiltering(true);
        settings = TStringBuilder() << (isFs ? "" : R"(destination_prefix: "export")") << R"(
            encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key { key: "0123456789012345" }
            }
        )";
        dataFile += ".enc";
        basePrefix = isFs ? "" : "export/";
    }

    test.CreateTable();
    constexpr ui32 tableCount = 8;
    TVector<TString> extraTables;
    for (ui32 i = 1; i < tableCount; ++i) {
        auto name = TStringBuilder() << "Other" << i;
        test.CreateKeyTable(name);
        extraTables.push_back(std::move(name));
    }

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export(settings, extraTables);
    copy.WaitForCopy();

    TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(test.Runtime, [exportId](const auto& ev) {
        return ev->Cookie == exportId;
    });
    TBackupReplies backups(test);
    copy.Resume();
    test.Runtime.WaitFor("backup allocations", [&] { return allocations.size() == tableCount; });

    const ui64 acceptedTxId = allocations.front()->Get()->TxIds.front();
    TBlockEvents<TEvDataShard::TEvProposeTransaction> tasks(test.Runtime, [acceptedTxId](const auto& ev) {
        return ev->Get()->Record.GetTxId() == acceptedTxId;
    });
    allocations.Unblock(1);
    test.Runtime.WaitFor("first accepted backup with lost reply", [&] { return !backups.Replies.empty() && !tasks.empty(); });
    backups.CheckAccepted();
    UNIT_ASSERT_VALUES_EQUAL(backups.TxIds.size(), 1);
    UNIT_ASSERT(backups.TxIds.contains(acceptedTxId));

    TVector<ui64> expectedBackupIds(tableCount, 0);
    expectedBackupIds.front() = acceptedTxId;
    UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), expectedBackupIds);

    // Lose the acceptance reply and the pending allocations during restart.
    backups.DiscardReplies();
    allocations.clear();
    tasks.clear();
    test.Reboot();
    test.Runtime.WaitFor("accepted backup resumed and remaining backups allocated", [&] {
        return allocations.size() >= tableCount - 1 && !tasks.empty();
    });
    UNIT_ASSERT_VALUES_EQUAL(allocations.size(), tableCount - 1);
    UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), expectedBackupIds);

    tasks.Stop().Unblock();
    allocations.Stop().Unblock();
    test.WaitForExport(exportId);
    UNIT_ASSERT(test.HasFile(dataFile, basePrefix + "backup"));
    if (checksum) {
        UNIT_ASSERT(test.HasFile("table_checksum.json"));
    }
    if (!isFs) {
        UNIT_ASSERT(test.HasExportCompletionMarker());
    }
    test.Forget(exportId);
}

enum class ESchemeShardVersionSwitch {
    None,
    Upgrade,
    Downgrade,
};

void SchemeAttributeAfterVersionSwitch(bool isFs, ESchemeShardVersionSwitch versionSwitch, const char* expectedAttribute) {
    NSchemeShard::TSchemeShard* schemeShard = nullptr;
    TExportEnv test(isFs, [&](const TActorId& tablet, TTabletStorageInfo* info) {
        schemeShard = static_cast<NSchemeShard::TSchemeShard*>(CreateFlatTxSchemeShard(tablet, info));
        return schemeShard;
    });
    test.CreateTable();

    auto setAttribute = [&](const TString& value) {
        TestUserAttrs(test.Runtime, ++test.TxId, "/MyRoot", "Table", AlterUserAttrs({{"version_switch", value}}));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
    };
    setAttribute("before");

    TDelayedCopy copy(test);
    const ui64 exportId = test.Export();
    const auto capture = versionSwitch == ESchemeShardVersionSwitch::Upgrade ? ESnapshotCapture::Disabled : ESnapshotCapture::Enabled;
    copy.WaitForCopy(capture);
    const ui64 snapshotCount = versionSwitch == ESchemeShardVersionSwitch::Upgrade ? 0 : 1;
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), snapshotCount);

    setAttribute("after");
    TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Table"),
        {NLs::UserAttrsEqual({{"version_switch", "after"}})});

    // Switch while the consistent copy is complete and no backup has been proposed.
    copy.Reboot();
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), snapshotCount);
    if (versionSwitch == ESchemeShardVersionSwitch::Downgrade) {
        const auto pathId = test.TableCopyPathId(exportId);
        // Model an old SchemeShard ignoring the additive snapshot table on startup.
        // Leave the persisted row intact; only discard the snapshot loaded in memory.
        UNIT_ASSERT_VALUES_EQUAL(schemeShard->TableSchemeSnapshots.erase(TPathId(TTestTxConfig::SchemeShard, pathId)), 1);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);
    }
    copy.Resume();
    test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);

    const auto scheme = test.ReadScheme();
    UNIT_ASSERT_C(scheme.attributes().contains("version_switch"), scheme.DebugString());
    UNIT_ASSERT_VALUES_EQUAL(scheme.attributes().at("version_switch"), expectedAttribute);
    UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
    UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), snapshotCount);

    test.Forget(exportId);
    UNIT_ASSERT(schemeShard->TableSchemeSnapshots.empty());
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardExportTableSchemeSnapshotTests) {

    Y_UNIT_TEST(ExportFixturePreservesBackupQueueDefaults) {
        TExportEnv test(true);
        const auto config = NResourceBroker::MakeDefaultConfig();
        const auto queue = FindIf(config.GetQueues(), [](const auto& queue) {
            return queue.GetName() == "queue_backup";
        });
        UNIT_ASSERT(queue != config.GetQueues().end());

        for (ui32 nodeIdx = 0; nodeIdx < test.Runtime.GetNodeCount(); ++nodeIdx) {
            const auto sender = test.Runtime.AllocateEdgeActor(nodeIdx);
            const auto broker = test.Runtime.GetLocalServiceId(NResourceBroker::MakeResourceBrokerID(), nodeIdx);
            auto request = new NResourceBroker::TEvResourceBroker::TEvConfigRequest("queue_backup");
            test.Runtime.Send(new IEventHandle(broker, sender, request), nodeIdx);
            const auto reply = test.Runtime.GrabEdgeEvent<NResourceBroker::TEvResourceBroker::TEvConfigResponse>(sender);
            UNIT_ASSERT(reply->Get()->QueueConfig);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->QueueConfig->GetLimit().GetCpu(), queue->GetLimit().GetCpu());
        }
    }

    Y_UNIT_TEST(BackupCopiesOutsideExportDoNotCaptureScheme) {
        TExportEnv test(false);
        test.CreateTable();

        TestConsistentCopyTables(test.Runtime, ++test.TxId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/Backup"
                IsBackup: true
                OmitIndexes: true
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
    }

    Y_UNIT_TEST(RegularCopyCanCaptureTableSchemeSnapshot) {
        TExportEnv test(false);
        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", Sprintf(R"(
            TableDescription { %s }
            IndexDescription { Name: "async_idx" Type: EIndexTypeGlobalAsync KeyColumnNames: ["value"] }
        )", TExportEnv::RowTableDescription().c_str()));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        TestConsistentCopyTables(test.Runtime, ++test.TxId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/Copy"
                CaptureTableSchemeSnapshot: true
                OmitIndexes: false
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        // An explicit copy outside export still captures the asynchronous index table.
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);

        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);

        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Copy");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
    }

    Y_UNIT_TEST_QUAD(RejectedCopyDiscardsSchemeSnapshots, ColumnTable, RedoLimit) {
        NSchemeShard::TSchemeShard* schemeShard = nullptr;
        TExportEnv test(true, [&](const TActorId& tablet, TTabletStorageInfo* info) {
            schemeShard = static_cast<NSchemeShard::TSchemeShard*>(CreateFlatTxSchemeShard(tablet, info));
            return schemeShard;
        });
        test.CreateTable(ColumnTable ? ETableKind::Column : ETableKind::Row);
        const auto txId = ++test.TxId;
        auto request = ConsistentCopyTablesRequest(txId, "/MyRoot", R"(
            CopyTableDescriptions {
                SrcPath: "/MyRoot/Table"
                DstPath: "/MyRoot/Copy"
                IsBackup: true
                CaptureTableSchemeSnapshot: true
                OmitIndexes: true
            }
        )");
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        if (RedoLimit) {
            // Make the copy proposal exceed the effective redo budget.
            maxCommitRedoMB.Reset(1, 1, 4096);
        } else {
            request = CombineSchemeTransactions({request, CreateTableRequest(txId, "/MyRoot", R"(Name: "Invalid")")});
        }
        AsyncSend(test.Runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(test.Runtime, txId, {{NKikimrScheme::StatusSchemeError}});
        maxCommitRedoMB = initialMaxCommitRedoMB;
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(schemeShard->TableSchemeSnapshots.empty());
        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Copy"), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_QUAD(ExportFitsCompactSnapshotRedoBudget, IsFs, SplitIndexes) {
        TExportEnv test(IsFs);
        const auto feature = SplitIndexes ? EWideTableFeature::SplitIndexes : EWideTableFeature::Sequence;
        test.CreateWideIndexedTable("Table", 8, feature);
        test.CreateWideIndexedTable("Other", 8, feature);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Other"});
        copy.WaitForProposal();

        // The two schema snapshots fit once redundant index implementation columns are removed.
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        maxCommitRedoMB.Reset(2, 1, 4096);
        copy.ReleaseProposal();

        test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme().indexes_size(), 8);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme("scheme.pb", "Other").indexes_size(), 8);

        maxCommitRedoMB = initialMaxCommitRedoMB;
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ExportFitsCompressedSnapshotRedoBudget, IsFs) {
        TExportEnv test(IsFs);
        for (const auto& name : {"Table", "Second", "Third"}) {
            test.CreateWideIndexedTable(name, 8, EWideTableFeature::FullCoverage);
        }

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Second", "Third"});
        copy.WaitForProposal();
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        maxCommitRedoMB.Reset(2, 1, 4096);
        copy.WaitForCopy();
        maxCommitRedoMB = initialMaxCommitRedoMB;

        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 3);
        const auto data = ReadTableSchemeSnapshotField(test, test.TableCopyPathId(exportId), "TableDescription");
        NKikimrSchemeOp::TPathDescription description;
        UNIT_ASSERT(NSchemeShard::ParseTableSchemeSnapshotField(data, description));
        const auto rawSize = description.ByteSizeLong();
        Cerr << "Full coverage snapshot bytes: raw=" << rawSize << " stored=" << data.size() << Endl;
        UNIT_ASSERT(rawSize * 3 > (1u << 20));
        UNIT_ASSERT(data.size() < rawSize / 10);
        UNIT_ASSERT(!NSchemeShard::ParseTableSchemeSnapshotField(data.substr(0, data.size() - 1), description));

        // Without a persisted snapshot the export could no longer read this schema.
        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        copy.RebootAndResume();
        test.WaitForExport(exportId);
        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 8);
        for (const auto& index : scheme.indexes()) {
            UNIT_ASSERT_VALUES_EQUAL(index.data_columns_size(), 198);
        }
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ExportSkipsAllSnapshotsOverRedoBudget, IsFs) {
        NSchemeShard::TSchemeShard* schemeShard = nullptr;
        TExportEnv test(IsFs, [&](const TActorId& tablet, TTabletStorageInfo* info) {
            schemeShard = static_cast<NSchemeShard::TSchemeShard*>(CreateFlatTxSchemeShard(tablet, info));
            return schemeShard;
        });
        // The copies fit in 1 MiB, but even compressed snapshots of these long column names do not.
        const TVector<TString> extraTables = {"T2", "T3", "T4", "T5", "T6", "T7", "T8"};
        test.CreateWideIndexedTable("Table", 1, EWideTableFeature::RandomColumnNames);
        for (const auto& name : extraTables) {
            test.CreateWideIndexedTable(name, 1, EWideTableFeature::RandomColumnNames);
        }
        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", extraTables);
        copy.WaitForProposal();
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        maxCommitRedoMB.Reset(2, 1, 4096);
        copy.WaitForCopy();
        maxCommitRedoMB = initialMaxCommitRedoMB;

        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(schemeShard->TableSchemeSnapshots.empty());
        copy.RebootAndResume();
        test.WaitForExport(exportId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme().indexes_size(), 1);
        for (const auto& name : extraTables) {
            UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme("scheme.pb", name).indexes_size(), 1);
        }
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ExportRejectsCopyOverRedoBudget, IsFs) {
        NSchemeShard::TSchemeShard* schemeShard = nullptr;
        TExportEnv test(IsFs, [&](const TActorId& tablet, TTabletStorageInfo* info) {
            schemeShard = static_cast<NSchemeShard::TSchemeShard*>(CreateFlatTxSchemeShard(tablet, info));
            return schemeShard;
        });
        test.CreateWideIndexedTable("Table", 1, EWideTableFeature::Sequence);
        test.CreateWideIndexedTable("Other", 1, EWideTableFeature::Sequence);

        const auto sequenceCount = schemeShard->TabletCounters->Simple()[NSchemeShard::COUNTER_SEQUENCE_COUNT].Get();
        UNIT_ASSERT_VALUES_EQUAL(sequenceCount, 2);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Other"});
        copy.WaitForProposal();

        // An effective zero-byte budget rejects the copies even without snapshots.
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        maxCommitRedoMB.Reset(1, 1, 4096);
        copy.ReleaseProposal();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "commit redo size");
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard->TabletCounters->Simple()[NSchemeShard::COUNTER_SEQUENCE_COUNT].Get(), sequenceCount);
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        maxCommitRedoMB = initialMaxCommitRedoMB;
        test.Forget(exportId);
        UNIT_ASSERT_VALUES_EQUAL(schemeShard->TabletCounters->Simple()[NSchemeShard::COUNTER_SEQUENCE_COUNT].Get(), sequenceCount);
    }

    Y_UNIT_TEST_QUAD(LiveSchemeFallbackRejectsChangedColumns, IsFs, DropColumn) {
        TExportEnv test(IsFs);
        test.CreateTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);

        TestAlterTable(test.Runtime, ++test.TxId, "/MyRoot", DropColumn ? R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )" : R"(
            Name: "Table"
            Columns { Name: "extra" Type: "Utf8" }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        copy.RebootAndResume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "does not match the copied table layout");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST(LiveSchemeFallbackRejectsChangedColumnTableColumns) {
        TExportEnv test(false);
        test.CreateColumnTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);

        TestAlterColumnTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Table"
            AlterSchema { AddColumns { Name: "extra" Type: "Utf8" } }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        copy.Resume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "does not match the copied table layout");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST(ExportRejectsColumnStoreTable) {
        TExportEnv test(false);
        test.Runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);
        TestCreateOlapStore(test.Runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Store"
            ColumnShardCount: 1
            SchemaPresets {
                Name: "default"
                Schema {
                    Columns { Name: "key" Type: "Uint32" NotNull: true }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: "key"
                }
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestCreateColumnTable(test.Runtime, ++test.TxId, "/MyRoot/Store", R"(
            Name: "Table"
            ColumnShardCount: 1
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        const ui64 exportId = test.Export("", {}, "Store/Table");
        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Backup requires a standalone column table");
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(!test.HasFile("scheme.pb"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ExportRejectsSingleBackupOverRedoBudget, IsFs) {
        TExportEnv test(IsFs);
        test.CreateWideIndexedTable("Table", 20, EWideTableFeature::FullCoverage);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForProposal();

        // Even compact descriptions of these covering indexes exceed the effective 1 MiB limit.
        TControlWrapper maxCommitRedoMB;
        TControlBoard::RegisterSharedControl(maxCommitRedoMB, test.Runtime.GetAppData().Icb->TabletControls.MaxCommitRedoMB);
        const auto initialMaxCommitRedoMB = ui64(maxCommitRedoMB);
        maxCommitRedoMB.Reset(2, 1, 4096);
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);

        copy.Resume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "commit redo size");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        maxCommitRedoMB = initialMaxCommitRedoMB;
        test.Forget(exportId);
        const ui64 retryId = test.Export();
        test.WaitForExport(retryId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme().indexes_size(), 20);

        test.Forget(retryId);
    }

    Y_UNIT_TEST(OrphanTableSchemeSnapshotIsRemovedAfterReboot) {
        TExportEnv test(false);
        LocalMiniKQL(test.Runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '(
                    '('OwnerPathId (Uint64 '%lu))
                    '('LocalPathId (Uint64 '999999))
                ))
                (let description '('TableDescription (String '"")))
                (let topics '('ChangefeedUnderlyingTopics (String '"")))
                (return (AsList (UpdateRow 'TableSchemeSnapshots key '(description topics))))
            )
        )", TTestTxConfig::SchemeShard));
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);
        test.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
    }

    Y_UNIT_TEST_QUAD(AlterSourceAfterCopy, IsFs, Reboot) {
        SchemeMatchesDataSnapshot(IsFs, Reboot, ETableKind::Row, ESourceChange::AddColumn);
    }

    Y_UNIT_TEST_TWIN(DroppedSourceColumnRestoresAfterReboot, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        TestCreateTable(test.Runtime, ++test.TxId, "/MyRoot", TExportEnv::RowTableDescription());
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        const TVector<std::pair<ui32, TString>> expectedRows = {
            {1, "before-one"},
            {7, "before-seven"},
            {42, "before-forty-two"},
        };
        for (const auto& [key, value] : expectedRows) {
            WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Table", 0, key, value);
        }

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy(ESnapshotCapture::Enabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

        TestAlterTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            Name: "Table"
            DropColumns { Name: "value" }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        const auto source = DescribePath(test.Runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(source.GetPathDescription().GetTable().ColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(source.GetPathDescription().GetTable().GetColumns(0).GetName(), "key");

        copy.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);
        copy.Resume();
        test.WaitForExport(exportId);

        TestDescribeResult(DescribePath(test.Runtime, "/MyRoot/Restored"), {NLs::PathNotExist});
        test.ImportWithSchemeShardReboot();
        const auto restored = DescribePath(test.Runtime, "/MyRoot/Restored", true);
        const auto& table = restored.GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetName(), "key");
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetType(), "Uint32");
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(1).GetName(), "value");
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(1).GetType(), "Utf8");

        const auto& partitions = restored.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        const auto data = ReadTable(test.Runtime, partitions.Get(0).GetDatashardId(), table.GetName(), {"key"}, {"key", "value"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), expectedRows.size());
        for (ui32 i = 0; i < expectedRows.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), expectedRows[i].first);
            UNIT_ASSERT_VALUES_EQUAL(TString(rows[i]["value"]), expectedRows[i].second);
        }

        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(DropSourceAfterCopy, IsFs, Reboot) {
        SchemeMatchesDataSnapshot(IsFs, Reboot, ETableKind::Row, ESourceChange::DropTable);
    }

    Y_UNIT_TEST_TWIN(AlterColumnSourceAfterCopy, Reboot) {
        SchemeMatchesDataSnapshot(false, Reboot, ETableKind::Column, ESourceChange::AddColumn);
    }

    Y_UNIT_TEST_TWIN(DropColumnSourceAfterCopy, Reboot) {
        SchemeMatchesDataSnapshot(false, Reboot, ETableKind::Column, ESourceChange::DropTable);
    }

    Y_UNIT_TEST_TWIN(SchemeAttributesUseTableSchemeSnapshot, IsFs) {
        SchemeAttributeAfterVersionSwitch(IsFs, ESchemeShardVersionSwitch::None, "before");
    }

    Y_UNIT_TEST_TWIN(UpgradeBeforeBackupUsesLiveScheme, IsFs) {
        SchemeAttributeAfterVersionSwitch(IsFs, ESchemeShardVersionSwitch::Upgrade, "after");
    }

    Y_UNIT_TEST_TWIN(DowngradeBeforeBackupIgnoresTableSchemeSnapshot, IsFs) {
        SchemeAttributeAfterVersionSwitch(IsFs, ESchemeShardVersionSwitch::Downgrade, "after");
    }

    Y_UNIT_TEST_TWIN(InvalidTableSchemeSnapshotCancelsWholeExport, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();
        test.CreateKeyTable("Other");

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Other"});
        copy.WaitForCopy();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);

        const auto pathId = test.TableCopyPathId(exportId);

        // A valid protobuf without a table must fail preparation after recovery
        UpdateTableSchemeSnapshot(test, pathId, "TableDescription", "");
        copy.RebootAndResume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "snapshot");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        test.Reboot();
        test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(IncompleteRowTableSchemeSnapshotCancelsExport, IsFs) {
        IncompleteTableSchemeSnapshotCancelsExport(IsFs, ETableKind::Row);
    }

    Y_UNIT_TEST(IncompleteColumnTableSchemeSnapshotCancelsExport) {
        IncompleteTableSchemeSnapshotCancelsExport(false, ETableKind::Column);
    }

    Y_UNIT_TEST_TWIN(DuplicateRowTableSnapshotColumnCancelsExport, IsFs) {
        ExportWithMutatedColumnLayout(IsFs, ETableKind::Row, EColumnLayoutMutation::Duplicate);
    }

    Y_UNIT_TEST(DuplicateColumnTableSnapshotColumnCancelsExport) {
        ExportWithMutatedColumnLayout(false, ETableKind::Column, EColumnLayoutMutation::Duplicate);
    }

    Y_UNIT_TEST_TWIN(ReorderedRowTableSnapshotColumnsExport, IsFs) {
        ExportWithMutatedColumnLayout(IsFs, ETableKind::Row, EColumnLayoutMutation::Reorder);
    }

    Y_UNIT_TEST(ReorderedColumnTableSnapshotColumnsExport) {
        ExportWithMutatedColumnLayout(false, ETableKind::Column, EColumnLayoutMutation::Reorder);
    }

    Y_UNIT_TEST_QUAD(CorruptTableSchemeSnapshotCancelsOnlyItsExport, IsFs, CorruptTopics) {
        std::vector<std::string> auditLines;
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, {}, &auditLines);
        // Operation timestamps are persisted with second precision.
        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        test.CreateTable();
        if (CorruptTopics) {
            test.CreateChangefeed();
        }

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();

        const auto pathId = test.TableCopyPathId(exportId);
        CorruptTableSchemeSnapshot(test, pathId, CorruptTopics);
        copy.RebootAndResume();
        test.Env.TestWaitNotification(test.Runtime, exportId);

        const TString error = CorruptTopics ? "changefeed topics" : "table scheme snapshot";
        auto checkCancelled = [&] {
            const auto entry = test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT(entry.HasEndTime());
            UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
            UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), error);
            UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);
            CheckCancelledExportAudit(test, auditLines, entry);
        };

        checkCancelled();
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        test.Reboot();
        checkCancelled();

        const ui64 healthyExportId = test.Export();
        test.WaitForExport(healthyExportId, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");

        TestForgetExport(test.Runtime, ++test.TxId, "/MyRoot", healthyExportId);
        test.Env.TestWaitNotification(test.Runtime, healthyExportId);
        test.GetExportEntry(healthyExportId, Ydb::StatusIds::NOT_FOUND);
        checkCancelled();

        test.Forget(exportId);
    }

    Y_UNIT_TEST_OCTET(CorruptSnapshotCancelsActiveBackupsAcrossRestarts, IsFs, CorruptIndex, Semantic) {
        TExportEnv test(IsFs);
        test.CreateIndexedTable();

        TDelayedDataUpload upload(test);
        test.ConfigureBackupConcurrency(2);

        TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("include_index_data: true");
        copy.WaitForCopy();

        const TString root = test.TableCopyPath(exportId);
        const TString brokenPath = CorruptIndex ? root + "/index/indexImplTable" : root;
        const auto pathId = DescribePrivatePath(test.Runtime, brokenPath).GetPathId();

        copy.Resume();
        test.Runtime.WaitFor("both copied tables uploading", [&] {
            return GetObjectKeys(upload.Requests).size() == 2;
        });
        if (Semantic) {
            auto snapshot = ReadTableSchemeSnapshot(test, pathId);
            snapshot.MutableTable()->SetKeyColumnIds(0, Max<ui32>());
            UpdateTableSchemeSnapshot(test, pathId, "TableDescription", snapshot.SerializeAsString());
        } else {
            CorruptTableSchemeSnapshot(test, pathId);
        }

        for (ui32 restart = 0; restart < 2; ++restart) {
            cancellations.clear();
            test.Reboot();
            test.Runtime.WaitFor("both backup cancellations after recovery", [&] {
                return GetCancellationTargets(cancellations).size() == 2;
            });

            const auto result = test.GetExportEntry(exportId);
            UNIT_ASSERT_VALUES_EQUAL(result.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
            UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);
            UNIT_ASSERT(!test.HasExportCompletionMarker());
        }

        cancellations.Stop().Unblock();
        upload.Requests.clear();
        upload.Requests.Stop();
        const auto result = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "table scheme snapshot");
        if (Semantic) {
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "invalid primary key column IDs");
        }
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(InvalidIndexTypeInSnapshotCancelsExport, IsFs, IncludeIndexData) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::IndexType, IncludeIndexData);
    }

    Y_UNIT_TEST_TWIN(InvalidTableKeyIdsInSnapshotCancelExport, IsFs) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::TableKeyIds);
    }

    Y_UNIT_TEST_TWIN(InvalidIndexKeyIdsInSnapshotCancelExport, IsFs) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::IndexKeyIds);
    }

    Y_UNIT_TEST_TWIN(IndexKeyBuildInProgressInSnapshotCancelsExport, IsFs) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::IndexKeyBuildInProgress);
    }

    Y_UNIT_TEST_TWIN(MalformedTableAclInSnapshotCancelsExport, IsFs) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::TableAcl);
    }

    Y_UNIT_TEST_TWIN(MissingSequenceInSnapshotCancelsExport, IsFs) {
        MalformedTableSchemeSnapshotCancelsExport(IsFs, ESnapshotMutation::Sequence);
    }

    Y_UNIT_TEST_QUAD(MalformedChangefeedTopicAclInSnapshotCancelsExport, IsFs, Effective) {
        TExportEnv test(IsFs);
        test.CreateTable();
        test.CreateChangefeed();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();
        const auto pathId = test.TableCopyPathId(exportId);

        NKikimrSchemeOp::TChangefeedUnderlyingTopics topics;
        UNIT_ASSERT(NSchemeShard::ParseTableSchemeSnapshotField(ReadTableSchemeSnapshotField(test, pathId, "ChangefeedUnderlyingTopics"), topics));
        UNIT_ASSERT_VALUES_EQUAL(topics.ChangefeedUnderlyingTopicsSize(), 1);
        auto& self = *topics.MutableChangefeedUnderlyingTopics(0)->MutableSelf();
        if (Effective) {
            self.SetEffectiveACL("!");
        } else {
            self.SetACL("!");
        }
        UpdateTableSchemeSnapshot(test, pathId, "ChangefeedUnderlyingTopics", topics.SerializeAsString());
        copy.RebootAndResume();

        const auto result = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "malformed changefeed topic ACL");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(BackupAcceptanceRepliesLostBeforeRestart, IsFs, BackupFinished) {
        TExportEnv test(IsFs);
        test.CreateIndexedTable();

        const auto expectedRows = test.ReadRows("/MyRoot/Table");
        const auto expectedIndex = test.ReadRows("/MyRoot/Table/index/indexImplTable");

        TBackupReplies backups(test);
        TDelayedDataUpload upload(test);
        test.ConfigureBackupConcurrency(2);

        const ui64 exportId = test.Export("include_index_data: true");
        test.Runtime.WaitFor("both accepted backups uploading without acceptance replies", [&] {
            return GetObjectKeys(upload.Requests).size() == 2 && backups.Replies.size() == 2;
        });
        UNIT_ASSERT_VALUES_EQUAL(backups.TxIds.size(), 2);
        backups.CheckAccepted();
        backups.CheckSavedTxIds(exportId);
        if (BackupFinished) {
            upload.Requests.Stop().Unblock();

            for (const auto txId : backups.TxIds) {
                test.Env.TestWaitNotification(test.Runtime, txId);
            }
            backups.CheckSavedTxIds(exportId);
            UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
            UNIT_ASSERT(!test.HasExportCompletionMarker());
        }

        backups.DiscardReplies();

        for (ui32 restart = 0; restart < 2; ++restart) {
            test.Reboot();
            if (BackupFinished) {
                test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);
                continue;
            }

            backups.CheckSavedTxIds(exportId);
            UNIT_ASSERT(!test.HasExportCompletionMarker());
        }

        if (!BackupFinished) {
            upload.Requests.Stop().Unblock();
        }

        test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);
        if (!IsFs) {
            UNIT_ASSERT(test.S3.GetData().contains("/backup/export_complete.json"));
            UNIT_ASSERT(test.HasExportCompletionMarker());
        }

        test.ImportWithSchemeShardReboot();
        UNIT_ASSERT_VALUES_EQUAL(test.ReadRows("/MyRoot/Restored"), expectedRows);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadRows("/MyRoot/Restored/index/indexImplTable"), expectedIndex);

        test.Forget(exportId);
    }

    static void CheckActiveBackupWithLostReplyAfterRestart(bool isFs, bool cancel, bool planned, bool keepCopyTxId) {
        TExportEnv test(isFs);
        test.CreateTable();
        TDelayedCopy copy(test);
        TBackupReplies backups(test);
        TDelayedDataUpload upload(test);
        TBlockEvents<TEvDataShard::TEvProposeTransaction> tasks(test.Runtime, [&](const auto& ev) {
            return !planned && backups.TxIds.contains(ev->Get()->Record.GetTxId());
        });

        const ui64 exportId = test.Export();
        copy.WaitForCopy(keepCopyTxId ? ESnapshotCapture::Enabled : ESnapshotCapture::Disabled);
        copy.Resume();
        test.Runtime.WaitFor("accepted active backup without reply", [&] {
            return backups.Replies.size() == 1 && (planned ? !upload.Requests.empty() : !tasks.empty());
        });
        backups.CheckAccepted();
        const ui64 backupTxId = backups.Replies.front()->Get()->Record.GetTxId();
        backups.CheckSavedTxIds(exportId);
        if (planned) {
            WaitForBackupPlanWithoutSettings(test, exportId, backupTxId);
        }

        TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
        const bool waitForDependency = planned || keepCopyTxId;
        if (cancel && !waitForDependency) {
            TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
            test.Runtime.WaitFor("original backup cancellation", [&] {
                return GetCancellationTargets(cancellations).contains(backupTxId);
            }, TDuration::Seconds(10));
            cancellations.clear();
        }

        EmulateLegacyExportWithLostBackupReply(test, exportId, keepCopyTxId);
        backups.DiscardReplies();
        tasks.clear();

        bool subscribedToBackup = false;
        auto subscriptions = test.Runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletion>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == backupTxId) {
                subscribedToBackup = true;
            }
        });
        TBackupReplies retriedBackups(test, false);
        bool requestedRetry = false;
        auto retryAllocations = test.Runtime.AddObserver<TEvTxAllocatorClient::TEvAllocate>([&](const auto& ev) {
            if (ev->Cookie == exportId) {
                requestedRetry = true;
            }
        });
        test.Reboot();
        if (waitForDependency) {
            test.Runtime.WaitFor("legacy backup dependency or cancellation", [&] {
                return subscribedToBackup || ReadExportItemState(test, exportId, 0) == NSchemeShard::TExportInfo::EState::Cancelled;
            }, TDuration::Seconds(10));
            UNIT_ASSERT(subscribedToBackup);
            UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0}));
            UNIT_ASSERT(cancellations.empty());
            UNIT_ASSERT(!requestedRetry);
            UNIT_ASSERT(retriedBackups.TxIds.empty());
            UNIT_ASSERT(!test.HasExportCompletionMarker());
            if (cancel) {
                TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
                test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
                UNIT_ASSERT(cancellations.empty());
            }
        } else {
            test.Runtime.WaitFor("legacy active backup recovered or export cancelled", [&] {
                return ReadExportBackupTxIds(test, exportId).front() != 0
                    || ReadExportItemState(test, exportId, 0) == NSchemeShard::TExportInfo::EState::Cancelled;
            }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{backupTxId}));

            if (cancel) {
                test.Runtime.WaitFor("recovered legacy backup cancellation", [&] {
                    return GetCancellationTargets(cancellations).contains(backupTxId);
                }, TDuration::Seconds(10));
                UNIT_ASSERT_VALUES_EQUAL(GetCancellationTargets(cancellations).size(), 1);
                cancellations.Stop().Unblock();
            } else {
                UNIT_ASSERT(cancellations.empty());
            }
        }
        tasks.Stop().Unblock();
        upload.Requests.Stop().Unblock();
        test.WaitForExport(exportId, cancel ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS);
        if (waitForDependency && !cancel) {
            UNIT_ASSERT_VALUES_EQUAL(retriedBackups.TxIds.size(), 1);
            UNIT_ASSERT(!retriedBackups.TxIds.contains(backupTxId));
        }
        if (!cancel) {
            UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
        }
        test.Env.TestWaitNotification(test.Runtime, backupTxId);
        if (waitForDependency && cancel) {
            test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT(!requestedRetry);
            UNIT_ASSERT(retriedBackups.TxIds.empty());
            UNIT_ASSERT(cancellations.empty());
        }
        test.Forget(exportId);
    }

    Y_UNIT_TEST_OCTET(LegacyActiveBackupWithLostReplyAfterRestart, IsFs, Cancel, Planned) {
        CheckActiveBackupWithLostReplyAfterRestart(IsFs, Cancel, Planned, false);
    }

    Y_UNIT_TEST_OCTET(ActiveBackupWithLostReplyAfterDowngrade, IsFs, Cancel, Planned) {
        CheckActiveBackupWithLostReplyAfterRestart(IsFs, Cancel, Planned, true);
    }

    Y_UNIT_TEST_QUAD(ReplacedLegacyCopyAfterBackupDependencyCancelsExport, IsFs, Restart) {
        TExportEnv test(IsFs);
        test.CreateTable();
        TDelayedCopy copy(test);
        TBackupReplies backups(test);
        TDelayedDataUpload upload(test);

        const ui64 exportId = test.Export();
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        copy.Resume();
        test.Runtime.WaitFor("backup uploading without an acceptance reply", [&] {
            return backups.Replies.size() == 1 && !upload.Requests.empty();
        });
        backups.CheckAccepted();
        const ui64 backupTxId = backups.Replies.front()->Get()->Record.GetTxId();
        WaitForBackupPlanWithoutSettings(test, exportId, backupTxId);
        EmulateLegacyExportWithLostBackupReply(test, exportId);
        backups.DiscardReplies();

        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> dependencies(test.Runtime, [backupTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == backupTxId;
        });
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(test.Runtime, [exportId](const auto& ev) {
            return ev->Cookie == exportId;
        });
        TBackupReplies retriedBackups(test, false);
        test.Reboot();
        test.Runtime.WaitFor("waiting for the original backup", [&] { return !dependencies.empty(); });
        dependencies.Stop().Unblock();

        upload.Requests.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, backupTxId);
        test.Runtime.WaitFor("new backup allocation", [&] { return !allocations.empty(); });
        const auto pendingEntry = test.GetExportEntry(exportId);
        UNIT_ASSERT_VALUES_EQUAL(pendingEntry.ItemsProgressSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pendingEntry.GetItemsProgress(0).parts_completed(), 0);
        ReplaceExportCopy(test, exportId);
        if (Restart) {
            allocations.clear();
            allocations.Stop();
            test.Reboot();
        } else {
            allocations.Stop().Unblock();
        }

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Export table copy changed");
        UNIT_ASSERT(retriedBackups.TxIds.empty());
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(PendingPlainBackupsResumeAfterRestart, IsFs) {
        ResumePendingBackupsAfterRestart(IsFs, ERecoveryBackupMode::Plain);
    }

    Y_UNIT_TEST_TWIN(PendingCompressedBackupsResumeAfterRestart, IsFs) {
        ResumePendingBackupsAfterRestart(IsFs, ERecoveryBackupMode::Compressed);
    }

    Y_UNIT_TEST_TWIN(PendingEncryptedBackupsResumeAfterRestart, IsFs) {
        ResumePendingBackupsAfterRestart(IsFs, ERecoveryBackupMode::Encrypted);
    }

    Y_UNIT_TEST_TWIN(PendingChecksumBackupsResumeAfterRestart, IsFs) {
        ResumePendingBackupsAfterRestart(IsFs, ERecoveryBackupMode::Checksum);
    }

    Y_UNIT_TEST_QUAD(CorruptSnapshotCancelsAcceptedBackupsAcrossRestarts, IsFs, LoseAcceptanceReplies) {
        std::vector<std::string> auditLines;
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, {}, &auditLines);
        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        test.CreateIndexedTable();

        TBackupReplies backups(test, LoseAcceptanceReplies);
        TDelayedDataUpload upload(test);
        test.ConfigureBackupConcurrency(2);
        // Hold the response after the real cancel handler has persisted cancellation.
        TBlockEvents<TEvSchemeShard::TEvCancelTxResult> acknowledgements(test.Runtime);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("include_index_data: true");
        copy.WaitForCopy();

        const TString root = test.TableCopyPath(exportId);
        const auto pathId = DescribePrivatePath(test.Runtime, root + "/index/indexImplTable").GetPathId();
        copy.Resume();
        test.Runtime.WaitFor("both backups active before damaging the snapshot", [&] {
            return GetObjectKeys(upload.Requests).size() == 2 && (!LoseAcceptanceReplies || backups.Replies.size() == 2);
        });
        UNIT_ASSERT_VALUES_EQUAL(backups.TxIds.size(), 2);
        if (LoseAcceptanceReplies) {
            backups.CheckAccepted();
            backups.CheckSavedTxIds(exportId);
        }

        backups.DiscardReplies();
        CorruptTableSchemeSnapshot(test, pathId);

        for (ui32 restart = 0; restart < 2; ++restart) {
            acknowledgements.clear();
            test.Reboot();
            test.Runtime.WaitFor("both cancellation acknowledgements after recovery", [&] {
                return GetCancellationTargets(acknowledgements).size() == 2;
            });

            for (const auto& ack : acknowledgements) {
                UNIT_ASSERT(backups.TxIds.contains(ack->Get()->Record.GetTargetTxId()));
                if (!restart) {
                    UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
                }
            }
            backups.CheckSavedTxIds(exportId);

            const auto result = test.GetExportEntry(exportId);
            UNIT_ASSERT_VALUES_EQUAL(result.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
            UNIT_ASSERT(!test.HasExportCompletionMarker());
            test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            UNIT_ASSERT_VALUES_EQUAL(FindExportAuditRecords(auditLines, exportId, "START").size(), 1);
            UNIT_ASSERT(FindExportAuditRecords(auditLines, exportId, "END").empty());

            if (!restart) {
                RebootTableShards(test, root);
                RebootTableShards(test, root + "/index/indexImplTable");
            }
        }

        acknowledgements.Unblock(1);
        test.Runtime.WaitFor("one backup cancellation acknowledged", [&] {
            using EState = NSchemeShard::TExportInfo::EState;
            return ReadExportItemState(test, exportId, 0) == EState::Cancelled || ReadExportItemState(test, exportId, 1) == EState::Cancelled;
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(test.GetExportEntry(exportId).GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(FindExportAuditRecords(auditLines, exportId, "END").empty());

        acknowledgements.Stop().Unblock();
        upload.Requests.clear();
        upload.Requests.Stop();
        test.Env.TestWaitNotification(test.Runtime, exportId);

        for (const auto txId : backups.TxIds) {
            test.Env.TestWaitNotification(test.Runtime, txId);
        }
        auto checkCancelled = [&] {
            const auto result = test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "table scheme snapshot");
            UNIT_ASSERT(!test.HasExportCompletionMarker());
            UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);
            CheckCancelledExportAudit(test, auditLines, result);
        };

        checkCancelled();
        test.Reboot();
        checkCancelled();

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(CorruptColumnTableSnapshotCancelsExport, ActiveBackup) {
        TExportEnv test(false);
        test.CreateColumnTable();

        TDelayedDataUpload upload(test);

        TBlockEvents<TEvSchemeShard::TEvCancelTxResult> acknowledgements(test.Runtime);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();

        const auto pathId = test.TableCopyPathId(exportId);
        if (ActiveBackup) {
            copy.Resume();
            test.Runtime.WaitFor("column table data upload", [&] { return !upload.Requests.empty(); });
        }
        CorruptTableSchemeSnapshot(test, pathId);

        if (ActiveBackup) {
            for (ui32 restart = 0; restart < 2; ++restart) {
                acknowledgements.clear();
                test.Reboot();
                test.Runtime.WaitFor("column table backup cancellation", [&] { return !acknowledgements.empty(); });

                const auto result = test.GetExportEntry(exportId);
                UNIT_ASSERT_VALUES_EQUAL(result.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
            }
        } else {
            copy.RebootAndResume();
        }

        acknowledgements.Stop().Unblock();
        upload.Requests.clear();
        upload.Requests.Stop();
        const auto result = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues(0).message(), "table scheme snapshot");
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

        test.Reboot();
        test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);

        test.Forget(exportId);
        const ui64 healthyExportId = test.Export();
        test.WaitForExport(healthyExportId, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(test.HasExportCompletionMarker());
        UNIT_ASSERT(!test.ReadFile("data_00.csv").empty());

        test.Forget(healthyExportId);
    }

    Y_UNIT_TEST(CorruptSnapshotDoesNotCancelExportAwaitingOperationMarker) {
        TExportEnv test(false);
        test.CreateIndexedTable();

        const auto expectedIndex = test.ReadRows("/MyRoot/Table/index/indexImplTable");

        TBlockEvents<NSchemeShard::TEvPrivate::TEvExportCompletionUploadResult> markerReplies(test.Runtime,
            [](const auto& ev) { return ev->Get()->ItemIdx == Max<ui32>(); });

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("include_index_data: true");
        copy.WaitForCopy();

        const auto pathId = test.TableCopyPathId(exportId);
        copy.Resume();
        test.Runtime.WaitFor("operation completion marker uploaded", [&] { return !markerReplies.empty(); });
        UNIT_ASSERT(test.HasExportCompletionMarker());
        UNIT_ASSERT_VALUES_EQUAL(ReadExportItemState(test, exportId, 0), NSchemeShard::TExportInfo::EState::Done);
        UNIT_ASSERT_VALUES_EQUAL(ReadExportItemState(test, exportId, 1), NSchemeShard::TExportInfo::EState::Done);
        CorruptTableSchemeSnapshot(test, pathId);

        markerReplies.clear();
        markerReplies.Stop();

        for (ui32 restart = 0; restart < 2; ++restart) {
            test.Reboot();
            test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);
        }

        test.ImportWithSchemeShardReboot();
        UNIT_ASSERT_VALUES_EQUAL(test.ReadRows("/MyRoot/Restored/index/indexImplTable"), expectedIndex);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(YtExportWhileChangefeedIsDropping, UploadSucceeds) {
        TYtExportToS3MockFactory ytExportFactory;
        TExportEnv test(false);
        ytExportFactory.Endpoint = Sprintf("localhost:%u", test.Port);
        test.Runtime.GetAppData().DataShardExportFactory = &ytExportFactory;
        test.CreateTable();
        test.CreateChangefeed();

        TDelayedCopy copy(test);
        const ui64 exportId = ++test.TxId;
        TestExport(test.Runtime, exportId, "/MyRoot", R"(
            ExportToYtSettings {
                items { source_path: "/MyRoot/Table" destination_path: "//backup" }
            }
        )");
        copy.WaitForCopy();

        const ui64 dropTxId = ++test.TxId;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> dropPlan(test.Runtime, [dropTxId](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransactions(), [dropTxId](const auto& tx) {
                return tx.GetTxId() == dropTxId;
            });
        });
        TestDropCdcStream(test.Runtime, dropTxId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "feed"
        )");
        test.Runtime.WaitFor("changefeed drop plan", [&] { return !dropPlan.empty(); }, TDuration::Seconds(10));

        const auto source = DescribePath(test.Runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(source.GetPathDescription().GetTable().CdcStreamsSize(), 1);
        const auto topic = DescribePrivatePath(test.Runtime, "/MyRoot/Table/feed/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetStatus(), NKikimrScheme::StatusPathDoesNotExist);

        using namespace NKikimr::NWrappers::NExternalStorage;
        auto uploadFailures = test.Runtime.AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            const TString key(ev->Get()->Request.GetKey());
            if (UploadSucceeds || !key.EndsWith("/data_00.csv")) {
                return;
            }
            Aws::Client::AWSError<Aws::S3::S3Errors> error(
                Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "YT storage access denied", false);
            error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
            test.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvPutObjectResponse(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
            ev.Reset();
        });

        bool backupProposed = false;
        auto releaseDrop = test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.TransactionSize() == 1 && record.GetTransaction(0).GetBackup().HasYTSettings()) {
                const auto& backup = record.GetTransaction(0).GetBackup();
                const auto& table = backup.GetTable().GetTable();
                UNIT_ASSERT_VALUES_EQUAL(table.CdcStreamsSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(table.GetCdcStreams(0).GetName(), "feed");
                UNIT_ASSERT_VALUES_EQUAL(backup.ChangefeedUnderlyingTopicsSize(), 0);
                backupProposed = true;
                // Metadata capture has finished; let the coordinator schedule the backup.
                dropPlan.Stop().Unblock();
            }
        });
        copy.Resume();

        const auto entry = test.WaitForExport(exportId, UploadSucceeds ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(entry.HasEndTime());
        if (UploadSucceeds) {
            UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);
            UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
            UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "YT storage access denied");
            UNIT_ASSERT(!test.HasFile("data_00.csv"));
        }
        UNIT_ASSERT(backupProposed);

        dropPlan.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, dropTxId);
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(LegacyExportRejectsDroppingChangefeedTopic, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();
        test.CreateChangefeed();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);

        const ui64 dropTxId = ++test.TxId;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> dropPlan(test.Runtime, [dropTxId](const auto& ev) {
            return AnyOf(ev->Get()->Record.GetTransactions(), [dropTxId](const auto& tx) {
                return tx.GetTxId() == dropTxId;
            });
        });
        TestDropCdcStream(test.Runtime, dropTxId, "/MyRoot", R"(
            TableName: "Table"
            StreamName: "feed"
        )");
        test.Runtime.WaitFor("changefeed drop plan", [&] { return !dropPlan.empty(); }, TDuration::Seconds(10));

        const auto source = DescribePath(test.Runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(source.GetPathDescription().GetTable().CdcStreamsSize(), 1);
        const auto topic = DescribePrivatePath(test.Runtime, "/MyRoot/Table/feed/streamImpl");
        UNIT_ASSERT_VALUES_EQUAL(topic.GetStatus(), NKikimrScheme::StatusPathDoesNotExist);

        copy.Resume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "failed to describe changefeed topic");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        dropPlan.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, dropTxId);
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(MissingChangefeedTopicsCancelsWholeExport, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();
        test.CreateChangefeed();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 1);

        const auto pathId = test.TableCopyPathId(exportId);

        // Keep the captured CDC stream, but remove its underlying topic from the snapshot.
        UpdateTableSchemeSnapshot(test, pathId, "ChangefeedUnderlyingTopics", "");
        copy.RebootAndResume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "changefeed topics");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        test.Reboot();
        test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(SwappedChangefeedTopicsCancelExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::Swap);
    }

    Y_UNIT_TEST_TWIN(DuplicateChangefeedTopicsCancelExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::Duplicate);
    }

    Y_UNIT_TEST_TWIN(DuplicateChangefeedTopicIdentityCancelsExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::DuplicateIdentity);
    }

    Y_UNIT_TEST_TWIN(EmptyChangefeedTopicCancelsExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::Empty);
    }

    Y_UNIT_TEST_TWIN(MissingChangefeedTopicDescriptionCancelsExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::MissingDescription);
    }

    Y_UNIT_TEST_TWIN(WrongChangefeedTopicParentCancelsExport, IsFs) {
        InvalidChangefeedTopicsCancelExport(IsFs, EChangefeedTopicMutation::WrongParent);
    }

    Y_UNIT_TEST_TWIN(DroppedSourceBeforeCaptureCancelsExport, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForProposal();

        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        copy.ReleaseProposal();
        test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(!test.HasFile("scheme.pb"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(RecreatedSourceBeforeCaptureCancelsExport, IsFs) {
        std::vector<std::string> auditLines;
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, {}, &auditLines);
        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        test.CreateTable();
        const auto originalId = DescribePath(test.Runtime, "/MyRoot/Table").GetPathId();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForProposal();

        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        TestCreateTable(test.Runtime, ++test.TxId, "/MyRoot", TExportEnv::RowTableDescription());
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        UNIT_ASSERT_VALUES_UNEQUAL(DescribePath(test.Runtime, "/MyRoot/Table").GetPathId(), originalId);

        copy.ReleaseProposal();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "source table path changed");
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        CheckCancelledExportAudit(test, auditLines, entry);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ReplacedCopyBeforeBackupPreparationCancelsExport, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(test.Runtime, [exportId](const auto& ev) {
            return ev->Cookie == exportId;
        });
        copy.Resume();
        test.Runtime.WaitFor("backup allocation", [&] { return !allocations.empty(); });
        ReplaceExportCopy(test, exportId);

        allocations.clear();
        allocations.Stop();
        test.Reboot();
        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Export table copy changed");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ReplacedCopyBeforeBackupAcceptanceCancelsExport, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> backups(test.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).HasBackup();
        });
        const ui64 exportId = test.Export();
        test.Runtime.WaitFor("backup proposal", [&] { return !backups.empty(); });
        ReplaceExportCopy(test, exportId);

        backups.Stop().Unblock();
        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Export table copy changed");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(LostCopyAcceptanceDoesNotRecopyAfterRestart, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        const ui64 copyTxId = copy.WaitForProposal();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> acceptance(test.Runtime, [copyTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == copyTxId;
        });
        copy.ReleaseProposal();
        test.Env.TestWaitNotification(test.Runtime, copyTxId);
        UNIT_ASSERT_VALUES_EQUAL(acceptance.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(acceptance.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        acceptance.clear();
        acceptance.Stop();

        TestDropTable(test.Runtime, ++test.TxId, Sprintf("/MyRoot/export-%lu", exportId), "0");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Table", 0, 1, "after");

        test.Reboot();
        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Export table copy changed");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile("data_00.csv"));

        test.Forget(exportId);
    }

    Y_UNIT_TEST_OCTET(ExportDoesNotAdoptUnrelatedBackup, IsFs, Restart, SameDestination) {
        TExportEnv test(IsFs);
        test.CreateTable();

        const ui64 unrelatedTxId = ++test.TxId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(test.Runtime, [unrelatedTxId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() != unrelatedTxId && record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup();
        });
        const ui64 exportId = test.Export(Restart ? "" : R"(compression: "zstd")");
        test.Runtime.WaitFor("export backup proposal", [&] { return !proposals.empty(); });
        const ui64 exportBackupTxId = proposals.front()->Get()->Record.GetTxId();
        if (Restart && SameDestination) {
            ReplaceExportCopy(test, exportId);
        }

        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(unrelatedTxId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction = proposals.front()->Get()->Record.GetTransaction(0);
        auto& task = *transaction.MutableBackup();
        task.ClearTableId();
        task.ClearCompression();
        if (!SameDestination) {
            if (IsFs) {
                task.MutableFSSettings()->SetPath("unrelated");
            } else {
                task.MutableS3Settings()->SetObjectKeyPattern("unrelated");
            }
        }

        TBlockEvents<TEvDataShard::TEvProposeTransaction> unrelatedTasks(test.Runtime, [unrelatedTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == unrelatedTxId;
        });
        test.Env.ReliablePropose(test.Runtime, request.Release(), {NKikimrScheme::StatusAccepted});
        test.Runtime.WaitFor("unrelated backup accepted", [&] { return !unrelatedTasks.empty(); });

        TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
        TMaybe<NKikimrScheme::EStatus> exportBackupStatus;
        auto replies = test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == exportBackupTxId) {
                exportBackupStatus = ev->Get()->Record.GetStatus();
            }
        });
        if (Restart) {
            proposals.clear();
            proposals.Stop();
            test.Reboot();
        } else {
            if (SameDestination) {
                // The explicit pending proposal ID rules out the active backup even with matching settings.
                TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
                UNIT_ASSERT(cancellations.empty());
            }
            proposals.Stop().Unblock();
        }

        test.Runtime.WaitFor("export rejected or unrelated backup adopted", [&] {
            return ReadExportItemState(test, exportId, 0) == NSchemeShard::TExportInfo::EState::Cancelled
                || ReadExportBackupTxIds(test, exportId).front() != 0;
        }, TDuration::Seconds(10));
        if (!Restart) {
            UNIT_ASSERT_VALUES_EQUAL(exportBackupStatus, NKikimrScheme::StatusMultipleModifications);
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0}));
        UNIT_ASSERT(cancellations.empty());

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        if (Restart && SameDestination) {
            UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Export table copy changed");
        }
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        unrelatedTasks.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, unrelatedTxId);
        const char* backupPrefix = SameDestination ? "backup" : "unrelated";
        const char* expectedData = Restart && SameDestination ? "1,\"replacement\"\n" : "1,\"before\"\n";
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv", backupPrefix), expectedData);
        UNIT_ASSERT(cancellations.empty());
        test.Forget(exportId);
    }

    Y_UNIT_TEST_OCTET(UnacceptedBackupDoesNotOwnExportAfterRestart, IsFs, CancelBeforeRestart, Compressed) {
        TExportEnv test(IsFs);
        test.CreateTable();

        const ui64 unrelatedTxId = ++test.TxId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(test.Runtime, [unrelatedTxId](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTxId() != unrelatedTxId && record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup();
        });
        const ui64 exportId = test.Export(Compressed ? R"(compression: "zstd")" : "");
        test.Runtime.WaitFor("export backup proposal", [&] { return !proposals.empty(); });

        // Keep the copy and destination identical, but accept a plain backup with another transaction ID.
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(unrelatedTxId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction = proposals.front()->Get()->Record.GetTransaction(0);
        transaction.MutableBackup()->ClearTableId();
        transaction.MutableBackup()->ClearCompression();
        TBlockEvents<TEvDataShard::TEvProposeTransaction> unrelatedTasks(test.Runtime, [unrelatedTxId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == unrelatedTxId;
        });
        test.Env.ReliablePropose(test.Runtime, request.Release(), {NKikimrScheme::StatusAccepted});
        test.Runtime.WaitFor("unrelated backup accepted", [&] { return !unrelatedTasks.empty(); });

        TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
        if (CancelBeforeRestart) {
            TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
            UNIT_ASSERT(cancellations.empty());
        }
        proposals.clear();
        proposals.Stop();
        bool subscribed = false;
        auto subscriptions = test.Runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletion>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == unrelatedTxId) {
                subscribed = true;
            }
        });
        test.Reboot();
        test.Runtime.WaitFor("export cancelled or active backup detected", [&] {
            return subscribed || ReadExportItemState(test, exportId, 0) == NSchemeShard::TExportInfo::EState::Cancelled
                || ReadExportBackupTxIds(test, exportId).front() != 0;
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(subscribed, !CancelBeforeRestart && !Compressed);
        UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0}));
        UNIT_ASSERT(cancellations.empty());

        if (!CancelBeforeRestart) {
            TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        }
        test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(cancellations.empty());
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasFile(Compressed ? "data_00.csv.zst" : "data_00.csv"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        unrelatedTasks.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, unrelatedTxId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");
        UNIT_ASSERT(cancellations.empty());
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(CompletedUnrelatedBackupPreservesCapturedAttributes, IsFs) {
        TExportEnv test(IsFs);
        test.CreateTable();
        TestUserAttrs(test.Runtime, ++test.TxId, "/MyRoot", "Table", AlterUserAttrs({{"captured", "original"}}));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        TDelayedCopy copy(test);
        const auto exportId = test.Export();
        copy.WaitForCopy();
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(test.Runtime, [exportId](const auto& ev) {
            return ev->Cookie == exportId;
        });
        copy.Resume();
        test.Runtime.WaitFor("backup allocation", [&] { return !allocations.empty(); });

        // Finish a different task on the same table before the export constructs its task.
        const ui64 unrelatedTxId = ++test.TxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(unrelatedTxId, TTestTxConfig::SchemeShard);
        auto& transaction = *request->Record.AddTransaction();
        transaction.SetWorkingDir(Sprintf("/MyRoot/export-%lu", exportId));
        transaction.SetOperationType(NKikimrSchemeOp::ESchemeOpBackup);
        transaction.SetInternal(true);
        auto& task = *transaction.MutableBackup();
        task.SetTableName("0");
        *task.MutableTable() = DescribePath(test.Runtime, "/MyRoot/Table").GetPathDescription();
        task.MutableTable()->ClearUserAttributes();
        if (IsFs) {
            task.MutableFSSettings()->SetBasePath(test.Directory.Path().c_str());
            task.MutableFSSettings()->SetPath("unrelated");
        } else {
            auto& s3 = *task.MutableS3Settings();
            s3.SetEndpoint(Sprintf("localhost:%u", test.Port));
            s3.SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
            s3.SetObjectKeyPattern("unrelated");
            s3.MutableExportDataSettings()->MutableYdbDump();
        }
        test.Env.ReliablePropose(test.Runtime, request.Release(), {NKikimrScheme::StatusAccepted});
        test.Env.TestWaitNotification(test.Runtime, unrelatedTxId);
        UNIT_ASSERT(!test.ReadScheme("scheme.pb", "unrelated").attributes().contains("captured"));

        allocations.Stop().Unblock();
        test.WaitForExport(exportId);
        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_C(scheme.attributes().contains("captured"), scheme.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(scheme.attributes().at("captured"), "original");
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(LegacyBackupRejectsIndexAddedAfterCopy, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.CreateTable();

        TDelayedCopy copy(test);
        const auto exportId = test.Export("include_index_data: true");
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        test.BuildGlobalIndex("new_index");
        copy.RebootAndResume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "missing export item or copy for new_index/indexImplTable");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(LegacyBackupExportsPlannedIndex, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.CreateIndexedTable();

        TDelayedCopy copy(test);
        const auto exportId = test.Export("include_index_data: true");
        copy.WaitForCopy(ESnapshotCapture::Disabled);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        copy.RebootAndResume();

        test.WaitForExport(exportId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme().indexes_size(), 1);
        UNIT_ASSERT(test.HasFile("index/indexImplTable/scheme.pb"));
        UNIT_ASSERT(test.HasFile("index/indexImplTable/data_00.csv"));
        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(ExportPreservesWriteOnlyAsyncIndexDefinition, IsFs, IncludeIndexData) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.CreateTable();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> apply(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        });
        Ydb::Table::TableIndex index;
        index.set_name("async_idx");
        index.mutable_global_async_index();
        index.add_index_columns("value");
        const ui64 buildId = ++test.TxId;
        AsyncBuildIndex(test.Runtime, buildId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", index);
        test.Runtime.WaitFor("async index build ready to apply", [&] { return !apply.empty(); });
        const auto table = DescribePath(test.Runtime, "/MyRoot/Table").GetPathDescription().GetTable();
        UNIT_ASSERT_VALUES_EQUAL(table.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(table.GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateWriteOnly);

        const auto exportId = test.Export(IncludeIndexData ? "include_index_data: true" : "");
        test.WaitForExport(exportId);
        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes(0).name(), "async_idx");
        UNIT_ASSERT(scheme.indexes(0).has_global_async_index());
        UNIT_ASSERT(!test.HasFile("async_idx/indexImplTable/scheme.pb"));

        apply.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, buildId);
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(OnlyExportedIndexTablesGetSchemeSnapshots, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.Runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(true);
        test.Reboot();
        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                KeyColumnNames: ["key"]
            }
            IndexDescription { Name: "sync_idx" Type: EIndexTypeGlobal KeyColumnNames: ["embedding"] }
            IndexDescription { Name: "async_idx" Type: EIndexTypeGlobalAsync KeyColumnNames: ["embedding"] }
            IndexDescription {
                Name: "hnsw_idx" Type: EIndexTypeGlobalHnsw KeyColumnNames: ["key", "embedding"]
                HnswIndexDescription { Settings {
                    settings { metric: DISTANCE_COSINE vector_type: VECTOR_TYPE_UINT8 vector_dimension: 2 m: 24 }
                    clusters: 1 levels: 1
                } }
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        TDelayedCopy copy(test);
        const auto exportId = test.Export("include_index_data: true");
        copy.WaitForCopy();

        // All three indexes are copied, but only the synchronous index has its own backup.
        const auto root = test.TableCopyPath(exportId);
        const auto sync = DescribePrivatePath(test.Runtime, root + "/sync_idx/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(sync.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(test.Runtime, root + "/async_idx/indexImplTable").GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(DescribePrivatePath(test.Runtime, root + "/hnsw_idx/indexImplPostingTable").GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ReadTableSchemeSnapshot(test, test.TableCopyPathId(exportId)).GetTable().TableIndexesSize(), 3);
        UNIT_ASSERT(ReadTableSchemeSnapshot(test, sync.GetPathId()).HasTable());

        copy.RebootAndResume();
        test.WaitForExport(exportId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadScheme().indexes_size(), 3);
        UNIT_ASSERT(test.HasFile("sync_idx/indexImplTable/scheme.pb"));
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ExportWithIndexDataPreservesLocalIndex, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.Runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
                PartitionConfig { ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 } }
            }
            IndexDescription {
                Name: "idx_bloom_1"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["key"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        const ui64 exportId = test.Export("include_index_data: true");
        test.WaitForExport(exportId);

        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 1);
        UNIT_ASSERT(scheme.indexes(0).has_local_bloom_filter_index());

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(AddedMaterializedIndexBeforeCopyCancelsExport, IsFs) {
        std::vector<std::string> auditLines;
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true), &auditLines);
        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        test.CreateTable();

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("include_index_data: true");
        copy.WaitForProposal();

        test.BuildGlobalIndex("new_index");

        copy.WaitForCopy();
        copy.Resume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "Materialized indexes changed before copying");
        UNIT_ASSERT(!test.HasFile("scheme.pb"));
        CheckCancelledExportAudit(test, auditLines, entry);

        test.Reboot();
        CheckCancelledExportAudit(test, auditLines, test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED));
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(ForgetProposalFailureDoesNotRepeatExportEndAudit, DropDirectory) {
        std::vector<std::string> auditLines;
        TExportEnv test(false, &CreateFlatTxSchemeShard, {}, &auditLines);
        test.CreateTable();
        const ui64 exportId = test.Export();
        test.WaitForExport(exportId);
        test.Runtime.WaitFor("export end audit record", [&] {
            return !FindExportAuditRecords(auditLines, exportId, "END").empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(FindExportAuditRecords(auditLines, exportId, "END").size(), 1);

        const auto operation = DropDirectory ? NKikimrSchemeOp::ESchemeOpRmDir : NKikimrSchemeOp::ESchemeOpDropTable;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(test.Runtime, [operation](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1 && record.GetTransaction(0).GetOperationType() == operation;
        });
        TestForgetExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        test.Runtime.WaitFor("export cleanup proposal", [&] { return !drops.empty(); }, TDuration::Seconds(10));
        RejectSchemeProposal(test, drops);

        test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(FindExportAuditRecords(auditLines, exportId, "START").size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindExportAuditRecords(auditLines, exportId, "END").size(), 1);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(RecreatedEncryptedMaterializedIndexWithoutPrefixCancelsExport, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        test.Runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);
        test.Runtime.GetAppData().FeatureFlags.SetEnableExportFiltering(true);

        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", Sprintf(R"(
            TableDescription { %s }
            IndexDescription { Name: "index1" KeyColumnNames: ["value"] }
            IndexDescription { Name: "index2" KeyColumnNames: ["value"] }
        )", TExportEnv::RowTableDescription().c_str()));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> mkdir(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1 && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMkDir;
        });

        TDelayedCopy copy(test);
        ui32 backupProposals = 0;
        auto observer = test.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup()) {
                ++backupProposals;
            }
        });

        const ui64 exportId = test.Export(TStringBuilder() << (IsFs ? "" : R"(destination_prefix: "export")") << R"(
            include_index_data: true
            encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key { key: "0123456789012345" }
            }
        )");
        test.Runtime.WaitFor("export directory proposal", [&] { return !mkdir.empty(); });

        // The export has planned both index items, but metadata generation will see only index1.
        TestDropTableIndex(test.Runtime, ++test.TxId, "/MyRoot", R"(
            TableName: "Table"
            IndexName: "index2"
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        mkdir.Stop().Unblock();
        copy.WaitForProposal();

        test.BuildGlobalIndex("index2");
        const auto build = TestGetBuildIndex(test.Runtime, TTestTxConfig::SchemeShard, "/MyRoot", test.TxId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);

        copy.WaitForCopy();
        copy.Resume();

        const auto entry = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(entry.GetIssues(0).message(), "missing export prefix for index2/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(backupProposals, 0);
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(CompactIndexSnapshotPreservesIndexSchema, IsFs, IncludeIndexData) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                Columns { Name: "payload" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "unsplit"
                KeyColumnNames: ["value"]
                DataColumnNames: ["payload"]
            }
            IndexDescription {
                Name: "split"
                KeyColumnNames: ["value"]
                DataColumnNames: ["payload"]
                IndexImplTableDescriptions {
                    SplitBoundary { KeyPrefix { Tuple { Optional { Text: "M" } } } }
                }
            }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export(IncludeIndexData ? "include_index_data: true" : "");
        copy.WaitForCopy();

        const auto snapshot = ReadTableSchemeSnapshot(test, test.TableCopyPathId(exportId));
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetTable().TableIndexesSize(), 2);
        for (const auto& index : snapshot.GetTable().GetTableIndexes()) {
            UNIT_ASSERT_VALUES_EQUAL(index.IndexImplTableDescriptionsSize(), 1);
            const auto& impl = index.GetIndexImplTableDescriptions(0);
            const bool split = index.GetName() == "split";
            UNIT_ASSERT_VALUES_EQUAL(impl.SplitBoundarySize(), split ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(impl.ColumnsSize(), split ? 2 : 0);
            if (split) {
                THashSet<TString> columnNames;
                for (const auto& column : impl.GetColumns()) {
                    columnNames.insert(column.GetName());
                }
                UNIT_ASSERT(columnNames.contains("value"));
                UNIT_ASSERT(columnNames.contains("key"));
            }

            if (IncludeIndexData) {
                const TString path = test.TableCopyPath(exportId) + "/" + index.GetName() + "/indexImplTable";
                const auto implSnapshot = ReadTableSchemeSnapshot(test, DescribePrivatePath(test.Runtime, path).GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(implSnapshot.GetTable().ColumnsSize(), 3);
                UNIT_ASSERT(AnyOf(implSnapshot.GetTable().GetColumns(), [](const auto& column) {
                    return column.GetName() == "payload";
                }));
            }
        }

        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        copy.RebootAndResume();
        test.WaitForExport(exportId);

        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 2);
        for (const auto& index : scheme.indexes()) {
            UNIT_ASSERT_VALUES_EQUAL(index.index_columns_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(index.index_columns(0), "value");
            UNIT_ASSERT_VALUES_EQUAL(index.data_columns_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(index.data_columns(0), "payload");
            UNIT_ASSERT_VALUES_EQUAL(index.global_index().settings().partition_at_keys().split_points_size(), index.name() == "split" ? 1 : 0);
        }
        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(SequenceValueSurvivesSourceDrop, IsFs) {
        TExportEnv test(IsFs, &CreateFlatTxSchemeShard, TTestEnvOptions().EnableIndexMaterialization(true));
        TestCreateIndexedTable(test.Runtime, ++test.TxId, "/MyRoot", R"(
            TableDescription {
                Name: "Table"
                Columns { Name: "key" Type: "Int64" DefaultFromSequence: "seq" }
                KeyColumnNames: ["key"]
            }
            SequenceDescription { Name: "seq" StartValue: 13 Increment: 5 Cache: 1 }
        )");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        UNIT_ASSERT_VALUES_EQUAL(DoNextVal(test.Runtime, "/MyRoot/Table/seq"), 13);
        UNIT_ASSERT_VALUES_EQUAL(DoNextVal(test.Runtime, "/MyRoot/Table/seq"), 18);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export();
        copy.WaitForCopy();

        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        copy.RebootAndResume();
        test.WaitForExport(exportId);

        test.ImportWithSchemeShardReboot();
        UNIT_ASSERT_VALUES_EQUAL(DoNextVal(test.Runtime, "/MyRoot/Restored/seq"), 23);

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(IndexesAndChangefeedsSurviveSourceDrop, IsFs) {
        TExportEnv test(IsFs);
        test.CreateIndexedTable();
        test.CreateChangefeed("feed", 86400);
        test.CreateChangefeed("second_feed", 172800);

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("include_index_data: true");
        copy.WaitForCopy();
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 2);
        TestDropTable(test.Runtime, ++test.TxId, "/MyRoot", "Table");
        test.Env.TestWaitNotification(test.Runtime, test.TxId);

        copy.RebootAndResume();
        test.WaitForExport(exportId, Ydb::StatusIds::SUCCESS);

        const auto scheme = test.ReadScheme();
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheme.indexes(0).name(), "index");

        UNIT_ASSERT(!test.ReadFile("feed/changefeed_description.pb").empty());
        UNIT_ASSERT(!test.ReadFile("second_feed/changefeed_description.pb").empty());

        Ydb::Topic::DescribeTopicResult topic;
        const auto firstTopic = test.ReadFile("feed/topic_description.pb");
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(firstTopic, &topic), firstTopic);
        UNIT_ASSERT_VALUES_EQUAL(topic.retention_period().seconds(), 86400);

        const auto secondTopic = test.ReadFile("second_feed/topic_description.pb");
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(secondTopic, &topic), secondTopic);
        UNIT_ASSERT_VALUES_EQUAL(topic.retention_period().seconds(), 172800);

        const auto indexScheme = test.ReadScheme("index/indexImplTable/scheme.pb");
        UNIT_ASSERT_VALUES_EQUAL(indexScheme.primary_key_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(indexScheme.primary_key(0), "value");
        UNIT_ASSERT_VALUES_EQUAL(indexScheme.primary_key(1), "key");

        test.Forget(exportId);
    }

    Y_UNIT_TEST_QUAD(ManualCancelLostAcceptanceReplies, IsFs, DeliverOneReply) {
        const auto replies = DeliverOneReply ? EAcceptanceReplies::DeliverOne : EAcceptanceReplies::LoseAll;
        ManualCancelWithLostAcceptanceReplies(IsFs, 2, replies, false);
    }

    Y_UNIT_TEST_TWIN(ManualCancelLostSingleAcceptanceReply, IsFs) {
        ManualCancelWithLostAcceptanceReplies(IsFs, 1, EAcceptanceReplies::LoseAll, false);
    }

    Y_UNIT_TEST_TWIN(ManualCancelLostAcceptanceRepliesAcrossRestart, IsFs) {
        ManualCancelWithLostAcceptanceReplies(IsFs, 2, EAcceptanceReplies::LoseAll, true);
    }

    Y_UNIT_TEST_QUAD(ManualCancelWaitsForOnlyPendingProposal, IsFs, RejectProposal) {
        ManualCancelPendingProposal(IsFs, RejectProposal);
    }

    Y_UNIT_TEST_TWIN(ManualCancelWaitsForOnlyPendingCompressedProposal, IsFs) {
        ManualCancelPendingProposal(IsFs, false, R"(compression: "zstd")");
    }

    Y_UNIT_TEST_QUAD(ManualCancelCompletedBackupWithLostReply, IsFs, RestartAndRepropose) {
        TExportEnv test(IsFs);
        test.CreateTable();
        TBackupReplies backups(test);

        const auto exportId = test.Export();
        test.Runtime.WaitFor("accepted backup without reply", [&] {
            return !backups.Replies.empty();
        }, TDuration::Seconds(10));
        backups.CheckAccepted();
        const ui64 firstTxId = backups.Replies.front()->Get()->Record.GetTxId();
        test.Env.TestWaitNotification(test.Runtime, firstTxId);
        UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{firstTxId}));
        UNIT_ASSERT_VALUES_EQUAL(test.ReadFile("data_00.csv"), "1,\"before\"\n");

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> replacement(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup();
        });
        TBlockEvents<TEvSchemeShard::TEvCancelTx> cancellations(test.Runtime);
        TDelayedDataUpload upload(test);
        if (RestartAndRepropose) {
            EmulateLegacyExportWithLostBackupReply(test, exportId);
            backups.DiscardReplies();
            test.Reboot();
            test.Runtime.WaitFor("replacement backup proposal", [&] {
                return !replacement.empty();
            }, TDuration::Seconds(10));
        }

        TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        UNIT_ASSERT(cancellations.empty());
        if (RestartAndRepropose) {
            // The new proposal is outstanding although the earlier backup completed.
            const auto entry = test.GetExportEntry(exportId);
            UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
            const ui64 secondTxId = replacement.front()->Get()->Record.GetTxId();
            UNIT_ASSERT_VALUES_UNEQUAL(secondTxId, firstTxId);

            replacement.Stop().Unblock();
            test.Runtime.WaitFor("replacement backup cancellation", [&] {
                return GetCancellationTargets(cancellations).contains(secondTxId);
            }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(GetCancellationTargets(cancellations).size(), 1);
            cancellations.Stop().Unblock();
        } else {
            test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
            backups.Replies.Stop().Unblock();
        }

        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!test.HasFile("data_complete.json"));
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        upload.Requests.clear();
        upload.Requests.Stop();
        test.Forget(exportId);
    }

    Y_UNIT_TEST(ManualCancelBeforeChecksumRejectionReplyAndForget) {
        TExportEnv test(false);
        test.CreateTable();
        test.Runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(test.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetBackup().GetComputeTableChecksum();
        });

        const ui64 exportId = test.Export();
        test.Runtime.WaitFor("checksum backup proposal", [&] { return !proposals.empty(); }, TDuration::Seconds(10));
        const ui64 txId = proposals.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> rejectionReplies(test.Runtime, [txId](const auto& ev) {
            return ev->Get()->Record.GetTxId() == txId;
        });
        RejectSchemeProposal(test, proposals);
        test.Runtime.WaitFor("rejected checksum proposal", [&] { return !rejectionReplies.empty(); }, TDuration::Seconds(10));

        TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(test.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        TestForgetExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        test.Runtime.WaitFor("export cleanup proposal", [&] { return !drops.empty(); }, TDuration::Seconds(10));

        rejectionReplies.Stop().Unblock();
        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(ReadExportItemState(test, exportId, 0), NSchemeShard::TExportInfo::EState::Dropping);
        drops.Stop().Unblock();
        test.Env.TestWaitNotification(test.Runtime, exportId);
        test.GetExportEntry(exportId, Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(test.SnapshotCount(), 0);
        UNIT_ASSERT(!test.HasExportCompletionMarker());
    }

    Y_UNIT_TEST_TWIN(ManualCancelWaitsForPendingProposal, RejectProposal) {
        TExportEnv test(false);
        test.CreateTable();
        for (const TString name : {"Other", "Another"}) {
            test.CreateKeyTable(name);
        }

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Other", "Another"});
        copy.WaitForCopy();
        TProposedBackups backups(test, exportId);
        THashSet<ui64> requestedCancellations;
        auto cancellations = test.Runtime.AddObserver<TEvSchemeShard::TEvCancelTx>([&](const auto& ev) {
            if (ev->Get()->Record.GetTxId() == exportId) {
                requestedCancellations.insert(ev->Get()->Record.GetTargetTxId());
            }
        });

        copy.Resume();
        backups.StartFirst();
        const ui64 secondTxId = backups.StartSecond();

        TestCancelExport(test.Runtime, ++test.TxId, "/MyRoot", exportId);
        test.Runtime.WaitFor("first backup cancellation", [&] {
            return !backups.Acknowledgements.empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(backups.Acknowledgements.front()->Get()->Record.GetTargetTxId(), backups.FirstTxId);
        backups.Acknowledgements.Unblock(1);
        test.Runtime.SimulateSleep(TDuration::Seconds(1));

        const auto entry = test.GetExportEntry(exportId);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(!entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(requestedCancellations.size(), 1);
        UNIT_ASSERT(requestedCancellations.contains(backups.FirstTxId));

        if (RejectProposal) {
            RejectSchemeProposal(test, backups.SecondProposal);
        } else {
            backups.SecondProposal.Stop().Unblock();
            test.Runtime.WaitFor("second backup cancellation", [&] {
                return GetCancellationTargets(backups.Acknowledgements).contains(secondTxId);
            }, TDuration::Seconds(10));
            UNIT_ASSERT(requestedCancellations.contains(secondTxId));
        }

        backups.Acknowledgements.Stop().Unblock();
        backups.Allocations.Stop().Unblock();
        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        const auto cancelled = test.GetExportEntry(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetIssues(0).message(), "Cancelled manually");
        UNIT_ASSERT_VALUES_EQUAL(requestedCancellations.size(), RejectProposal ? 1 : 2);
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        backups.SchemaChanged.Stop().Unblock();
        backups.Subscriptions.Stop().Unblock();
        test.Forget(exportId);
    }

    Y_UNIT_TEST(SchemeFailureWaitsForSiblingWithLostAcceptanceReply) {
        TExportEnv test(false);
        test.CreateTable();
        TestCreateTable(test.Runtime, ++test.TxId, "/MyRoot", TExportEnv::RowTableDescription("Other"));
        test.Env.TestWaitNotification(test.Runtime, test.TxId);
        WriteRow(test.Runtime, ++test.TxId, "/MyRoot/Other", 0, 1, "before");

        TDelayedCopy copy(test);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> firstBackup(test.Runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() == 1 && record.GetTransaction(0).HasBackup()
                && record.GetTransaction(0).GetBackup().GetTableName() == "0";
        });
        TBackupReplies backups(test);
        TDelayedDataUpload upload(test);
        TBlockEvents<TEvSchemeShard::TEvCancelTxResult> acknowledgements(test.Runtime);

        const ui64 exportId = test.Export("", {"Other"});
        copy.WaitForCopy();

        const auto pathId = test.TableCopyPathId(exportId);
        copy.Resume();
        test.Runtime.WaitFor("sibling backup accepted and uploading", [&] {
            return !firstBackup.empty() && !upload.Requests.empty() && !backups.Replies.empty();
        });
        backups.CheckAccepted();
        const ui64 siblingTxId = backups.Replies.front()->Get()->Record.GetTxId();
        UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0, siblingTxId}));
        firstBackup.clear();
        firstBackup.Stop();
        backups.DiscardReplies();
        UpdateTableSchemeSnapshot(test, pathId, "TableDescription", "");

        test.Reboot();
        test.Runtime.WaitFor("export cancels or waits for the sibling backup", [&] {
            const auto state = ReadExportItemState(test, exportId, 0);
            return state == NSchemeShard::TExportInfo::EState::Cancelled;
        });
        const auto entry = test.GetExportEntry(exportId);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(!entry.HasEndTime());
        UNIT_ASSERT_VALUES_EQUAL(ReadExportBackupTxIds(test, exportId), (TVector<ui64>{0, siblingTxId}));
        test.Runtime.WaitFor("sibling backup cancellation acknowledgement", [&] {
            return GetCancellationTargets(acknowledgements).contains(siblingTxId);
        });

        acknowledgements.Stop().Unblock();
        upload.Requests.clear();
        upload.Requests.Stop();
        test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!test.HasExportCompletionMarker());

        test.Forget(exportId);
    }

    Y_UNIT_TEST_TWIN(SchemeFailureWaitsForProposedSibling, RejectProposal) {
        std::vector<std::string> auditLines;
        TExportEnv test(false, &CreateFlatTxSchemeShard, {}, &auditLines);
        test.Runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        test.CreateTable();

        for (const TString name : {"Other", "Another"}) {
            test.CreateKeyTable(name);
        }

        TDelayedCopy copy(test);
        const ui64 exportId = test.Export("", {"Other", "Another"});
        copy.WaitForCopy();

        const auto pathId = DescribePrivatePath(test.Runtime, Sprintf("/MyRoot/export-%lu/2", exportId)).GetPathId();
        UpdateTableSchemeSnapshot(test, pathId, "TableDescription", "");

        TProposedBackups backups(test, exportId);

        copy.RebootAndResume();
        backups.StartFirst();
        const ui64 secondBackupTxId = backups.StartSecond();
        backups.FailThird();

        const auto entry = test.GetExportEntry(exportId);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLATION);
        UNIT_ASSERT(!entry.HasEndTime());

        if (RejectProposal) {
            RejectSchemeProposal(test, backups.SecondProposal);
        } else {
            backups.AcceptSecond(secondBackupTxId);
        }

        backups.Acknowledgements.Stop().Unblock();
        const auto cancelled = test.WaitForExport(exportId, Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(!test.HasExportCompletionMarker());
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        CheckCancelledExportAudit(test, auditLines, cancelled, entry.GetIssues(0).message());

        backups.SchemaChanged.Stop().Unblock();
        backups.Subscriptions.Stop().Unblock();

        test.Forget(exportId);
    }
}
