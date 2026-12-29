#include <ydb/public/api/protos/ydb_export.pb.h>

#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/library/table_digest/aggregate.h>
#include <ydb/library/testlib/helpers.h>

#include <google/protobuf/text_format.h>
#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/generic/hash_set.h>
#include <util/stream/file.h>
#include <util/string/hex.h>
#include <util/system/fs.h>

using namespace NSchemeShardUT_Private;

namespace {

    TString ReadFileContent(const TString& path) {
        if (!TFsPath(path).Exists()) {
            return "";
        }
        TFileInput file(path);
        return file.ReadAll();
    }

    bool FileExists(const TString& path) {
        return TFsPath(path).Exists();
    }

    TString MakeExportPath(const TString& basePath, const TString& destPath, const TString& file) {
        TFsPath result(basePath);
        result = result / destPath / file;
        return result.GetPath();
    }

} // namespace

Y_UNIT_TEST_SUITE(TSchemeShardExportToFsTests) {
    Y_UNIT_TEST(ShouldSucceedCreateExportToFs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Test that schemeshard accepts ExportToFsSettings
        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/mnt/exports"
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )");

        // Check that export was created
        auto response = TestGetExport(runtime, txId, "/MyRoot");
        UNIT_ASSERT(response.GetResponse().GetEntry().HasExportToFsSettings());

        const auto& settings = response.GetResponse().GetEntry().GetExportToFsSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.base_path(), "/mnt/exports");
        UNIT_ASSERT_VALUES_EQUAL(settings.items_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(settings.items(0).source_path(), "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(settings.items(0).destination_path(), "backup/Table");
    }

    void RejectProposal(TTestBasicRuntime& runtime, TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev, const TString& reason,
            NKikimrScheme::EStatus status = NKikimrScheme::StatusNameConflict) {
        auto reply = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>();
        reply->Record.SetTxId(ev->Get()->Record.GetTxId());
        reply->Record.SetStatus(status);
        reply->Record.SetReason(reason);
        runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, reply.Release()), 0, true);
        ev.Reset();
    }

    void CreateExportTable(TTestBasicRuntime& runtime, TTestEnv& env) {
        TestCreateTable(runtime, 100, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, 100);
    }

    void StartTableExport(TTestBasicRuntime& runtime, const TTempDir& tempDir) {
        TestExport(runtime, 101, "/MyRoot", Sprintf(R"(
            ExportToFsSettings {
                base_path: "%s"
                items { source_path: "/MyRoot/Table" destination_path: "backup/Table" }
            }
        )", tempDir.Path().c_str()));
    }

    Y_UNIT_TEST_QUAD(BackupProposedAfterCancellationIsRejected, Forget, Compression) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
        CreateExportTable(runtime, env);

        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> backups(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup;
        });
        TestExport(runtime, 101, "/MyRoot", Sprintf(R"(
            ExportToFsSettings {
                base_path: "%s"
                items { source_path: "/MyRoot/Table" destination_path: "backup/Table" }
                %s
            }
        )", tempDir.Path().c_str(), Compression ? "compression: \"zstd\"" : ""));
        runtime.WaitFor("backup proposal", [&] { return !backups.empty(); });
        const auto backupTxId = backups.front()->Get()->Record.GetTxId();
        TestCancelExport(runtime, 102, "/MyRoot", 101);
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::CANCELLED);

        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        if (Forget) {
            TestForgetExport(runtime, 103, "/MyRoot", 101);
            runtime.WaitFor("Forget cleanup proposal", [&] { return !drops.empty(); });
        }

        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> results(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTxId() == backupTxId;
        });
        backups.Stop().Unblock();
        runtime.WaitFor("late backup rejection", [&] { return !results.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(results.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        results.Stop().Unblock();
        if (Forget) {
            drops.Stop().Unblock();
            env.TestWaitNotification(runtime, 101);
            TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        } else {
            TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::CANCELLED);
        }
    }

    Y_UNIT_TEST(LateAutoDropRejectionDoesNotFailForget) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        CreateExportTable(runtime, env);

        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        StartTableExport(runtime, tempDir);
        runtime.WaitFor("automatic cleanup proposal", [&] { return drops.size() == 1; });
        TestCancelExport(runtime, 102, "/MyRoot", 101);
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::CANCELLED);

        TestForgetExport(runtime, 103, "/MyRoot", 101);
        runtime.WaitFor("Forget cleanup proposal", [&] { return drops.size() == 2; });
        RejectProposal(runtime, drops.front(), "table drop rejected");
        drops.pop_front();
        TestForgetExport(runtime, 104, "/MyRoot", 101, Ydb::StatusIds::PRECONDITION_FAILED);
        drops.Stop().Unblock();
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    ui64 StartTwoTableExport(TTestBasicRuntime& runtime, TTestEnv& env, const TTempDir& tempDir) {
        ui64 txId = 100;
        for (const auto* name : {"Table1", "Table2"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "key" Type: "Uint32" }
                KeyColumnNames: ["key"]
            )", name));
            env.TestWaitNotification(runtime, txId);
        }

        const ui64 exportId = ++txId;
        TestExport(runtime, exportId, "/MyRoot", Sprintf(R"(
            ExportToFsSettings {
                base_path: "%s"
                items { source_path: "/MyRoot/Table1" destination_path: "backup/Table1" }
                items { source_path: "/MyRoot/Table2" destination_path: "backup/Table2" }
            }
        )", tempDir.Path().c_str()));
        return exportId;
    }

    Y_UNIT_TEST(SiblingCancellationPreservesBackupError) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(false);
        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> backups(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpBackup;
        });
        const auto exportId = StartTwoTableExport(runtime, env, tempDir);
        runtime.WaitFor("two backup proposals", [&] { return backups.size() == 2; });
        RejectProposal(runtime, backups.front(), "original backup error");
        backups.pop_front();
        backups.Stop().Unblock();
        env.TestWaitNotification(runtime, exportId);
        const auto result = TestGetExport(runtime, exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = result.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetIssues(0).message(), "original backup error");
    }

    Y_UNIT_TEST_TWIN(FailedTableDropWaitsForSiblingBeforeForget, Reboot) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(true);
        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropTable;
        });
        const auto exportId = StartTwoTableExport(runtime, env, tempDir);
        ui64 txId = exportId;
        runtime.WaitFor("two outstanding table drops", [&] { return drops.size() == 2; });
        RejectProposal(runtime, drops.front(), "table drop rejected");
        drops.pop_front();

        TestForgetExport(runtime, ++txId, "/MyRoot", exportId, Ydb::StatusIds::PRECONDITION_FAILED);
        if (Reboot) {
            drops.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            runtime.WaitFor("both table drops retried after recovery", [&] { return drops.size() == 2; });
        }
        drops.Stop().Unblock();
        env.TestWaitNotification(runtime, exportId);
        if (Reboot) {
            TestGetExport(runtime, exportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        } else {
            const auto result = TestGetExport(runtime, exportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(result.GetResponse().GetEntry().GetIssues(0).message(), "table drop rejected");
        }

        TestForgetExport(runtime, ++txId, "/MyRoot", exportId);
        env.TestWaitNotification(runtime, exportId);
        TestGetExport(runtime, exportId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/export-" + ToString(exportId)), {NLs::PathNotExist});
    }

    Y_UNIT_TEST_TWIN(ForgetRetriesTransientDropErrors, DropDirectory) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);
        CreateExportTable(runtime, env);
        StartTableExport(runtime, tempDir);
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::SUCCESS);

        const auto operation = DropDirectory ? NKikimrSchemeOp::ESchemeOpRmDir : NKikimrSchemeOp::ESchemeOpDropTable;
        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [&](auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == operation;
        });
        auto reject = [&](NKikimrScheme::EStatus status) {
            runtime.WaitFor("drop proposal", [&] { return !drops.empty(); });
            RejectProposal(runtime, drops.front(), "temporary failure", status);
            drops.pop_front();
        };
        TestForgetExport(runtime, 102, "/MyRoot", 101);
        reject(NKikimrScheme::StatusReadOnly);
        for (ui32 attempt = 0; attempt < 4; ++attempt) {
            reject(NKikimrScheme::StatusResourceExhausted);
        }
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::SUCCESS);

        // A new Forget gets its own retry budget.
        TestForgetExport(runtime, 103, "/MyRoot", 101);
        reject(NKikimrScheme::StatusResourceExhausted);
        drops.Stop();
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    void CheckForgetFailure(bool Cancelled, bool Legacy, bool staleDone = false) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableExportAutoDropping(false);
        CreateExportTable(runtime, env);

        bool rejectDrop = true;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            const auto type = ev->Get()->Record.GetTransaction(0).GetOperationType();
            if (Cancelled && type == NKikimrSchemeOp::ESchemeOpBackup) {
                RejectProposal(runtime, ev, "original backup error");
            } else if (type == NKikimrSchemeOp::ESchemeOpDropTable && rejectDrop) {
                rejectDrop = false;
                RejectProposal(runtime, ev, "forget cleanup error");
            }
        });
        StartTableExport(runtime, tempDir);
        env.TestWaitNotification(runtime, 101);
        const auto status = Cancelled ? Ydb::StatusIds::CANCELLED : Ydb::StatusIds::SUCCESS;
        const auto before = TestGetExport(runtime, 101, "/MyRoot", status).GetResponse().GetEntry();
        UNIT_ASSERT(before.HasEndTime());
        auto checkOutcome = [&] {
            const auto after = TestGetExport(runtime, 101, "/MyRoot", status).GetResponse().GetEntry();
            UNIT_ASSERT_VALUES_EQUAL(after.GetProgress(), before.GetProgress());
            UNIT_ASSERT_VALUES_EQUAL(after.GetEndTime().SerializeAsString(), before.GetEndTime().SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(after.IssuesSize(), before.IssuesSize());
            for (size_t i = 0; i < before.IssuesSize(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(after.GetIssues(i).SerializeAsString(), before.GetIssues(i).SerializeAsString());
            }
        };

        runtime.AdvanceCurrentTime(TDuration::Minutes(5));
        TestForgetExport(runtime, 102, "/MyRoot", 101);
        env.TestWaitNotification(runtime, 101);
        UNIT_ASSERT(!rejectDrop);
        checkOutcome();

        TestMkDir(runtime, 103, "/MyRoot/export-101", "Keep");
        env.TestWaitNotification(runtime, 103);
        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> rmdir(runtime, [](auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpRmDir;
        });
        TestForgetExport(runtime, 104, "/MyRoot", 101);
        runtime.WaitFor("forget directory proposal", [&] { return !rmdir.empty(); });
        rmdir.Stop();
        if (staleDone) {
            // An older binary cancelled the export without updating a
            // previous StateBeforeForget (EState::Done = 240).
            LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
                (
                    (let key '('('Id (Uint64 '101))))
                    (let update '('('StateBeforeForget (Uint8 '240))))
                    (return (AsList (UpdateRow 'Exports key update)))
                )
            )");
        } else if (Legacy) {
            // Simulate Forget started before the StateBeforeForget column existed.
            LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"(
                (
                    (let key '('('Id (Uint64 '101))))
                    (let update '('('StateBeforeForget)))
                    (return (AsList (UpdateRow 'Exports key update)))
                )
            )");
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitNotification(runtime, 101);
        if (Legacy && !Cancelled) {
            auto checkFallback = [&] {
                const auto after = TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::CANCELLED).GetResponse().GetEntry();
                UNIT_ASSERT_VALUES_EQUAL(after.GetEndTime().SerializeAsString(), before.GetEndTime().SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(after.IssuesSize(), 1);
                UNIT_ASSERT_STRING_CONTAINS(after.GetIssues(0).message(), "path has children");
            };
            checkFallback();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            checkFallback();
        } else {
            checkOutcome();
        }

        TestRmDir(runtime, 105, "/MyRoot/export-101", "Keep");
        env.TestWaitNotification(runtime, 105);
        TestForgetExport(runtime, 106, "/MyRoot", 101);
        env.TestWaitNotification(runtime, 101);
        TestGetExport(runtime, 101, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST_QUAD(ForgetFailurePreservesExportOutcome, Cancelled, Legacy) {
        CheckForgetFailure(Cancelled, Legacy);
    }

    Y_UNIT_TEST(ForgetAfterRollbackPreservesCancellation) {
        CheckForgetFailure(true, true, true);
    }

    Y_UNIT_TEST(ShouldAcceptCompressionForFs) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/mnt/exports"
              compression: "zstd-3"
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )");

        auto response = TestGetExport(runtime, txId, "/MyRoot");
        UNIT_ASSERT(response.GetResponse().GetEntry().HasExportToFsSettings());

        const auto& settings = response.GetResponse().GetEntry().GetExportToFsSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.compression(), "zstd-3");
    }

    Y_UNIT_TEST(ShouldFailOnNonExistentPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/mnt/exports"
              items {
                source_path: "/MyRoot/NonExistentTable"
                destination_path: "backup/Table"
              }
            }
        )", "", "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(ShouldFailOnDeletedPath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TableToDelete"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "TableToDelete");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/mnt/exports"
              items {
                source_path: "/MyRoot/TableToDelete"
                destination_path: "backup/Table"
              }
            }
        )", "", "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(FsExportWithMultipleTables) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "value" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/mnt/exports"
              items {
                source_path: "/MyRoot/Table1"
                destination_path: "backup/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_path: "backup/Table2"
              }
            }
        )");

        auto response = TestGetExport(runtime, txId, "/MyRoot");
        UNIT_ASSERT(response.GetResponse().GetEntry().HasExportToFsSettings());

        const auto& settings = response.GetResponse().GetEntry().GetExportToFsSettings();
        UNIT_ASSERT_VALUES_EQUAL(settings.items_size(), 2);
    }

    Y_UNIT_TEST(ShouldExportDataAndSchemaToFs) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::S3_WRAPPER, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "row1");
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 2, "row2");
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 3, "row3");

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);

        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);
        UNIT_ASSERT(entry.HasStartTime());
        UNIT_ASSERT(entry.HasEndTime());

        TString schemePath = MakeExportPath(basePath, "backup/Table", "scheme.pb");
        TString metadataPath = MakeExportPath(basePath, "backup/Table", "metadata.json");
        TString dataPath = MakeExportPath(basePath, "backup/Table", "data_00.csv");

        UNIT_ASSERT_C(FileExists(schemePath), "Scheme file not found: " << schemePath);
        UNIT_ASSERT_C(FileExists(metadataPath), "Metadata file not found: " << metadataPath);
        UNIT_ASSERT_C(FileExists(dataPath), "Data file not found: " << dataPath);

        TString schemeContent = ReadFileContent(schemePath);
        Cerr << "Scheme content: " << schemeContent << Endl;
        UNIT_ASSERT_C(!schemeContent.empty(), "Scheme file is empty");

        Ydb::Table::CreateTableRequest schemeProto;
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(schemeContent, &schemeProto),
                     "Failed to parse scheme.pb");
        UNIT_ASSERT_VALUES_EQUAL(schemeProto.columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schemeProto.columns(0).name(), "key");
        UNIT_ASSERT_VALUES_EQUAL(schemeProto.columns(1).name(), "value");

        TString metadataContent = ReadFileContent(metadataPath);
        UNIT_ASSERT_C(!metadataContent.empty(), "Metadata file is empty");
        UNIT_ASSERT_C(metadataContent.Contains("\"version\""), "Metadata missing version field");

        TString dataContent = ReadFileContent(dataPath);
        UNIT_ASSERT_C(!dataContent.empty(), "Data file is empty");
        UNIT_ASSERT_C(dataContent.Contains("row1") || dataContent.Contains("row2") || dataContent.Contains("row3"),
                     "Data file doesn't contain expected rows");
    }

    Y_UNIT_TEST(ShouldReplayTableChecksumPublicationAfterReboot) {
        using NKikimr::NWrappers::NExternalStorage::TEvPutObjectRequest;

        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChecksumsExport(true));
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableBackupTableChecksum(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 10 } }}}
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "v1");
        env.TestWaitNotification(runtime, txId);
        WriteRow(runtime, ++txId, "/MyRoot/Table", 1, 100, "v100");
        env.TestWaitNotification(runtime, txId);

        THashSet<ui64> reported;
        NYql::NDigest::TState expected(NYql::NDigest::EAlgorithm::CityHash64);
        auto observer = runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            const auto& digest = record.GetOpResult().GetDataDigest();
            if (digest.empty()) {
                return;
            }
            UNIT_ASSERT(record.GetOpResult().GetSuccess());
            if (reported.insert(record.GetOrigin()).second) {
                expected.Merge(NYql::NDigest::TState::Deserialize(digest));
            }
        });

        NActors::TBlockEvents<TEvPutObjectRequest> blockedChecksum(runtime, [](const auto& ev) {
            return TString(ev->Get()->Request.GetKey()).EndsWith(NBackup::TableChecksumFileName);
        });
        const TString checksumPath =
            MakeExportPath(tempDir.Path(), "backup/Table", NBackup::TableChecksumFileName);
        const TString request = Sprintf(
            R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )",
            tempDir.Path().c_str());
        TestExport(runtime, ++txId, "/MyRoot", request);

        runtime.WaitFor("table checksum publication", [&] {
            return !blockedChecksum.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(reported.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(expected.GetCount(), 2);
        UNIT_ASSERT(!FileExists(checksumPath));

        const auto firstUploader = blockedChecksum.front()->Sender;
        blockedChecksum.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("table checksum publication replay", [&] {
            return !blockedChecksum.empty();
        });
        UNIT_ASSERT_VALUES_UNEQUAL(blockedChecksum.front()->Sender, firstUploader);
        blockedChecksum.Stop().Unblock();

        env.TestWaitNotification(runtime, txId);
        const auto response = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = response.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);

        const auto checksumJson = ReadFileContent(checksumPath);
        UNIT_ASSERT(!checksumJson.empty());
        const auto checksum = NBackup::ParseTableChecksumFile(checksumJson);
        UNIT_ASSERT_VALUES_EQUAL(checksum.Count, expected.GetCount());
        UNIT_ASSERT_VALUES_EQUAL(checksum.Hash, HexEncode(expected.GetHashBytes()));
        UNIT_ASSERT_VALUES_EQUAL(
            checksum.Algorithm, NYql::NDigest::GetAlgorithmName(expected.GetAlgorithm()));
        UNIT_ASSERT_VALUES_EQUAL(
            ReadFileContent(checksumPath + ".sha256"),
            NBackup::ComputeChecksum(checksumJson) + " " + NBackup::TableChecksumFileName);
    }

    Y_UNIT_TEST(ShouldRestartMultipartUploadAfterCompletionFailure) {
        using namespace NKikimr::NWrappers::NExternalStorage;

        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "row1");
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 2, "row2");
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 3, "row3");

        TString firstUploadId;
        TString completedUploadId;
        bool failedCompletion = false;
        bool abortedOldUpload = false;
        auto prevObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvDataShard::EvProposeTransaction: {
                    auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                    if (record.GetTxKind() != NKikimrTxDataShard::ETransactionKind::TX_KIND_SCHEME) {
                        break;
                    }

                    NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
                    UNIT_ASSERT(schemeTx.ParseFromString(record.GetTxBody()));
                    if (schemeTx.HasBackup()) {
                        schemeTx.MutableBackup()->MutableScanSettings()->SetRowsBatchSize(1);
                        schemeTx.MutableBackup()->MutableFSSettings()->MutableLimits()->SetMinWriteBatchSize(1);
                        record.SetTxBody(schemeTx.SerializeAsString());
                    }
                    break;
                }

                case EvCompleteMultipartUploadRequest: {
                    const auto& request = ev->Get<TEvCompleteMultipartUploadRequest>()->GetRequest();
                    UNIT_ASSERT(request.GetMultipartUpload().GetParts().size() > 1);
                    completedUploadId = request.GetUploadId().c_str();
                    if (firstUploadId.empty()) {
                        firstUploadId = completedUploadId;
                        // Make the actual filesystem completion fail while its session still holds the file lock.
                        const TString incompletePath = TStringBuilder() << request.GetKey().c_str() << ".incomplete";
                        UNIT_ASSERT(NFs::Remove(incompletePath));
                    }
                    break;
                }

                case EvCompleteMultipartUploadResponse: {
                    const auto& result = ev->Get<TEvCompleteMultipartUploadResponse>()->Result;
                    if (!result.IsSuccess()) {
                        UNIT_ASSERT_VALUES_EQUAL(result.GetError().GetExceptionName(), "FsCompleteMultipartUploadFailed");
                        failedCompletion = true;
                    }
                    break;
                }

                case EvAbortMultipartUploadRequest: {
                    const auto& request = ev->Get<TEvAbortMultipartUploadRequest>()->GetRequest();
                    UNIT_ASSERT_VALUES_EQUAL(request.GetUploadId(), firstUploadId);
                    abortedOldUpload = true;
                    break;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestExport(runtime, ++txId, "/MyRoot", Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              number_of_retries: 1
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )", tempDir.Path().c_str()));
        env.TestWaitNotification(runtime, txId);
        runtime.SetObserverFunc(prevObserver);

        TestGetExport(runtime, txId, "/MyRoot");
        UNIT_ASSERT(failedCompletion);
        UNIT_ASSERT(abortedOldUpload);
        UNIT_ASSERT_VALUES_UNEQUAL(completedUploadId, firstUploadId);
        const TString dataPath = MakeExportPath(tempDir.Path(), "backup/Table", "data_00.csv");
        UNIT_ASSERT_VALUES_EQUAL(ReadFileContent(dataPath), "1,\"row1\"\n2,\"row2\"\n3,\"row3\"\n");
        UNIT_ASSERT(!FileExists(dataPath + ".incomplete"));
    }

    Y_UNIT_TEST(ShouldExportMultipleTablesWithData) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "id" Type: "Uint32" }
            Columns { Name: "name" Type: "Utf8" }
            KeyColumnNames: ["id"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table1", 0, 10, "data1");
        WriteRow(runtime, ++txId, "/MyRoot/Table1", 0, 20, "data2");
        WriteRow(runtime, ++txId, "/MyRoot/Table2", 0, 100, "name1");
        WriteRow(runtime, ++txId, "/MyRoot/Table2", 0, 200, "name2");

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/Table1"
                destination_path: "backup/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_path: "backup/Table2"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table1", "scheme.pb")),
                     "Table1 scheme.pb not found");
        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table1", "metadata.json")),
                     "Table1 metadata.json not found");
        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table1", "data_00.csv")),
                     "Table1 data not found");

        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table2", "scheme.pb")),
                     "Table2 scheme.pb not found");
        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table2", "metadata.json")),
                     "Table2 metadata.json not found");
        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table2", "data_00.csv")),
                     "Table2 data not found");

        TString scheme1Content = ReadFileContent(MakeExportPath(basePath, "backup/Table1", "scheme.pb"));
        Ydb::Table::CreateTableRequest schemeProto1;
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(scheme1Content, &schemeProto1),
                     "Failed to parse scheme.pb");
        UNIT_ASSERT_VALUES_EQUAL(schemeProto1.columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schemeProto1.columns(0).name(), "key");

        TString scheme2Content = ReadFileContent(MakeExportPath(basePath, "backup/Table2", "scheme.pb"));
        Ydb::Table::CreateTableRequest schemeProto2;
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(scheme2Content, &schemeProto2),
                     "Failed to parse scheme.pb");
        UNIT_ASSERT_VALUES_EQUAL(schemeProto2.columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schemeProto2.columns(0).name(), "id");

        TString data1 = ReadFileContent(MakeExportPath(basePath, "backup/Table1", "data_00.csv"));
        UNIT_ASSERT_C(data1.Contains("data1") || data1.Contains("data2"), "Table1 data incorrect");

        TString data2 = ReadFileContent(MakeExportPath(basePath, "backup/Table2", "data_00.csv"));
        UNIT_ASSERT_C(data2.Contains("name1") || data2.Contains("name2"), "Table2 data incorrect");
    }

    Y_UNIT_TEST(ShouldExportWithCompressionToFs) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        for (ui32 i = 1; i <= 10; ++i) {
            WriteRow(runtime, ++txId, "/MyRoot/Table", 0, i, Sprintf("value_%u", i));
        }

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              compression: "zstd-3"
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        TString dataPath = MakeExportPath(basePath, "backup/Table", "data_00.csv.zst");
        UNIT_ASSERT_C(FileExists(dataPath), "Compressed data file not found: " << dataPath);

        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table", "scheme.pb")),
                     "Scheme file not found");
        UNIT_ASSERT_C(FileExists(MakeExportPath(basePath, "backup/Table", "metadata.json")),
                     "Metadata file not found");
    }

    Y_UNIT_TEST(SchemaMapping) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              source_path: "/MyRoot"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_path: "table2_prefix"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);

        TFsPath baseDir(basePath);
        UNIT_ASSERT(FileExists((baseDir / "metadata.json").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "SchemaMapping" / "metadata.json").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "SchemaMapping" / "mapping.json").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "Table1" / "scheme.pb").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "table2_prefix" / "scheme.pb").GetPath()));

        TString metadataContent = ReadFileContent((baseDir / "metadata.json").GetPath());
        UNIT_ASSERT_STRINGS_EQUAL(metadataContent, "{\"kind\":\"SimpleExportV0\",\"checksum\":\"sha256\"}");
    }

    Y_UNIT_TEST(SchemaMappingEncryption) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
                destination_path: "table2_prefix"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                  key: "0123456789012345"
                }
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);

        TFsPath baseDir(basePath);
        UNIT_ASSERT(FileExists((baseDir / "metadata.json").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "SchemaMapping" / "metadata.json.enc").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "SchemaMapping" / "mapping.json.enc").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "001" / "scheme.pb.enc").GetPath()));
        UNIT_ASSERT(FileExists((baseDir / "table2_prefix" / "scheme.pb.enc").GetPath()));
    }

    Y_UNIT_TEST(SchemaMappingEncryptionIncorrectKey) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              source_path: "/MyRoot"
              items {
                source_path: "/MyRoot/Table1"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                    key: "123"
                }
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr, "", "", Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
    }

    Y_UNIT_TEST(EncryptedExport) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableEncryptedExport(true);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 2
        )");
        env.TestWaitNotification(runtime, txId);

        for (ui32 i = 1; i <= 10; ++i) {
            WriteRow(runtime, ++txId, "/MyRoot/Table1", 0, i, Sprintf("value1_%u", i));
            WriteRow(runtime, ++txId, "/MyRoot/Table1", 1, i + 100, Sprintf("value1_%u", i + 100));
        }
        for (ui32 i = 1; i <= 10; ++i) {
            WriteRow(runtime, ++txId, "/MyRoot/Table2", 0, i, Sprintf("value2_%u", i));
            WriteRow(runtime, ++txId, "/MyRoot/Table2", 1, i + 100, Sprintf("value2_%u", i + 100));
        }

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/Table1"
              }
              items {
                source_path: "/MyRoot/Table2"
              }
              encryption_settings {
                encryption_algorithm: "AES-128-GCM"
                symmetric_key {
                  key: "0123456789012345"
                }
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);

        TFsPath baseDir(basePath);
        TVector<TFsPath> expectedFiles = {
            baseDir / "metadata.json",
            baseDir / "SchemaMapping" / "metadata.json.enc",
            baseDir / "SchemaMapping" / "mapping.json.enc",
            baseDir / "001" / "scheme.pb.enc",
            baseDir / "001" / "data_00.csv.enc",
            baseDir / "001" / "data_01.csv.enc",
            baseDir / "002" / "scheme.pb.enc",
            baseDir / "002" / "data_00.csv.enc",
            baseDir / "002" / "data_01.csv.enc",
        };

        for (const auto& file : expectedFiles) {
            UNIT_ASSERT_C(FileExists(file.GetPath()), "File not found: " << file.GetPath());
        }

        TVector<TFsPath> allFiles;
        std::function<void(const TFsPath&)> collectFiles = [&](const TFsPath& dir) {
            TVector<TString> children;
            dir.ListNames(children);
            for (const auto& child : children) {
                TFsPath childPath = dir / child;
                if (childPath.IsDirectory()) {
                    collectFiles(childPath);
                } else if (childPath.IsFile()) {
                    allFiles.push_back(childPath);
                }
            }
        };
        collectFiles(baseDir);

        THashSet<TString> ivs;
        for (const auto& file : allFiles) {
            TString filePath = file.GetPath();
            if (filePath.EndsWith("metadata.json") || filePath.EndsWith(".sha256")) {
                continue;
            }

            UNIT_ASSERT_C(filePath.EndsWith(".enc"), filePath);

            TString content = ReadFileContent(filePath);
            UNIT_ASSERT_C(!content.empty(), "File is empty: " << filePath);

            TBuffer decryptedData;
            NBackup::TEncryptionIV iv;
            UNIT_ASSERT_NO_EXCEPTION_C(
                std::tie(decryptedData, iv) = NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                    NBackup::TEncryptionKey("0123456789012345"),
                    TBuffer(content.data(), content.size())
                ), filePath);

            UNIT_ASSERT_C(ivs.insert(iv.GetBinaryString()).second, "Duplicate IV for: " << filePath);
        }
    }

    Y_UNIT_TEST(IndexMaterializationForFs) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableIndexMaterialization(true);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "value" Type: "Utf8" }
              KeyColumnNames: ["key"]
            }
            IndexDescription {
              Name: "index"
              KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "row1");
        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 2, "row2");

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              include_index_data: true
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot");
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_DONE);

        UNIT_ASSERT(FileExists(MakeExportPath(basePath, "backup/Table", "scheme.pb")));
        UNIT_ASSERT(FileExists(MakeExportPath(basePath, "backup/Table/index/indexImplTable", "scheme.pb")));
    }

    Y_UNIT_TEST(ShouldFailOnNonExistentBasePath) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::DATASHARD_BACKUP, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::EXPORT, NActors::NLog::PRI_TRACE);
        TTestEnv::SetVerboseLogPriority(runtime, NKikimrServices::FS_WRAPPER, NActors::NLog::PRI_TRACE);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        WriteRow(runtime, ++txId, "/MyRoot/Table", 0, 1, "row1");

        TestExport(runtime, ++txId, "/MyRoot", R"(
            ExportToFsSettings {
              base_path: "/nonexistent_dir/exports"
              number_of_retries: 10
              items {
                source_path: "/MyRoot/Table"
                destination_path: "backup/Table"
              }
            }
        )");

        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
    }

    Y_UNIT_TEST(ShouldFailOnColumnTableExportToFs) {
        TTempDir tempDir;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
        runtime.GetAppData().FeatureFlags.SetEnableColumnTablesBackup(true);

        TestCreateColumnTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ColumnTable"
            ColumnShardCount: 1
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull: true }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: "timestamp"
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TString basePath = tempDir.Path();
        TString requestStr = Sprintf(R"(
            ExportToFsSettings {
              base_path: "%s"
              items {
                source_path: "/MyRoot/ColumnTable"
                destination_path: "backup/ColumnTable"
              }
            }
        )", basePath.c_str());

        TestExport(runtime, ++txId, "/MyRoot", requestStr);
        env.TestWaitNotification(runtime, txId);

        auto desc = TestGetExport(runtime, txId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& entry = desc.GetResponse().GetEntry();
        UNIT_ASSERT_VALUES_EQUAL(entry.GetProgress(), Ydb::Export::ExportProgress::PROGRESS_CANCELLED);
    }
}
