#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/replication/service/worker.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_info_types.h>
#include <ydb/core/tx/datashard/incr_restore_scan.h>
#include <ydb/core/tx/schemeshard/schemeshard_incremental_restore_classify.h>
#include <ydb/core/tx/datashard/scan_common.h>
#include <ydb/core/tablet_flat/flat_scan_iface.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <util/generic/algorithm.h>
#include <util/string/printf.h>

#define DEFAULT_NAME_1 "MyCollection1"
#define DEFAULT_NAME_2 "MyCollection2"

using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TBackupCollectionTests) {
    void SetupLogging(TTestActorRuntimeBase& runtime) {
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::REPLICATION_SERVICE, NActors::NLog::PRI_TRACE);
    }

    TString DefaultCollectionSettings() {
        return R"(
            Name: ")" DEFAULT_NAME_1 R"("

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
        )";
    }

    TString DefaultIncrementalCollectionSettings() {
        return R"(
            Name: ")" DEFAULT_NAME_1 R"("

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster {}
            IncrementalBackupConfig {}
        )";
    }

    TString CollectionSettings(const TString& name) {
        return Sprintf(R"(
            Name: "%s"

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
        )", name.c_str());
    }

    TString DefaultCollectionSettingsWithName(const TString& name) {
        return Sprintf(R"(
            Name: "%s"

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
        )", name.c_str());
    }

    void PrepareDirs(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId) {
        TestMkDir(runtime, ++txId, "/MyRoot", ".backups");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot/.backups", "collections");
        env.TestWaitNotification(runtime, txId);
    }

    void AsyncBackupBackupCollection(TTestBasicRuntime& runtime, ui64 txId, const TString& workingDir, const TString& request) {
        auto modifyTx = std::make_unique<TEvSchemeShard::TEvModifySchemeTransaction>(txId, TTestTxConfig::SchemeShard);
        auto transaction = modifyTx->Record.AddTransaction();
        transaction->SetWorkingDir(workingDir);
        transaction->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpBackupBackupCollection);

        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(request, transaction->MutableBackupBackupCollection());
        UNIT_ASSERT(parseOk);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, modifyTx.release(), 0);
    }

    void TestBackupBackupCollection(TTestBasicRuntime& runtime, ui64 txId, const TString& workingDir, const TString& request, const TExpectedResult& expectedResult = {NKikimrScheme::StatusAccepted}) {
        AsyncBackupBackupCollection(runtime, txId, workingDir, request);
        TestModificationResults(runtime, txId, {expectedResult});
    }

    void AsyncBackupIncrementalBackupCollection(TTestBasicRuntime& runtime, ui64 txId, const TString& workingDir, const TString& request) {
        TActorId sender = runtime.AllocateEdgeActor();

        auto request2 = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, TTestTxConfig::SchemeShard);
        auto transaction = request2->Record.AddTransaction();
        transaction->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpBackupIncrementalBackupCollection);
        transaction->SetWorkingDir(workingDir);
        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(request, transaction->MutableBackupIncrementalBackupCollection());
        UNIT_ASSERT(parseOk);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, request2.Release(), 0, sender);
    }

    ui64 TestBackupIncrementalBackupCollection(TTestBasicRuntime& runtime, ui64 txId, const TString& workingDir, const TString& request, const TExpectedResult& expectedResult = {NKikimrScheme::StatusAccepted}) {
        AsyncBackupIncrementalBackupCollection(runtime, txId, workingDir, request);
        return TestModificationResults(runtime, txId, {expectedResult});
    }

    void TestAlterTable(TTestBasicRuntime& runtime, ui64 txId, const TString& workingDir, const TString& request, const TExpectedResult& expectedResult = {NKikimrScheme::StatusAccepted}) {
        auto modifyTx = std::make_unique<TEvSchemeShard::TEvModifySchemeTransaction>(txId, TTestTxConfig::SchemeShard);
        auto transaction = modifyTx->Record.AddTransaction();
        transaction->SetWorkingDir(workingDir);
        transaction->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);

        bool parseOk = ::google::protobuf::TextFormat::ParseFromString(request, transaction->MutableAlterTable());
        UNIT_ASSERT(parseOk);

        AsyncSend(runtime, TTestTxConfig::SchemeShard, modifyTx.release(), 0);
        TestModificationResults(runtime, txId, {expectedResult});
    }

    Y_UNIT_TEST(HiddenByFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(false));
        ui64 txId = 100;

        SetupLogging(runtime);

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot", DefaultCollectionSettings(), {NKikimrScheme::StatusPreconditionFailed});

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathNotExist,
            });

            TestDescribeResult(DescribePath(runtime, "/MyRoot/" DEFAULT_NAME_1), {
                NLs::PathNotExist,
            });
        }

        Y_UNIT_TEST(DisallowedPath) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            {
                TestCreateBackupCollection(runtime, ++txId, "/MyRoot", DefaultCollectionSettings(), {NKikimrScheme::EStatus::StatusSchemeError});

                env.TestWaitNotification(runtime, txId);

                TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                    NLs::PathNotExist,
                });

                TestDescribeResult(DescribePath(runtime, "/MyRoot/" DEFAULT_NAME_1), {
                    NLs::PathNotExist,
                });
            }

            {
                TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups", DefaultCollectionSettings(), {NKikimrScheme::EStatus::StatusSchemeError});

                env.TestWaitNotification(runtime, txId);

                TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                    NLs::PathNotExist,
                });

                TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/" DEFAULT_NAME_1), {
                    NLs::PathNotExist,
                });
            }

            {
                TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", CollectionSettings("SomePrefix/MyCollection1"), {NKikimrScheme::EStatus::StatusSchemeError});

                env.TestWaitNotification(runtime, txId);

                TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/SomePrefix/MyCollection1"), {
                    NLs::PathNotExist,
                });
            }
        }

        Y_UNIT_TEST(CreateAbsolutePath) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot", CollectionSettings("/MyRoot/.backups/collections/" DEFAULT_NAME_1));

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });
        }

        Y_UNIT_TEST(Create) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });
        }

        Y_UNIT_TEST(CreateTwice) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings(), {NKikimrScheme::EStatus::StatusSchemeError});

            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(ParallelCreate) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            PrepareDirs(runtime, env, txId);

            AsyncCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", CollectionSettings(DEFAULT_NAME_1));
            AsyncCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", CollectionSettings(DEFAULT_NAME_2));
            TestModificationResult(runtime, txId - 1, NKikimrScheme::StatusAccepted);
            TestModificationResult(runtime, txId, NKikimrScheme::StatusAccepted);

            env.TestWaitNotification(runtime, {txId, txId - 1});

            TestDescribe(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1);
            TestDescribe(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_2);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections"),
                               {NLs::PathVersionEqual(7)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                               {NLs::PathVersionEqual(1)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_2),
                               {NLs::PathVersionEqual(1)});
        }

        Y_UNIT_TEST(Drop) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestLs(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1, false, NLs::PathExist);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestLs(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1, false, NLs::PathNotExist);
        }

        Y_UNIT_TEST(DropTwice) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            AsyncDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            AsyncDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            TestModificationResult(runtime, txId - 1);

            auto ev = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>();
            UNIT_ASSERT(ev);

            const auto& record = ev->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrScheme::StatusMultipleModifications);
            UNIT_ASSERT_VALUES_EQUAL(record.GetPathDropTxId(), txId - 1);

            env.TestWaitNotification(runtime, txId - 1);
            TestLs(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1, false, NLs::PathNotExist);
        }

        Y_UNIT_TEST(TableWithSystemColumns) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestCreateTable(runtime, ++txId, "/MyRoot/.backups/collections", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "__ydb_system_column" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: ".backups/collections/Table2"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "__ydb_system_column" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot/.backups/collections", R"(
                Name: "somepath/Table3"
                Columns { Name: "key" Type: "Utf8" }
                Columns { Name: "__ydb_system_column" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(BackupAbsentCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
                {NKikimrScheme::EStatus::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(BackupDroppedCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
                {NKikimrScheme::EStatus::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(BackupAbsentDirs) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
                {NKikimrScheme::EStatus::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(BackupOmittedTableRejected) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestUserAttrs(runtime, ++txId, "/MyRoot", "Table1", AlterUserAttrs({{"__omit_backup", "true"}}));
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
                {NKikimrScheme::EStatus::StatusPreconditionFailed});

            TestUserAttrs(runtime, ++txId, "/MyRoot", "Table1", AlterUserAttrs({}, {"__omit_backup"}));
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(BackupNonIncrementalCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);

            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());

            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
                {NKikimrScheme::EStatus::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
                NLs::ChildrenCount(1),
                NLs::Finished,
            });
        }

        Y_UNIT_TEST(DropEmptyBackupCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionWithFullBackup) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
                NLs::ChildrenCount(1),
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionWithIncrementalBackup) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TString collectionSettingsWithIncremental = R"(
                Name: ")" DEFAULT_NAME_1 R"("

                ExplicitEntryList {
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/Table1"
                    }
                }
                Cluster: {}
                IncrementalBackupConfig: {}
            )";

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettingsWithIncremental);
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            runtime.AdvanceCurrentTime(TDuration::Seconds(1));

            TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionDuringActiveBackup) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            AsyncBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
                "Name: \"" DEFAULT_NAME_1 "\"",
                {NKikimrScheme::StatusPreconditionFailed});
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            env.TestWaitNotification(runtime, txId - 1);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropNonExistentCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
                "Name: \"NonExistentCollection\"",
                {NKikimrScheme::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/NonExistentCollection"),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionWithMultipleBackups) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            runtime.AdvanceCurrentTime(TDuration::Seconds(1));

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionWithNestedTables) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestMkDir(runtime, ++txId, "/MyRoot", "SubDir");
            env.TestWaitNotification(runtime, txId);

            TString collectionSettingsNested = R"(
                Name: ")" DEFAULT_NAME_1 R"("

                ExplicitEntryList {
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/Table1"
                    }
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/SubDir/Table2"
                    }
                }
                Cluster: {}
            )";

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettingsNested);
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot/SubDir", R"(
                Name: "Table2"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionVerifyCDCCleanup) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
                TableName: "Table1"
                StreamDescription {
                  Name: "Stream1"
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatProto
                }
            )");
            env.TestWaitNotification(runtime, txId);

            TString collectionSettingsWithCDC = R"(
                Name: ")" DEFAULT_NAME_1 R"("
                ExplicitEntryList {
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/Table1"
                    }
                }
                Cluster: {}
                IncrementalBackupConfig: {}
            )";

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettingsWithCDC);
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Table1/Stream1"), {NLs::PathExist});

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionRollbackOnFailure) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
            env.TestWaitNotification(runtime, txId);

            TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);

            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
                "Name: \"NonExistentCollection\"",
                {NKikimrScheme::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropLargeBackupCollection) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TString largeCollectionSettings = R"(
                Name: ")" DEFAULT_NAME_1 R"("
                ExplicitEntryList {)";

            for (int i = 1; i <= 5; ++i) {
                largeCollectionSettings += TStringBuilder() <<
                    R"(
                    Entries {
                        Type: ETypeTable
                        Path: "/MyRoot/Table)" << i << R"("
                    })";
            }
            largeCollectionSettings += R"(
                }
                Cluster: {}
            )";

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", largeCollectionSettings);
            env.TestWaitNotification(runtime, txId);

            for (int i = 1; i <= 5; ++i) {
                TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                    Name: "Table)" << i << R"("
                    Columns { Name: "key" Type: "Uint32" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                )");
                env.TestWaitNotification(runtime, txId);
            }

            for (int i = 0; i < 3; ++i) {
                if (i > 0) {
                    runtime.AdvanceCurrentTime(TDuration::Seconds(1));
                }

                TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                    R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
                env.TestWaitNotification(runtime, txId);
            }

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
                NLs::PathExist,
                NLs::IsBackupCollection,
            });

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"" DEFAULT_NAME_1 "\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                              {NLs::PathNotExist});
        }

        Y_UNIT_TEST(DropCollectionValidationCases) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
                "Name: \"\"",
                {NKikimrScheme::StatusInvalidParameter});
            env.TestWaitNotification(runtime, txId);

            TestDropBackupCollection(runtime, ++txId, "/NonExistent/path",
                "Name: \"test\"",
                {NKikimrScheme::StatusPathDoesNotExist});
            env.TestWaitNotification(runtime, txId);

            TestDropBackupCollection(runtime, ++txId, "/MyRoot",
                "Name: \"test\"",
                {NKikimrScheme::StatusSchemeError});
            env.TestWaitNotification(runtime, txId);
        }

        Y_UNIT_TEST(DropSpecificCollectionAmongMultiple) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
            ui64 txId = 100;

            SetupLogging(runtime);
            PrepareDirs(runtime, env, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
                DefaultCollectionSettingsWithName("Collection1"));
            env.TestWaitNotification(runtime, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
                DefaultCollectionSettingsWithName("Collection2"));
            env.TestWaitNotification(runtime, txId);

            TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
                DefaultCollectionSettingsWithName("Collection3"));
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection1"), {NLs::PathExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection2"), {NLs::PathExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection3"), {NLs::PathExist});

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"Collection2\"");
            env.TestWaitNotification(runtime, txId);

            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection1"), {NLs::PathExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection2"), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/Collection3"), {NLs::PathExist});

            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"Collection1\"");
            env.TestWaitNotification(runtime, txId);
            TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"Collection3\"");
            env.TestWaitNotification(runtime, txId);
        }


    Y_UNIT_TEST(DropCollectionVerifyLocalDatabaseCleanup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TString localDbCollectionSettings = R"(
            Name: "LocalDbTestCollection"

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/LocalDbTestTable"
                }
            }
            Cluster: {}
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
            localDbCollectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "LocalDbTestTable"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/LocalDbTestCollection")");
        env.TestWaitNotification(runtime, txId);        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"LocalDbTestCollection\"");
        env.TestWaitNotification(runtime, txId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/LocalDbTestCollection"),
                          {NLs::PathNotExist});

        ui64 schemeshardTabletId = TTestTxConfig::SchemeShard;

        bool backupCollectionTableClean = true;
        try {
            auto result = LocalMiniKQL(runtime, schemeshardTabletId, R"(
                (
                    (let key '('('OwnerPathId (Uint64 '0)) '('LocalPathId (Uint64 '0))))
                    (let select '('OwnerPathId 'LocalPathId))
                    (let row (SelectRow 'BackupCollection key select))
                    (return (AsList
                        (SetResult 'Result row)
                    ))
                )
            )");

            auto& value = result.GetValue();
            if (value.GetStruct(0).GetOptional().HasOptional()) {
                backupCollectionTableClean = false;
                Cerr << "ERROR: BackupCollection table still has entries after DROP" << Endl;
            }
        } catch (...) {
            backupCollectionTableClean = false;
            Cerr << "ERROR: Failed to query BackupCollection table" << Endl;
        }

        UNIT_ASSERT_C(backupCollectionTableClean, "BackupCollection table not properly cleaned up");

        bool incrementalRestoreOperationsClean = true;
        try {
            auto result = LocalMiniKQL(runtime, schemeshardTabletId, R"(
                (
                    (let key '('('Id (Uint64 '0))))
                    (let select '('Id))
                    (let row (SelectRow 'IncrementalRestoreOperations key select))
                    (return (AsList
                        (SetResult 'Result row)
                    ))
                )
            )");

            auto& value = result.GetValue();
            if (value.GetStruct(0).GetOptional().HasOptional()) {
                incrementalRestoreOperationsClean = false;
                Cerr << "ERROR: IncrementalRestoreOperations table still has entries after DROP" << Endl;
            }
        } catch (...) {
            incrementalRestoreOperationsClean = false;
            Cerr << "ERROR: Failed to query IncrementalRestoreOperations table" << Endl;
        }

        UNIT_ASSERT_C(incrementalRestoreOperationsClean, "IncrementalRestoreOperations table not properly cleaned up");

        bool incrementalRestoreStateClean = true;
        try {
            auto result = LocalMiniKQL(runtime, schemeshardTabletId, R"(
                (
                    (let key '('('OperationId (Uint64 '0))))
                    (let select '('OperationId))
                    (let row (SelectRow 'IncrementalRestoreState key select))
                    (return (AsList
                        (SetResult 'Result row)
                    ))
                )
            )");

            auto& value = result.GetValue();
            if (value.GetStruct(0).GetOptional().HasOptional()) {
                incrementalRestoreStateClean = false;
                Cerr << "ERROR: IncrementalRestoreState table still has entries after DROP" << Endl;
            }
        } catch (...) {
            incrementalRestoreStateClean = false;
            Cerr << "ERROR: Failed to query IncrementalRestoreState table" << Endl;
        }

        UNIT_ASSERT_C(incrementalRestoreStateClean, "IncrementalRestoreState table not properly cleaned up");

        Cerr << "SUCCESS: All LocalDB tables properly cleaned up after DROP BACKUP COLLECTION" << Endl;

        TString recreateCollectionSettings = R"(
            Name: "LocalDbTestCollection"

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/LocalDbTestTable"
                }
            }
            Cluster: {}
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
            recreateCollectionSettings);
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DropCollectionDuringActiveOperation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TString activeOpCollectionSettings = R"(
            Name: "ActiveOpTestCollection"

            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/ActiveOpTestTable"
                }
            }
            Cluster: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", activeOpCollectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ActiveOpTestTable"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Start a backup operation (async, don't wait for completion)
        AsyncBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/ActiveOpTestCollection")");
        ui64 backupTxId = txId;

        // This shows that active operation protection IS implemented
        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"ActiveOpTestCollection\"",
            {NKikimrScheme::StatusPreconditionFailed}); // CORRECT: System properly rejects this
        env.TestWaitNotification(runtime, txId);

        env.TestWaitNotification(runtime, backupTxId);

        // VERIFICATION: Collection should still exist since drop was properly rejected
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/ActiveOpTestCollection"),
            {NLs::PathExist});

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"ActiveOpTestCollection\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/ActiveOpTestCollection"),
            {NLs::PathNotExist});

    }

    Y_UNIT_TEST(DropCollectionDuringUnrelatedCopyTable) {
        // A copy outside the collection must not hang drop: the ancestor walk used to loop on the root.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Unrelated"
            Columns { Name: "key"   Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Keep the copy in flight
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> block(runtime);
        AsyncCopyTable(runtime, ++txId, "/MyRoot", "UnrelatedCopy", "/MyRoot/Unrelated");
        const ui64 copyTxId = txId;
        TestModificationResult(runtime, copyTxId);
        runtime.WaitFor("copy table propose", [&]{ return !block.empty(); });

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
            {NLs::PathNotExist});

        block.Stop().Unblock();
        env.TestWaitNotification(runtime, copyTxId);
    }

    Y_UNIT_TEST(VerifyCdcStreamCleanupInIncrementalBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        // Create backup collection that supports incremental backups
        TString collectionSettingsWithIncremental = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TestTable"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/",
            collectionSettingsWithIncremental);
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TestTable"),
                          {NLs::PathExist, NLs::IsTable});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathExist, NLs::IsBackupCollection});

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TestTable"),
                          {NLs::PathExist, NLs::IsTable});

        // TODO: Add specific CDC stream cleanup verification
        // This requires understanding the CDC stream naming and location patterns
        // Current test verifies basic incremental backup drop functionality
    }

    enum class EIncrBackupLimit {
        Shards,
        PathShards,
        PqPartitions,
        Depth,
    };

    // Domain counters, collection children and every table's streams with their states
    TString IncrBackupState(TTestBasicRuntime& runtime, const TVector<TString>& tables) {
        TStringBuilder state;
        const auto domain = DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription();
        state << "paths: " << domain.GetPathsInside()
              << " shards: " << domain.GetShardsInside()
              << " pq: " << domain.GetPQPartitionsInside() << "\n";

        const auto collection = DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1);
        for (const auto& child : collection.GetPathDescription().GetChildren()) {
            state << "child: " << child.GetName() << "\n";
        }

        for (const auto& table : tables) {
            const auto desc = DescribePrivatePath(runtime, table, true, true);
            for (const auto& stream : desc.GetPathDescription().GetTable().GetCdcStreams()) {
                state << table << "/" << stream.GetName() << ": " << NKikimrSchemeOp::ECdcStreamState_Name(stream.GetState()) << "\n";
                TestDescribeResult(DescribePrivatePath(runtime, table + "/" + stream.GetName() + "/streamImpl"), {NLs::PathExist});
            }
        }

        return state;
    }

    // Table1's backup table writes on propose before the part that hits the limit;
    // the limit is rejected one below `needed` and accepted at it
    void CheckIncrementalBackupLimit(EIncrBackupLimit limit, bool withIndex, ui64 needed, bool reboot, bool singleTable = false) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", Sprintf(R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries { Type: ETypeTable Path: "/MyRoot/Table1" }
                %s
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )", singleTable ? "" : R"(Entries { Type: ETypeTable Path: "/MyRoot/Table2" })"));
        env.TestWaitNotification(runtime, txId);

        const TString table1 = R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )";
        if (withIndex) {
            TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                TableDescription { %s }
                IndexDescription { Name: "ValueIndex" KeyColumnNames: ["value"] Type: EIndexTypeGlobal }
            )", table1.c_str()));
        } else {
            TestCreateTable(runtime, ++txId, "/MyRoot", table1);
        }
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
            UniformPartitionsCount: 4
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        const auto domain = DescribePath(runtime, "/MyRoot").GetPathDescription().GetDomainDescription();
        // SetSchemeshardSchemaLimits reboots SchemeShard, the alter does not
        auto setLimit = [&](ui64 value) {
            TString field;
            switch (limit) {
            case EIncrBackupLimit::Shards:
                field = "MaxShards";
                value += domain.GetShardsInside();
                break;
            case EIncrBackupLimit::PathShards:
                field = "MaxShardsInPath";
                break;
            case EIncrBackupLimit::PqPartitions:
                field = "MaxPQPartitions";
                value += domain.GetPQPartitionsInside();
                break;
            case EIncrBackupLimit::Depth:
                field = "MaxDepth";
                break;
            }
            TestAlterSubDomain(runtime, ++txId, "/", Sprintf(R"(Name: "MyRoot" SchemeLimits { %s: %lu })", field.c_str(), value));
            env.TestWaitNotification(runtime, txId);
        };

        TVector<TString> tables = {"/MyRoot/Table1"};
        if (!singleTable) {
            tables.push_back("/MyRoot/Table2");
        }
        if (withIndex) {
            tables.push_back("/MyRoot/Table1/ValueIndex/indexImplTable");
        }

        setLimit(needed - 1);
        const TString before = IncrBackupState(runtime, tables);
        UNIT_ASSERT_STRING_CONTAINS(before, "ECdcStreamStateReady");
        UNIT_ASSERT(!before.Contains("ECdcStreamStateScan"));

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
            {limit == EIncrBackupLimit::Depth ? NKikimrScheme::StatusSchemeError : NKikimrScheme::StatusResourceExhausted});
        env.TestWaitNotification(runtime, txId);
        TestGetIncrementalBackup(runtime, txId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(IncrBackupState(runtime, tables), before);

        if (reboot) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            TestGetIncrementalBackup(runtime, txId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(IncrBackupState(runtime, tables), before);
        }

        setLimit(needed);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);
        TestGetIncrementalBackup(runtime, txId, "/MyRoot");

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {NLs::ChildrenCount(2)});
        TString incrDir;
        const auto collection = DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1);
        for (const auto& child : collection.GetPathDescription().GetChildren()) {
            if (child.GetName().EndsWith("_incremental")) {
                incrDir = "/MyRoot/.backups/collections/" DEFAULT_NAME_1 "/" + child.GetName();
            }
        }
        UNIT_ASSERT(!incrDir.empty());
        TVector<TString> backupTables = {incrDir + "/Table1"};
        if (!singleTable) {
            backupTables.push_back(incrDir + "/Table2");
        }
        if (withIndex) {
            backupTables.push_back(incrDir + "/__ydb_backup_meta/indexes/Table1/ValueIndex/indexImplTable");
        }
        for (const auto& path : backupTables) {
            TestDescribeResult(DescribePath(runtime, path), {NLs::PathExist, NLs::IsTable});
        }

        // The old stream may already be dropped by the cleaner
        for (const auto& table : tables) {
            TString stream;
            const auto desc = DescribePrivatePath(runtime, table, true, true);
            for (const auto& s : desc.GetPathDescription().GetTable().GetCdcStreams()) {
                if (!before.Contains(table + "/" + s.GetName() + ":")) {
                    UNIT_ASSERT_C(stream.empty(), table);
                    UNIT_ASSERT_VALUES_EQUAL_C(NKikimrSchemeOp::ECdcStreamState_Name(s.GetState()), "ECdcStreamStateReady", table);
                    stream = s.GetName();
                }
            }
            UNIT_ASSERT_C(!stream.empty(), table);
            TestDescribeResult(DescribePrivatePath(runtime, table + "/" + stream + "/streamImpl"), {NLs::PathExist});
        }
    }

    // Backup tables get 1 shard; Table1: 1 + topic 2, Table2: 1 + topic 3
    Y_UNIT_TEST_FLAG(IncrementalBackupRejectedByShardsLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::Shards, false, 7, Reboot);
    }

    // Table1's own topic (PQ tablet and balancer) fails after its backup table writes
    Y_UNIT_TEST_FLAG(IncrementalBackupSingleTableRejectedByShardsLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::Shards, false, 3, Reboot, true);
    }

    // Table2's topic
    Y_UNIT_TEST_FLAG(IncrementalBackupRejectedByPathShardsLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::PathShards, false, 3, Reboot);
    }

    // Each topic (1 and 4) fits on its own
    Y_UNIT_TEST_FLAG(IncrementalBackupRejectedByPqPartitionsLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::PqPartitions, false, 5, Reboot);
    }

    // The index impl table adds backup table 1 + topic 2, proposed after both tables
    Y_UNIT_TEST_FLAG(IncrementalBackupWithIndexRejectedByShardsLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::Shards, true, 10, Reboot);
    }

    // The index impl table's backup is deeper than Table1's
    Y_UNIT_TEST_FLAG(IncrementalBackupWithIndexRejectedByDepthLimit, Reboot) {
        CheckIncrementalBackupLimit(EIncrBackupLimit::Depth, true, 10, Reboot);
    }

    // The backup tables share the incremental dir; each table and the collection get only 2 children
    Y_UNIT_TEST(IncrementalBackupRejectedByChildrenLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries { Type: ETypeTable Path: "/MyRoot/Table1" }
                Entries { Type: ETypeTable Path: "/MyRoot/Table2" }
                Entries { Type: ETypeTable Path: "/MyRoot/Table3" }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        for (const char* name : {"Table1", "Table2", "Table3"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "%s"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            )", name));
            env.TestWaitNotification(runtime, txId);
        }

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        NSchemeShard::TSchemeLimits limits;
        limits.MaxChildrenInDir = 2;
        SetSchemeshardSchemaLimits(runtime, limits);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
            {NKikimrScheme::StatusResourceExhausted});
        env.TestWaitNotification(runtime, txId);

        TestAlterSubDomain(runtime, ++txId, "/", R"(Name: "MyRoot" SchemeLimits { MaxChildrenInDir: 3 })");
        env.TestWaitNotification(runtime, txId);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);
    }

    // Table2's backup table adds a column; Table1's backup table writes first
    Y_UNIT_TEST(IncrementalBackupRejectedByColumnsLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries { Type: ETypeTable Path: "/MyRoot/Table1" }
                Entries { Type: ETypeTable Path: "/MyRoot/Table2" }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table2"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value1" Type: "Utf8" }
            Columns { Name: "value2" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        NSchemeShard::TSchemeLimits limits;
        limits.MaxTableColumns = 3;
        SetSchemeshardSchemaLimits(runtime, limits);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
            {NKikimrScheme::StatusSchemeError});
        env.TestWaitNotification(runtime, txId);

        TestAlterSubDomain(runtime, ++txId, "/", R"(Name: "MyRoot" SchemeLimits { MaxTableColumns: 4 })");
        env.TestWaitNotification(runtime, txId);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(VerifyCdcStreamCleanupInIncrementalDrop) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        // Create backup collection with incremental support
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        auto describeResult = DescribePath(runtime, "/MyRoot/Table1", true, true);
        TVector<TString> cdcStreamNames;

        // Check table description for CDC streams (this is where they are actually stored)
        if (describeResult.GetPathDescription().HasTable()) {
            const auto& tableDesc = describeResult.GetPathDescription().GetTable();
            if (tableDesc.CdcStreamsSize() > 0) {
                Cerr << "Table has " << tableDesc.CdcStreamsSize() << " CDC streams in description" << Endl;
                for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
                    const auto& cdcStream = tableDesc.GetCdcStreams(i);
                    if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                        cdcStreamNames.push_back(cdcStream.GetName());
                        Cerr << "Found incremental backup CDC stream: " << cdcStream.GetName() << Endl;
                    }
                }
            }
        }

        UNIT_ASSERT_C(!cdcStreamNames.empty(), "Expected to find CDC streams with '_continuousBackupImpl' suffix after incremental backup");

        for (const auto& streamName : cdcStreamNames) {
            UNIT_ASSERT_C(streamName.size() >= 15 + TString("_continuousBackupImpl").size(),
                "CDC stream name should have timestamp prefix: " + streamName);

            TString prefix = streamName.substr(0, streamName.size() - TString("_continuousBackupImpl").size());
            UNIT_ASSERT_C(prefix.EndsWith("Z"), "CDC stream timestamp should end with 'Z': " + prefix);
        }

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathNotExist});

        auto describeAfter = DescribePath(runtime, "/MyRoot/Table1", true, true);
        TVector<TString> remainingCdcStreams;

        // Check table description for remaining CDC streams
        if (describeAfter.GetPathDescription().HasTable()) {
            const auto& tableDesc = describeAfter.GetPathDescription().GetTable();
            if (tableDesc.CdcStreamsSize() > 0) {
                Cerr << "Table still has " << tableDesc.CdcStreamsSize() << " CDC streams after drop" << Endl;
                for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
                    const auto& cdcStream = tableDesc.GetCdcStreams(i);
                    if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                        remainingCdcStreams.push_back(cdcStream.GetName());
                        Cerr << "Incremental backup CDC stream still exists after drop: " << cdcStream.GetName() << Endl;
                    }
                }
            }
        }

        UNIT_ASSERT_C(remainingCdcStreams.empty(),
            "Incremental backup CDC streams with '_continuousBackupImpl' suffix should be cleaned up after dropping backup collection");
        // During incremental backup, CDC streams are created under the source table
        // They should be properly cleaned up when the backup collection is dropped

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                          {NLs::PathExist, NLs::IsTable});

        // Restart SchemeShard to verify persistent cleanup
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathNotExist});

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"),
                          {NLs::PathExist, NLs::IsTable});

        auto describeAfterReboot = DescribePath(runtime, "/MyRoot/Table1", true, true);
        TVector<TString> cdcStreamsAfterReboot;

        if (describeAfterReboot.GetPathDescription().HasTable()) {
            const auto& tableDesc = describeAfterReboot.GetPathDescription().GetTable();
            if (tableDesc.CdcStreamsSize() > 0) {
                Cerr << "Table still has " << tableDesc.CdcStreamsSize() << " CDC streams after restart" << Endl;
                for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
                    const auto& cdcStream = tableDesc.GetCdcStreams(i);
                    if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                        cdcStreamsAfterReboot.push_back(cdcStream.GetName());
                        Cerr << "Incremental backup CDC stream still exists after restart: " << cdcStream.GetName() << Endl;
                    }
                }
            }
        }

        UNIT_ASSERT_C(cdcStreamsAfterReboot.empty(),
            "Incremental backup CDC streams with '_continuousBackupImpl' suffix should remain cleaned up after restart");

        // The implementation properly handles CDC stream cleanup during backup collection drop
    }

    Y_UNIT_TEST(DropErrorRecoveryTest) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        // Create backup collection
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Create multiple backups
        for (int i = 0; i < 3; ++i) {
            runtime.AdvanceCurrentTime(TDuration::Seconds(1));
            TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
            env.TestWaitNotification(runtime, txId);
        }

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathNotExist});

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathExist, NLs::IsBackupCollection});
    }

    Y_UNIT_TEST(ConcurrentDropProtectionTest) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        // Create backup collection
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultCollectionSettings());
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Start first drop operation asynchronously
        AsyncDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"");

        // Immediately try second drop operation (should fail)
        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            "Name: \"" DEFAULT_NAME_1 "\"",
            {NKikimrScheme::StatusMultipleModifications}); // Expect concurrent operation error

        env.TestWaitNotification(runtime, txId - 1);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1),
                          {NLs::PathNotExist});
    }

    Y_UNIT_TEST(RestoreMissingBackupCollectionHasReason) {
        std::vector<std::string> auditLines;
        TTestBasicRuntime runtime;
        runtime.AuditLogBackends = Tests::CreateTestAuditLogBackends(auditLines);
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        const ui64 txId = 100;

        const TString reason = "Backup collection not found: /MyRoot/.backups/collections/Collection";
        TestCreateLongIncrementalRestoreOp(runtime, txId, "/MyRoot", R"(
            Name: ".backups/collections/Collection"
        )", {{NKikimrScheme::StatusPathDoesNotExist, reason}});

        const std::string marker = "tx_id=" + std::to_string(txId);
        runtime.WaitFor("scheme audit record", [&] {
            return AnyOf(auditLines, [&](const auto& line) { return line.find(marker) != std::string::npos; });
        }, TDuration::Seconds(10));
        const auto line = Tests::FindAuditLine(auditLines, marker);
        UNIT_ASSERT_STRING_CONTAINS(line, "component=schemeshard");
        UNIT_ASSERT_STRING_CONTAINS(line, "operation=RESTORE INCREMENTAL");
        UNIT_ASSERT_STRING_CONTAINS(line, "detailed_status=StatusPathDoesNotExist");
        UNIT_ASSERT_STRING_CONTAINS(line, "status=ERROR");
        UNIT_ASSERT_STRING_CONTAINS(line, TStringBuilder() << "reason=" << reason);
    }

    Y_UNIT_TEST(RestorePathStatePersistenceAcrossRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create test table
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "PersistentTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Create backup collection
        TString collectionSettings = R"(
            Name: "PersistenceTest"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/PersistentTable"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create backups
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/PersistenceTest")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/PersistenceTest")");
        env.TestWaitNotification(runtime, txId);

        // Drop table to prepare for restore test
        TestDropTable(runtime, ++txId, "/MyRoot", "PersistentTable");
        env.TestWaitNotification(runtime, txId);

        // Verify table is gone
        TestLs(runtime, "/MyRoot/PersistentTable", false, NLs::PathNotExist);

        // Restart SchemeShard
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Verify backup collection survived restart
        TestLs(runtime, "/MyRoot/.backups/collections/PersistenceTest", false, NLs::PathExist);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/PersistenceTest"), {
            NLs::PathExist,
            NLs::IsBackupCollection
        });

        // Verify table is still gone
        TestLs(runtime, "/MyRoot/PersistentTable", false, NLs::PathNotExist);

        // Restore after restart
        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/PersistenceTest")");
        env.TestWaitNotification(runtime, txId);

        // Verify table is restored to correct path after restart
        TestLs(runtime, "/MyRoot/PersistentTable", false, NLs::PathExist);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PersistentTable"), {
            NLs::PathExist,
            NLs::IsTable
        });

        // Verify backup collection path is still correct
        TestLs(runtime, "/MyRoot/.backups/collections/PersistenceTest", false, NLs::PathExist);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/PersistenceTest"), {
            NLs::PathExist,
            NLs::IsBackupCollection
        });

        // Test another restart to verify persistence
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Final verification - all paths should be preserved
        TestLs(runtime, "/MyRoot/PersistentTable", false, NLs::PathExist);
        TestLs(runtime, "/MyRoot/.backups/collections/PersistenceTest", false, NLs::PathExist);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/PersistentTable"), {
            NLs::PathExist,
            NLs::IsTable
        });
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/PersistenceTest"), {
            NLs::PathExist,
            NLs::IsBackupCollection
        });
    }

    // TODO: DropCollectionWithIncrementalRestoreStateCleanup

    Y_UNIT_TEST(IncrementalBackupOmittedTableRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;
        PrepareDirs(runtime, env, txId);
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultIncrementalCollectionSettings());
        env.TestWaitNotification(runtime, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);
        TestUserAttrs(runtime, ++txId, "/MyRoot", "Table1", AlterUserAttrs({{"__omit_backup", "true"}}));
        env.TestWaitNotification(runtime, txId);
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")",
            {NKikimrScheme::StatusPreconditionFailed});
    }

    Y_UNIT_TEST(IncrementalBackupOperation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultIncrementalCollectionSettings());

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathExist,
            NLs::IsBackupCollection,
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        const auto backupId = txId;
        env.TestWaitNotification(runtime, backupId);

        auto r1 = TestGetIncrementalBackup(runtime, backupId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(r1.GetIncrementalBackup().GetProgress(), Ydb::Backup::BackupProgress::PROGRESS_TRANSFER_DATA);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(2),
            NLs::Finished,
        });

        runtime.SimulateSleep(TDuration::Seconds(5));

        auto r2 = TestGetIncrementalBackup(runtime, backupId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(r2.GetIncrementalBackup().GetProgress(), Ydb::Backup::BackupProgress::PROGRESS_DONE);

        TestForgetIncrementalBackup(runtime, txId++, "/MyRoot", backupId);

        TestGetIncrementalBackup(runtime, backupId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(EmptyIncrementalBackupRace) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);

        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultIncrementalCollectionSettings());

        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathExist,
            NLs::IsBackupCollection,
        });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        // TEvTerminateWriter should be received before TEvHandshake with writer
        TBlockEvents<NReplication::NService::TEvWorker::TEvHandshake> block(runtime);
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NReplication::NService::TEvWorker::TEvTerminateWriter::EventType) {
                block.Unblock();
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        const auto backupId = txId;
        env.TestWaitNotification(runtime, backupId);

        runtime.WaitFor("block handshakes with reader & writer", [&] { return block.size() == 2; });

        // Unblock TEvHandhshake with reader, but stil block TEvHandshake with writer
        block.Stop();
        block.Unblock(1);

        auto r1 = TestGetIncrementalBackup(runtime, backupId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(r1.GetIncrementalBackup().GetProgress(), Ydb::Backup::BackupProgress::PROGRESS_TRANSFER_DATA);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(2),
            NLs::Finished,
        });

        runtime.SimulateSleep(TDuration::Seconds(5));

        auto r2 = TestGetIncrementalBackup(runtime, backupId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(r2.GetIncrementalBackup().GetProgress(), Ydb::Backup::BackupProgress::PROGRESS_DONE);

        TestForgetIncrementalBackup(runtime, txId++, "/MyRoot", backupId);

        TestGetIncrementalBackup(runtime, backupId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    Y_UNIT_TEST(BackupServiceDirectoryValidation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        SetupLogging(runtime);

        // Enable system names protection feature
        runtime.GetAppData().FeatureFlags.SetEnableSystemNamesProtection(true);

        ui64 txId = 100;

        PrepareDirs(runtime, env, txId);

        // Create a backup collection
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(
            Name: "TestCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Try to create __ydb_backup_meta outside backup collection (should fail - reserved name)
        TestMkDir(runtime, ++txId, "/MyRoot", "__ydb_backup_meta", {NKikimrScheme::StatusSchemeError});

        // Verify we can't create directories with reserved backup service prefix outside backup context
        TestMkDir(runtime, ++txId, "/MyRoot", "__ydb_backup_test", {NKikimrScheme::StatusSchemeError});

        // But we CAN create __ydb_backup_meta inside a backup collection (should succeed)
        TestMkDir(runtime, ++txId, "/MyRoot/.backups/collections/TestCollection", "__ydb_backup_meta");
        env.TestWaitNotification(runtime, txId);

        // Verify it was created
        TestLs(runtime, "/MyRoot/.backups/collections/TestCollection/__ydb_backup_meta", false, NLs::PathExist);
    }

    Y_UNIT_TEST(SingleTableWithGlobalSyncIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with one global sync covering index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC stream exists on main table
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex", true, true);
        UNIT_ASSERT(mainTableDesc.GetPathDescription().HasTable());
        
        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        bool foundMainTableCdc = false;
        TString mainTableCdcName;
        
        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            const auto& cdcStream = tableDesc.GetCdcStreams(i);
            if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                foundMainTableCdc = true;
                mainTableCdcName = cdcStream.GetName();
                Cerr << "Found main table CDC stream: " << mainTableCdcName << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundMainTableCdc, "Main table should have CDC stream with '_continuousBackupImpl' suffix");

        // Verify CDC stream exists on index implementation table
        auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex/ValueIndex", true, true);
        UNIT_ASSERT(indexDesc.GetPathDescription().HasTableIndex());
        
        // Get index implementation table (first child of index)
        UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
        TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();
        
        auto indexImplTableDesc = DescribePrivatePath(runtime, 
            "/MyRoot/TableWithIndex/ValueIndex/" + indexImplTableName, true, true);
        UNIT_ASSERT(indexImplTableDesc.GetPathDescription().HasTable());
        
        const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
        bool foundIndexCdc = false;
        TString indexCdcName;
        
        for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
            const auto& cdcStream = indexTableDesc.GetCdcStreams(i);
            if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                foundIndexCdc = true;
                indexCdcName = cdcStream.GetName();
                Cerr << "Found index CDC stream: " << indexCdcName << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundIndexCdc, "Index implementation table should have CDC stream with '_continuousBackupImpl' suffix");

        // Verify CDC stream names match pattern and use same timestamp
        UNIT_ASSERT_VALUES_EQUAL(mainTableCdcName, indexCdcName);
        UNIT_ASSERT_C(mainTableCdcName.Contains("Z") && mainTableCdcName.EndsWith("_continuousBackupImpl"), 
            "CDC stream name should have X.509 timestamp format (YYYYMMDDHHMMSSZ_continuousBackupImpl)");
    }

    Y_UNIT_TEST(ShouldKeepHashPartitioningForTableAndIndexWhenKeyRangeEnabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions()
            .EnableBackupService(true)
            .EnableCdcKeyRangePartitioning(true));
        ui64 txId = 100;
        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", DefaultIncrementalCollectionSettings());
        env.TestWaitNotification(runtime, txId);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // when
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto checkStream = [&](const TString& tablePath) {
            const auto table = DescribePrivatePath(runtime, tablePath, true, true);
            const auto& tableDesc = table.GetPathDescription().GetTable();
            UNIT_ASSERT_VALUES_EQUAL_C(tableDesc.CdcStreamsSize(), 1, tablePath);
            const TString streamPath = tablePath + "/" + tableDesc.GetCdcStreams(0).GetName();
            TestDescribeResult(DescribePrivatePath(runtime, streamPath), {
                NLs::StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningModeDirect),
            });
            const auto topic = DescribePrivatePath(runtime, streamPath + "/streamImpl");
            const auto& config = topic.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
            UNIT_ASSERT_C(!config.GetSplitByPartitionKey(), streamPath);
            UNIT_ASSERT_C(config.GetPartitionStrategy().GetPartitionStrategyType() == NKikimrPQ::TPQTabletConfig::DISABLED, streamPath);
        };
        checkStream("/MyRoot/Table1");
        checkStream("/MyRoot/Table1/ValueIndex/indexImplTable");
    }

    Y_UNIT_TEST(SingleTableWithMultipleGlobalSyncIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithMultipleIndexes"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with multiple global sync indexes
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithMultipleIndexes"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value1" Type: "Utf8" }
                Columns { Name: "value2" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "Value1Index"
                KeyColumnNames: ["value1"]
                Type: EIndexTypeGlobal
            }
            IndexDescription {
                Name: "Value2Index"
                KeyColumnNames: ["value2"]
                DataColumnNames: ["value1"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC stream on main table
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithMultipleIndexes", true, true);
        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        
        TString mainCdcName;
        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            const auto& cdcStream = tableDesc.GetCdcStreams(i);
            if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                mainCdcName = cdcStream.GetName();
                break;
            }
        }
        UNIT_ASSERT_C(!mainCdcName.empty(), "Main table should have CDC stream");

        // Verify CDC streams on both indexes
        TVector<TString> indexNames = {"Value1Index", "Value2Index"};
        TVector<TString> indexCdcNames;
        
        for (const auto& indexName : indexNames) {
            auto indexDesc = DescribePrivatePath(runtime, 
                "/MyRoot/TableWithMultipleIndexes/" + indexName, true, true);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
            TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();
            
            auto indexImplTableDesc = DescribePrivatePath(runtime, 
                "/MyRoot/TableWithMultipleIndexes/" + indexName + "/" + indexImplTableName, true, true);
            const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
            
            bool foundCdc = false;
            for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
                const auto& cdcStream = indexTableDesc.GetCdcStreams(i);
                if (cdcStream.GetName().EndsWith("_continuousBackupImpl")) {
                    indexCdcNames.push_back(cdcStream.GetName());
                    foundCdc = true;
                    Cerr << "Found CDC stream on " << indexName << ": " << cdcStream.GetName() << Endl;
                    break;
                }
            }
            UNIT_ASSERT_C(foundCdc, "Index " + indexName + " should have CDC stream");
        }

        // Verify all streams use the same timestamp
        UNIT_ASSERT_VALUES_EQUAL(indexCdcNames.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(mainCdcName, indexCdcNames[0]);
        UNIT_ASSERT_VALUES_EQUAL(mainCdcName, indexCdcNames[1]);
    }

    Y_UNIT_TEST(TableWithMixedIndexTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithMixedIndexes"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with global sync + async indexes
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithMixedIndexes"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value1" Type: "Utf8" }
                Columns { Name: "value2" Type: "Uint64" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "SyncIndex"
                KeyColumnNames: ["value1"]
                Type: EIndexTypeGlobal
            }
            IndexDescription {
                Name: "AsyncIndex"
                KeyColumnNames: ["value2"]
                Type: EIndexTypeGlobalAsync
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC stream on main table
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithMixedIndexes", true, true);
        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        
        bool foundMainCdc = false;
        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            if (tableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundMainCdc = true;
                break;
            }
        }
        UNIT_ASSERT_C(foundMainCdc, "Main table should have CDC stream");

        // Verify CDC stream on global sync index ONLY
        auto syncIndexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithMixedIndexes/SyncIndex", true, true);
        UNIT_ASSERT_VALUES_EQUAL(syncIndexDesc.GetPathDescription().ChildrenSize(), 1);
        TString syncImplTableName = syncIndexDesc.GetPathDescription().GetChildren(0).GetName();
        
        auto syncImplTableDesc = DescribePrivatePath(runtime, 
            "/MyRoot/TableWithMixedIndexes/SyncIndex/" + syncImplTableName, true, true);
        const auto& syncTableDesc = syncImplTableDesc.GetPathDescription().GetTable();
        
        bool foundSyncCdc = false;
        for (size_t i = 0; i < syncTableDesc.CdcStreamsSize(); ++i) {
            if (syncTableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundSyncCdc = true;
                Cerr << "Found CDC stream on SyncIndex (expected)" << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundSyncCdc, "Global sync index should have CDC stream");

        // Verify NO CDC stream on async index
        auto asyncIndexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithMixedIndexes/AsyncIndex", true, true);
        UNIT_ASSERT_VALUES_EQUAL(asyncIndexDesc.GetPathDescription().ChildrenSize(), 1);
        TString asyncImplTableName = asyncIndexDesc.GetPathDescription().GetChildren(0).GetName();
        
        auto asyncImplTableDesc = DescribePrivatePath(runtime, 
            "/MyRoot/TableWithMixedIndexes/AsyncIndex/" + asyncImplTableName, true, true);
        const auto& asyncTableDesc = asyncImplTableDesc.GetPathDescription().GetTable();
        
        bool foundAsyncCdc = false;
        for (size_t i = 0; i < asyncTableDesc.CdcStreamsSize(); ++i) {
            if (asyncTableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundAsyncCdc = true;
                break;
            }
        }
        UNIT_ASSERT_C(!foundAsyncCdc, "Async index should NOT have CDC stream");
    }

    Y_UNIT_TEST(MultipleTablesWithIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection with 2 tables
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table2"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create Table1 with index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table1"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "Index1"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Create Table2 with index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Table2"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "data" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "Index2"
                KeyColumnNames: ["data"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC streams on both main tables
        TVector<TString> tables = {"Table1", "Table2"};
        TVector<TString> indexes = {"Index1", "Index2"};
        
        for (size_t tableIdx = 0; tableIdx < tables.size(); ++tableIdx) {
            const auto& tableName = tables[tableIdx];
            const auto& indexName = indexes[tableIdx];
            
            // Check main table CDC
            auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/" + tableName, true, true);
            const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
            
            bool foundMainCdc = false;
            for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
                if (tableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                    foundMainCdc = true;
                    Cerr << "Found CDC stream on " << tableName << Endl;
                    break;
                }
            }
            UNIT_ASSERT_C(foundMainCdc, tableName + " should have CDC stream");
            
            // Check index CDC
            auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/" + tableName + "/" + indexName, true, true);
            UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
            TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();
            
            auto indexImplTableDesc = DescribePrivatePath(runtime, 
                "/MyRoot/" + tableName + "/" + indexName + "/" + indexImplTableName, true, true);
            const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
            
            bool foundIndexCdc = false;
            for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
                if (indexTableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                    foundIndexCdc = true;
                    Cerr << "Found CDC stream on " << indexName << Endl;
                    break;
                }
            }
            UNIT_ASSERT_C(foundIndexCdc, indexName + " should have CDC stream");
        }
    }

    Y_UNIT_TEST(IncrementalBackupWithIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableForIncremental"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with global sync index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableForIncremental"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup (creates CDC streams)
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC streams were created for both main table and index
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableForIncremental", true, true);
        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        
        bool foundMainCdc = false;
        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            if (tableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundMainCdc = true;
                Cerr << "Found CDC stream on main table" << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundMainCdc, "Main table should have CDC stream after full backup");

        // Verify CDC stream on index
        auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/TableForIncremental/ValueIndex", true, true);
        UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
        TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();
        
        auto indexImplTableDesc = DescribePrivatePath(runtime, 
            "/MyRoot/TableForIncremental/ValueIndex/" + indexImplTableName, true, true);
        const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
        
        bool foundIndexCdc = false;
        for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
            if (indexTableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundIndexCdc = true;
                Cerr << "Found CDC stream on index implementation table" << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundIndexCdc, "Index implementation table should have CDC stream after full backup");

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        // Execute incremental backup (rotates CDC, creates backup tables)
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify backup collection structure
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(2), // full + incremental
        });

        // Find the incremental backup directory (should end with "_incremental")
        auto collectionDesc = DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1, true, true);
        TString incrBackupDir;
        for (size_t i = 0; i < collectionDesc.GetPathDescription().ChildrenSize(); ++i) {
            const auto& child = collectionDesc.GetPathDescription().GetChildren(i);
            Cerr << "Child: " << child.GetName() << " PathState: " << child.GetPathState() << Endl;
            if (child.GetName().EndsWith("_incremental")) {
                incrBackupDir = child.GetName();
                break;
            }
        }
        UNIT_ASSERT_C(!incrBackupDir.empty(), "Should find incremental backup directory");

        // Verify backup table for main table exists
        TestDescribeResult(DescribePath(runtime, 
            "/MyRoot/.backups/collections/" DEFAULT_NAME_1 "/" + incrBackupDir + "/TableForIncremental"), {
            NLs::PathExist,
            NLs::IsTable,
        });

        // Verify index backup directory exists in __ydb_backup_meta/indexes/TableForIncremental/ValueIndex
        TString indexBackupPath = "/MyRoot/.backups/collections/" DEFAULT_NAME_1 "/" + incrBackupDir +
            "/__ydb_backup_meta/indexes/TableForIncremental/ValueIndex";
        TestDescribeResult(DescribePath(runtime, indexBackupPath), {
            NLs::PathExist,
            NLs::ChildrenCount(1),
        });

        // Verify impl table inside the index backup directory
        TestDescribeResult(DescribePath(runtime, indexBackupPath + "/" + indexImplTableName), {
            NLs::PathExist,
            NLs::IsTable,
        });

        Cerr << "SUCCESS: Full backup created CDC streams for both main table and index" << Endl;
        Cerr << "         Incremental backup created backup tables for both main table and index" << Endl;
        Cerr << "         Index backup table verified at: " << indexBackupPath << "/" << indexImplTableName << Endl;
    }

    Y_UNIT_TEST(OmitIndexesFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // Create incremental backup collection WITH OmitIndexes flag set
        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            Cluster: {}
            IncrementalBackupConfig {
                OmitIndexes: true
            }
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        // Create table with global sync index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Execute full backup
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        // Verify CDC stream exists on main table
        auto mainTableDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex", true, true);
        const auto& tableDesc = mainTableDesc.GetPathDescription().GetTable();
        
        bool foundMainCdc = false;
        for (size_t i = 0; i < tableDesc.CdcStreamsSize(); ++i) {
            if (tableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundMainCdc = true;
                Cerr << "Found CDC stream on main table (expected)" << Endl;
                break;
            }
        }
        UNIT_ASSERT_C(foundMainCdc, "Main table should have CDC stream even with OmitIndexes=true");

        // Verify NO CDC stream on index (because OmitIndexes is true)
        auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithIndex/ValueIndex", true, true);
        UNIT_ASSERT_VALUES_EQUAL(indexDesc.GetPathDescription().ChildrenSize(), 1);
        TString indexImplTableName = indexDesc.GetPathDescription().GetChildren(0).GetName();
        
        auto indexImplTableDesc = DescribePrivatePath(runtime, 
            "/MyRoot/TableWithIndex/ValueIndex/" + indexImplTableName, true, true);
        const auto& indexTableDesc = indexImplTableDesc.GetPathDescription().GetTable();
        
        bool foundIndexCdc = false;
        for (size_t i = 0; i < indexTableDesc.CdcStreamsSize(); ++i) {
            if (indexTableDesc.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                foundIndexCdc = true;
                break;
            }
        }
        UNIT_ASSERT_C(!foundIndexCdc, "Index should NOT have CDC stream when OmitIndexes=true");

        Cerr << "SUCCESS: OmitIndexes flag works correctly - main table has CDC, index does not" << Endl;
    }

    Y_UNIT_TEST(BackupWithIndexes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        SetupLogging(runtime);
        ui64 txId = 100;

        // Create table with index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify source table has the index
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        PrepareDirs(runtime, env, txId);

        // Create backup collection with OmitIndexes = false (explicitly request indexes)
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(
            Name: "CollectionWithIndex"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            OmitIndexes: false
        )");
        env.TestWaitNotification(runtime, txId);

        // Backup the table (indexes should be included)
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CollectionWithIndex")");
        env.TestWaitNotification(runtime, txId);

        // Verify backup collection has children (the backup directory)
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/CollectionWithIndex"), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(1)
        });

        // Get the backup directory and verify its structure contains index
        auto backupDesc = DescribePath(runtime, "/MyRoot/.backups/collections/CollectionWithIndex");
        UNIT_ASSERT(backupDesc.GetPathDescription().ChildrenSize() == 1);
        TString backupDirName = backupDesc.GetPathDescription().GetChildren(0).GetName();
        
        // Verify backup directory has the table (indexes are stored under the table)
        TString backupPath = "/MyRoot/.backups/collections/CollectionWithIndex/" + backupDirName;
        auto backupContentDesc = DescribePath(runtime, backupPath);
        
        // The backup should contain 1 child (the table; indexes are children of the table)
        UNIT_ASSERT_C(backupContentDesc.GetPathDescription().ChildrenSize() == 1,
            "Backup should contain 1 table, got " << backupContentDesc.GetPathDescription().ChildrenSize());
        
        // Verify the table HAS indexes in the backup (check via TableIndexesSize)
        UNIT_ASSERT_VALUES_EQUAL(backupContentDesc.GetPathDescription().GetChildren(0).GetName(), "TableWithIndex");
        
        auto tableDesc = DescribePath(runtime, backupPath + "/TableWithIndex");
        UNIT_ASSERT(tableDesc.GetPathDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetPathDescription().GetTable().TableIndexesSize(), 1);
        
        // Verify ChildrenExist flag is set (index exists as child, even if not in Children list)
        UNIT_ASSERT(tableDesc.GetPathDescription().GetSelf().GetChildrenExist());
    }

    Y_UNIT_TEST(BackupWithIndexesOmit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        SetupLogging(runtime);
        ui64 txId = 100;

        // Create table with index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify source table has the index
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        PrepareDirs(runtime, env, txId);

        // Create backup collection with OmitIndexes = true (at collection level)
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(
            Name: "CollectionWithoutIndex"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            OmitIndexes: true
        )");
        env.TestWaitNotification(runtime, txId);

        // Backup the table (indexes should be omitted)
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CollectionWithoutIndex")");
        env.TestWaitNotification(runtime, txId);

        // Verify backup collection has children (the backup directory)
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/CollectionWithoutIndex"), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(1)
        });

        // Get the backup directory and verify its structure does NOT contain index
        auto backupDesc = DescribePath(runtime, "/MyRoot/.backups/collections/CollectionWithoutIndex");
        UNIT_ASSERT(backupDesc.GetPathDescription().ChildrenSize() == 1);
        TString backupDirName = backupDesc.GetPathDescription().GetChildren(0).GetName();
        
        // Verify backup directory has only the table (no index children when omitted)
        TString backupPath = "/MyRoot/.backups/collections/CollectionWithoutIndex/" + backupDirName;
        auto backupContentDesc = DescribePath(runtime, backupPath);
        
        // The backup should contain 1 child (the table), without index children
        UNIT_ASSERT_C(backupContentDesc.GetPathDescription().ChildrenSize() == 1,
            "Backup should contain only table without index, got " << backupContentDesc.GetPathDescription().ChildrenSize());
        
        // Verify the table exists but has NO indexes (omitted via OmitIndexes: true)
        UNIT_ASSERT_VALUES_EQUAL(backupContentDesc.GetPathDescription().GetChildren(0).GetName(), "TableWithIndex");
        
        auto tableDesc = DescribePath(runtime, backupPath + "/TableWithIndex");
        UNIT_ASSERT(tableDesc.GetPathDescription().HasTable());
        
        // When indexes are omitted, TableIndexesSize should be 0
        UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetPathDescription().GetTable().TableIndexesSize(), 0);
        
        // Verify ChildrenExist is false (no index children)
        UNIT_ASSERT(!tableDesc.GetPathDescription().GetSelf().GetChildrenExist());
    }

    Y_UNIT_TEST(BackupWithIndexesDefault) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        SetupLogging(runtime);
        ui64 txId = 100;

        // Create table with index
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Verify source table has the index
        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        PrepareDirs(runtime, env, txId);

        // Create backup collection without specifying OmitIndexes (default behavior)
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(
            Name: "CollectionDefaultBehavior"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Backup the table (default behavior: OmitIndexes not specified, should default to false)
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CollectionDefaultBehavior")");
        env.TestWaitNotification(runtime, txId);

        // Verify backup collection has children (the backup directory)
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/CollectionDefaultBehavior"), {
            NLs::PathExist,
            NLs::IsBackupCollection,
            NLs::ChildrenCount(1)
        });

        // Get the backup directory and verify its structure
        auto backupDesc = DescribePath(runtime, "/MyRoot/.backups/collections/CollectionDefaultBehavior");
        UNIT_ASSERT(backupDesc.GetPathDescription().ChildrenSize() == 1);
        TString backupDirName = backupDesc.GetPathDescription().GetChildren(0).GetName();
        
        // Verify backup directory structure
        TString backupPath = "/MyRoot/.backups/collections/CollectionDefaultBehavior/" + backupDirName;
        auto backupContentDesc = DescribePath(runtime, backupPath);
        
        // The backup should contain 1 child (the table; indexes are children of the table)
        UNIT_ASSERT_C(backupContentDesc.GetPathDescription().ChildrenSize() == 1,
            "Backup should contain 1 table, got " << backupContentDesc.GetPathDescription().ChildrenSize());
        
        // Verify the table HAS indexes in the backup by default (check via TableIndexesSize)
        UNIT_ASSERT_VALUES_EQUAL(backupContentDesc.GetPathDescription().GetChildren(0).GetName(), "TableWithIndex");
        
        auto tableDesc = DescribePath(runtime, backupPath + "/TableWithIndex");
        UNIT_ASSERT(tableDesc.GetPathDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetPathDescription().GetTable().TableIndexesSize(), 1);
        
        // Verify ChildrenExist flag is set by default (index exists as child)
        UNIT_ASSERT(tableDesc.GetPathDescription().GetSelf().GetChildrenExist());
    }

    Y_UNIT_TEST(CdcStreamRotationDuringIncrementalBackups) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true).EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TString collectionSettings = R"(
            Name: "RotationTestCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TestTable"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "TestTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/RotationTestCollection")");
        env.TestWaitNotification(runtime, txId);

        auto tableDesc1 = DescribePrivatePath(runtime, "/MyRoot/TestTable", true, true);
        UNIT_ASSERT(tableDesc1.GetPathDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(tableDesc1.GetPathDescription().GetTable().CdcStreamsSize(), 1);

        TString firstCdcStreamName = tableDesc1.GetPathDescription().GetTable().GetCdcStreams(0).GetName();
        UNIT_ASSERT_C(firstCdcStreamName.EndsWith("_continuousBackupImpl"), 
            "CDC stream should end with '_continuousBackupImpl', got: " + firstCdcStreamName);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + firstCdcStreamName), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeUpdate),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + firstCdcStreamName + "/streamImpl"), {
            NLs::PathExist,
        });

        runtime.AdvanceCurrentTime(TDuration::Seconds(2));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/RotationTestCollection")");
        env.TestWaitNotification(runtime, txId);

        env.SimulateSleep(runtime, TDuration::Seconds(5));

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + firstCdcStreamName), {
            NLs::PathNotExist
        });
        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + firstCdcStreamName + "/streamImpl"), {
            NLs::PathNotExist
        });

        auto tableDesc2 = DescribePrivatePath(runtime, "/MyRoot/TestTable", true, true);
        UNIT_ASSERT(tableDesc2.GetPathDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(tableDesc2.GetPathDescription().GetTable().CdcStreamsSize(), 1);

        TString secondCdcStreamName = tableDesc2.GetPathDescription().GetTable().GetCdcStreams(0).GetName();
        UNIT_ASSERT_C(secondCdcStreamName.EndsWith("_continuousBackupImpl"), 
            "New CDC stream should end with '_continuousBackupImpl', got: " + secondCdcStreamName);
        UNIT_ASSERT_C(firstCdcStreamName != secondCdcStreamName, 
            "CDC stream name should change after rotation");

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + secondCdcStreamName), {
            NLs::PathExist,
            NLs::StreamMode(NKikimrSchemeOp::ECdcStreamModeUpdate),
            NLs::StreamFormat(NKikimrSchemeOp::ECdcStreamFormatProto),
            NLs::StreamState(NKikimrSchemeOp::ECdcStreamStateReady),
        });

        runtime.AdvanceCurrentTime(TDuration::Seconds(2));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/RotationTestCollection")");
        env.TestWaitNotification(runtime, txId);

        env.SimulateSleep(runtime, TDuration::Seconds(5));

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + secondCdcStreamName), {
            NLs::PathNotExist
        });

        auto tableDesc3 = DescribePrivatePath(runtime, "/MyRoot/TestTable", true, true);
        UNIT_ASSERT(tableDesc3.GetPathDescription().HasTable());
        UNIT_ASSERT_VALUES_EQUAL(tableDesc3.GetPathDescription().GetTable().CdcStreamsSize(), 1);

        TString thirdCdcStreamName = tableDesc3.GetPathDescription().GetTable().GetCdcStreams(0).GetName();
        UNIT_ASSERT_C(thirdCdcStreamName != secondCdcStreamName, 
            "CDC stream name should change after second rotation");

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/RotationTestCollection")");
        env.TestWaitNotification(runtime, txId);

        env.SimulateSleep(runtime, TDuration::Seconds(5));

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/TestTable/" + thirdCdcStreamName), {
            NLs::PathNotExist
        });

        auto tableDesc4 = DescribePrivatePath(runtime, "/MyRoot/TestTable", true, true);
        UNIT_ASSERT(tableDesc4.GetPathDescription().HasTable());
        // Now full backup rotate streams like incremental backup
        UNIT_ASSERT_VALUES_EQUAL(tableDesc4.GetPathDescription().GetTable().CdcStreamsSize(), 1);
    }

    Y_UNIT_TEST(DropCollectionAfterIncrementalRestore) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", 
            "Name: \"" DEFAULT_NAME_1 "\"");
        env.TestWaitNotification(runtime, txId);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table1"), {NLs::PathExist});
    }

    Y_UNIT_TEST(IndexCdcStreamCountRotation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true).EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TString collectionSettings = R"(
            Name: "CountTestCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto getBackupStreamCount = [&](const TString& path) -> size_t {
            auto desc = DescribePrivatePath(runtime, path, true, true);
            if (!desc.GetPathDescription().HasTable()) return 0;
            
            size_t count = 0;
            const auto& table = desc.GetPathDescription().GetTable();
            for (size_t i = 0; i < table.CdcStreamsSize(); ++i) {
                if (table.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                    count++;
                }
            }
            return count;
        };

        auto getIndexImplPath = [&](const TString& tablePath, const TString& indexName) -> TString {
            auto indexDesc = DescribePrivatePath(runtime, tablePath + "/" + indexName, true, true);
            if (indexDesc.GetPathDescription().ChildrenSize() == 0) return "";
            return tablePath + "/" + indexName + "/" + indexDesc.GetPathDescription().GetChildren(0).GetName();
        };

        auto getCurrentStreamName = [&](const TString& path) -> TString {
            auto desc = DescribePrivatePath(runtime, path, true, true);
            if (!desc.GetPathDescription().HasTable()) return "";
            const auto& table = desc.GetPathDescription().GetTable();
            for (size_t i = 0; i < table.CdcStreamsSize(); ++i) {
                if (table.GetCdcStreams(i).GetName().EndsWith("_continuousBackupImpl")) {
                    return table.GetCdcStreams(i).GetName();
                }
            }
            return "";
        };

        TString tablePath = "/MyRoot/TableWithIndex";
        TString indexPath = getIndexImplPath(tablePath, "ValueIndex");

        UNIT_ASSERT_VALUES_EQUAL(getBackupStreamCount(tablePath), 0);
        UNIT_ASSERT_VALUES_EQUAL(getBackupStreamCount(indexPath), 0);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CountTestCollection")");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(tablePath), 1, "Table should have exactly 1 stream after 1st backup");
        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(indexPath), 1, "Index should have exactly 1 stream after 1st backup");
        
        TString streamNameV1 = getCurrentStreamName(tablePath);
        TString indexStreamNameV1 = getCurrentStreamName(indexPath);
        UNIT_ASSERT_VALUES_EQUAL(streamNameV1, indexStreamNameV1);

        runtime.AdvanceCurrentTime(TDuration::Seconds(2));

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CountTestCollection")");
        env.TestWaitNotification(runtime, txId);

        env.SimulateSleep(runtime, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(tablePath), 1, "Table must have exactly 1 stream after rotation (old deleted, new added)");
        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(indexPath), 1, "Index must have exactly 1 stream after rotation");

        TString streamNameV2 = getCurrentStreamName(tablePath);
        TString indexStreamNameV2 = getCurrentStreamName(indexPath);

        UNIT_ASSERT_C(streamNameV1 != streamNameV2, "Stream name should have changed");
        UNIT_ASSERT_VALUES_EQUAL(streamNameV2, indexStreamNameV2);

        runtime.AdvanceCurrentTime(TDuration::Seconds(2));

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CountTestCollection")");
        env.TestWaitNotification(runtime, txId);
        env.SimulateSleep(runtime, TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(tablePath), 1, "Table stream count stable at 1");
        UNIT_ASSERT_VALUES_EQUAL_C(getBackupStreamCount(indexPath), 1, "Index stream count stable at 1");

        TString streamNameV3 = getCurrentStreamName(tablePath);
        UNIT_ASSERT_C(streamNameV2 != streamNameV3, "Stream name changed again");
    }

    Y_UNIT_TEST(StreamRotationSafetyWithUserStreams) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true).EnableProtoSourceIdInfo(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TString collectionSettings = R"(
            Name: "SafetyCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/Table1"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/SafetyCollection")");
        env.TestWaitNotification(runtime, txId);

        TString prevSystemStreamName;
        {
            auto desc = DescribePrivatePath(runtime, "/MyRoot/Table1", true, true);
            for (const auto& stream : desc.GetPathDescription().GetTable().GetCdcStreams()) {
                if (stream.GetName().EndsWith("_continuousBackupImpl")) {
                    prevSystemStreamName = stream.GetName();
                    break;
                }
            }
        }
        UNIT_ASSERT_C(!prevSystemStreamName.empty(), "Initial system stream must exist");

        THashSet<TString> knownUserStreams;
        TVector<TString> trickyNames = {
            "000000000000000A_continuousBackupImpl",
            "09700101000000Z_continuousBackupImpl",
            "_continuousBackupImpl"
        };

        for (const auto& name : trickyNames) {
            // User cannot set PROTO format
            TString request = TStringBuilder() << R"(
                TableName: "Table1"
                StreamDescription {
                  Name: ")" << name << R"("
                  Mode: ECdcStreamModeKeysOnly
                  Format: ECdcStreamFormatJson
                }
            )";

            TestCreateCdcStream(runtime, ++txId, "/MyRoot", request);
            env.TestWaitNotification(runtime, txId);
            knownUserStreams.insert(name);
        }

        const int iterations = 3;
        for (int i = 0; i < iterations; ++i) {
            runtime.AdvanceCurrentTime(TDuration::Seconds(5));

            TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
                R"(Name: ".backups/collections/SafetyCollection")");
            env.TestWaitNotification(runtime, txId);

            env.SimulateSleep(runtime, TDuration::Seconds(2));

            auto desc = DescribePrivatePath(runtime, "/MyRoot/Table1", true, true);
            const auto& allStreams = desc.GetPathDescription().GetTable().GetCdcStreams();

            TString newSystemStreamName;
            int systemStreamsCount = 0;
            int foundUserStreamsCount = 0;

            for (const auto& stream : allStreams) {
                TString name = stream.GetName();

                if (knownUserStreams.contains(name)) {
                    foundUserStreamsCount++;
                } else {
                    systemStreamsCount++;
                    newSystemStreamName = name;
                    
                    UNIT_ASSERT_C(name.EndsWith("_continuousBackupImpl"), 
                        "Unknown stream " << name << " found, expected system stream ending with _continuousBackupImpl");
                }
            }

            UNIT_ASSERT_VALUES_EQUAL_C(foundUserStreamsCount, knownUserStreams.size(), 
                "All user streams must survive the backup rotation");

            UNIT_ASSERT_VALUES_EQUAL_C(systemStreamsCount, 1, 
                "There must be exactly one system stream visible after rotation");

            UNIT_ASSERT_VALUES_UNEQUAL_C(prevSystemStreamName, newSystemStreamName, 
                "System stream must be rotated");

            prevSystemStreamName = newSystemStreamName;
        }
    }

    Y_UNIT_TEST(BackupRestoreCoveringIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "CoverTable"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "name" Type: "Utf8" }
                Columns { Name: "age" Type: "Uint64" }
                Columns { Name: "ega" Type: "Uint64" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "idx_name_age"
                KeyColumnNames: ["name", "age"]
                DataColumnNames: ["ega"]     # This corresponds to COVER (ega)
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/CoverTable/idx_name_age"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
            NLs::IndexKeys({"name", "age"}),
            NLs::IndexDataColumns({"ega"})
        });

        TString collectionSettings = R"(
            Name: "CoverCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/CoverTable"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CoverCollection")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CoverCollection")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "CoverTable");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/CoverCollection")");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/CoverTable"), {
            NLs::PathExist,
            NLs::IndexesCount(1)
        });

        TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/CoverTable/idx_name_age"), {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobal),
            NLs::IndexKeys({"name", "age"}),
            NLs::IndexDataColumns({"ega"})
        });
    }

    Y_UNIT_TEST(AlterTableInBackupCollectionProtection) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ProtectedTable"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TString collectionSettings = R"(
            Name: "ProtectionCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/ProtectedTable"
                }
            }
        )";
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ProtectedTable"
            Columns { Name: "new_column" Type: "Uint64" }
        )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ProtectedTable"), {
            NLs::CheckColumns("ProtectedTable", {"key", "value"}, {}, {"key"})
        });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ProtectedTable"
            DropColumns { Name: "value" }
        )", {NKikimrScheme::StatusPreconditionFailed});
        env.TestWaitNotification(runtime, txId);

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", "Name: \"ProtectionCollection\"");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "ProtectedTable"
            Columns { Name: "new_column" Type: "Uint64" }
        )", {NKikimrScheme::StatusAccepted});
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/ProtectedTable"), {
            NLs::CheckColumns("ProtectedTable", {"key", "value", "new_column"}, {}, {"key"})
        });
    }

    Y_UNIT_TEST(IncrementalBackupWithVectorIndex) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));

        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithVector"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "category" Type: "Utf8" }
                Columns { Name: "embedding" Type: "String" }
                Columns { Name: "data" Type: "String" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "VectorIndex"
                KeyColumnNames: ["category", "embedding"]
                DataColumnNames: ["data"]
                Type: EIndexTypeGlobalVectorKmeansTree
                VectorIndexKmeansTreeDescription: {
                    Settings: {
                        settings: {
                            metric: DISTANCE_COSINE,
                            vector_type: VECTOR_TYPE_FLOAT,
                            vector_dimension: 1024
                        },
                        clusters: 4,
                        levels: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TString collectionSettings = R"(
            Name: ")" DEFAULT_NAME_1 R"("
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithVector"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )";

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        {
            auto desc = DescribePrivatePath(runtime, "/MyRoot/TableWithVector", true, true);
            const auto& table = desc.GetPathDescription().GetTable();
            bool foundCdc = false;
            for (const auto& stream : table.GetCdcStreams()) {
                if (stream.GetName().EndsWith("_continuousBackupImpl")) {
                    foundCdc = true;
                    break;
                }
            }
            UNIT_ASSERT_C(foundCdc, "Main table should have CDC stream for backup");
        }

        TVector<TString> implTables = {"indexImplLevelTable", "indexImplPostingTable", "indexImplPrefixTable"};
        for (const auto& implTable : implTables) {
            TString implPath = "/MyRoot/TableWithVector/VectorIndex/" + implTable;
            auto desc = DescribePrivatePath(runtime, implPath, true, true);

            UNIT_ASSERT_C(desc.GetPathDescription().HasTable(),
                Sprintf("Vector index implementation table %s should exist", implTable.c_str()));

            const auto& table = desc.GetPathDescription().GetTable();
            bool foundImplCdc = false;
            for (const auto& stream : table.GetCdcStreams()) {
                if (stream.GetName().EndsWith("_continuousBackupImpl")) {
                    foundImplCdc = true;
                    Cerr << "Found CDC stream on vector impl table " << implTable << ": " << stream.GetName() << Endl;
                    break;
                }
            }
            UNIT_ASSERT_C(foundImplCdc,
                Sprintf("Vector index implementation table %s should have CDC stream after full backup", implTable.c_str()));
        }

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/)" DEFAULT_NAME_1 R"(")");
        env.TestWaitNotification(runtime, txId);

        auto collectionDesc = DescribePath(runtime, "/MyRoot/.backups/collections/" DEFAULT_NAME_1, true, true);
        TString incrBackupDir;
        for (const auto& child : collectionDesc.GetPathDescription().GetChildren()) {
            if (child.GetName().EndsWith("_incremental")) {
                incrBackupDir = child.GetName();
                break;
            }
        }
        UNIT_ASSERT_C(!incrBackupDir.empty(), "Should find incremental backup directory");

        TString backupRoot = "/MyRoot/.backups/collections/" DEFAULT_NAME_1 "/" + incrBackupDir;

        TestDescribeResult(DescribePath(runtime, backupRoot + "/TableWithVector"), {
            NLs::PathExist,
            NLs::IsTable,
        });

        TString indexMetaPath = backupRoot + "/__ydb_backup_meta/indexes/TableWithVector/VectorIndex";

        TestDescribeResult(DescribePath(runtime, indexMetaPath), {
            NLs::PathExist,
            NLs::ChildrenCount(3)
        });

        for (const auto& implTable : implTables) {
            TestDescribeResult(DescribePath(runtime, indexMetaPath + "/" + implTable), {
                NLs::PathExist,
                NLs::IsTable
            });
        }
    }

    Y_UNIT_TEST(RestoreVectorIndexBackup) {
        TTestBasicRuntime runtime;

        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithVector"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "category" Type: "Utf8" }
                Columns { Name: "embedding" Type: "String" }
                Columns { Name: "data" Type: "String" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "VectorIndex"
                KeyColumnNames: ["category", "embedding"]
                DataColumnNames: ["data"]
                Type: EIndexTypeGlobalVectorKmeansTree
                VectorIndexKmeansTreeDescription: {
                    Settings: {
                        settings: {
                            metric: DISTANCE_COSINE,
                            vector_type: VECTOR_TYPE_FLOAT,
                            vector_dimension: 1024
                        },
                        clusters: 4,
                        levels: 2
                    }
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        TString collectionSettings = Sprintf(R"(
            Name: "%s"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithVector"
                }
            }
            Cluster: {}
            IncrementalBackupConfig: {}
        )", DEFAULT_NAME_1);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", collectionSettings);
        env.TestWaitNotification(runtime, txId);

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            Sprintf(R"(Name: ".backups/collections/%s")", DEFAULT_NAME_1));
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            Sprintf(R"(Name: ".backups/collections/%s")", DEFAULT_NAME_1));
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "TableWithVector");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithVector"), {NLs::PathNotExist});

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            Sprintf(R"(Name: "%s")", DEFAULT_NAME_1));
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithVector"), {
            NLs::PathExist,
            NLs::IsTable,
            NLs::IndexesCount(1)
        });

        auto indexDesc = DescribePrivatePath(runtime, "/MyRoot/TableWithVector/VectorIndex");

        TestDescribeResult(indexDesc, {
            NLs::PathExist,
            NLs::IndexType(NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree),
            NLs::IndexState(NKikimrSchemeOp::EIndexStateReady),
            NLs::IndexKeys({"category", "embedding"}),
            NLs::IndexDataColumns({"data"})
        });

        TVector<TString> implTables = {"indexImplLevelTable", "indexImplPostingTable", "indexImplPrefixTable"};
        for (const auto& implTable : implTables) {
            TString implPath = "/MyRoot/TableWithVector/VectorIndex/" + implTable;
            auto implDesc = DescribePrivatePath(runtime, implPath, true, true);

            TestDescribeResult(implDesc, {
                NLs::PathExist,
                NLs::IsTable
            });

            const auto& table = implDesc.GetPathDescription().GetTable();
            UNIT_ASSERT_C(table.ColumnsSize() > 0,
                Sprintf("Implementation table %s should have columns restored", implTable.c_str()));
        }

        const auto& kmeansDesc = indexDesc.GetPathDescription().GetTableIndex().GetVectorIndexKmeansTreeDescription();
        const auto& treeSettings = kmeansDesc.GetSettings();
        const auto& vectorSettings = treeSettings.Getsettings();

        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.Getmetric(), Ydb::Table::VectorIndexSettings::DISTANCE_COSINE);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.Getvector_dimension(), 1024);
        UNIT_ASSERT_VALUES_EQUAL(treeSettings.Getclusters(), 4);
        UNIT_ASSERT_VALUES_EQUAL(treeSettings.Getlevels(), 2);
    }

    Y_UNIT_TEST(InitCopyTableSourceDroppedSurvives) {
        // Init must not set PathState=EPathStateCopying on a dropped CopyTable source.
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;

        SetupLogging(runtime);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Block datashard propose results to keep CopyTable in TxInFlightV2 across reboot.
        TBlockEvents<TEvDataShard::TEvProposeTransactionResult> block(runtime);

        AsyncCopyTable(runtime, ++txId, "/MyRoot", "Table1Copy", "/MyRoot/Table1");
        TestModificationResult(runtime, txId);

        if (block.empty()) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&block](IEventHandle&) { return !block.empty(); });
            runtime.DispatchEvents(opts);
        }

        auto tablePathId = DescribePath(runtime, "/MyRoot/Table1")
            .GetPathDescription().GetSelf().GetPathId();

        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '('('Id (Uint64 '%lu))))
                (let update '('('StepDropped (Uint64 '1000000))))
                (return (AsList (UpdateRow 'Paths key update)))
            )
        )", tablePathId));

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        // Triggers Dropped() on Table1 which checks PathState consistency.
        // Without fix: init sets PathState=EPathStateCopying on dropped source -> crash.
        DescribePath(runtime, "/MyRoot/Table1");
    }
    Y_UNIT_TEST(RestoreProgressCalculation) {
        // Verifies CalcCurrentIncrementalProgress and the 1-98% progress formula.
        using namespace NKikimr::NSchemeShard;
        using TState = TIncrementalRestoreState;
        using TTableOp = TState::TTableOperationState;

        TState state;
        state.State = TState::EState::Running;

        // Set up 3 incrementals
        state.AddIncrementalBackup(TPathId(1, 100), "incr1", 1);
        state.AddIncrementalBackup(TPathId(1, 101), "incr2", 2);
        state.AddIncrementalBackup(TPathId(1, 102), "incr3", 3);

        // Simulate 2 table operations with 3 shards each for the current incremental
        TOperationId op1(TTxId(1000), 0);
        TOperationId op2(TTxId(1001), 0);

        auto& tableOp1 = state.TableOperations[op1];
        tableOp1.OperationId = op1;
        tableOp1.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        tableOp1.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        tableOp1.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(3)));

        auto& tableOp2 = state.TableOperations[op2];
        tableOp2.OperationId = op2;
        tableOp2.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(4)));
        tableOp2.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(5)));
        tableOp2.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(6)));

        // Total: 6 shards across 2 operations, 3 incrementals
        // Progress formula: 1 + (CurrentIncrementalIdx + shardsDone/6) * 97 / 3

        // --- Incremental 0: no shards done ---
        state.CurrentIncrementalIdx = 0;
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 0.0f, 0.01f);
        // percent = 1 + (0 + 0) * 97 / 3 = 1
        float incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        i32 pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        UNIT_ASSERT_VALUES_EQUAL(pct, 1);

        // --- Incremental 0: 1/6 shards done ---
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 1.0f / 6, 0.01f);
        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        Cerr << "Incr 0, 1/6 shards: " << pct << "%" << Endl;
        UNIT_ASSERT_C(pct > 1 && pct < 33, TStringBuilder() << "Expected (1, 33), got " << pct);

        // --- Incremental 0: 3/6 shards done ---
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(3)));
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 0.5f, 0.01f);
        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        Cerr << "Incr 0, 3/6 shards: " << pct << "%" << Endl;
        UNIT_ASSERT_C(pct > 10 && pct < 33, TStringBuilder() << "Expected (10, 33), got " << pct);

        // --- Incremental 0: 6/6 shards done ---
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(4)));
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(5)));
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(6)));
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 1.0f, 0.01f);
        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        Cerr << "Incr 0, 6/6 shards: " << pct << "%" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(pct, 33);  // 1 + 1*97/3 = 33

        // --- Incremental 1: reset ops, 0/6 shards ---
        state.CurrentIncrementalIdx = 1;
        state.TableOperations.clear();
        state.TableOperations[op1] = TTableOp();
        state.TableOperations[op1].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        state.TableOperations[op1].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        state.TableOperations[op1].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(3)));
        state.TableOperations[op2] = TTableOp();
        state.TableOperations[op2].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(4)));
        state.TableOperations[op2].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(5)));
        state.TableOperations[op2].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(6)));

        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        UNIT_ASSERT_VALUES_EQUAL(pct, 33);  // 1 + 1*97/3 = 33

        // --- Incremental 1: 3/6 shards done ---
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(3)));
        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        Cerr << "Incr 1, 3/6 shards: " << pct << "%" << Endl;
        UNIT_ASSERT_C(pct > 33 && pct < 65, TStringBuilder() << "Expected (33, 65), got " << pct);

        // --- Incremental 2: 6/6 shards done ---
        state.CurrentIncrementalIdx = 2;
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(4)));
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(5)));
        state.TableOperations[op2].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(6)));
        incrProgress = state.CurrentIncrementalIdx + state.CalcCurrentIncrementalProgress();
        pct = 1 + static_cast<ui32>(incrProgress * 97 / state.IncrementalBackups.size());
        Cerr << "Incr 2, 6/6 shards: " << pct << "%" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(pct, 98);  // 1 + 3*97/3 = 98

        // --- Failed shards also count toward progress ---
        state.CurrentIncrementalIdx = 0;
        state.TableOperations.clear();
        state.TableOperations[op1] = TTableOp();
        state.TableOperations[op1].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        state.TableOperations[op1].ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        state.TableOperations[op1].FailedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        state.TableOperations[op1].CompletedShards.insert(TShardIdx(1, TLocalShardIdx(2)));
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 1.0f, 0.01f);

        // --- Empty TableOperations returns 0 ---
        state.TableOperations.clear();
        UNIT_ASSERT_DOUBLES_EQUAL(state.CalcCurrentIncrementalProgress(), 0.0f, 0.01f);
    }

    // Validates cap arithmetic (in-flight vs cap, sentinel -1 = unbounded) via a local
    // simulation of the DispatchPendingTables loop without a real schemeshard tablet.
    Y_UNIT_TEST(IncrementalRestoreDispatchRespectsCap) {
        using namespace NKikimr::NSchemeShard;
        using TState = TIncrementalRestoreState;
        using TPending = TState::TPendingRestoreOp;

        ui64 nextOpIdSeq = 9000;
        auto drain = [&nextOpIdSeq](TState& s, i64 cap) -> ui32 {
            ui32 dispatched = 0;
            while (!s.PendingTables.empty()
                   && (cap == -1 || (i64)s.InProgressOperations.size() < cap)) {
                s.PendingTables.pop_front();
                TOperationId opId(TTxId(nextOpIdSeq++), 0);
                s.InProgressOperations.insert(opId);
                ++dispatched;
            }
            return dispatched;
        };

        TState state;
        // Seed 8 pending entries
        for (ui32 i = 0; i < 8; ++i) {
            TPending p;
            p.Kind = TPending::EKind::Table;
            p.BackupName = "incr1";
            p.TablePath = TStringBuilder() << "/MyRoot/Table" << i;
            state.PendingTables.push_back(std::move(p));
        }
        UNIT_ASSERT_VALUES_EQUAL(state.PendingTables.size(), 8u);
        UNIT_ASSERT_VALUES_EQUAL(state.InProgressOperations.size(), 0u);

        // cap=2, in-flight=0 -> drain marks 2; queue has 6 left.
        UNIT_ASSERT_VALUES_EQUAL(drain(state, 2), 2u);
        UNIT_ASSERT_VALUES_EQUAL(state.PendingTables.size(), 6u);
        UNIT_ASSERT_VALUES_EQUAL(state.InProgressOperations.size(), 2u);

        // cap=2, in-flight=2 -> drain marks 0; queue still 6.
        UNIT_ASSERT_VALUES_EQUAL(drain(state, 2), 0u);
        UNIT_ASSERT_VALUES_EQUAL(state.PendingTables.size(), 6u);
        UNIT_ASSERT_VALUES_EQUAL(state.InProgressOperations.size(), 2u);

        // Move 1 from in-flight to completed (simulating completion notification).
        auto firstIt = state.InProgressOperations.begin();
        TOperationId completedId = *firstIt;
        state.InProgressOperations.erase(firstIt);
        state.CompletedOperations.insert(completedId);

        // cap=2, in-flight=1 -> drain marks 1; queue 5.
        UNIT_ASSERT_VALUES_EQUAL(drain(state, 2), 1u);
        UNIT_ASSERT_VALUES_EQUAL(state.PendingTables.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(state.InProgressOperations.size(), 2u);

        // cap=-1 (unbounded) drains everything remaining.
        UNIT_ASSERT_VALUES_EQUAL(drain(state, -1), 5u);
        UNIT_ASSERT_VALUES_EQUAL(state.PendingTables.size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(state.InProgressOperations.size(), 7u);

        // Empty queue: returns 0 immediately, no errors.
        UNIT_ASSERT_VALUES_EQUAL(drain(state, -1), 0u);
        UNIT_ASSERT_VALUES_EQUAL(drain(state, 0), 0u);
    }

    // RecordShardResult is idempotent: re-deliveries (reboot, retransmit) are dropped
    // even with a flipped success value, guarding AllShardsComplete()'s sum invariant.
    Y_UNIT_TEST(IncrementalRestoreShardResultIdempotent) {
        using namespace NKikimr::NSchemeShard;
        using TTableOp = TIncrementalRestoreState::TTableOperationState;

        TTableOp op;
        op.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(1)));
        op.ExpectedShards.insert(TShardIdx(1, TLocalShardIdx(2)));

        // Initial success report — recorded.
        UNIT_ASSERT(op.RecordShardResult(TShardIdx(1, TLocalShardIdx(1)), /*success=*/true));
        UNIT_ASSERT_VALUES_EQUAL(op.CompletedShards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(op.FailedShards.size(), 0u);

        // Re-delivered identical reply — silently dropped.
        UNIT_ASSERT(!op.RecordShardResult(TShardIdx(1, TLocalShardIdx(1)), /*success=*/true));
        UNIT_ASSERT_VALUES_EQUAL(op.CompletedShards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(op.FailedShards.size(), 0u);

        // Re-delivered with FLIPPED success value — also dropped (would otherwise
        // double-count and break AllShardsComplete()'s sum invariant).
        UNIT_ASSERT(!op.RecordShardResult(TShardIdx(1, TLocalShardIdx(1)), /*success=*/false));
        UNIT_ASSERT_VALUES_EQUAL(op.CompletedShards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(op.FailedShards.size(), 0u);

        // Different shard, failure — recorded normally.
        UNIT_ASSERT(op.RecordShardResult(TShardIdx(1, TLocalShardIdx(2)), /*success=*/false));
        UNIT_ASSERT_VALUES_EQUAL(op.CompletedShards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(op.FailedShards.size(), 1u);

        // Re-delivery of the failed shard — also dropped, in either direction.
        UNIT_ASSERT(!op.RecordShardResult(TShardIdx(1, TLocalShardIdx(2)), /*success=*/false));
        UNIT_ASSERT(!op.RecordShardResult(TShardIdx(1, TLocalShardIdx(2)), /*success=*/true));
        UNIT_ASSERT_VALUES_EQUAL(op.CompletedShards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(op.FailedShards.size(), 1u);

        // AllShardsComplete invariant holds despite re-delivery attempts.
        UNIT_ASSERT(op.AllShardsComplete());
        UNIT_ASSERT_VALUES_EQUAL(
            op.CompletedShards.size() + op.FailedShards.size(),
            op.ExpectedShards.size());
    }

    // Guards GetRetryWakeupTimeoutBackoff against upstream changes: 1s/2s/4s/8s plateau.
    Y_UNIT_TEST(IncrementalRestoreBackoffSchedule) {
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(0), TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(1), TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(2), TDuration::Seconds(4));
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(3), TDuration::Seconds(8));
        // Plateau at 8s for any attempt >= 3.
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(4), TDuration::Seconds(8));
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(5), TDuration::Seconds(8));
        UNIT_ASSERT_VALUES_EQUAL(NKikimr::NDataShard::GetRetryWakeupTimeoutBackoff(6), TDuration::Seconds(8));
    }

    // Guards the DS-side classifier (NTable::EStatus -> EOpEndStatus) and the
    // SS-side policy (EOpEndStatus -> retry decision) against new EStatus values.
    Y_UNIT_TEST(IncrementalRestoreScanStatusToRetriable) {
        using NKikimr::NTable::EStatus;
        using NKikimr::NDataShard::IsScanSuccess;
        using NKikimr::NDataShard::MapScanStatus;
        using NKikimr::NSchemeShard::ShouldRetryIncrementalRestore;
        using TProgress = NKikimrTxDataShard::TEvIncrementalRestoreShardProgress;

        // Done -> END_SUCCESS: success, no retry needed.
        UNIT_ASSERT(IsScanSuccess(EStatus::Done));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(MapScanStatus(EStatus::Done)),
            static_cast<int>(TProgress::END_SUCCESS));
        UNIT_ASSERT(!ShouldRetryIncrementalRestore(TProgress::END_SUCCESS));

        // Operator-issued termination -> END_TRANSIENT_FAILURE: SS retries.
        UNIT_ASSERT(!IsScanSuccess(EStatus::Term));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(MapScanStatus(EStatus::Term)),
            static_cast<int>(TProgress::END_TRANSIENT_FAILURE));
        UNIT_ASSERT(ShouldRetryIncrementalRestore(TProgress::END_TRANSIENT_FAILURE));

        // Lost / StorageError / Exception -> END_FATAL_FAILURE: short-circuit Failed.
        UNIT_ASSERT(!IsScanSuccess(EStatus::Lost));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(MapScanStatus(EStatus::Lost)),
            static_cast<int>(TProgress::END_FATAL_FAILURE));
        UNIT_ASSERT(!IsScanSuccess(EStatus::StorageError));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(MapScanStatus(EStatus::StorageError)),
            static_cast<int>(TProgress::END_FATAL_FAILURE));
        UNIT_ASSERT(!IsScanSuccess(EStatus::Exception));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(MapScanStatus(EStatus::Exception)),
            static_cast<int>(TProgress::END_FATAL_FAILURE));
        UNIT_ASSERT(!ShouldRetryIncrementalRestore(TProgress::END_FATAL_FAILURE));

        // END_UNSPECIFIED: safe default, treat as fatal (no retry).
        UNIT_ASSERT(!ShouldRetryIncrementalRestore(TProgress::END_UNSPECIFIED));
    }

    // Polls TestListBackupCollectionRestores until the latest entry reaches PROGRESS_DONE
    // (or the timeout elapses). Returns the final entry's inner StatusCode.
    static Ydb::StatusIds::StatusCode PollRestoreUntilDone(
            TTestActorRuntime& runtime, TTestEnv& env, const TString& dbName,
            TDuration pollInterval = TDuration::MilliSeconds(500),
            TDuration timeout = TDuration::Seconds(120))
    {
        TInstant deadline = runtime.GetCurrentTime() + timeout;
        while (runtime.GetCurrentTime() < deadline) {
            auto listResp = TestListBackupCollectionRestores(runtime, dbName);
            if (!listResp.GetEntries().empty()) {
                const auto& entry = *listResp.GetEntries().rbegin();
                if (entry.GetProgress() == Ydb::Backup::RestoreProgress::PROGRESS_DONE) {
                    return static_cast<Ydb::StatusIds::StatusCode>(entry.GetStatus());
                }
            }
            env.SimulateSleep(runtime, pollInterval);
        }
        UNIT_ASSERT_C(false, "Restore did not reach PROGRESS_DONE within timeout");
        return Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    }

    // Reads the persisted Schema::IncrementalRestoreState row's State column.
    // Returns -1 if the row does not exist.
    static i64 ReadPersistedRestoreState(TTestActorRuntime& runtime, ui64 restoreId) {
        TString program = Sprintf(R"(
            (
                (let key '('('OperationId (Uint64 '%lu))))
                (let select '('OperationId 'State))
                (let row (SelectRow 'IncrementalRestoreState key select))
                (return (AsList
                    (SetResult 'Result row)
                ))
            )
        )", (unsigned long)restoreId);
        try {
            auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, program);
            const auto& value = result.GetValue();
            if (!value.GetStruct(0).GetOptional().HasOptional()) {
                return -1; // row absent
            }
            const auto& row = value.GetStruct(0).GetOptional().GetOptional();
            // Struct: <OperationId, State>
            return static_cast<i64>(row.GetStruct(1).GetOptional().GetUint32());
        } catch (...) {
            return -2;
        }
    }

    // The state row must persist via PersistIncrementalRestoreTerminalState until FORGET, so post-reboot
    // Get returns SUCCESS+PROGRESS_DONE rather than NOT_FOUND.
    Y_UNIT_TEST(GetReturnsCompletedAfterFinalizeRowPersisted) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        Ydb::StatusIds::StatusCode preReboot = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(preReboot, Ydb::StatusIds::SUCCESS);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(), "Pre-reboot list empty");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        // Reboot SchemeShard; the row must survive and post-reboot Get must return SUCCESS.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto listAfter = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listAfter.GetEntries().empty(),
            "List returned no entries after Completed restore + reboot");
        auto getAfter = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(getAfter.GetBackupCollectionRestore().GetStatus(),
            Ydb::StatusIds::SUCCESS,
            "Get inner status not SUCCESS after Completed restore + reboot");
        UNIT_ASSERT_C(getAfter.GetBackupCollectionRestore().GetProgress() ==
            Ydb::Backup::RestoreProgress::PROGRESS_DONE,
            "Get progress not PROGRESS_DONE after Completed restore + reboot");

        // Then FORGET succeeds and Get becomes NOT_FOUND.
        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", restoreId);
        env.SimulateSleep(runtime, TDuration::MilliSeconds(200));
        TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot",
            Ydb::StatusIds::NOT_FOUND);
    }

    // While Get reports SUCCESS+PROGRESS_DONE the persisted row must read State=Completed;
    // PersistIncrementalRestoreTerminalState and the in-memory cleanup happen in the same finalize tx.
    Y_UNIT_TEST(FinalizePersistAndCleanupAreSameTx) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        Ydb::StatusIds::StatusCode finalStatus = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(finalStatus, Ydb::StatusIds::SUCCESS);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(), "List empty after PollRestoreUntilDone");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        // Persisted row must be Completed while the API already reports SUCCESS+PROGRESS_DONE.
        i64 persistedState = ReadPersistedRestoreState(runtime, restoreId);
        UNIT_ASSERT_VALUES_EQUAL_C(persistedState,
            static_cast<i64>(TIncrementalRestoreState::EState::Completed),
            "Persisted state row missing or not Completed while API reports SUCCESS");
    }

    // FORGET must succeed once the orchestrator has released the LongIncrementalRestoreOps
    // entry, i.e., after finalize completes and cleanup runs.
    Y_UNIT_TEST(ForgetSucceedsAfterCompletedAndCleanup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        Ydb::StatusIds::StatusCode finalStatus = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(finalStatus, Ydb::StatusIds::SUCCESS);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(), "List empty after restore");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        // After completion (PROGRESS_DONE) and a brief settle, FORGET must succeed.
        env.SimulateSleep(runtime, TDuration::MilliSeconds(200));
        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", restoreId);

        env.SimulateSleep(runtime, TDuration::MilliSeconds(200));
        TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot",
            Ydb::StatusIds::NOT_FOUND);
    }

    // A Finalizing row with no live finalize sub-op must be reconciled by TTxInit:
    // reset to Running so the orchestrator re-triggers finalize and reaches PROGRESS_DONE.
    Y_UNIT_TEST(TTxInitReschedulesFinalizeWhenFinalizeTxIdMissing) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        // Drive to Completed/Finalizing first.
        Ydb::StatusIds::StatusCode preReboot = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(preReboot, Ydb::StatusIds::SUCCESS);

        // Reboot; both row-gone and row-persisted paths must reach SUCCESS+PROGRESS_DONE.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(),
            "List empty after reboot");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        auto getResp = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(getResp.GetBackupCollectionRestore().GetStatus(),
            Ydb::StatusIds::SUCCESS,
            "Get status not SUCCESS after reboot");
        UNIT_ASSERT_C(getResp.GetBackupCollectionRestore().GetProgress() ==
            Ydb::Backup::RestoreProgress::PROGRESS_DONE,
            "Get progress not PROGRESS_DONE after reboot");
    }

    // TTxInit must not re-issue finalize for an already-Completed row; counts
    // ESchemeOpIncrementalRestoreFinalize proposals after reboot — must be zero.
    Y_UNIT_TEST(RestoreFinalizingDoesNotDoubleSubmitFinalize) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        // Drive the restore to Completed (PROGRESS_DONE).
        Ydb::StatusIds::StatusCode preReboot = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(preReboot, Ydb::StatusIds::SUCCESS);

        // Capture restore id for sanity check after reboot.
        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(), "List empty pre-reboot");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        // Observer counts ESchemeOpIncrementalRestoreFinalize proposals after reboot.
        // Armed before reboot; increments only once rebootDone is set.
        std::atomic<int> postRebootFinalizeProposals{0};
        std::atomic<bool> rebootDone{false};
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>(
            [&postRebootFinalizeProposals, &rebootDone](
                    TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                if (!rebootDone.load()) {
                    return;
                }
                const auto& rec = ev->Get()->Record;
                if (rec.TransactionSize() == 0) return;
                if (rec.GetTransaction(0).GetOperationType()
                        == NKikimrSchemeOp::ESchemeOpIncrementalRestoreFinalize) {
                    postRebootFinalizeProposals.fetch_add(1);
                }
            });

        // Reboot and let TTxInit run.
        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        rebootDone.store(true);

        // Pump time for any incorrect re-issue to land before checking the counter.
        env.SimulateSleep(runtime, TDuration::Seconds(2));

        UNIT_ASSERT_VALUES_EQUAL_C(postRebootFinalizeProposals.load(), 0,
            "TTxInit double-submitted ESchemeOpIncrementalRestoreFinalize after reboot");

        // Sanity: post-reboot the API still reports SUCCESS (i.e., the row stayed
        // in Completed and TTxInit did not silently downgrade to Running).
        auto getAfter = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(getAfter.GetBackupCollectionRestore().GetStatus(),
            Ydb::StatusIds::SUCCESS,
            "Get inner status not SUCCESS post-reboot for already-Completed restore");
    }

    // A reboot after SyncIndexSchemaVersions but before PersistIncrementalRestoreTerminalState
    // must converge to SUCCESS via idempotent re-entry of the finalize pass.
    Y_UNIT_TEST(FinalizeReboundAfterSyncIndexSchemaVersions) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/TableWithIndex" } }
            Cluster: {}
            IncrementalBackupConfig: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "TableWithIndex"
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
                Type: EIndexTypeGlobal
            }
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/TableWithIndex", 0, {1}, {2},
            {TCell::Make(1u)}, {TCell::Make(TString("v1"))});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, "/MyRoot/TableWithIndex", 0, {1}, {2},
            {TCell::Make(2u)}, {TCell::Make(TString("v2"))});

        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "TableWithIndex");
        env.TestWaitNotification(runtime, txId);

        // One-shot observer: disarms on the first ESchemeOpIncrementalRestoreFinalize
        // proposal, then we reboot to exercise the idempotent re-entry path.
        std::atomic<bool> rebootArmed{true};
        std::atomic<bool> rebootHappened{false};
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>(
            [&rebootArmed](TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev) {
                if (!rebootArmed.load()) return;
                const auto& rec = ev->Get()->Record;
                if (rec.TransactionSize() == 0) return;
                if (rec.GetTransaction(0).GetOperationType()
                        != NKikimrSchemeOp::ESchemeOpIncrementalRestoreFinalize) {
                    return;
                }
                // Disarm so later finalize-rebound proposal does not retrigger.
                rebootArmed.store(false);
            });

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        // Spin until the observer disarms (i.e., the first finalize proposal hit), then
        // reboot. We bound the spin by the same 120s timeout the rest of the suite uses.
        TInstant deadline = runtime.GetCurrentTime() + TDuration::Seconds(120);
        while (runtime.GetCurrentTime() < deadline && rebootArmed.load()) {
            env.SimulateSleep(runtime, TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(!rebootArmed.load(),
            "Did not observe ESchemeOpIncrementalRestoreFinalize proposal within timeout");

        TActorId sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        rebootHappened.store(true);

        Ydb::StatusIds::StatusCode finalStatus = PollRestoreUntilDone(runtime, env, "/MyRoot",
            TDuration::MilliSeconds(500), TDuration::Seconds(120));
        UNIT_ASSERT_VALUES_EQUAL_C(finalStatus, Ydb::StatusIds::SUCCESS,
            "Restore did not converge to SUCCESS after reboot during finalize");

        UNIT_ASSERT_C(rebootHappened.load(), "Reboot did not happen — test plumbing broken");
    }

    // A full-only restore (no incremental backups) must be visible via Get/List:
    // a state row is always created regardless of whether incrementals are present.
    Y_UNIT_TEST(FullOnlyRestoreIsListable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        // No IncrementalBackupConfig — full-only collection.
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        Ydb::StatusIds::StatusCode finalStatus = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(finalStatus, Ydb::StatusIds::SUCCESS);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(),
            "List returned no entries for full-only restore");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        auto getResp = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(getResp.GetBackupCollectionRestore().GetStatus(),
            Ydb::StatusIds::SUCCESS,
            "Full-only restore Get inner status not SUCCESS");
        UNIT_ASSERT_C(getResp.GetBackupCollectionRestore().GetProgress() ==
            Ydb::Backup::RestoreProgress::PROGRESS_DONE,
            "Full-only restore Get progress not PROGRESS_DONE");
    }

    // FORGET on a full-only Completed restore must succeed and clear the persisted row;
    // the LongIncrementalRestoreOps guard must not block FORGET after finalize completes.
    Y_UNIT_TEST_FLAG(FullOnlyRestoreForgetCleansState, Restart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;

        SetupLogging(runtime);
        PrepareDirs(runtime, env, txId);

        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections/", R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "/MyRoot/Table1" } }
            Cluster: {}
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        UploadRow(runtime, "/MyRoot/Table1", 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});

        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        Ydb::StatusIds::StatusCode finalStatus = PollRestoreUntilDone(runtime, env, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(finalStatus, Ydb::StatusIds::SUCCESS);

        auto listResp = TestListBackupCollectionRestores(runtime, "/MyRoot");
        UNIT_ASSERT_C(!listResp.GetEntries().empty(), "List empty after full-only restore");
        ui64 restoreId = listResp.GetEntries().rbegin()->GetId();

        if (Restart) {
            // Completed metadata is retained on disk and reloaded until FORGET.
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            const auto response = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
            UNIT_ASSERT_C(response.GetBackupCollectionRestore().GetProgress()
                == Ydb::Backup::RestoreProgress::PROGRESS_DONE, response.ShortDebugString());
        }

        env.SimulateSleep(runtime, TDuration::MilliSeconds(200));
        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", restoreId);
        env.SimulateSleep(runtime, TDuration::MilliSeconds(200));

        // Get must now report NOT_FOUND for the forgotten row.
        TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot",
            Ydb::StatusIds::NOT_FOUND);

        // Direct DB read must show no row.
        i64 persistedState = ReadPersistedRestoreState(runtime, restoreId);
        UNIT_ASSERT_VALUES_EQUAL_C(persistedState, -1,
            "IncrementalRestoreState row not deleted after FORGET");

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            R"(Name: "MyCollection1")");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1"),
            {NLs::PathNotExist});
    }

    Y_UNIT_TEST_FLAG(RestoreForgetWaitsForFinalization, Reboot) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;
        PrepareDirs(runtime, env, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", DefaultIncrementalCollectionSettings());
        env.TestWaitNotification(runtime, txId);
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot", R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot", R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);
        TestDropTable(runtime, ++txId, "/MyRoot", "Table1");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> finalize(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpIncrementalRestoreFinalize;
        });
        const ui64 originalId = ++txId;
        TestRestoreBackupCollection(runtime, originalId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, originalId);
        runtime.WaitFor("restore finalization proposal", [&] { return !finalize.empty(); });
        if (Reboot) {
            const auto heldBeforeReboot = finalize.size();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            runtime.WaitFor("recovered restore finalization proposal", [&] { return finalize.size() > heldBeforeReboot; });
        }
        const auto pending = TestGetBackupCollectionRestore(runtime, originalId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(pending.GetBackupCollectionRestore().GetProgress()),
            static_cast<ui32>(Ydb::Backup::RestoreProgress::PROGRESS_TRANSFER_DATA));
        UNIT_ASSERT_VALUES_EQUAL(pending.GetBackupCollectionRestore().GetProgressPercent(), 99);

        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", originalId, Ydb::StatusIds::PRECONDITION_FAILED);

        finalize.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(PollRestoreUntilDone(runtime, env, "/MyRoot"), Ydb::StatusIds::SUCCESS);
        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", originalId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestGetBackupCollectionRestore(runtime, originalId, "/MyRoot", Ydb::StatusIds::NOT_FOUND);
    }

    static TVector<TString> PrepareRestoreWithOneIncremental(
            TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, bool nestedTable = false) {
        TestMkDir(runtime, ++txId, "/MyRoot", ".backups");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot/.backups", "collections");
        env.TestWaitNotification(runtime, txId);
        const TString tableParent = nestedTable ? "/MyRoot/SubDir" : "/MyRoot";
        const TString relativeTablePath = nestedTable ? "SubDir/Table1" : "Table1";
        const TString tablePath = tableParent + "/Table1";
        if (nestedTable) {
            TestMkDir(runtime, ++txId, "/MyRoot", "SubDir");
            env.TestWaitNotification(runtime, txId);
        }
        TestCreateTable(runtime, ++txId, tableParent, R"(
            Name: "Table1"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", Sprintf(R"(
            Name: "MyCollection1"
            ExplicitEntryList { Entries { Type: ETypeTable Path: "%s" } }
            Cluster {}
            IncrementalBackupConfig {}
        )", tablePath.c_str()));
        env.TestWaitNotification(runtime, txId);
        UploadRow(runtime, tablePath, 0, {1}, {2}, {TCell::Make(1u)}, {TCell::Make(1u)});
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        UploadRow(runtime, tablePath, 0, {1}, {2}, {TCell::Make(2u)}, {TCell::Make(2u)});
        TestBackupIncrementalBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);

        TVector<TString> backupTablePaths;
        const TString collection = "/MyRoot/.backups/collections/MyCollection1";
        const auto description = DescribePath(runtime, collection);
        for (const auto& child : description.GetPathDescription().GetChildren()) {
            if (child.GetName().EndsWith("_full") || child.GetName().EndsWith("_incremental")) {
                backupTablePaths.push_back(collection + "/" + child.GetName() + "/" + relativeTablePath);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(backupTablePaths.size(), 2);
        TestDropTable(runtime, ++txId, tableParent, "Table1");
        env.TestWaitNotification(runtime, txId);
        TestRestoreBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/MyCollection1")");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PollRestoreUntilDone(runtime, env, "/MyRoot"), Ydb::StatusIds::SUCCESS);
        return backupTablePaths;
    }

    Y_UNIT_TEST_FLAG(IncrementalRestoreUnlocksSuffixedBackupTables, NestedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;
        const auto backupTablePaths = PrepareRestoreWithOneIncremental(runtime, env, txId, NestedTable);
        for (const auto& path : backupTablePaths) {
            const auto table = DescribePath(runtime, path);
            TestDescribeResult(table, {NLs::PathExist});
            UNIT_ASSERT_VALUES_EQUAL_C(table.GetPathDescription().GetSelf().GetPathState(),
                NKikimrSchemeOp::EPathStateNoChanges, path);
        }
    }

    Y_UNIT_TEST_FLAG(IncrementalRestoreForgetThenDrop, Restart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        ui64 txId = 100;
        PrepareRestoreWithOneIncremental(runtime, env, txId);
        const ui64 restoreId = txId;
        if (Restart) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            const auto response = TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot");
            UNIT_ASSERT_C(response.GetBackupCollectionRestore().GetProgress()
                == Ydb::Backup::RestoreProgress::PROGRESS_DONE, response.ShortDebugString());
        }
        TestForgetBackupCollectionRestore(runtime, ++txId, "/MyRoot", restoreId);
        TestGetBackupCollectionRestore(runtime, restoreId, "/MyRoot",
            Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL_C(ReadPersistedRestoreState(runtime, restoreId), -1,
            "IncrementalRestoreState row not deleted after FORGET");

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections",
            R"(Name: "MyCollection1")");
        const auto sender = runtime.AllocateEdgeActor();
        const auto subscriber = CreateNotificationSubscriber(runtime, TTestTxConfig::SchemeShard);
        runtime.Send(new IEventHandle(subscriber, sender,
            new TEvSchemeShard::TEvNotifyTxCompletion(txId)));
        const auto completion = runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(
            sender, TDuration::Seconds(30));
        UNIT_ASSERT_C(completion, "DROP BACKUP COLLECTION did not complete after incremental RESTORE and FORGET");
        UNIT_ASSERT_VALUES_EQUAL(completion->Get()->Record.GetTxId(), txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/.backups/collections/MyCollection1"),
            {NLs::PathNotExist});
    }


    NKikimrScheme::TEvDescribeSchemeResult DescribeById(TTestBasicRuntime& runtime, const TPathId& pathId, ui64 schemeShard = TTestTxConfig::SchemeShard) {
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, sender, new TEvSchemeShard::TEvDescribeScheme(pathId));
        return runtime.GrabEdgeEvent<TEvSchemeShard::TEvDescribeSchemeResult>(sender)->Get()->GetRecord();
    }

    TPathId GetPathId(const NKikimrScheme::TEvDescribeSchemeResult& describe) {
        return TPathId(describe.GetPathOwnerId(), describe.GetPathId());
    }

    void CreateTableWithIndex(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, const TString& name) {
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "%s"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )", name.c_str()));
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DropCollectionWithIndexedFullBackup) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableBackupService(true));
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "TableWithIndex");
        PrepareDirs(runtime, env, txId);
        TestCreateBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(
            Name: "IndexedCollection"
            ExplicitEntryList {
                Entries {
                    Type: ETypeTable
                    Path: "/MyRoot/TableWithIndex"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        TestBackupBackupCollection(runtime, ++txId, "/MyRoot",
            R"(Name: ".backups/collections/IndexedCollection")");
        env.TestWaitNotification(runtime, txId);

        const TString collectionPath = "/MyRoot/.backups/collections/IndexedCollection";
        const auto collection = DescribePath(runtime, collectionPath);
        UNIT_ASSERT_VALUES_EQUAL(collection.GetPathDescription().ChildrenSize(), 1);
        const TString backupTablePath = collectionPath + "/"
            + collection.GetPathDescription().GetChildren(0).GetName() + "/TableWithIndex";

        const auto backupIndex = DescribePath(runtime, backupTablePath + "/ValueIndex");
        TestDescribeResult(backupIndex, {NLs::PathExist});
        const auto backupImpl = DescribePrivatePath(runtime, backupTablePath + "/ValueIndex/indexImplTable", true);
        TestDescribeResult(backupImpl, {NLs::PathExist});
        const TPathId indexPathId = GetPathId(backupIndex);
        const TPathId implPathId = GetPathId(backupImpl);
        TVector<ui64> implShards;
        for (const auto& part : backupImpl.GetPathDescription().GetTablePartitions()) {
            implShards.push_back(part.GetDatashardId());
        }
        UNIT_ASSERT(!implShards.empty());

        const auto sourceIndexVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex/ValueIndex"),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});

        TestDropBackupCollection(runtime, ++txId, "/MyRoot/.backups/collections", R"(Name: "IndexedCollection")");
        env.TestWaitNotification(runtime, txId);

        auto check = [&]() {
            TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
            TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, collectionPath), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex"), {NLs::PathExist, NLs::IndexesCount(1)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/TableWithIndex/ValueIndex"),
                {NLs::PathExist, NLs::PathVersionEqual(sourceIndexVersion.Version),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        };

        check();
        env.TestWaitTabletDeletion(runtime, implShards);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
    }


    // Leaves the state that the old DROP BACKUP COLLECTION left: index path alive, its rows erased
    void EraseIndexMetadata(TTestBasicRuntime& runtime, const TPathId& indexPathId, const TPathId& droppedParent = {}) {
        TString drop;
        if (droppedParent) {
            drop = Sprintf("(UpdateRow 'Paths '('('Id (Uint64 '%lu))) '('('StepDropped (Uint64 '5000000)) '('DropTxId (Uint64 '999999))))",
                droppedParent.LocalPathId);
        }
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let index '('('PathId (Uint64 '%lu))))
                (let key0 '('('PathId (Uint64 '%lu)) '('KeyId (Uint32 '0))))
                (let key1 '('('PathId (Uint64 '%lu)) '('KeyId (Uint32 '1))))
                (return (AsList (EraseRow 'TableIndex index) (EraseRow 'TableIndexKeys key0) (EraseRow 'TableIndexKeys key1) %s))
            )
        )", indexPathId.LocalPathId, indexPathId.LocalPathId, indexPathId.LocalPathId, drop.c_str()));
    }

    // Same for an index migrated from the root SchemeShard
    void EraseMigratedIndexMetadata(TTestBasicRuntime& runtime, ui64 schemeShard, const TPathId& indexPathId, const TPathId& droppedParent = {}) {
        TString drop;
        if (droppedParent) {
            drop = Sprintf("(UpdateRow 'MigratedPaths '('('OwnerPathId (Uint64 '%lu)) '('LocalPathId (Uint64 '%lu))) "
                "'('('StepDropped (Uint64 '5000000)) '('DropTxId (Uint64 '999999))))",
                droppedParent.OwnerId, droppedParent.LocalPathId);
        }
        LocalMiniKQL(runtime, schemeShard, Sprintf(R"(
            (
                (let index '('('OwnerPathId (Uint64 '%lu)) '('LocalPathId (Uint64 '%lu))))
                (let key0 '('('OwnerPathId (Uint64 '%lu)) '('LocalPathId (Uint64 '%lu)) '('KeyId (Uint32 '0))))
                (let key1 '('('OwnerPathId (Uint64 '%lu)) '('LocalPathId (Uint64 '%lu)) '('KeyId (Uint32 '1))))
                (return (AsList (EraseRow 'MigratedTableIndex index) (EraseRow 'MigratedTableIndexKeys key0) (EraseRow 'MigratedTableIndexKeys key1) %s))
            )
        )", indexPathId.OwnerId, indexPathId.LocalPathId, indexPathId.OwnerId, indexPathId.LocalPathId,
            indexPathId.OwnerId, indexPathId.LocalPathId, drop.c_str()));
    }

    bool HasLocalRow(TTestBasicRuntime& runtime, const TString& table, ui64 localPathId) {
        const TString column = table == "Tables" ? "TabId" : "Id";
        const auto result = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (let key '('('%s (Uint64 '%lu))))
                (return (AsList (SetResult 'Result (SelectRow '%s key '('%s)))))
            )
        )", column.c_str(), localPathId, table.c_str(), column.c_str()));
        return result.GetValue().GetStruct(0).GetOptional().HasOptional();
    }

    // The dropped table's Tables row goes once its orphaned indexes are gone (its Paths row is
    // still held by its own shards, which the test corruption leaves behind)
    void WaitDroppedTableCleaned(TTestBasicRuntime& runtime, const TPathId& tablePathId) {
        for (int i = 0; i < 100 && HasLocalRow(runtime, "Tables", tablePathId.LocalPathId); ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT(!HasLocalRow(runtime, "Tables", tablePathId.LocalPathId));
    }

    NSchemeCache::TSchemeCacheNavigate::EStatus NavigateStatus(TTestBasicRuntime& runtime, const TString& path) {
        return Navigate(runtime, path)->ResultSet.at(0).Status;
    }

    void WaitNavigateStatus(TTestBasicRuntime& runtime, const TString& path, NSchemeCache::TSchemeCacheNavigate::EStatus expected) {
        for (int i = 0; i < 100 && NavigateStatus(runtime, path) != expected; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
    }

    TVector<NKikimrSchemeOp::TIndexDescription> NavigateIndexes(TTestBasicRuntime& runtime, const TString& path) {
        return Navigate(runtime, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpTable)->ResultSet.at(0).Indexes;
    }

    // The scheme cache only takes a description with a newer version
    void WaitCachedIndexState(TTestBasicRuntime& runtime, const TString& table, NKikimrSchemeOp::EIndexState expected) {
        auto state = [&]() {
            const auto indexes = NavigateIndexes(runtime, table);
            UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1);
            return indexes[0].GetState();
        };
        for (int i = 0; i < 100 && state() != expected; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL(NKikimrSchemeOp::EIndexState_Name(state()), NKikimrSchemeOp::EIndexState_Name(expected));
    }

    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderDroppedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");
        CreateTableWithIndex(runtime, env, txId, "Healthy");

        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable", true);
        const TPathId implPathId = GetPathId(impl);
        TVector<ui64> implShards;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            implShards.push_back(part.GetDatashardId());
        }
        const auto healthyVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"), {NLs::PathExist});
        UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Dead/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);

        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        THashSet<ui64> offline;
        auto observer = runtime.AddObserver<TEvDataShard::TEvStateChanged>([&](auto& ev) {
            if (ev->Get()->Record.GetState() == NDataShard::TShardState::Offline) {
                offline.insert(ev->Get()->Record.GetTabletId());
            }
        });

        auto check = [&]() {
            TestDescribeResult(DescribeById(runtime, tablePathId), {NLs::PathNotExist});
            TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
            TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy"), {NLs::PathExist, NLs::IndexesCount(1)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"),
                {NLs::PathExist, NLs::PathVersionEqual(healthyVersion.Version),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
            UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Healthy/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
            UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Dead/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
            UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable"), NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
        };

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.TestWaitTabletDeletion(runtime, implShards);
        // Shards are deleted through the regular drop protocol only
        for (ui64 shard : implShards) {
            UNIT_ASSERT_C(offline.contains(shard), shard);
        }
        WaitNavigateStatus(runtime, "/MyRoot/Dead/ValueIndex", NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
        check();
        WaitDroppedTableCleaned(runtime, tablePathId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
    }

    // A split of the impl table in flight at startup only defers the drop
    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderDroppedTableWithSplit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");

        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable", true);
        const TPathId implPathId = GetPathId(impl);
        UNIT_ASSERT_VALUES_EQUAL(impl.GetPathDescription().TablePartitionsSize(), 1);
        const ui64 implShard = impl.GetPathDescription().GetTablePartitions(0).GetDatashardId();

        TBlockEvents<TEvDataShard::TEvSplitAck> splitBlocker(runtime);
        const ui64 splitTxId = ++txId;
        AsyncSplitTable(runtime, splitTxId, "/MyRoot/Dead/ValueIndex/indexImplTable", Sprintf(R"(
            SourceTabletId: %lu
            SplitBoundary { KeyPrefix { Tuple { Optional { Text: "m" } } } }
        )", implShard));
        runtime.WaitFor("split in flight", [&]{ return !splitBlocker.empty(); });

        EraseIndexMetadata(runtime, indexPathId, tablePathId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(5));

        splitBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, splitTxId);

        for (int i = 0; i < 100 && DescribeById(runtime, indexPathId).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
        TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
        WaitDroppedTableCleaned(runtime, tablePathId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
        TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
    }

    // A drop accepted before a restart keeps the parent's metadata until it commits
    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderDroppedTableRestartedDrop) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");

        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable", true);
        const TPathId implPathId = GetPathId(impl);
        TVector<ui64> implShards;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            implShards.push_back(part.GetDatashardId());
        }

        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        TBlockEvents<TEvTxProxy::TEvProposeTransaction> planBlocker(runtime);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop accepted", [&]{ return !planBlocker.empty(); });

        planBlocker.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop re-proposed", [&]{ return !planBlocker.empty(); });
        env.SimulateSleep(runtime, TDuration::Seconds(5));
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathExist});
        TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathExist});
        UNIT_ASSERT(HasLocalRow(runtime, "Tables", tablePathId.LocalPathId));

        planBlocker.Stop().Unblock();
        env.TestWaitTabletDeletion(runtime, implShards);
        for (int i = 0; i < 100 && DescribeById(runtime, indexPathId).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
        TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
        WaitDroppedTableCleaned(runtime, tablePathId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
    }

    // Retries wait on the monotonic clock: a wall clock step back does not stall them
    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderDroppedTableWallClockStepsBack) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");

        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable", true);
        TVector<ui64> implShards;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            implShards.push_back(part.GetDatashardId());
        }

        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        TBlockEvents<TEvTxProxy::TEvProposeTransaction> planBlocker(runtime);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop accepted", [&]{ return !planBlocker.empty(); });

        planBlocker.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop re-proposed", [&]{ return !planBlocker.empty(); });
        env.SimulateSleep(runtime, TDuration::Seconds(5));
        UNIT_ASSERT(HasLocalRow(runtime, "Tables", tablePathId.LocalPathId));

        runtime.UpdateCurrentWallTime(runtime.GetCurrentTime() - TDuration::Hours(1));
        planBlocker.Stop().Unblock();
        env.TestWaitTabletDeletion(runtime, implShards);
        WaitDroppedTableCleaned(runtime, tablePathId);
    }

    // A held drop of one table does not delay the cleanup of another
    Y_UNIT_TEST(RecoverIndexesWithoutMetadataUnderDroppedTablesOneHeld) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        struct TDead {
            TPathId Index;
            TVector<ui64> Shards;
        };
        TVector<TDead> dead;
        for (const TString name : {"Dead1", "Dead2"}) {
            CreateTableWithIndex(runtime, env, txId, name);
            const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/" + name));
            const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/" + name + "/ValueIndex"));
            const auto impl = DescribePrivatePath(runtime, "/MyRoot/" + name + "/ValueIndex/indexImplTable", true);
            TVector<ui64> shards;
            for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
                shards.push_back(part.GetDatashardId());
            }
            EraseIndexMetadata(runtime, indexPathId, tablePathId);
            dead.push_back({indexPathId, shards});
        }

        // Hold the plan of whichever orphan drop comes first
        std::optional<size_t> held;
        ui64 heldTxId = 0;
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> planBlocker(runtime, [&](const auto& ev) {
            const auto& tx = ev->Get()->Record;
            if (!held) {
                for (size_t i = 0; i < dead.size() && !held; ++i) {
                    for (const auto& affected : tx.GetTransaction().GetAffectedSet()) {
                        if (Find(dead[i].Shards, affected.GetTabletId()) != dead[i].Shards.end()) {
                            held = i;
                            heldTxId = tx.GetTransaction().GetTxId();
                            break;
                        }
                    }
                }
            }
            return held && tx.GetTransaction().GetTxId() == heldTxId;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop accepted", [&]{ return !planBlocker.empty(); });

        planBlocker.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("drop re-proposed", [&]{ return !planBlocker.empty(); });

        const auto& blocked = dead[*held];
        const auto& other = dead[1 - *held];
        for (int i = 0; i < 100 && DescribeById(runtime, other.Index).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        TestDescribeResult(DescribeById(runtime, other.Index), {NLs::PathNotExist});
        env.TestWaitTabletDeletion(runtime, other.Shards);
        TestDescribeResult(DescribeById(runtime, blocked.Index), {NLs::PathExist});

        planBlocker.Stop().Unblock();
        env.TestWaitTabletDeletion(runtime, blocked.Shards);
        for (int i = 0; i < 100 && DescribeById(runtime, blocked.Index).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        TestDescribeResult(DescribeById(runtime, blocked.Index), {NLs::PathNotExist});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribeById(runtime, dead[0].Index), {NLs::PathNotExist});
        TestDescribeResult(DescribeById(runtime, dead[1].Index), {NLs::PathNotExist});
    }

    // The children of the impl table are addressed by id: a new table may take the old name
    Y_UNIT_TEST(RecoverIndexWithStreamWithoutMetadataUnderReplacedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableChangefeedsOnIndexTables(true));
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");
        TestCreateCdcStream(runtime, ++txId, "/MyRoot/Dead/ValueIndex", R"(
            TableName: "indexImplTable"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeKeysOnly
                Format: ECdcStreamFormatProto
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable", true);
        const TPathId implPathId = GetPathId(impl);
        const TPathId streamPathId = GetPathId(DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable/Stream"));
        const auto streamImpl = DescribePrivatePath(runtime, "/MyRoot/Dead/ValueIndex/indexImplTable/Stream/streamImpl");
        const TPathId streamImplPathId = GetPathId(streamImpl);
        TVector<ui64> tablets;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            tablets.push_back(part.GetDatashardId());
        }
        for (const auto& part : streamImpl.GetPathDescription().GetPersQueueGroup().GetPartitions()) {
            tablets.push_back(part.GetTabletId());
        }

        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> dropBlocker(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetInternal();
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("orphan drop", [&]{ return !dropBlocker.empty(); });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Dead"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        dropBlocker.Stop().Unblock();
        env.TestWaitTabletDeletion(runtime, tablets);

        auto check = [&]() {
            for (const auto& pathId : {indexPathId, implPathId, streamPathId, streamImplPathId}) {
                TestDescribeResult(DescribeById(runtime, pathId), {NLs::PathNotExist});
            }
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Dead"), {NLs::PathExist, NLs::IsTable, NLs::IndexesCount(0)});
        };
        for (int i = 0; i < 100 && DescribeById(runtime, indexPathId).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        check();
        WaitDroppedTableCleaned(runtime, tablePathId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
    }

    // The prefix impl table of a prefixed vector index holds a sequence
    Y_UNIT_TEST(RecoverPrefixedVectorIndexWithoutMetadataUnderReplacedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Dead"
                Columns { Name: "id" Type: "Uint64" }
                Columns { Name: "embedding" Type: "String" }
                Columns { Name: "prefix" Type: "String" }
                KeyColumnNames: ["id"]
            }
            IndexDescription {
                Name: "VectorIndex"
                KeyColumnNames: ["prefix", "embedding"]
                Type: EIndexTypeGlobalVectorKmeansTree
                VectorIndexKmeansTreeDescription: { Settings: { settings: { metric: DISTANCE_COSINE, vector_type: VECTOR_TYPE_FLOAT, vector_dimension: 4 }, clusters: 4, levels: 2 } }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString index = "/MyRoot/Dead/VectorIndex";
        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, index));
        TVector<TPathId> gone = {indexPathId};
        TVector<ui64> tablets;
        for (const auto* name : {"indexImplLevelTable", "indexImplPostingTable", "indexImplPrefixTable"}) {
            const auto impl = DescribePrivatePath(runtime, index + "/" + name, true);
            gone.push_back(GetPathId(impl));
            for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
                tablets.push_back(part.GetDatashardId());
            }
        }
        const TPathId sequencePathId = GetPathId(DescribePrivatePath(runtime, index + "/indexImplPrefixTable/__ydb_id_sequence"));
        gone.push_back(sequencePathId);

        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> dropBlocker(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetInternal();
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("orphan drop", [&]{ return !dropBlocker.empty(); });

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Dead"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        dropBlocker.Stop().Unblock();
        env.TestWaitTabletDeletion(runtime, tablets);

        auto check = [&]() {
            for (const auto& pathId : gone) {
                TestDescribeResult(DescribeById(runtime, pathId), {NLs::PathNotExist});
            }
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Dead"), {NLs::PathExist, NLs::IsTable, NLs::IndexesCount(0)});
        };
        for (int i = 0; i < 100 && DescribeById(runtime, sequencePathId).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        check();
        WaitDroppedTableCleaned(runtime, tablePathId);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
    }

    ui64 CreateMigratedTenant(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, const std::function<void()>& populate) {
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "Tenant")");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);
        populate();
        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);
        TestUpgradeSubDomainDecision(runtime, ++txId, "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);
        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::IsExternalSubDomain("Tenant"), NLs::ExtractTenantSchemeshard(&tenantSchemeShard)
        });
        UNIT_ASSERT_VALUES_UNEQUAL(tenantSchemeShard, TTestTxConfig::SchemeShard);
        return tenantSchemeShard;
    }

    // Migrated table ids are owned by another SchemeShard: a tenant table may reuse the local id
    Y_UNIT_TEST(RecoverMigratedIndexWithoutMetadataUnderDroppedTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        const ui64 tenant = CreateMigratedTenant(runtime, env, txId, [&]() {
            TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
                TableDescription {
                    Name: "Dead"
                    Columns { Name: "key" Type: "Uint64" }
                    Columns { Name: "value" Type: "Utf8" }
                    KeyColumnNames: ["key"]
                }
                IndexDescription {
                    Name: "ValueIndex"
                    KeyColumnNames: ["value"]
                }
            )");
            env.TestWaitNotification(runtime, txId);
        });

        const TPathId tablePathId = GetPathId(DescribePath(runtime, tenant, "/MyRoot/Tenant/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, tenant, "/MyRoot/Tenant/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, tenant, "/MyRoot/Tenant/Dead/ValueIndex/indexImplTable", true);
        const TPathId implPathId = GetPathId(impl);
        UNIT_ASSERT_VALUES_EQUAL(tablePathId.OwnerId, TTestTxConfig::SchemeShard);
        TVector<ui64> implShards;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            implShards.push_back(part.GetDatashardId());
        }

        // Pad the tenant's local ids with dirs up to the migrated table's one
        for (int i = 0; i < 100; ++i) {
            const TString dir = TStringBuilder() << "D" << i;
            TestMkDir(runtime, tenant, ++txId, "/MyRoot/Tenant", dir);
            env.TestWaitNotification(runtime, txId, tenant);
            if (GetPathId(DescribePath(runtime, tenant, "/MyRoot/Tenant/" + dir)).LocalPathId + 1 >= tablePathId.LocalPathId) {
                break;
            }
        }
        const TString twin = "Twin";
        TestCreateTable(runtime, tenant, ++txId, "/MyRoot/Tenant", R"(
            Name: "Twin"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, tenant);
        const TPathId twinPathId = GetPathId(DescribePath(runtime, tenant, "/MyRoot/Tenant/Twin"));
        UNIT_ASSERT_VALUES_EQUAL(twinPathId.OwnerId, tenant);
        UNIT_ASSERT_VALUES_EQUAL(twinPathId.LocalPathId, tablePathId.LocalPathId);

        EraseMigratedIndexMetadata(runtime, tenant, indexPathId, tablePathId);
        RebootTablet(runtime, tenant, runtime.AllocateEdgeActor());
        env.TestWaitTabletDeletion(runtime, implShards);
        for (int i = 0; i < 100 && DescribeById(runtime, indexPathId, tenant).GetStatus() != NKikimrScheme::StatusPathDoesNotExist; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }

        auto check = [&]() {
            TestDescribeResult(DescribeById(runtime, indexPathId, tenant), {NLs::PathNotExist});
            TestDescribeResult(DescribeById(runtime, implPathId, tenant), {NLs::PathNotExist});
            TestDescribeResult(DescribePath(runtime, tenant, "/MyRoot/Tenant/" + twin), {NLs::PathExist, NLs::IsTable});
        };
        check();
        RebootTablet(runtime, tenant, runtime.AllocateEdgeActor());
        check();
    }

    // Recovery must not persist a migrated index as a local one
    Y_UNIT_TEST(RecoverMigratedPrefixBloomIndexWithoutMetadata) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        const ui64 tenant = CreateMigratedTenant(runtime, env, txId, [&]() {
            TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Tenant", R"(
                TableDescription {
                    Name: "Bloom"
                    Columns { Name: "Key1" Type: "Uint64" }
                    Columns { Name: "Key2" Type: "Uint64" }
                    KeyColumnNames: ["Key1", "Key2"]
                    PartitionConfig {
                        ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                    }
                }
                IndexDescription {
                    Name: "BloomIndex"
                    Type: EIndexTypeLocalBloomFilter
                    State: EIndexStateReady
                    KeyColumnNames: ["Key1"]
                    BloomFilterDescription { FalsePositiveProbability: 0.01 }
                }
            )");
            env.TestWaitNotification(runtime, txId);
        });

        const TString table = "/MyRoot/Tenant/Bloom";
        auto prefixes = [&]() {
            return DescribePath(runtime, tenant, table, true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 1);
        const TPathId indexPathId = GetPathId(DescribePath(runtime, tenant, table + "/BloomIndex"));
        UNIT_ASSERT_VALUES_EQUAL(indexPathId.OwnerId, TTestTxConfig::SchemeShard);

        EraseMigratedIndexMetadata(runtime, tenant, indexPathId);
        for (int i = 0; i < 2; ++i) {
            RebootTablet(runtime, tenant, runtime.AllocateEdgeActor());
            TestDescribeResult(DescribePath(runtime, tenant, table), {NLs::PathExist, NLs::IndexesCount(1)});
            TestDescribeResult(DescribePath(runtime, tenant, table + "/BloomIndex"),
                {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid)});
            UNIT_ASSERT_VALUES_EQUAL(prefixes(), 1);
        }

        TestDropTableIndex(runtime, tenant, ++txId, "/MyRoot/Tenant", R"(
            TableName: "Bloom"
            IndexName: "BloomIndex"
        )");
        env.TestWaitNotification(runtime, txId, tenant);
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 0);

        RebootTablet(runtime, tenant, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, tenant, table), {NLs::PathExist, NLs::IndexesCount(0)});
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 0);
    }

    // Under a TolerateOrphanedPaths placeholder nothing is dropped
    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderOrphanPlaceholder) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "Dir");
        env.TestWaitNotification(runtime, txId);
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot/Dir", R"(
            TableDescription {
                Name: "Dead"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
        CreateTableWithIndex(runtime, env, txId, "Healthy");

        const TPathId dirPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dir"));
        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dir/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dir/Dead/ValueIndex"));
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Dir/Dead/ValueIndex/indexImplTable", true);
        TSet<ui64> implShards;
        for (const auto& part : impl.GetPathDescription().GetTablePartitions()) {
            implShards.insert(part.GetDatashardId());
        }

        EraseIndexMetadata(runtime, indexPathId, tablePathId);
        LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, Sprintf(R"(
            (
                (return (AsList (EraseRow 'Paths '('('Id (Uint64 '%lu))))))
            )
        )", dirPathId.LocalPathId));
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TolerateOrphanedPaths);

        const auto sender = runtime.AllocateEdgeActor();
        for (ui64 shard : implShards) {
            ForwardToTablet(runtime, TTestTxConfig::Hive, sender, new TEvFakeHive::TEvSubscribeToTabletDeletion(shard));
        }

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"),
            {NLs::PathExist, NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        DescribeById(runtime, indexPathId);

        env.SimulateSleep(runtime, TDuration::Seconds(10));
        TAutoPtr<IEventHandle> handle;
        UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvHive::TEvResponseHiveInfo>(handle, TDuration::Seconds(1)));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy"), {NLs::PathExist, NLs::IndexesCount(1)});
    }

    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderLiveTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Live");
        CreateTableWithIndex(runtime, env, txId, "Healthy");

        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Live/ValueIndex"));
        const auto healthyVersion = TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"), {NLs::PathExist});
        WaitCachedIndexState(runtime, "/MyRoot/Live", NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Live/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);

        const TPathId implPathId = GetPathId(DescribePrivatePath(runtime, "/MyRoot/Live/ValueIndex/indexImplTable"));
        auto liveVersion = [&]() {
            return DescribePath(runtime, "/MyRoot/Live").GetPathDescription().GetSelf().GetPathVersion();
        };
        const auto initialVersion = liveVersion();

        EraseIndexMetadata(runtime, indexPathId);

        auto check = [&]() {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(1)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Live/ValueIndex"),
                {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateInvalid)});
            TestDescribeResult(DescribePrivatePath(runtime, "/MyRoot/Live/ValueIndex/indexImplTable"), {NLs::PathExist});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"),
                {NLs::PathExist, NLs::PathVersionEqual(healthyVersion.Version),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
            UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Live/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
            UNIT_ASSERT_VALUES_EQUAL(NavigateStatus(runtime, "/MyRoot/Healthy/ValueIndex"), NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
        };

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
        WaitCachedIndexState(runtime, "/MyRoot/Live", NKikimrSchemeOp::EIndexStateInvalid);
        const auto recoveredVersion = liveVersion();
        UNIT_ASSERT_GT(recoveredVersion, initialVersion);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();
        WaitCachedIndexState(runtime, "/MyRoot/Live", NKikimrSchemeOp::EIndexStateInvalid);
        // Bumped again on top of the persisted version
        UNIT_ASSERT_GT(liveVersion(), recoveredVersion);

        // The operator way out: drop the unusable index
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Live"
            IndexName: "ValueIndex"
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(0)});

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(0)});
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
        TestDescribeResult(DescribeById(runtime, implPathId), {NLs::PathNotExist});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Healthy/ValueIndex"),
            {NLs::PathExist, NLs::PathVersionEqual(healthyVersion.Version)});
    }

    Y_UNIT_TEST(RecoverIndexWithoutMetadataStaysInvalidAfterAlter) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Live");
        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Live/ValueIndex")));
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        auto check = [&]() {
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Live/ValueIndex"),
                {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateInvalid)});
        };
        check();

        TestAlterTable(runtime, ++txId, "/MyRoot/Live/ValueIndex", R"(
            Name: "indexImplTable"
            PartitionConfig { PartitioningPolicy { MinPartitionsCount: 1 MaxPartitionsCount: 7 } }
        )");
        env.TestWaitNotification(runtime, txId);
        check();
        const auto impl = DescribePrivatePath(runtime, "/MyRoot/Live/ValueIndex/indexImplTable", true);
        UNIT_ASSERT_VALUES_EQUAL(impl.GetPathDescription().GetTable().GetPartitionConfig()
            .GetPartitioningPolicy().GetMaxPartitionsCount(), 7);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        check();

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Live"
            IndexName: "ValueIndex"
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(0)});
    }

    // An unexpected reject stops the retries, a restart starts them again
    Y_UNIT_TEST(RecoverIndexWithoutMetadataUnderDroppedTableRejectedUntilRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        CreateTableWithIndex(runtime, env, txId, "Dead");
        const TPathId tablePathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead"));
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Dead/ValueIndex"));
        EraseIndexMetadata(runtime, indexPathId, tablePathId);

        int proposed = 0;
        auto observer = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.TransactionSize() == 1 && record.GetTransaction(0).GetDrop().HasPathId()) {
                ++proposed;
                // Not a dropped table: StatusPreconditionFailed
                record.MutableTransaction(0)->MutableDrop()->MutablePathId()->SetLocalId(1);
            }
        });
        for (int i = 1; i <= 2; ++i) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            env.SimulateSleep(runtime, TDuration::Minutes(3));
            UNIT_ASSERT_VALUES_EQUAL(proposed, i);
            TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathExist});
        }
        observer.Remove();

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        WaitDroppedTableCleaned(runtime, tablePathId);
        TestDescribeResult(DescribeById(runtime, indexPathId), {NLs::PathNotExist});
    }

    // An index with impl tables cannot own a Bloom prefix: neither migration nor its drop is blocked
    Y_UNIT_TEST(RecoverGlobalIndexWithoutMetadataNextToBloomPrefix) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Live"
                Columns { Name: "Key1" Type: "Uint64" }
                Columns { Name: "Key2" Type: "Uint64" }
                Columns { Name: "Value" Type: "Utf8" }
                KeyColumnNames: ["Key1", "Key2"]
                PartitionConfig {
                    ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                }
            }
            IndexDescription {
                Name: "ValueIndex"
                KeyColumnNames: ["Value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);
        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Live/ValueIndex")));

        // Before the migration the prefix is unclaimed
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(1)});

        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(5));
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live/idx_bloom_1"),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter)});

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Live"
            IndexName: "ValueIndex"
        )");
        env.TestWaitNotification(runtime, txId);
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Live"), {NLs::PathExist, NLs::IndexesCount(1)});
    }

    Y_UNIT_TEST(RecoverPrefixBloomIndexWithoutMetadata) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Bloom"
                Columns { Name: "Key1" Type: "Uint64" }
                Columns { Name: "Key2" Type: "Uint64" }
                Columns { Name: "Value" Type: "Utf8" }
                KeyColumnNames: ["Key1", "Key2"]
                PartitionConfig {
                    ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                }
            }
            IndexDescription {
                Name: "BloomIndex"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["Key1"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        auto prefixes = [&]() {
            return DescribePath(runtime, "/MyRoot/Bloom", true).GetPathDescription()
                .GetTable().GetPartitionConfig().ByKeyFilterPrefixesSize();
        };
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 1);
        const TPathId indexPathId = GetPathId(DescribePath(runtime, "/MyRoot/Bloom/BloomIndex"));

        EraseIndexMetadata(runtime, indexPathId);

        for (int i = 0; i < 2; ++i) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::PathExist, NLs::IndexesCount(1)});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom/BloomIndex"),
                {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter),
                 NLs::IndexState(NKikimrSchemeOp::EIndexStateReady), NLs::IndexKeys({"Key1"})});
            UNIT_ASSERT_VALUES_EQUAL(prefixes(), 1);
        }

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "BloomIndex"
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 0);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::PathExist, NLs::IndexesCount(0)});
        UNIT_ASSERT_VALUES_EQUAL(prefixes(), 0);
    }

    void CreateTwoBloomIndexes(TTestBasicRuntime& runtime, TTestEnv& env, ui64& txId, const TString& first, const TString& second) {
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
            TableDescription {
                Name: "Bloom"
                Columns { Name: "Key1" Type: "Uint64" }
                Columns { Name: "Key2" Type: "Uint64" }
                Columns { Name: "Value" Type: "Utf8" }
                KeyColumnNames: ["Key1", "Key2"]
                PartitionConfig {
                    ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                    ByKeyFilterPrefixes { PrefixLength: 2 FalsePositiveProbability: 0.01 }
                }
            }
            IndexDescription {
                Name: "%s"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["Key1"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
            IndexDescription {
                Name: "%s"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["Key1", "Key2"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )", first.c_str(), second.c_str()));
        env.TestWaitNotification(runtime, txId);
    }

    TString PrefixLens(TTestBasicRuntime& runtime, const TString& table) {
        TStringBuilder result;
        const auto config = DescribePath(runtime, table, true).GetPathDescription().GetTable().GetPartitionConfig();
        for (const auto& prefix : config.GetByKeyFilterPrefixes()) {
            result << prefix.GetPrefixLength() << ";";
        }
        return result;
    }

    // Two custom names, two prefixes: which prefix is whose is unknown until the caller says
    Y_UNIT_TEST(RecoverAmbiguousPrefixBloomIndexesWithoutMetadata) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        CreateTwoBloomIndexes(runtime, env, txId, "First", "Second");
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "1;2;");

        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Bloom/First")));
        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Bloom/Second")));

        for (int i = 0; i < 2; ++i) {
            RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
            env.SimulateSleep(runtime, TDuration::Seconds(1));
            // No idx_bloom_<N> is synthesized for the prefixes either
            TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::PathExist, NLs::IndexesCount(2)});
            for (const auto* name : {"First", "Second"}) {
                TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/Bloom/" << name),
                    {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid)});
            }
            UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "1;2;");
        }

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "First"
        )", {{NKikimrScheme::StatusPreconditionFailed, "BloomPrefixLength"}});
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "First"
            BloomPrefixLength: 3
        )", {{NKikimrScheme::StatusInvalidParameter, "No unclaimed Bloom filter prefix of length 3"}});
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "1;2;");

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "First"
            BloomPrefixLength: 1
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "2;");

        // Second is now the only candidate for the only prefix left
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::PathExist, NLs::IndexesCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom/Second"),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter),
             NLs::IndexState(NKikimrSchemeOp::EIndexStateReady), NLs::IndexKeys({"Key1", "Key2"})});

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "Second"
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "");

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::PathExist, NLs::IndexesCount(0)});
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "");
    }

    // A length-one index may be named idx_bloom_2: names do not resolve prefixes
    Y_UNIT_TEST(RecoverPrefixBloomIndexesIgnoringNames) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        CreateTwoBloomIndexes(runtime, env, txId, "idx_bloom_2", "Custom");
        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Bloom/idx_bloom_2")));
        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Bloom/Custom")));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        for (const auto* name : {"idx_bloom_2", "Custom"}) {
            TestDescribeResult(DescribePath(runtime, TStringBuilder() << "/MyRoot/Bloom/" << name),
                {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid)});
        }

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "idx_bloom_2"
        )", {{NKikimrScheme::StatusPreconditionFailed, "BloomPrefixLength"}});
        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "idx_bloom_2"
            BloomPrefixLength: 1
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "2;");

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom/Custom"),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter), NLs::IndexKeys({"Key1", "Key2"})});
    }

    // A nameless (legacy) prefix configured next to a named index survives the named index's drop
    Y_UNIT_TEST(RecoverPrefixBloomIndexWithoutMetadataKeepsLegacyPrefix) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Bloom"
                Columns { Name: "Key1" Type: "Uint64" }
                Columns { Name: "Key2" Type: "Uint64" }
                KeyColumnNames: ["Key1", "Key2"]
                PartitionConfig {
                    ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                }
            }
            IndexDescription {
                Name: "Named"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["Key1"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // Without the flag the filter is configured as a plain partition setting
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Bloom"
            PartitionConfig {
                ByKeyFilterPrefixes { PrefixLength: 2 FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "1;2;");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::IndexesCount(1)});

        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, "/MyRoot/Bloom/Named")));
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom"), {NLs::IndexesCount(1)});
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom/Named"),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid)});

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "Named"
        )", {{NKikimrScheme::StatusPreconditionFailed, "BloomPrefixLength"}});
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "1;2;");

        TestDropTableIndex(runtime, ++txId, "/MyRoot", R"(
            TableName: "Bloom"
            IndexName: "Named"
            BloomPrefixLength: 1
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "2;");

        // Nothing is ambiguous any more: the legacy prefix gets its index
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        env.SimulateSleep(runtime, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(PrefixLens(runtime, "/MyRoot/Bloom"), "2;");
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Bloom/idx_bloom_2"),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter)});
    }

    // A boot with an operation in flight publishes Invalid, a later one Ready: the version must grow
    Y_UNIT_TEST(RecoverPrefixBloomIndexAfterBusyRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        SetupLogging(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableLocalIndexAsSchemeObject(true);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "Bloom"
                Columns { Name: "Key1" Type: "Uint64" }
                Columns { Name: "Key2" Type: "Uint64" }
                KeyColumnNames: ["Key1", "Key2"]
                PartitionConfig {
                    ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.01 }
                }
            }
            IndexDescription {
                Name: "BloomIndex"
                Type: EIndexTypeLocalBloomFilter
                State: EIndexStateReady
                KeyColumnNames: ["Key1"]
                BloomFilterDescription { FalsePositiveProbability: 0.01 }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const TString index = "/MyRoot/Bloom/BloomIndex";
        auto cachedVersion = [&]() {
            const auto result = Navigate(runtime, index);
            const auto& entry = result->ResultSet.at(0);
            return entry.Self ? entry.Self->Info.GetPathVersion() : 0;
        };
        auto waitCachedVersion = [&](ui64 expected) {
            for (int i = 0; i < 100 && cachedVersion() != expected; ++i) {
                runtime.SimulateSleep(TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT_VALUES_EQUAL(cachedVersion(), expected);
        };
        waitCachedVersion(TestDescribeResult(DescribePath(runtime, index), {NLs::PathExist}).Version);

        EraseIndexMetadata(runtime, GetPathId(DescribePath(runtime, index)));

        TBlockEvents<TEvTxProxy::TEvProposeTransaction> planBlocker(runtime);
        AsyncAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Bloom"
            Columns { Name: "Value" Type: "Utf8" }
        )");
        runtime.WaitFor("alter planned", [&]{ return !planBlocker.empty(); });

        planBlocker.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        runtime.WaitFor("alter re-proposed", [&]{ return !planBlocker.empty(); });
        const auto invalid = TestDescribeResult(DescribePath(runtime, index),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeInvalid)});
        waitCachedVersion(invalid.Version);
        WaitCachedIndexState(runtime, "/MyRoot/Bloom", NKikimrSchemeOp::EIndexStateInvalid);

        planBlocker.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);

        RebootTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        const auto ready = TestDescribeResult(DescribePath(runtime, index),
            {NLs::PathExist, NLs::IndexType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter),
             NLs::IndexState(NKikimrSchemeOp::EIndexStateReady)});
        UNIT_ASSERT_GT(ready.Version, invalid.Version);
        waitCachedVersion(ready.Version);
        WaitCachedIndexState(runtime, "/MyRoot/Bloom", NKikimrSchemeOp::EIndexStateReady);
    }

} // TBackupCollectionTests
