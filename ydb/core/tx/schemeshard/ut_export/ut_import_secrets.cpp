#include "secrets_backup_helpers.h"

#include <ydb/core/tx/schemeshard/ut_helpers/ut_backup_restore_common.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/public/lib/value/value.h>

using namespace NSecretBackupTests;

namespace {

const TString TARGET_READER_SID = "target-reader@builtin";

NKikimrScheme::TEvDescribeSchemeResult DescribeSecret(TSecretBackupEnv& t, const TString& path) {
    NKikimrSchemeOp::TDescribeOptions options;
    options.SetReturnSecretValue(true);
    return DescribePath(t.Runtime, path, options);
}

void CheckImportedSecretPermissions(const NKikimrScheme::TEvDescribeSchemeResult& result,
    const Ydb::Scheme::ModifyPermissionsRequest& expected, const bool inheritPermissions
) {
    const auto actual = NKikimr::NDataShard::GenYdbPermissions(result.GetPathDescription());
    UNIT_ASSERT_C(actual, "Expected permissions in the restored secret description");
    UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(expected, *actual));
    const auto& self = result.GetPathDescription().GetSelf();
    NACLib::TSecurityObject security(self.GetOwner(), /* isContainer */ false);
    UNIT_ASSERT(security.MutableACL()->ParseFromString(self.GetEffectiveACL()));
    const NACLib::TUserToken targetReader(TARGET_READER_SID, /* groupSIDs */ {});
    UNIT_ASSERT_VALUES_EQUAL(security.CheckAccess(NACLib::SelectRow, targetReader), inheritPermissions);
}

void CheckImportAuditAndValueNotPresent(TSecretBackupEnv& t, const TString& secretPath) {
    const auto audit = NKikimr::Tests::FindAuditLine(t.AuditLines, "operation=IMPORT SECRET");
    UNIT_ASSERT_STRING_CONTAINS(audit, "subject=owner@builtin");
    UNIT_ASSERT_STRING_CONTAINS(audit, TStringBuilder() << "path=" << secretPath);
    UNIT_ASSERT_STRING_CONTAINS(audit, TStringBuilder() << "id=" << t.ImportId);
    UNIT_ASSERT(AnyOf(t.LogLines, [](const auto& line) {
        return line.find("Trying to parse scheme") != std::string::npos;
    }));
    for (const auto& line : t.LogLines) {
        CheckSecretValueNotPresent(line, SECRET_VALUE);
    }
    for (const auto& line : t.AuditLines) {
        CheckSecretValueNotPresent(line, SECRET_VALUE);
    }
    CheckSecretValueNotPresent(TestGetImport(t.Runtime, t.ImportId, "/MyRoot", Ydb::StatusIds::SUCCESS).ShortDebugString(), SECRET_VALUE);
}

void CheckStoredSecret(TSecretBackupEnv& t, bool present) {
    const auto stored = ReadSystemTable(t.Runtime, TTestTxConfig::SchemeShard, "ImportItems",
        {"ImportId", "Index"}, {"Secret"});
    const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
    UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(rows.GetList(0).GetStruct(0).HasOptional(), present);
}

void CheckStoredEncryptionKey(TSecretBackupEnv& t, bool present) {
    const auto stored = ReadSystemTable(t.Runtime, TTestTxConfig::SchemeShard, "Imports", {"Id"}, {"Settings"});
    const auto& rows = stored.GetValue().GetStruct(0).GetOptional().GetStruct(0);
    UNIT_ASSERT_VALUES_EQUAL(rows.ListSize(), 1);
    Ydb::Import::ImportFromS3Settings settings;
    UNIT_ASSERT(settings.ParseFromString(rows.GetList(0).GetStruct(0).GetOptional().GetBytes()));
    UNIT_ASSERT_VALUES_EQUAL(settings.encryption_settings().has_symmetric_key(), present);
}

void CheckRoundTrip(TSecretBackupEnv& t, const bool isFs, const bool encrypted, const bool inheritPermissions) {
    const TString secretName = inheritPermissions ? "with_inherited_permissions" : "without_inherited_permissions";
    const TString sourcePath = TStringBuilder() << "/MyRoot/" << secretName;
    const TString restoredPath = TStringBuilder() << "/MyRoot/restored/" << secretName;

    // Create the source secret and record its permissions.
    t.CreateSecret(secretName, OWNER_SID, inheritPermissions, "/MyRoot");
    GrantPathAccess(t, secretName, EXPORTER_SID, NACLib::SelectRow);
    const auto expectedPermissions = NKikimr::NDataShard::GenYdbPermissions(
        DescribePath(t.Runtime, sourcePath).GetPathDescription());

    // Export the secret.
    const auto exportOperation = isFs
        ? t.Call(t.BuildExportRequest<true>(/* excludeSecrets */ false, encrypted, sourcePath), OWNER_SID, /* groups */ {}, "/MyRoot")
        : t.Call(t.BuildExportRequest<false>(/* excludeSecrets */ false, encrypted, sourcePath), OWNER_SID, /* groups */ {}, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL(exportOperation.status(), Ydb::StatusIds::SUCCESS);
    t.Wait();

    // Set permissions on the target directory to check inheritance.
    TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "restored");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
    NACLib::TDiffACL targetAcl;
    targetAcl.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, TARGET_READER_SID);
    TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot", "restored", targetAcl.SerializeAsString(), /* owner */ "");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);

    // Import the secret.
    t.LogLines.clear();
    const auto operation = isFs
        ? t.Call(t.BuildImportRequest<true>(/* excludeSecrets */ false, encrypted, "/MyRoot/restored"), OWNER_SID, /* groups */ {}, "/MyRoot")
        : t.Call(t.BuildImportRequest<false>(/* excludeSecrets */ false, encrypted, "/MyRoot/restored"), OWNER_SID, /* groups */ {}, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
    t.WaitImport(Ydb::StatusIds::SUCCESS);

    // Check the restored value, permissions and logs.
    const auto result = DescribeSecret(t, restoredPath);
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
    UNIT_ASSERT_VALUES_EQUAL(result.GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
    UNIT_ASSERT_C(expectedPermissions, "Expected permissions in the source secret description");
    CheckImportedSecretPermissions(result, *expectedPermissions, inheritPermissions);
    CheckImportAuditAndValueNotPresent(t, restoredPath);
}

void CreateExternalSourceWithSecret(TSecretBackupEnv& t) {
    TestCreateExternalDataSource(t.Runtime, ++t.TxId, "/MyRoot/subtree", R"(
        Name: "source" SourceType: "ObjectStorage" Location: "https://s3.cloud.net/bucket"
        Auth { Aws {
            AwsAccessKeyIdSecretName: "/MyRoot/subtree/token"
            AwsSecretAccessKeySecretName: "/MyRoot/subtree/token"
            AwsRegion: "ru-central-1"
        } }
    )");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

void CreateReplicationWithSecret(TSecretBackupEnv& t) {
    TestCreateTable(t.Runtime, ++t.TxId, "/MyRoot/subtree", R"(
        Name: "data"
        Columns { Name: "message" Type: "Utf8" }
        KeyColumnNames: ["message"]
    )");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);

    TestCreateReplication(t.Runtime, ++t.TxId, "/MyRoot/subtree", R"(
        Name: "replica"
        Config {
            SrcConnectionParams { Endpoint: "localhost:2135" Database: "/MyRoot"
                OAuthToken { TokenSecretName: "/MyRoot/subtree/token" } }
            Specific { Targets { SrcPath: "/MyRoot/subtree/data" DstPath: "/MyRoot/subtree/replica_data" } }
        }
    )");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

void CreateTransferWithSecret(TSecretBackupEnv& t) {
    auto topic = NDescUT::TSimpleTopic(0, 0).GetPrivateProto();
    topic.SetName("topic");
    TestCreatePQGroup(t.Runtime, ++t.TxId, "/MyRoot/subtree", topic.DebugString());
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
    TestCreateTransfer(t.Runtime, ++t.TxId, "/MyRoot/subtree", R"(
        Name: "transfer"
        Config {
            SrcConnectionParams { Endpoint: "localhost:2135" Database: "/MyRoot"
                OAuthToken { TokenSecretName: "/MyRoot/subtree/token" } }
            TransferSpecific { Target {
                SrcPath: "/MyRoot/subtree/topic" DstPath: "/MyRoot/subtree/data"
                TransformLambda:
                    "PRAGMA OrderedColumns;"
                    "$transformation_lambda = ($msg) -> { "
                    "    RETURN [<|message: CAST($msg._data AS Utf8)|>]; "
                    "};"
                    "$__ydb_transfer_lambda = $transformation_lambda;"
            } }
        }
    )");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

void CreateDependentObjectsWithSecret(TSecretBackupEnv& t) {
    t.CreateSecret("token", OWNER_SID, /* inherit */ false, "/MyRoot/subtree");
    CreateExternalSourceWithSecret(t);
    CreateReplicationWithSecret(t);
    CreateTransferWithSecret(t);
}

void CheckRestoredExternalSourceReference(TSecretBackupEnv& t) {
    const auto source = DescribePath(t.Runtime, "/MyRoot/subtree/source");
    UNIT_ASSERT_VALUES_EQUAL(source.GetStatus(), NKikimrScheme::StatusSuccess);
    const auto& aws = source.GetPathDescription().GetExternalDataSourceDescription().GetAuth().GetAws();
    UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsAccessKeyIdSecretName(), "/MyRoot/subtree/token");
    UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsSecretAccessKeySecretName(), "/MyRoot/subtree/token");
}

void CheckRestoredDependencyReferences(TSecretBackupEnv& t) {
    CheckRestoredExternalSourceReference(t);

    const auto replica = DescribePath(t.Runtime, "/MyRoot/subtree/replica");
    UNIT_ASSERT_VALUES_EQUAL(replica.GetPathDescription().GetReplicationDescription().GetConfig()
        .GetSrcConnectionParams().GetOAuthToken().GetTokenSecretName(), "/MyRoot/subtree/token");

    const auto transfer = DescribePath(t.Runtime, "/MyRoot/subtree/transfer");
    UNIT_ASSERT_VALUES_EQUAL(transfer.GetPathDescription().GetReplicationDescription().GetConfig()
        .GetSrcConnectionParams().GetOAuthToken().GetTokenSecretName(), "/MyRoot/subtree/token");
}

void CheckDependencies(const bool encrypted, const bool exportSecrets, const bool importSecrets) {
    // Export and restore a secret and three objects that reference it. Hold the secret download
    // while their CREATE queries are prepared and check that creation waits for the secret.
    // If the secret is excluded, the import must still create the dependent objects.
    TSecretBackupEnv t(/* setupKqp */ true);
    TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "subtree");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
    CreateDependentObjectsWithSecret(t);

    // Back up the dependent objects and, when requested, the secret.
    auto exportRequest = t.BuildExportRequest<false>(!exportSecrets, encrypted, "/MyRoot/subtree");
    auto& settings = *exportRequest.mutable_settings();
    settings.clear_items();
    settings.set_source_path("/MyRoot/subtree");
    for (const auto* name : {"source", "replica", "transfer", "data", "topic", "token"}) {
        settings.add_items()->set_source_path(TStringBuilder() << "/MyRoot/subtree/" << name);
    }
    UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
    t.Wait();

    // Restore in place so the existing database-relative references resolve to the restored objects.
    const auto subtree = TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/subtree"), {NLs::Finished});
    TestForceDropUnsafe(t.Runtime, ++t.TxId, subtree.PathId.LocalPathId);
    t.Env->TestWaitNotification(t.Runtime, t.TxId);

    // Count replies from CREATE query preparation.
    size_t prepared = 0;
    auto preparations = t.Runtime.AddObserver<TEvPrivate::TEvImportSchemeQueryResult>([&](auto&) { ++prepared; });

    // Intercept the request for secret.pb (or its encrypted counterpart) before storage handles it.
    using TGet = NKikimr::NWrappers::TEvExternalStorage::TEvGetObjectRequest;
    NActors::TBlockEvents<TGet> secretGets(t.Runtime, [](const auto& ev) {
        const TString key(ev->Get()->Request.GetKey());
        return key.EndsWith("/secret.pb") || key.EndsWith("/secret.pb.enc");
    });

    // Record when the secret CREATE transaction completes.
    ui64 secretTxId = 0;
    const bool restoreSecret = exportSecrets && importSecrets;
    bool secretFinished = !restoreSecret;
    auto secretCreations = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
        for (const auto& tx : ev->Get()->Record.GetTransaction()) {
            if (tx.HasCreateSecret()) {
                secretTxId = ev->Get()->Record.GetTxId();
            }
        }
    });
    auto completions = t.Runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
        if (secretTxId && ev->Get()->Record.GetTxId() == secretTxId) {
            secretFinished = true;
        }
    });

    // Dependent CREATE proposals must follow secret creation when the secret is included.
    THashSet<ui64> dependentProposals;
    auto dependencies = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
        const bool dependent = AnyOf(ev->Get()->Record.GetTransaction(), [](const auto& tx) {
            return tx.HasCreateExternalDataSource() || tx.HasReplication();
        });
        if (dependent) {
            UNIT_ASSERT(secretFinished);
            dependentProposals.insert(ev->Get()->Record.GetTxId());
        }
    });

    auto importRequest = t.BuildImportRequest<false>(!importSecrets, encrypted, "/MyRoot/subtree");
    UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);

    // Wait for dependent queries to be prepared before releasing the held GET.
    if (restoreSecret) {
        t.Runtime.WaitFor("dependent queries prepared while secret is unavailable",
            [&] { return !secretGets.empty() && prepared >= 2; }, TDuration::Seconds(60));
        UNIT_ASSERT(dependentProposals.empty());
    }
    secretGets.Stop().Unblock();
    t.WaitImport(Ydb::StatusIds::SUCCESS);

    // Verify whether the secret was restored and check the dependent objects' references.
    const auto secret = DescribeSecret(t, "/MyRoot/subtree/token");
    if (restoreSecret) {
        TestDescribeResult(secret, {NLs::Finished});
    } else {
        UNIT_ASSERT_VALUES_EQUAL(secret.GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
    }
    UNIT_ASSERT_VALUES_EQUAL(dependentProposals.size(), 3);
    CheckRestoredDependencyReferences(t);
}

void BackupExternalSourceAndSecret(TSecretBackupEnv& t) {
    auto request = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/subtree");
    auto& settings = *request.mutable_settings();
    settings.clear_items();
    settings.set_source_path("/MyRoot/subtree");
    settings.add_items()->set_source_path("/MyRoot/subtree/source");
    settings.add_items()->set_source_path("/MyRoot/subtree/token");
    UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
    t.Wait();
}

void RestoreExternalSourceAndSecretAfterReboot(TSecretBackupEnv& t) {
    bool sourcePrepared = false;
    auto preparations = t.Runtime.AddObserver<TEvPrivate::TEvImportSchemeQueryResult>([&](auto& ev) {
        const auto* query = std::get_if<NKikimrSchemeOp::TModifyScheme>(&ev->Get()->Result);
        if (ev->Get()->ImportId == t.ImportId && query && query->HasCreateExternalDataSource()) {
            sourcePrepared = true;
        }
    });

    using TGet = NKikimr::NWrappers::TEvExternalStorage::TEvGetObjectRequest;
    NActors::TBlockEvents<TGet> secretGets(t.Runtime, [](const auto& ev) {
        return TStringBuf(ev->Get()->Request.GetKey()).EndsWith("/secret.pb");
    });

    ui64 secretTxId = 0;
    bool secretFinished = false;
    auto completions = t.Runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](auto& ev) {
        if (secretTxId && ev->Get()->Record.GetTxId() == secretTxId) {
            secretFinished = true;
        }
    });
    bool sourceProposed = false;
    auto proposals = t.Runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](auto& ev) {
        for (const auto& tx : ev->Get()->Record.GetTransaction()) {
            if (tx.HasCreateSecret()) {
                UNIT_ASSERT(!tx.GetModifyACL().GetDiffACL().empty());
                secretTxId = ev->Get()->Record.GetTxId();
            }
            if (tx.HasCreateExternalDataSource()) {
                UNIT_ASSERT_C(secretFinished, "The secret must be created with its ACL before proposing the external data source");
                sourceProposed = true;
            }
        }
    });

    auto request = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/subtree");
    UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
    t.Runtime.WaitFor("external source prepared while secret download is blocked",
        [&] { return sourcePrepared && !secretGets.empty(); }, TDuration::Seconds(60));

    // Drop the outstanding download from the old getter and wait for a new one after reboot.
    const auto oldGetter = secretGets.front()->Sender;
    secretGets.clear();
    RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
    t.Runtime.WaitFor("secret download resumed after reboot", [&] { return !secretGets.empty(); }, TDuration::Seconds(60));
    UNIT_ASSERT_UNEQUAL(secretGets.front()->Sender, oldGetter);
    secretGets.Stop().Unblock();
    t.WaitImport(Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT(sourceProposed);
}

} // namespace

Y_UNIT_TEST_SUITE_F(TSchemaSecretsImport, TSecretBackupFixture) {
    Y_UNIT_TEST_QUAD(BackupRestoresSecretAndPermissions, IsFs, InheritPermissions) {
        CheckRoundTrip(*Backup, /* isFs */ IsFs, /* encrypted */ false, InheritPermissions);
    }

    Y_UNIT_TEST_QUAD(EncryptedBackupRestoresSecretAndPermissions, IsFs, InheritPermissions) {
        CheckRoundTrip(*Backup, /* isFs */ IsFs, /* encrypted */ true, InheritPermissions);
    }

    Y_UNIT_TEST_TWIN(ExternalSourceRestoredToAnotherDirectory, ExcludeSecrets) {
        TSecretBackupEnv t(/* setupKqp */ true);
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "subtree");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.CreateSecret("token", OWNER_SID, /* inherit */ false, "/MyRoot/subtree");
        CreateExternalSourceWithSecret(t);
        BackupExternalSourceAndSecret(t);

        const auto imported = t.Call(
            t.BuildImportRequest<false>(ExcludeSecrets, /* encrypted */ false, "/MyRoot/copy"),
            OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(imported.status(), Ydb::StatusIds::SUCCESS, imported.ShortDebugString());
        t.WaitImport(Ydb::StatusIds::SUCCESS);

        const auto restored = DescribePath(t.Runtime, "/MyRoot/copy/source");
        UNIT_ASSERT_VALUES_EQUAL(restored.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& aws = restored.GetPathDescription().GetExternalDataSourceDescription().GetAuth().GetAws();
        const TString expected = ExcludeSecrets ? "/MyRoot/subtree/token" : "/MyRoot/copy/token";
        UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsAccessKeyIdSecretName(), expected);
        UNIT_ASSERT_VALUES_EQUAL(aws.GetAwsSecretAccessKeySecretName(), expected);
        const auto secret = DescribeSecret(t, "/MyRoot/copy/token");
        UNIT_ASSERT_VALUES_EQUAL(secret.GetStatus(),
            ExcludeSecrets ? NKikimrScheme::StatusPathDoesNotExist : NKikimrScheme::StatusSuccess);
    }

    Y_UNIT_TEST(ExternalSourceRejectsAmbiguousSecretDestination) {
        TSecretBackupEnv t(/* setupKqp */ true);
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "subtree");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.CreateSecret("token", OWNER_SID, /* inherit */ false, "/MyRoot/subtree");
        CreateExternalSourceWithSecret(t);
        BackupExternalSourceAndSecret(t);

        auto request = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/copy");
        auto& settings = *request.mutable_settings();
        auto& source = *settings.add_items();
        source.set_source_path("source");
        source.set_destination_path("/MyRoot/copy/source");
        // The same backup secret is restored to two different paths, so the
        // external data source's reference has no unique destination.
        for (const auto* destination : {"/MyRoot/copy/token1", "/MyRoot/copy/token2"}) {
            auto& secret = *settings.add_items();
            secret.set_source_path("token");
            secret.set_destination_path(destination);
        }

        const auto imported = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(imported.status(), Ydb::StatusIds::SUCCESS, imported.ShortDebugString());
        t.Env->TestWaitNotification(t.Runtime, t.ImportId);
        const auto result = TestGetImport(t.Runtime, t.ImportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        const auto& issues = result.GetResponse().GetEntry().GetIssues();
        UNIT_ASSERT_VALUES_EQUAL(issues.size(), 1);
        const auto& issue = issues.Get(0).message();
        UNIT_ASSERT_STRING_CONTAINS(issue,
            "Multiple import destinations for secret \"/MyRoot/subtree/token\" while restoring object \"/MyRoot/copy/source\"");
        UNIT_ASSERT_STRING_CONTAINS(issue, "\"/MyRoot/copy/token1\"");
        UNIT_ASSERT_STRING_CONTAINS(issue, "\"/MyRoot/copy/token2\"");
    }

    Y_UNIT_TEST(AuditsSecretImportInDirectoryWithDatabaseRoot) {
        auto& t = *Backup;
        const TString target = "/MyRoot/restored";
        const auto exported = t.Call(
            t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"),
            OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(exported.status(), Ydb::StatusIds::SUCCESS, exported.ShortDebugString());
        t.Wait();

        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "restored");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        auto databaseName = t.Runtime.AddObserver<TEvImport::TEvCreateImportRequest>([&](auto& ev) {
            ev->Get()->Record.SetDatabaseName(target);
        });
        const auto imported = t.Call(
            t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, target),
            OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(imported.status(), Ydb::StatusIds::SUCCESS, imported.ShortDebugString());
        t.Env->TestWaitNotification(t.Runtime, t.ImportId);
        TestGetImport(t.Runtime, t.ImportId, target, Ydb::StatusIds::SUCCESS);

        for (const auto* operation : {"IMPORT START", "IMPORT SECRET", "IMPORT END"}) {
            const auto audit = NKikimr::Tests::FindAuditLine(
                t.AuditLines, TStringBuilder() << "operation=" << operation);
            UNIT_ASSERT_STRING_CONTAINS(audit, "database=/MyRoot");
            UNIT_ASSERT(audit.find("database=/MyRoot/restored") == TString::npos);
        }
    }

    Y_UNIT_TEST(ParquetBackupRestoresTableAndSecret) {
        auto& t = *Backup;
        auto& flags = t.Runtime.GetAppData().FeatureFlags;
        flags.SetEnableExportInParquet(true);
        flags.SetEnableImportInParquet(true);

        TestCreateTable(t.Runtime, ++t.TxId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        UpdateRow(t.Runtime, "table", 1, "value");
        GrantPathAccess(t, "secret", EXPORTER_SID, NACLib::SelectRow);
        const auto permissions = NKikimr::NDataShard::GenYdbPermissions(
            DescribePath(t.Runtime, "/MyRoot/secret").GetPathDescription());
        UNIT_ASSERT(permissions);

        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot");
        exportRequest.mutable_settings()->mutable_parquet();
        const auto exported = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(exported.status(), Ydb::StatusIds::SUCCESS, exported.ShortDebugString());
        t.Wait();
        UNIT_ASSERT(t.Files<false>().contains("/backup/secret/table/data_00.parquet"));

        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        const auto imported = t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(imported.status(), Ydb::StatusIds::SUCCESS, imported.ShortDebugString());
        t.WaitImport(Ydb::StatusIds::SUCCESS);

        const auto table = DescribePath(t.Runtime, "/MyRoot/restored/table", true, false, true);
        UNIT_ASSERT_VALUES_EQUAL(table.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& partitions = table.GetPathDescription().GetTablePartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        const auto rowContent = ReadTable(t.Runtime, partitions[0].GetDatashardId(), "table", {"key"}, {"key", "value"});
        const auto rows = NClient::TValue::Create(rowContent)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["key"]), 1u);
        UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["value"]), "value");

        const auto secret = DescribeSecret(t, "/MyRoot/restored/secret");
        UNIT_ASSERT_VALUES_EQUAL(secret.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(secret.GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
        CheckImportedSecretPermissions(secret, *permissions, /* inheritPermissions */ false);
    }

    Y_UNIT_TEST_TWIN(RestoresSecretOwnerAccordingToTargetPolicy, AlwaysSetSystemOwner) {
        TSecretBackupEnv& t = *Backup;
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();

        t.GrantOnRoot(EXPORTER_SID, NACLib::GenericRead | NACLib::GenericWrite);
        t.Runtime.GetAppData().AlwaysSetSystemOwner = AlwaysSetSystemOwner;
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), EXPORTER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::SUCCESS);

        const auto result = DescribeSecret(t, "/MyRoot/restored/secret");
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
        const TString expectedOwner = AlwaysSetSystemOwner ? TString(BUILTIN_ACL_BASIC_OWNER) : OWNER_SID;
        UNIT_ASSERT_VALUES_EQUAL(result.GetPathDescription().GetSelf().GetOwner(), expectedOwner);
    }

    Y_UNIT_TEST(EmptySecretValue) {
        auto& t = *Backup;
        TestAlterSecret(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "secret" Value: "")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::SUCCESS);
        const auto result = DescribeSecret(t, "/MyRoot/restored/secret");
        UNIT_ASSERT(result.GetPathDescription().GetSecretDescription().HasValue());
        UNIT_ASSERT(result.GetPathDescription().GetSecretDescription().GetValue().empty());
    }

    Y_UNIT_TEST_TWIN(ExistingTargetIsUnchanged, ExistingTargetTypeIsSecret) {
        TSecretBackupEnv& t = *Backup;
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "restored");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        if (ExistingTargetTypeIsSecret) {
            TestCreateSecret(t.Runtime, ++t.TxId, "/MyRoot/restored", R"(Name: "secret" Value: "preexisting")");
        } else {
            TestCreateView(t.Runtime, ++t.TxId, "/MyRoot/restored", R"(Name: "secret" QueryText: "SELECT 1")");
        }
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        const auto expected = DescribeSecret(t, "/MyRoot/restored/secret");
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::CANCELLED);
        const auto actual = DescribeSecret(t, "/MyRoot/restored/secret");
        UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(expected, actual));
    }

    Y_UNIT_TEST_TWIN(CorruptionDoesNotCreateSecret, InvalidProto) {
        TSecretBackupEnv& t = *Backup;
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        if constexpr (InvalidProto) {
            t.S3->GetData()["/test_bucket/backup/secret/secret.pb"] = TStringBuilder()
                << "Value: \"" << EscapeC(SECRET_VALUE);
        } else {
            t.S3->GetData()["/test_bucket/backup/secret/secret.pb"] = "Value: \"different\"";
        }
        t.LogLines.clear();
        auto request = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        request.mutable_settings()->set_skip_checksum_validation(InvalidProto);
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
        for (const auto& line : t.LogLines) {
            CheckSecretValueNotPresent(line, SECRET_VALUE);
        }
    }

    Y_UNIT_TEST(MissingPermissionsDoesNotCreateSecret) {
        auto& t = *Backup;
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        t.S3->GetData().erase("/test_bucket/backup/secret/permissions.pb");
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
    }

    Y_UNIT_TEST_TWIN(ClearsRecoveryDataAfterSecretImport, Cancel) {
        TSecretBackupEnv& t = *Backup;
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ true, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();

        size_t reads = 0;
        using TGet = NKikimr::NWrappers::TEvExternalStorage::TEvGetObjectRequest;
        auto gets = t.Runtime.AddObserver<TGet>([&](auto& ev) { reads += TStringBuf(ev->Get()->Request.GetKey()).EndsWith("/secret.pb.enc"); });
        NActors::TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> blocked(t.Runtime);
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ true, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Runtime.WaitFor("secret creation proposed", [&] { return !blocked.empty(); });
        CheckStoredSecret(t, /* present */ true);
        CheckStoredEncryptionKey(t, /* present */ true);

        if constexpr (Cancel) {
            TestCancelImport(t.Runtime, ++t.TxId, "/MyRoot", t.ImportId);
            t.WaitImport(Ydb::StatusIds::CANCELLED);
        } else {
            RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
            blocked.Stop().Unblock();
            t.WaitImport(Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(reads, 1);
            CheckImportAuditAndValueNotPresent(t, "/MyRoot/restored/secret");
            UNIT_ASSERT_VALUES_EQUAL(DescribeSecret(t, "/MyRoot/restored/secret").GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
        }

        CheckStoredSecret(t, /* present */ false);
        CheckStoredEncryptionKey(t, /* present */ false);
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsImportSelection) {
    Y_UNIT_TEST(LateExcludedSecretReplyDoesNotCompleteCancelledImport) {
        TSecretBackupEnv t(/* setupKqp */ false);
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();

        NActors::TBlockEvents<TEvPrivate::TEvImportSchemeReady> schemeReady(t.Runtime, [&](const auto& ev) {
            return ev->Get()->ImportId == t.ImportId;
        });
        auto request = t.BuildImportRequest<false>(/* excludeSecrets */ true, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Runtime.WaitFor("excluded secret scheme is ready", [&] { return !schemeReady.empty(); });
        UNIT_ASSERT(schemeReady.front()->Get()->Success);

        // Hold the progress transaction that would finish the cancellation.
        NActors::TBlockEvents<NKikimr::TEvTxAllocatorClient::TEvAllocate> cancelProgress(t.Runtime, [&](const auto& ev) {
            return ev->Cookie == t.ImportId;
        });
        TestCancelImport(t.Runtime, ++t.TxId, "/MyRoot", t.ImportId);
        t.Runtime.WaitFor("import cancellation is scheduled", [&] { return !cancelProgress.empty(); });

        bool replyDelivered = false;
        auto delivery = t.Runtime.AddObserver<TEvPrivate::TEvImportSchemeReady>([&](const auto& ev) {
            if (ev->Get()->ImportId == t.ImportId) {
                replyDelivered = true;
            }
        });
        schemeReady.Stop().Unblock();
        t.Runtime.WaitFor("excluded secret scheme reply is delivered", [&] { return replyDelivered; });
        const auto result = TestGetImport(t.Runtime, t.ImportId, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponse().GetEntry().GetProgress(), Ydb::Import::ImportProgress::PROGRESS_CANCELLATION);

        cancelProgress.Stop().Unblock();
        t.WaitImport(Ydb::StatusIds::CANCELLED);
    }

    Y_UNIT_TEST_QUAD(KeepsSecretSelectionWhenControlChanges, InitiallyEnabled, Reboot) {
        TSecretBackupEnv t(/* setupKqp */ false);
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();

        auto& control = t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableSecretsImport;
        TControlBoard::SetValue(InitiallyEnabled, control);
        NActors::TBlockEvents<TEvPrivate::TEvImportSchemeReady> schemeReady(t.Runtime, [&](const auto& ev) {
            return ev->Get()->ImportId == t.ImportId;
        });
        auto request = t.BuildImportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Runtime.WaitFor("secret scheme is ready", [&] { return !schemeReady.empty(); });
        TControlBoard::SetValue(!InitiallyEnabled, control);

        if constexpr (Reboot) {
            const auto oldGetter = schemeReady.front()->Sender;
            schemeReady.clear();
            RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
            t.Runtime.WaitFor("secret scheme is ready after reboot", [&] { return !schemeReady.empty(); });
            UNIT_ASSERT_UNEQUAL(schemeReady.front()->Sender, oldGetter);
        }

        schemeReady.Stop().Unblock();
        t.WaitImport(Ydb::StatusIds::SUCCESS);
        const auto result = DescribeSecret(t, "/MyRoot/restored/secret");
        if constexpr (InitiallyEnabled) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
            UNIT_ASSERT_VALUES_EQUAL(result.GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
        }
    }

    Y_UNIT_TEST_QUAD(ExcludeSecretsSelection, SecretsEnabled, IsFs) {
        for (const bool excludeSecrets : {false, true}) {
            TSecretBackupEnv t(/* setupKqp */ false);
            auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
            UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
            t.Wait();
            TControlBoard::SetValue(SecretsEnabled, t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableSecretsImport);
            auto request = t.BuildImportRequest<IsFs>(excludeSecrets, /* encrypted */ false, "/MyRoot/restored");
            UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
            t.WaitImport(Ydb::StatusIds::SUCCESS);
            const auto result = DescribeSecret(t, "/MyRoot/restored/secret");
            if (!SecretsEnabled || excludeSecrets) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result.GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
            }
        }
    }

    Y_UNIT_TEST(ExcludedEncryptedSecretIsNotDownloaded) {
        TSecretBackupEnv t(/* setupKqp */ false);
        auto exportRequest = t.BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ true, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();

        bool readSecret = false;
        using TGet = NKikimr::NWrappers::TEvExternalStorage::TEvGetObjectRequest;
        auto reads = t.Runtime.AddObserver<TGet>([&](const auto& ev) {
            readSecret |= TStringBuf(ev->Get()->Request.GetKey()).EndsWith("/secret.pb.enc");
        });
        auto importRequest = t.BuildImportRequest<false>(/* excludeSecrets */ true, /* encrypted */ true, "/MyRoot/restored");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(importRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::SUCCESS);

        UNIT_ASSERT(!readSecret);
    }

    Y_UNIT_TEST_TWIN(SelectedSecretRejectsNoAcl, IsFs) {
        TSecretBackupEnv t(/* setupKqp */ false);
        auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        t.CreateRequests = 0;
        auto request = t.BuildImportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        request.mutable_settings()->set_no_acl(true);
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 1);
        t.WaitImport(Ydb::StatusIds::CANCELLED);
        const auto result = TestGetImport(t.Runtime, t.ImportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResponse().GetEntry().GetIssues().size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(result.GetResponse().GetEntry().GetIssues(0).message(), "schema secret import requires permissions");
        CheckStoredSecret(t, /* present */ false);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
    }

    Y_UNIT_TEST_TWIN(ExcludedSecretsAllowNoAcl, IsFs) {
        TSecretBackupEnv t(/* setupKqp */ false);
        auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        auto request = t.BuildImportRequest<IsFs>(/* excludeSecrets */ true, /* encrypted */ false, "/MyRoot/restored");
        request.mutable_settings()->set_no_acl(true);
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
    }

    Y_UNIT_TEST_QUAD(DisabledFeatureSkipsSecretsAndAllowsNoAcl, NoAcl, IsFs) {
        for (const bool excludeSecrets : {false, true}) {
            TSecretBackupEnv t(/* setupKqp */ false);
            auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
            UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
            t.Wait();
            // An excluded secret does not need a valid description or a permissions file.
            if constexpr (IsFs) {
                const TFsPath dir = TFsPath(t.TempDir.Path()) / "secret";
                (dir / "permissions.pb").ForceDelete();
                TFileOutput file(dir / "secret.pb");
                file.Write("invalid secret");
                file.Finish();
            } else {
                t.S3->GetData().erase("/test_bucket/backup/secret/permissions.pb");
                t.S3->GetData()["/test_bucket/backup/secret/secret.pb"] = "invalid secret";
            }
            TControlBoard::SetValue(false, t.Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableSecretsImport);
            auto request = t.BuildImportRequest<IsFs>(excludeSecrets, /* encrypted */ false, "/MyRoot/restored");
            request.mutable_settings()->set_no_acl(NoAcl);
            UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
            t.WaitImport(Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
        }
    }

    Y_UNIT_TEST_QUAD(DefaultImportWithoutSelectedSecretsAllowsNoAcl, HasSecret, IsFs) {
        TSecretBackupEnv t(/* setupKqp */ true);
        TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, HasSecret ? "/MyRoot" : "/MyRoot/view");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        auto request = t.BuildImportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/restored");
        request.mutable_settings()->set_no_acl(true);
        if (HasSecret) {
            request.mutable_settings()->add_exclude_regexps("secret");
        }
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.WaitImport(Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/view").GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(DescribePath(t.Runtime, "/MyRoot/restored/secret").GetStatus(), NKikimrScheme::StatusPathDoesNotExist);
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsImportDependencies) {
    Y_UNIT_TEST(ExternalSourceWaitsForSecretAndPermissionsAfterReboot) {
        TSecretBackupEnv t(/* setupKqp */ true);
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "subtree");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.CreateSecret("token", OWNER_SID, /* inherit */ false, "/MyRoot/subtree");
        CreateExternalSourceWithSecret(t);

        NACLib::TDiffACL acl;
        acl.AddAccess(NACLib::EAccessType::Allow, NACLib::SelectRow, EXPORTER_SID);
        TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot/subtree", "token", acl.SerializeAsString(), /* owner */ "");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        const auto permissions = NKikimr::NDataShard::GenYdbPermissions(
            DescribeSecret(t, "/MyRoot/subtree/token").GetPathDescription());
        UNIT_ASSERT(permissions);
        BackupExternalSourceAndSecret(t);

        // Restore in place so the external source's secret references still resolve within the subtree.
        const auto subtree = TestDescribeResult(DescribePath(t.Runtime, "/MyRoot/subtree"), {NLs::Finished});
        TestForceDropUnsafe(t.Runtime, ++t.TxId, subtree.PathId.LocalPathId);
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        RestoreExternalSourceAndSecretAfterReboot(t);

        const auto secret = DescribeSecret(t, "/MyRoot/subtree/token");
        UNIT_ASSERT_VALUES_EQUAL(secret.GetStatus(), NKikimrScheme::StatusSuccess);
        UNIT_ASSERT_VALUES_EQUAL(secret.GetPathDescription().GetSecretDescription().GetValue(), SECRET_VALUE);
        CheckImportedSecretPermissions(secret, *permissions, /* inheritPermissions */ false);
        CheckRestoredExternalSourceReference(t);
    }

    Y_UNIT_TEST_TWIN(DependenciesWaitForSecretAndPermissions, Encrypted) {
        CheckDependencies(/* encrypted */ Encrypted, /* exportSecrets */ true, /* importSecrets */ true);
    }

    Y_UNIT_TEST_TWIN(MissingSecretsDoNotExpandDependencies, ExportSecrets) {
        CheckDependencies(/* encrypted */ false, /* exportSecrets */ ExportSecrets, /* importSecrets */ !ExportSecrets);
    }
}
