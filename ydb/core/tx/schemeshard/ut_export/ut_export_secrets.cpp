#include "secrets_backup_helpers.h"

#include <ydb/core/tx/scheme_cache/scheme_cache.h>

using namespace NSecretBackupTests;

namespace {

TString ReadBackupFile(const TString& content, const bool encrypted) {
    if (!encrypted) {
        return content;
    }
    auto [plain, iv] = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
        NKikimr::NBackup::TEncryptionKey(ENCRYPTION_KEY), TBuffer(content.data(), content.size()));
    return TString(plain.Data(), plain.Size());
}

void CheckSecretDescription(const TString& payload, const TString& expectedValue) {
    NKikimrSchemeOp::TSecretDescription secret;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(payload, secret));
    UNIT_ASSERT(secret.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(secret.GetValue(), expectedValue);
    UNIT_ASSERT(!secret.HasName());
    UNIT_ASSERT(!secret.HasVersion());
}

void CheckSecretPermissions(const TString& payload, const Ydb::Scheme::ModifyPermissionsRequest& expected) {
    Ydb::Scheme::ModifyPermissionsRequest permissions;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(payload, permissions));
    UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(expected, permissions));
}

template <bool IsFs>
void CheckBackupContainsSecret(TSecretBackupEnv& t, const bool encrypted, const bool inheritPermissions, const TString& secretValue) {
    const TString secretName = inheritPermissions ? "with_inherited_permissions" : "without_inherited_permissions";
    const TString sourcePath = TStringBuilder() << "/MyRoot/" << secretName;
    t.CreateSecret(secretName, OWNER_SID, inheritPermissions, "/MyRoot");
    GrantPathAccess(t, secretName, EXPORTER_SID, NACLib::SelectRow);
    const auto expected =
        NKikimr::NDataShard::GenYdbPermissions(DescribePath(t.Runtime, sourcePath).GetPathDescription());
    UNIT_ASSERT(expected);

    auto exportRequest = t.BuildExportRequest<IsFs>(/* excludeSecrets */ false, encrypted, sourcePath);
    const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
    t.Wait();

    const auto files = t.Files<IsFs>();
    const TString secretFile = encrypted ? "secret.pb.enc" : "secret.pb";
    TString prefix;
    for (const auto& [path, content] : files) {
        if (path.EndsWith("/" + secretFile)) {
            prefix = path.substr(0, path.size() - secretFile.size());
        }
    }
    UNIT_ASSERT(prefix);

    CheckSecretDescription(ReadBackupFile(files.at(prefix + secretFile), encrypted), secretValue);
    const TString permissionsFile = encrypted ? "permissions.pb.enc" : "permissions.pb";
    CheckSecretPermissions(ReadBackupFile(files.at(prefix + permissionsFile), encrypted), *expected);
}

void CheckExportUnauthorized(TSecretBackupEnv& t, Ydb::Export::ExportToS3Request request) {
    const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAUTHORIZED, operation.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
}

} // namespace

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExport, TSecretBackupFixture) {
    Y_UNIT_TEST_TWIN(SchemeShardChecksLocalSecretsExportFlag, IsFs) {
        auto observer = Backup->Runtime.AddObserver<TEvExport::TEvCreateExportRequest>([&](auto&) {
            Backup->SetSecretsExport(false);
        });

        auto request = Backup->BuildExportRequest<IsFs>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::BAD_REQUEST, operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(Backup->CreateRequests, 1);
    }

    Y_UNIT_TEST(SecretRequiresPermissionsExportEnabled) {
        Backup->Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(Backup->CreateRequests, 1);
    }

    Y_UNIT_TEST_QUAD(BackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(*Backup, /* encrypted */ false, InheritPermissions, SECRET_VALUE);
    }

    Y_UNIT_TEST_QUAD(EncryptedBackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(*Backup, /* encrypted */ true, InheritPermissions, SECRET_VALUE);
    }

    Y_UNIT_TEST(SecretEmptyValue) {
        TestAlterSecret(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "secret" Value: "")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
        CheckSecretDescription(Backup->Files<false>().at("/backup/secret/secret.pb"), /* expectedValue */ "");
    }
}

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportSelection, TSecretBackupFixture) {
    Y_UNIT_TEST_TWIN(RecursiveS3BackupContainsTableAndSecret, Parquet) {
        TestCreateTable(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        UpdateRow(Backup->Runtime, "table", 1, "value");

        auto request = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot");
        if constexpr (Parquet) {
            Backup->Runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
            request.mutable_settings()->mutable_parquet();
        } else {
            request.mutable_settings()->mutable_ydb_dump();
        }
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();

        const auto files = Backup->Files<false>();
        UNIT_ASSERT(files.contains(Parquet ? "/backup/secret/table/data_00.parquet" : "/backup/secret/table/data_00.csv"));
        CheckSecretDescription(files.at("/backup/secret/secret/secret.pb"), SECRET_VALUE);
        const auto permissions = NKikimr::NDataShard::GenYdbPermissions(
            DescribePath(Backup->Runtime, "/MyRoot/secret").GetPathDescription());
        UNIT_ASSERT(permissions);
        CheckSecretPermissions(files.at("/backup/secret/secret/permissions.pb"), *permissions);
    }

    Y_UNIT_TEST_OCTET(ExcludeSecretsSelection, SecretsEnabled, IsFs, ExcludeSecrets) {
        TestCreateView(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);

        Backup->SetSecretsExport(SecretsEnabled);
        auto request = Backup->BuildExportRequest<IsFs>(ExcludeSecrets, /* encrypted */ false, "/MyRoot");
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();
        bool found = false;
        for (const auto& [path, _] : Backup->Files<IsFs>()) {
            found |= path.EndsWith("/secret.pb");
        }
        UNIT_ASSERT_VALUES_EQUAL(found, SecretsEnabled && !ExcludeSecrets);
    }

    Y_UNIT_TEST(RecursiveExportUsesInitialSecretsSetting) {
        TestCreateView(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        auto& control = Backup->Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableSecretsExport;
        Backup->SetSecretsExport(false);
        auto observer = Backup->Runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](auto& ev) {
            for (const auto& entry : ev->Get()->Request->ResultSet) {
                if (entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindSecret) {
                    Backup->SetSecretsExport(true);
                    return;
                }
            }
        });

        auto request = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot");
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(control.AtomicLoad()->Get(), 1);
        Backup->Wait();
        for (const auto& [path, _] : Backup->Files<false>()) {
            UNIT_ASSERT_C(!path.EndsWith("/secret.pb"), path);
        }
    }

    Y_UNIT_TEST_QUAD(SecretExclusionLeavesNoExportItems, SecretsEnabled, IsFs) {
        Backup->SetSecretsExport(SecretsEnabled);
        auto request = Backup->BuildExportRequest<IsFs>(SecretsEnabled, /* encrypted */ false, "/MyRoot");
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).message(), "Nothing to export");
        UNIT_ASSERT_VALUES_EQUAL(Backup->CreateRequests, 0);
    }

    Y_UNIT_TEST_QUAD(ExplicitSecretSelectionWithDisabledFlag, ExcludeSecrets, IsFs) {
        TestCreateView(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        Backup->SetSecretsExport(false);

        auto request = Backup->BuildExportRequest<IsFs>(ExcludeSecrets, /* encrypted */ false, "/MyRoot/view");
        auto* secret = request.mutable_settings()->add_items();
        secret->set_source_path("/MyRoot/secret");
        const auto operation = Backup->Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        if constexpr (ExcludeSecrets) {
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
            Backup->Wait();
            for (const auto& [path, _] : Backup->Files<IsFs>()) {
                UNIT_ASSERT_C(!path.EndsWith("/secret.pb"), path);
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNSUPPORTED, operation.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(Backup->CreateRequests, 0);
        }
    }

    Y_UNIT_TEST_QUAD(ExcludedSecretsDoNotRequirePermissionsExport, SecretsEnabled, IsFs) {
        TestCreateView(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        Backup->SetSecretsExport(SecretsEnabled);
        Backup->Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        Backup->GrantExportAccess(EXPORTER_SID);
        auto request = Backup->BuildExportRequest<IsFs>(SecretsEnabled, /* encrypted */ false, "/MyRoot");
        const auto operation = Backup->Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();
        for (const auto& [path, _] : Backup->Files<IsFs>()) {
            UNIT_ASSERT_C(!path.EndsWith("/secret.pb"), path);
        }
    }

    Y_UNIT_TEST(SecretRegexpExcludedBeforeAccessChecks) {
        TestCreateView(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        Backup->GrantExportAccess(EXPORTER_SID);
        auto request = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot");
        request.mutable_settings()->add_exclude_regexps("secret");
        const auto operation = Backup->Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();
    }

    Y_UNIT_TEST(SecretDependencyDoesNotExpandExport) {
        TestCreateExternalDataSource(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(
            Name: "source"
            SourceType: "ObjectStorage"
            Location: "https://s3.cloud.net/bucket"
            Auth { Aws {
                AwsAccessKeyIdSecretName: "/MyRoot/secret"
                AwsSecretAccessKeySecretName: "/MyRoot/secret"
                AwsRegion: "ru-central-1"
            } }
        )");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        Backup->SetSecretsExport(false);
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/source");
        const auto operation = Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();
        for (const auto& [path, _] : Backup->Files<false>()) {
            UNIT_ASSERT(!path.Contains("secret.pb"));
        }
    }

    Y_UNIT_TEST(SecretExportToYtRemainsUnsupported) {
        TestExport(Backup->Runtime, ++Backup->TxId, "/MyRoot", R"(
            ExportToYtSettings {
                host: "localhost"
                items { source_path: "/MyRoot/secret" destination_path: "//secret" }
            }
        )", /* userSID */ "", /* peerName */ "", Ydb::StatusIds::BAD_REQUEST);
    }

}

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportAccess, TSecretBackupFixture) {
    Y_UNIT_TEST(SecretOwnerNeedsNoDatabaseManagementAccess) {
        const auto root = DescribePath(Backup->Runtime, "/MyRoot").GetPathDescription().GetSelf();
        NACLib::TSecurityObject security(root.GetOwner(), true);
        UNIT_ASSERT(security.MutableACL()->ParseFromString(root.GetEffectiveACL()));
        const NACLib::TUserToken owner(OWNER_SID, /* groupSIDs */ {});
        UNIT_ASSERT(!security.CheckAccess(NACLib::GenericManage, owner));

        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
    }

    Y_UNIT_TEST(DatabaseManagementAccessAllowsExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        Backup->GrantOnRoot(EXPORTER_SID, NACLib::GenericManage);

        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(Backup->Call(std::move(exportRequest), EXPORTER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
    }

    Y_UNIT_TEST(GroupDatabaseManagementAccessAllowsExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        Backup->GrantOnRoot("backup-group", NACLib::GenericManage);

        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(Backup->Call(std::move(exportRequest), EXPORTER_SID, {"backup-group"}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
    }

    Y_UNIT_TEST_TWIN(OneDatabaseManagementPermissionDoesNotAllowExport, GrantCreate) {
        Backup->GrantExportAccess(EXPORTER_SID);
        Backup->GrantOnRoot(EXPORTER_SID, GrantCreate ? NACLib::CreateDatabase : NACLib::DropDatabase);

        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(SelectRowDoesNotAllowExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        GrantPathAccess(*Backup, "secret", EXPORTER_SID, NACLib::SelectRow);

        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToSecretDoesNotAllowExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        GrantPathAccess(*Backup, "secret", EXPORTER_SID, NACLib::GenericFull);

        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToDirectoryDoesNotAllowExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        TestMkDir(Backup->Runtime, ++Backup->TxId, "/MyRoot", "other");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        GrantPathAccess(*Backup, "other", EXPORTER_SID, NACLib::GenericFull);
        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(DirectoryUsedAsDatabaseDoesNotGrantAccessToSecret) {
        TestMkDir(Backup->Runtime, ++Backup->TxId, "/MyRoot", "directory");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        GrantPathAccess(*Backup, "directory", EXPORTER_SID, NACLib::GenericFull);
        TestCreateSecret(Backup->Runtime, ++Backup->TxId, "/MyRoot/directory",
            R"(Name: "secret" Value: "test-value" InheritPermissions: false)");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);

        auto request = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/directory/secret");
        const auto operation = Backup->Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot/directory");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAUTHORIZED, operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(operation.issues(0).message(), "requires ownership");
        UNIT_ASSERT_VALUES_EQUAL(Backup->CreateRequests, 0);
    }

    Y_UNIT_TEST(MustOwnEverySelectedSecret) {
        Backup->GrantExportAccess(EXPORTER_SID);
        Backup->CreateSecret("owned", EXPORTER_SID, /* inherit */ false, "/MyRoot");

        auto request = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        auto* item = request.mutable_settings()->add_items();
        item->set_source_path("/MyRoot/owned");
        item->set_destination_prefix("owned");
        CheckExportUnauthorized(*Backup, std::move(request));
    }

    Y_UNIT_TEST(SecretExportSucceedsWithoutUserToken) {
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(exportRequest), /* sid */ "", /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        Backup->Wait();
        CheckSecretDescription(Backup->Files<false>().at("/backup/secret/secret.pb"), SECRET_VALUE);
    }
}

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportAudit, TSecretBackupFixture) {
    Y_UNIT_TEST(SecretValueIsNotLoggedOrPersisted) {
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
        UNIT_ASSERT(!Backup->LogLines.empty());
        for (const auto& line : Backup->LogLines) {
            CheckSecretValueNotPresent(line, SECRET_VALUE);
        }
        for (const auto& line : Backup->AuditLines) {
            CheckSecretValueNotPresent(line, SECRET_VALUE);
        }
        CheckSecretValueNotPresent(
            TestGetExport(Backup->Runtime, Backup->ExportId, "/MyRoot", Ydb::StatusIds::SUCCESS).ShortDebugString(),
            SECRET_VALUE
        );
        for (const auto& [path, content] : Backup->Files<false>()) {
            if (path.EndsWith("metadata.json") || path.Contains("SchemaMapping")) {
                CheckSecretValueNotPresent(content, SECRET_VALUE);
            }
        }
    }

    Y_UNIT_TEST(SecretAuditPrecedesValueUpload) {
        bool valueUploadSeen = false;
        using TPut = NKikimr::NWrappers::TEvExternalStorage::TEvPutObjectRequest;
        auto observer = Backup->Runtime.AddObserver<TPut>([&](auto& ev) {
            if (TString(ev->Get()->Request.GetKey()).EndsWith("/secret.pb")) {
                valueUploadSeen = true;
                const auto audit = NKikimr::Tests::FindAuditLine(Backup->AuditLines, "operation=EXPORT SECRET");
                UNIT_ASSERT_STRING_CONTAINS(audit, "subject=owner@builtin");
                UNIT_ASSERT_STRING_CONTAINS(audit, "path=/MyRoot/secret");
                UNIT_ASSERT_STRING_CONTAINS(audit, TStringBuilder() << "id=" << Backup->ExportId);
            }
        });
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        Backup->Wait();
        UNIT_ASSERT(valueUploadSeen);
        NKikimr::Tests::FindAuditLine(Backup->AuditLines, "operation=EXPORT SECRET");
    }

    Y_UNIT_TEST(SecretAuditSurvivesLaterUploadFailure) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        auto observer = Backup->Runtime.AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            const TString key(ev->Get()->Request.GetKey());
            if (!key.EndsWith("/permissions.pb")) {
                return;
            }
            Aws::Client::AWSError<Aws::S3::S3Errors> error(
                Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "Injected permissions upload failure", false);
            error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
            Backup->Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvPutObjectResponse(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
            ev.Reset();
        });
        auto exportRequest = Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = Backup->Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->ExportId);
        TestGetExport(Backup->Runtime, Backup->ExportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(Backup->Files<false>().contains("/backup/secret/secret.pb"));
        NKikimr::Tests::FindAuditLine(Backup->AuditLines, "operation=EXPORT SECRET");
    }
}
