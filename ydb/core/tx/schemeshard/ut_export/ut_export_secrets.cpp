#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/datashard/export_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/s3_storage_config.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/backup/proto/proto.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/common/network.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/escape.h>

#include <google/protobuf/util/message_differencer.h>

#include <type_traits>

using namespace NSchemeShardUT_Private;
using namespace NKikimr::NWrappers::NTestHelpers;

namespace {

using TAuditClass = NKikimrConfig::TAuditConfig::TLogClassConfig;
const TString OWNER_SID = "owner@builtin";
const TString EXPORTER_SID = "exporter@builtin";
const TString SECRET_VALUE = "secret-export-control-value\n\"quoted\"\\escaped";
const TString ENCRYPTION_KEY = "0123456789abcdef";

class TSecretExportEnv {
public:
    std::vector<std::string> AuditLines;
    std::vector<std::string> LogLines;
    TTestBasicRuntime Runtime;
    TMaybe<TTestEnv> Env;
    TTempDir TempDir;
    NTesting::TPortHolder Port;
    TMaybe<TS3Mock> S3;
    ui64 TxId = 100;
    ui64 ExportId = 0;
    size_t CreateRequests = 0;

private:
    ui16 S3Port = 0;

public:
    TSecretExportEnv() {
        Runtime.SetLogBackend(new NKikimr::Tests::TMemoryLogBackend(LogLines));

        Runtime.AuditLogBackends = NKikimr::Tests::CreateTestAuditLogBackends(AuditLines);
        Env.ConstructInPlace(Runtime);

        SetSecretsExport(true);
        auto& flags = Runtime.GetAppData().FeatureFlags;
        flags.SetEnableEncryptedExport(true);
        flags.SetEnableFsBackups(true);

        Runtime.SetLogPriority(NKikimrServices::SCHEMESHARD_DESCRIBE, NActors::NLog::PRI_DEBUG);
        Runtime.SetLogPriority(NKikimrServices::EXPORT, NActors::NLog::PRI_DEBUG);
        LogLines.clear();

        NKikimrConfig::TAuditConfig auditConfig;
        auto* logClass = auditConfig.AddLogClassConfig();
        logClass->SetLogClass(TAuditClass::ExportImport);
        logClass->SetEnableLogging(true);
        logClass->AddLogPhase(TAuditClass::Completed);
        Runtime.GetAppData().AuditConfig = auditConfig;

        GrantExportAccess(OWNER_SID);
        CreateSecret("secret", OWNER_SID, /* inherit */ false);
    }

    void SetSecretsExport(const bool enabled) {
        TControlBoard::SetValue(enabled, Runtime.GetAppData().Icb->BackupControls.S3Controls.EnableSecretsExport);
    }

    void GrantExportAccess(const TString& sid) {
        GrantOnRoot(sid, NACLib::GenericRead | NACLib::GenericWrite);
    }

    void GrantOnRoot(const TString& sid, const ui32 rights) {
        NACLib::TDiffACL acl;
        acl.AddAccess(NACLib::EAccessType::Allow, rights, sid);
        TestModifyACL(Runtime, ++TxId, "/", "MyRoot", acl.SerializeAsString(), /* owner */ "");
        Env->TestWaitNotification(Runtime, TxId);
    }

    void CreateSecret(const TString& name, const TString& owner, const bool inherit) {
        // Setup the secret
        NKikimrSchemeOp::TSecretSchemaOp secret;
        secret.SetName(name);
        secret.SetValue(SECRET_VALUE);
        secret.SetInheritPermissions(inherit);
        TString description;
        UNIT_ASSERT(NYdb::NBackup::PrintProto(secret, description));
        TestCreateSecret(Runtime, ++TxId, "/MyRoot", description);
        Env->TestWaitNotification(Runtime, TxId);

        // Setup its ACL and owner
        NACLib::TDiffACL acl;
        TestModifyACL(Runtime, ++TxId, "/MyRoot", name, acl.SerializeAsString(), owner);
        Env->TestWaitNotification(Runtime, TxId);
    }

    template <bool IsFs>
    auto BuildExportRequest(const bool excludeSecrets, const bool encrypted, const TString& source) {
        using TRequest = std::conditional_t<IsFs, Ydb::Export::ExportToFsRequest, Ydb::Export::ExportToS3Request>;
        TRequest request;
        auto& settings = *request.mutable_settings();
        settings.set_exclude_secrets(excludeSecrets);

        if constexpr (IsFs) {
            settings.set_base_path(TempDir.Path());
        } else {
            if (!S3) {
                Port = NTesting::GetFreePort();
                const ui16 port = Port;
                S3.ConstructInPlace(THashMap<TString, TString>{}, TS3Mock::TSettings(port));
                UNIT_ASSERT(S3->Start());
                S3Port = port;
            }
            settings.set_endpoint(TStringBuilder() << "localhost:" << S3Port);
            settings.set_scheme(Ydb::Export::ExportToS3Settings::HTTP);
            settings.set_bucket("test_bucket");
            settings.set_access_key("test_key");
            settings.set_secret_key("test_secret");
            settings.set_disable_virtual_addressing(true);
            settings.set_destination_prefix("backup");
        }

        if (encrypted) {
            auto* encryption = settings.mutable_encryption_settings();
            encryption->set_encryption_algorithm("AES-128-GCM");
            encryption->mutable_symmetric_key()->set_key(ENCRYPTION_KEY);
        }
        auto* item = settings.add_items();
        item->set_source_path(source);
        if (!encrypted) {
            if constexpr (IsFs) {
                item->set_destination_path("secret");
            } else {
                item->set_destination_prefix("secret");
            }
        }
        return request;
    }

    template <typename TRequest>
    Ydb::Operations::Operation Call(
        TRequest request, const TString& sid, const TVector<TString>& groups, const TString& database
    ) {
        using TResponse = std::conditional_t<std::is_same_v<TRequest, Ydb::Export::ExportToFsRequest>,
            Ydb::Export::ExportToFsResponse, Ydb::Export::ExportToS3Response>;
        using TRpc = NKikimr::NGRpcService::TGrpcRequestOperationCall<TRequest, TResponse>;
        TMaybe<TString> serializedToken;
        if (sid) {
            NACLib::TUserToken token(sid, groups);
            serializedToken = token.SerializeAsString();
        }
        auto observer = Runtime.AddObserver<TEvExport::TEvCreateExportRequest>([&](auto& ev) {
            ExportId = ev->Get()->Record.GetTxId();
            ++CreateRequests;
        });
        auto future = NKikimr::NRpcService::DoLocalRpc<TRpc>(
            std::move(request), database, serializedToken, Runtime.GetActorSystem(0));
        Runtime.WaitFor("secret export RPC", [&] { return future.HasValue() || future.HasException(); });
        return future.GetValueSync().operation();
    }

    void Wait() {
        UNIT_ASSERT(ExportId);
        Env->TestWaitNotification(Runtime, ExportId);
        TestGetExport(Runtime, ExportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
    }

    template <bool IsFs>
    THashMap<TString, TString> Files() {
        if constexpr (!IsFs) {
            THashMap<TString, TString> result;
            for (const auto& [path, content] : S3->GetData()) {
                TStringBuf key(path);
                UNIT_ASSERT(key.SkipPrefix("/test_bucket"));
                result[TString(key)] = content;
            }
            return result;
        } else {
            THashMap<TString, TString> result;
            std::function<void(const TFsPath&)> visit = [&](const TFsPath& directory) {
                TVector<TString> names;
                directory.ListNames(names);
                for (const auto& name : names) {
                    const auto path = directory / name;
                    if (path.IsDirectory()) {
                        visit(path);
                    } else {
                        result[path.GetPath()] = TFileInput(path).ReadAll();
                    }
                }
            };
            visit(TFsPath(TempDir.Path()));
            return result;
        }
    }
};

class TSecretExportFixture : public NUnitTest::TBaseFixture {
protected:
    TMaybe<TSecretExportEnv> Backup;

    void SetUp(NUnitTest::TTestContext&) override {
        Backup.ConstructInPlace();
    }

    void TearDown(NUnitTest::TTestContext&) override {
        Backup.Clear();
    }
};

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

void CheckSecretValueNotPresent(TStringBuf text, const TString& secretValue) {
    UNIT_ASSERT(!text.Contains(secretValue));
    UNIT_ASSERT(!text.Contains(EscapeC(secretValue)));
}

void GrantPathAccess(TSecretExportEnv& t, const TString& path, const ui32 rights) {
    NACLib::TDiffACL acl;
    acl.AddAccess(NACLib::EAccessType::Allow, rights, EXPORTER_SID);
    TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot", path, acl.SerializeAsString(), /* owner */ "");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

template <bool IsFs>
void CheckBackupContainsSecret(TSecretExportEnv& t, const bool encrypted, const bool inheritPermissions, const TString& secretValue) {
    const TString secretName = inheritPermissions ? "with_inherited_permissions" : "without_inherited_permissions";
    const TString sourcePath = TStringBuilder() << "/MyRoot/" << secretName;
    t.CreateSecret(secretName, OWNER_SID, inheritPermissions);
    GrantPathAccess(t, secretName, NACLib::SelectRow);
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

void CheckExportUnauthorized(TSecretExportEnv& t, Ydb::Export::ExportToS3Request request) {
    const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAUTHORIZED, operation.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
}

} // namespace

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExport, TSecretExportFixture) {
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
        CheckSecretDescription(Backup->Files<false>().at("/backup/secret/secret.pb"), "");
    }
}

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportSelection, TSecretExportFixture) {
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

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportAccess, TSecretExportFixture) {
    Y_UNIT_TEST(SecretOwnerNeedsNoDatabaseManagementAccess) {
        const auto root = DescribePath(Backup->Runtime, "/MyRoot").GetPathDescription().GetSelf();
        NACLib::TSecurityObject security(root.GetOwner(), true);
        UNIT_ASSERT(security.MutableACL()->ParseFromString(root.GetEffectiveACL()));
        const NACLib::TUserToken owner(OWNER_SID, {});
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
        GrantPathAccess(*Backup, "secret", NACLib::SelectRow);

        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToSecretDoesNotAllowExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        GrantPathAccess(*Backup, "secret", NACLib::GenericFull);

        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToDirectoryDoesNotAllowExport) {
        Backup->GrantExportAccess(EXPORTER_SID);
        TestMkDir(Backup->Runtime, ++Backup->TxId, "/MyRoot", "other");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        GrantPathAccess(*Backup, "other", NACLib::GenericFull);
        CheckExportUnauthorized(*Backup, Backup->BuildExportRequest<false>(/* excludeSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(DirectoryUsedAsDatabaseDoesNotGrantAccessToSecret) {
        TestMkDir(Backup->Runtime, ++Backup->TxId, "/MyRoot", "directory");
        Backup->Env->TestWaitNotification(Backup->Runtime, Backup->TxId);
        GrantPathAccess(*Backup, "directory", NACLib::GenericFull);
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
        Backup->CreateSecret("owned", EXPORTER_SID, /* inherit */ false);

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

Y_UNIT_TEST_SUITE_F(TSchemaSecretsExportAudit, TSecretExportFixture) {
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
            Backup->Runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                NActors::NewEvent<TEvPutObjectResponse>(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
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
