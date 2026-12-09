#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/datashard/export_common.h>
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

        auto& flags = Runtime.GetAppData().FeatureFlags;
        flags.SetEnableSecretsExport(true);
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
    auto BuildExportRequest(const bool noSecrets, const bool encrypted, const TString& source) {
        using TRequest = std::conditional_t<IsFs, Ydb::Export::ExportToFsRequest, Ydb::Export::ExportToS3Request>;
        TRequest request;
        auto& settings = *request.mutable_settings();
        settings.set_no_secrets(noSecrets);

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
void CheckBackupContainsSecret(const bool encrypted, const bool inheritPermissions, const TString& secretValue) {
    TSecretExportEnv t;
    const TString secretName = inheritPermissions ? "with_inherited_permissions" : "without_inherited_permissions";
    const TString sourcePath = TStringBuilder() << "/MyRoot/" << secretName;
    t.CreateSecret(secretName, OWNER_SID, inheritPermissions);
    GrantPathAccess(t, secretName, NACLib::SelectRow);
    const auto expected =
        NKikimr::NDataShard::GenYdbPermissions(DescribePath(t.Runtime, sourcePath).GetPathDescription());
    UNIT_ASSERT(expected);

    auto exportRequest = t.BuildExportRequest<IsFs>(/* noSecrets */ false, encrypted, sourcePath);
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

Y_UNIT_TEST_SUITE(TSchemaSecretsExport) {
    Y_UNIT_TEST_TWIN(SchemeShardChecksLocalSecretsExportFlag, IsFs) {
        TSecretExportEnv t;
        auto observer = t.Runtime.AddObserver<TEvExport::TEvCreateExportRequest>([&](auto&) {
            t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(false);
        });

        auto request = t.BuildExportRequest<IsFs>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::BAD_REQUEST, operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 1);
    }

    Y_UNIT_TEST(SecretRequiresPermissionsExportEnabled) {
        TSecretExportEnv t;
        t.Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 1);
    }

    Y_UNIT_TEST_QUAD(BackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(/* encrypted */ false, InheritPermissions, SECRET_VALUE);
    }

    Y_UNIT_TEST_QUAD(EncryptedBackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(/* encrypted */ true, InheritPermissions, SECRET_VALUE);
    }

    Y_UNIT_TEST(SecretEmptyValue) {
        TSecretExportEnv t;
        TestAlterSecret(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "secret" Value: "")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        CheckSecretDescription(t.Files<false>().at("/backup/secret/secret.pb"), "");
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportSelection) {
    Y_UNIT_TEST_TWIN(SecretSelectionDependsOnS3ExportFormat, Parquet) {
        TSecretExportEnv t;
        TestCreateTable(t.Runtime, ++t.TxId, "/MyRoot", R"(
            Name: "table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "value" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        UpdateRow(t.Runtime, "table", 1, "value");

        auto request = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot");
        if constexpr (Parquet) {
            t.Runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
            request.mutable_settings()->mutable_parquet();
        } else {
            request.mutable_settings()->mutable_ydb_dump();
        }
        const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        t.Wait();

        const auto files = t.Files<false>();
        UNIT_ASSERT(files.contains(Parquet ? "/backup/secret/table/data_00.parquet" : "/backup/secret/table/data_00.csv"));
        UNIT_ASSERT_VALUES_EQUAL(files.contains("/backup/secret/secret/secret.pb"), !Parquet);
    }

    Y_UNIT_TEST(SchemeShardRejectsSecretInParquetExport) {
        TSecretExportEnv t;
        t.Runtime.GetAppData().FeatureFlags.SetEnableExportInParquet(true);
        TestExport(t.Runtime, ++t.TxId, "/MyRoot", R"(
            ExportToS3Settings {
                parquet {}
                items { source_path: "/MyRoot/secret" destination_prefix: "secret" }
            }
        )", OWNER_SID, /* peerName */ "", Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST_QUAD(NoSecretsSelection, SecretsEnabled, IsFs) {
        for (const bool noSecrets : {false, true}) {
            TSecretExportEnv t;
            TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
            t.Env->TestWaitNotification(t.Runtime, t.TxId);

            t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(SecretsEnabled);
            auto request = t.BuildExportRequest<IsFs>(noSecrets, /* encrypted */ false, "/MyRoot");
            const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
            t.Wait();
            bool found = false;
            for (const auto& [path, _] : t.Files<IsFs>()) {
                found |= path.EndsWith("/secret.pb");
            }
            UNIT_ASSERT_VALUES_EQUAL(found, SecretsEnabled && !noSecrets);
        }
    }

    Y_UNIT_TEST_QUAD(SecretExclusionLeavesNoExportItems, SecretsEnabled, IsFs) {
        TSecretExportEnv t;
        t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(SecretsEnabled);
        auto request = t.BuildExportRequest<IsFs>(SecretsEnabled, /* encrypted */ false, "/MyRoot");
        const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).message(), "Nothing to export");
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
    }

    Y_UNIT_TEST_QUAD(ExplicitSecretSelectionWithDisabledFlag, NoSecrets, IsFs) {
        TSecretExportEnv t;
        TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(false);

        auto request = t.BuildExportRequest<IsFs>(NoSecrets, /* encrypted */ false, "/MyRoot/view");
        auto* secret = request.mutable_settings()->add_items();
        secret->set_source_path("/MyRoot/secret");
        const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {}, "/MyRoot");
        if constexpr (NoSecrets) {
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
            t.Wait();
            for (const auto& [path, _] : t.Files<IsFs>()) {
                UNIT_ASSERT_C(!path.EndsWith("/secret.pb"), path);
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNSUPPORTED, operation.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
        }
    }

    Y_UNIT_TEST_QUAD(ExcludedSecretsNeedNoAdditionalChecks, SecretsEnabled, IsFs) {
        TSecretExportEnv t;
        TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(SecretsEnabled);
        t.Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        t.GrantExportAccess(EXPORTER_SID);
        auto request = t.BuildExportRequest<IsFs>(SecretsEnabled, /* encrypted */ false, "/MyRoot");
        const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        t.Wait();
        for (const auto& [path, _] : t.Files<IsFs>()) {
            UNIT_ASSERT_C(!path.EndsWith("/secret.pb"), path);
        }
    }

    Y_UNIT_TEST(SecretRegexpExcludedBeforeAccessChecks) {
        TSecretExportEnv t;
        TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.GrantExportAccess(EXPORTER_SID);
        auto request = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot");
        request.mutable_settings()->add_exclude_regexps("secret");
        const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        t.Wait();
    }

    Y_UNIT_TEST(SecretDependencyDoesNotExpandExport) {
        TSecretExportEnv t;
        TestCreateExternalDataSource(t.Runtime, ++t.TxId, "/MyRoot", R"(
            Name: "source"
            SourceType: "ObjectStorage"
            Location: "https://s3.cloud.net/bucket"
            Auth { Aws {
                AwsAccessKeyIdSecretName: "/MyRoot/secret"
                AwsSecretAccessKeySecretName: "/MyRoot/secret"
                AwsRegion: "ru-central-1"
            } }
        )");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(false);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/source");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        t.Wait();
        for (const auto& [path, _] : t.Files<false>()) {
            UNIT_ASSERT(!path.Contains("secret.pb"));
        }
    }

    Y_UNIT_TEST(SecretExportToYtRemainsUnsupported) {
        TSecretExportEnv t;
        TestExport(t.Runtime, ++t.TxId, "/MyRoot", R"(
            ExportToYtSettings {
                host: "localhost"
                items { source_path: "/MyRoot/secret" destination_path: "//secret" }
            }
        )", /* userSID */ "", /* peerName */ "", Ydb::StatusIds::BAD_REQUEST);
    }

}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportAccess) {
    Y_UNIT_TEST(SecretOwnerNeedsNoDatabaseManagementAccess) {
        TSecretExportEnv t;
        const auto root = DescribePath(t.Runtime, "/MyRoot").GetPathDescription().GetSelf();
        NACLib::TSecurityObject security(root.GetOwner(), true);
        UNIT_ASSERT(security.MutableACL()->ParseFromString(root.GetEffectiveACL()));
        const NACLib::TUserToken owner(OWNER_SID, {});
        UNIT_ASSERT(!security.CheckAccess(NACLib::GenericManage, owner));

        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
    }

    Y_UNIT_TEST(DatabaseManagementAccessAllowsExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        t.GrantOnRoot(EXPORTER_SID, NACLib::GenericManage);

        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), EXPORTER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
    }

    Y_UNIT_TEST(GroupDatabaseManagementAccessAllowsExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        t.GrantOnRoot("backup-group", NACLib::GenericManage);

        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), EXPORTER_SID, {"backup-group"}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
    }

    Y_UNIT_TEST_TWIN(OneDatabaseManagementPermissionDoesNotAllowExport, GrantCreate) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        t.GrantOnRoot(EXPORTER_SID, GrantCreate ? NACLib::CreateDatabase : NACLib::DropDatabase);

        CheckExportUnauthorized(t, t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(SelectRowDoesNotAllowExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        GrantPathAccess(t, "secret", NACLib::SelectRow);

        CheckExportUnauthorized(t, t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToSecretDoesNotAllowExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        GrantPathAccess(t, "secret", NACLib::GenericFull);

        CheckExportUnauthorized(t, t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(FullAccessToDirectoryDoesNotAllowExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "other");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        GrantPathAccess(t, "other", NACLib::GenericFull);
        CheckExportUnauthorized(t, t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(DirectoryUsedAsDatabaseDoesNotGrantAccessToSecret) {
        TSecretExportEnv t;
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "directory");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        GrantPathAccess(t, "directory", NACLib::GenericFull);
        TestCreateSecret(t.Runtime, ++t.TxId, "/MyRoot/directory",
            R"(Name: "secret" Value: "test-value" InheritPermissions: false)");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);

        auto request = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/directory/secret");
        const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {}, "/MyRoot/directory");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAUTHORIZED, operation.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(operation.issues(0).message(), "requires ownership");
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
    }

    Y_UNIT_TEST(MustOwnEverySelectedSecret) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        t.CreateSecret("owned", EXPORTER_SID, /* inherit */ false);

        auto request = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        auto* item = request.mutable_settings()->add_items();
        item->set_source_path("/MyRoot/owned");
        item->set_destination_prefix("owned");
        CheckExportUnauthorized(t, std::move(request));
    }

    Y_UNIT_TEST(SecretExportSucceedsWithoutUserToken) {
        TSecretExportEnv t;
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), /* sid */ "", /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.ShortDebugString());
        t.Wait();
        CheckSecretDescription(t.Files<false>().at("/backup/secret/secret.pb"), SECRET_VALUE);
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportAudit) {
    Y_UNIT_TEST(SecretValueIsNotLoggedOrPersisted) {
        TSecretExportEnv t;
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot").status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        UNIT_ASSERT(!t.LogLines.empty());
        for (const auto& line : t.LogLines) {
            CheckSecretValueNotPresent(line, SECRET_VALUE);
        }
        for (const auto& line : t.AuditLines) {
            CheckSecretValueNotPresent(line, SECRET_VALUE);
        }
        CheckSecretValueNotPresent(
            TestGetExport(t.Runtime, t.ExportId, "/MyRoot", Ydb::StatusIds::SUCCESS).ShortDebugString(),
            SECRET_VALUE
        );
        for (const auto& [path, content] : t.Files<false>()) {
            if (path.EndsWith("metadata.json") || path.Contains("SchemaMapping")) {
                CheckSecretValueNotPresent(content, SECRET_VALUE);
            }
        }
    }

    Y_UNIT_TEST(SecretAuditPrecedesValueUpload) {
        TSecretExportEnv t;
        bool valueUploadSeen = false;
        using TPut = NKikimr::NWrappers::TEvExternalStorage::TEvPutObjectRequest;
        auto observer = t.Runtime.AddObserver<TPut>([&](auto& ev) {
            if (TString(ev->Get()->Request.GetKey()).EndsWith("/secret.pb")) {
                valueUploadSeen = true;
                const auto audit = NKikimr::Tests::FindAuditLine(t.AuditLines, "operation=EXPORT SECRET");
                UNIT_ASSERT_STRING_CONTAINS(audit, "subject=owner@builtin");
                UNIT_ASSERT_STRING_CONTAINS(audit, "path=/MyRoot/secret");
                UNIT_ASSERT_STRING_CONTAINS(audit, TStringBuilder() << "id=" << t.ExportId);
            }
        });
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        UNIT_ASSERT(valueUploadSeen);
        NKikimr::Tests::FindAuditLine(t.AuditLines, "operation=EXPORT SECRET");
    }

    Y_UNIT_TEST(SecretAuditSurvivesLaterUploadFailure) {
        using namespace NKikimr::NWrappers::NExternalStorage;
        TSecretExportEnv t;
        auto observer = t.Runtime.AddObserver<TEvPutObjectRequest>([&](auto& ev) {
            const TString key(ev->Get()->Request.GetKey());
            if (!key.EndsWith("/permissions.pb")) {
                return;
            }
            Aws::Client::AWSError<Aws::S3::S3Errors> error(
                Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "Injected permissions upload failure", false);
            error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
            t.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvPutObjectResponse(key, TEvPutObjectResponse::TOutcome(std::move(error)))), 0, true);
            ev.Reset();
        });
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}, "/MyRoot");
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Env->TestWaitNotification(t.Runtime, t.ExportId);
        TestGetExport(t.Runtime, t.ExportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(t.Files<false>().contains("/backup/secret/secret.pb"));
        NKikimr::Tests::FindAuditLine(t.AuditLines, "operation=EXPORT SECRET");
    }
}
