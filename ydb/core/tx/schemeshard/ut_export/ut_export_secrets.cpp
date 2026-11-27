#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/datashard/export_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/s3_storage_config.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/backup/proto/proto.h>
#include <ydb/library/testlib/helpers.h>

#include <google/protobuf/util/message_differencer.h>
#include <library/cpp/testing/common/network.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/escape.h>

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

public:
    TSecretExportEnv() {
        Runtime.AuditLogBackends = NKikimr::Tests::CreateTestAuditLogBackends(AuditLines);
        Runtime.SetLogBackend(new NKikimr::Tests::TMemoryLogBackend(LogLines));
        Env.ConstructInPlace(Runtime);
        auto& flags = Runtime.GetAppData().FeatureFlags;
        flags.SetEnableSecretsExport(true);
        flags.SetEnablePermissionsExport(true);
        flags.SetEnableEncryptedExport(true);
        flags.SetEnableExportFiltering(true);
        flags.SetEnableFsBackups(true);
        flags.SetEnableViewExport(true);
        flags.SetEnableSchemaSecrets(true);
        NKikimrConfig::TAuditConfig auditConfig;
        auto* logClass = auditConfig.AddLogClassConfig();
        logClass->SetLogClass(TAuditClass::ExportImport);
        logClass->SetEnableLogging(true);
        logClass->AddLogPhase(TAuditClass::Completed);
        Runtime.GetAppData().AuditConfig = auditConfig;
        GrantExportAccess(OWNER_SID);
        CreateSecret("secret", OWNER_SID, /* inherit */ false);
        Runtime.SetLogPriority(NKikimrServices::SCHEMESHARD_DESCRIBE, NActors::NLog::PRI_DEBUG);
        Runtime.SetLogPriority(NKikimrServices::EXPORT, NActors::NLog::PRI_DEBUG);
        LogLines.clear();
    }

    void GrantExportAccess(const TString& sid) {
        GrantRoot(sid, NACLib::GenericRead | NACLib::GenericWrite);
    }

    void GrantRoot(const TString& sid, const ui32 rights) {
        NACLib::TDiffACL acl;
        acl.AddAccess(NACLib::EAccessType::Allow, rights, sid);
        TestModifyACL(Runtime, ++TxId, "/", "MyRoot", acl.SerializeAsString(), /* owner */ "");
        Env->TestWaitNotification(Runtime, TxId);
    }

    void CreateSecret(const TString& name, const TString& owner, const bool inherit) {
        NKikimrSchemeOp::TSecretSchemaOp secret;
        secret.SetName(name);
        secret.SetValue(SECRET_VALUE);
        secret.SetInheritPermissions(inherit);
        TString description;
        UNIT_ASSERT(NYdb::NBackup::PrintProto(secret, description));
        TestCreateSecret(Runtime, ++TxId, "/MyRoot", description);
        Env->TestWaitNotification(Runtime, TxId);
        NACLib::TDiffACL acl;
        TestModifyACL(Runtime, ++TxId, "/MyRoot", name, acl.SerializeAsString(), owner);
        Env->TestWaitNotification(Runtime, TxId);
    }

    template <bool IsFs>
    auto BuildExportRequest(const bool noSecrets, const bool encrypted,
        const TString& source
    ) {
        using TRequest = std::conditional_t<IsFs, Ydb::Export::ExportToFsRequest, Ydb::Export::ExportToS3Request>;
        TRequest request;
        auto& settings = *request.mutable_settings();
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
        settings.set_no_secrets(noSecrets);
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
    Ydb::Operations::Operation Call(TRequest request, const TString& sid,
        const TVector<TString>& groups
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
            std::move(request), "/MyRoot", serializedToken, Runtime.GetActorSystem(0));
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

private:
    ui16 S3Port = 0;
};

TString ReadBackupFile(const TString& content, const bool encrypted) {
    if (!encrypted) {
        return content;
    }
    auto [plain, iv] = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
        NKikimr::NBackup::TEncryptionKey(ENCRYPTION_KEY), TBuffer(content.data(), content.size()));
    return TString(plain.Data(), plain.Size());
}

void CheckSecretDescription(const TString& payload) {
    NKikimrSchemeOp::TSecretDescription secret;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(payload, secret));
    UNIT_ASSERT(secret.HasValue());
    UNIT_ASSERT_VALUES_EQUAL(secret.GetValue(), SECRET_VALUE);
    UNIT_ASSERT(!secret.HasName());
    UNIT_ASSERT(!secret.HasVersion());
}

void CheckSecretPermissions(const TString& payload, const Ydb::Scheme::ModifyPermissionsRequest& expected) {
    Ydb::Scheme::ModifyPermissionsRequest permissions;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(payload, permissions));
    UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(expected, permissions));
}

void CheckSecretValueNotPresent(TStringBuf text) {
    UNIT_ASSERT(!text.Contains(SECRET_VALUE));
    UNIT_ASSERT(!text.Contains(EscapeC(SECRET_VALUE)));
}

void GrantPathAccess(TSecretExportEnv& t, const TString& path, const ui32 rights) {
    NACLib::TDiffACL acl;
    acl.AddAccess(NACLib::EAccessType::Allow, rights, EXPORTER_SID);
    TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot", path, acl.SerializeAsString(), /* owner */ "");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

template <bool IsFs>
void CheckBackupContainsSecret(const bool encrypted, const bool inheritPermissions) {
    TSecretExportEnv t;
    const TString secretName = inheritPermissions ? "with_inherited_permissions" : "without_inherited_permissions";
    const TString sourcePath = TStringBuilder() << "/MyRoot/" << secretName;
    t.CreateSecret(secretName, OWNER_SID, inheritPermissions);
    GrantPathAccess(t, secretName, NACLib::SelectRow);
    const auto expected = NKikimr::NDataShard::GenYdbPermissions(
        DescribePath(t.Runtime, sourcePath).GetPathDescription());
    UNIT_ASSERT(expected);
    auto exportRequest = t.BuildExportRequest<IsFs>(/* noSecrets */ false, encrypted, sourcePath);
    const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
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
    CheckSecretDescription(ReadBackupFile(files.at(prefix + secretFile), encrypted));
    const TString permissionsFile = encrypted ? "permissions.pb.enc" : "permissions.pb";
    CheckSecretPermissions(ReadBackupFile(files.at(prefix + permissionsFile), encrypted), *expected);
}

void CheckExportUnauthorized(TSecretExportEnv& t, Ydb::Export::ExportToS3Request request) {
    const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {});
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAUTHORIZED, operation.ShortDebugString());
    UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
}

} // namespace

Y_UNIT_TEST_SUITE(TSchemaSecretsExport) {
    Y_UNIT_TEST(SecretRequiresPermissionsExport) {
        TSecretExportEnv t;
        t.Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 1);
    }

    Y_UNIT_TEST_QUAD(BackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(/* encrypted */ false, InheritPermissions);
    }

    Y_UNIT_TEST_QUAD(EncryptedBackupContainsSecretAndPermissions, IsFs, InheritPermissions) {
        CheckBackupContainsSecret<IsFs>(/* encrypted */ true, InheritPermissions);
    }

    Y_UNIT_TEST(SecretEmptyValue) {
        TSecretExportEnv t;
        TestAlterSecret(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "secret" Value: "")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        NKikimrSchemeOp::TSecretDescription secret;
        UNIT_ASSERT(NYdb::NBackup::ParseProto(t.Files<false>().at("/backup/secret/secret.pb"), secret));
        UNIT_ASSERT(secret.HasValue());
        UNIT_ASSERT(secret.GetValue().empty());
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportSelection) {
    Y_UNIT_TEST_QUAD(NoSecretsSelection, SecretsEnabled, IsFs) {
        for (const bool noSecrets : {false, true}) {
            TSecretExportEnv t;
            TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
            t.Env->TestWaitNotification(t.Runtime, t.TxId);
            t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(SecretsEnabled);
            auto request = t.BuildExportRequest<IsFs>(noSecrets, /* encrypted */ false, "/MyRoot");
            const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {});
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
        const auto operation = t.Call(std::move(request), OWNER_SID, /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).message(), "Nothing to export");
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
    }

    Y_UNIT_TEST_QUAD(ExcludedSecretsNeedNoAdditionalChecks, SecretsEnabled, IsFs) {
        TSecretExportEnv t;
        TestCreateView(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "view" QueryText: "SELECT 1")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        t.Runtime.GetAppData().FeatureFlags.SetEnableSecretsExport(SecretsEnabled);
        t.Runtime.GetAppData().FeatureFlags.SetEnablePermissionsExport(false);
        t.GrantExportAccess(EXPORTER_SID);
        auto request = t.BuildExportRequest<IsFs>(SecretsEnabled, /* encrypted */ false, "/MyRoot");
        const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {});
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
        const auto operation = t.Call(std::move(request), EXPORTER_SID, /* groups */ {});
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
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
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
    Y_UNIT_TEST(SecretOwnerNeedsNoFullDatabaseAccess) {
        TSecretExportEnv t;
        const auto root = DescribePath(t.Runtime, "/MyRoot").GetPathDescription().GetSelf();
        NACLib::TSecurityObject security(root.GetOwner(), true);
        UNIT_ASSERT(security.MutableACL()->ParseFromString(root.GetEffectiveACL()));
        const NACLib::TUserToken owner(OWNER_SID, {});
        UNIT_ASSERT(!security.CheckAccess(NACLib::GenericFull, owner));
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}).status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
    }

    Y_UNIT_TEST(FullDatabaseAccessAllowsExport) {
        TSecretExportEnv t;
        t.GrantRoot(EXPORTER_SID, NACLib::GenericFull);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), EXPORTER_SID, /* groups */ {}).status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
    }

    Y_UNIT_TEST(GroupFullDatabaseAccessAllowsExport) {
        TSecretExportEnv t;
        t.GrantRoot("backup-group", NACLib::GenericFull);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), EXPORTER_SID, {"backup-group"}).status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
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

    Y_UNIT_TEST(FullAccessToDirectoryDoesNotAllowExport) {
        TSecretExportEnv t;
        t.GrantExportAccess(EXPORTER_SID);
        TestMkDir(t.Runtime, ++t.TxId, "/MyRoot", "other");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        GrantPathAccess(t, "other", NACLib::GenericFull);
        CheckExportUnauthorized(t, t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret"));
    }

    Y_UNIT_TEST(SecretAnonymousExportIsDenied) {
        TSecretExportEnv t;
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        const auto operation = t.Call(std::move(exportRequest), /* sid */ "", /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT_VALUES_EQUAL(t.CreateRequests, 0);
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportAudit) {
    Y_UNIT_TEST(SecretValueIsNotLoggedOrPersisted) {
        TSecretExportEnv t;
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        UNIT_ASSERT_VALUES_EQUAL(t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {}).status(), Ydb::StatusIds::SUCCESS);
        t.Wait();
        UNIT_ASSERT(!t.LogLines.empty());
        for (const auto& line : t.LogLines) {
            CheckSecretValueNotPresent(line);
        }
        for (const auto& line : t.AuditLines) {
            CheckSecretValueNotPresent(line);
        }
        CheckSecretValueNotPresent(TestGetExport(t.Runtime, t.ExportId, "/MyRoot", Ydb::StatusIds::SUCCESS).ShortDebugString());
        for (const auto& [path, content] : t.Files<false>()) {
            if (path.EndsWith("metadata.json") || path.Contains("SchemaMapping")) {
                CheckSecretValueNotPresent(content);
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
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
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
        const auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Env->TestWaitNotification(t.Runtime, t.ExportId);
        TestGetExport(t.Runtime, t.ExportId, "/MyRoot", Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT(t.Files<false>().contains("/backup/secret/secret.pb"));
        NKikimr::Tests::FindAuditLine(t.AuditLines, "operation=EXPORT SECRET");
    }
}

Y_UNIT_TEST_SUITE(TSchemaSecretsExportRecovery) {
    Y_UNIT_TEST(RebootSeesSecretUpdate) {
        TSecretExportEnv t;
        NActors::TBlockEvents<TEvPrivate::TEvExportSchemeUploadResult> blocked(t.Runtime);
        auto exportRequest = t.BuildExportRequest<false>(/* noSecrets */ false, /* encrypted */ false, "/MyRoot/secret");
        auto operation = t.Call(std::move(exportRequest), OWNER_SID, /* groups */ {});
        UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
        t.Runtime.WaitFor("secret uploaded", [&] { return !blocked.empty(); });
        TestAlterSecret(t.Runtime, ++t.TxId, "/MyRoot", R"(Name: "secret" Value: "updated-value")");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        NACLib::TDiffACL acl;
        TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot", "secret", acl.SerializeAsString(), "new-owner@builtin");
        t.Env->TestWaitNotification(t.Runtime, t.TxId);
        const auto expected = NKikimr::NDataShard::GenYdbPermissions(
            DescribePath(t.Runtime, "/MyRoot/secret").GetPathDescription());
        blocked.Stop();
        RebootTablet(t.Runtime, TTestTxConfig::SchemeShard, t.Runtime.AllocateEdgeActor());
        t.Wait();
        blocked.Unblock();
        TestGetExport(t.Runtime, t.ExportId, "/MyRoot", Ydb::StatusIds::SUCCESS);
        size_t attempts = 0;
        for (const auto& line : t.AuditLines) {
            attempts += TString(line).Contains("operation=EXPORT SECRET");
        }
        UNIT_ASSERT_GE(attempts, 2);
        const auto files = t.Files<false>();
        NKikimrSchemeOp::TSecretDescription secret;
        UNIT_ASSERT(NYdb::NBackup::ParseProto(files.at("/backup/secret/secret.pb"), secret));
        UNIT_ASSERT_VALUES_EQUAL(secret.GetValue(), "updated-value");
        Ydb::Scheme::ModifyPermissionsRequest permissions;
        UNIT_ASSERT(NYdb::NBackup::ParseProto(files.at("/backup/secret/permissions.pb"), permissions));
        UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(*expected, permissions));
    }
}
