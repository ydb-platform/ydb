#pragma once

#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/audit_helpers/audit_helper.h>
#include <ydb/core/tx/datashard/export_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/s3_storage_config.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

#include <ydb/library/backup/proto/proto.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/common/network.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/folder/tempdir.h>
#include <util/stream/file.h>
#include <util/string/escape.h>

#include <type_traits>

using namespace NSchemeShardUT_Private;
using namespace NKikimr::NWrappers::NTestHelpers;

namespace NSecretBackupTests {

template <typename TRequest>
struct TBackupRpcTraits;
template <>
struct TBackupRpcTraits<Ydb::Export::ExportToS3Request> {
    using TResponse = Ydb::Export::ExportToS3Response;
    static constexpr bool IsImport = false;
};
template <>
struct TBackupRpcTraits<Ydb::Export::ExportToFsRequest> {
    using TResponse = Ydb::Export::ExportToFsResponse;
    static constexpr bool IsImport = false;
};
template <>
struct TBackupRpcTraits<Ydb::Import::ImportFromS3Request> {
    using TResponse = Ydb::Import::ImportFromS3Response;
    static constexpr bool IsImport = true;
};
template <>
struct TBackupRpcTraits<Ydb::Import::ImportFromFsRequest> {
    using TResponse = Ydb::Import::ImportFromFsResponse;
    static constexpr bool IsImport = true;
};

using TAuditClass = NKikimrConfig::TAuditConfig::TLogClassConfig;
inline const TString OWNER_SID = "owner@builtin";
inline const TString EXPORTER_SID = "exporter@builtin";
inline const TString SECRET_VALUE = "secret-export-control-value\n\"quoted\"\\escaped";
inline const TString ENCRYPTION_KEY = "0123456789abcdef";

inline void CheckSecretValueNotPresent(TStringBuf text, const TString& value) {
    UNIT_ASSERT(!text.Contains(value));
    UNIT_ASSERT(!text.Contains(EscapeC(value)));
}

class TSecretBackupEnv {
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
    ui64 ImportId = 0;
    size_t CreateRequests = 0;

public:
    explicit TSecretBackupEnv(const bool setupKqp) {
        Runtime.AuditLogBackends = NKikimr::Tests::CreateTestAuditLogBackends(AuditLines);
        Runtime.SetLogBackend(new NKikimr::Tests::TMemoryLogBackend(LogLines));
        Env.ConstructInPlace(Runtime, TTestEnvOptions()
            .RunFakeConfigDispatcher(setupKqp)
            .SetupKqpProxy(setupKqp)
            .InitYdbDriver(setupKqp));
        auto& flags = Runtime.GetAppData().FeatureFlags;
        auto& controls = Runtime.GetAppData().Icb->BackupControls.S3Controls;
        SetSecretsExport(/* enabled */ true);
        TControlBoard::SetValue(true, controls.EnableSecretsImport);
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
        CreateSecret("secret", OWNER_SID, /* inherit */ false, "/MyRoot");
        Runtime.SetLogPriority(NKikimrServices::SCHEMESHARD_DESCRIBE, NActors::NLog::PRI_DEBUG);
        Runtime.SetLogPriority(NKikimrServices::EXPORT, NActors::NLog::PRI_DEBUG);
        Runtime.SetLogPriority(NKikimrServices::IMPORT, NActors::NLog::PRI_TRACE);
        Runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_DEBUG);
        LogLines.clear();
    }

    void SetSecretsExport(bool enabled) {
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

    void CreateSecret(const TString& name, const TString& owner, const bool inherit,
        const TString& parent
    ) {
        NKikimrSchemeOp::TSecretSchemaOp secret;
        secret.SetName(name);
        secret.SetValue(SECRET_VALUE);
        secret.SetInheritPermissions(inherit);
        TString description;
        UNIT_ASSERT(NYdb::NBackup::PrintProto(secret, description));
        TestCreateSecret(Runtime, ++TxId, parent, description);
        Env->TestWaitNotification(Runtime, TxId);
        NACLib::TDiffACL acl;
        TestModifyACL(Runtime, ++TxId, parent, name, acl.SerializeAsString(), owner);
        Env->TestWaitNotification(Runtime, TxId);
    }

    template <bool IsFs>
    auto BuildExportRequest(const bool excludeSecrets, const bool encrypted,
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
        settings.set_exclude_secrets(excludeSecrets);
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
        const TVector<TString>& groups, const TString& database
    ) {
        using TResponse = typename TBackupRpcTraits<TRequest>::TResponse;
        constexpr bool isImport = TBackupRpcTraits<TRequest>::IsImport;
        using TRpc = NKikimr::NGRpcService::TGrpcRequestOperationCall<TRequest, TResponse>;
        TMaybe<TString> serializedToken;
        if (sid) {
            NACLib::TUserToken token(sid, groups);
            serializedToken = token.SerializeAsString();
        }
        using TCreate = std::conditional_t<isImport, TEvImport::TEvCreateImportRequest, TEvExport::TEvCreateExportRequest>;
        auto observer = Runtime.AddObserver<TCreate>([&](auto& ev) {
            if constexpr (isImport) {
                ImportId = ev->Get()->Record.GetTxId();
            } else {
                ExportId = ev->Get()->Record.GetTxId();
            }
            ++CreateRequests;
        });
        auto future = NKikimr::NRpcService::DoLocalRpc<TRpc>(
            std::move(request), database, serializedToken, Runtime.GetActorSystem(0));
        Runtime.WaitFor("secret backup RPC", [&] { return future.HasValue() || future.HasException(); });
        return future.GetValueSync().operation();
    }

    template <bool IsFs>
    auto BuildImportRequest(const bool excludeSecrets, const bool encrypted,
        const TString& target
    ) {
        using TRequest = std::conditional_t<IsFs, Ydb::Import::ImportFromFsRequest, Ydb::Import::ImportFromS3Request>;
        TRequest request;
        auto& settings = *request.mutable_settings();
        if constexpr (IsFs) {
            settings.set_base_path(TempDir.Path());
        } else {
            settings.set_endpoint(TStringBuilder() << "localhost:" << S3Port);
            settings.set_scheme(Ydb::Import::ImportFromS3Settings::HTTP);
            settings.set_bucket("test_bucket");
            settings.set_access_key("test_key");
            settings.set_secret_key("test_secret");
            settings.set_disable_virtual_addressing(true);
            settings.set_source_prefix("backup");
        }
        settings.set_destination_path(target);
        settings.set_exclude_secrets(excludeSecrets);
        if (encrypted) {
            settings.mutable_encryption_settings()->set_encryption_algorithm("AES-128-GCM");
            settings.mutable_encryption_settings()->mutable_symmetric_key()->set_key(ENCRYPTION_KEY);
        }
        return request;
    }

    void WaitImport(const Ydb::StatusIds::StatusCode status) {
        UNIT_ASSERT(ImportId);
        Env->TestWaitNotification(Runtime, ImportId);
        TestGetImport(Runtime, ImportId, "/MyRoot", status);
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

class TSecretBackupFixture : public NUnitTest::TBaseFixture {
protected:
    TMaybe<TSecretBackupEnv> Backup;

    void SetUp(NUnitTest::TTestContext&) override {
        Backup.ConstructInPlace(/* setupKqp */ false);
    }

    void TearDown(NUnitTest::TTestContext&) override {
        Backup.Clear();
    }
};

inline void GrantPathAccess(TSecretBackupEnv& t, const TString& path, const TString& sid, const ui32 rights) {
    NACLib::TDiffACL acl;
    acl.AddAccess(NACLib::EAccessType::Allow, rights, sid);
    TestModifyACL(t.Runtime, ++t.TxId, "/MyRoot", path, acl.SerializeAsString(), /* owner */ "");
    t.Env->TestWaitNotification(t.Runtime, t.TxId);
}

} // namespace NSecretBackupTests
