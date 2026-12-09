#include "s3_backup_test_base.h"
#include "fs_backup_test_base.h"

#include <util/random/random.h>
#include <util/system/event.h>
#include <util/folder/path.h>
#include <util/folder/tempdir.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/parquet_helpers/parquet_helpers.h>
#include <ydb/library/backup/proto/proto.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/backup/common/checksum.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>

#include <arrow/api.h>

#include <fmt/format.h>

using namespace NYdb;

using TBackupPathTestFixture = TS3BackupTestFixture;
using TBackupPathTestFixtureFs = TFsBackupTestFixture;

class TExportPermissionsFixture : public TS3BackupTestFixture {
public:
    void SetExportPermissions(const TString& deniedPath) {
        auto result = YdbSchemeClient().ModifyPermissions("/Root", NYdb::NScheme::TModifyPermissionsSettings()
            .AddGrantPermissions(NYdb::NScheme::TPermissions("exporter@builtin", {"ydb.generic.full"}))).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        result = YdbSchemeClient().ModifyPermissions(deniedPath, NYdb::NScheme::TModifyPermissionsSettings()
            .AddClearAcl().AddInterruptInheritance(true)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NExport::TExportToS3Response ExportAsUser(const NExport::TExportToS3Settings& settings) {
        TDriver driver(TDriverConfig(YdbConnectionString()).SetAuthToken("exporter@builtin"));
        NExport::TExportClient client(driver);
        return client.ExportToS3(settings).GetValueSync();
    }
};

class TPathAliasExplicitExportFixture : public TFsBackupTestFixture {
public:
    TPathAliasExplicitExportFixture() {
        AppConfig().MutableFeatureFlags()->SetEnableFsBackups(true);
        Table0Path = "/export-alias";
        auto* alias = AppConfig().MutableResourcePathPrefixMapping()->AddRules();
        alias->SetSrc(Table0Path);
        alias->SetDst("/Root/RecursiveFolderProcessing/Table0");
        alias = AppConfig().MutableResourcePathPrefixMapping()->AddRules();
        alias->SetSrc("/Root/export-base-alias");
        alias->SetDst("/Root/RecursiveFolderProcessing");
        alias = AppConfig().MutableResourcePathPrefixMapping()->AddRules();
        alias->SetSrc("/Root/import-base-alias");
        alias->SetDst("/Root/RestorePrefix");
    }
};

namespace {

using namespace fmt::literals;

template <typename TExportSettings>
struct TBackupTraits;

template <>
struct TBackupTraits<NExport::TExportToS3Settings> {
    using TExportSettings = NExport::TExportToS3Settings;
    using TImportSettings = NImport::TImportFromS3Settings;
    using TExportResponse = NExport::TExportToS3Response;

    TExportSettings MakeExportSettings(TS3BackupTestFixture& f, const TString& sourcePath) {
        return f.MakeExportSettings(sourcePath, "Prefix");
    }

    TExportSettings MakeExportParquetSettings(TS3BackupTestFixture& f, const TString& sourcePath) {
        auto settings = f.MakeExportSettings(sourcePath, "Prefix");
        settings.Format(NYdb::NExport::TParquetFormat());
        return settings;
    }

    TImportSettings MakeImportSettings(TS3BackupTestFixture& f, const TString& dstPath) {
        return f.MakeImportSettings("Prefix", dstPath);
    }

    auto Export(TS3BackupTestFixture& f, const TExportSettings& settings) {
        return f.YdbExportClient().ExportToS3(settings).GetValueSync();
    }

    auto Import(TS3BackupTestFixture& f, const TImportSettings& settings) {
        return f.YdbImportClient().ImportFromS3(settings).GetValueSync();
    }

    void ValidateFileList(
        TS3BackupTestFixture& f,
        TSet<TString> paths,
        const TSet<TString>& completionMarkers)
    {
        paths.insert(completionMarkers.begin(), completionMarkers.end());
        f.ValidateS3FileList(paths);
    }

    TString FilePrefix() {
        return "/test_bucket/Prefix/";
    }

    TString FilePrefixRaw() {
        return "/test_bucket/";
    }

    TString GetBucketLocation(const TStringBuf bucket) {
        return TStringBuilder() << GetEnv("S3_ENDPOINT") << '/' << bucket << '/';
    }

    static TImportSettings::TItem MakeImportItem(const TString& dst, const TString& srcPath) {
        return TImportSettings::TItem{.Dst = dst, .SrcPath = srcPath};
    }

    static TImportSettings::TItem MakeImportItemSrcPathOnly(const TString& srcPath) {
        return TImportSettings::TItem{.SrcPath = srcPath};
    }

    static TImportSettings::TItem MakeImportItemWithSrcDstAndSrcPath(const TString& src, const TString& dst, const TString& srcPath) {
        return TImportSettings::TItem{.Src = src, .Dst = dst, .SrcPath = srcPath};
    }

    TExportSettings MakeExportSettingsNoPrefix(TS3BackupTestFixture& f, const TString& sourcePath) {
        return f.MakeExportSettings(sourcePath, "");
    }

    TExportSettings MakeExportSettingsRaw(TS3BackupTestFixture& f) {
        return f.MakeExportSettings("", "");
    }

    TImportSettings MakeImportSettingsRaw(TS3BackupTestFixture& f) {
        return f.MakeImportSettings("", "");
    }

    TImportSettings MakeImportSettingsNoDestination(TS3BackupTestFixture& f) {
        return f.MakeImportSettings("Prefix", "");
    }

    TString ImportSrcPrefix() {
        return "Prefix/";
    }

    static void SetEncryption(TExportSettings& settings, const std::string& algorithm, const TString& key) {
        settings.SymmetricEncryption(algorithm.c_str(), key.c_str());
    }

    static void SetDecryptionKey(TImportSettings& settings, const TString& key) {
        settings.SymmetricKey(key.c_str());
    }

    static TString EncryptedFileExtension() {
        return ".enc";
    }

    auto ExportAsync(TS3BackupTestFixture& f, const TExportSettings& settings) {
        return f.YdbExportClient().ExportToS3(settings);
    }

    TExportSettings MakeExportSettingsCustomDest(TS3BackupTestFixture& f, const TString& sourcePath, const TString& dest) {
        return f.MakeExportSettings(sourcePath, dest);
    }

    TImportSettings MakeImportSettingsCustomSource(TS3BackupTestFixture& f, const TString& source, const TString& dstPath) {
        return f.MakeImportSettings(source, dstPath);
    }

    static void SetCompression(TExportSettings& settings, const std::string& compression) {
        settings.Compression(compression.c_str());
    }

    void ModifyChecksumAndCheckThatImportFails(TS3BackupTestFixture& f, const std::initializer_list<TString>& checksumFiles, const TImportSettings& importSettings) {
        f.ModifyChecksumAndCheckThatImportFails(checksumFiles, importSettings);
    }
};

template <>
struct TBackupTraits<NExport::TExportToFsSettings> {
    using TExportSettings = NExport::TExportToFsSettings;
    using TImportSettings = NImport::TImportFromFsSettings;
    using TExportResponse = NExport::TExportToFsResponse;

    TExportSettings MakeExportSettings(TFsBackupTestFixture& f, const TString& sourcePath) {
        return f.MakeExportSettings(sourcePath);
    }

    TImportSettings MakeImportSettings(TFsBackupTestFixture& f, const TString& dstPath) {
        return f.MakeImportSettings(dstPath);
    }

    auto Export(TFsBackupTestFixture& f, const TExportSettings& settings) {
        return f.YdbExportClient().ExportToFs(settings).GetValueSync();
    }

    auto Import(TFsBackupTestFixture& f, const TImportSettings& settings) {
        return f.YdbImportClient().ImportFromFs(settings).GetValueSync();
    }

    void ValidateFileList(
        TFsBackupTestFixture& f,
        const TSet<TString>& paths,
        const TSet<TString>& /*completionMarkers*/)
    {
        f.ValidateFileList(paths);
    }

    TString FilePrefix() {
        return "";
    }

    TString FilePrefixRaw() {
        return "";
    }

    static TImportSettings::TItem MakeImportItem(const TString& dst, const TString& srcPath) {
        return TImportSettings::TItem{.Dst = dst, .SrcPathDb = srcPath};
    }

    static TImportSettings::TItem MakeImportItemSrcPathOnly(const TString& srcPath) {
        return TImportSettings::TItem{.SrcPathDb = srcPath};
    }

    static TImportSettings::TItem MakeImportItemWithSrcDstAndSrcPath(const TString& src, const TString& dst, const TString& srcPath) {
        return TImportSettings::TItem{.Src = src, .Dst = dst, .SrcPathDb = srcPath};
    }

    TExportSettings MakeExportSettingsNoPrefix(TFsBackupTestFixture& f, const TString& sourcePath) {
        return f.MakeExportSettings(sourcePath);
    }

    TExportSettings MakeExportSettingsRaw(TFsBackupTestFixture& f) {
        return f.MakeExportSettings("");
    }

    TImportSettings MakeImportSettingsRaw(TFsBackupTestFixture& f) {
        return f.MakeImportSettings("");
    }

    TImportSettings MakeImportSettingsNoDestination(TFsBackupTestFixture& f) {
        return f.MakeImportSettings("");
    }

    TString ImportSrcPrefix() {
        return "";
    }

    static void SetEncryption(TExportSettings& settings, const std::string& algorithm, const TString& key) {
        settings.SymmetricEncryption(algorithm.c_str(), key.c_str());
    }

    static void SetDecryptionKey(TImportSettings& settings, const TString& key) {
        settings.SymmetricKey(key.c_str());
    }

    static TString EncryptedFileExtension() {
        return ".enc";
    }

    auto ExportAsync(TFsBackupTestFixture& f, const TExportSettings& settings) {
        return f.YdbExportClient().ExportToFs(settings);
    }

    TExportSettings MakeExportSettingsCustomDest(TFsBackupTestFixture& f, const TString& sourcePath, const TString& dest) {
        TExportSettings settings;
        if (dest) {
            TString basePath = TString(f.GetTempDir().Path()) + "/" + dest;
            TFsPath(basePath).MkDirs();
            settings.BasePath(basePath);
        } else {
            settings.BasePath(TString(f.GetTempDir().Path()));
        }
        if (sourcePath) {
            settings.SourcePath(sourcePath);
        }
        return settings;
    }

    TImportSettings MakeImportSettingsCustomSource(TFsBackupTestFixture& f, const TString& source, const TString& dstPath) {
        TImportSettings settings;
        if (source) {
            settings.BasePath(TString(f.GetTempDir().Path()) + "/" + source);
        } else {
            settings.BasePath(TString(f.GetTempDir().Path()));
        }
        if (dstPath) {
            settings.DestinationPath(dstPath);
        }
        return settings;
    }

    static void SetCompression(TExportSettings& settings, const std::string& compression) {
        settings.Compression(compression.c_str());
    }

    void ModifyChecksumAndCheckThatImportFails(TFsBackupTestFixture& f, const std::initializer_list<TString>& checksumFiles, const TImportSettings& importSettings) {
        f.ModifyChecksumAndCheckThatImportFails(checksumFiles, importSettings);
    }
};

template <typename TExportSettings, typename TBackupTestFixture>
void ExportKesusImpl(TBackupTestFixture& f, bool throughDirectory) {
    TBackupTraits<TExportSettings> traits;
    auto& runtime = *f.Server().GetRuntime();
    runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);
    NKikimr::TControlBoard::SetValue(1, runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport);

    auto status = f.YdbSchemeClient().MakeDirectory("/Root/KesusExport").GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    NCoordination::TClient coordination(f.YdbDriver());
    status = coordination.CreateNode("/Root/KesusExport/Coordination").GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    NRateLimiter::TRateLimiterClient rateLimiter(f.YdbDriver());
    status = rateLimiter.CreateResource("/Root/KesusExport/Coordination", "limit",
        NRateLimiter::TCreateResourceSettings().MaxUnitsPerSecond(100)).GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

    auto sessionResult = coordination.StartSession("/Root/KesusExport/Coordination").GetValueSync();
    UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
    auto session = sessionResult.ExtractResult();
    const std::string semaphoreData("a\0\xffz", 4);
    status = session.CreateSemaphore("../persistent", 3, semaphoreData).GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    const auto acquired = session.AcquireSemaphore("../persistent",
        NCoordination::TAcquireSemaphoreSettings().Count(2)).GetValueSync();
    UNIT_ASSERT_C(acquired.IsSuccess(), acquired.GetIssues().ToString());
    UNIT_ASSERT(acquired.GetResult());
    const auto ephemeral = session.AcquireSemaphore("ephemeral",
        NCoordination::TAcquireSemaphoreSettings().Count(1).Ephemeral()).GetValueSync();
    UNIT_ASSERT_C(ephemeral.IsSuccess(), ephemeral.GetIssues().ToString());
    UNIT_ASSERT(ephemeral.GetResult());

    auto settings = traits.MakeExportSettingsRaw(f);
    settings.AppendItem(typename TExportSettings::TItem{
        .Src = throughDirectory ? "/Root/KesusExport" : "/Root/KesusExport/Coordination",
        .Dst = "coordination",
    });
    f.WaitOpSuccess(traits.Export(f, settings));

    const TString prefix = traits.FilePrefixRaw() + "coordination/" + (throughDirectory ? "Coordination/" : "");
    auto readFile = [&](const TString& name) -> TString {
        const TString path = prefix + name;
        if constexpr (std::is_same_v<TExportSettings, NExport::TExportToS3Settings>) {
            const auto& data = f.GetS3Data();
            UNIT_ASSERT_C(data.contains(path), path);
            return data.at(path);
        } else {
            return TFileInput(TFsPath(f.GetTempDir().Path()) / path).ReadAll();
        }
    };
    Ydb::Coordination::CreateNodeRequest node;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(readFile("create_coordination_node.pb"), node));
    UNIT_ASSERT(node.has_config());
    const auto metadata = NKikimr::NBackup::TMetadata::Deserialize(readFile("metadata.json"));
    UNIT_ASSERT(metadata.GetRateLimiterResources());
    UNIT_ASSERT_VALUES_EQUAL(metadata.GetRateLimiterResources()->size(), 1);
    const auto& entry = metadata.GetRateLimiterResources()->front();
    UNIT_ASSERT_VALUES_EQUAL(entry.ResourcePath, "limit");
    UNIT_ASSERT_VALUES_EQUAL(entry.ExportPrefix, "rate_limiter_resources/001");
    Ydb::RateLimiter::CreateResourceRequest resource;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(readFile(entry.ExportPrefix + "/create_rate_limiter.pb"), resource));
    UNIT_ASSERT(resource.coordination_node_path().empty());
    UNIT_ASSERT(resource.resource().resource_path().empty());
    UNIT_ASSERT_VALUES_EQUAL(resource.resource().hierarchical_drr().max_units_per_second(), 100);

    UNIT_ASSERT(metadata.GetSemaphores());
    UNIT_ASSERT_VALUES_EQUAL(metadata.GetSemaphores()->size(), 1);
    const auto& semaphoreEntry = metadata.GetSemaphores()->front();
    UNIT_ASSERT_VALUES_EQUAL(semaphoreEntry.Name, "../persistent");
    UNIT_ASSERT_VALUES_EQUAL(semaphoreEntry.ExportPrefix, "semaphores/001");
    Ydb::Coordination::SessionRequest::CreateSemaphore semaphore;
    UNIT_ASSERT(NYdb::NBackup::ParseProto(readFile(semaphoreEntry.ExportPrefix + "/create_semaphore.pb"), semaphore));
    UNIT_ASSERT_VALUES_EQUAL(semaphore.name(), "../persistent");
    UNIT_ASSERT_VALUES_EQUAL(semaphore.limit(), 3);
    UNIT_ASSERT_VALUES_EQUAL(semaphore.data(), semaphoreData);
    UNIT_ASSERT_VALUES_EQUAL(semaphore.req_id(), 0);

    // Replay the exported public definition in a new node; no owners or waiters are restored.
    status = coordination.CreateNode("/Root/RestoredCoordination").GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    auto restoredSessionResult = coordination.StartSession("/Root/RestoredCoordination").GetValueSync();
    UNIT_ASSERT_C(restoredSessionResult.IsSuccess(), restoredSessionResult.GetIssues().ToString());
    auto restoredSession = restoredSessionResult.ExtractResult();
    status = restoredSession.CreateSemaphore(semaphore.name(), semaphore.limit(), semaphore.data()).GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    const auto restored = restoredSession.DescribeSemaphore(semaphore.name(),
        NCoordination::TDescribeSemaphoreSettings().IncludeOwners().IncludeWaiters()).GetValueSync();
    UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(restored.GetResult().GetCount(), 0);
    UNIT_ASSERT_VALUES_EQUAL(restored.GetResult().GetLimit(), 3);
    UNIT_ASSERT_VALUES_EQUAL(restored.GetResult().GetData(), semaphoreData);
    UNIT_ASSERT(!restored.GetResult().IsEphemeral());
    UNIT_ASSERT(restored.GetResult().GetOwners().empty());
    UNIT_ASSERT(restored.GetResult().GetWaiters().empty());
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportKesusIcbImpl(TBackupTestFixture& f, bool throughDirectory) {
    TBackupTraits<TExportSettings> traits;
    auto& runtime = *f.Server().GetRuntime();
    runtime.GetAppData().FeatureFlags.SetEnableFsBackups(true);

    auto status = f.YdbSchemeClient().MakeDirectory("/Root/KesusExport").GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    NCoordination::TClient coordination(f.YdbDriver());
    status = coordination.CreateNode("/Root/KesusExport/Coordination").GetValueSync();
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    if (throughDirectory) {
        auto session = f.YdbTableClient().CreateSession().GetValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        status = session.GetSession().CreateTable("/Root/KesusExport/Table", NYdb::NTable::TTableBuilder()
            .AddNullableColumn("Key", EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("Key")
            .Build()).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    auto settings = traits.MakeExportSettingsRaw(f);
    settings.AppendItem(typename TExportSettings::TItem{
        .Src = throughDirectory ? "/Root/KesusExport" : "/Root/KesusExport/Coordination",
        .Dst = "coordination",
    });
    auto hasFile = [&](const TString& name) {
        const TString path = traits.FilePrefixRaw() + "coordination/" + name;
        if constexpr (std::is_same_v<TExportSettings, NExport::TExportToS3Settings>) {
            return f.GetS3Data().contains(path);
        } else {
            return (TFsPath(f.GetTempDir().Path()) / path).Exists();
        }
    };
    const TString nodeFile = throughDirectory
        ? "Coordination/create_coordination_node.pb" : "create_coordination_node.pb";

    auto& control = runtime.GetAppData().Icb->BackupControls.S3Controls.EnableKesusExport;
    UNIT_ASSERT_VALUES_EQUAL(control.AtomicLoad()->Get(), 0);
    const auto disabled = traits.Export(f, settings);
    if (throughDirectory) {
        // RPC must exclude Kesus before sending the expanded item list to SchemeShard.
        f.WaitOpSuccess(disabled);
        UNIT_ASSERT(hasFile("Table/scheme.pb"));
    } else {
        UNIT_ASSERT(disabled.Ready());
        UNIT_ASSERT_VALUES_EQUAL_C(disabled.Status().GetStatus(), EStatus::UNSUPPORTED,
            disabled.Status().GetIssues().ToString());
    }
    UNIT_ASSERT(!hasFile(nodeFile));

    NKikimr::TControlBoard::SetValue(1, control);
    f.WaitOpSuccess(traits.Export(f, settings));
    UNIT_ASSERT(hasFile(nodeFile));
}

template <typename TExportSettings, typename TBackupTestFixture>
void ImportFilterByYdbObjectPathImpl(TBackupTestFixture& f, bool isOlap, bool enableRelativePaths = false) {
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(enableRelativePaths);
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();

    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, enableRelativePaths ? "RecursiveFolderProcessing" : "/Root/RecursiveFolderProcessing");
        exportSettings
                .AppendItem(typename TExportSettings::TItem{.Src = "Table0", .Dst = "Table0_Prefix"})
                .AppendItem(typename TExportSettings::TItem{.Src = "dir1/Table1", .Dst = "Table1_Prefix"})
                .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2/Table2", .Dst = "Table2_Prefix"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0_Prefix/metadata.json",
            prefix + "Table0_Prefix/scheme.pb",
            prefix + "Table0_Prefix/permissions.pb",
            prefix + "Table0_Prefix/data_00.csv",
            prefix + "Table1_Prefix/metadata.json",
            prefix + "Table1_Prefix/scheme.pb",
            prefix + "Table1_Prefix/permissions.pb",
            prefix + "Table1_Prefix/data_00.csv",
            prefix + "Table2_Prefix/metadata.json",
            prefix + "Table2_Prefix/scheme.pb",
            prefix + "Table2_Prefix/permissions.pb",
            prefix + "Table2_Prefix/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0_Prefix/metadata.json.sha256",
            prefix + "Table0_Prefix/scheme.pb.sha256",
            prefix + "Table0_Prefix/permissions.pb.sha256",
            prefix + "Table0_Prefix/data_00.csv.sha256",
            prefix + "Table1_Prefix/metadata.json.sha256",
            prefix + "Table1_Prefix/scheme.pb.sha256",
            prefix + "Table1_Prefix/permissions.pb.sha256",
            prefix + "Table1_Prefix/data_00.csv.sha256",
            prefix + "Table2_Prefix/metadata.json.sha256",
            prefix + "Table2_Prefix/scheme.pb.sha256",
            prefix + "Table2_Prefix/permissions.pb.sha256",
            prefix + "Table2_Prefix/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0_Prefix/data_complete.json",
            prefix + "Table1_Prefix/data_complete.json",
            prefix + "Table2_Prefix/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, enableRelativePaths ? "RestorePrefix/" : "/Root/RestorePrefix");
        importSettings
                .AppendItem(traits.MakeImportItem(enableRelativePaths ? "nested//Table123" : "/Root/RestorePrefix/Table123", "dir1/dir2//Table2"))
                .AppendItem(traits.MakeImportItem("/Root/RestorePrefix/Table321", "Table0"));
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath(enableRelativePaths ? "/Root/RestorePrefix/nested/Table123" : "/Root/RestorePrefix/Table123", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table321", isOlap),
        });
        f.ValidateDoesNotHaveYdbTables({
            "/Root/RestorePrefix/Table0",
            "/Root/RestorePrefix/dir1/Table1",
            "/Root/RestorePrefix/dir1/dir2/Table2",
        });
    }

    // Recursive filter by directory
    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix2");
        importSettings.AppendItem(traits.MakeImportItemSrcPathOnly("dir1"));
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TS3BackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix2/dir1/Table1", isOlap),
            TS3BackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix2/dir1/dir2/Table2", isOlap),
        });
        f.ValidateDoesNotHaveYdbTables({
            "/Root/RestorePrefix2/Table0",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        importSettings.AppendItem(traits.MakeImportItemWithSrcDstAndSrcPath("/Root/RestorePrefix/dir1/dir2/Table2", "/Root/RestorePrefix/Table0", "dir1/dir2/Table2"));
        UNIT_ASSERT_EXCEPTION(traits.Import(f, importSettings), TContractViolation);
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExplicitDuplicatedItemsImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(false);
    TBackupTraits<TExportSettings> traits;
    auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1");
    exportSettings
        .AppendItem(typename TExportSettings::TItem{.Src = "dir2"})
        .AppendItem(typename TExportSettings::TItem{.Src = "/dir2"})
        .AppendItem(typename TExportSettings::TItem{.Src = "dir2/"});
    auto res = traits.Export(f, exportSettings);
    f.WaitOpStatus(res, EStatus::BAD_REQUEST);
    UNIT_ASSERT_STRING_CONTAINS(res.Status().GetIssues().ToString(), "Duplicate export item source path");
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportUnexistingExplicitPathImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1");
    exportSettings
        .AppendItem(typename TExportSettings::TItem{.Src = "unexisting"});
    auto res = traits.Export(f, exportSettings);
    f.WaitOpStatus(res, EStatus::SCHEME_ERROR);

    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(true);
    for (const auto& paths : TVector<TVector<TString>>{
        {"Root/RecursiveFolderProcessing/dir1/unexisting"},
        {"/Root/RecursiveFolderProcessing/dir1/unexisting"},
        {"unexisting"},
        {"Root/RecursiveFolderProcessing/dir1/unexisting", "/Root/RecursiveFolderProcessing/dir1/unexisting"},
        {"Root/RecursiveFolderProcessing/dir1/unexisting", "unexisting"},
    }) {
        auto settings = traits.MakeExportSettings(f, "RecursiveFolderProcessing/dir1");
        for (ui32 i = 0; i < paths.size(); ++i) {
            settings.AppendItem(typename TExportSettings::TItem{.Src = paths[i], .Dst = ToString(i)});
        }
        const auto result = traits.Export(f, settings);
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status().GetStatus(), EStatus::SCHEME_ERROR,
            result.Status().GetIssues().ToString());
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportUnexistingCommonSourcePathImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/unexisting");
    auto res = traits.Export(f, exportSettings);
    f.WaitOpStatus(res, EStatus::SCHEME_ERROR);
}

template <typename TExportSettings, typename TBackupTestFixture>
void OnlyOneEmptyDirectoryImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    auto exportSettings = traits.MakeExportSettings(f, "");
    exportSettings
        .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2/dir3"});
    auto res = traits.Export(f, exportSettings);
    UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), EStatus::BAD_REQUEST, "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWholeDatabaseImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "RecursiveFolderProcessing/Table0/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWholeDatabaseByExplicitRootItemImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "RecursiveFolderProcessing/Table0/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportTildeDirectoriesByExplicitRootItemImpl(TBackupTestFixture& f) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    // Legacy system-prefixed directories can exist with names protection disabled.
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableSystemNamesProtection(false);

    for (const auto* directory : {
        "~my_directory", "~backup", "~backup_12345", "export-12345",
        ".sys_health", ".metadata_user", ".tmp_user", ".backups_user", ".backups",
    }) {
        auto res = f.YdbQueryClient().ExecuteQuery(fmt::format(R"sql(
            CREATE TABLE `/Root/{}/table` (
                key Uint32 NOT NULL,
                value String,
                PRIMARY KEY (key)
            );
        )sql", directory), NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    }

    auto exportSettings = traits.MakeExportSettings(f, "");
    exportSettings.AppendItem(typename TExportSettings::TItem{.Src = "/Root"});
    auto res = traits.Export(f, exportSettings);
    f.WaitOpSuccess(res);

    TSet<TString> files;
    auto addFile = [&](const TString& path) {
        files.insert(prefix + path);
        files.insert(prefix + path + ".sha256");
    };
    for (const auto* file : {"metadata.json", "SchemaMapping/metadata.json", "SchemaMapping/mapping.json"}) {
        addFile(file);
    }
    TSet<TString> completionMarkers = {prefix + "export_complete.json"};
    for (const TString table : {
        "RecursiveFolderProcessing/Table0",
        "RecursiveFolderProcessing/dir1/Table1",
        "RecursiveFolderProcessing/dir1/dir2/Table2",
        "~my_directory/table",
        "~backup/table",
    }) {
        for (const auto* file : {"metadata.json", "scheme.pb", "permissions.pb", "data_00.csv"}) {
            addFile(table + "/" + file);
        }
        completionMarkers.insert(prefix + table + "/data_complete.json");
    }
    traits.ValidateFileList(f, files, completionMarkers);
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportParquetWholeDatabaseImpl(TBackupTestFixture &f, bool isOlap) {
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableExportInParquet(true);
    {
        auto res = f.YdbQueryClient()
                    .ExecuteQuery(R"sql(
                INSERT INTO `/Root/RecursiveFolderProcessing/Table0` (key, value) VALUES
                    (1, "rhl8q6u2"),
                    (2, "yah6v01e"),
                    (3, "3i91khlz");
            )sql",
                                    NQuery::TTxControl::NoTx())
                    .GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    }

    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    auto exportSettings = traits.MakeExportParquetSettings(f, "");

    {
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb",
            prefix + "RecursiveFolderProcessing/Table0/data_00.parquet",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.parquet",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.parquet",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/data_00.parquet.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_00.parquet.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.parquet.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "RecursiveFolderProcessing/Table0/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/Table1/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto path = prefix + "RecursiveFolderProcessing/Table0/data_00.parquet";
        auto s3Data = f.GetS3Data();
        auto dataIt = s3Data.find(path);
        UNIT_ASSERT_C(dataIt != s3Data.end(), "data_00.parquet not found");

        auto value = dataIt->second;
        const auto table = NTestUtils::ReadParquet(value);
        UNIT_ASSERT_EQUAL(3, table->num_rows());

        auto schema = arrow::schema({
            // TODO(#41099): "nullable" should not depend on "isOlap", it should be `false` here.
            arrow::field("key", arrow::int64(), isOlap),
            arrow::field("value", arrow::binary()),
        });

        auto kBuilder = arrow::Int64Builder();
        arrow::Status status = kBuilder.AppendValues({1, 2, 3});
        UNIT_ASSERT_C(status.ok(), status.message());

        std::vector<std::string> values = {"rhl8q6u2", "yah6v01e", "3i91khlz"};
        auto vBuilder = arrow::BinaryBuilder();
        for (const auto& v : values) {
            status = vBuilder.Append(v.data(), v.size());
            UNIT_ASSERT_C(status.ok(), status.message());
        }

        auto expectedTable =
            arrow::Table::Make(schema, {kBuilder.Finish().ValueOrDie(),
                                        vBuilder.Finish().ValueOrDie()});

        UNIT_ASSERT(expectedTable->Equals(*table));
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportParquetTableWithCompressionImpl(TBackupTestFixture &f, bool isOlap) {
    Y_UNUSED(isOlap);

    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableExportInParquet(true);

    const int64_t numRows = 10000;
    TString data = TString("Data") * 256;
    auto expectedMaxDataSize = numRows * (4+data.size()) / 10;
    {
        for (ui32 i = 0; i < numRows;) {
            TStringBuilder query;
            query << "INSERT INTO `/Root/RecursiveFolderProcessing/Table0` (key, value) VALUES ";
            for (ui32 j = 0; j < 1000 && i < numRows; ++j, ++i) {
                query << ( j ? "," : "") << "(" << (i+1) << ",\"" << data << "\")";
            }
            query << ";";

            auto res = f.YdbQueryClient()
                        .ExecuteQuery(query, NQuery::TTxControl::NoTx())
                        .GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        }
    }

    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    auto exportSettings = traits.MakeExportParquetSettings(f, "");
    exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/Table0", .Dst = "Table0"});

    traits.SetCompression(exportSettings, "zstd");

    {
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0/metadata.json",
            prefix + "Table0/scheme.pb",
            prefix + "Table0/permissions.pb",
            prefix + "Table0/data_00.parquet",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0/metadata.json.sha256",
            prefix + "Table0/scheme.pb.sha256",
            prefix + "Table0/permissions.pb.sha256",
            prefix + "Table0/data_00.parquet.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0/data_complete.json",
        });
    }

    {
        auto path = prefix + "Table0/data_00.parquet";
        auto s3Data = f.GetS3Data();
        auto dataIt = s3Data.find(path);
        UNIT_ASSERT_C(dataIt != s3Data.end(), "data_00.parquet not found");
        UNIT_ASSERT_LE_C(dataIt->second.size(), expectedMaxDataSize, fmt::format("data_00.parquet is too big: {}, max {}", dataIt->second.size(), expectedMaxDataSize));

        auto value = dataIt->second;
        const auto table = NTestUtils::ReadParquet(value);
        UNIT_ASSERT_EQUAL(numRows, table->num_rows());
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWithCommonSourcePathImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table1/metadata.json",
            prefix + "Table1/scheme.pb",
            prefix + "Table1/permissions.pb",
            prefix + "Table1/data_00.csv",
            prefix + "dir2/Table2/metadata.json",
            prefix + "dir2/Table2/scheme.pb",
            prefix + "dir2/Table2/permissions.pb",
            prefix + "dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table1/metadata.json.sha256",
            prefix + "Table1/scheme.pb.sha256",
            prefix + "Table1/permissions.pb.sha256",
            prefix + "Table1/data_00.csv.sha256",
            prefix + "dir2/Table2/metadata.json.sha256",
            prefix + "dir2/Table2/scheme.pb.sha256",
            prefix + "dir2/Table2/permissions.pb.sha256",
            prefix + "dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table1/data_complete.json",
            prefix + "dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWithExcludeRegexpsImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        exportSettings.AppendExcludeRegexp(".*");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpStatus(res, EStatus::BAD_REQUEST);
    }

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        exportSettings.AppendExcludeRegexp("invalid regexp)");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpStatus(res, EStatus::BAD_REQUEST);
    }

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        exportSettings
            .AppendExcludeRegexp("^Table$")
            .AppendExcludeRegexp("^dir1$")
            .AppendExcludeRegexp("^dir1/Table");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0/metadata.json",
            prefix + "Table0/scheme.pb",
            prefix + "Table0/permissions.pb",
            prefix + "Table0/data_00.csv",
            prefix + "dir1/dir2/Table2/metadata.json",
            prefix + "dir1/dir2/Table2/scheme.pb",
            prefix + "dir1/dir2/Table2/permissions.pb",
            prefix + "dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0/metadata.json.sha256",
            prefix + "Table0/scheme.pb.sha256",
            prefix + "Table0/permissions.pb.sha256",
            prefix + "Table0/data_00.csv.sha256",
            prefix + "dir1/dir2/Table2/metadata.json.sha256",
            prefix + "dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0/data_complete.json",
            prefix + "dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportFilteringWithoutEncryptionImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableExportFiltering(true);
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableEncryptedExport(false);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        exportSettings
            .AppendExcludeRegexp("^Table$")
            .AppendExcludeRegexp("^dir1$")
            .AppendExcludeRegexp("^dir1/Table");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0/metadata.json",
            prefix + "Table0/scheme.pb",
            prefix + "Table0/permissions.pb",
            prefix + "Table0/data_00.csv",
            prefix + "dir1/dir2/Table2/metadata.json",
            prefix + "dir1/dir2/Table2/scheme.pb",
            prefix + "dir1/dir2/Table2/permissions.pb",
            prefix + "dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0/metadata.json.sha256",
            prefix + "Table0/scheme.pb.sha256",
            prefix + "Table0/permissions.pb.sha256",
            prefix + "Table0/data_00.csv.sha256",
            prefix + "dir1/dir2/Table2/metadata.json.sha256",
            prefix + "dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0/data_complete.json",
            prefix + "dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpStatus(res, EStatus::BAD_REQUEST);
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWithCommonSourcePathAndExplicitTableInsideImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/Table1", .Dst = "ExplicitTable1Prefix"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "ExplicitTable1Prefix/metadata.json",
            prefix + "ExplicitTable1Prefix/scheme.pb",
            prefix + "ExplicitTable1Prefix/permissions.pb",
            prefix + "ExplicitTable1Prefix/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "ExplicitTable1Prefix/metadata.json.sha256",
            prefix + "ExplicitTable1Prefix/scheme.pb.sha256",
            prefix + "ExplicitTable1Prefix/permissions.pb.sha256",
            prefix + "ExplicitTable1Prefix/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "ExplicitTable1Prefix/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void RecursiveDirectoryPlusExplicitTableImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/Table0"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/Table0/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/Table0/data_00.csv.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/metadata.json.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "RecursiveFolderProcessing/Table0/data_complete.json",
            prefix + "RecursiveFolderProcessing/dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void EmptyDirectoryIsOkImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1/dir2");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "Table2"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2/dir3"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table2/metadata.json",
            prefix + "Table2/scheme.pb",
            prefix + "Table2/permissions.pb",
            prefix + "Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table2/metadata.json.sha256",
            prefix + "Table2/scheme.pb.sha256",
            prefix + "Table2/permissions.pb.sha256",
            prefix + "Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ImportWithExcludeRegexpsImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0/metadata.json",
            prefix + "Table0/scheme.pb",
            prefix + "Table0/permissions.pb",
            prefix + "Table0/data_00.csv",
            prefix + "dir1/Table1/metadata.json",
            prefix + "dir1/Table1/scheme.pb",
            prefix + "dir1/Table1/permissions.pb",
            prefix + "dir1/Table1/data_00.csv",
            prefix + "dir1/dir2/Table2/metadata.json",
            prefix + "dir1/dir2/Table2/scheme.pb",
            prefix + "dir1/dir2/Table2/permissions.pb",
            prefix + "dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0/metadata.json.sha256",
            prefix + "Table0/scheme.pb.sha256",
            prefix + "Table0/permissions.pb.sha256",
            prefix + "Table0/data_00.csv.sha256",
            prefix + "dir1/Table1/metadata.json.sha256",
            prefix + "dir1/Table1/scheme.pb.sha256",
            prefix + "dir1/Table1/permissions.pb.sha256",
            prefix + "dir1/Table1/data_00.csv.sha256",
            prefix + "dir1/dir2/Table2/metadata.json.sha256",
            prefix + "dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0/data_complete.json",
            prefix + "dir1/Table1/data_complete.json",
            prefix + "dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        importSettings.AppendExcludeRegexp(".*");
        auto res = traits.Import(f, importSettings);
        f.WaitOpStatus(res, EStatus::CANCELLED);
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        importSettings.AppendExcludeRegexp("invalid regexp)");
        auto res = traits.Import(f, importSettings);
        f.WaitOpStatus(res, EStatus::BAD_REQUEST);
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        importSettings
            .AppendExcludeRegexp("^Table$")
            .AppendExcludeRegexp("^dir1$")
            .AppendExcludeRegexp("^dir1/Table");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir1/dir2/Table2", isOlap),
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix2");
        importSettings
            .AppendItem(traits.MakeImportItemSrcPathOnly("dir1"))
            .AppendExcludeRegexp("Table1");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix2/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ImportFilterByPrefixImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "Table0", .Dst = "Table0_Prefix"})
            .AppendItem(typename TExportSettings::TItem{.Src = "dir1/Table1", .Dst = "Table1_Prefix"})
            .AppendItem(typename TExportSettings::TItem{.Src = "dir1/dir2/Table2", .Dst = "Table2_Prefix"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0_Prefix/metadata.json",
            prefix + "Table0_Prefix/scheme.pb",
            prefix + "Table0_Prefix/permissions.pb",
            prefix + "Table0_Prefix/data_00.csv",
            prefix + "Table1_Prefix/metadata.json",
            prefix + "Table1_Prefix/scheme.pb",
            prefix + "Table1_Prefix/permissions.pb",
            prefix + "Table1_Prefix/data_00.csv",
            prefix + "Table2_Prefix/metadata.json",
            prefix + "Table2_Prefix/scheme.pb",
            prefix + "Table2_Prefix/permissions.pb",
            prefix + "Table2_Prefix/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0_Prefix/metadata.json.sha256",
            prefix + "Table0_Prefix/scheme.pb.sha256",
            prefix + "Table0_Prefix/permissions.pb.sha256",
            prefix + "Table0_Prefix/data_00.csv.sha256",
            prefix + "Table1_Prefix/metadata.json.sha256",
            prefix + "Table1_Prefix/scheme.pb.sha256",
            prefix + "Table1_Prefix/permissions.pb.sha256",
            prefix + "Table1_Prefix/data_00.csv.sha256",
            prefix + "Table2_Prefix/metadata.json.sha256",
            prefix + "Table2_Prefix/scheme.pb.sha256",
            prefix + "Table2_Prefix/permissions.pb.sha256",
            prefix + "Table2_Prefix/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0_Prefix/data_complete.json",
            prefix + "Table1_Prefix/data_complete.json",
            prefix + "Table2_Prefix/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        importSettings
            .AppendItem(typename TImportSettings::TItem{.Src = "Table0_Prefix", .Dst = "/Root/RestorePrefix/Table0"});
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
        });
        f.ValidateDoesNotHaveYdbTables({
            "/Root/RestorePrefix/dir1/Table1",
            "/Root/RestorePrefix/dir1/dir2/Table2",
        });
    }
}

// This test is S3-specific
template <typename TExportSettings, typename TBackupTestFixture>
void FilterByPathFailsWhenNoSchemaMappingImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    const TString prefixRaw = traits.FilePrefixRaw();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    if constexpr (std::is_same_v<TExportSettings, NExport::TExportToFsSettings>) {
        f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableExportFiltering(false);
        f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableEncryptedExport(false);
    }
    {
        auto exportSettings = traits.MakeExportSettingsNoPrefix(f, "/Root/RecursiveFolderProcessing/dir1");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "Table1", .Dst = "Prefix/t1"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefixRaw + "Prefix/t1/metadata.json",
            prefixRaw + "Prefix/t1/scheme.pb",
            prefixRaw + "Prefix/t1/permissions.pb",
            prefixRaw + "Prefix/t1/data_00.csv",

            prefixRaw + "Prefix/t1/metadata.json.sha256",
            prefixRaw + "Prefix/t1/scheme.pb.sha256",
            prefixRaw + "Prefix/t1/permissions.pb.sha256",
            prefixRaw + "Prefix/t1/data_00.csv.sha256",
        }, {
            prefixRaw + "Prefix/t1/export_complete.json",
            prefixRaw + "Prefix/t1/data_complete.json",
        });
    }

    {
        // Import with explicit item but using SrcPath (YDB path) - fails because no SchemaMapping
        auto importSettings = traits.MakeImportSettingsRaw(f);
        importSettings
            .AppendItem(traits.MakeImportItem("/Root/RestorePrefix/Table1", "/Root/RestorePrefix/Table1"));
        auto res = traits.Import(f, importSettings);
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), EStatus::BAD_REQUEST, "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
    }

    {
        // Import with source_prefix but no items - tries to load SchemaMapping which doesn't exist
        auto importSettings = traits.MakeImportSettingsNoDestination(f);
        auto res = traits.Import(f, importSettings);
        f.WaitOpStatus(res, EStatus::CANCELLED);
    }

    {
        // Import with source_prefix and item using SrcPath - fails because no SchemaMapping
        auto importSettings = traits.MakeImportSettingsNoDestination(f);
        importSettings
            .AppendItem(traits.MakeImportItem("/Root/RestorePrefix/Table1", "/Root/RestorePrefix/Table1"));
        auto res = traits.Import(f, importSettings);
        f.WaitOpStatus(res, EStatus::CANCELLED);
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void CommonPrefixButExplicitImportItemsImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    const TString prefix = traits.FilePrefix();
    const TString importPrefix = traits.ImportSrcPrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table1/metadata.json",
            prefix + "Table1/scheme.pb",
            prefix + "Table1/permissions.pb",
            prefix + "Table1/data_00.csv",
            prefix + "dir2/Table2/metadata.json",
            prefix + "dir2/Table2/scheme.pb",
            prefix + "dir2/Table2/permissions.pb",
            prefix + "dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table1/metadata.json.sha256",
            prefix + "Table1/scheme.pb.sha256",
            prefix + "Table1/permissions.pb.sha256",
            prefix + "Table1/data_00.csv.sha256",
            prefix + "dir2/Table2/metadata.json.sha256",
            prefix + "dir2/Table2/scheme.pb.sha256",
            prefix + "dir2/Table2/permissions.pb.sha256",
            prefix + "dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table1/data_complete.json",
            prefix + "dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettingsRaw(f);
        importSettings
            .AppendItem(typename TImportSettings::TItem{.Src = importPrefix + "Table1", .Dst = "/Root/RestorePrefix/Table1"})
            .AppendItem(typename TImportSettings::TItem{.Src = importPrefix + "dir2/Table2", .Dst = "/Root/RestorePrefix/dir2/yet/another/dir/Table2"});
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir2/yet/another/dir/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportCommonSourcePathImportExplicitlyImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    const TString prefix = traits.FilePrefix();
    const TString importPrefix = traits.ImportSrcPrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/mapping.json",
            prefix + "Table0/metadata.json",
            prefix + "Table0/scheme.pb",
            prefix + "Table0/permissions.pb",
            prefix + "Table0/data_00.csv",
            prefix + "dir1/Table1/metadata.json",
            prefix + "dir1/Table1/scheme.pb",
            prefix + "dir1/Table1/permissions.pb",
            prefix + "dir1/Table1/data_00.csv",
            prefix + "dir1/dir2/Table2/metadata.json",
            prefix + "dir1/dir2/Table2/scheme.pb",
            prefix + "dir1/dir2/Table2/permissions.pb",
            prefix + "dir1/dir2/Table2/data_00.csv",

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table0/metadata.json.sha256",
            prefix + "Table0/scheme.pb.sha256",
            prefix + "Table0/permissions.pb.sha256",
            prefix + "Table0/data_00.csv.sha256",
            prefix + "dir1/Table1/metadata.json.sha256",
            prefix + "dir1/Table1/scheme.pb.sha256",
            prefix + "dir1/Table1/permissions.pb.sha256",
            prefix + "dir1/Table1/data_00.csv.sha256",
            prefix + "dir1/dir2/Table2/metadata.json.sha256",
            prefix + "dir1/dir2/Table2/scheme.pb.sha256",
            prefix + "dir1/dir2/Table2/permissions.pb.sha256",
            prefix + "dir1/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table0/data_complete.json",
            prefix + "dir1/Table1/data_complete.json",
            prefix + "dir1/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettingsRaw(f);
        importSettings
            .AppendItem(typename TImportSettings::TItem{.Src = importPrefix + "Table0", .Dst = "/Root/RestorePrefix/Table0"});
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
        });
        f.ValidateDoesNotHaveYdbTables({
            "/Root/RestorePrefix/dir1/Table1",
            "/Root/RestorePrefix/dir1/dir2/Table2",
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportRecursiveWithoutDestinationPrefixImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    const TString prefixRaw = traits.FilePrefixRaw();
    const TString importPrefix = traits.ImportSrcPrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    if constexpr (std::is_same_v<TExportSettings, NExport::TExportToFsSettings>) {
        f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableExportFiltering(false);
        f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableEncryptedExport(false);
    }

    {
        auto exportSettings = traits.MakeExportSettingsRaw(f);
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1", .Dst = "Prefix"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefixRaw + "Prefix/Table1/metadata.json",
            prefixRaw + "Prefix/Table1/scheme.pb",
            prefixRaw + "Prefix/Table1/permissions.pb",
            prefixRaw + "Prefix/Table1/data_00.csv",
            prefixRaw + "Prefix/dir2/Table2/metadata.json",
            prefixRaw + "Prefix/dir2/Table2/scheme.pb",
            prefixRaw + "Prefix/dir2/Table2/permissions.pb",
            prefixRaw + "Prefix/dir2/Table2/data_00.csv",

            prefixRaw + "Prefix/Table1/metadata.json.sha256",
            prefixRaw + "Prefix/Table1/scheme.pb.sha256",
            prefixRaw + "Prefix/Table1/permissions.pb.sha256",
            prefixRaw + "Prefix/Table1/data_00.csv.sha256",
            prefixRaw + "Prefix/dir2/Table2/metadata.json.sha256",
            prefixRaw + "Prefix/dir2/Table2/scheme.pb.sha256",
            prefixRaw + "Prefix/dir2/Table2/permissions.pb.sha256",
            prefixRaw + "Prefix/dir2/Table2/data_00.csv.sha256",
        }, {
            prefixRaw + "Prefix/export_complete.json",
            prefixRaw + "Prefix/Table1/data_complete.json",
            prefixRaw + "Prefix/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettingsNoDestination(f);
        auto res = traits.Import(f, importSettings);
        if constexpr (std::is_same_v<TExportSettings, NExport::TExportToS3Settings>) {
            f.WaitOpStatus(res, EStatus::CANCELLED);
        } else {
            f.WaitOpStatus(res, EStatus::BAD_REQUEST);
        }
    }

    {
        auto importSettings = traits.MakeImportSettingsRaw(f);
        importSettings
            .AppendItem(typename TImportSettings::TItem{.Src = "Prefix/Table1", .Dst = "/Root/RestorePrefix/Table11"})
            .AppendItem(typename TImportSettings::TItem{.Src = "Prefix/dir2/Table2", .Dst = "/Root/RestorePrefix/Table12"});
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table11", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table12", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportDirectoryWithEncryptionImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    const TString encExt = traits.EncryptedFileExtension();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json" + encExt,
            prefix + "SchemaMapping/mapping.json" + encExt,
            prefix + "001/metadata.json" + encExt,
            prefix + "001/scheme.pb" + encExt,
            prefix + "001/permissions.pb" + encExt,
            prefix + "001/data_00.csv" + encExt,
            prefix + "002/metadata.json" + encExt,
            prefix + "002/scheme.pb" + encExt,
            prefix + "002/permissions.pb" + encExt,
            prefix + "002/data_00.csv" + encExt,

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "001/metadata.json.sha256",
            prefix + "001/scheme.pb.sha256",
            prefix + "001/permissions.pb.sha256",
            prefix + "001/data_00.csv.sha256",
            prefix + "002/metadata.json.sha256",
            prefix + "002/scheme.pb.sha256",
            prefix + "002/permissions.pb.sha256",
            prefix + "002/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "001/data_complete.json",
            prefix + "002/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        traits.SetDecryptionKey(importSettings, "Cool random key!");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ExportWholeDatabaseWithEncryptionImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    const TString encExt = traits.EncryptedFileExtension();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json" + encExt,
            prefix + "SchemaMapping/mapping.json" + encExt,
            prefix + "001/metadata.json" + encExt,
            prefix + "001/scheme.pb" + encExt,
            prefix + "001/permissions.pb" + encExt,
            prefix + "001/data_00.csv" + encExt,
            prefix + "002/metadata.json" + encExt,
            prefix + "002/scheme.pb" + encExt,
            prefix + "002/permissions.pb" + encExt,
            prefix + "002/data_00.csv" + encExt,
            prefix + "003/metadata.json" + encExt,
            prefix + "003/scheme.pb" + encExt,
            prefix + "003/permissions.pb" + encExt,
            prefix + "003/data_00.csv" + encExt,

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "001/metadata.json.sha256",
            prefix + "001/scheme.pb.sha256",
            prefix + "001/permissions.pb.sha256",
            prefix + "001/data_00.csv.sha256",
            prefix + "002/metadata.json.sha256",
            prefix + "002/scheme.pb.sha256",
            prefix + "002/permissions.pb.sha256",
            prefix + "002/data_00.csv.sha256",
            prefix + "003/metadata.json.sha256",
            prefix + "003/scheme.pb.sha256",
            prefix + "003/permissions.pb.sha256",
            prefix + "003/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "001/data_complete.json",
            prefix + "002/data_complete.json",
            prefix + "003/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        traits.SetDecryptionKey(importSettings, "Cool random key!");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void EncryptedExportWithExplicitDestinationPathImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    const TString encExt = traits.EncryptedFileExtension();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "Table0", .Dst = "UnsafeTableNameShownInEncryptedBackup"})
            .AppendItem(typename TExportSettings::TItem{.Src = "dir1", .Dst = "Dir1Prefix"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json" + encExt,
            prefix + "SchemaMapping/mapping.json" + encExt,
            prefix + "UnsafeTableNameShownInEncryptedBackup/metadata.json" + encExt,
            prefix + "UnsafeTableNameShownInEncryptedBackup/scheme.pb" + encExt,
            prefix + "UnsafeTableNameShownInEncryptedBackup/permissions.pb" + encExt,
            prefix + "UnsafeTableNameShownInEncryptedBackup/data_00.csv" + encExt,
            prefix + "Dir1Prefix/Table1/metadata.json" + encExt,
            prefix + "Dir1Prefix/Table1/scheme.pb" + encExt,
            prefix + "Dir1Prefix/Table1/permissions.pb" + encExt,
            prefix + "Dir1Prefix/Table1/data_00.csv" + encExt,
            prefix + "Dir1Prefix/dir2/Table2/metadata.json" + encExt,
            prefix + "Dir1Prefix/dir2/Table2/scheme.pb" + encExt,
            prefix + "Dir1Prefix/dir2/Table2/permissions.pb" + encExt,
            prefix + "Dir1Prefix/dir2/Table2/data_00.csv" + encExt,

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "UnsafeTableNameShownInEncryptedBackup/metadata.json.sha256",
            prefix + "UnsafeTableNameShownInEncryptedBackup/scheme.pb.sha256",
            prefix + "UnsafeTableNameShownInEncryptedBackup/permissions.pb.sha256",
            prefix + "UnsafeTableNameShownInEncryptedBackup/data_00.csv.sha256",
            prefix + "Dir1Prefix/Table1/metadata.json.sha256",
            prefix + "Dir1Prefix/Table1/scheme.pb.sha256",
            prefix + "Dir1Prefix/Table1/permissions.pb.sha256",
            prefix + "Dir1Prefix/Table1/data_00.csv.sha256",
            prefix + "Dir1Prefix/dir2/Table2/metadata.json.sha256",
            prefix + "Dir1Prefix/dir2/Table2/scheme.pb.sha256",
            prefix + "Dir1Prefix/dir2/Table2/permissions.pb.sha256",
            prefix + "Dir1Prefix/dir2/Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "UnsafeTableNameShownInEncryptedBackup/data_complete.json",
            prefix + "Dir1Prefix/Table1/data_complete.json",
            prefix + "Dir1Prefix/dir2/Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        traits.SetDecryptionKey(importSettings, "Cool random key!");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void EncryptedExportWithExplicitObjectListImpl(TBackupTestFixture& f, bool isOlap) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    const TString encExt = traits.EncryptedFileExtension();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        // Export with encryption with explicitly specifying objects list (without common prefix first - error)
        auto exportSettings = traits.MakeExportSettingsRaw(f);
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/Table0", .Dst = "Table0"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/Table1", .Dst = "Table1"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2/Table2", .Dst = "Table2"});
        if constexpr (std::is_same_v<TExportSettings, NExport::TExportToS3Settings>) {
            auto res = traits.Export(f, exportSettings);
            UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), EStatus::BAD_REQUEST,
                "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
        }
    }

    {
        // Now with common prefix - should work
        auto exportSettings = traits.MakeExportSettings(f, "");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        exportSettings
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/Table0"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/Table1"})
            .AppendItem(typename TExportSettings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/dir2/Table2"});
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json" + encExt,
            prefix + "SchemaMapping/mapping.json" + encExt,
            prefix + "001/metadata.json" + encExt,
            prefix + "001/scheme.pb" + encExt,
            prefix + "001/permissions.pb" + encExt,
            prefix + "001/data_00.csv" + encExt,
            prefix + "002/metadata.json" + encExt,
            prefix + "002/scheme.pb" + encExt,
            prefix + "002/permissions.pb" + encExt,
            prefix + "002/data_00.csv" + encExt,
            prefix + "003/metadata.json" + encExt,
            prefix + "003/scheme.pb" + encExt,
            prefix + "003/permissions.pb" + encExt,
            prefix + "003/data_00.csv" + encExt,

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "001/metadata.json.sha256",
            prefix + "001/scheme.pb.sha256",
            prefix + "001/permissions.pb.sha256",
            prefix + "001/data_00.csv.sha256",
            prefix + "002/metadata.json.sha256",
            prefix + "002/scheme.pb.sha256",
            prefix + "002/permissions.pb.sha256",
            prefix + "002/data_00.csv.sha256",
            prefix + "003/metadata.json.sha256",
            prefix + "003/scheme.pb.sha256",
            prefix + "003/permissions.pb.sha256",
            prefix + "003/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "001/data_complete.json",
            prefix + "002/data_complete.json",
            prefix + "003/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestorePrefix");
        traits.SetDecryptionKey(importSettings, "Cool random key!");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        f.ValidateHasYdbPaths({
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/Table0", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/Table1", isOlap),
            TBackupTestFixture::TEntryPath::TablePath("/Root/RestorePrefix/RecursiveFolderProcessing/dir1/dir2/Table2", isOlap),
        });
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void EncryptedImportWithoutCommonPrefixImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    const TString prefix = traits.FilePrefix();
    const TString encExt = traits.EncryptedFileExtension();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    {
        auto exportSettings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing");
        traits.SetEncryption(exportSettings, NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        auto res = traits.Export(f, exportSettings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "SchemaMapping/metadata.json" + encExt,
            prefix + "SchemaMapping/mapping.json" + encExt,
            prefix + "001/metadata.json" + encExt,
            prefix + "001/scheme.pb" + encExt,
            prefix + "001/permissions.pb" + encExt,
            prefix + "001/data_00.csv" + encExt,
            prefix + "002/metadata.json" + encExt,
            prefix + "002/scheme.pb" + encExt,
            prefix + "002/permissions.pb" + encExt,
            prefix + "002/data_00.csv" + encExt,
            prefix + "003/metadata.json" + encExt,
            prefix + "003/scheme.pb" + encExt,
            prefix + "003/permissions.pb" + encExt,
            prefix + "003/data_00.csv" + encExt,

            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "001/metadata.json.sha256",
            prefix + "001/scheme.pb.sha256",
            prefix + "001/permissions.pb.sha256",
            prefix + "001/data_00.csv.sha256",
            prefix + "002/metadata.json.sha256",
            prefix + "002/scheme.pb.sha256",
            prefix + "002/permissions.pb.sha256",
            prefix + "002/data_00.csv.sha256",
            prefix + "003/metadata.json.sha256",
            prefix + "003/scheme.pb.sha256",
            prefix + "003/permissions.pb.sha256",
            prefix + "003/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "001/data_complete.json",
            prefix + "002/data_complete.json",
            prefix + "003/data_complete.json",
        });
    }

    {
        // Encrypted import without common prefix should fail
        auto importSettings = traits.MakeImportSettingsRaw(f);
        traits.SetDecryptionKey(importSettings, "Cool random key!");
        importSettings
            .AppendItem(typename TImportSettings::TItem{.Src = traits.ImportSrcPrefix() + "001", .Dst = "/Root/RestorePrefix/Table0"});
        auto res = traits.Import(f, importSettings);
        UNIT_ASSERT_EQUAL_C(res.Status().GetStatus(), EStatus::BAD_REQUEST,
            "Status: " << res.Status().GetStatus() << Endl << res.Status().GetIssues().ToString());
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ParallelBackupWholeDatabaseImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    using TImportSettings = typename TBackupTraits<TExportSettings>::TImportSettings;
    using TExportResponse = typename TBackupTraits<TExportSettings>::TExportResponse;
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    using namespace fmt::literals;
    {
        auto res = f.YdbQueryClient().ExecuteQuery(R"sql(
            INSERT INTO `/Root/RecursiveFolderProcessing/Table0` (key) VALUES (1);
            INSERT INTO `/Root/RecursiveFolderProcessing/dir1/Table1` (key) VALUES (2);
            INSERT INTO `/Root/RecursiveFolderProcessing/dir1/dir2/Table2` (key) VALUES (3);
        )sql", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    }

    // Check that backup process does not export directories created by parallel export (/Root/export-123)
    constexpr size_t parallelExportsCount = 5;
    {
        std::vector<NThreading::TFuture<TExportResponse>> parallelBackups(parallelExportsCount);

        // Start parallel backups
        // They are expected not to export special export copies of tables (/Root/export-123), and also ".sys" and ".metadata" folders
        for (size_t i = 0; i < parallelBackups.size(); ++i) {
            auto& backupOp = parallelBackups[i];
            TExportSettings settings = traits.MakeExportSettingsCustomDest(f, "", TStringBuilder() << "ParallelBackupWholeDatabasePrefix_" << i);
            backupOp = traits.ExportAsync(f, settings);
        }

        // Wait
        for (auto& backupOp : parallelBackups) {
            f.WaitOpSuccess(backupOp.GetValueSync(), {}, TDuration::Minutes(5));
        }

        // Forget
        for (auto& backupOp : parallelBackups) {
            auto forgetResult = f.YdbOperationClient().Forget(backupOp.GetValueSync().Id()).GetValueSync();
            UNIT_ASSERT_C(forgetResult.IsSuccess(), forgetResult.GetIssues().ToString());
        }
    }

    for (size_t i = 0; i < parallelExportsCount; ++i) {
        TImportSettings settings = traits.MakeImportSettingsCustomSource(f, TStringBuilder() << "ParallelBackupWholeDatabasePrefix_" << i, TStringBuilder() << "/Root/Restored_" << i);

        const auto restoreOp = traits.Import(f, settings);
        f.WaitOpSuccess(restoreOp);

        // Check that there are only expected tables
        auto checkOneTableInDirectory = [&](const TString& dir, const TString& name) {
            auto listResult = f.YdbSchemeClient().ListDirectory(TStringBuilder() << "/Root/Restored_" << i << "/" << dir).GetValueSync();
            UNIT_ASSERT_C(listResult.IsSuccess(), listResult.GetIssues().ToString());
            size_t tablesFound = 0;
            size_t tableIndex = 0;
            for (size_t i = 0; i < listResult.GetChildren().size(); ++i) {
                const auto& child = listResult.GetChildren()[i];
                if (child.Type == NYdb::NScheme::ESchemeEntryType::Table || child.Type == NYdb::NScheme::ESchemeEntryType::ColumnTable) {
                    ++tablesFound;
                    tableIndex = i;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(tablesFound, 1, "Current directory \"/Root/Restored_" << i << "/" << dir << "\" children: " << f.DebugListDir(TStringBuilder() << "/Root/Restored_" << i << "/" << dir));
            UNIT_ASSERT_VALUES_EQUAL(listResult.GetChildren()[tableIndex].Name, name);
        };
        checkOneTableInDirectory("RecursiveFolderProcessing", "Table0");
        checkOneTableInDirectory("RecursiveFolderProcessing/dir1", "Table1");
        checkOneTableInDirectory("RecursiveFolderProcessing/dir1/dir2", "Table2");
    }

    // Test restore to database root
    {
        // Remove all contents from database
        auto removeTable = [&](const TString& path) {
            auto session = f.YdbTableClient().GetSession().GetValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            auto res = session.GetSession().DropTable(path).GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), "Drop table \"" << path << "\" failed: " << res.GetIssues().ToString());
        };
        auto removeDirectory = [&](const TString& path, bool ignoreErrors = false) {
            auto res = f.YdbSchemeClient().RemoveDirectory(path).GetValueSync();
            UNIT_ASSERT_C(ignoreErrors || res.IsSuccess(), "Drop directory \"" << path << "\" failed: " << res.GetIssues().ToString() << ". Current directory children: " << f.DebugListDir(path));
        };
        auto remove = [&](const TString& root, bool removeRoot = true) {
            removeTable(TStringBuilder() << root << "/RecursiveFolderProcessing/Table0");
            removeTable(TStringBuilder() << root << "/RecursiveFolderProcessing/dir1/Table1");
            removeTable(TStringBuilder() << root << "/RecursiveFolderProcessing/dir1/dir2/Table2");
            removeDirectory(TStringBuilder() << root << "/RecursiveFolderProcessing/dir1/dir2/dir3", true); // We don't restore empty dirs
            removeDirectory(TStringBuilder() << root << "/RecursiveFolderProcessing/dir1/dir2");
            removeDirectory(TStringBuilder() << root << "/RecursiveFolderProcessing/dir1");
            removeDirectory(TStringBuilder() << root << "/RecursiveFolderProcessing");
            if (removeRoot) {
                removeDirectory(root);
            }
        };
        for (size_t i = 0; i < parallelExportsCount; ++i) {
            remove(TStringBuilder() << "/Root/Restored_" << i);
        }
        remove("/Root", false);
        auto listResult = f.YdbSchemeClient().ListDirectory("/Root").GetValueSync();
        UNIT_ASSERT_C(listResult.IsSuccess(), listResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(listResult.GetChildren().size(), 2, "Current database directory children: " << f.DebugListDir("/Root")); // .sys, .metadata

        // Import to database root
        TImportSettings settings = traits.MakeImportSettingsCustomSource(f, "ParallelBackupWholeDatabasePrefix_0", "");

        const auto restoreOp = traits.Import(f, settings);
        f.WaitOpSuccess(restoreOp);

        // Check data
        auto checkTableData = [&](const TString& path, ui32 data) {
            auto result = f.YdbQueryClient().ExecuteQuery(
                fmt::format(R"sql(
                    SELECT key FROM `{table_path}`;
                )sql",
                "table_path"_a = path
                ),
                NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto resultSet = result.GetResultSetParser(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnsCount(), 1);
            UNIT_ASSERT(resultSet.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetUint32(), data);
        };

        checkTableData("/Root/RecursiveFolderProcessing/Table0", 1);
        checkTableData("/Root/RecursiveFolderProcessing/dir1/Table1", 2);
        checkTableData("/Root/RecursiveFolderProcessing/dir1/dir2/Table2", 3);
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void ChecksumsForSchemaMappingFilesImpl(TBackupTestFixture& f, bool /*isOlap*/) {
    TBackupTraits<TExportSettings> traits;
    const TString prefix = traits.FilePrefix();
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);
    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableChecksumsExport(true);

    {
        auto settings = traits.MakeExportSettings(f, "/Root/RecursiveFolderProcessing/dir1/dir2");
        traits.SetCompression(settings, "zstd");

        auto res = traits.Export(f, settings);
        f.WaitOpSuccess(res);

        traits.ValidateFileList(f, {
            prefix + "metadata.json",
            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table2/metadata.json",
            prefix + "Table2/metadata.json.sha256",
            prefix + "Table2/scheme.pb",
            prefix + "Table2/scheme.pb.sha256",
            prefix + "Table2/permissions.pb",
            prefix + "Table2/permissions.pb.sha256",
            prefix + "Table2/data_00.csv.zst",
            prefix + "Table2/data_00.csv.sha256",
        }, {
            prefix + "export_complete.json",
            prefix + "Table2/data_complete.json",
        });
    }

    {
        auto importSettings = traits.MakeImportSettings(f, "/Root/RestoredPath");
        auto res = traits.Import(f, importSettings);
        f.WaitOpSuccess(res);

        traits.ModifyChecksumAndCheckThatImportFails(f, {
            prefix + "metadata.json.sha256",
            prefix + "SchemaMapping/metadata.json.sha256",
            prefix + "SchemaMapping/mapping.json.sha256",
            prefix + "Table2/metadata.json.sha256",
            prefix + "Table2/scheme.pb.sha256",
            prefix + "Table2/data_00.csv.sha256",
        }, importSettings);
    }
}

template <typename TExportSettings, typename TBackupTestFixture>
void CancelWhileProcessingImpl(TBackupTestFixture& f, bool isOlap) {
    using namespace fmt::literals;
    TBackupTraits<TExportSettings> traits;

    f.Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableFsBackups(true);

    auto createSchemaResult = f.YdbQueryClient().ExecuteQuery(fmt::format(R"sql(
        CREATE TABLE `/Root/Table0` (
            key Uint32 NOT NULL,
            value String,
            PRIMARY KEY (key)
        ) WITH (
            STORE = {store}
            {partition_count}
        );

        CREATE TABLE `/Root/Table1` (
            key Uint32 NOT NULL,
            value String,
            PRIMARY KEY (key)
        ) WITH (
            STORE = {store}
            {partition_count}
        );

        CREATE TABLE `/Root/Table2` (
            key Uint32 NOT NULL,
            value String,
            PRIMARY KEY (key)
        ) WITH (
            STORE = {store}
            {partition_count}
        );

        CREATE TABLE `/Root/Table3` (
            key Uint32 NOT NULL,
            value String,
            PRIMARY KEY (key)
        ) WITH (
            STORE = {store}
            {partition_count}
        );

        CREATE TABLE `/Root/Table4` (
            key Uint32 NOT NULL,
            value String,
            PRIMARY KEY (key)
        ) WITH (
            STORE = {store}
            {partition_count}
        );
    )sql", "store"_a = isOlap ? "COLUMN" : "ROW",
    "partition_count"_a = isOlap ? ", PARTITION_COUNT = 1" : ""), NQuery::TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(createSchemaResult.IsSuccess(), createSchemaResult.GetIssues().ToString());

    for (bool cancelExport : {true, false}) {
        TString dest = TStringBuilder() << "Prefix_" << cancelExport;
        auto exportSettings = traits.MakeExportSettingsCustomDest(f, "", dest);
        auto exportResult = traits.Export(f, exportSettings);
        if (cancelExport) {
            Sleep(TDuration::MilliSeconds(RandomNumber<ui64>(1500)));
            f.YdbOperationClient().Cancel(exportResult.Id()).GetValueSync();
            f.WaitOpStatus(exportResult, {NYdb::EStatus::SUCCESS, NYdb::EStatus::CANCELLED});
            continue;
        }
        f.WaitOpSuccess(exportResult);

        auto importSettings = traits.MakeImportSettingsCustomSource(f, dest, "/Root/RestorePrefix");
        auto importResult = traits.Import(f, importSettings);

        Sleep(TDuration::MilliSeconds(RandomNumber<ui64>(1500)));
        f.YdbOperationClient().Cancel(importResult.Id()).GetValueSync();
        f.WaitOpStatus(importResult, {NYdb::EStatus::SUCCESS, NYdb::EStatus::CANCELLED});
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE_F(ExportPermissions, TExportPermissionsFixture) {
    Y_UNIT_TEST_TWIN(OmittedTableDoesNotRequireReadPermission, HasOtherItem) {
        auto sessionResult = YdbTableClient().CreateSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto alterResult = session.AlterTable(Table0Path, NYdb::NTable::TAlterTableSettings()
            .BeginAlterAttributes().Add("__omit_backup", "true").EndAlterAttributes()).GetValueSync();
        UNIT_ASSERT_C(alterResult.IsSuccess(), alterResult.GetIssues().ToString());
        SetExportPermissions(Table0Path);

        auto settings = MakeExportSettings("/Root/RecursiveFolderProcessing", "Prefix");
        settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = Table0Path});
        if (HasOtherItem) {
            settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = "/Root/RecursiveFolderProcessing/dir1/Table1"});
        }

        const auto result = ExportAsUser(settings);
        if (HasOtherItem) {
            WaitOpSuccess(result);
            UNIT_ASSERT(GetS3Data().contains("/test_bucket/Prefix/dir1/Table1/scheme.pb"));
            for (const auto& [key, _] : GetS3Data()) {
                UNIT_ASSERT_C(!key.StartsWith("/test_bucket/Prefix/Table0/"), key);
            }
        } else {
            WaitOpStatus(result, EStatus::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "Nothing to export");
            ValidateS3FileList({});
        }
    }

    Y_UNIT_TEST_TWIN(ExcludedSourceRootDoesNotRequireReadPermission, EmptyPathRegexp) {
        SetExportPermissions(Table0Path);
        auto settings = MakeExportSettings(Table0Path, "Prefix");
        settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = Table0Path});

        // The same selected table must still require read permission without exclusion.
        const auto selected = ExportAsUser(settings);
        WaitOpStatus(selected, EStatus::UNAUTHORIZED);
        UNIT_ASSERT_STRING_CONTAINS(selected.Status().GetIssues().ToString(), Table0Path);

        settings.AppendExcludeRegexp(EmptyPathRegexp ? "^$" : ".*");
        const auto excluded = ExportAsUser(settings);
        WaitOpStatus(excluded, EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(excluded.Status().GetIssues().ToString(), "Nothing to export");
        ValidateS3FileList({});
    }

    Y_UNIT_TEST(SelectedTableRequiresReadPermission) {
        SetExportPermissions(Table0Path);
        auto settings = MakeExportSettings("/Root/RecursiveFolderProcessing", "Prefix");
        settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = Table0Path});

        const auto result = ExportAsUser(settings);
        WaitOpStatus(result, EStatus::UNAUTHORIZED);
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), Table0Path);
        ValidateS3FileList({});
    }

    Y_UNIT_TEST(ExpandedDirectoryRequiresReadPermission) {
        const TString directory = "/Root/RecursiveFolderProcessing/dir1";
        SetExportPermissions(directory);
        auto settings = MakeExportSettings("/Root/RecursiveFolderProcessing", "Prefix");
        settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = directory});

        const auto result = ExportAsUser(settings);
        WaitOpStatus(result, EStatus::UNAUTHORIZED);
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), directory);
        ValidateS3FileList({});
    }
}

Y_UNIT_TEST_SUITE_F(PathAliasingExplicitExport, TPathAliasExplicitExportFixture) {
    Y_UNIT_TEST(RelativeExportAndImportItemsUseAliases) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(true);
        auto exportSettings = MakeExportSettings("export-base-alias/");
        exportSettings.AppendItem(NExport::TExportToFsSettings::TItem{.Src = "dir1//Table1", .Dst = "archive"});
        auto exportFuture = YdbExportClient().ExportToFs(exportSettings);
        UNIT_ASSERT_C(exportFuture.Wait(TDuration::Seconds(60)), "Export request did not complete");
        WaitOpSuccess(exportFuture.ExtractValueSync());
        UNIT_ASSERT((TFsPath(GetTempDir().Path()) / "archive" / "scheme.pb").Exists());

        auto importSettings = MakeImportSettings("import-base-alias/");
        importSettings.AppendItem(NImport::TImportFromFsSettings::TItem{.Src = "archive", .Dst = "nested//Table1"});
        auto importFuture = YdbImportClient().ImportFromFs(importSettings);
        UNIT_ASSERT_C(importFuture.Wait(TDuration::Seconds(60)), "Import request did not complete");
        WaitOpSuccess(importFuture.ExtractValueSync());
        ValidateHasYdbTables({"/Root/RestorePrefix/nested/Table1"});
    }

    Y_UNIT_TEST(ExplicitItemSourceAliasIsRewritten) {
        auto settings = MakeExportSettings("/Root/RecursiveFolderProcessing");
        settings.AppendItem(NExport::TExportToFsSettings::TItem{.Src = "/export-alias", .Dst = "archive"});
        auto future = YdbExportClient().ExportToFs(settings);
        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), "Export request did not complete");
        WaitOpSuccess(future.ExtractValueSync());
        UNIT_ASSERT((TFsPath(GetTempDir().Path()) / "archive" / "scheme.pb").Exists());
    }
}

template <class TStorageFixture>
class TWorkloadBackupFixture : public TStorageFixture {
    void SetUp(NUnitTest::TTestContext&) override {
        auto* flags = this->AppConfig().MutableFeatureFlags();
        flags->SetEnableResourcePools(true);
        flags->SetEnableFsBackups(true);
        flags->SetEnableExportFiltering(true);
        const auto created = this->YdbQueryClient().ExecuteQuery(
            "CREATE RESOURCE POOL analytics WITH (concurrent_query_limit=4);"
            "CREATE RESOURCE POOL CLASSIFIER interactive WITH (resource_pool='analytics', rank=7);",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
    }
};

using TWorkloadBackupS3Fixture = TWorkloadBackupFixture<TS3BackupTestFixture>;
using TWorkloadBackupFsFixture = TWorkloadBackupFixture<TFsBackupTestFixture>;

Y_UNIT_TEST_SUITE_F(WorkloadManagerBackupS3, TWorkloadBackupS3Fixture) {
    Y_UNIT_TEST_TWIN(EncryptedClassifierResume, AlterClassifier) {
        using NKikimr::NWrappers::NTestHelpers::TS3Mock;
        const auto port = Server().GetPortManager().GetPort();
        TS3Mock::TSettings mockSettings(port);
        TManualEvent classifierUploaded;
        std::atomic<ui32> sqlWrites = 0;
        mockSettings.ErrorResponse = [&](TStringBuf method, TStringBuf path) -> TString {
            if (method == "PUT" && path.EndsWith("/create_resource_pool_classifier.sql.enc")) {
                ++sqlWrites;
            }
            // Keep the first uploader in UploadExportMetadata after its SQL PUT has succeeded.
            if (method == "PUT" && sqlWrites == 1 && path.EndsWith("/metadata.json.enc")) {
                classifierUploaded.Signal();
                return "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";
            }
            return {};
        };
        TS3Mock mock(mockSettings);
        UNIT_ASSERT_C(mock.Start(), mock.GetError());
        auto settings = MakeExportSettings("/Root", "backup");
        settings.Endpoint(Sprintf("localhost:%u", port)).NumberOfRetries(10)
            .AppendExcludeRegexp("^\\.\\.\\./workload_manager/pools/")
            .SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, "Cool random key!");
        const auto operation = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_C(!operation.Ready() || operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
        UNIT_ASSERT_C(classifierUploaded.WaitT(TDuration::Seconds(60)), "Classifier SQL was not uploaded");
        if (AlterClassifier) {
            const auto altered = YdbQueryClient().ExecuteQuery(
                "ALTER RESOURCE POOL CLASSIFIER interactive SET (rank=11);", NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        }

        auto& runtime = *Server().GetRuntime();
        runtime.SendToPipe(runtime.GetAppData().DomainsInfo->GetDomain()->SchemeRoot,
            runtime.AllocateEdgeActor(), new NActors::TEvents::TEvPoisonPill());
        const auto result = WaitOpStatus(operation, AlterClassifier ? EStatus::CANCELLED : EStatus::SUCCESS);
        if (AlterClassifier) {
            UNIT_ASSERT_STRING_CONTAINS(result->Status().GetIssues().ToString(), "Workload version changed");
        }
        UNIT_ASSERT_VALUES_EQUAL(sqlWrites.load(), AlterClassifier ? 1U : 2U);
    }

    Y_UNIT_TEST(SelectiveClassifierAndFullRestore) {
        auto execute = [&](const TString& sql) {
            const auto result = YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        WaitOpSuccess(YdbExportClient().ExportToS3(MakeExportSettings("/Root", "backup")).GetValueSync());
        execute("DROP RESOURCE POOL CLASSIFIER interactive; DROP RESOURCE POOL analytics;");

        auto selective = MakeImportSettings("backup", "");
        selective.AppendItem({.SrcPath = ".../workload_manager/classifiers/interactive"});
        const auto partial = WaitOpSuccess(YdbImportClient().ImportFromS3(selective).GetValueSync());
        UNIT_ASSERT_STRING_CONTAINS(partial->Status().GetIssues().ToString(), "interactive");
        const auto full = WaitOpSuccess(YdbImportClient().ImportFromS3(MakeImportSettings("backup", "")).GetValueSync());
        UNIT_ASSERT_C(full->Status().GetIssues().Empty(), full->Status().GetIssues().ToString());
        auto existing = MakeImportSettings("backup", "");
        existing.AppendItem({.Dst = "/Root/.metadata/workload_manager/pools/analytics", .SrcPath = ".../workload_manager/pools/analytics"});
        const auto duplicate = WaitOpSuccess(YdbImportClient().ImportFromS3(existing).GetValueSync());
        UNIT_ASSERT_STRING_CONTAINS(duplicate->Status().GetIssues().ToString(), "analytics");
        const auto result = execute("SELECT Name FROM `/Root/.sys/resource_pool_classifiers` WHERE Name = 'interactive';");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
    }
}

Y_UNIT_TEST_SUITE_F(WorkloadManagerBackupFs, TWorkloadBackupFsFixture) {
    Y_UNIT_TEST(DisableWorkloadExport) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableWorkloadManagerBackupRestore(false);
        const auto created = YdbQueryClient().ExecuteQuery("CREATE TABLE inventory (id Uint64, PRIMARY KEY (id));",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());
        const TFsPath root(GetTempDir().Path());
        UNIT_ASSERT((root / "inventory/scheme.pb").Exists());
        UNIT_ASSERT(!(root / ".../workload_manager").Exists());
        UNIT_ASSERT(!TFileInput(root / "SchemaMapping/mapping.json").ReadAll().Contains(".../workload_manager"));
    }

    Y_UNIT_TEST_TWIN(DisableWorkloadRestore, WithTable) {
        auto execute = [&](const TString& query) {
            const auto result = YdbQueryClient().ExecuteQuery(query, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        if (WithTable) {
            execute("CREATE TABLE inventory (id Uint64, PRIMARY KEY (id));");
        }
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());
        execute("DROP RESOURCE POOL CLASSIFIER interactive; DROP RESOURCE POOL analytics;");
        if (WithTable) {
            execute("DROP TABLE inventory;");
        }
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableWorkloadManagerBackupRestore(false);
        auto selective = MakeImportSettings("");
        selective.AppendItem({.SrcPathDb = ".../workload_manager/classifiers/interactive"});
        const auto rejected = WaitOpStatus(YdbImportClient().ImportFromFs(selective).GetValueSync(), NYdb::EStatus::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(rejected->Status().GetIssues().ToString(), "EnableWorkloadManagerBackupRestore is disabled");
        const auto full = WaitOpSuccess(YdbImportClient().ImportFromFs(MakeImportSettings("")).GetValueSync());
        UNIT_ASSERT_STRING_CONTAINS(full->Status().GetIssues().ToString(), "Skipped resource pools and classifiers");
        if (WithTable) {
            ValidateHasYdbTables({"/Root/inventory"});
        }
        execute("CREATE RESOURCE POOL analytics WITH (concurrent_query_limit=4);"
            "CREATE RESOURCE POOL CLASSIFIER interactive WITH (resource_pool='analytics', rank=7);");
    }

    Y_UNIT_TEST_TWIN(IncludeWorkloadAtDatabaseRoot, ExplicitRoot) {
        auto settings = MakeExportSettings("/Root");
        if (ExplicitRoot) {
            settings.AppendItem({"/Root", ""});
        }
        WaitOpSuccess(YdbExportClient().ExportToFs(settings).GetValueSync());

        const TFsPath root(GetTempDir().Path());
        const auto pool = root / ".../workload_manager/pools/001";
        const auto classifier = root / ".../workload_manager/classifiers/001";
        UNIT_ASSERT_STRING_CONTAINS(TFileInput(pool / "create_resource_pool.sql").ReadAll(), "CREATE RESOURCE POOL `analytics`");
        UNIT_ASSERT_STRING_CONTAINS(TFileInput(classifier / "create_resource_pool_classifier.sql").ReadAll(),
            "CREATE RESOURCE POOL CLASSIFIER `interactive`");
        UNIT_ASSERT(!(classifier / "permissions.pb").Exists());
    }

    Y_UNIT_TEST(RestorePoolIntoFreshDatabase) {
        const TString pools = "/Root/.metadata/workload_manager/pools";
        const auto owner = YdbSchemeClient().ModifyPermissions(pools + "/analytics",
            NYdb::NScheme::TModifyPermissionsSettings().AddChangeOwner("archive-owner@builtin")).GetValueSync();
        UNIT_ASSERT_C(owner.IsSuccess(), owner.GetIssues().ToString());
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());

        TFsBackupTestFixture target;
        auto& flags = *target.AppConfig().MutableFeatureFlags();
        flags.SetEnableResourcePools(true);
        flags.SetEnableFsBackups(true);
        flags.SetEnableExportFiltering(true);
        const auto before = target.YdbSchemeClient().DescribePath(pools).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SCHEME_ERROR, before.GetIssues().ToString());

        auto settings = MakeImportSettings("");
        settings.AppendItem({.SrcPathDb = ".../workload_manager/pools/analytics"});
        const auto op = target.WaitOpSuccess(target.YdbImportClient().ImportFromFs(settings).GetValueSync());
        UNIT_ASSERT_C(op->Status().GetIssues().Empty(), op->Status().GetIssues().ToString());
        const auto restored = target.YdbSchemeClient().DescribePath(pools + "/analytics").GetValueSync();
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetEntry().Owner, "archive-owner@builtin");
        const auto directory = target.YdbSchemeClient().DescribePath(pools).GetValueSync();
        UNIT_ASSERT_C(directory.IsSuccess(), directory.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(directory.GetEntry().Owner, BUILTIN_ACL_METADATA);
    }

    Y_UNIT_TEST_TWIN(RestorePoolAndClassifier, ExistingPool) {
        const TString poolPath = "/Root/.metadata/workload_manager/pools/analytics";
        const auto granted = YdbSchemeClient().ModifyPermissions(poolPath,
            NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions({"readers@builtin", {"ydb.generic.read"}})
                .AddChangeOwner("archive-owner@builtin")).GetValueSync();
        UNIT_ASSERT_C(granted.IsSuccess(), granted.GetIssues().ToString());

        auto execute = [&](const TString& sql) {
            const auto result = YdbQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        execute("CREATE RESOURCE POOL CLASSIFIER reporting WITH (resource_pool='analytics', rank=11);");
        auto exportSettings = MakeExportSettings("/Root");
        auto importSettings = MakeImportSettings("");
        if (!ExistingPool) {
            const TString key = "Cool random key!";
            exportSettings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, key.c_str());
            importSettings.SymmetricKey(key.c_str());
        }
        WaitOpSuccess(YdbExportClient().ExportToFs(exportSettings).GetValueSync());
        execute("DROP RESOURCE POOL CLASSIFIER interactive;");
        execute("DROP RESOURCE POOL CLASSIFIER reporting;");
        if (ExistingPool) {
            execute("ALTER RESOURCE POOL analytics SET (concurrent_query_limit=8);");
            const auto revoked = YdbSchemeClient().ModifyPermissions(poolPath,
                NYdb::NScheme::TModifyPermissionsSettings().AddRevokePermissions({"readers@builtin", {"ydb.generic.read"}})
                    .AddChangeOwner("current-owner@builtin")).GetValueSync();
            UNIT_ASSERT_C(revoked.IsSuccess(), revoked.GetIssues().ToString());
        } else {
            execute("DROP RESOURCE POOL analytics;");
        }

        const auto op = WaitOpSuccess(YdbImportClient().ImportFromFs(importSettings).GetValueSync());
        const auto issues = op->Status().GetIssues().ToString();
        if (ExistingPool) {
            UNIT_ASSERT_STRING_CONTAINS(issues, "analytics");
        } else {
            UNIT_ASSERT_C(op->Status().GetIssues().Empty(), issues);
        }

        const auto describe = YdbSchemeClient().DescribePath(poolPath).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetEntry().Owner, ExistingPool ? "current-owner@builtin" : "archive-owner@builtin");
        UNIT_ASSERT_VALUES_EQUAL(AnyOf(describe.GetEntry().Permissions, [](const auto& permission) {
            return permission.Subject == "readers@builtin";
        }), !ExistingPool);
        const auto query = execute(
            "SELECT ConcurrentQueryLimit FROM `/Root/.sys/resource_pools` WHERE Name = 'analytics';"
            "SELECT Name, Rank FROM `/Root/.sys/resource_pool_classifiers` WHERE Name IN ('interactive', 'reporting') ORDER BY Name;");
        UNIT_ASSERT_VALUES_EQUAL(query.GetResultSet(0).RowsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(query.GetResultSet(1).RowsCount(), 2);
        TResultSetParser pool(query.GetResultSet(0));
        TResultSetParser classifier(query.GetResultSet(1));
        UNIT_ASSERT(pool.TryNextRow() && classifier.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(pool.ColumnParser(0).GetOptionalInt32().value(), ExistingPool ? 8 : 4);
        UNIT_ASSERT_VALUES_EQUAL(classifier.ColumnParser(0).GetOptionalUtf8().value(), "interactive");
        UNIT_ASSERT_VALUES_EQUAL(classifier.ColumnParser(1).GetOptionalInt64().value(), 7);
        UNIT_ASSERT(classifier.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(classifier.ColumnParser(0).GetOptionalUtf8().value(), "reporting");
        UNIT_ASSERT_VALUES_EQUAL(classifier.ColumnParser(1).GetOptionalInt64().value(), 11);
    }

    Y_UNIT_TEST(WorkloadConflictsAllowTableRestore) {
        const auto created = YdbQueryClient().ExecuteQuery("CREATE TABLE inventory (id Uint64, PRIMARY KEY (id));",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());
        const auto dropped = YdbQueryClient().ExecuteQuery("DROP TABLE inventory;", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(dropped.IsSuccess(), dropped.GetIssues().ToString());

        const auto op = WaitOpSuccess(YdbImportClient().ImportFromFs(MakeImportSettings("")).GetValueSync());
        const auto issues = op->Status().GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, ".../workload_manager/pools/analytics");
        UNIT_ASSERT_STRING_CONTAINS(issues, ".../workload_manager/classifiers/interactive");
        ValidateHasYdbTables({"/Root/inventory"});
    }

    Y_UNIT_TEST(MultiplePoolsHaveIndependentFiles) {
        const auto created = YdbQueryClient().ExecuteQuery(
            "CREATE RESOURCE POOL batch WITH (concurrent_query_limit=2);", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());
        const auto pools = TFsPath(GetTempDir().Path()) / ".../workload_manager/pools";
        const auto first = TFileInput(pools / "001/create_resource_pool.sql").ReadAll();
        const auto second = TFileInput(pools / "002/create_resource_pool.sql").ReadAll();
        UNIT_ASSERT_STRING_CONTAINS(first, "CREATE RESOURCE POOL `analytics`");
        UNIT_ASSERT_STRING_CONTAINS(second, "CREATE RESOURCE POOL `batch`");
        UNIT_ASSERT(!first.Contains("`batch`") && !second.Contains("`analytics`"));
    }

    Y_UNIT_TEST(MissingMappedClassifierFileFailsImport) {
        WaitOpSuccess(YdbExportClient().ExportToFs(MakeExportSettings("/Root")).GetValueSync());
        const auto file = TFsPath(GetTempDir().Path()) / ".../workload_manager/classifiers/001/create_resource_pool_classifier.sql";
        file.DeleteIfExists();
        auto settings = MakeImportSettings("");
        settings.AppendItem({.SrcPathDb = ".../workload_manager/classifiers/interactive"});
        const auto op = WaitOpStatus(YdbImportClient().ImportFromFs(settings).GetValueSync(), NYdb::EStatus::CANCELLED);
        UNIT_ASSERT_STRING_CONTAINS(op->Status().GetIssues().ToString(), "create_resource_pool_classifier.sql");
    }

    Y_UNIT_TEST(EncryptedWorkloadDefinitionsAndPoolPermissions) {
        const auto granted = YdbSchemeClient().ModifyPermissions("/Root/.metadata/workload_manager/pools/analytics",
            NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions({"readers@builtin", {"ydb.generic.read"}})).GetValueSync();
        UNIT_ASSERT_C(granted.IsSuccess(), granted.GetIssues().ToString());

        const TString key = "Cool random key!";
        auto settings = MakeExportSettings("/Root");
        settings.SymmetricEncryption(NExport::TEncryptionAlgorithm::AES_128_GCM, key.c_str());
        WaitOpSuccess(YdbExportClient().ExportToFs(settings).GetValueSync());

        const TFsPath root(GetTempDir().Path());
        auto readEncrypted = [&](const TString& path, TMaybe<NKikimr::NBackup::TEncryptionIV> expectedIV = Nothing()) {
            const TString bytes = TFileInput(root / (path + ".enc")).ReadAll();
            const auto [plain, iv] = NKikimr::NBackup::TEncryptedFileDeserializer::DecryptFullFile(
                NKikimr::NBackup::TEncryptionKey(key), TBuffer(bytes.data(), bytes.size()));
            if (expectedIV) {
                UNIT_ASSERT_VALUES_EQUAL(iv.GetBinaryString(), expectedIV->GetBinaryString());
            }
            const TString content(plain.Data(), plain.Size());
            UNIT_ASSERT_VALUES_EQUAL(TFileInput(root / (path + ".sha256")).ReadAll(), NKikimr::NBackup::ComputeChecksum(content));
            return content;
        };

        NKikimr::NBackup::TSchemaMapping mapping;
        TString error;
        UNIT_ASSERT_C(mapping.Deserialize(readEncrypted("SchemaMapping/mapping.json"), error), error);
        bool hasPool = false;
        bool hasClassifier = false;
        for (const auto& entry : mapping.Items) {
            const bool pool = entry.ObjectPath == ".../workload_manager/pools/analytics";
            if (!pool && entry.ObjectPath != ".../workload_manager/classifiers/interactive") {
                continue;
            }
            UNIT_ASSERT(entry.IV);
            const auto read = [&](TStringBuf name, NKikimr::NBackup::EBackupFileType type) {
                return readEncrypted(TStringBuilder() << entry.ExportPrefix << '/' << name,
                    NKikimr::NBackup::TEncryptionIV::Combine(*entry.IV, type, 0, 0));
            };
            const auto metadata = NKikimr::NBackup::TMetadata::Deserialize(read("metadata.json", NKikimr::NBackup::EBackupFileType::Metadata));
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetEnablePermissions(), pool);
            if (pool) {
                hasPool = true;
                UNIT_ASSERT_STRING_CONTAINS(read("permissions.pb", NKikimr::NBackup::EBackupFileType::Permissions), "readers@builtin");
                UNIT_ASSERT_STRING_CONTAINS(read("create_resource_pool.sql", NKikimr::NBackup::EBackupFileType::WorkloadCreate), "`analytics`");
            } else {
                hasClassifier = true;
                UNIT_ASSERT(!(root / entry.ExportPrefix / "permissions.pb.enc").Exists());
                UNIT_ASSERT_STRING_CONTAINS(read("create_resource_pool_classifier.sql", NKikimr::NBackup::EBackupFileType::WorkloadCreate), "`interactive`");
            }
        }
        UNIT_ASSERT(hasPool && hasClassifier);
    }

    Y_UNIT_TEST(ExcludeWorkloadByLogicalPath) {
        auto settings = MakeExportSettings("/Root");
        settings.AppendExcludeRegexp("^\\.\\.\\./workload_manager/pools/analytics$");
        WaitOpSuccess(YdbExportClient().ExportToFs(settings).GetValueSync());
        const auto root = TFsPath(GetTempDir().Path()) / ".../workload_manager";
        UNIT_ASSERT(!(root / "pools").Exists());
        UNIT_ASSERT((root / "classifiers/001/create_resource_pool_classifier.sql").Exists());
    }

    Y_UNIT_TEST(EmptyExportAfterFiltering) {
        auto settings = MakeExportSettings("/Root");
        settings.AppendExcludeRegexp(".*");
        const auto result = YdbExportClient().ExportToFs(settings).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.Status().GetStatus(), NYdb::EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "Nothing to export");
    }

    Y_UNIT_TEST(SkipWorkloadForSingleTable) {
        const auto created = YdbQueryClient().ExecuteQuery("CREATE TABLE t (id Uint64, PRIMARY KEY (id));",
            NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto settings = MakeExportSettings("/Root");
        settings.AppendItem({"/Root/t", ""});
        WaitOpSuccess(YdbExportClient().ExportToFs(settings).GetValueSync());

        const TFsPath root(GetTempDir().Path());
        UNIT_ASSERT((root / "t/scheme.pb").Exists());
        UNIT_ASSERT(!(root / ".../workload_manager").Exists());
    }
}

Y_UNIT_TEST_SUITE_F(BackupPathTestFs, TBackupPathTestFixtureFs) {
    Y_UNIT_TEST_TWIN(ExportKesus, ThroughDirectory) {
        ExportKesusImpl<NExport::TExportToFsSettings>(*this, ThroughDirectory);
    }

    Y_UNIT_TEST_TWIN(ExportKesusIcb, ThroughDirectory) {
        ExportKesusIcbImpl<NExport::TExportToFsSettings>(*this, ThroughDirectory);
    }

    Y_UNIT_TEST(ImportFilterByYdbObjectPath) {
        ImportFilterByYdbObjectPathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ImportFilterByYdbObjectPathRelative) {
        ImportFilterByYdbObjectPathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false, true);
    }
    Y_UNIT_TEST(ExplicitDuplicatedItems) {
        ExplicitDuplicatedItemsImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportUnexistingExplicitPath) {
        ExportUnexistingExplicitPathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportUnexistingCommonSourcePath) {
        ExportUnexistingCommonSourcePathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(OnlyOneEmptyDirectory) {
        OnlyOneEmptyDirectoryImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWholeDatabase) {
        ExportWholeDatabaseImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWholeDatabaseByExplicitRootItem) {
        ExportWholeDatabaseByExplicitRootItemImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWithCommonSourcePath) {
        ExportWithCommonSourcePathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWithExcludeRegexps) {
        ExportWithExcludeRegexpsImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportFilteringWithoutEncryption) {
        ExportFilteringWithoutEncryptionImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWithCommonSourcePathAndExplicitTableInside) {
        ExportWithCommonSourcePathAndExplicitTableInsideImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(RecursiveDirectoryPlusExplicitTable) {
        RecursiveDirectoryPlusExplicitTableImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(EmptyDirectoryIsOk) {
        EmptyDirectoryIsOkImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ImportWithExcludeRegexps) {
        ImportWithExcludeRegexpsImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ImportFilterByPrefix) {
        ImportFilterByPrefixImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(CommonPrefixButExplicitImportItems) {
        CommonPrefixButExplicitImportItemsImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportCommonSourcePathImportExplicitly) {
        ExportCommonSourcePathImportExplicitlyImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportRecursiveWithoutDestinationPrefix) {
        ExportRecursiveWithoutDestinationPrefixImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ExportWholeDatabaseWithEncryption) {
        ExportWholeDatabaseWithEncryptionImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(EncryptedExportWithExplicitDestinationPath) {
        EncryptedExportWithExplicitDestinationPathImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(EncryptedExportWithExplicitObjectList) {
        EncryptedExportWithExplicitObjectListImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ParallelBackupWholeDatabase) {
        ParallelBackupWholeDatabaseImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(ChecksumsForSchemaMappingFiles) {
        ChecksumsForSchemaMappingFilesImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
    Y_UNIT_TEST(CancelWhileProcessing) {
        CancelWhileProcessingImpl<NExport::TExportToFsSettings, TFsBackupTestFixture>(*this, false);
    }
}

Y_UNIT_TEST_SUITE_F(BackupPathTest, TBackupPathTestFixture) {
    Y_UNIT_TEST_TWIN(ExportKesus, ThroughDirectory) {
        ExportKesusImpl<NExport::TExportToS3Settings>(*this, ThroughDirectory);
    }

    Y_UNIT_TEST_TWIN(ExportKesusIcb, ThroughDirectory) {
        ExportKesusIcbImpl<NExport::TExportToS3Settings>(*this, ThroughDirectory);
    }

    Y_UNIT_TEST_TWIN(ExportWholeDatabase, IsOlap) {
        ExportWholeDatabaseImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportParquetWholeDatabase, IsOlap) {
        ExportParquetWholeDatabaseImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportParquetTableWithCompression, IsOlap) {
        ExportParquetTableWithCompressionImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportWholeDatabaseByExplicitRootItem, IsOlap) {
        ExportWholeDatabaseByExplicitRootItemImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST(ExportTildeDirectoriesByExplicitRootItem) {
        ExportTildeDirectoriesByExplicitRootItemImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this);
    }

    Y_UNIT_TEST_TWIN(ExportWholeDatabaseWithEncryption, IsOlap) {
        ExportWholeDatabaseWithEncryptionImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportWithCommonSourcePath, IsOlap) {
        ExportWithCommonSourcePathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportWithExcludeRegexps, IsOlap) {
        ExportWithExcludeRegexpsImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportSourceRootObjectRejected, ExplicitItem) {
        const TString sourcePath = "/Root/RecursiveFolderProcessing/Table0";
        auto settings = MakeExportSettings(sourcePath, "Prefix");
        if (ExplicitItem) {
            settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = sourcePath});
        }

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpStatus(result, EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "equals the export source_path");
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "parent directory");
        ValidateS3FileList({});
    }

    Y_UNIT_TEST_TWIN(ExportSourceRootDirectoryWithEmptyPathFilter, ExplicitItem) {
        const TString sourcePath = "/Root/RecursiveFolderProcessing";
        auto settings = MakeExportSettings(sourcePath, "Prefix");
        settings.AppendExcludeRegexp("^$");
        if (ExplicitItem) {
            settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = sourcePath});
        }

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpSuccess(result);
        UNIT_ASSERT(GetS3Data().contains("/test_bucket/Prefix/Table0/scheme.pb"));
        UNIT_ASSERT(GetS3Data().contains("/test_bucket/Prefix/dir1/Table1/scheme.pb"));
        UNIT_ASSERT(GetS3Data().contains("/test_bucket/Prefix/dir1/dir2/Table2/scheme.pb"));
    }

    Y_UNIT_TEST_TWIN(ExportExcludedSourceRoot, ExplicitItem) {
        const TString sourcePath = "/Root/RecursiveFolderProcessing/Table0";
        auto settings = MakeExportSettings(sourcePath, "Prefix");
        settings.AppendExcludeRegexp("^$");
        if (ExplicitItem) {
            settings.AppendItem(NExport::TExportToS3Settings::TItem{.Src = sourcePath});
        }

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpStatus(result, EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "Nothing to export");
        ValidateS3FileList({});
    }

    Y_UNIT_TEST_TWIN(ExportFilteringWithoutEncryption, IsOlap) {
        ExportFilteringWithoutEncryptionImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ImportWithExcludeRegexps, IsOlap) {
        ImportWithExcludeRegexpsImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportWithCommonSourcePathAndExplicitTableInside, IsOlap) {
        ExportWithCommonSourcePathAndExplicitTableInsideImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(RecursiveDirectoryPlusExplicitTable, IsOlap) {
        RecursiveDirectoryPlusExplicitTableImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(EmptyDirectoryIsOk, IsOlap) {
        EmptyDirectoryIsOkImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(CommonPrefixButExplicitImportItems, IsOlap) {
        CommonPrefixButExplicitImportItemsImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportDirectoryWithEncryption, IsOlap) {
        ExportDirectoryWithEncryptionImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(EncryptedExportWithExplicitDestinationPath, IsOlap) { // supported, but not recommended
        EncryptedExportWithExplicitDestinationPathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(EncryptedExportWithExplicitObjectList, IsOlap) {
        EncryptedExportWithExplicitObjectListImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportCommonSourcePathImportExplicitly, IsOlap) {
        ExportCommonSourcePathImportExplicitlyImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ImportFilterByPrefix, IsOlap) {
        ImportFilterByPrefixImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ImportFilterByYdbObjectPath, IsOlap) {
        ImportFilterByYdbObjectPathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }
    Y_UNIT_TEST_TWIN(ImportFilterByYdbObjectPathRelative, IsOlap) {
        ImportFilterByYdbObjectPathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap, true);
    }

    Y_UNIT_TEST_TWIN(EncryptedImportWithoutCommonPrefix, IsOlap) {
        EncryptedImportWithoutCommonPrefixImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExplicitDuplicatedItems, IsOlap) {
        ExplicitDuplicatedItemsImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST(EquivalentSourcePathsWithSameDestinationExportOneItem) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(true);
        auto settings = MakeExportSettings("RecursiveFolderProcessing", "Prefix");
        settings
            .AppendItem({.Src = "Table0", .Dst = "Selected"})
            .AppendItem({.Src = "./Table0", .Dst = "Selected"})
            .AppendItem({.Src = "/Root/RecursiveFolderProcessing/Table0", .Dst = "Selected"});

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpSuccess(result);

        const auto operation = YdbOperationClient().Get<NExport::TExportToS3Response>(result.Id()).GetValueSync();
        UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
        const auto& items = operation.Metadata().Settings.Item_;
        UNIT_ASSERT_VALUES_EQUAL(items.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(items[0].Src, "/Root/RecursiveFolderProcessing/Table0");
        UNIT_ASSERT_VALUES_EQUAL(items[0].Dst, "Prefix/Selected");
    }

    Y_UNIT_TEST(EquivalentSourcePathsWithDifferentDestinationsAreRejected) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(true);
        auto settings = MakeExportSettings("RecursiveFolderProcessing", "Prefix");
        settings
            .AppendItem({.Src = "Table0", .Dst = "Selected"})
            .AppendItem({.Src = "/Root/RecursiveFolderProcessing/Table0", .Dst = "Other"});

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status().GetStatus(), EStatus::BAD_REQUEST, result.Status().GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.Status().GetIssues().ToString(), "Duplicate export item source path");
    }

    Y_UNIT_TEST(ExcludedEquivalentSourcePathsStayExcluded) {
        Server().GetRuntime()->GetAppData().FeatureFlags.SetEnableRelativePaths(true);
        auto settings = MakeExportSettings("RecursiveFolderProcessing", "Prefix");
        settings
            .AppendExcludeRegexp("^Table0$")
            .AppendItem({.Src = "Table0", .Dst = "Excluded"})
            .AppendItem({.Src = "/Root/RecursiveFolderProcessing/Table0", .Dst = "OtherExcluded"})
            .AppendItem({.Src = "dir1/Table1", .Dst = "Selected"});

        const auto result = YdbExportClient().ExportToS3(settings).GetValueSync();
        WaitOpSuccess(result);

        const auto operation = YdbOperationClient().Get<NExport::TExportToS3Response>(result.Id()).GetValueSync();
        UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
        const auto& items = operation.Metadata().Settings.Item_;
        UNIT_ASSERT_VALUES_EQUAL(items.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(items[0].Src, "/Root/RecursiveFolderProcessing/dir1/Table1");
    }

    Y_UNIT_TEST_TWIN(ExportUnexistingExplicitPath, IsOlap) {
        ExportUnexistingExplicitPathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportUnexistingCommonSourcePath, IsOlap) {
        ExportUnexistingCommonSourcePathImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(FilterByPathFailsWhenNoSchemaMapping, IsOlap) {
        FilterByPathFailsWhenNoSchemaMappingImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(OnlyOneEmptyDirectory, IsOlap) {
        OnlyOneEmptyDirectoryImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ExportRecursiveWithoutDestinationPrefix, IsOlap) {
        ExportRecursiveWithoutDestinationPrefixImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ParallelBackupWholeDatabase, IsOlap) {
        ParallelBackupWholeDatabaseImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    Y_UNIT_TEST_TWIN(ChecksumsForSchemaMappingFiles, IsOlap) {
        ChecksumsForSchemaMappingFilesImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }

    // Test that covers races between processing and cancellation
    Y_UNIT_TEST_TWIN(CancelWhileProcessing, IsOlap) {
        CancelWhileProcessingImpl<NExport::TExportToS3Settings, TS3BackupTestFixture>(*this, IsOlap);
    }
}
