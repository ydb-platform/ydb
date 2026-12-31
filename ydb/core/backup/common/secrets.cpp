#include "secrets.h"

#include <ydb/core/base/appdata.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>

namespace NKikimr::NBackup {

namespace {

bool ShouldExportSecrets(bool excludeSecrets, const TAppData& appData) {
    return !excludeSecrets && appData.Icb->BackupControls.S3Controls.EnableSecretsExport.AtomicLoad()->Get();
}

bool ShouldImportSecrets(bool excludeSecrets, const TAppData& appData) {
    return !excludeSecrets && appData.Icb->BackupControls.S3Controls.EnableSecretsImport.AtomicLoad()->Get();
}

} // namespace

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData) {
    return ShouldExportSecrets(settings.exclude_secrets(), appData);
}

bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData) {
    return ShouldExportSecrets(settings.exclude_secrets(), appData);
}

bool ShouldImportSecrets(const Ydb::Import::ImportFromS3Settings& settings, const TAppData& appData) {
    return ShouldImportSecrets(settings.exclude_secrets(), appData);
}

bool ShouldImportSecrets(const Ydb::Import::ImportFromFsSettings& settings, const TAppData& appData) {
    return ShouldImportSecrets(settings.exclude_secrets(), appData);
}

} // namespace NKikimr::NBackup
