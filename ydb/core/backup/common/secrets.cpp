#include "secrets.h"

#include <ydb/core/base/appdata.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

namespace NKikimr::NBackup {

namespace {

bool ShouldExportSecrets(bool excludeSecrets, const TAppData& appData) {
    return !excludeSecrets && appData.Icb->BackupControls.S3Controls.EnableSecretsExport.AtomicLoad()->Get();
}

} // namespace

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData) {
    return ShouldExportSecrets(settings.exclude_secrets(), appData);
}

bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData) {
    return ShouldExportSecrets(settings.exclude_secrets(), appData);
}

} // namespace NKikimr::NBackup
