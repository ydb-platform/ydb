#include "secrets.h"

#include <ydb/core/base/appdata.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

namespace NKikimr::NBackup {

namespace {

bool ShouldExportSecrets(bool noSecrets, const TAppData& appData) {
    return appData.FeatureFlags.GetEnableSecretsExport() && !noSecrets;
}

} // namespace

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData) {
    return settings.format_case() != Ydb::Export::ExportToS3Settings::kParquet
        && ShouldExportSecrets(settings.no_secrets(), appData);
}

bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData) {
    return ShouldExportSecrets(settings.no_secrets(), appData);
}

} // namespace NKikimr::NBackup
