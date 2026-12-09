#include "export.h"

#include <ydb/core/base/appdata.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

namespace NKikimr::NBackup {

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData) {
    return settings.format_case() != Ydb::Export::ExportToS3Settings::kParquet
        && appData.FeatureFlags.GetEnableSecretsExport() && !settings.no_secrets();
}

bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData) {
    return appData.FeatureFlags.GetEnableSecretsExport() && !settings.no_secrets();
}

} // namespace NKikimr::NBackup
