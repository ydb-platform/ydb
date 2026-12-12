#pragma once

#include <ydb/core/base/appdata_fwd.h>

namespace Ydb::Export {
    class ExportToS3Settings;
    class ExportToFsSettings;
} // namespace Ydb::Export

namespace NKikimr::NBackup {

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData);
bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData);

} // namespace NKikimr::NBackup
