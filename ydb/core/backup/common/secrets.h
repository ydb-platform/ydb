#pragma once

#include <ydb/core/base/appdata_fwd.h>

namespace Ydb::Export {
    class ExportToS3Settings;
    class ExportToFsSettings;
} // namespace Ydb::Export

namespace Ydb::Import {
    class ImportFromS3Settings;
    class ImportFromFsSettings;
} // namespace Ydb::Import

namespace NKikimr::NBackup {

bool ShouldExportSecrets(const Ydb::Export::ExportToS3Settings& settings, const TAppData& appData);
bool ShouldExportSecrets(const Ydb::Export::ExportToFsSettings& settings, const TAppData& appData);
bool ShouldImportSecrets(const Ydb::Import::ImportFromS3Settings& settings, const TAppData& appData);
bool ShouldImportSecrets(const Ydb::Import::ImportFromFsSettings& settings, const TAppData& appData);

} // namespace NKikimr::NBackup
