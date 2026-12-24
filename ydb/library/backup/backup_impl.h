#pragma once

#include "backup.h"

namespace NYdb::NBackup::NPrivate {

void BackupFolder(const TDriver& driver, const TString& database, const TString& source,
    const TMaybe<TString>& exclusionSource, TFsPath folderPath, const TVector<TRegExMatch>& exclusionPatterns,
    bool schemaOnly, bool useConsistentCopyTable, bool avoidCopy, bool savePartialResult, bool preservePoolKinds, bool ordered);

} // namespace NYdb::NBackup::NPrivate
