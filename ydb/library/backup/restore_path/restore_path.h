#pragma once

#include <util/folder/pathsplit.h>
#include <util/generic/string.h>

namespace NYdb::NBackup {

// Rewrite a YDB object path when restoring a backup under a different root.
// Preserve its position relative to backupRoot, including references outside that root.
// Both roots are paths inside YDB.
TPathSplitUnix RewritePathForRestore(const TPathSplitUnix& pathSplit, TStringBuf backupRoot, TStringBuf restoreRoot);
TString RewritePathForRestore(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot);

} // namespace NYdb::NBackup
