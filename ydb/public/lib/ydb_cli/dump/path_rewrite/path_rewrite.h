#pragma once

#include <util/folder/pathsplit.h>
#include <util/generic/string.h>

namespace NYdb::NDump {

TPathSplitUnix RewriteAbsolutePath(const TPathSplitUnix& pathSplit, TStringBuf backupRoot, TStringBuf restoreRoot);
TString RewriteAbsolutePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot);

} // namespace NYdb::NDump
