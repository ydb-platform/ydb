#pragma once

#include "encryption.h"

#include <util/generic/vector.h>

#include <span>

namespace NKikimr::NBackup {

inline constexpr TStringBuf ExportDataCompleteFileName = "data_complete.json";
inline constexpr TStringBuf ExportCompleteFileName = "export_complete.json";

struct TExportMetadataFile {
    const char* Name;
    EBackupFileType Type;
};

std::span<const TExportMetadataFile> GetExportMetadataFiles(bool permissions);
TString ExportFileName(const TString& name, bool encrypted);

struct TExportObjectPrefix {
    TString SourcePath;
    TString Prefix;
    bool Directory = false;
    bool Explicit = false;
};

struct TExportLayout {
    bool WriteSchemaMapping = false;
    bool Encrypted = false;
    bool Permissions = false;
    bool Checksums = false;
    bool IsS3 = false;
};

// Directories may share a prefix with their children, but their own files must
// never occupy another object's prefix (particularly on a filesystem).
bool ResolveExportPrefixes(TVector<TExportObjectPrefix>& items, const TExportLayout& layout, TString& error);

} // namespace NKikimr::NBackup
