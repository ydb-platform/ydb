#pragma once

#include "metadata.h"

#include <util/generic/vector.h>

#include <span>
#include <string_view>

namespace NKikimr::NBackup {

struct TBackupIndex {
    TString Name;
    // Static implementation-table names in backup order. Empty for rebuild-only indexes.
    std::span<const std::string_view> ImplTables;
};

// Encrypted index directories share their numbering with changefeed directories.
TVector<TIndexMetadata> MakeIndexesMetadata(
    std::span<const TBackupIndex> indexes,
    ui32 firstExportPrefixNumber,
    bool encrypted);

TString GetIndexMetadataIssue(
    std::span<const TBackupIndex> indexes,
    std::span<const TIndexMetadata> materialized);

} // namespace NKikimr::NBackup
