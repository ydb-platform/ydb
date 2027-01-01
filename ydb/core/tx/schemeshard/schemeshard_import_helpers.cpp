#include "schemeshard_import_helpers.h"
#include "schemeshard_path.h"

namespace NKikimr::NSchemeShard {

TString MakeIndexBuildUid(const TImportInfo& importInfo, ui32 itemIdx, i32 indexIdx) {
    return TStringBuilder() << importInfo.Id << "-" << itemIdx << "-" << indexIdx;
}

TString MakeIndexBuildUid(const TImportInfo& importInfo, ui32 itemIdx) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    return MakeIndexBuildUid(importInfo, itemIdx, item.NextIndexIdx);
}

bool IsInLiveImportDatabase(TSchemeShard* ss, const TImportInfo& importInfo, const TString& destination) {
    return TPath::Resolve(destination, ss).IsInLiveImportScope(importInfo.DomainPathId);
}

} // NKikimr::NSchemeShard
