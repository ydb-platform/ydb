#include "schemeshard_import_helpers.h"
#include "schemeshard_impl.h"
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

TString GetLiveImportDatabase(TSchemeShard* ss, const TImportInfo& importInfo) {
    const auto database = TPath::Init(importInfo.DomainPathId, ss);
    if (!database.IsResolved() || !database->IsDomainRoot() || database.IsDeleted() || database.IsUnderDeleting()) {
        return {};
    }
    const auto name = database.PathString();
    const auto resolved = TPath::Resolve(name, ss);
    if (!resolved.IsResolved() || resolved.Base()->PathId != importInfo.DomainPathId) {
        return {};
    }
    return name;
}

bool IsInLiveImportDatabase(TSchemeShard* ss, const TImportInfo& importInfo, const TString& destination) {
    auto path = TPath::Resolve(destination, ss);
    path.RiseUntilExisted();
    return path.IsResolved() && path.GetPathIdForDomain() == importInfo.DomainPathId
        && !TPath::Init(importInfo.DomainPathId, ss).IsUnderDeleting();
}

} // NKikimr::NSchemeShard
