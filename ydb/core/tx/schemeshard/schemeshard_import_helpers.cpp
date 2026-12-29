#include "schemeshard_import_helpers.h"
#include "schemeshard_info_types.h"

namespace NKikimr::NSchemeShard {

TString MakeIndexBuildUid(const TImportInfo& importInfo, ui32 itemIdx, i32 indexIdx) {
    return TStringBuilder() << importInfo.Id << "-" << itemIdx << "-" << indexIdx;
}

TString MakeIndexBuildUid(const TImportInfo& importInfo, ui32 itemIdx) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    return MakeIndexBuildUid(importInfo, itemIdx, item.NextIndexIdx);
}

bool TImportInfo::RewriteExternalTableSource(
    const TString& originalPath, NKikimrSchemeOp::TExternalTableDescription& table, TString& error)
{
    if (!originalPath) {
        return true; // An import started before source paths were persisted.
    }
    if (!ExternalDataSourceDestinations) {
        ExternalDataSourceDestinations.ConstructInPlace();
        for (const auto& item : Items) {
            if (!item.PreparedCreationQuery || !item.PreparedCreationQuery->HasCreateExternalDataSource()) {
                continue;
            }
            const auto& path = item.Metadata.GetExternalDataSourcePath();
            auto [it, inserted] = ExternalDataSourceDestinations->emplace(path, item.DstPathName);
            if (!inserted && it->second != item.DstPathName) {
                it->second.clear(); // Multiple destinations for the same source.
            }
        }
    }

    const auto& destinations = *ExternalDataSourceDestinations;
    if (const auto it = destinations.find(originalPath); it != destinations.end()) {
        if (!it->second) {
            error = TStringBuilder() << "Multiple import destinations for external data source " << originalPath;
            return false;
        }
        table.SetDataSourcePath(it->second);
        return true;
    }

    // An old export only identifies the source by name. Never infer a new directory from it.
    const TString name(TStringBuf(originalPath).RAfter('/'));
    if (const auto it = destinations.find(name); it != destinations.end() && it->second != table.GetDataSourcePath()) {
        error = TStringBuilder() << "Cannot relocate " << originalPath << ": backup lacks the original source path";
        return false;
    }
    return true;
}

} // NKikimr::NSchemeShard
