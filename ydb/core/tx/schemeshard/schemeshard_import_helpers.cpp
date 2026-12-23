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

bool TImportInfo::RewriteExternalObjectPaths(
    ui32 itemIdx, const TString& database, NKikimrSchemeOp::TModifyScheme& scheme, TString& error)
{
    const auto& item = Items.at(itemIdx);
    const auto& sourceDatabase = item.Metadata.GetSourceDatabase();
    if (scheme.HasCreateExternalTable()) {
        if (!ExternalDataSourcePaths) {
            ExternalDataSourcePaths.ConstructInPlace();
            for (const auto& other : Items) {
                if (!other.PreparedCreationQuery || !other.PreparedCreationQuery->HasCreateExternalDataSource()) {
                    continue;
                }
                if (const auto& path = other.Metadata.GetExternalDataSourcePath()) {
                    auto [it, inserted] = ExternalDataSourcePaths->Destinations.emplace(path, other.DstPathName);
                    if (!inserted && it->second != other.DstPathName) {
                        it->second.clear(); // Ambiguous only if a table references this source.
                    }
                } else {
                    ExternalDataSourcePaths->LegacyDestinations.insert(other.DstPathName);
                }
            }
        }

        auto& table = *scheme.MutableCreateExternalTable();
        // SQL rewriting has already replaced the database prefix. Match the full original
        // path to distinguish equally named sources in different directories or databases.
        const auto& path = table.GetDataSourcePath();
        if (sourceDatabase && path.StartsWith(database + "/")) {
            const TString original = sourceDatabase + path.substr(database.size());
            const auto it = ExternalDataSourcePaths->Destinations.find(original);
            if (it != ExternalDataSourcePaths->Destinations.end()) {
                if (!it->second) {
                    error = TStringBuilder() << "Multiple import destinations for external data source " << original;
                    return false;
                }
                table.SetDataSourcePath(it->second);
                return true;
            }
        }

        // Old backups lack the original source directory. Accept an in-place restore,
        // but do not silently bind to an existing source when the mapping is unknown.
        const auto& legacy = ExternalDataSourcePaths->LegacyDestinations;
        if (!legacy.empty() && !legacy.contains(path)) {
            error = TStringBuilder() << "Cannot resolve external data source " << path
                << ": backup lacks original source paths. Restore sources in place or use a new backup.";
            return false;
        }
        return true;
    }

    const auto& sourcePath = item.Metadata.GetExternalDataSourcePath();
    if (!scheme.HasCreateExternalDataSource() || !sourceDatabase || !sourcePath.StartsWith(sourceDatabase + "/")) {
        return true;
    }

    // Schema secrets are provisioned separately. Move only references inside the
    // source's directory, keeping shared secrets and legacy secret names intact.
    const TString oldDir(TStringBuf(sourcePath).RBefore('/'));
    const TString newDir(TStringBuf(item.DstPathName).RBefore('/'));
    const TString rebasedDir = database + oldDir.substr(sourceDatabase.size());
    auto rewrite = [&](TString* path, const TString& dir) {
        if (path->StartsWith(dir + "/")) {
            *path = newDir + path->substr(dir.size());
        }
    };

    auto& auth = *scheme.MutableCreateExternalDataSource()->MutableAuth();
    using NKikimrSchemeOp::TAuth;
    switch (auth.GetIdentityCase()) {
        case TAuth::kServiceAccount:
            rewrite(auth.MutableServiceAccount()->MutableSecretName(), rebasedDir);
            break;
        case TAuth::kBasic:
            rewrite(auth.MutableBasic()->MutablePasswordSecretName(), rebasedDir);
            break;
        case TAuth::kMdbBasic:
            rewrite(auth.MutableMdbBasic()->MutableServiceAccountSecretName(), rebasedDir);
            rewrite(auth.MutableMdbBasic()->MutablePasswordSecretName(), rebasedDir);
            break;
        case TAuth::kAws:
            rewrite(auth.MutableAws()->MutableAwsAccessKeyIdSecretName(), rebasedDir);
            rewrite(auth.MutableAws()->MutableAwsSecretAccessKeySecretName(), rebasedDir);
            break;
        case TAuth::kToken:
            rewrite(auth.MutableToken()->MutableTokenSecretName(), rebasedDir);
            break;
        case TAuth::kIam:
            // Older SQL rewriters leave INITIAL_TOKEN_SECRET_PATH in the source database.
            if (auth.GetIam().HasInitialTokenSecretName()) {
                auto* path = auth.MutableIam()->MutableInitialTokenSecretName();
                if (path->StartsWith(sourceDatabase + "/")) {
                    *path = database + path->substr(sourceDatabase.size());
                }
                rewrite(path, rebasedDir);
            }
            break;
        case TAuth::kNone:
        case TAuth::IDENTITY_NOT_SET:
            break;
    }
    return true;
}

} // NKikimr::NSchemeShard
