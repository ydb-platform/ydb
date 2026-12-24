#include "export_layout.h"

#include "checksum.h"
#include "metadata.h"

#include <util/generic/map.h>
#include <util/string/builder.h>

namespace NKikimr::NBackup {

std::span<const TExportMetadataFile> GetExportMetadataFiles(bool permissions) {
    // Publish metadata last, after all the files it describes.
    static constexpr TExportMetadataFile files[] = {
        {"permissions.pb", EBackupFileType::Permissions},
        {"metadata.json", EBackupFileType::Metadata},
    };
    return std::span(files).subspan(permissions ? 0 : 1);
}

TString ExportFileName(const TString& name, bool encrypted) {
    return encrypted ? name + ".enc" : name;
}

bool ValidateExportPrefixes(const TVector<TExportObjectPrefix>& items, const TExportLayout& layout, TString& error) {
    TMap<TString, TString> occupied;
    if (layout.WriteSchemaMapping) {
        occupied.emplace("SchemaMapping", "export metadata");
        occupied.emplace("metadata.json", "export metadata");
        if (layout.Checksums) {
            occupied.emplace(ChecksumKey("metadata.json"), "export metadata");
        }
        if (layout.IsS3) {
            occupied.emplace(ExportCompleteFileName, "export metadata");
        }
    }

    const auto conflict = [&](const TString& path) -> const TString* {
        // An empty reserved path denotes a leaf owning the whole bucket.
        // Directories reserve only their files, even at the bucket root.
        if (path.empty()) {
            return occupied.empty() ? nullptr : &occupied.begin()->second;
        }
        if (const auto* owner = occupied.FindPtr(TString())) {
            return owner;
        }
        for (TStringBuf parent = path; parent; parent.RNextTok('/')) {
            if (const auto* owner = occupied.FindPtr(TString(parent))) {
                return owner;
            }
        }
        const TString childPrefix = path + '/';
        const auto it = occupied.lower_bound(childPrefix);
        return it != occupied.end() && it->first.StartsWith(childPrefix) ? &it->second : nullptr;
    };
    for (const auto& item : items) {
        // The S3 client drops empty URI segments when serializing the object key.
        const TString prefix = layout.IsS3 ? NormalizeItemPath(item.Prefix) : item.Prefix;
        if (prefix.empty() && (!layout.IsS3 || layout.WriteSchemaMapping)) {
            error = TStringBuilder() << "Destination for " << item.SourcePath << " resolves to the backup root";
            return false;
        }
        const auto reserve = [&](const TString& path) {
            if (const auto* owner = conflict(path)) {
                error = TStringBuilder() << "Export destination for " << item.SourcePath
                    << " conflicts with " << *owner << " at " << (path.empty() ? "/" : path);
                return false;
            }
            occupied.emplace(path, item.SourcePath);
            return true;
        };
        if (item.Directory) {
            for (const auto& file : GetExportMetadataFiles(layout.Permissions)) {
                const TString path = prefix.empty() ? TString(file.Name) : prefix + '/' + file.Name;
                if (!reserve(ExportFileName(path, layout.Encrypted)) || (layout.Checksums && !reserve(ChecksumKey(path)))) {
                    return false;
                }
            }
        } else if (!reserve(prefix)) {
            return false;
        }
    }
    return true;
}

} // namespace NKikimr::NBackup
