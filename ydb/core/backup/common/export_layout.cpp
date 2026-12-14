#include "export_layout.h"

#include "checksum.h"
#include "metadata.h"

#include <util/generic/algorithm.h>
#include <util/generic/map.h>
#include <util/generic/set.h>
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

bool ResolveExportPrefixes(TVector<TExportObjectPrefix>& items, const TExportLayout& layout, TString& error) {
    TSet<TString> topLevelNames;
    for (const auto& item : items) {
        topLevelNames.emplace(TStringBuf(item.Prefix).Before('/'));
    }
    TString fallback = ".ydb-objects";
    while (topLevelNames.contains(fallback)) {
        fallback += '_';
    }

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
        for (TStringBuf parent = path; parent; parent.RNextTok('/')) {
            if (const auto* owner = occupied.FindPtr(TString(parent))) {
                return owner;
            }
        }
        const TString childPrefix = path + '/';
        const auto it = occupied.lower_bound(childPrefix);
        return it != occupied.end() && it->first.StartsWith(childPrefix) ? &it->second : nullptr;
    };
    const auto metadataFiles = GetExportMetadataFiles(layout.Permissions);
    const auto objectPaths = [&](const TExportObjectPrefix& item) {
        TVector<TString> paths;
        // The S3 client drops empty URI segments when serializing the object key.
        const TString prefix = layout.IsS3 ? NormalizeItemPath(item.Prefix) : item.Prefix;
        if (item.Directory) {
            for (const auto& file : metadataFiles) {
                const TString path = TStringBuilder() << prefix << '/' << file.Name;
                paths.push_back(ExportFileName(path, layout.Encrypted));
                if (layout.Checksums) {
                    paths.push_back(ChecksumKey(path));
                }
            }
        } else {
            paths.push_back(prefix);
        }
        return paths;
    };

    // Reserve user-supplied destinations first. Resolve ties by source path,
    // independently of the order in which the scheme cache returned children.
    TVector<TExportObjectPrefix*> order;
    order.reserve(items.size());
    for (auto& item : items) {
        order.push_back(&item);
    }
    Sort(order, [](const auto* lhs, const auto* rhs) {
        return lhs->Explicit != rhs->Explicit ? lhs->Explicit : lhs->SourcePath < rhs->SourcePath;
    });

    size_t fallbackId = 0;
    for (auto* object : order) {
        auto& item = *object;
        auto paths = objectPaths(item);
        const TString* owner = nullptr;
        const TString* conflictingPath = nullptr;
        for (const auto& path : paths) {
            if ((owner = conflict(path))) {
                conflictingPath = &path;
                break;
            }
        }
        if (owner || item.Prefix.empty()) {
            if (item.Explicit || !layout.WriteSchemaMapping) {
                error = TStringBuilder() << "Export destination for " << item.SourcePath
                    << " conflicts with " << (owner ? *owner : TString("the backup root"));
                if (conflictingPath) {
                    error += TStringBuilder() << " at " << *conflictingPath;
                }
                return false;
            }
            item.Prefix = TStringBuilder() << fallback << '/' << ++fallbackId;
            paths = objectPaths(item);
        }
        for (auto& path : paths) {
            occupied.emplace(std::move(path), item.SourcePath);
        }
    }
    return true;
}

} // namespace NKikimr::NBackup
