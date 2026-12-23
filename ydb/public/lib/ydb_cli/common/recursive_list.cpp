#include "recursive_list.h"
#include "sys.h"

#include <util/string/builder.h>
#include <util/string/join.h>

namespace NYdb::NConsoleClient {

using namespace NScheme;

namespace {

    TSchemeEntry ReplaceNameWithPath(const TSchemeEntry& entry, const TString& path) {
        TSchemeEntry result(entry);
        result.Name = path;
        return result;
    }

    bool IsContainer(ESchemeEntryType type) {
        return type == ESchemeEntryType::Directory || type == ESchemeEntryType::SubDomain
            || type == ESchemeEntryType::ColumnStore || type == ESchemeEntryType::BackupCollection;
    }

    enum class EVisit { IncludeRoot, SkipRoot, Child };

    TStatus RecursiveList(TVector<TSchemeEntry>& dst, TSchemeClient& client,
            const TString& path, const TRecursiveListSettings& settings, EVisit visit)
    {
        auto list = client.ListDirectory(path, settings.ListDirectorySettings_).ExtractValueSync();
        if (!list.IsSuccess()) {
            return list;
        }

        const auto& self = list.GetEntry();
        // A directory may have been replaced by a database since its parent was listed.
        if (visit == EVisit::Child && !settings.DescendIntoSubdomains_ && self.Type == ESchemeEntryType::SubDomain) {
            return TStatus(EStatus::SCHEME_ERROR, {NIssue::TIssue(TStringBuilder()
                << "Database '" << path << "' appeared during traversal. Refusing to cross the database boundary.")});
        }
        if (visit == EVisit::IncludeRoot && settings.Filter_(self)) {
            dst.push_back(ReplaceNameWithPath(self, path));
        }

        // A table's private children (e.g. indexes) are not separate scheme objects.
        if (settings.SkipMode_ == ERecursiveListSkipMode::Virtual && !IsContainer(self.Type)) {
            return list;
        }

        for (const auto& child : list.GetChildren()) {
            if (settings.SkipMode_ == ERecursiveListSkipMode::Virtual
                && (child.Type == ESchemeEntryType::SysView
                    || (child.Type == ESchemeEntryType::Directory && child.Name == SYSVIEWS_DIR_NAME)))
            {
                continue;
            }
            if ((settings.SkipMode_ == ERecursiveListSkipMode::Internal && IsInternalObject(child))
                || (settings.SkipMode_ == ERecursiveListSkipMode::System && IsSystemObject(child)))
            {
                continue;
            }

            if (settings.SkipOldSecrets_ && TStringBuf(path).RAfter('/') == METADATA_DIR_NAME
                && child.Name == OLD_SECRETS_DIR_NAME && child.Type == ESchemeEntryType::Directory) {
                continue;
            }

            if (settings.Filter_(child)) {
                dst.push_back(ReplaceNameWithPath(child, Join('/', path, child.Name)));
            }

            if (!IsContainer(child.Type)
                || (child.Type == ESchemeEntryType::SubDomain && !settings.DescendIntoSubdomains_)
            ) {
                continue;
            }

            auto status = RecursiveList(dst, client, Join('/', path, child.Name), settings, EVisit::Child);
            if (!status.IsSuccess()) {
                return status;
            }
        }

        return list;
    }

} // anonymous

TRecursiveListResult RecursiveList(TSchemeClient& client, const TString& path,
        const TRecursiveListSettings& settings, bool addSelf)
{
    TVector<TSchemeEntry> entries;
    auto status = RecursiveList(entries, client, path, settings, addSelf ? EVisit::IncludeRoot : EVisit::SkipRoot);
    return {entries, status};
}

}
