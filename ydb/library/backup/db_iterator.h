#pragma once

#include <ydb/public/lib/ydb_cli/common/sys.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <util/folder/path.h>
#include <util/generic/deque.h>

namespace NYdb {

////////////////////////////////////////////////////////////////////////////////
// Traverse a directory in a database in DepthFirst order
////////////////////////////////////////////////////////////////////////////////

struct TSchemeEntryWithPath {
    NScheme::TSchemeEntry Entry;
    // Path relative to TraverseRoot
    TString RelParentPath;

    bool IsListed;

    TSchemeEntryWithPath(const NScheme::TSchemeEntry& entry, const TString& relParentPath, bool isListed)
      : Entry(entry)
      , RelParentPath(relParentPath)
      , IsListed(isListed)
    {}
};

enum class ETraverseType {
    Preordering,
    Postordering,
};

template<ETraverseType Ordering>
class TDbIterator {
private:
    NScheme::TSchemeClient Client;

    TString TraverseRoot;
    TString ExclusionRoot;
    TDeque<TSchemeEntryWithPath> NextNodes;

    static const TVector<NScheme::ESchemeEntryType>& SupportedEntryTypes() {
        static const TVector<NScheme::ESchemeEntryType> values = {
            NScheme::ESchemeEntryType::Table,
            NScheme::ESchemeEntryType::ColumnTable,
            NScheme::ESchemeEntryType::View,
            NScheme::ESchemeEntryType::Topic,
            NScheme::ESchemeEntryType::CoordinationNode,
            NScheme::ESchemeEntryType::Replication,
            NScheme::ESchemeEntryType::StreamingQuery,
            NScheme::ESchemeEntryType::SysView,
            NScheme::ESchemeEntryType::Transfer,
        };

        return values;
    }

public:
    TDbIterator(TDriver driver, const TString& fullPath)
      : TDbIterator(driver, fullPath, fullPath)
    {}

    TDbIterator(TDriver driver, const TString& fullPath, const TString& exclusionPath)
      : Client(driver)
    {
        NScheme::TListDirectoryResult listResult = Client.ListDirectory(fullPath).GetValueSync();
        Y_ENSURE(listResult.IsSuccess(), "Can't list directory, maybe it doesn't exist, dbPath# "
                << fullPath.Quote());

        if (IsIn(SupportedEntryTypes(), listResult.GetEntry().Type)) {
            const auto parent = [](const TString& source) {
                TPathSplitUnix path(source);
                path.pop_back();
                return path.Reconstruct();
            };
            TraverseRoot = parent(fullPath);
            ExclusionRoot = parent(exclusionPath);
            NextNodes.emplace_front(listResult.GetEntry(), "", true);
        } else {
            TraverseRoot = fullPath;
            ExclusionRoot = exclusionPath;
            for (const auto& x : listResult.GetChildren()) {
                NextNodes.emplace_front(x, "", false);
            }

            while (NextNodes && IsSkipped()) {
                NextNodes.pop_front();
            }

            switch (Ordering) {
            case ETraverseType::Preordering: {
                break;
            }
            case ETraverseType::Postordering: {
                while (NextNodes && IsDir() && !IsListed()) {
                    const TString& fullPath = GetFullPath();
                    NScheme::TListDirectoryResult childList = Client.ListDirectory(fullPath).GetValueSync();
                    Y_ENSURE(childList.IsSuccess(), "Can't list directory, maybe it doesn't exist, dbPath# "
                            << fullPath.Quote());
                    NextNodes.front().IsListed = true;

                    const auto& children = childList.GetChildren();
                    if (children.empty()) {
                        break;
                    }
                    const auto& currRelPath = GetRelPath();
                    for (const auto& x : children) {
                        NextNodes.emplace_front(x, currRelPath, false);
                    }

                    while (NextNodes && IsSkipped()) {
                        NextNodes.pop_front();
                    }
                }
                break;
            }
            default:
                Y_ABORT();
            }
        }
    }

    const NScheme::TSchemeEntry *GetCurrentNode() const {
        Y_ENSURE(NextNodes, "Empty TDbIterator dereference");
        return &NextNodes.front().Entry;
    }

    TString GetFullPath() const {
        return GetPathUnder(TraverseRoot);
    }

    TString GetExclusionPath() const {
        return GetPathUnder(ExclusionRoot);
    }

private:
    TString GetPathUnder(const TString& root) const {
        Y_ENSURE(NextNodes, "Empty TDbIterator dereference");
        TPathSplitUnix path(root);
        path.AppendComponent(NextNodes.front().RelParentPath);
        path.AppendComponent(NextNodes.front().Entry.Name);
        return path.Reconstruct();
    }

public:
    TString GetTraverseRoot() const {
        return TraverseRoot;
    }

    TString GetRelParentPath() const {
        Y_ENSURE(NextNodes, "Empty TDbIterator dereference");
        return NextNodes.front().RelParentPath;
    }

    TString GetRelPath() const {
        Y_ENSURE(NextNodes, "Empty TDbIterator dereference");
        TPathSplitUnix path(NextNodes.front().RelParentPath);
        path.AppendComponent(NextNodes.front().Entry.Name);
        return path.Reconstruct();
    }

    bool IsRowTable() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::Table;
    }

    bool IsColumnTable() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::ColumnTable;
    }

    bool IsTable() const {
        return IsRowTable() || IsColumnTable();
    }

    bool IsView() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::View;
    }

    bool IsTopic() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::Topic;
    }

    bool IsCoordinationNode() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::CoordinationNode;
    }

    bool IsDir() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::Directory;
    }

    bool IsInternalDir() const {
        return NConsoleClient::IsInternalDir(*GetCurrentNode());
    }

    bool IsReplication() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::Replication;
    }

    bool IsExternalDataSource() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::ExternalDataSource;
    }

    bool IsExternalTable() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::ExternalTable;
    }

    bool IsStreamingQuery() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::StreamingQuery;
    }

    bool IsSystemView() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::SysView;
    }

    bool IsTransfer() const {
        return GetCurrentNode()->Type == NScheme::ESchemeEntryType::Transfer;
    }

    bool IsListed() const {
        return NextNodes.front().IsListed;
    }

    explicit operator bool() const {
        return bool{NextNodes};
    }

    bool IsMaterializedSysDir() {
        const auto& entry = *GetCurrentNode();
        if (IsDir() && entry.Name == ".sys") {
            // TODO(n00bcracker): drop this check after removing EnableRealSystemViewPaths flag
            const TString& fullPath = GetFullPath();
            NScheme::TListDirectoryResult listResult = Client.ListDirectory(GetFullPath()).GetValueSync();
            Y_ENSURE(listResult.IsSuccess(), "Can't list '.sys' directory, maybe it doesn't exist, dbPath# "
                << fullPath.Quote());

            for (const auto& child : listResult.GetChildren()) {
                if (child.Type == NScheme::ESchemeEntryType::SysView) {
                    return true;
                }
            }
        }

        return false;
    }

    bool IsSkipped() {
        return IsInternalDir() && !IsMaterializedSysDir();
    }

    void Next() {
        switch (Ordering) {
            case ETraverseType::Preordering: {
                if (IsDir()) {
                    NScheme::TListDirectoryResult listResult = Client.ListDirectory(GetFullPath()).GetValueSync();
                    Y_ENSURE(listResult.IsSuccess(), "Can't list directory, maybe it doesn't exist, dbPath# "
                            << GetFullPath().Quote());

                    for (const auto& x : listResult.GetChildren()) {
                        NextNodes.emplace_back(x, GetRelPath(), false);
                    }
                }
                NextNodes.pop_front();

                while (NextNodes && IsSkipped()) {
                    NextNodes.pop_front();
                }
                break;
            }
            case ETraverseType::Postordering: {
                if (!IsDir() || IsListed()) {
                    NextNodes.pop_front();
                }
                while (NextNodes && IsSkipped()) {
                    NextNodes.pop_front();
                }
                if (!NextNodes) {
                    return;
                }

                while (IsDir() && !IsListed()) {
                    const TString& fullPath = GetFullPath();
                    NScheme::TListDirectoryResult listResult = Client.ListDirectory(fullPath).GetValueSync();
                    Y_ENSURE(listResult.IsSuccess(), "Can't list directory, maybe it doesn't exist, dbPath# "
                            << fullPath.Quote());
                    const auto& currRelPath = GetRelPath();
                    NextNodes.front().IsListed = true;
                    for (const auto& x : listResult.GetChildren()) {
                        NextNodes.emplace_front(x, currRelPath, false);
                    }

                    while (NextNodes && IsSkipped()) {
                        NextNodes.pop_front();
                    }
                }
                break;
            }
            default:
                Y_ABORT();
        }
    }
};

}
