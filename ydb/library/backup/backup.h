#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>
#include <util/folder/path.h>
#include <util/stream/str.h>
#include <util/system/file.h>

#include <utility>

class TRegExMatch;

namespace NYdb {

inline namespace Dev {
class TDriver;
class TParams;
class TResultSetParser;
class TValue;

namespace NTable {
    class TTableDescription;
}
}

namespace NBackup {

class TYdbErrorException : public yexception {
public:
    TStatus Status;

    TYdbErrorException(const TStatus& status)
        : Status(status) {}

    void LogToStderr() const;
};

enum class EExclusionPath {
    Full,
    Slashless,
    DotRelative,
};

void BackupFolder(
    const TDriver& driver,
    const TString& database,
    const TString& relDbPath,
    TFsPath folderPath,
    const TVector<TRegExMatch>& exclusionPatterns,
    bool schemaOnly,
    bool useConsistentCopyTable,
    bool avoidCopy = false,
    bool savePartialResult = false,
    bool preservePoolKinds = false,
    bool ordered = false,
    EExclusionPath exclusionPath = EExclusionPath::Full);

void BackupCluster(const TDriver& driver, TFsPath folderPath);
void BackupDatabase(const TDriver& driver, const TString& database, TFsPath folderPath);

// Enables primary-key-ordered reads of column tables. Older servers reject this pragma.
inline constexpr const char* OlapSortedReadPragmaSql =
    "PRAGMA kikimr.OptEnableOlapSortedRead = \"true\";\n";

// True when query issues mean the server does not know PRAGMA kikimr.OptEnableOlapSortedRead.
bool IsUnknownOlapSortedReadPragma(TStringBuf issues);

// For unit-tests only
TMaybe<TValue> ProcessResultSet(
    TStringStream& ss,
    TResultSetParser& resultSetParser,
    TFile* dataFile = nullptr,
    const NTable::TTableDescription* desc = nullptr);

// For unit-tests only
// The query that reads a column table in primary key order. With lastWrittenPK set, the query returns only the rows
// strictly after that key; a saved key with NULL cells is handled too (NULL sorts first, as in ORDER BY).
std::pair<TString, TParams> BuildSelectQueryAndParams(
    const NTable::TTableDescription& desc,
    const TString& fullTablePath,
    TMaybe<TValue> lastWrittenPK,
    bool enableOlapSortedRead = false);

} // NBackup
} // NYdb
