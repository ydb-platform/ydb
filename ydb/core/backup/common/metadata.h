#pragma once
#include "encryption.h"
#include "table_checksum.h"

#include <ydb/core/base/row_version.h>

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/string.h>

namespace Ydb::Export {
    class ExportToS3Settings;
}

namespace NKikimr::NBackup {

using TVirtualTimestamp = TRowVersion;

TString SerializeTableChecksumFile(const TTableChecksum& checksum);
TTableChecksum ParseTableChecksumFile(const TString& content);

enum class EStorageType {
    YT,
    S3,
};

struct TLogMetadata : TSimpleRefCount<TLogMetadata> {
    using TPtr = TIntrusivePtr<TLogMetadata>;

    const TVirtualTimestamp StartVts;
    TString ConsistencyKey;
    EStorageType StorageType;
    TString StoragePath;
};

struct TFullBackupMetadata : TSimpleRefCount<TFullBackupMetadata> {
    using TPtr = TIntrusivePtr<TFullBackupMetadata>;

    const TVirtualTimestamp SnapshotVts;
    TString ConsistencyKey;
    TLogMetadata::TPtr FollowingLog;
    EStorageType StorageType;
    TString StoragePath;
};

struct TChangefeedMetadata {
    TString ExportPrefix;
    TString Name;
};

// One changefeed instance: a recreated feed keeps its name but not its creation version.
struct TAsyncReplicationFeedMetadata {
    TString Name;
    ui64 CreateStep = 0;
    ui64 CreateTxId = 0;
};

using TAsyncReplicationFeeds = std::optional<std::vector<TAsyncReplicationFeedMetadata>>;

struct TIndexMetadata {
    TString ExportPrefix;
    TString ImplTablePrefix;
    TAsyncReplicationFeeds AsyncReplicationFeeds = std::nullopt;
    TMaybe<TEncryptionIV> IV = Nothing();
};

struct TRateLimiterResourceMetadata {
    TString ExportPrefix;
    TString ResourcePath;
};

struct TSemaphoreMetadata {
    TString ExportPrefix;
    TString Name;
};

struct TDirectoryMetadata {
    TMap<TString, TString> UserAttributes;
};

class TMetadata {
public:
    TMetadata() = default;
    TMetadata(TVector<TFullBackupMetadata::TPtr>&& fullBackups, TVector<TLogMetadata::TPtr>&& logs);

    void AddFullBackup(TFullBackupMetadata::TPtr fullBackup);
    void AddLog(TLogMetadata::TPtr log);
    void SetConsistencyKey(const TString& key);
    void SetVersion(ui64 version);
    bool HasVersion() const;
    ui64 GetVersion() const;

    void SetSourceDatabase(const TString& database);
    const TString& GetSourceDatabase() const;

    void SetDirectory(TDirectoryMetadata directory);
    bool IsDirectory() const;
    const TDirectoryMetadata& GetDirectory() const;

    void AddChangefeed(const TChangefeedMetadata& changefeed);
    const std::optional<std::vector<TChangefeedMetadata>>& GetChangefeeds() const;

    void MarkAsyncReplicationFeedsKnown();
    void AddAsyncReplicationFeed(const TAsyncReplicationFeedMetadata& feed);
    const TAsyncReplicationFeeds& GetAsyncReplicationFeeds() const;

    void AddIndex(const TIndexMetadata& index);
    const std::optional<std::vector<TIndexMetadata>>& GetIndexes() const;

    void SetRateLimiterResources(std::vector<TRateLimiterResourceMetadata> resources);
    const std::optional<std::vector<TRateLimiterResourceMetadata>>& GetRateLimiterResources() const;

    void SetSemaphores(std::vector<TSemaphoreMetadata> semaphores);
    const std::optional<std::vector<TSemaphoreMetadata>>& GetSemaphores() const;

    void SetEnablePermissions(bool enablePermissions = true);
    bool HasEnablePermissions() const;
    bool GetEnablePermissions() const;

    void SetTableChecksum(const TTableChecksum& checksum);
    const std::optional<TTableChecksum>& GetTableChecksum() const;
    const TString& GetTableChecksumParseError() const;
    void SetTableChecksumEnabled(bool enabled);
    bool IsTableChecksumEnabled() const;

    TString Serialize() const;
    static TMetadata Deserialize(const TString& metadata);
    static TString WithTableChecksum(const TString& metadata, const TTableChecksum& checksum);

private:
    TString ConsistencyKey;
    TMap<TVirtualTimestamp, TFullBackupMetadata::TPtr> FullBackups;
    TMap<TVirtualTimestamp, TLogMetadata::TPtr> Logs;
    TMaybeFail<ui64> Version;
    TString SourceDatabase;
    std::optional<TDirectoryMetadata> Directory;

    // Changefeeds:
    // Undefined (previous versions): we don't know if we see the export with changefeeds or without them, so list suitable S3 files to find out all changefeeds
    // []: The export has no changefeeds
    // [...]: The export must have all changefeeds listed here
    std::optional<std::vector<TChangefeedMetadata>> Changefeeds;
    TAsyncReplicationFeeds AsyncReplicationFeeds;

    // Indexes:
    // Undefined (previous versions): we don't know if we see the export with _materialized_ indexes or without them, so list suitable S3 files to find out all materialized indexes
    // []: The export has no materialized indexes
    // [...]: The export must have all materialized indexes listed here
    std::optional<std::vector<TIndexMetadata>> Indexes;

    // When present, this is the complete resource list, including an explicitly empty set.
    // Files not listed here may remain from an earlier export attempt and must be ignored.
    // The zero-based list position is the resource file's IV shard number.
    std::optional<std::vector<TRateLimiterResourceMetadata>> RateLimiterResources;

    // Authoritative list, including an explicitly empty set. The zero-based list
    // position is the semaphore file's IV shard number; unlisted files are ignored.
    std::optional<std::vector<TSemaphoreMetadata>> Semaphores;

    // EnablePermissions:
    // Undefined (previous versions): we don't know if we see the export with permissions or without them, so check S3 for the permissions file existence
    // 0: The export has no permissions
    // 1: The export must have permissions file
    std::optional<bool> EnablePermissions;
    std::optional<TTableChecksum> TableChecksum;
    TString TableChecksumParseError;
    bool TableChecksumEnabled = false;
};

TString NormalizeItemPath(const TString& path);
TString NormalizeItemPrefix(TString prefix);
TString NormalizeExportPrefix(TString prefix);
// Normalizes a user-given object prefix as export item prefixes are; false with an error if unsafe.
bool TryNormalizeObjectPrefix(const TString& prefix, TString& normalized, TString& error);

class TSchemaMapping {
public:
    struct TItem {
        TString ExportPrefix;
        TString ObjectPath;
        TMaybe<NBackup::TEncryptionIV> IV;
        TMap<TString, TEncryptionIV> IndexIVs = {};
        TMap<TString, TString> IndexExportPrefixes = {};
    };

    TSchemaMapping() = default;

    TString Serialize() const;
    bool Deserialize(const TString& jsonContent, TString& error);

public:
    std::vector<TItem> Items;
};

inline constexpr TStringBuf ExportCompleteFileName = "export_complete.json";

TString GetExportCompletionPrefix(const Ydb::Export::ExportToS3Settings& settings);

} // namespace NKikimr::NBackup
