#include "metadata.h"

#include <ydb/core/base/path.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/json_reader.h>

#include <util/generic/yexception.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/split.h>

namespace NKikimr::NBackup {

namespace {

NJson::TJsonArray SerializeAsyncReplicationFeeds(const std::vector<TAsyncReplicationFeedMetadata>& feeds) {
    NJson::TJsonArray out;
    for (const auto& feed : feeds) {
        NJson::TJsonMap feedMap;
        feedMap["name"] = feed.Name;
        NJson::TJsonArray createdAt;
        createdAt.AppendValue(feed.CreateStep);
        createdAt.AppendValue(feed.CreateTxId);
        feedMap["created_at"] = std::move(createdAt);
        out.AppendValue(std::move(feedMap));
    }
    return out;
}

// Safe accessors: a malformed value must throw rather than read as known-and-empty.
std::vector<TAsyncReplicationFeedMetadata> DeserializeAsyncReplicationFeeds(const NJson::TJsonValue& json) {
    std::vector<TAsyncReplicationFeedMetadata> out;
    for (const auto& feed : json.GetArraySafe()) {
        const auto& createdAt = feed["created_at"].GetArraySafe();
        Y_ENSURE(createdAt.size() == 2, "async_replication_feeds: created_at must be [step, tx_id]");
        out.push_back({
            .Name = feed["name"].GetStringSafe(),
            .CreateStep = createdAt[0].GetUIntegerSafe(),
            .CreateTxId = createdAt[1].GetUIntegerSafe(),
        });
    }
    return out;
}

    NJson::TJsonValue SerializeTableChecksum(const TTableChecksum& checksum) {
        NJson::TJsonMap result;
        result["version"] = TTableChecksum::Version;
        if (checksum.Error) {
            result["error"]["code"] = checksum.Error->Code;
            result["error"]["message"] = checksum.Error->Message;
        } else {
            Y_ENSURE(!checksum.Algorithm.empty(), "table checksum algorithm is empty");
            result["algorithm"] = checksum.Algorithm;
            result["count"] = ToString(checksum.Count);
            result["hash"] = checksum.Hash;
        }
        return result;
    }

    ui64 ReadTableChecksumVersion(const NJson::TJsonValue& value) {
        Y_ENSURE(value.IsMap(), "table_checksum must be an object");
        const auto& version = value["version"];
        Y_ENSURE(version.IsUInteger(), "table_checksum.version must be an unsigned integer");
        return version.GetUIntegerSafe();
    }

    TTableChecksum ParseTableChecksumPayload(const NJson::TJsonValue& value) {
        if (value.Has("error")) {
            Y_ENSURE(
                !value.Has("count") && !value.Has("hash"),
                "table_checksum cannot contain both a value and an error");
            const auto& error = value["error"];
            Y_ENSURE(
                error.IsMap() && error["code"].IsString() && error["message"].IsString(),
                "table_checksum.error must contain code and message strings");
            Y_ENSURE(
                !error["code"].GetStringSafe().empty() && !error["message"].GetStringSafe().empty(),
                "table_checksum.error code and message must not be empty");
            return TTableChecksum{
                .Error = TTableChecksum::TError{
                    .Code = error["code"].GetStringSafe(),
                    .Message = error["message"].GetStringSafe(),
                },
            };
        }
        const auto& algorithm = value["algorithm"];
        Y_ENSURE(
            algorithm.IsString() && !algorithm.GetStringSafe().empty(),
            "table_checksum.algorithm must be a nonempty string");
        const auto& countText = value["count"];
        Y_ENSURE(countText.IsString(), "table_checksum.count must be a decimal string");
        const auto& text = countText.GetStringSafe();
        Y_ENSURE(!text.empty(), "empty table_checksum.count");
        for (const char c : text) {
            Y_ENSURE(c >= '0' && c <= '9', "invalid table_checksum.count");
        }
        ui64 count;
        Y_ENSURE(TryFromString(text, count), "table_checksum.count is out of range");
        const auto& hash = value["hash"];
        Y_ENSURE(hash.IsString(), "table_checksum.hash must be a hexadecimal string");
        const auto& hashText = hash.GetStringSafe();
        Y_ENSURE(!hashText.empty() && hashText.size() % 2 == 0, "invalid table checksum hash length");
        for (const char c : hashText) {
            Y_ENSURE(IsAsciiHex(c), "invalid table checksum hash text");
        }
        return TTableChecksum{
            .Count = count,
            .Hash = to_upper(hashText),
            .Algorithm = algorithm.GetStringSafe(),
        };
    }

} // namespace

TString SerializeTableChecksumFile(const TTableChecksum& checksum) {
    const auto json = SerializeTableChecksum(checksum);
    return NJson::WriteJson(&json, false);
}

TTableChecksum ParseTableChecksumFile(const TString& content) {
    NJson::TJsonValue json;
    Y_ENSURE(NJson::ReadJsonTree(content, &json), "invalid table checksum JSON");
    const ui64 version = ReadTableChecksumVersion(json);
    Y_ENSURE(version == TTableChecksum::Version, "unsupported table checksum version " << version);
    auto checksum = ParseTableChecksumPayload(json);
    Y_ENSURE(!checksum.Error, "exported checksum unavailable: " << checksum.ToString());
    return checksum;
}

TString TTableChecksum::ToString() const {
    if (Error) {
        return TStringBuilder() << Error->Code << ": " << Error->Message;
    }
    return TStringBuilder()
        << "algorithm=" << Algorithm
        << ", count=" << Count
        << ", hash=" << Hash;
}

void TMetadata::SetTableChecksum(const TTableChecksum& checksum) {
    TableChecksum = checksum;
}

void TMetadata::SetTableChecksumEnabled(bool enabled) {
    TableChecksumEnabled = enabled;
}

bool TMetadata::IsTableChecksumEnabled() const {
    return TableChecksumEnabled;
}

const std::optional<TTableChecksum>& TMetadata::GetTableChecksum() const {
    return TableChecksum;
}

const TString& TMetadata::GetTableChecksumParseError() const {
    return TableChecksumParseError;
}

TString TMetadata::WithTableChecksum(const TString& metadata, const TTableChecksum& checksum) {
    NJson::TJsonValue json;
    Y_ENSURE(NJson::ReadJsonTree(metadata, &json) && json.IsMap(), "invalid table metadata");
    json["table_checksum"] = SerializeTableChecksum(checksum);
    return NJson::WriteJson(&json, false);
}

void TMetadata::AddFullBackup(TFullBackupMetadata::TPtr fb) {
    FullBackups.emplace(fb->SnapshotVts, fb);
}

void TMetadata::SetVersion(ui64 version) {
    Version = version;
}

bool TMetadata::HasVersion() const {
    return Version.Defined();
}

ui64 TMetadata::GetVersion() const {
    return *Version;
}

void TMetadata::SetSourceDatabase(const TString& database) {
    SourceDatabase = database;
}

const TString& TMetadata::GetSourceDatabase() const {
    return SourceDatabase;
}

void TMetadata::SetDirectory(TDirectoryMetadata directory) {
    Directory = std::move(directory);
}

bool TMetadata::IsDirectory() const {
    return Directory.has_value();
}

const TDirectoryMetadata& TMetadata::GetDirectory() const {
    return Directory.value();
}

void TMetadata::AddChangefeed(const TChangefeedMetadata& changefeed) {
    if (!Changefeeds) {
        Changefeeds.emplace();
    }
    Changefeeds->push_back(changefeed);
}

void TMetadata::MarkAsyncReplicationFeedsKnown() {
    if (!AsyncReplicationFeeds) {
        AsyncReplicationFeeds.emplace();
    }
}

void TMetadata::AddAsyncReplicationFeed(const TAsyncReplicationFeedMetadata& feed) {
    MarkAsyncReplicationFeedsKnown();
    AsyncReplicationFeeds->push_back(feed);
}

const TAsyncReplicationFeeds& TMetadata::GetAsyncReplicationFeeds() const {
    return AsyncReplicationFeeds;
}

const std::optional<std::vector<TChangefeedMetadata>>& TMetadata::GetChangefeeds() const {
    return Changefeeds;
}

void TMetadata::AddIndex(const TIndexMetadata& index) {
    if (!Indexes) {
        Indexes.emplace();
    }
    Indexes->push_back(index);
}

const std::optional<std::vector<TIndexMetadata>>& TMetadata::GetIndexes() const {
    return Indexes;
}

void TMetadata::SetRateLimiterResources(std::vector<TRateLimiterResourceMetadata> resources) {
    RateLimiterResources = std::move(resources);
}

const std::optional<std::vector<TRateLimiterResourceMetadata>>& TMetadata::GetRateLimiterResources() const {
    return RateLimiterResources;
}

void TMetadata::SetSemaphores(std::vector<TSemaphoreMetadata> semaphores) {
    Semaphores = std::move(semaphores);
}

const std::optional<std::vector<TSemaphoreMetadata>>& TMetadata::GetSemaphores() const {
    return Semaphores;
}

void TMetadata::SetEnablePermissions(bool enablePermissions) {
    EnablePermissions = enablePermissions;
}

bool TMetadata::HasEnablePermissions() const {
    return EnablePermissions.has_value();
}

bool TMetadata::GetEnablePermissions() const {
    return *EnablePermissions;
}

TString TMetadata::Serialize() const {
    NJson::TJsonMap m;
    if (Version.Defined()) {
        m["version"] = *Version;
    }
    if (SourceDatabase) {
        m["source_database"] = SourceDatabase;
    }
    if (EnablePermissions) {
        m["permissions"] = static_cast<int>(*EnablePermissions);
    }
    if (IsDirectory()) {
        m["object_type"] = "directory";
        for (const auto& [key, value] : GetDirectory().UserAttributes) {
            m["user_attributes"][key] = value;
        }
        return NJson::WriteJson(&m, false);
    }

    NJson::TJsonArray fullBackups;
    for (const auto& [tp, b] : FullBackups) {
        NJson::TJsonMap backupMap;
        NJson::TJsonArray vts;
        vts.AppendValue(tp.Step);
        vts.AppendValue(tp.TxId);
        backupMap["snapshot_vts"] = std::move(vts);
        fullBackups.AppendValue(std::move(backupMap));
    }
    m["full_backups"] = fullBackups;

    NJson::TJsonArray changefeeds;
    if (Changefeeds) {
        for (const auto& changefeed : *Changefeeds) {
            NJson::TJsonMap changefeedMap;
            changefeedMap["prefix"] = changefeed.ExportPrefix;
            changefeedMap["name"] = changefeed.Name;
            changefeeds.AppendValue(std::move(changefeedMap));
        }
    }
    m["changefeeds"] = changefeeds;

    if (AsyncReplicationFeeds) {
        m["async_replication_feeds"] = SerializeAsyncReplicationFeeds(*AsyncReplicationFeeds);
    }

    NJson::TJsonArray indexes;
    if (Indexes) {
        for (const auto& index : *Indexes) {
            NJson::TJsonMap indexMap;
            indexMap["export_prefix"] = index.ExportPrefix;
            indexMap["impl_table_prefix"] = index.ImplTablePrefix;
            if (index.AsyncReplicationFeeds) {
                indexMap["async_replication_feeds"] = SerializeAsyncReplicationFeeds(*index.AsyncReplicationFeeds);
            }
            indexes.AppendValue(std::move(indexMap));
        }
    }
    m["indexes"] = indexes;

    if (RateLimiterResources) {
        NJson::TJsonArray resources;
        for (const auto& resource : *RateLimiterResources) {
            NJson::TJsonMap resourceMap;
            resourceMap["export_prefix"] = resource.ExportPrefix;
            resourceMap["resource_path"] = resource.ResourcePath;
            resources.AppendValue(std::move(resourceMap));
        }
        m["rate_limiter_resources"] = std::move(resources);
    }

    if (Semaphores) {
        NJson::TJsonArray semaphores;
        for (const auto& semaphore : *Semaphores) {
            NJson::TJsonMap semaphoreMap;
            semaphoreMap["export_prefix"] = semaphore.ExportPrefix;
            semaphoreMap["name"] = semaphore.Name;
            semaphores.AppendValue(std::move(semaphoreMap));
        }
        m["semaphores"] = std::move(semaphores);
    }

    if (TableChecksum) {
        m["table_checksum"] = SerializeTableChecksum(*TableChecksum);
    }
    if (TableChecksumEnabled) {
        m["table_checksum_enabled"] = true;
    }

    return NJson::WriteJson(&m, false);
}

TMetadata TMetadata::Deserialize(const TString& metadata) {
    NJson::TJsonValue json;
    const bool parsed = NJson::ReadJsonTree(metadata, &json);
    const auto& value = json["version"];

    TMetadata result;
    if (json.Has("object_type")) {
        Y_ENSURE(parsed, "Invalid backup object metadata JSON");
        Y_ENSURE(json["object_type"].GetStringSafe() == "directory", "Unsupported backup object type");
        auto& directory = result.Directory.emplace();
        if (json.Has("user_attributes")) {
            for (const auto& [key, attribute] : json["user_attributes"].GetMapSafe()) {
                directory.UserAttributes.emplace(key, attribute.GetStringSafe());
            }
        }
    }
    if (json.Has("source_database")) {
        result.SourceDatabase = json["source_database"].GetStringSafe();
    }
    if (json.Has("table_checksum")) {
        try {
            const auto& checksum = json["table_checksum"];
            const ui64 version = ReadTableChecksumVersion(checksum);
            if (version == TTableChecksum::Version) {
                result.TableChecksum = ParseTableChecksumPayload(checksum);
            } else {
                // Embedded metadata preserves an error for versions it cannot interpret
                result.TableChecksum = TTableChecksum{
                    .Error = TTableChecksum::TError{
                        .Code = "UNSUPPORTED_CHECKSUM_VERSION",
                        .Message = TStringBuilder()
                            << "unsupported table checksum version " << version,
                    },
                };
            }
        } catch (const yexception& e) {
            result.TableChecksumParseError = e.what();
        }
    }
    if (json.Has("table_checksum_enabled")) {
        const auto& enabled = json["table_checksum_enabled"];
        if (enabled.IsBoolean()) {
            result.TableChecksumEnabled = enabled.GetBooleanSafe();
        } else if (result.TableChecksumParseError.empty()) {
            result.TableChecksumParseError = "table_checksum_enabled must be a boolean";
        }
    }
    if (value.IsUInteger()) {
        result.Version = value.GetUIntegerSafe();
    }

    if (json.Has("permissions")) {
        const int val = json["permissions"].GetInteger();
        result.EnablePermissions = val != 0;
    }

    if (json.Has("changefeeds")) {
        // Changefeeds can be absent in older versions of metadata
        result.Changefeeds.emplace(); // explicitly say that the listing of changefeeds is throgh metadata
        const NJson::TJsonValue& changefeeds = json["changefeeds"];
        for (const NJson::TJsonValue& changefeed : changefeeds.GetArray()) {
            result.AddChangefeed({
                .ExportPrefix = changefeed["prefix"].GetString(),
                .Name = changefeed["name"].GetString(),
            });
        }
    }

    if (json.Has("async_replication_feeds")) {
        result.AsyncReplicationFeeds = DeserializeAsyncReplicationFeeds(json["async_replication_feeds"]);
    }

    if (json.Has("indexes")) {
        result.Indexes.emplace();
        const NJson::TJsonValue& indexes = json["indexes"];
        for (const NJson::TJsonValue& index : indexes.GetArray()) {
            result.AddIndex({
                .ExportPrefix = index["export_prefix"].GetString(),
                .ImplTablePrefix = index["impl_table_prefix"].GetString(),
                .AsyncReplicationFeeds = index.Has("async_replication_feeds")
                    ? DeserializeAsyncReplicationFeeds(index["async_replication_feeds"])
                    : TAsyncReplicationFeeds{},
            });
        }
    }

    if (json.Has("rate_limiter_resources")) {
        result.RateLimiterResources.emplace();
        for (const auto& resource : json["rate_limiter_resources"].GetArraySafe()) {
            result.RateLimiterResources->push_back({
                .ExportPrefix = resource["export_prefix"].GetStringSafe(),
                .ResourcePath = resource["resource_path"].GetStringSafe(),
            });
        }
    }

    if (json.Has("semaphores")) {
        result.Semaphores.emplace();
        for (const auto& semaphore : json["semaphores"].GetArraySafe()) {
            result.Semaphores->push_back({
                .ExportPrefix = semaphore["export_prefix"].GetStringSafe(),
                .Name = semaphore["name"].GetStringSafe(),
            });
        }
    }

    return result;
}

TString TSchemaMapping::Serialize() const {
    TString content;
    TStringOutput ss(content);
    NJson::TJsonWriter writer(&ss, false);

    writer.OpenMap();
    writer.WriteKey("exportedObjects");
    writer.OpenMap();
    for (const auto& item : Items) {
        writer.WriteKey(item.ObjectPath);
        writer.OpenMap();
        writer.Write("exportPrefix", item.ExportPrefix);
        if (item.IV) {
            writer.Write("iv", item.IV->GetHexString());
        }
        if (!item.IndexIVs.empty()) {
            writer.WriteKey("indexIVs");
            writer.OpenMap();
            for (const auto& [path, iv] : item.IndexIVs) {
                writer.Write(path, iv.GetHexString());
            }
            writer.CloseMap();
        }
        if (!item.IndexExportPrefixes.empty()) {
            writer.WriteKey("indexExportPrefixes");
            writer.OpenMap();
            for (const auto& [path, prefix] : item.IndexExportPrefixes) {
                writer.Write(path, prefix);
            }
            writer.CloseMap();
        }
        writer.CloseMap();
    }
    writer.CloseMap();
    writer.CloseMap();

    writer.Flush();
    ss.Flush();
    return content;
}

bool TSchemaMapping::Deserialize(const TString& jsonContent, TString& error) {
    NJson::TJsonValue json;
    if (!NJson::ReadJsonTree(jsonContent, &json)) {
        error = "Failed to parse schema mapping json";
        return false;
    }
    const NJson::TJsonValue& mapping = json["exportedObjects"];
    if (!mapping.IsMap()) {
        error = "No mapping in mapping json";
        return false;
    }

    const auto& objects = mapping.GetMap();
    const bool encrypted = !objects.empty() && objects.begin()->second.Has("iv");
    const auto parseIV = [&](const NJson::TJsonValue& value, TEncryptionIV& result) {
        if (!value.IsString()) {
            error = "IV in schema mapping json is not a string";
            return false;
        }
        try {
            result = TEncryptionIV::FromHexString(value.GetString());
            if (result.Size() == TEncryptionIV::SIZE) {
                return true;
            }
            error = "Invalid IV size in schema mapping json";
        } catch (const std::exception& e) {
            error = TStringBuilder() << "Invalid IV in schema mapping json: " << e.what();
        }
        return false;
    };
    for (const auto& [exportObject, info] : objects) {
        const NJson::TJsonValue& exportPrefix = info["exportPrefix"];
        if (!exportPrefix.IsString()) {
            error = "Incorrect exportPrefix";
            return false;
        }
        if (info.Has("iv") != encrypted) {
            error = "Inconsistent encryption settings in schema mapping json";
            return false;
        }
        TItem& item = Items.emplace_back();
        item.ExportPrefix = exportPrefix.GetString();
        item.ObjectPath = exportObject;
        if (encrypted && !parseIV(info["iv"], item.IV.ConstructInPlace())) {
            return false;
        }
        if (info.Has("indexIVs")) {
            const auto& indexIVs = info["indexIVs"];
            if (!encrypted || !indexIVs.IsMap()) {
                error = "Incorrect indexIVs in schema mapping json";
                return false;
            }
            for (const auto& [path, indexIV] : indexIVs.GetMap()) {
                TEncryptionIV parsedIV;
                if (!parseIV(indexIV, parsedIV)) {
                    return false;
                }
                item.IndexIVs.emplace(path, std::move(parsedIV));
            }
        }
        if (info.Has("indexExportPrefixes")) {
            const auto& prefixes = info["indexExportPrefixes"];
            if (!encrypted || !prefixes.IsMap()) {
                error = "Incorrect indexExportPrefixes in schema mapping json";
                return false;
            }
            for (const auto& [path, prefix] : prefixes.GetMap()) {
                // Encrypted implementation tables are stored in numbered subdirectories.
                if (!prefix.IsString() || prefix.GetString().empty() || prefix.GetString().find_first_not_of("0123456789") != TString::npos) {
                    error = "Invalid index export prefix in schema mapping json";
                    return false;
                }
                item.IndexExportPrefixes.emplace(path, prefix.GetString());
            }
        }
    }
    return true;
}

TString NormalizeItemPath(const TString& path) {
    TString result = CanonizePath(path);
    if (result.size() > 1 && result.front() == '/') {
        result.erase(0, 1);
    }
    return result;
}

TString NormalizeItemPrefix(TString prefix) {
    // Cut slshes from the beginning and from the end
    size_t toCut = 0;
    while (toCut < prefix.size() && prefix[toCut] == '/') {
        ++toCut;
    }
    if (toCut) {
        prefix.erase(0, toCut);
    }

    while (prefix && prefix.back() == '/') {
        prefix.pop_back();
    }
    return prefix;
}

bool TryNormalizeObjectPrefix(const TString& prefix, TString& normalized, TString& error) {
    // Leaves room in S3's 1024-byte keys for the generated <id>/attempt-<n>/<target>/<file> suffix.
    static constexpr size_t MaxPrefixSize = 512;
    if (prefix.size() > MaxPrefixSize) {
        error = TStringBuilder() << "is longer than " << MaxPrefixSize << " bytes";
        return false;
    }
    for (const char c : prefix) {
        if (static_cast<unsigned char>(c) < 0x20 || c == 0x7f) {
            error = "contains a control character";
            return false;
        }
    }
    for (const auto& segment : StringSplitter(prefix).Split('/')) {
        if (segment.Token() == "." || segment.Token() == "..") {
            error = "contains a '.' or '..' segment";
            return false;
        }
    }
    TString result = NormalizeItemPrefix(NormalizeItemPath(prefix));
    if (prefix && !result) {
        error = "has no path segments";
        return false;
    }
    normalized = std::move(result);
    return true;
}

TString NormalizeExportPrefix(TString prefix) {
    while (prefix && prefix.back() == '/') {
        prefix.pop_back();
    }
    return prefix;
}

TString GetExportCompletionPrefix(const Ydb::Export::ExportToS3Settings& settings) {
    const auto normalize = [](const TString& prefix) {
        return NBackup::NormalizeItemPrefix(NBackup::NormalizeItemPath(prefix));
    };
    const auto contains = [](const TString& prefix, const TString& destination) {
        return destination == prefix || destination.StartsWith(prefix + '/');
    };

    if (settings.destination_prefix()) {
        return normalize(settings.destination_prefix());
    }
    if (settings.items().empty()) {
        return {};
    }

    TString prefix = normalize(settings.items(0).destination_prefix());
    for (const auto& item : settings.items()) {
        const TString destination = normalize(item.destination_prefix());
        while (prefix && !contains(prefix, destination)) {
            const size_t slash = prefix.rfind('/');
            prefix = slash == TString::npos ? TString() : prefix.substr(0, slash);
        }
    }

    return prefix;
}

}
