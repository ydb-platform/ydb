#include "metadata.h"

#include <ydb/core/base/path.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/json_reader.h>

#include <util/string/builder.h>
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

} // namespace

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

    return NJson::WriteJson(&m, false);
}

TMetadata TMetadata::Deserialize(const TString& metadata) {
    NJson::TJsonValue json;
    NJson::ReadJsonTree(metadata, &json);
    const auto& value = json["version"];

    TMetadata result;
    if (json.Has("source_database")) {
        result.SourceDatabase = json["source_database"].GetStringSafe();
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

    bool hasIV = false;
    bool first = true;
    for (const auto& [exportObject, info] : mapping.GetMap()) {
        const NJson::TJsonValue& exportPrefix = info["exportPrefix"];
        const NJson::TJsonValue& iv = info["iv"];
        if (!exportPrefix.IsString()) {
            error = "Incorrect exportPrefix";
            return false;
        }
        if (first) {
            hasIV = info.Has("iv");
        } else {
            first = false;
            if (hasIV != info.Has("iv")) {
                error = "Incorrect iv in schema mapping json";
                return false;
            }
        }
        if (hasIV && !iv.IsString()) {
            error = "IV in schema mapping json is not a string";
            return false;
        }
        TItem& item = Items.emplace_back();
        item.ExportPrefix = exportPrefix.GetString();
        item.ObjectPath = exportObject;
        if (hasIV) {
            item.IV = TEncryptionIV::FromHexString(iv.GetString());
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
    normalized = NormalizeItemPrefix(NormalizeItemPath(prefix));
    if (prefix && !normalized) {
        error = "has no path segments";
        return false;
    }
    return true;
}

TString NormalizeExportPrefix(TString prefix) {
    while (prefix && prefix.back() == '/') {
        prefix.pop_back();
    }
    return prefix;
}

}
