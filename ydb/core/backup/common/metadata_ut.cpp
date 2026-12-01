#include "metadata.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NBackup {

Y_UNIT_TEST_SUITE(BackupMetadataTest) {
    Y_UNIT_TEST(SourceDatabase) {
        TMetadata metadata;
        UNIT_ASSERT(TMetadata::Deserialize(metadata.Serialize()).GetSourceDatabase().empty());
        UNIT_ASSERT(TMetadata::Deserialize(R"({"version": 1})").GetSourceDatabase().empty());
        metadata.SetSourceDatabase("/Root/tenant/database");
        UNIT_ASSERT_VALUES_EQUAL(TMetadata::Deserialize(metadata.Serialize()).GetSourceDatabase(), "/Root/tenant/database");
    }

    Y_UNIT_TEST(AsyncReplicationFeeds) {
        {
            TMetadata metadata;
            UNIT_ASSERT(!TMetadata::Deserialize(metadata.Serialize()).GetAsyncReplicationFeeds());
            UNIT_ASSERT(!TMetadata::Deserialize(R"({"version": 1})").GetAsyncReplicationFeeds());
        }
        {
            TMetadata metadata;
            metadata.MarkAsyncReplicationFeedsKnown();
            const auto feeds = TMetadata::Deserialize(metadata.Serialize()).GetAsyncReplicationFeeds();
            UNIT_ASSERT(feeds);
            UNIT_ASSERT(feeds->empty());
        }
        {
            TMetadata metadata;
            metadata.AddAsyncReplicationFeed({.Name = "stream-0cf0a4b1", .CreateStep = 100, .CreateTxId = 7});
            metadata.AddAsyncReplicationFeed({.Name = "stream-7f3ad200", .CreateStep = 200, .CreateTxId = 9});
            const auto feeds = TMetadata::Deserialize(metadata.Serialize()).GetAsyncReplicationFeeds();
            UNIT_ASSERT(feeds);
            UNIT_ASSERT_VALUES_EQUAL(feeds->size(), 2);
            UNIT_ASSERT_VALUES_EQUAL((*feeds)[0].Name, "stream-0cf0a4b1");
            UNIT_ASSERT_VALUES_EQUAL((*feeds)[0].CreateStep, 100);
            UNIT_ASSERT_VALUES_EQUAL((*feeds)[0].CreateTxId, 7);
            UNIT_ASSERT_VALUES_EQUAL((*feeds)[1].Name, "stream-7f3ad200");
        }
        UNIT_ASSERT(TMetadata::Deserialize(
            R"({"version": 1, "async_replication_feeds": [{"name": "s", "created_at": [1, 2]}], "future_key": 7})")
            .GetAsyncReplicationFeeds());
        UNIT_ASSERT_EXCEPTION(TMetadata::Deserialize(R"({"version": 1, "async_replication_feeds": null})"), yexception);
        UNIT_ASSERT_EXCEPTION(TMetadata::Deserialize(R"({"version": 1, "async_replication_feeds": ["s"]})"), yexception);
    }

    Y_UNIT_TEST(IndexAsyncReplicationFeeds) {
        TMetadata metadata;
        metadata.AddIndex({.ExportPrefix = "a/indexImplTable", .ImplTablePrefix = "a/indexImplTable", .AsyncReplicationFeeds = {}});
        metadata.AddIndex({
            .ExportPrefix = "b/indexImplTable",
            .ImplTablePrefix = "b/indexImplTable",
            .AsyncReplicationFeeds = std::vector<TAsyncReplicationFeedMetadata>{},
        });
        metadata.AddIndex({
            .ExportPrefix = "c/indexImplTable",
            .ImplTablePrefix = "c/indexImplTable",
            .AsyncReplicationFeeds = std::vector<TAsyncReplicationFeedMetadata>{{.Name = "f", .CreateStep = 3, .CreateTxId = 4}},
        });
        const auto indexes = TMetadata::Deserialize(metadata.Serialize()).GetIndexes();
        UNIT_ASSERT(indexes);
        UNIT_ASSERT_VALUES_EQUAL(indexes->size(), 3);
        UNIT_ASSERT(!(*indexes)[0].AsyncReplicationFeeds);
        UNIT_ASSERT((*indexes)[1].AsyncReplicationFeeds);
        UNIT_ASSERT((*indexes)[1].AsyncReplicationFeeds->empty());
        UNIT_ASSERT_VALUES_EQUAL((*indexes)[2].AsyncReplicationFeeds->size(), 1);
        UNIT_ASSERT_VALUES_EQUAL((*indexes)[2].AsyncReplicationFeeds->at(0).Name, "f");
        UNIT_ASSERT_VALUES_EQUAL((*indexes)[2].AsyncReplicationFeeds->at(0).CreateTxId, 4);
    }
}

Y_UNIT_TEST_SUITE(PathsNormalizationTest) {
    Y_UNIT_TEST(NormalizeItemPath) {
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath("/a/b/c/"), "a/b/c");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath("/"), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath(""), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath("//"), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath("///a///b///"), "a/b");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPath("a/b/c"), "a/b/c");
    }

    Y_UNIT_TEST(NormalizeItemPrefix) {
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPrefix("///a///b///c///"), "a///b///c");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPrefix("a///b///c"), "a///b///c");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPrefix("//"), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPrefix("/"), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeItemPrefix(""), "");
    }

    Y_UNIT_TEST(NormalizeExportPrefix) {
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix("///a///"), "///a");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix("a/"), "a");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix("a"), "a");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix("/prefix//"), "/prefix");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix(""), "");
        UNIT_ASSERT_STRINGS_EQUAL(NormalizeExportPrefix("/prefix"), "/prefix");
    }
}

Y_UNIT_TEST_SUITE(RateLimiterMetadataTest) {
    Y_UNIT_TEST(AbsentList) {
        const auto metadata = TMetadata::Deserialize("{}");
        UNIT_ASSERT(!metadata.GetRateLimiterResources());
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(metadata.Serialize(), &json));
        UNIT_ASSERT(!json.Has("rate_limiter_resources"));
    }

    Y_UNIT_TEST(EmptyListReplacesNonemptyList) {
        TMetadata metadata;
        metadata.SetRateLimiterResources({{.ExportPrefix = "rate_limiter_resources/001", .ResourcePath = "A"}});
        metadata.SetRateLimiterResources({});
        const TString serialized = metadata.Serialize();
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(serialized, &json));
        UNIT_ASSERT(json["rate_limiter_resources"].IsArray());
        UNIT_ASSERT(json["rate_limiter_resources"].GetArraySafe().empty());
        const auto parsed = TMetadata::Deserialize(serialized);
        UNIT_ASSERT(parsed.GetRateLimiterResources());
        UNIT_ASSERT(parsed.GetRateLimiterResources()->empty());
    }

    Y_UNIT_TEST(ResourcePathsAndOrderRoundTrip) {
        TMetadata metadata;
        metadata.SetVersion(1);
        metadata.SetEnablePermissions();
        metadata.AddChangefeed({.ExportPrefix = "changefeed", .Name = "feed"});
        metadata.AddIndex({.ExportPrefix = "index", .ImplTablePrefix = "indexImplTable", .AsyncReplicationFeeds = {}});
        metadata.SetRateLimiterResources({
            {.ExportPrefix = "rate_limiter_resources/001", .ResourcePath = "parent"},
            {.ExportPrefix = "rate_limiter_resources/002", .ResourcePath = "parent/child"},
        });
        const auto parsed = TMetadata::Deserialize(metadata.Serialize());
        UNIT_ASSERT(parsed.GetRateLimiterResources());
        const auto& resources = *parsed.GetRateLimiterResources();
        UNIT_ASSERT_VALUES_EQUAL(resources.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(resources[0].ExportPrefix, "rate_limiter_resources/001");
        UNIT_ASSERT_VALUES_EQUAL(resources[0].ResourcePath, "parent");
        UNIT_ASSERT_VALUES_EQUAL(resources[1].ExportPrefix, "rate_limiter_resources/002");
        UNIT_ASSERT_VALUES_EQUAL(resources[1].ResourcePath, "parent/child");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetVersion(), 1);
        UNIT_ASSERT(parsed.GetEnablePermissions());
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetChangefeeds()->front().Name, "feed");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetIndexes()->front().ImplTablePrefix, "indexImplTable");
    }
}

Y_UNIT_TEST_SUITE(SemaphoreMetadataTest) {
    Y_UNIT_TEST(AbsentAndEmptyListsDiffer) {
        TMetadata metadata;
        UNIT_ASSERT(!TMetadata::Deserialize(metadata.Serialize()).GetSemaphores());
        metadata.SetSemaphores({{.ExportPrefix = "semaphores/001", .Name = "../name"}});
        metadata.SetSemaphores({});
        const auto parsed = TMetadata::Deserialize(metadata.Serialize());
        UNIT_ASSERT(parsed.GetSemaphores());
        UNIT_ASSERT(parsed.GetSemaphores()->empty());
    }

    Y_UNIT_TEST(NamesAndPrefixesRoundTrip) {
        TMetadata metadata;
        metadata.SetRateLimiterResources({{.ExportPrefix = "rate_limiter_resources/001", .ResourcePath = "resource"}});
        metadata.SetSemaphores({
            {.ExportPrefix = "semaphores/001", .Name = "../name"},
            {.ExportPrefix = "semaphores/002", .Name = "name/with/slashes"},
        });
        const auto parsed = TMetadata::Deserialize(metadata.Serialize());
        UNIT_ASSERT(parsed.GetSemaphores());
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSemaphores()->size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSemaphores()->at(0).Name, "../name");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSemaphores()->at(0).ExportPrefix, "semaphores/001");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetSemaphores()->at(1).Name, "name/with/slashes");
        UNIT_ASSERT_VALUES_EQUAL(parsed.GetRateLimiterResources()->at(0).ResourcePath, "resource");
    }
}

Y_UNIT_TEST_SUITE(ObjectPrefixTest) {
    Y_UNIT_TEST(Normalizes) {
        const auto normalize = [](const TString& prefix) {
            TString normalized, error;
            UNIT_ASSERT_C(TryNormalizeObjectPrefix(prefix, normalized, error), prefix << ": " << error);
            return normalized;
        };
        UNIT_ASSERT_VALUES_EQUAL(normalize(""), "");
        UNIT_ASSERT_VALUES_EQUAL(normalize("seed"), "seed");
        UNIT_ASSERT_VALUES_EQUAL(normalize("/backups/"), "backups");
        UNIT_ASSERT_VALUES_EQUAL(normalize("seed/"), "seed");
        UNIT_ASSERT_VALUES_EQUAL(normalize("a//b"), "a/b");
        UNIT_ASSERT_VALUES_EQUAL(normalize("//a///b//"), "a/b");
        UNIT_ASSERT_VALUES_EQUAL(normalize("a.b/..c/d.."), "a.b/..c/d..");
        UNIT_ASSERT_VALUES_EQUAL(normalize(TString(512, 'a')), TString(512, 'a'));
    }

    Y_UNIT_TEST(RejectsUnsafe) {
        const auto rejects = [](const TString& prefix, const TString& expected) {
            TString normalized, error;
            UNIT_ASSERT_C(!TryNormalizeObjectPrefix(prefix, normalized, error), prefix);
            UNIT_ASSERT_STRING_CONTAINS(error, expected);
        };
        rejects("a/../b", "'..'");
        rejects("..", "'..'");
        rejects("./a", "'.'");
        rejects("a/./b", "'.'");
        rejects(TString("a\nb"), "control character");
        rejects(TString("a\0b", 3), "control character");
        // The generated <guid>/attempt-<n>/<target>/<file> suffix must still fit S3's 1024-byte key.
        rejects(TString(600, 'a'), "longer than");
        rejects("///", "no path segments");
    }
}

} // namespace NKikimr::NBackup
