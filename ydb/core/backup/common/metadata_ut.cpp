#include "index_metadata_scheme.h"
#include "metadata.h"
#include <util/string/builder.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

namespace NKikimr::NBackup {

Y_UNIT_TEST_SUITE(IndexMetadataTest) {
    Y_UNIT_TEST(SchemaMappingIndexIVs) {
        const TString json = R"({"exportedObjects": {
            "Table": {
                "exportPrefix": "001",
                "iv": "000102030405060708090A0B",
                "indexIVs": {"index/indexImplTable": "010102030405060708090A0B"}
            }
        }})";
        TSchemaMapping mapping;
        TString error;
        UNIT_ASSERT_C(mapping.Deserialize(json, error), error);
        TSchemaMapping roundTrip;
        UNIT_ASSERT_C(roundTrip.Deserialize(mapping.Serialize(), error), error);
        UNIT_ASSERT_VALUES_EQUAL(roundTrip.Items.size(), 1);
        const auto& item = roundTrip.Items.front();
        UNIT_ASSERT_VALUES_EQUAL(item.ObjectPath, "Table");
        UNIT_ASSERT_VALUES_EQUAL(item.ExportPrefix, "001");
        UNIT_ASSERT(item.IV);
        UNIT_ASSERT(*item.IV == TEncryptionIV::FromHexString("000102030405060708090A0B"));
        UNIT_ASSERT_VALUES_EQUAL(item.IndexIVs.size(), 1);
        UNIT_ASSERT(item.IndexIVs.at("index/indexImplTable") == TEncryptionIV::FromHexString("010102030405060708090A0B"));
    }

    Y_UNIT_TEST(LegacySchemaMappingWithoutIndexIVs) {
        for (const char* json : {
                R"({"exportedObjects":{"Table":{"exportPrefix":"001"}}})",
                R"({"exportedObjects":{"Table":{"exportPrefix":"001","iv":"000102030405060708090A0B"}}})"}) {
            TSchemaMapping mapping;
            TString error;
            UNIT_ASSERT_C(mapping.Deserialize(json, error), error);
            UNIT_ASSERT_VALUES_EQUAL(mapping.Items.size(), 1);
            UNIT_ASSERT(mapping.Items.front().IndexIVs.empty());
        }
    }

    Y_UNIT_TEST(InvalidIndexExportPrefixes) {
        for (const TString value : {"null", "123", R"({"idx/indexImplTable":"../001"})", R"({"idx/indexImplTable":""})"}) {
            TSchemaMapping mapping;
            TString error;
            UNIT_ASSERT(!mapping.Deserialize(TString(R"({"exportedObjects":{"Table":{
                "exportPrefix":"001", "iv":"000102030405060708090A0B", "indexExportPrefixes":)") + value + "}}}", error));
            UNIT_ASSERT_C(!error.empty(), value);
        }
    }

    Y_UNIT_TEST(InvalidSchemaMappingIndexIV) {
        for (const TString iv : {"null", "123", "\"\"", "\"00\"", "\"000102030405060708090A0B0C\"", "\"GG0102030405060708090A0B\""}) {
            TSchemaMapping mapping;
            TString error;
            UNIT_ASSERT(!mapping.Deserialize(TString(R"({"exportedObjects":{"Table":{
                "exportPrefix":"001", "iv":"000102030405060708090A0B",
                "indexIVs":{"index/indexImplTable":)") + iv + "}}}}", error));
            UNIT_ASSERT_C(!error.empty(), iv);
        }
    }

    Y_UNIT_TEST(IndexedSchemaMappingRequiresConsistentParentIVs) {
        for (const TString other : {
                R"({"exportPrefix":"002"})",
                R"({"exportPrefix":"002","iv":"00"})",
                R"({"exportPrefix":"002","iv":"not-hex"})"}) {
            TSchemaMapping mapping;
            TString error;
            UNIT_ASSERT(!mapping.Deserialize(TString(R"({"exportedObjects":{
                "Table":{"exportPrefix":"001","iv":"000102030405060708090A0B",
                    "indexIVs":{"idx/indexImplTable":"010102030405060708090A0B"}},
                "Other":)") + other + "}}", error));
            UNIT_ASSERT_C(!error.empty(), other);
        }
    }

    Y_UNIT_TEST(IndexIVIsNotSerialized) {
        // Authoritative index IVs live in the authenticated schema mapping only
        TMetadata metadata;
        metadata.AddIndex({
            .ExportPrefix = "001",
            .ImplTablePrefix = "index/indexImplTable",
            .IV = TEncryptionIV::FromHexString("000102030405060708090A0B"),
        });
        const TString serialized = metadata.Serialize();
        UNIT_ASSERT_C(!serialized.Contains("\"iv\""), serialized);

        const auto deserialized = TMetadata::Deserialize(serialized);
        UNIT_ASSERT(deserialized.GetIndexes());
        UNIT_ASSERT_VALUES_EQUAL(deserialized.GetIndexes()->size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deserialized.GetIndexes()->front().ExportPrefix, "001");
        UNIT_ASSERT_VALUES_EQUAL(deserialized.GetIndexes()->front().ImplTablePrefix, "index/indexImplTable");
        UNIT_ASSERT(!deserialized.GetIndexes()->front().IV);
    }

    Y_UNIT_TEST(MakeIndexesMetadata) {
        Ydb::Table::CreateTableRequest scheme;
        const auto addIndex = [&](const char* name, const char* column) -> Ydb::Table::TableIndex& {
            auto& index = *scheme.add_indexes();
            index.set_name(name);
            index.add_index_columns(column);
            return index;
        };

        // Only materialized indexes consume export prefixes. HNSW may be present in a schema-only backup.
        addIndex("async", "value").mutable_global_async_index();
        addIndex("hnsw", "embedding").mutable_global_hnsw_index();
        addIndex("global", "value").mutable_global_index();
        addIndex("bloom", "key").mutable_local_bloom_filter_index();
        addIndex("vector", "embedding").mutable_global_vector_kmeans_tree_index();

        const auto indexes = GetBackupIndexes(scheme);
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(indexes[0].Name, "async");
        UNIT_ASSERT(indexes[0].ImplTables.empty());
        UNIT_ASSERT_VALUES_EQUAL(indexes[1].Name, "hnsw");
        UNIT_ASSERT(indexes[1].ImplTables.empty());
        const auto encrypted = NBackup::MakeIndexesMetadata(indexes, 3, true);
        UNIT_ASSERT_VALUES_EQUAL(encrypted.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(encrypted[0].ImplTablePrefix, "global/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(encrypted[0].ExportPrefix, "003");
        UNIT_ASSERT_VALUES_EQUAL(encrypted[1].ImplTablePrefix, "vector/indexImplLevelTable");
        UNIT_ASSERT_VALUES_EQUAL(encrypted[1].ExportPrefix, "004");
        UNIT_ASSERT_VALUES_EQUAL(encrypted[2].ImplTablePrefix, "vector/indexImplPostingTable");
        UNIT_ASSERT_VALUES_EQUAL(encrypted[2].ExportPrefix, "005");

        const auto plain = NBackup::MakeIndexesMetadata(indexes, 3, false);
        UNIT_ASSERT_VALUES_EQUAL(plain.size(), 3);
        for (const auto& index : plain) {
            UNIT_ASSERT_VALUES_EQUAL(index.ExportPrefix, index.ImplTablePrefix);
        }
    }

    Y_UNIT_TEST(FulltextDictionaryLayouts) {
        Ydb::Table::CreateTableRequest scheme;
        auto& index = *scheme.add_indexes();
        index.set_name("text");
        auto* relevance = index.mutable_global_fulltext_relevance_index();

        // Before per-table settings, the full layout was the only one available.
        UNIT_ASSERT_VALUES_EQUAL(NBackup::MakeIndexesMetadata(GetBackupIndexes(scheme), 1, false).size(), 4);
        relevance->mutable_docs_table_settings();
        relevance->mutable_stats_table_settings();
        // A legacy DataShard can list the compact layout for an existing non-compact index.
        const auto compactIndexes = GetBackupIndexes(scheme);
        const auto compact = NBackup::MakeIndexesMetadata(compactIndexes, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(compact.size(), 3);
        UNIT_ASSERT(!NBackup::GetIndexMetadataIssue(compactIndexes, compact));

        relevance->mutable_dict_table_settings();
        const auto fullIndexes = GetBackupIndexes(scheme);
        UNIT_ASSERT_STRING_CONTAINS(NBackup::GetIndexMetadataIssue(fullIndexes, compact), "missing from the backup: text/indexImplDictTable");
        const auto full = NBackup::MakeIndexesMetadata(fullIndexes, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(full.size(), 4);
        UNIT_ASSERT(!NBackup::GetIndexMetadataIssue(fullIndexes, full));
        UNIT_ASSERT_STRING_CONTAINS(NBackup::GetIndexMetadataIssue(compactIndexes, full), "unexpected materialized index table in the backup: text/indexImplDictTable");
    }
}

Y_UNIT_TEST_SUITE(BackupMetadataTest) {
    Y_UNIT_TEST(DirectoryAttributes) {
        TMetadata metadata;
        UNIT_ASSERT(!TMetadata::Deserialize(metadata.Serialize()).IsDirectory());
        metadata.SetDirectory({});
        UNIT_ASSERT_STRINGS_EQUAL(metadata.Serialize(), R"({"object_type":"directory"})");
        auto empty = TMetadata::Deserialize(metadata.Serialize());
        UNIT_ASSERT(empty.IsDirectory());
        UNIT_ASSERT(empty.GetDirectory().UserAttributes.empty());

        metadata.SetDirectory({.UserAttributes = {{"team", "billing"}, {"label", ""}}});
        auto restored = TMetadata::Deserialize(metadata.Serialize());
        UNIT_ASSERT_VALUES_EQUAL(restored.GetDirectory().UserAttributes.at("team"), "billing");
        UNIT_ASSERT_VALUES_EQUAL(restored.GetDirectory().UserAttributes.at("label"), "");
        UNIT_ASSERT_EXCEPTION(TMetadata::Deserialize(R"({"object_type":"directory","user_attributes":{"key":42}})"), yexception);
        UNIT_ASSERT_EXCEPTION(TMetadata::Deserialize(R"({"object_type":"directory","user_attributes":[]})"), yexception);
        UNIT_ASSERT_EXCEPTION(TMetadata::Deserialize(R"({"object_type":"directory"} trailing)"), yexception);
    }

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

Y_UNIT_TEST_SUITE(TableChecksumMetadataTest) {
    void AssertMalformedChecksum(const TString& json) {
        const auto metadata = TMetadata::Deserialize(json);
        UNIT_ASSERT(!metadata.GetTableChecksum());
        UNIT_ASSERT_C(metadata.GetTableChecksumParseError(), json);
    }

    Y_UNIT_TEST(RoundTrip) {
        const TTableChecksum checksum{
            .Count = Max<ui64>(),
            .Hash = TString(16, 'F'),
            .Algorithm = "CityHash64",
        };
        TMetadata metadata;
        metadata.SetRateLimiterResources(
            { { .ExportPrefix = "rate_limiter_resources/001", .ResourcePath = "resource" } });
        metadata.SetSemaphores({ { .ExportPrefix = "semaphores/001", .Name = "semaphore" } });
        const auto encoded = TMetadata::WithTableChecksum(metadata.Serialize(), checksum);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(encoded, &json));
        UNIT_ASSERT(json.Has("table_checksum"));
        UNIT_ASSERT_VALUES_EQUAL(json["table_checksum"]["version"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["table_checksum"]["algorithm"].GetStringSafe(), "CityHash64");
        const auto decoded = TMetadata::Deserialize(encoded);
        UNIT_ASSERT(decoded.GetTableChecksum());
        UNIT_ASSERT(decoded.GetTableChecksumParseError().empty());
        UNIT_ASSERT(*decoded.GetTableChecksum() == checksum);
        const auto roundTrip = TMetadata::Deserialize(decoded.Serialize());
        UNIT_ASSERT(roundTrip.GetTableChecksum() == decoded.GetTableChecksum());
        UNIT_ASSERT(roundTrip.GetRateLimiterResources().has_value());
        UNIT_ASSERT_VALUES_EQUAL(
            roundTrip.GetRateLimiterResources()->front().ResourcePath, "resource");
        UNIT_ASSERT(roundTrip.GetSemaphores().has_value());
        UNIT_ASSERT_VALUES_EQUAL(roundTrip.GetSemaphores()->front().Name, "semaphore");
    }

    Y_UNIT_TEST(ChecksumErrorRoundTrip) {
        const TTableChecksum checksum{
            .Error = TTableChecksum::TError{
                .Code = "SOURCE_SCHEMA_CHANGED",
                .Message = "Source schema changed after the backup copy was created",
            },
        };
        const auto encoded = TMetadata::WithTableChecksum(R"({"version":1})", checksum);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(encoded, &json));
        UNIT_ASSERT(!json["table_checksum"].Has("count"));
        UNIT_ASSERT(!json["table_checksum"].Has("hash"));
        const auto decoded = TMetadata::Deserialize(encoded);
        UNIT_ASSERT(decoded.GetTableChecksum().has_value());
        UNIT_ASSERT(*decoded.GetTableChecksum() == checksum);
        UNIT_ASSERT(
            TMetadata::Deserialize(decoded.Serialize()).GetTableChecksum()
            == decoded.GetTableChecksum());
        UNIT_ASSERT_STRING_CONTAINS(checksum.ToString(), "SOURCE_SCHEMA_CHANGED");
    }

    Y_UNIT_TEST(WideHashRoundTrip) {
        const TTableChecksum checksums[] = {
            { .Count = 1, .Hash = TString(32, 'F'), .Algorithm = "CityHash128" },
            { .Count = 1, .Hash = TString(64, 'F'), .Algorithm = "Sha256" },
        };
        for (const auto& checksum : checksums) {
            const auto json = TMetadata::WithTableChecksum(R"({"version":1})", checksum);
            const auto decoded = TMetadata::Deserialize(json);
            UNIT_ASSERT(decoded.GetTableChecksum().has_value());
            UNIT_ASSERT(*decoded.GetTableChecksum() == checksum);
            UNIT_ASSERT(
                TMetadata::Deserialize(decoded.Serialize()).GetTableChecksum()
                == decoded.GetTableChecksum());
        }
    }

    Y_UNIT_TEST(CanonicalHash) {
        for (const TString text : { "0000000000000000", "0000000000000011", "00000000000AbCdE" }) {
            const auto json = TStringBuilder()
                << R"({"table_checksum":{"version":1,"algorithm":"CityHash64","count":"1","hash":")" << text << R"("}})";
            const auto decoded = TMetadata::Deserialize(json);
            UNIT_ASSERT(decoded.GetTableChecksum().has_value());
            UNIT_ASSERT_VALUES_EQUAL(decoded.GetTableChecksum()->Hash, to_upper(text));
            UNIT_ASSERT_VALUES_EQUAL(decoded.GetTableChecksum()->Hash.size(), text.size());
            const TTableChecksum checksum{ .Count = 1, .Hash = text, .Algorithm = "CityHash64" };
            const auto saved = TMetadata::WithTableChecksum(R"({"version":1})", checksum);
            UNIT_ASSERT(
                TMetadata::Deserialize(saved).GetTableChecksum() == decoded.GetTableChecksum());
        }
    }

    Y_UNIT_TEST(RejectsInvalidHashes) {
        for (const TString text : { "-1", "", "+1", "1.5", "1x", "1", "123", "0x12", "gg" }) {
            const auto json = TStringBuilder()
                << R"({"table_checksum":{"version":1,"algorithm":"CityHash64","count":"1","hash":")" << text << R"("}})";
            AssertMalformedChecksum(json);
        }
    }

    Y_UNIT_TEST(RejectsMalformedChecksumErrors) {
        for (const TString error : {
            "null",
            R"({})",
            R"({"code":"x"})",
            R"({"code":"","message":"message"})",
            R"({"code":"x","message":17})",
        })
        {
            const auto json =
                TStringBuilder() << R"({"table_checksum":{"version":1,"error":)" << error << "}}";
            AssertMalformedChecksum(json);
        }
        AssertMalformedChecksum(
            R"({"table_checksum":{"version":1,"count":"0","hash":"0","error":{"code":"x","message":"y"}}})");
    }

    Y_UNIT_TEST(LegacyMetadata) {
        UNIT_ASSERT(!TMetadata::Deserialize(R"({"version":1})").GetTableChecksum());
    }

    Y_UNIT_TEST(ReportsInvalidChecksumMarker) {
        const auto metadata = TMetadata::Deserialize(
            R"({"version":1,"table_checksum_enabled":"true","table_checksum":{"version":1,"algorithm":"CityHash64","count":"1","hash":"00"}})");
        UNIT_ASSERT(!metadata.IsTableChecksumEnabled());
        UNIT_ASSERT_VALUES_EQUAL(
            metadata.GetTableChecksumParseError(), "table_checksum_enabled must be a boolean");
        UNIT_ASSERT(metadata.GetTableChecksum());
    }

    Y_UNIT_TEST(UnsupportedVersionsProduceChecksumErrors) {
        for (const TString value : {
            R"({"version":0,"count":"1","hash":"2"})",
            R"({"version":999})",
            R"({"version":2,"future_layout":[1,2,3]})",
            R"({"version":18446744073709551615})",
        })
        {
            const TString json = TStringBuilder()
                << R"({"version":1,"permissions":1,"table_checksum":)" << value << "}";
            const auto metadata = TMetadata::Deserialize(json);
            const auto& checksum = metadata.GetTableChecksum();
            UNIT_ASSERT(checksum.has_value() && checksum->Error.has_value());
            UNIT_ASSERT_VALUES_EQUAL(checksum->Error->Code, "UNSUPPORTED_CHECKSUM_VERSION");
            UNIT_ASSERT(metadata.GetTableChecksumParseError().empty());
            UNIT_ASSERT_VALUES_EQUAL(metadata.GetVersion(), 1);
            UNIT_ASSERT(metadata.GetEnablePermissions());
            UNIT_ASSERT(
                TMetadata::Deserialize(metadata.Serialize()).GetTableChecksum() == checksum);
        }
    }

    Y_UNIT_TEST(RejectsMalformedChecksums) {
        for (const TString value : {
            "null",
            "17",
            "{}",
            R"({"version":"1"})",
            R"({"version":-1})",
            R"({"version":1.5})",
            R"({"version":1})",
        })
        {
            const TString json = TStringBuilder() << "{\"table_checksum\":" << value << "}";
            AssertMalformedChecksum(json);
        }
    }

    Y_UNIT_TEST(RequiresAlgorithmForChecksums) {
        for (const TString& algorithm : {
            TString(),
            TString(",\"algorithm\":null"),
            TString(",\"algorithm\":17"),
            TString(",\"algorithm\":\"\""),
        })
        {
            const TString json = TStringBuilder()
                << R"({"table_checksum":{"version":1,"count":"1","hash":"0000000000000002")" << algorithm << "}}";
            AssertMalformedChecksum(json);
        }
    }

    Y_UNIT_TEST(RejectsInvalidValues) {
        for (const TString value : { "-1", "", "18446744073709551616", "+1", "1.5", "1x" }) {
            const TString json = TStringBuilder()
                << R"({"table_checksum":{"version":1,"algorithm":"CityHash64","count":")" << value
                << R"(","hash":"0000000000000000"}})";
            AssertMalformedChecksum(json);
        }
    }

    Y_UNIT_TEST(EnrichmentPreservesAllMetadata) {
        const TString original =
            R"({"version":1,"full_backups":[{"snapshot_vts":[123,456]}],"extra":"keep"})";
        const auto json = TMetadata::WithTableChecksum(
            original, { .Count = 0, .Hash = TString(16, '0'), .Algorithm = "CityHash64" });
        NJson::TJsonValue value;
        UNIT_ASSERT(NJson::ReadJsonTree(json, &value));
        UNIT_ASSERT_VALUES_EQUAL(value["extra"].GetString(), "keep");
        UNIT_ASSERT_VALUES_EQUAL(value["full_backups"][0]["snapshot_vts"][0].GetUInteger(), 123);
        const auto metadata = TMetadata::Deserialize(json);
        UNIT_ASSERT(metadata.GetTableChecksum());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetTableChecksum()->Count, 0);
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetTableChecksum()->Hash, TString(16, '0'));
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
        rejects(TString(600, 'a'), "longer than");
        rejects("///", "no path segments");

        TString inPlace = "///", error;
        UNIT_ASSERT(!TryNormalizeObjectPrefix(inPlace, inPlace, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "no path segments");
    }
}

} // namespace NKikimr::NBackup
