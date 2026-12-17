#include "table_description.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/testlib/actor_helpers.h>  // for TActorSystemStub

#include <google/protobuf/text_format.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/strip.h>

#include <optional>

namespace NKikimr {

Y_UNIT_TEST_SUITE(ConvertTableDescription) {

    NKikimrSchemeOp::TModifyScheme BuildPublicAlterWithChangefeed(Ydb::Table::Changefeed changefeed) {
        TActorSystemStub actorSystem;
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table");
        changefeed.set_name("feed");
        changefeed.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        changefeed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        *request.add_add_changefeeds() = std::move(changefeed);
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error), error);
        return result;
    }

    Y_UNIT_TEST(ChangefeedTopicMaxDefaultsToMin) {
        Ydb::Table::Changefeed changefeed;
        auto& settings = *changefeed.mutable_topic_partitioning_settings();
        settings.set_min_active_partitions(64);
        settings.mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);

        const auto result = BuildPublicAlterWithChangefeed(std::move(changefeed));
        const auto& stream = result.GetCreateCdcStream();
        UNIT_ASSERT_VALUES_EQUAL(stream.GetTopicPartitions(), 64);
        UNIT_ASSERT(stream.GetTopicAutoPartitioning());
        UNIT_ASSERT_VALUES_EQUAL(stream.GetMaxPartitionCount(), 64);
    }

    Y_UNIT_TEST(ChangefeedTopicUnsetMinMaxDefaultToFifty) {
        Ydb::Table::Changefeed changefeed;
        changefeed.mutable_topic_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);

        const auto result = BuildPublicAlterWithChangefeed(std::move(changefeed));
        const auto& stream = result.GetCreateCdcStream();
        UNIT_ASSERT_VALUES_EQUAL(stream.GetTopicPartitions(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stream.GetMaxPartitionCount(), 50);
    }

    Y_UNIT_TEST(ChangefeedTopicExplicitMaxKept) {
        Ydb::Table::Changefeed changefeed;
        auto& settings = *changefeed.mutable_topic_partitioning_settings();
        settings.set_min_active_partitions(10);
        settings.set_max_active_partitions(100);
        settings.mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);

        const auto result = BuildPublicAlterWithChangefeed(std::move(changefeed));
        const auto& stream = result.GetCreateCdcStream();
        UNIT_ASSERT_VALUES_EQUAL(stream.GetTopicPartitions(), 10);
        UNIT_ASSERT_VALUES_EQUAL(stream.GetMaxPartitionCount(), 100);
    }

    Y_UNIT_TEST(ChangefeedTopicMinActivePartitionsOverflow) {
        // 2^32 + 64 fits the public int64 field but would silently truncate
        // to 64 in the uint32 internal fields.
        TActorSystemStub actorSystem;
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table");
        auto& changefeed = *request.add_add_changefeeds();
        changefeed.set_name("feed");
        changefeed.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        changefeed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        auto& settings = *changefeed.mutable_topic_partitioning_settings();
        settings.set_min_active_partitions(4294967360LL);
        settings.mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);

        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "must not exceed");
    }

    Y_UNIT_TEST(ChangefeedTopicMaxActivePartitionsOverflow) {
        TActorSystemStub actorSystem;
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table");
        auto& changefeed = *request.add_add_changefeeds();
        changefeed.set_name("feed");
        changefeed.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        changefeed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        auto& settings = *changefeed.mutable_topic_partitioning_settings();
        settings.set_min_active_partitions(10);
        settings.set_max_active_partitions(4294967296LL); // 2^32
        settings.mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_SCALE_UP_AND_DOWN);

        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "must not exceed");
    }

    Y_UNIT_TEST(ColumnCompressionRoundTrip) {
        using TCompression = Ydb::Table::ColumnCompression;
        for (const auto algorithm : {TCompression::ALGORITHM_OFF, TCompression::ALGORITHM_LZ4, TCompression::ALGORITHM_ZSTD}) {
            for (const auto level : {std::optional<int>{}, std::optional<int>{0}, std::optional<int>{-5}, std::optional<int>{5}}) {
                if (level && algorithm != TCompression::ALGORITHM_ZSTD) {
                    continue;
                }
                Ydb::Table::CreateTableRequest original;
                auto* column = original.add_columns();
                column->set_name("value");
                column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
                column->mutable_compression()->set_algorithm(algorithm);
                if (level) {
                    column->mutable_compression()->set_compression_level(*level);
                }
                auto* defaultColumn = original.add_columns();
                defaultColumn->set_name("default_compression");
                *defaultColumn->mutable_type() = column->type();

                NKikimrSchemeOp::TColumnTableDescription internal;
                auto status = Ydb::StatusIds::SUCCESS;
                TString error;
                UNIT_ASSERT_C(FillColumnDescription(internal, original.columns(), status, error), error);

                Ydb::Table::CreateTableRequest exported;
                FillColumnDescription(exported, internal);
                Ydb::Table::DescribeTableResult described;
                FillColumnDescription(described, internal);
                for (const auto* restored : {&exported.columns(), &described.columns()}) {
                    UNIT_ASSERT_VALUES_EQUAL(restored->size(), 2);
                    const auto& compression = restored->Get(0).compression();
                    UNIT_ASSERT(compression.has_algorithm());
                    UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(compression.algorithm()), static_cast<int>(algorithm));
                    UNIT_ASSERT_VALUES_EQUAL(compression.has_compression_level(), level.has_value());
                    if (level) {
                        UNIT_ASSERT_VALUES_EQUAL(compression.compression_level(), *level);
                    }
                    UNIT_ASSERT(!restored->Get(1).has_compression());
                }
            }
        }
    }

    template <typename T>
    struct TInvoker {
        T Value;

        template <typename F, typename... Args>
        explicit TInvoker(F&& f, Args&&... args)
            : Value(std::invoke(std::forward<F>(f), std::forward<Args>(args)...))
        { }

        T Result() {
            return Value;
        }
    };

    template <>
    struct TInvoker<void> {
        template <typename F, typename... Args>
        explicit TInvoker(F&& f, Args&&... args) {
            std::invoke(std::forward<F>(f), std::forward<Args>(args)...);
        }

        void Result() {}
    };

    template <typename TOut, typename TIn, typename R, typename... Args>
    using TConvertFn = R(*)(TOut&, const TIn&, Args...);

    template <typename TIn, typename TOut, typename R = void, typename... Args>
    auto Test(TConvertFn<TOut, TIn, R, Args...>&& fn, const TString& input, const TString& output, Args&&... args) {
        TIn in;
        google::protobuf::TextFormat::ParseFromString(input, &in);

        TOut out;
        auto ret = TInvoker<R>(fn, out, in, std::forward<Args>(args)...);

        TString result;
        google::protobuf::TextFormat::PrintToString(out, &result);

        UNIT_ASSERT_NO_DIFF(StripInPlace(result), Strip(output));
        ret.Result();
    }

    Y_UNIT_TEST(StorageSettings) {
        // no default family
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillStorageSettings, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 1
    StorageConfig {
      SysLog {
        PreferredPoolKind: "ssd"
        AllowOtherKinds: false
      }
    }
  }
})", R"(
)");

        // non-strict storage pool
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillStorageSettings, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 0
    StorageConfig {
      SysLog {
        PreferredPoolKind: "ssd"
        AllowOtherKinds: true
      }
    }
  }
})", R"(
storage_settings {
  store_external_blobs: DISABLED
}
)");

        // strict storage pools
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillStorageSettings, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 0
    StorageConfig {
      SysLog {
        PreferredPoolKind: "ssd"
        AllowOtherKinds: false
      }
      Log {
        PreferredPoolKind: "ssd"
        AllowOtherKinds: false
      }
    }
  }
})", R"(
storage_settings {
  tablet_commit_log0 {
    media: "ssd"
  }
  tablet_commit_log1 {
    media: "ssd"
  }
  store_external_blobs: DISABLED
}
)");

        // external blobs
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillStorageSettings, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 0
    StorageConfig {
      External {
        PreferredPoolKind: "hdd"
        AllowOtherKinds: false
      }
      ExternalThreshold: 1
      ExternalChannelsCount: 7
    }
  }
})", R"(
storage_settings {
  external {
    media: "hdd"
  }
  store_external_blobs: ENABLED
  external_data_channels_count: 7
}
)");
    }

    Y_UNIT_TEST(ColumnFamilies) {
        // default family, explicit id: 0
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 0
    StorageConfig {
      Data {
        PreferredPoolKind: "ssd"
      }
    }
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
)");

        // default family, without id & name
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    StorageConfig {
      Data {
        PreferredPoolKind: "ssd"
      }
    }
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
)");

        // named family
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    Name: "foo"
    StorageConfig {
      Data {
        PreferredPoolKind: "ssd"
      }
    }
  }
})", R"(
column_families {
  name: "foo"
  compression: COMPRESSION_NONE
}
)");

        // identified family
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    Id: 1
    StorageConfig {
      Data {
        PreferredPoolKind: "ssd"
      }
    }
  }
})", R"(
column_families {
  name: "<id: 1>"
  compression: COMPRESSION_NONE
}
)");

        // strict storage pool
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    StorageConfig {
      Data {
        PreferredPoolKind: "hdd"
        AllowOtherKinds: false
      }
    }
  }
})", R"(
column_families {
  name: "default"
  data {
    media: "hdd"
  }
  compression: COMPRESSION_NONE
}
)");

        // compression
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    ColumnCodec: ColumnCodecLZ4
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_LZ4
}
)");

        // legacy compression
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    Codec: 1
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_LZ4
}
)");

        // caching
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    ColumnCache: ColumnCacheEver
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_NONE
  keep_in_memory: ENABLED
}
)");

        // legacy caching
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    InMemory: true
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_NONE
  keep_in_memory: ENABLED
}
)");

        // cache mode
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(&FillColumnFamilies, R"(
PartitionConfig {
  ColumnFamilies {
    ColumnCacheMode: ColumnCacheModeTryKeepInMemory
  }
})", R"(
column_families {
  name: "default"
  compression: COMPRESSION_NONE
  cache_mode: CACHE_MODE_IN_MEMORY
}
)");
    }

    using TFillIndexDescFn = void(*)(Ydb::Table::DescribeTableResult&, const NKikimrSchemeOp::TTableDescription&);

<<<<<<< HEAD
=======
    Y_UNIT_TEST(IndexDescriptionPreservesLogicalSchemaWithMissingImplTables) {
        using namespace NKikimrSchemeOp;
        const std::pair<EIndexType, int> cases[] = {
            {EIndexTypeGlobal, 1},
            {EIndexTypeGlobalAsync, 1},
            {EIndexTypeGlobalUnique, 1},
            {EIndexTypeGlobalVectorKmeansTree, 2},
            {EIndexTypeGlobalVectorKmeansTree, 3},
            {EIndexTypeGlobalHnsw, 2},
            {EIndexTypeGlobalHnsw, 3},
            {EIndexTypeGlobalFulltextPlain, 1},
            {EIndexTypeGlobalFulltextCompact, 1},
            {EIndexTypeGlobalFulltextRelevance, 4},
            {EIndexTypeGlobalFulltextCompactRelevance, 3},
            {EIndexTypeGlobalJson, 1},
            {EIndexTypeGlobalJsonCompact, 1},
        };
        for (const auto& [type, implTables] : cases) {
            TTableDescription table;
            auto& index = *table.AddTableIndexes();
            index.SetName("index_under_rebuild");
            index.SetType(type);
            if ((type == EIndexTypeGlobalVectorKmeansTree || type == EIndexTypeGlobalHnsw) && implTables == 3) {
                index.AddKeyColumnNames("prefix");
            }
            index.AddKeyColumnNames("value");

            for (int count = 0; ; ++count) {
                Ydb::Table::CreateTableRequest create;
                Ydb::Table::DescribeTableResult describe;
                FillIndexDescription(create, table);
                FillIndexDescription(describe, table);

                const auto checkIndex = [&](const auto& result) {
                    UNIT_ASSERT_VALUES_EQUAL(result.indexes_size(), 1);
                    const auto& converted = result.indexes(0);
                    UNIT_ASSERT_VALUES_EQUAL(converted.name(), "index_under_rebuild");
                    UNIT_ASSERT_VALUES_EQUAL(converted.index_columns_size(), index.KeyColumnNamesSize());
                    UNIT_ASSERT_VALUES_EQUAL(converted.index_columns(converted.index_columns_size() - 1), "value");
                    UNIT_ASSERT(converted.type_case() != converted.TYPE_NOT_SET);
                    // Every supplied impl table has this setting. Partial layouts must expose none of them.
                    UNIT_ASSERT_VALUES_EQUAL_C(converted.DebugString().Contains("min_partitions_count: 7"),
                        count == implTables, converted.DebugString());
                };
                checkIndex(create);
                checkIndex(describe);
                if (count == implTables) {
                    break;
                }
                index.AddIndexImplTableDescriptions()->MutablePartitionConfig()
                    ->MutablePartitioningPolicy()->SetMinPartitionsCount(7);
            }
        }
    }

    void CheckVectorIndexDescriptionRoundTrip(bool hnsw) {
        for (const bool prefixed : {false, true}) {
            Ydb::Table::CreateTableRequest request;
            auto* index = request.add_indexes();
            index->set_name("vidx");
            if (prefixed) {
                index->add_index_columns("scope");
            }
            index->add_index_columns("embedding");
            auto* tree = hnsw
                ? index->mutable_global_hnsw_index()->mutable_vector_settings()
                : index->mutable_global_vector_kmeans_tree_index()->mutable_vector_settings();
            tree->set_levels(1);
            tree->set_clusters(hnsw ? 1 : 2);
            tree->set_overlap_clusters(1);
            tree->set_overlap_ratio(0.25);
            tree->set_adaptive_clusters(true);
            tree->set_autoupdate(false);
            auto* vector = tree->mutable_settings();
            vector->set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT);
            vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
            vector->set_vector_dimension(200);
            if (hnsw) {
                vector->set_min_rows(0);
                vector->set_m(24);
                vector->set_ef_construction(300);
                vector->set_delta_rows(1ULL << 40);
            }

            NKikimrSchemeOp::TIndexedTableCreationConfig converted;
            Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(FillIndexDescription(converted, request, false, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(converted.IndexDescriptionSize(), 1);
            const auto& internal = converted.GetIndexDescription(0);
            UNIT_ASSERT_VALUES_EQUAL(internal.GetType(), hnsw
                ? NKikimrSchemeOp::EIndexTypeGlobalHnsw
                : NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree);
            UNIT_ASSERT_VALUES_EQUAL(internal.HasHnswIndexDescription(), hnsw);
            UNIT_ASSERT_VALUES_EQUAL(internal.HasVectorIndexKmeansTreeDescription(), !hnsw);
            UNIT_ASSERT_VALUES_EQUAL(internal.IndexImplTableDescriptionsSize(), prefixed ? 3 : 2);

            NKikimrSchemeOp::TTableDescription table;
            auto* stored = table.AddTableIndexes();
            stored->SetName(internal.GetName());
            stored->SetType(internal.GetType());
            stored->SetState(NKikimrSchemeOp::EIndexStateReady);
            *stored->MutableKeyColumnNames() = internal.GetKeyColumnNames();
            if (hnsw) {
                *stored->MutableHnswIndexDescription() = internal.GetHnswIndexDescription();
            } else {
                *stored->MutableVectorIndexKmeansTreeDescription() = internal.GetVectorIndexKmeansTreeDescription();
            }
            *stored->MutableIndexImplTableDescriptions() = internal.GetIndexImplTableDescriptions();
            Ydb::Table::DescribeTableResult described;
            FillIndexDescription(described, table);
            UNIT_ASSERT_VALUES_EQUAL(described.indexes_size(), 1);
            const auto& actual = described.indexes(0);
            UNIT_ASSERT_VALUES_EQUAL(actual.has_global_hnsw_index(), hnsw);
            UNIT_ASSERT_VALUES_EQUAL(actual.has_global_vector_kmeans_tree_index(), !hnsw);
            const auto& actualSettings = hnsw
                ? actual.global_hnsw_index().vector_settings()
                : actual.global_vector_kmeans_tree_index().vector_settings();
            UNIT_ASSERT_VALUES_EQUAL(actualSettings.SerializeAsString(), tree->SerializeAsString());
        }
    }

    Y_UNIT_TEST(HnswIndexDescriptionRoundTrip) {
        CheckVectorIndexDescriptionRoundTrip(true);
    }

    Y_UNIT_TEST(KMeansIndexDescriptionRoundTrip) {
        CheckVectorIndexDescriptionRoundTrip(false);
    }

>>>>>>> 8f0590b67f0 (Support encryption for materialized indexes  (#58317))
    Y_UNIT_TEST(IndexDescriptionLocalBloomFilter) {
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(
            static_cast<TFillIndexDescFn>(&FillIndexDescription), R"(
TableIndexes {
  Name: "bloom_idx"
  Type: EIndexTypeLocalBloomFilter
  State: EIndexStateReady
  KeyColumnNames: "data"
  BloomFilterDescription {
    FalsePositiveProbability: 0.05
  }
})", R"(
indexes {
  name: "bloom_idx"
  index_columns: "data"
  status: STATUS_READY
  local_bloom_filter_index {
    false_positive_probability: 0.05
  }
})");
    }

    Y_UNIT_TEST(IndexDescriptionLocalBloomNgramFilter) {
        Test<NKikimrSchemeOp::TTableDescription, Ydb::Table::DescribeTableResult>(
            static_cast<TFillIndexDescFn>(&FillIndexDescription), R"(
TableIndexes {
  Name: "ngram_idx"
  Type: EIndexTypeLocalBloomNgramFilter
  State: EIndexStateReady
  KeyColumnNames: "text_col"
  BloomNGrammFilterDescription {
    NGrammSize: 3
    HashesCount: 2
    FilterSizeBytes: 512
    RecordsCount: 1024
    CaseSensitive: true
  }
})", R"(
indexes {
  name: "ngram_idx"
  index_columns: "text_col"
  status: STATUS_READY
  local_bloom_ngram_filter_index {
    ngram_size: 3
    case_sensitive: true
  }
})");
    }

    Y_UNIT_TEST(BloomFilterAlterTableReportsInvalidPath) {
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table/");
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;

        UNIT_ASSERT(!BuildAlterTableBloomFilterModifyScheme(&request, &result, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error, "wrong path format '/Root/Table/'");
    }

    Y_UNIT_TEST(ColumnTableAlterReportsInvalidPath) {
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table/");
        request.add_add_columns();
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;

        UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, NYql::TKikimrTableMetadataPtr{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error, "wrong path format '/Root/Table/'");
    }

} // ConvertTableDescription

} // NKikimr
