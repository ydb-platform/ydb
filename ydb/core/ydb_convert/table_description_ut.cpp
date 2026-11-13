#include "table_description.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/tablet_flat/bloom_filter_defaults.h>
#include <ydb/core/testlib/actor_helpers.h>

#include <google/protobuf/text_format.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>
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
<<<<<<< HEAD
        UNIT_ASSERT(!BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "must not exceed");
=======
        UNIT_ASSERT_C(FillColumnDescription(result, columns, status, error), error);
        UNIT_ASSERT(result.GetColumns(0).HasDefaultFromLiteral());
        UNIT_ASSERT(result.GetColumns(0).GetDefaultFromLiteral().value().has_int32_value());
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumns(0).GetDefaultFromLiteral().value().int32_value(), 0);
        UNIT_ASSERT(result.GetColumns(1).HasDefaultFromLiteral());
        UNIT_ASSERT(result.GetColumns(1).GetDefaultFromLiteral().value().has_bytes_value());
        UNIT_ASSERT_VALUES_EQUAL(result.GetColumns(1).GetDefaultFromLiteral().value().bytes_value(), "");
    }

    Y_UNIT_TEST(PublicNullDefaultsColumnTableCreateAndAdd) {
        TActorSystemStub actorSystem;
        for (const bool notNull : {false, true}) {
            google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
            *columns.Add() = NullDefaultColumn("type_id: INT32", notNull, true);
            NKikimrSchemeOp::TColumnTableDescription created;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(FillColumnDescription(created, columns, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(created.GetSchema().GetColumns(0).GetNotNull(), notNull);
            NKikimrSchemeOp::TAlterColumnTable altered;
            UNIT_ASSERT_C(FillColumnDescription(altered, columns, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(altered.GetAlterSchema().AddColumnsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(altered.GetAlterSchema().GetAddColumns(0).GetNotNull(), notNull);
        }
    }

    Y_UNIT_TEST(PublicColumnTablesRejectDefaultChanges) {
        TActorSystemStub actorSystem;
        for (const bool drop : {false, true}) {
            Ydb::Table::AlterTableRequest request;
            request.set_path("/Root/Table");
            auto& column = *request.add_alter_columns();
            column = NullDefaultColumn("type_id: INT32", false, true);
            column.clear_type();
            column.clear_not_null();
            if (drop) {
                column.set_empty_default(NProtoBuf::NULL_VALUE);
            }
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "Default values are not supported in column tables");
        }
    }

    Y_UNIT_TEST(ColumnTableNullabilityFromType) {
        TActorSystemStub actorSystem;

        google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
        {
            // not_null is not set: NOT NULL is inferred from the non-optional type, as for row tables
            auto& column = *columns.Add();
            column.set_name("key");
            column.mutable_type()->set_type_id(Ydb::Type::INT64);
        }
        {
            auto& column = *columns.Add();
            column.set_name("value");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
        }
        {
            auto& column = *columns.Add();
            column.set_name("explicit_not_null");
            column.mutable_type()->set_type_id(Ydb::Type::UINT32);
            column.set_not_null(true);
        }
        {
            auto& column = *columns.Add();
            column.set_name("explicit_nullable");
            column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);
            column.set_not_null(false);
        }

        NKikimrSchemeOp::TColumnTableDescription result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillColumnDescription(result, columns, status, error), error);

        const auto& schema = result.GetSchema();
        UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetName(), "key");
        UNIT_ASSERT(schema.GetColumns(0).GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetName(), "value");
        UNIT_ASSERT(!schema.GetColumns(1).GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(2).GetName(), "explicit_not_null");
        UNIT_ASSERT(schema.GetColumns(2).GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(3).GetName(), "explicit_nullable");
        UNIT_ASSERT(!schema.GetColumns(3).GetNotNull());
    }

    Y_UNIT_TEST(ColumnTableRejectsInconsistentNullability) {
        TActorSystemStub actorSystem;

        const auto check = [](const bool optionalType, const bool notNull) {
            google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
            auto& column = *columns.Add();
            column.set_name("value");
            if (optionalType) {
                column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT32);
            } else {
                column.mutable_type()->set_type_id(Ydb::Type::INT32);
            }
            column.set_not_null(notNull);

            NKikimrSchemeOp::TColumnTableDescription result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!FillColumnDescription(result, columns, status, error));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "Not consistent column type and not_null option for column: value");
        };

        check(/* optionalType */ true, /* notNull */ true);
        check(/* optionalType */ false, /* notNull */ false);
    }

    Y_UNIT_TEST(ColumnTablesRejectSetNotNull) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableSetColumnConstraint(true);

        const auto check = [](auto request) {
            request.set_path("/Root/Table");
            request.add_set_not_null()->set_column_name("value");
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;

            UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
            UNIT_ASSERT_VALUES_EQUAL(error, "SET NOT NULL is not supported for column tables");
            UNIT_ASSERT(!result.HasOperationType());
            UNIT_ASSERT(!result.HasAlterColumnTable());
        };

        check(Ydb::Table::AlterTableRequest{});
        check(NKikimrKqp::TKqpAlterTableRequest{});
>>>>>>> d33a0e682f7 (Nullable pk preparation (#57974))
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

    using TFillIndexDescFn = void(*)(Ydb::Table::DescribeTableResult&, const NKikimrSchemeOp::TTableDescription&, bool);

    Y_UNIT_TEST(IndexDescriptionPreservesLogicalSchemaWithMissingImplTables) {
        using namespace NKikimrSchemeOp;
        const std::pair<EIndexType, int> cases[] = {
            {EIndexTypeGlobal, 1},
            {EIndexTypeGlobalAsync, 1},
            {EIndexTypeGlobalUnique, 1},
            {EIndexTypeGlobalVectorKmeansTree, 2},
            {EIndexTypeGlobalVectorKmeansTree, 3},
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
            if (type == EIndexTypeGlobalVectorKmeansTree && implTables == 3) {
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

    Y_UNIT_TEST(RestorePhysicalBloomFilterPrefixesAndGlobalIndex) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest request;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            columns { name: "k1" type { optional_type { item { type_id: UINT64 } } } }
            columns { name: "k2" type { optional_type { item { type_id: UINT64 } } } }
            columns { name: "k3" type { optional_type { item { type_id: UINT64 } } } }
            primary_key: ["k1", "k2", "k3"]
            key_bloom_filter: DISABLED
            indexes { name: "idx_bloom_1" index_columns: "k1" local_bloom_filter_index {} }
            indexes { name: "by_k3" index_columns: "k3" global_index {} }
            indexes { name: "idx_bloom_2" index_columns: ["k1", "k2"] local_bloom_filter_index { false_positive_probability: 0.05 } }
        )", &request));

        NKikimrSchemeOp::TModifyScheme scheme;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillTableDescription(scheme, request, TTableProfiles{}, status, error, true), error);
        auto& indexed = *scheme.MutableCreateIndexedTable();
        UNIT_ASSERT_C(FillIndexDescription(indexed, request, false, status, error, true /* physicalBloomOnly */), error);
        RestoreRowTableBloomFilterSettings(*indexed.MutableTableDescription(), request);

        const auto& config = indexed.GetTableDescription().GetPartitionConfig();
        UNIT_ASSERT(config.HasEnableFilterByKey());
        UNIT_ASSERT(!config.GetEnableFilterByKey());
        UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetPrefixLength(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), NTable::DefaultBloomFilterFpp);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(1).GetPrefixLength(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(1).GetFalsePositiveProbability(), 0.05);
        UNIT_ASSERT_VALUES_EQUAL(indexed.IndexDescriptionSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(indexed.GetIndexDescription(0).GetName(), "by_k3");
        UNIT_ASSERT_VALUES_EQUAL(indexed.GetIndexDescription(0).GetType(), NKikimrSchemeOp::EIndexTypeGlobal);

        // Even a matching probability cannot disambiguate two named indexes of the same length.
        auto* alias = request.add_indexes();
        alias->set_name("idx_bloom_1_1");
        alias->add_index_columns("k1");
        alias->mutable_local_bloom_filter_index();
        RestoreRowTableBloomFilterSettings(*indexed.MutableTableDescription(), request);
        UNIT_ASSERT_VALUES_EQUAL(config.ByKeyFilterPrefixesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetPrefixLength(), 2);
        UNIT_ASSERT_VALUES_EQUAL(config.GetByKeyFilterPrefixes(0).GetFalsePositiveProbability(), 0.05);
    }

    Y_UNIT_TEST(RestoreSkipsInvalidLegacyBloomFilters) {
        Ydb::Table::CreateTableRequest request;
        request.add_primary_key("key");
        auto* index = request.add_indexes();
        index->add_index_columns("key");
        index->mutable_local_bloom_filter_index();
        const auto checkSkipped = [&] {
            NKikimrSchemeOp::TTableDescription restored;
            RestoreRowTableBloomFilterSettings(restored, request);
            UNIT_ASSERT_VALUES_EQUAL_C(restored.GetPartitionConfig().ByKeyFilterPrefixesSize(), 0, index->ShortDebugString());
        };
        for (const char* name : {"by_key", "idx_bloom_", "idx_bloom_0", "idx_bloom_01", "idx_bloom_1x", "idx_bloom_2",
                "idx_bloom_1_", "idx_bloom_1_0", "idx_bloom_1_01", "idx_bloom_1_2_3"}) {
            index->set_name(name);
            checkSkipped();
        }
        index->set_name("idx_bloom_1");
        index->set_index_columns(0, "value");
        checkSkipped();
        index->set_index_columns(0, "key");
        index->add_data_columns("value");
        checkSkipped();
        index->clear_data_columns();
        for (double fpp : {1.0, 1e-50, 0.999999999}) {
            index->mutable_local_bloom_filter_index()->set_false_positive_probability(fpp);
            checkSkipped();
        }
    }

    Y_UNIT_TEST(BloomFilterCopyUsesPhysicalSettings) {
        NKikimrSchemeOp::TTableDescription table;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            KeyColumnNames: ["k1", "k2"]
            TableIndexes { Name: "by_key" Type: EIndexTypeLocalBloomFilter KeyColumnNames: "k1"
                State: EIndexStateReady BloomFilterDescription { FalsePositiveProbability: 0.01 } }
            TableIndexes { Name: "idx_bloom_2" Type: EIndexTypeLocalBloomFilter KeyColumnNames: ["k1", "k2"]
                State: EIndexStateReady BloomFilterDescription { FalsePositiveProbability: 0.03 } }
            PartitionConfig { ByKeyFilterPrefixes { PrefixLength: 1 FalsePositiveProbability: 0.05 } }
        )", &table));

        Ydb::Table::DescribeTableResult described;
        FillIndexDescription(described, table);
        UNIT_ASSERT_VALUES_EQUAL(described.indexes_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(described.indexes(0).name(), "by_key");

        Ydb::Table::CreateTableRequest exported;
        FillIndexDescription(exported, table, true /* physicalBloomOnly */);
        UNIT_ASSERT_VALUES_EQUAL(exported.indexes_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(exported.indexes(0).name(), "idx_bloom_1");
        UNIT_ASSERT_VALUES_EQUAL(exported.indexes(0).local_bloom_filter_index().false_positive_probability(), 0.05);
    }

    Y_UNIT_TEST(BloomFilterNamesWithSequences) {
        NKikimrSchemeOp::TTableDescription table;
        table.AddKeyColumnNames("k1");
        table.AddKeyColumnNames("k2");
        table.AddSequences()->SetName("idx_bloom_1");
        table.AddSequences()->SetName("idx_bloom_1_1");
        table.AddSequences()->SetName("idx_bloom_1_3");
        table.AddSequences()->SetName("idx_bloom_2");
        auto* config = table.MutablePartitionConfig();
        config->AddByKeyFilterPrefixes()->SetPrefixLength(2);
        config->AddByKeyFilterPrefixes()->SetPrefixLength(1);

        Ydb::Table::CreateTableRequest exported;
        FillIndexDescription(exported, table, true /* physicalBloomOnly */);
        TMap<int, TString> names;
        for (const auto& index : exported.indexes()) {
            names[index.index_columns_size()] = index.name();
        }
        UNIT_ASSERT_VALUES_EQUAL(names.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(names.at(1), "idx_bloom_1_2");
        UNIT_ASSERT_VALUES_EQUAL(names.at(2), "idx_bloom_2_1");

        exported.mutable_primary_key()->CopyFrom(table.GetKeyColumnNames());
        NKikimrSchemeOp::TTableDescription restored;
        RestoreRowTableBloomFilterSettings(restored, exported);
        const auto& prefixes = restored.GetPartitionConfig().GetByKeyFilterPrefixes();
        UNIT_ASSERT_VALUES_EQUAL(prefixes.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(0).GetPrefixLength(), 1);
        UNIT_ASSERT_VALUES_EQUAL(prefixes.Get(1).GetPrefixLength(), 2);
    }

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
})", false /* physicalBloomOnly */);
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
})", false /* physicalBloomOnly */);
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
