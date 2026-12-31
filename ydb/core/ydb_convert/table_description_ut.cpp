#include "column_families.h"
#include "table_description.h"

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <google/protobuf/text_format.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>
#include <util/string/strip.h>

#include <optional>

namespace NKikimr {

namespace {

Ydb::Table::ColumnMeta NullDefaultColumn(const TString& typeText, bool notNull, bool optionalLiteral) {
    Ydb::Type type;
    UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(typeText, &type));
    Ydb::Table::ColumnMeta column;
    column.set_name("value");
    column.set_not_null(notNull);
    if (!notNull && !type.has_pg_type()) {
        *column.mutable_type()->mutable_optional_type()->mutable_item() = type;
    } else {
        *column.mutable_type() = type;
    }
    if (optionalLiteral && !type.has_pg_type()) {
        *column.mutable_from_literal()->mutable_type()->mutable_optional_type()->mutable_item() = type;
    } else {
        *column.mutable_from_literal()->mutable_type() = type;
    }
    column.mutable_from_literal()->mutable_value()->set_null_flag_value(NProtoBuf::NULL_VALUE);
    return column;
}

}

Y_UNIT_TEST_SUITE(ConvertTableDescription) {
    Y_UNIT_TEST_TWIN(DescribeTableProjectsCoolingPolicy, WithDelete) {
        NKikimrSchemeOp::TTableDescription schema;
        auto* column = schema.AddColumns();
        column->SetId(1);
        column->SetName("created");
        column->SetType("Timestamp");
        auto* ttl = schema.MutableTTLSettings()->MutableEnabled();
        ttl->SetColumnName("created");
        ttl->SetColumnUnit(NKikimrSchemeOp::TTTLSettings::UNIT_AUTO);
        auto* move = ttl->AddTiers();
        move->SetApplyAfterSeconds(3600);
        move->MutableMoveToTier()->SetTierName("archive");
        if constexpr (WithDelete) {
            auto* deletion = ttl->AddTiers();
            deletion->SetApplyAfterSeconds(86400);
            deletion->MutableDelete();
        }
        const auto original = schema.SerializeAsString();

        Ydb::Table::DescribeTableResult described;
        NKikimrMiniKQL::TType splitKeyType;
        FillColumnDescription(described, splitKeyType, schema);
        UNIT_ASSERT_VALUES_EQUAL(described.columns_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(described.has_ttl_settings(), WithDelete);
        if constexpr (WithDelete) {
            UNIT_ASSERT(described.ttl_settings().has_date_type_column());
            UNIT_ASSERT_VALUES_EQUAL(described.ttl_settings().date_type_column().column_name(), "created");
            UNIT_ASSERT_VALUES_EQUAL(described.ttl_settings().date_type_column().expire_after_seconds(), 86400);
        }
        UNIT_ASSERT_VALUES_EQUAL(schema.SerializeAsString(), original);

        // The same projection must not silently drop cooling settings from a dump.
        Ydb::Table::CreateTableRequest exported;
        UNIT_ASSERT_EXCEPTION(FillColumnDescription(exported, splitKeyType, schema), yexception);
    }

    Y_UNIT_TEST_TWIN(DescribeTablePreservesDeleteTtl, Legacy) {
        NKikimrSchemeOp::TTableDescription schema;
        auto* ttl = schema.MutableTTLSettings()->MutableEnabled();
        ttl->SetColumnName("created");
        ttl->SetColumnUnit(NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS);
        if constexpr (Legacy) {
            ttl->SetExpireAfterSeconds(7200);
        } else {
            auto* deletion = ttl->AddTiers();
            deletion->SetApplyAfterSeconds(7200);
            deletion->MutableDelete();
        }
        Ydb::Table::DescribeTableResult result;
        NKikimrMiniKQL::TType splitKeyType;
        FillColumnDescription(result, splitKeyType, schema);
        UNIT_ASSERT(result.has_ttl_settings());
        const auto& settings = result.ttl_settings().value_since_unix_epoch();
        UNIT_ASSERT_VALUES_EQUAL(settings.column_name(), "created");
        UNIT_ASSERT_VALUES_EQUAL(settings.expire_after_seconds(), 7200);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(settings.column_unit()),
            static_cast<int>(Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_SECONDS));
    }

    Y_UNIT_TEST(GeneratedExpressionWireCompatibility) {
        // Serialized by the old schema: ExprText=1, dependencies=2, Stored=3.
        const TString wire("\x0a\x05" "a + 1" "\x12\x01" "a" "\x18\x01", 12);
        NKikimrSchemeOp::TDefaultExpressionColumnDescription scheme;
        UNIT_ASSERT(scheme.ParseFromString(wire));
        UNIT_ASSERT_VALUES_EQUAL(scheme.GetExprText(), "a + 1");
        UNIT_ASSERT_VALUES_EQUAL(scheme.DependencyColumnNamesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheme.GetDependencyColumnNames(0), "a");
        UNIT_ASSERT(scheme.GetStored());
        UNIT_ASSERT(!scheme.GetWritable());
        UNIT_ASSERT(!scheme.HasExprTextVersion());
        UNIT_ASSERT_VALUES_EQUAL(scheme.GetExprTextVersion(), 1u);

        NKikimrKqp::TDefaultExpression metadata;
        UNIT_ASSERT(metadata.ParseFromString(wire));
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetExprText(), "a + 1");
        UNIT_ASSERT_VALUES_EQUAL(metadata.DependenciesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetDependencies(0), "a");
        UNIT_ASSERT(metadata.GetStored());
        UNIT_ASSERT(!metadata.GetWritable());
        UNIT_ASSERT(!metadata.HasExprTextVersion());
        UNIT_ASSERT_VALUES_EQUAL(metadata.GetExprTextVersion(), 1u);
    }

    Y_UNIT_TEST_TWIN(DescribeTableBuildingColumns, Finalized) {
        NKikimrSchemeOp::TTableDescription schema;
        const auto addColumn = [&](ui32 id, const TString& name, bool building) {
            auto* column = schema.AddColumns();
            column->SetId(id);
            column->SetName(name);
            column->SetType("Uint32");
            column->SetIsBuildInProgress(building && !Finalized);
            return column;
        };
        addColumn(1, "key", false)->SetNotNull(true);
        auto* extra = addColumn(2, "extra", true);
        extra->MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::UINT32);
        extra->MutableDefaultFromLiteral()->mutable_value()->set_uint32_value(42);
        addColumn(3, "value", false);
        auto* other = addColumn(4, "other", true);
        other->MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::UINT32);
        other->MutableDefaultFromLiteral()->mutable_value()->set_uint32_value(73);
        schema.AddKeyColumnIds(1);

        Ydb::Table::DescribeTableResult result;
        NKikimrMiniKQL::TType splitKeyType;
        FillColumnDescription(result, splitKeyType, schema);

        UNIT_ASSERT_VALUES_EQUAL(result.columns_size(), Finalized ? 4 : 2);
        UNIT_ASSERT_VALUES_EQUAL(result.columns(0).name(), "key");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(result.columns(0).type().type_id()), static_cast<int>(Ydb::Type::UINT32));
        const auto& value = result.columns(Finalized ? 2 : 1);
        UNIT_ASSERT_VALUES_EQUAL(value.name(), "value");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(value.type().optional_type().item().type_id()), static_cast<int>(Ydb::Type::UINT32));
        if constexpr (Finalized) {
            UNIT_ASSERT_VALUES_EQUAL(result.columns(1).name(), "extra");
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(result.columns(1).from_literal().type().type_id()), static_cast<int>(Ydb::Type::UINT32));
            UNIT_ASSERT_VALUES_EQUAL(result.columns(1).from_literal().value().uint32_value(), 42);
            UNIT_ASSERT_VALUES_EQUAL(result.columns(3).name(), "other");
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(result.columns(3).from_literal().type().type_id()), static_cast<int>(Ydb::Type::UINT32));
            UNIT_ASSERT_VALUES_EQUAL(result.columns(3).from_literal().value().uint32_value(), 73);
        }
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetIsBuildInProgress(), !Finalized);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(3).GetIsBuildInProgress(), !Finalized);
    }

    NKikimrSchemeOp::TModifyScheme BuildInternalAlter(const NKikimrKqp::TKqpAlterTableRequest& request) {
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error), error);
        return result;
    }

    Y_UNIT_TEST(InternalDefaultExpressionPreservesMetadata) {
        TActorSystemStub actorSystem;
        NKikimrKqp::TKqpAlterTableRequest request;
        request.set_path("/Root/Table");
        auto& column = *request.add_alter_columns();
        column.SetName("value");
        column.SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION);
        auto& expression = *column.MutableDefaultFromExpression();
        expression.SetExprText("RandomNumber(1)");
        expression.SetStored(true);
        expression.SetWritable(true);

        const auto scheme = BuildInternalAlter(request);
        const auto& columns = scheme.GetAlterTable().GetColumns();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 1);
        const auto& altered = columns[0];
        UNIT_ASSERT_VALUES_EQUAL(altered.GetName(), "value");
        UNIT_ASSERT_C(!altered.HasType() && !altered.HasNotNull(), altered.DebugString());
        UNIT_ASSERT(altered.HasDefaultFromExpression());
        const auto& result = altered.GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(result.GetExprText(), "RandomNumber(1)");
        UNIT_ASSERT(result.GetStored());
        UNIT_ASSERT(result.GetWritable());
        UNIT_ASSERT_VALUES_EQUAL(result.DependencyColumnNamesSize(), 0);
    }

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

    Y_UNIT_TEST_TWIN(ShouldPassOnlyRequestedTopicMaxWhenKeyRangeEnabled, MaxRequested) {
        // given
        TActorSystemStub actorSystem;
        AppData()->FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table");
        auto& changefeed = *request.add_add_changefeeds();
        changefeed.set_name("feed");
        changefeed.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        changefeed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        auto& settings = *changefeed.mutable_topic_partitioning_settings();
        if (MaxRequested) {
            settings.set_max_active_partitions(10);
        }

        // when
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        const bool accepted = BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error);

        // then
        UNIT_ASSERT_C(accepted, error);
        const auto& stream = result.GetCreateCdcStream();
        UNIT_ASSERT(!stream.HasTopicAutoPartitioning());
        UNIT_ASSERT_VALUES_EQUAL(stream.HasMaxPartitionCount(), MaxRequested);
        UNIT_ASSERT_VALUES_EQUAL(stream.GetMaxPartitionCount(), MaxRequested ? 10 : 0);
    }

    Y_UNIT_TEST(ShouldPassDisabledTopicAutoPartitioningWhenKeyRangeEnabled) {
        // given
        TActorSystemStub actorSystem;
        AppData()->FeatureFlags.SetEnableCdcKeyRangePartitioning(true);
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/Table");
        auto& changefeed = *request.add_add_changefeeds();
        changefeed.set_name("feed");
        changefeed.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        changefeed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        changefeed.mutable_topic_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(
            Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_DISABLED);

        // when
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        const bool accepted = BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error);

        // then
        UNIT_ASSERT_C(accepted, error);
        const auto& stream = result.GetCreateCdcStream();
        UNIT_ASSERT(stream.HasTopicAutoPartitioning());
        UNIT_ASSERT(!stream.GetTopicAutoPartitioning());
    }

    Y_UNIT_TEST(InternalGeneratedColumnPreservesExpression) {
        TActorSystemStub actorSystem;
        for (const bool stored : {false, true}) {
            NKikimrKqp::TKqpAlterTableRequest request;
            request.set_path("/Root/Table");
            auto& column = *request.add_add_columns();
            column.SetName("generated");
            column.SetType("Int32");
            column.SetTypeId(NScheme::NTypeIds::Int32);
            column.SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION);
            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetExprText("a + 1");
            expression.SetExprTextVersion(2);
            expression.AddDependencies("a");
            expression.SetStored(stored);

            const auto scheme = BuildInternalAlter(request);
            UNIT_ASSERT_VALUES_EQUAL(scheme.GetAlterTable().ColumnsSize(), 1);
            const auto& result = scheme.GetAlterTable().GetColumns(0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetName(), "generated");
            UNIT_ASSERT_C(result.HasDefaultFromExpression(), result.DebugString());
            const auto& generated = result.GetDefaultFromExpression();
            UNIT_ASSERT_VALUES_EQUAL(generated.GetExprText(), "a + 1");
            UNIT_ASSERT(generated.HasExprTextVersion());
            UNIT_ASSERT_VALUES_EQUAL(generated.GetExprTextVersion(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(generated.DependencyColumnNamesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumnNames(0), "a");
            UNIT_ASSERT_VALUES_EQUAL(generated.GetStored(), stored);
        }
    }

    Y_UNIT_TEST(InternalAlterDefaultsPreserveNullability) {
        TActorSystemStub actorSystem;
        NKikimrKqp::TKqpAlterTableRequest request;
        request.set_path("/Root/Dir/Table");
        using TColumn = NKikimrKqp::TKqpColumnMetadataProto;

        auto& literal = *request.add_alter_columns();
        literal.SetName("literal");
        literal.SetDefaultKind(TColumn::DEFAULT_KIND_LITERAL);
        literal.MutableDefaultFromLiteral()->mutable_type()->set_type_id(Ydb::Type::INT32);
        literal.MutableDefaultFromLiteral()->mutable_value()->set_int32_value(42);
        auto& relative = *request.add_alter_columns();
        relative.SetName("relative");
        relative.SetDefaultKind(TColumn::DEFAULT_KIND_SEQUENCE);
        relative.SetDefaultFromSequence("sequence");
        auto& absolute = *request.add_alter_columns();
        absolute.SetName("absolute");
        absolute.SetDefaultKind(TColumn::DEFAULT_KIND_SEQUENCE);
        absolute.SetDefaultFromSequence("/Root/Other/sequence");
        auto& clear = *request.add_alter_columns();
        clear.SetName("clear");
        clear.SetDefaultKind(TColumn::DEFAULT_KIND_NULL);
        auto& unchanged = *request.add_alter_columns();
        unchanged.SetName("unchanged");
        unchanged.AddFamily("family");
        auto& nullable = *request.add_alter_columns();
        nullable.SetName("nullable");
        nullable.SetNotNull(false);

        const auto result = BuildInternalAlter(request);
        UNIT_ASSERT_VALUES_EQUAL(result.GetWorkingDir(), "/Root/Dir");
        const auto& columns = result.GetAlterTable().GetColumns();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 6);
        UNIT_ASSERT_VALUES_EQUAL(columns[0].GetDefaultFromLiteral().value().int32_value(), 42);
        UNIT_ASSERT_VALUES_EQUAL(columns[1].GetDefaultFromSequence(), "/Root/Dir/sequence");
        UNIT_ASSERT_VALUES_EQUAL(columns[2].GetDefaultFromSequence(), "/Root/Other/sequence");
        UNIT_ASSERT(columns[3].HasEmptyDefault());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(columns[4].DefaultValue_case()),
            static_cast<int>(NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET));
        UNIT_ASSERT_VALUES_EQUAL(columns[4].GetFamilyName(), "family");
        for (size_t i = 0; i < 5; ++i) {
            UNIT_ASSERT_C(!columns[i].HasNotNull(), columns[i].DebugString());
            UNIT_ASSERT_C(!columns[i].HasType(), columns[i].DebugString());
        }
        UNIT_ASSERT(columns[5].HasNotNull());
        UNIT_ASSERT(!columns[5].GetNotNull());
    }

    Y_UNIT_TEST(InternalAddedColumnTypesAndMixedSettings) {
        TActorSystemStub actorSystem;
        NKikimrKqp::TKqpAlterTableRequest request;
        request.set_path("/Root/Table");
        auto& decimal = *request.add_add_columns();
        decimal.SetName("amount");
        decimal.SetType("Decimal(22,9)");
        decimal.SetTypeId(NScheme::NTypeIds::Decimal);
        decimal.MutableTypeInfo()->SetDecimalPrecision(22);
        decimal.MutableTypeInfo()->SetDecimalScale(9);
        decimal.AddFamily("family");
        auto& pg = *request.add_add_columns();
        pg.SetName("text");
        pg.SetType("pgvarchar");
        pg.SetTypeId(NScheme::NTypeIds::Pg);
        pg.MutableTypeInfo()->SetPgTypeId(1043);
        pg.MutableTypeInfo()->SetPgTypeMod("(32)");
        request.add_add_column_families()->set_name("family");
        request.set_set_key_bloom_filter(Ydb::FeatureFlag::ENABLED);
        request.mutable_drop_ttl_settings();
        request.add_drop_columns("old");

        const auto result = BuildInternalAlter(request);
        const auto& table = result.GetAlterTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetType(), "Decimal(22,9)");
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetTypeInfo().GetDecimalPrecision(), 22);
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetTypeInfo().GetDecimalScale(), 9);
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetFamilyName(), "family");
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(1).GetTypeInfo().GetPgTypeId(), 1043);
        UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(1).GetTypeInfo().GetPgTypeMod(), "(32)");
        UNIT_ASSERT(table.GetPartitionConfig().GetEnableFilterByKey());
        UNIT_ASSERT(table.GetTTLSettings().HasDisabled());
        UNIT_ASSERT_VALUES_EQUAL(table.GetDropColumns(0).GetName(), "old");
    }

    Y_UNIT_TEST(InternalSqlColumnTypes) {
        NYql::TExprContext context;
        NKikimrKqp::TKqpColumnMetadataProto decimal;
        TString error;
        UNIT_ASSERT_C(NYql::SetColumnType(
            context.MakeType<NYql::TDataExprParamsType>(NYql::NUdf::EDataSlot::Decimal, "22", "9"),
            false, decimal, error), error);
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetType(), "Decimal(22,9)");
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetTypeId(), NScheme::NTypeIds::Decimal);
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetTypeInfo().GetDecimalPrecision(), 22);
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetTypeInfo().GetDecimalScale(), 9);
        UNIT_ASSERT(decimal.HasNotNull());
        UNIT_ASSERT(!decimal.GetNotNull());

        NKikimrKqp::TKqpColumnMetadataProto pg;
        UNIT_ASSERT_C(NYql::SetColumnType(context.MakeType<NYql::TPgExprType>(1043), false, pg, error), error);
        UNIT_ASSERT_VALUES_EQUAL(pg.GetTypeId(), NScheme::NTypeIds::Pg);
        UNIT_ASSERT_VALUES_EQUAL(pg.GetTypeInfo().GetPgTypeId(), 1043);
        UNIT_ASSERT(!pg.GetNotNull());
    }

    Y_UNIT_TEST(PublicAddedColumnNullabilityValidation) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableNotNullColumns(true);
        google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
        auto& column = *columns.Add();
        column.set_name("value");
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT32);
        column.set_not_null(true);
        NKikimrSchemeOp::TTableDescription result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!FillColumnDescription(result, columns, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "Not consistent column type and not_null option");
    }

    Y_UNIT_TEST(PublicNullDefaultsCreateAndAddColumns) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableNotNullColumns(true);
        for (const TString type : {"type_id: INT32", "type_id: STRING",
            "decimal_type { precision: 22 scale: 9 }", "pg_type { type_name: 'pgtext' oid: 25 }"})
        {
            for (const bool notNull : {false, true}) {
                for (const bool optionalLiteral : {false, true}) {
                    google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
                    *columns.Add() = NullDefaultColumn(type, notNull, optionalLiteral);
                    columns.Mutable(0)->set_family("family");
                    NKikimrSchemeOp::TTableDescription result;
                    auto status = Ydb::StatusIds::SUCCESS;
                    TString error;
                    UNIT_ASSERT_C(FillColumnDescription(result, columns, status, error), error);
                    UNIT_ASSERT_VALUES_EQUAL(result.ColumnsSize(), 1);
                    const auto& column = result.GetColumns(0);
                    UNIT_ASSERT_C(!column.HasDefaultFromLiteral(), column.DebugString());
                    UNIT_ASSERT_VALUES_EQUAL(column.GetNotNull(), notNull);
                    UNIT_ASSERT_VALUES_EQUAL(column.GetFamilyName(), "family");
                    UNIT_ASSERT_VALUES_EQUAL(column.GetName(), "value");
                }
            }
        }
    }

    Y_UNIT_TEST(PublicNullDefaultsAlterColumns) {
        TActorSystemStub actorSystem;
        for (const bool optionalLiteral : {false, true}) {
            Ydb::Table::AlterTableRequest request;
            request.set_path("/Root/Table");
            auto& column = *request.add_alter_columns();
            column = NullDefaultColumn("type_id: INT32", false, optionalLiteral);
            column.clear_type();
            column.clear_not_null();
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterTableModifyScheme(&request, &result, TTableProfiles{}, TPathId{}, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(result.GetAlterTable().ColumnsSize(), 1);
            const auto& altered = result.GetAlterTable().GetColumns(0);
            UNIT_ASSERT_C(altered.HasEmptyDefault(), altered.DebugString());
            UNIT_ASSERT(!altered.HasDefaultFromLiteral());
            UNIT_ASSERT(!altered.HasNotNull());
            UNIT_ASSERT(!altered.HasType());
        }
    }

    struct TExpressionTableSchemas {
        NKikimrSchemeOp::TTableDescription Source;
        Ydb::Table::CreateTableRequest Request;
    };

    TExpressionTableSchemas MakeExpressionTableSchemas() {
        TExpressionTableSchemas schemas;
        auto& key = *schemas.Source.AddColumns();
        key.SetName("key");
        key.SetId(1);
        key.SetType("Uint64");
        schemas.Source.AddKeyColumnIds(1);
        schemas.Source.AddKeyColumnNames("key");

        enum class EExpressionKind {
            Default,
            Stored,
            Virtual,
        };
        const auto addExpression = [&](const char* name, const char* text, EExpressionKind kind) -> NKikimrSchemeOp::TColumnDescription& {
            auto& column = *schemas.Source.AddColumns();
            column.SetName(name);
            column.SetId(schemas.Source.ColumnsSize());
            column.SetType("Uint64");

            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetExprText(text);
            expression.SetStored(kind != EExpressionKind::Virtual);
            expression.SetWritable(kind == EExpressionKind::Default);
            if (kind != EExpressionKind::Default) {
                expression.AddDependencyColumnNames("key");
            }
            return column;
        };
        addExpression("d", "RandomNumber(1) * 0ul + 42ul", EExpressionKind::Default).SetNotNull(true);
        addExpression("s", "key + 1ul", EExpressionKind::Stored);
        addExpression("v", "key + 2ul", EExpressionKind::Virtual);

        NKikimrMiniKQL::TType splitKeyType;
        FillColumnDescription(schemas.Request, splitKeyType, schemas.Source);
        schemas.Request.add_primary_key("key");
        return schemas;
    }

    NKikimrSchemeOp::TTableDescription PrepareExpressionColumns(const Ydb::Table::CreateTableRequest& request) {
        NKikimrSchemeOp::TTableDescription prepared;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillColumnsForExpressionValidation(prepared, request.columns(), status, error), error);
        return prepared;
    }

    enum class EValidationSchema {
        Full,
        Compact,
    };

    NKikimrSchemeOp::TTableDescription MakeValidatedExpressionColumns(const NKikimrSchemeOp::TTableDescription& source,
        const NKikimrSchemeOp::TTableDescription& prepared, EValidationSchema format)
    {
        NKikimrSchemeOp::TTableDescription validated;
        if (format == EValidationSchema::Full) {
            validated.CopyFrom(prepared);
        }

        for (ui32 i = 1; i < source.ColumnsSize(); ++i) {
            const auto& column = source.GetColumns(i);
            auto& result = format == EValidationSchema::Full ? *validated.MutableColumns(i) : *validated.AddColumns();
            result.SetName(column.GetName());
            const auto& dependencies = column.GetDefaultFromExpression().GetDependencyColumnNames();
            result.MutableDefaultFromExpression()->MutableDependencyColumnNames()->CopyFrom(dependencies);
        }
        return validated;
    }

    void CheckExpressionDefinition(const NKikimrSchemeOp::TDefaultExpressionColumnDescription& actual,
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expected)
    {
        UNIT_ASSERT_VALUES_EQUAL(actual.GetExprText(), expected.GetExprText());
        UNIT_ASSERT_VALUES_EQUAL(actual.GetStored(), expected.GetStored());
        UNIT_ASSERT_VALUES_EQUAL(actual.GetWritable(), expected.GetWritable());
        UNIT_ASSERT_VALUES_EQUAL(actual.GetExprTextVersion(), expected.GetExprTextVersion());
    }

    Y_UNIT_TEST(ColumnExpressionsInTableSchema) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableNotNullColumns(true);
        auto [source, request] = MakeExpressionTableSchemas();
        using TGenerated = Ydb::Table::GeneratedExpression;
        UNIT_ASSERT(request.columns(1).has_default_from_expression());
        UNIT_ASSERT(request.columns(2).generated_from_expression().mode() == TGenerated::MODE_STORED);
        UNIT_ASSERT(request.columns(3).generated_from_expression().mode() == TGenerated::MODE_VIRTUAL);
        request.mutable_columns(3)->mutable_generated_from_expression()->clear_mode();

        const auto prepared = PrepareExpressionColumns(request);

        UNIT_ASSERT_VALUES_EQUAL(prepared.ColumnsSize(), source.ColumnsSize());
        for (ui32 i = 1; i < prepared.ColumnsSize(); ++i) {
            CheckExpressionDefinition(prepared.GetColumns(i).GetDefaultFromExpression(), source.GetColumns(i).GetDefaultFromExpression());
        }
    }

    Y_UNIT_TEST(RowExpressionConversionChecksFeatureFlags) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableNotNullColumns(false);
        auto schemas = MakeExpressionTableSchemas();
        schemas.Request.mutable_columns(3)->mutable_generated_from_expression()->clear_mode();
        const auto& request = schemas.Request;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;

        NKikimrSchemeOp::TTableDescription publicColumns;
        UNIT_ASSERT(!FillColumnDescription(publicColumns, request.columns(), status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(error, "Column expressions are not supported for column: d");

        NKikimrSchemeOp::TTableDescription validationColumns;
        UNIT_ASSERT(!FillColumnsForExpressionValidation(validationColumns, request.columns(), status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(error, "Not null columns feature is not supported");

        NKikimrSchemeOp::TModifyScheme create;
        UNIT_ASSERT(!FillTableDescription(create, request, TTableProfiles{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(error, "Column expressions are not supported for column: d");
    }

    Y_UNIT_TEST_TWIN(RestoreValidatedExpressionColumns, FullSchema) {
        TActorSystemStub actorSystem;
        auto [source, request] = MakeExpressionTableSchemas();
        request.mutable_columns(3)->mutable_generated_from_expression()->clear_mode();
        const auto prepared = PrepareExpressionColumns(request);
        const auto validated = MakeValidatedExpressionColumns(source, prepared, FullSchema ? EValidationSchema::Full : EValidationSchema::Compact);
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        NKikimrSchemeOp::TModifyScheme create;
        create.MutableCreateTable()->AddColumns()->SetName("stale");

        UNIT_ASSERT_C(FillTableDescription(create, request, TTableProfiles{}, status, error, /*indexedTable=*/false, &validated), error);

        const auto& restored = create.GetCreateTable();
        UNIT_ASSERT_VALUES_EQUAL(restored.ColumnsSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetColumns(0).GetName(), "key");
        UNIT_ASSERT(restored.GetColumns(1).GetNotNull());
        for (ui32 i = 1; i < restored.ColumnsSize(); ++i) {
            const auto& expected = source.GetColumns(i).GetDefaultFromExpression();
            const auto& actual = restored.GetColumns(i).GetDefaultFromExpression();
            CheckExpressionDefinition(actual, expected);
            UNIT_ASSERT_VALUES_EQUAL(actual.DependencyColumnNamesSize(), expected.DependencyColumnNamesSize());
            for (ui32 j = 0; j < expected.DependencyColumnNamesSize(); ++j) {
                UNIT_ASSERT_VALUES_EQUAL(actual.GetDependencyColumnNames(j), expected.GetDependencyColumnNames(j));
            }
        }
    }

    Y_UNIT_TEST(InvalidGeneratedColumnModeRejected) {
        TActorSystemStub actorSystem;
        auto [source, request] = MakeExpressionTableSchemas();
        request.mutable_columns(3)->mutable_generated_from_expression()->clear_mode();
        const auto prepared = PrepareExpressionColumns(request);
        auto invalid = request;
        constexpr auto invalidMode = static_cast<Ydb::Table::GeneratedExpression::Mode>(-1);
        invalid.mutable_columns(2)->mutable_generated_from_expression()->set_mode(invalidMode);
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;

        for (const auto format : {EValidationSchema::Full, EValidationSchema::Compact}) {
            const auto validated = MakeValidatedExpressionColumns(source, prepared, format);
            NKikimrSchemeOp::TModifyScheme create;
            UNIT_ASSERT_C(FillTableDescription(create, request, TTableProfiles{}, status, error, /*indexedTable=*/false, &validated), error);
            UNIT_ASSERT(!FillTableDescription(create, invalid, TTableProfiles{}, status, error, /*indexedTable=*/false, &validated));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "Invalid generated column mode for column: s");
        }

        NKikimrSchemeOp::TTableDescription validationColumns;
        UNIT_ASSERT(!FillColumnsForExpressionValidation(validationColumns, invalid.columns(), status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "Invalid generated column mode for column: s");
    }

    Y_UNIT_TEST(InvalidExpressionResultLeavesAllDependenciesIntact) {
        NKikimrSchemeOp::TTableDescription table;
        auto& first = *table.AddColumns();
        first.SetName("first");
        first.SetType("Uint64");
        auto& expression = *first.MutableDefaultFromExpression();
        expression.SetExprText("old_dependency + 1ul");
        expression.AddDependencyColumnNames("old_dependency");
        auto& second = *table.AddColumns();
        second.SetName("second");
        second.MutableDefaultFromExpression()->SetExprText("1ul");
        const auto original = table.SerializeAsString();

        NKikimrSchemeOp::TTableDescription incomplete;
        auto& validated = *incomplete.AddColumns();
        validated.SetName("first");
        validated.MutableDefaultFromExpression()->AddDependencyColumnNames("new_dependency");
        TString error;

        UNIT_ASSERT(!ApplyColumnExpressionValidationResult(table, incomplete, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "Missing validated expression for column: second");
        UNIT_ASSERT_VALUES_EQUAL(table.SerializeAsString(), original);

        incomplete.AddColumns()->SetName("ordinary");
        auto status = Ydb::StatusIds::SUCCESS;
        UNIT_ASSERT(!CopyValidatedExpressionDependencies(table, incomplete, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(error, "Missing validated expression for column: second");
        UNIT_ASSERT_VALUES_EQUAL(table.SerializeAsString(), original);
    }

    Y_UNIT_TEST_TWIN(PublicColumnExpressionsRejected, Generated) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest create;
        auto& column = *create.add_columns();
        column.set_name("value");
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT32);
        if constexpr (Generated) {
            auto& generated = *column.mutable_generated_from_expression();
            generated.set_expression("1");
            generated.set_mode(Ydb::Table::GeneratedExpression::MODE_STORED);
        } else {
            column.mutable_default_from_expression()->set_expression("1");
        }

        const auto checkCreateOrAdd = [&](auto& result) {
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!FillColumnDescription(result, create.columns(), status, error));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
            UNIT_ASSERT_STRING_CONTAINS(error, "Column expressions are not supported");
        };
        NKikimrSchemeOp::TTableDescription rowTable;
        checkCreateOrAdd(rowTable);
        NKikimrSchemeOp::TColumnTableDescription columnTable;
        checkCreateOrAdd(columnTable);
        NKikimrSchemeOp::TAlterColumnTable addColumn;
        checkCreateOrAdd(addColumn);

        Ydb::Table::AlterTableRequest alter;
        alter.set_path("/Root/Table");
        *alter.add_alter_columns() = column;
        alter.mutable_alter_columns(0)->clear_type();

        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!BuildAlterTableModifyScheme(&alter, &result, TTableProfiles{}, TPathId{}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(error, "Column expressions are not supported");

        result.Clear();
        status = Ydb::StatusIds::SUCCESS;
        error.clear();
        UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&alter, &result, {}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
        UNIT_ASSERT_STRING_CONTAINS(error, "Column expressions are not supported");
    }

    Y_UNIT_TEST(PublicNonNullLiteralDefaultsPreserved) {
        TActorSystemStub actorSystem;
        google::protobuf::RepeatedPtrField<Ydb::Table::ColumnMeta> columns;
        auto& zero = *columns.Add();
        zero = NullDefaultColumn("type_id: INT32", false, false);
        zero.set_name("zero");
        zero.mutable_from_literal()->mutable_value()->set_int32_value(0);
        auto& empty = *columns.Add();
        empty = NullDefaultColumn("type_id: STRING", false, true);
        empty.set_name("empty");
        empty.mutable_from_literal()->mutable_value()->set_bytes_value("");
        NKikimrSchemeOp::TTableDescription result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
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

    Y_UNIT_TEST(InternalColumnTableCompressionAndEncoding) {
        TActorSystemStub actorSystem;
        NKikimrKqp::TKqpAlterTableRequest request;
        request.set_path("/Root/Table");
        auto& added = *request.add_add_columns();
        added.SetName("added");
        added.SetType("Uint64");
        added.SetTypeId(NScheme::NTypeIds::Uint64);
        added.SetNotNull(true);
        added.MutableCompression()->SetAlgorithm("zstd");
        added.MutableCompression()->SetLevel(3);
        added.AddEncoding()->MutablePlain();
        auto& altered = *request.add_alter_columns();
        altered.SetName("altered");
        altered.MutableCompression()->SetAlgorithm("lz4");
        altered.AddEncoding(); // Explicitly reset to the default accessor.
        request.add_alter_columns()->SetName("unchanged");

        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), error);
        const auto& schema = result.GetAlterColumnTable().GetAlterSchema();
        const auto& column = schema.GetAddColumns(0);
        UNIT_ASSERT(column.GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(column.GetSerializer().GetArrowCompression().GetCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
        UNIT_ASSERT_VALUES_EQUAL(column.GetSerializer().GetArrowCompression().GetLevel(), 3);
        UNIT_ASSERT(column.GetDataAccessorConstructor().HasPlain());
        const auto& alter = schema.GetAlterColumns(0);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(alter.GetSerializer().GetArrowCompression().GetCodec()),
            static_cast<int>(NKikimrSchemeOp::ColumnCodecLZ4));
        UNIT_ASSERT_VALUES_EQUAL(alter.GetDataAccessorConstructor().GetClassName(), "UNDEFINED");
        UNIT_ASSERT(!alter.HasNotNull());
        UNIT_ASSERT(!schema.GetAlterColumns(1).HasDataAccessorConstructor());
        UNIT_ASSERT(!schema.GetAlterColumns(1).HasSerializer());
    }

    Y_UNIT_TEST(InternalColumnTableDictionaryFeatureFlag) {
        TActorSystemStub actorSystem;
        for (const bool enabled : {false, true}) {
            actorSystem.AppData.FeatureFlags.SetEnableCsDictionaryEncoding(enabled);
            NKikimrKqp::TKqpAlterTableRequest request;
            request.set_path("/Root/Table");
            auto& column = *request.add_alter_columns();
            column.SetName("value");
            column.AddEncoding()->MutableDictionary();
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_VALUES_EQUAL(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), enabled);
            if (enabled) {
                UNIT_ASSERT(result.GetAlterColumnTable().GetAlterSchema().GetAlterColumns(0).GetDataAccessorConstructor().HasDictionary());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::UNSUPPORTED);
                UNIT_ASSERT_STRING_CONTAINS(error, "Dictionary encoding is not enabled");
            }
        }
    }

    Y_UNIT_TEST(InternalGeneratedColumnsRejectedForColumnTables) {
        TActorSystemStub actorSystem;
        for (const bool added : {false, true}) {
            NKikimrKqp::TKqpAlterTableRequest request;
            request.set_path("/Root/Table");
            auto& column = *(added ? request.add_add_columns() : request.add_alter_columns());
            column.SetName("generated");
            column.SetType("Int32");
            column.SetTypeId(NScheme::NTypeIds::Int32);
            column.SetDefaultKind(NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_EXPRESSION);
            column.MutableDefaultFromExpression()->SetExprText("1");
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error));
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "Generated columns are not supported in column tables");
        }
    }

    Y_UNIT_TEST_TWIN(ExpressionMetadataKeepsExistingWireEncoding, ExplicitVersion) {
        // DefaultKind=EXPRESSION and the original field 17 expression payload.
        const TString legacy = "\x48\x04\x8a\x01\x0c\x0a\x05" "a + 1" "\x12\x01" "a" "\x18\x01";
        NKikimrKqp::TKqpColumnMetadataProto message;
        UNIT_ASSERT(message.ParseFromString(legacy));
        if (ExplicitVersion) {
            message.MutableDefaultFromExpression()->SetExprTextVersion(2);
        }
        const NYql::TKikimrColumnMetadata metadata(&message);
        UNIT_ASSERT(metadata.IsDefaultFromExpression());
        NKikimrKqp::TKqpColumnMetadataProto restored;
        metadata.ToMessage(&restored);
        const auto& expression = restored.GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(expression.GetExprText(), "a + 1");
        UNIT_ASSERT(expression.HasExprTextVersion());
        UNIT_ASSERT_VALUES_EQUAL(expression.GetExprTextVersion(), ExplicitVersion ? 2u : 1u);
        UNIT_ASSERT_VALUES_EQUAL(expression.GetDependencies(0), "a");
        UNIT_ASSERT(expression.GetStored());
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

    Y_UNIT_TEST(RowTableZstdCompression) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest create;
        auto& key = *create.add_columns();
        key.set_name("key");
        key.mutable_type()->set_type_id(Ydb::Type::UINT32);
        create.add_primary_key("key");
        for (const auto* name : {"default", "archive"}) {
            auto& family = *create.add_column_families();
            family.set_name(name);
            family.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
        }

        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        NKikimrSchemeOp::TModifyScheme scheme;
        UNIT_ASSERT_C(FillTableDescription(scheme, create, TTableProfiles{}, status, error), error);
        const auto& table = scheme.GetCreateTable();
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().ColumnFamiliesSize(), 2);
        for (const auto& family : table.GetPartitionConfig().GetColumnFamilies()) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(family.GetColumnCodec()),
                static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
        }

        Ydb::Table::DescribeTableResult described;
        FillColumnFamilies(described, table);
        UNIT_ASSERT_VALUES_EQUAL(described.column_families_size(), 2);
        for (const auto& family : described.column_families()) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(family.compression()),
                static_cast<int>(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD));
            UNIT_ASSERT(!family.has_compression_level());
        }

        for (const bool addFamily : {false, true}) {
            Ydb::Table::AlterTableRequest alter;
            alter.set_path("/Root/Table");
            auto& family = *(addFamily ? alter.add_add_column_families() : alter.add_alter_column_families());
            family.set_name("archive");
            family.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
            family.set_compression_level(7);
            NKikimrSchemeOp::TModifyScheme altered;
            UNIT_ASSERT_C(
                BuildAlterTableModifyScheme(&alter, &altered, TTableProfiles{}, TPathId{}, status, error), error);
            const auto& families = altered.GetAlterTable().GetPartitionConfig().GetColumnFamilies();
            UNIT_ASSERT_VALUES_EQUAL(families.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(families[0].GetName(), "archive");
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(families[0].GetColumnCodec()),
                static_cast<int>(NKikimrSchemeOp::ColumnCodecZSTD));
            UNIT_ASSERT_VALUES_EQUAL(families[0].GetColumnCodecLevel(), 7);
        }
    }

    Y_UNIT_TEST(RowTableZstdCompressionLevels) {
        for (const i32 level : {0, 1, 7, 22}) {
            NKikimrSchemeOp::TPartitionConfig config;
            TColumnFamilyManager manager(&config);
            Ydb::Table::ColumnFamily family;
            family.set_name("default");
            family.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
            family.set_compression_level(level);
            auto code = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(manager.ApplyFamilySettings(family, &code, &error), error);
            UNIT_ASSERT(config.GetColumnFamilies(0).HasColumnCodecLevel());
            UNIT_ASSERT_VALUES_EQUAL(config.GetColumnFamilies(0).GetColumnCodecLevel(), level);

            NKikimrSchemeOp::TTableDescription table;
            table.MutablePartitionConfig()->CopyFrom(config);
            Ydb::Table::DescribeTableResult described;
            FillColumnFamilies(described, table);
            UNIT_ASSERT(described.column_families(0).has_compression_level());
            UNIT_ASSERT_VALUES_EQUAL(described.column_families(0).compression_level(), level);
        }
    }

    Y_UNIT_TEST_TWIN(RowTableZstdProfileCompressionOverrides, Legacy) {
        TActorSystemStub actorSystem;
        NKikimrConfig::TTableProfilesConfig config;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            TableProfiles { Name: "default" StoragePolicy: "zstd" }
            StoragePolicies {
                Name: "zstd"
                ColumnFamilies { Id: 0 ColumnCodec: ColumnCodecZSTD ColumnCodecLevel: 5 }
            }
        )", &config));
        const TTableProfiles profiles(config);

        for (const bool compressed : {false, true}) {
            Ydb::Table::CreateTableRequest create;
            auto* key = create.add_columns();
            key->set_name("key");
            key->mutable_type()->set_type_id(Ydb::Type::UINT32);
            create.add_primary_key("key");
            if constexpr (Legacy) {
                auto* family = create.mutable_profile()->mutable_storage_policy()->add_column_families();
                family->set_name("default");
                using TPolicy = Ydb::Table::ColumnFamilyPolicy;
                family->set_compression(compressed ? TPolicy::COMPRESSED : TPolicy::UNCOMPRESSED);
            } else {
                auto* family = create.add_column_families();
                family->set_name("default");
                using TFamily = Ydb::Table::ColumnFamily;
                family->set_compression(compressed ? TFamily::COMPRESSION_LZ4 : TFamily::COMPRESSION_NONE);
            }

            NKikimrSchemeOp::TModifyScheme scheme;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(FillTableDescription(scheme, create, profiles, status, error), error);
            const auto& partition = scheme.GetCreateTable().GetPartitionConfig();
            UNIT_ASSERT_VALUES_EQUAL(partition.ColumnFamiliesSize(), 1);
            const auto& family = partition.GetColumnFamilies(0);
            UNIT_ASSERT(family.GetColumnCodec() == (compressed
                ? NKikimrSchemeOp::ColumnCodecLZ4 : NKikimrSchemeOp::ColumnCodecPlain));
            UNIT_ASSERT_C(!family.HasColumnCodecLevel(), family.DebugString());
        }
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

    Y_UNIT_TEST(RestoreNamedBloomFiltersWithoutGlobalIndexes) {
        TActorSystemStub actorSystem;
        Ydb::Table::CreateTableRequest request;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(R"(
            primary_key: ["k1", "k2"]
            indexes { name: "ix" index_columns: "k1" local_bloom_filter_index {} }
            indexes { name: "rebuild" index_columns: "v" global_index {} }
            indexes { name: "idx_bloom_1" index_columns: ["k1", "k2"] local_bloom_filter_index { false_positive_probability: 0.02 } }
        )", &request));

        NKikimrSchemeOp::TIndexedTableCreationConfig indexed;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(FillIndexDescription(indexed, request, false, status, error, EIndexDescriptionFilter::OnlyLocalBloom), error);
        UNIT_ASSERT_VALUES_EQUAL(indexed.IndexDescriptionSize(), 2);
        const auto& first = indexed.GetIndexDescription(0);
        UNIT_ASSERT_VALUES_EQUAL(first.GetName(), "ix");
        UNIT_ASSERT_VALUES_EQUAL(first.GetType(), NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
        UNIT_ASSERT_VALUES_EQUAL(NTable::GetBloomFilterFpp(first.GetBloomFilterDescription()), NTable::DefaultBloomFilterFpp);
        const auto& second = indexed.GetIndexDescription(1);
        UNIT_ASSERT_VALUES_EQUAL(second.GetName(), "idx_bloom_1");
        UNIT_ASSERT_VALUES_EQUAL(second.KeyColumnNamesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(second.GetKeyColumnNames(0), "k1");
        UNIT_ASSERT_VALUES_EQUAL(second.GetKeyColumnNames(1), "k2");
        UNIT_ASSERT_VALUES_EQUAL(second.GetBloomFilterDescription().GetFalsePositiveProbability(), 0.02);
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
        UNIT_ASSERT_C(FillIndexDescription(indexed, request, false, status, error, EIndexDescriptionFilter::SkipLocalBloom), error);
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

    Y_UNIT_TEST_TWIN(BloomFilterNamesWithChangefeeds, SchemeObjects) {
        NKikimrSchemeOp::TTableDescription table;
        table.AddKeyColumnNames("k1");
        table.AddCdcStreams()->SetName("idx_bloom_1");
        table.MutablePartitionConfig()->AddByKeyFilterPrefixes()->SetPrefixLength(1);
        if (SchemeObjects) {
            // A real name that looks generated must survive export unchanged.
            auto* index = table.AddTableIndexes();
            index->SetName("idx_bloom_1_7");
            index->SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
            index->AddKeyColumnNames("k1");
        }

        Ydb::Table::CreateTableRequest exported;
        FillIndexDescription(exported, table, !SchemeObjects);
        UNIT_ASSERT_VALUES_EQUAL(exported.indexes_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(exported.indexes(0).name(), SchemeObjects ? "idx_bloom_1_7" : "idx_bloom_1");

        Ydb::Table::DescribeTableResult described;
        FillIndexDescription(described, table);
        UNIT_ASSERT_VALUES_EQUAL(described.indexes_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(described.indexes(0).name(), exported.indexes(0).name());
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
        NKikimrKqp::TKqpAlterTableRequest request;
        request.set_path("/Root/Table/");
        request.add_add_columns();
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;

        UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error, "wrong path format '/Root/Table/'");
    }

} // ConvertTableDescription

} // NKikimr
