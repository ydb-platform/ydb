#include <ydb/tools/query_replay_yt/format/replay.h>

#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/table_service_config.pb.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>
#include <util/string/escape.h>

namespace NQueryReplay {
namespace {

TQueryReplay MakeRecord() {
    TQueryReplay replay;
    replay.SetFormatVersion(TQueryReplay::V2);
    replay.SetQueryId("id");
    replay.SetCreatedAtSeconds(1700000000);
    replay.SetQueryCluster("local");
    replay.SetQueryDatabase("/Root");
    replay.SetQueryType(NKikimrKqp::QUERY_TYPE_SQL_DML);
    replay.SetQuerySyntax(1);
    replay.SetQueryText("SELECT 'a\\nb', $x\nFROM t;");
    replay.SetQueryPlan(R"({"tables":[]})");
    replay.AddTableMetadata()->SetName("/Root/t");
    (*replay.MutableQueryParameterTypes())["$x"].set_type_id(Ydb::Type::UINT64);
    replay.SetSerializedGUCSettings(R"({"guc_settings":{"settings":{"ydb_user":"test"}}})");
    return replay;
}

void CheckRecord(const TQueryReplay& replay) {
    const auto expected = MakeRecord();
    UNIT_ASSERT_VALUES_EQUAL(replay.GetFormatVersion(), 2);
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQueryId(), expected.GetQueryId());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetCreatedAtSeconds(), expected.GetCreatedAtSeconds());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQueryCluster(), expected.GetQueryCluster());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQueryDatabase(), expected.GetQueryDatabase());
    UNIT_ASSERT(replay.GetQueryType() == expected.GetQueryType());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQuerySyntax(), expected.GetQuerySyntax());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQueryText(), expected.GetQueryText());
    UNIT_ASSERT_VALUES_EQUAL(replay.GetQueryPlan(), expected.GetQueryPlan());
    UNIT_ASSERT_VALUES_EQUAL(replay.TableMetadataSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(replay.GetTableMetadata(0).GetName(), "/Root/t");
    UNIT_ASSERT(replay.GetQueryParameterTypes().at("$x").type_id() == Ydb::Type::UINT64);
    NJson::TJsonValue guc;
    UNIT_ASSERT(NJson::ReadJsonTree(replay.GetSerializedGUCSettings(), &guc));
    UNIT_ASSERT_VALUES_EQUAL(guc["guc_settings"]["settings"]["ydb_user"].GetStringSafe(), "test");
}

} // namespace

Y_UNIT_TEST_SUITE(QueryReplayFormat) {
    Y_UNIT_TEST(BinaryFileAndRow) {
        auto record = MakeRecord();
        const auto data = record.SerializeAsString();
        CheckRecord(DecodeMessage(data));
        NYT::TNode row;
        row["replay_message"] = data;
        row["query_id"] = NYT::TNode::CreateEntity();
        const auto decoded = DecodeRow(row);
        CheckRecord(decoded);
        const auto output = MakeOutputRow(row, decoded);
        UNIT_ASSERT_VALUES_EQUAL(output["query_id"].AsString(), "id");
        UNIT_ASSERT_VALUES_EQUAL(output["query_text"].AsString(), EscapeC(record.GetQueryText()));
        UNIT_ASSERT_VALUES_EQUAL(output["version"].AsString(), "2");
        UNIT_ASSERT_VALUES_EQUAL(output["query_type"].AsString(), "QUERY_TYPE_SQL_DML");
    }

    Y_UNIT_TEST(LegacyFileAndFlattenedRow) {
        const auto record = MakeRecord();
        NJson::TJsonValue json;
        json["version"] = "1.0";
        json["query_id"] = "id";
        json["created_at"] = "1700000000";
        json["query_cluster"] = "local";
        json["query_database"] = "/Root";
        json["query_syntax"] = "1";
        json["query_type"] = "QUERY_TYPE_SQL_DML";
        json["query_text"] = EscapeC(record.GetQueryText());
        json["query_plan"] = record.GetQueryPlan();
        json["query_parameter_types"]["$x"] = Base64Encode(record.GetQueryParameterTypes().at("$x").SerializeAsString());
        json["guc_settings"]["settings"]["ydb_user"] = "test";
        json["table_meta_serialization_type"] = 1;
        NJson::TJsonValue tables(NJson::JSON_ARRAY);
        tables.AppendValue(Base64Encode(record.GetTableMetadata(0).SerializeAsString()));
        json["table_metadata"] = NJson::WriteJson(tables, false);
        CheckRecord(DecodeMessage(" \n" + NJson::WriteJson(json, false)));

        NYT::TNode row;
        for (const auto& [key, value] : json.GetMapSafe()) {
            row[key] = value.GetStringRobust();
        }
        row["replay_message"] = NYT::TNode::CreateEntity();
        row["_logfeller_timestamp"] = 17;
        const auto decoded = DecodeRow(row);
        CheckRecord(decoded);
        UNIT_ASSERT_VALUES_EQUAL(MakeOutputRow(row, decoded)["version"].AsString(), "1.0");
        TReplayOverrides overrides;
        overrides.SetFeatureFlag("EnableColumnStatistics=false");
        overrides.SetTableServiceFlag("EnableNewRBO=true");
        for (const auto& replay : {DecodeRow(row, overrides), DecodeMessage(NJson::WriteJson(json), overrides)}) {
            UNIT_ASSERT(!replay.GetFeatureFlags().GetEnableColumnStatistics());
            UNIT_ASSERT(replay.GetTableServiceConfig().HasEnableNewRBO());
            UNIT_ASSERT(replay.GetTableServiceConfig().GetEnableNewRBO());
        }

        json["table_meta_serialization_type"] = 2;
        json["table_metadata"] = NJson::TJsonValue(NJson::JSON_ARRAY);
        json["table_metadata"].AppendValue(R"({"Name":"/Root/t"})");
        CheckRecord(DecodeMessage(NJson::WriteJson(json, false)));
    }

    Y_UNIT_TEST(OverrideFlagsPerRow) {
        TReplayOverrides options;
        options.SetFeatureFlag("EnableColumnStatistics=true");
        options.SetFeatureFlag("EnableColumnStatistics=false");
        options.SetTableServiceFlag("EnableNewRBO=false");
        options.SetTableServiceFlag("DefaultCostBasedOptimizationLevel=4");
        options.SetTableServiceFlag("BackportMode=Released");
        options.SetTableServiceFlag("EnableSpillingNodes=GraceJoin");
        options.SetTableServiceFlag("SpillingServiceConfig.LocalFileConfig.Enable=false");

        TStringStream stream;
        options.Save(&stream);
        TReplayOverrides mapper;
        mapper.Load(&stream);
        for (bool enabled : {true, false}) {
            auto record = MakeRecord();
            record.MutableFeatureFlags()->SetEnableColumnStatistics(true);
            record.MutableFeatureFlags()->SetEnableSeparationComputeActorsFromRead(enabled);
            auto* service = record.MutableTableServiceConfig();
            service->SetEnableNewRBO(true);
            service->SetEnableFallbackOnRowTables(enabled);
            service->MutableSpillingServiceConfig()->MutableLocalFileConfig()->SetMaxTotalSize(1234);
            record.SetKqpEnableSpilling(true);
            NYT::TNode row;
            row["replay_message"] = record.SerializeAsString();
            const auto replay = DecodeRow(row, mapper);
            UNIT_ASSERT(!replay.GetFeatureFlags().GetEnableColumnStatistics());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetFeatureFlags().GetEnableSeparationComputeActorsFromRead(), enabled);
            const auto& config = replay.GetTableServiceConfig();
            UNIT_ASSERT(!config.GetEnableNewRBO());
            UNIT_ASSERT_VALUES_EQUAL(config.GetEnableFallbackOnRowTables(), enabled);
            UNIT_ASSERT_VALUES_EQUAL(config.GetDefaultCostBasedOptimizationLevel(), 4);
            UNIT_ASSERT(config.GetBackportMode() == NKikimrConfig::TTableServiceConfig::Released);
            UNIT_ASSERT_VALUES_EQUAL(config.GetEnableSpillingNodes(), "GraceJoin");
            UNIT_ASSERT_VALUES_EQUAL(config.GetSpillingServiceConfig().GetLocalFileConfig().GetMaxTotalSize(), 1234);
            UNIT_ASSERT(!config.GetSpillingServiceConfig().GetLocalFileConfig().GetEnable());
            UNIT_ASSERT(replay.HasKqpEnableSpilling() && !replay.GetKqpEnableSpilling());
            UNIT_ASSERT(DecodeRow(row).GetTableServiceConfig().GetEnableNewRBO());
        }
    }

    Y_UNIT_TEST(InvalidFlagOverrides) {
        TReplayOverrides overrides;
        UNIT_ASSERT_EXCEPTION_CONTAINS(overrides.SetFeatureFlag("Unknown=true"), yexception, "unknown field");
        UNIT_ASSERT_EXCEPTION_CONTAINS(overrides.SetFeatureFlag("EnableColumnStatistics=bad"), yexception, "invalid value");
        UNIT_ASSERT_EXCEPTION_CONTAINS(overrides.SetTableServiceFlag("EnableNewRBO"), yexception, "Name=Value");
        UNIT_ASSERT_EXCEPTION_CONTAINS(overrides.SetTableServiceFlag("ResourceManager.Unknown=true"), yexception, "unknown field");
        UNIT_ASSERT_EXCEPTION_CONTAINS(overrides.SetTableServiceFlag("EnableNewRBO.X=false"), yexception, "expected a message");
    }

    Y_UNIT_TEST(OrderedRuleFirings) {
        auto record = MakeRecord();
        for (const auto* name : {"Push ranges", "Select index", "Push ranges"}) {
            auto* firing = record.AddNewRboRuleFirings();
            firing->SetStageName("Index selection rules");
            firing->SetRuleName(name);
        }
        NYT::TNode row;
        row["replay_message"] = record.SerializeAsString();
        const auto replay = DecodeRow(row);
        UNIT_ASSERT_VALUES_EQUAL(replay.NewRboRuleFiringsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetNewRboRuleFirings(0).GetStageName(), "Index selection rules");
        UNIT_ASSERT_VALUES_EQUAL(replay.GetNewRboRuleFirings(0).GetRuleName(), "Push ranges");
        UNIT_ASSERT_VALUES_EQUAL(replay.GetNewRboRuleFirings(1).GetRuleName(), "Select index");
        UNIT_ASSERT_VALUES_EQUAL(replay.GetNewRboRuleFirings(2).GetRuleName(), "Push ranges");
    }

    Y_UNIT_TEST(OmittedColumnStatistics) {
        auto record = MakeRecord();
        record.MutableTableServiceConfig()->SetEnableNewRBO(true);
        record.MutableFeatureFlags()->SetEnableColumnStatistics(true);
        const auto older = DecodeMessage(record.SerializeAsString());
        UNIT_ASSERT(!older.HasColumnStatisticsOmitted());
        UNIT_ASSERT(!older.HasColumnStatistics());

        record.SetColumnStatisticsOmitted(true);
        const auto replay = DecodeMessage(record.SerializeAsString());
        UNIT_ASSERT(replay.GetColumnStatisticsOmitted());
        UNIT_ASSERT(!replay.HasColumnStatistics());
        UNIT_ASSERT(replay.GetFeatureFlags().GetEnableColumnStatistics());

        record.MutableColumnStatistics()->SetFormatVersion(NKikimrKqp::TReplayColumnStatistics::V1);
        UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeMessage(record.SerializeAsString()), yexception,
            "ColumnStatistics must be absent");
    }

    Y_UNIT_TEST(IndependentStatisticsVersion) {
        auto record = MakeRecord();
        record.MutableFeatureFlags()->SetEnableColumnStatistics(true);
        record.MutableTableServiceConfig()->SetEnableNewRBO(true);
        record.MutableColumnStatistics()->SetFormatVersion(NKikimrKqp::TReplayColumnStatistics::V1);
        auto replay = DecodeMessage(record.SerializeAsString());
        UNIT_ASSERT(replay.GetFeatureFlags().GetEnableColumnStatistics());
        UNIT_ASSERT_VALUES_EQUAL(replay.GetColumnStatistics().GetFormatVersion(), 1);
        record.MutableColumnStatistics()->SetFormatVersion(99);
        UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeMessage(record.SerializeAsString()), yexception,
            "Unsupported replay column statistics version 99");
        TReplayOverrides overrides;
        overrides.SetTableServiceFlag("EnableNewRBO=false");
        UNIT_ASSERT(!DecodeMessage(record.SerializeAsString(), overrides).GetTableServiceConfig().GetEnableNewRBO());
        record.MutableTableServiceConfig()->SetEnableNewRBO(false);
        UNIT_ASSERT(!DecodeMessage(record.SerializeAsString()).GetTableServiceConfig().GetEnableNewRBO());
    }

    Y_UNIT_TEST(InvalidAndUnsupportedMessages) {
        auto record = MakeRecord();
        record.SetFormatVersion(99);
        UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeMessage(record.SerializeAsString()), yexception, "Unsupported replay format version 99");
        record.ClearFormatVersion();
        UNIT_ASSERT_EXCEPTION_CONTAINS(DecodeMessage(record.SerializeAsString()), yexception, "missing format version");
        UNIT_ASSERT_EXCEPTION(DecodeMessage("{"), yexception);
        UNIT_ASSERT_EXCEPTION(DecodeMessage(""), yexception);
        auto data = MakeRecord().SerializeAsString();
        data.pop_back();
        UNIT_ASSERT_EXCEPTION(DecodeMessage(data), yexception);
    }
}

} // namespace NQueryReplay
