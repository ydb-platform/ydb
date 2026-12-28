#include "replay.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/protobuf/json/json2proto.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <google/protobuf/messagext.h>
#include <google/protobuf/text_format.h>

#include <util/string/escape.h>
#include <util/string/strip.h>

namespace NQueryReplay {
namespace {

NJson::TJsonValue ReadJson(TStringBuf text) {
    NJson::TJsonValue value;
    Y_ENSURE(NJson::ReadJsonTree(text, &value), "Invalid replay JSON");
    return value;
}

// YT stores nested JSON fields as strings. Local files can contain either form.
NJson::TJsonValue ReadNested(const NJson::TJsonValue& value) {
    return value.IsString() ? ReadJson(value.GetStringSafe()) : value;
}

void SetFlag(NProtoBuf::Message& config, TStringBuf assignment, TStringBuf option) {
    TStringBuf path, value;
    Y_ENSURE(assignment.TrySplit('=', path, value) && !path.empty(),
        option << " expects Name=Value, got '" << assignment << "'");
    auto* message = &config;
    while (true) {
        TStringBuf name, rest;
        const bool nested = path.TrySplit('.', name, rest);
        const auto* field = message->GetDescriptor()->FindFieldByName(TString(nested ? name : path));
        Y_ENSURE(field, option << ": unknown field '" << assignment.Before('=') << "'");
        Y_ENSURE(!field->is_repeated(), option << ": cannot override repeated field " << field->full_name());
        if (nested) {
            Y_ENSURE(field->message_type(), option << ": expected a message at " << field->full_name());
            message = message->GetReflection()->MutableMessage(message, field);
            path = rest;
            continue;
        }
        Y_ENSURE(!field->message_type(), option << ": specify a scalar field under " << field->full_name());
        if (field->cpp_type() == NProtoBuf::FieldDescriptor::CPPTYPE_STRING) {
            message->GetReflection()->SetString(message, field, TString(value));
        } else {
            Y_ENSURE(NProtoBuf::TextFormat::ParseFieldValueFromString(TString(value), field, message),
                option << ": invalid value for " << field->full_name() << ": '" << value << "'");
        }
        return;
    }
}

TQueryReplay FromLegacyJson(const NJson::TJsonValue& json, const TReplayOverrides& overrides) {
    TQueryReplay replay;
    replay.SetFormatVersion(TQueryReplay::V2);
    replay.SetQueryId(json["query_id"].GetStringSafe());
    replay.SetQueryCluster(json["query_cluster"].GetStringSafe());
    replay.SetQueryDatabase(json["query_database"].GetStringSafe());
    replay.SetQueryText(UnescapeC(json["query_text"].GetStringSafe()));
    replay.SetQueryPlan(json["query_plan"].GetStringSafe());
    replay.SetQueryType(NKikimrKqp::QUERY_TYPE_SQL_DML);
    if (json.Has("query_type")) {
        NKikimrKqp::EQueryType type;
        if (NKikimrKqp::EQueryType_Parse(json["query_type"].GetStringSafe(), &type)) {
            replay.SetQueryType(type);
        }
    }
    if (json.Has("created_at")) {
        replay.SetCreatedAtSeconds(json["created_at"].GetUIntegerRobust());
    }
    replay.SetQuerySyntax(json.Has("query_syntax") ? json["query_syntax"].GetUIntegerRobust() : 1);

    if (json.Has("query_parameter_types")) {
        const auto types = ReadNested(json["query_parameter_types"]);
        for (const auto& [name, type] : types.GetMapSafe()) {
            Y_ENSURE((*replay.MutableQueryParameterTypes())[name].ParseFromString(Base64StrictDecode(type.GetStringSafe())),
                "Invalid replay parameter type");
        }
    }
    if (json.Has("guc_settings")) {
        NJson::TJsonValue settings;
        settings["guc_settings"] = ReadNested(json["guc_settings"]);
        replay.SetSerializedGUCSettings(NJson::WriteJson(settings, false));
    }

    // EMetaSerializationType values in the original JSON protocol.
    const auto encoding = json.Has("table_meta_serialization_type")
        ? json["table_meta_serialization_type"].GetUIntegerRobust() : 1;
    Y_ENSURE(encoding == 1 || encoding == 2, "Unknown replay metadata encoding");
    const auto tables = ReadNested(json["table_metadata"]);
    for (const auto& table : tables.GetArraySafe()) {
        auto* proto = replay.AddTableMetadata();
        if (encoding == 1) {
            Y_ENSURE(proto->ParseFromString(Base64StrictDecode(table.GetStringSafe())), "Invalid replay table metadata");
        } else {
            NProtobufJson::Json2Proto(table.GetStringRobust(), *proto);
        }
    }
    overrides.ApplyTo(replay);
    return replay;
}

bool HasMessage(const NYT::TNode& row) {
    return row.HasKey("replay_message") && !row["replay_message"].IsEntity();
}

} // namespace

void TReplayOverrides::SetFeatureFlag(TStringBuf assignment) {
    SetFlag(FeatureFlags, assignment, "--feature-flag");
}

void TReplayOverrides::SetTableServiceFlag(TStringBuf assignment) {
    SetFlag(TableServiceConfig, assignment, "--table-service-flag");
}

void TReplayOverrides::ApplyTo(TQueryReplay& replay) const {
    if (FeatureFlags.ByteSizeLong()) {
        replay.MutableFeatureFlags()->MergeFrom(FeatureFlags);
    }
    if (TableServiceConfig.ByteSizeLong()) {
        replay.MutableTableServiceConfig()->MergeFrom(TableServiceConfig);
        // The test runner derives the KQP setting from the local spilling service.
        // Only an explicit override of this field supersedes a captured per-query value.
        const auto& local = TableServiceConfig.GetSpillingServiceConfig().GetLocalFileConfig();
        if (local.HasEnable()) {
            replay.SetKqpEnableSpilling(local.GetEnable());
        }
    }
}

void TReplayOverrides::Save(IOutputStream* out) const {
    NProtoBuf::io::TProtoSerializer::Save(out, FeatureFlags);
    NProtoBuf::io::TProtoSerializer::Save(out, TableServiceConfig);
}

void TReplayOverrides::Load(IInputStream* in) {
    NProtoBuf::io::TProtoSerializer::Load(in, FeatureFlags);
    NProtoBuf::io::TProtoSerializer::Load(in, TableServiceConfig);
}

TQueryReplay DecodeMessage(TStringBuf data, const TReplayOverrides& overrides) {
    if (StripString(data).StartsWith('{')) {
        return FromLegacyJson(ReadJson(data), overrides);
    }

    TQueryReplay replay;
    Y_ENSURE(replay.ParseFromArray(data.data(), data.size()) && replay.HasFormatVersion(),
        "Invalid replay protobuf or missing format version");
    switch (replay.GetFormatVersion()) {
        case TQueryReplay::V2:
            Y_ENSURE(replay.HasQueryId() && replay.HasQueryText() && replay.HasQueryType()
                && replay.HasQueryDatabase() && replay.HasQueryCluster() && replay.HasQueryPlan(),
                "Incomplete v2 replay message");
            Y_ENSURE(!replay.GetColumnStatisticsOmitted() || !replay.HasColumnStatistics(),
                "ColumnStatistics must be absent when ColumnStatisticsOmitted is true");
            overrides.ApplyTo(replay);
            if (replay.HasColumnStatistics() && replay.GetTableServiceConfig().GetEnableNewRBO()) {
                const auto version = replay.GetColumnStatistics().GetFormatVersion();
                Y_ENSURE(version == NKikimrKqp::TReplayColumnStatistics::V1,
                    "Unsupported replay column statistics version " << version);
            }
            return replay;
        default:
            ythrow yexception() << "Unsupported replay format version " << replay.GetFormatVersion();
    }
}

TQueryReplay DecodeRow(const NYT::TNode& row, const TReplayOverrides& overrides) {
    if (HasMessage(row)) {
        return DecodeMessage(row["replay_message"].AsString(), overrides);
    }
    NJson::TJsonValue json(NJson::JSON_MAP);
    for (const auto& [name, value] : row.AsMap()) {
        if (value.IsString() || value.IsInt64() || value.IsUint64()) {
            json[name] = value.ConvertTo<TString>();
        }
    }
    return FromLegacyJson(json, overrides);
}

NYT::TNode MakeOutputRow(const NYT::TNode& source, const TQueryReplay& replay) {
    NYT::TNode row;
    if (!HasMessage(source)) {
        for (const auto* key : {"query_id", "created_at", "query_cluster", "query_database", "query_plan",
                "query_syntax", "query_text", "query_type", "table_metadata", "version"}) {
            if (source.HasKey(key) && !source[key].IsEntity()) {
                row[key] = source[key].ConvertTo<TString>();
            }
        }
        return row;
    }

    NJson::TJsonValue tables(NJson::JSON_ARRAY);
    for (const auto& table : replay.GetTableMetadata()) {
        tables.AppendValue(Base64Encode(table.SerializeAsString()));
    }
    row["query_id"] = replay.GetQueryId();
    row["created_at"] = ToString(replay.GetCreatedAtSeconds());
    row["query_cluster"] = replay.GetQueryCluster();
    row["query_database"] = replay.GetQueryDatabase();
    row["query_plan"] = replay.GetQueryPlan();
    row["query_syntax"] = ToString(replay.GetQuerySyntax());
    row["query_text"] = EscapeC(replay.GetQueryText());
    row["query_type"] = NKikimrKqp::EQueryType_Name(replay.GetQueryType());
    row["table_metadata"] = NJson::WriteJson(tables, false);
    row["version"] = ToString(replay.GetFormatVersion());
    return row;
}

} // namespace NQueryReplay
