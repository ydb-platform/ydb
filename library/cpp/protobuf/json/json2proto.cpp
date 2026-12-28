#include "json2proto.h"
#include "util.h"

#include <library/cpp/json/json_value.h>
#include <library/cpp/protobuf/json/proto/enum_options.pb.h>

#include <google/protobuf/util/time_util.h>
#include <google/protobuf/message.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/struct.pb.h>


#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>
#include <util/string/ascii.h>
#include <util/string/cast.h>

#include <algorithm>
#include <vector>

#define JSON_TO_FIELD(EProtoCppType, name, json, JsonCheckType, ProtoSet, JsonGet)        \
    case FieldDescriptor::EProtoCppType: {                                          \
        if (config.CastRobust) {                                                    \
            reflection->ProtoSet(&proto, &field, json.JsonGet##Robust());           \
            break;                                                                  \
        }                                                                           \
        if (!json.JsonCheckType()) {                                                \
            if (config.CastFromString && json.IsString()) {                         \
                if (config.DoNotCastEmptyStrings && json.GetString().empty()) {     \
                    /* Empty string is same as "no value" for scalar types.*/   \
                    break;                                                          \
                }                                                                   \
                reflection->ProtoSet(&proto, &field, FromString(json.GetString())); \
                break;                                                              \
            }                                                                       \
            ythrow yexception() << "Invalid type of JSON field " << name << ": "    \
                                << #JsonCheckType << "() failed while "             \
                                << #EProtoCppType << " is expected.";               \
        }                                                                           \
        reflection->ProtoSet(&proto, &field, json.JsonGet());                       \
        break;                                                                      \
    }

static TString GetFieldName(const google::protobuf::FieldDescriptor& field,
                            const NProtobufJson::TJson2ProtoConfig& config) {
    if (config.NameGenerator) {
        return config.NameGenerator(field);
    }

    if (config.UseJsonName) {
        Y_ASSERT(!field.json_name().empty());
        TString name{field.json_name()};
        if (!field.has_json_name() && !name.empty()) {
            // FIXME: https://st.yandex-team.ru/CONTRIB-139
            name[0] = AsciiToLower(name[0]);
        }
        return name;
    }

    TString name{field.name()};
    switch (config.FieldNameMode) {
        case NProtobufJson::TJson2ProtoConfig::FieldNameOriginalCase:
            break;
        case NProtobufJson::TJson2ProtoConfig::FieldNameLowerCase:
            name.to_lower();
            break;
        case NProtobufJson::TJson2ProtoConfig::FieldNameUpperCase:
            name.to_upper();
            break;
        case NProtobufJson::TJson2ProtoConfig::FieldNameCamelCase:
            if (!name.empty()) {
                name[0] = AsciiToLower(name[0]);
            }
            break;
        case NProtobufJson::TJson2ProtoConfig::FieldNameSnakeCase:
            NProtobufJson::ToSnakeCase(&name);
            break;
        case NProtobufJson::TJson2ProtoConfig::FieldNameSnakeCaseDense:
            NProtobufJson::ToSnakeCaseDense(&name);
            break;
        default:
            Y_DEBUG_ABORT_UNLESS(false, "Unknown FieldNameMode.");
    }
    return name;
}


static void JsonString2Duration(const NJson::TJsonValue& json,
                 google::protobuf::Message& proto,
                 const google::protobuf::FieldDescriptor& field,
                 const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;
    if (json.IsMap()) {
        Duration duration;
        duration.set_seconds(json["Seconds"].GetInteger());
        duration.set_nanos(json["Nanos"].GetInteger());
        proto.CopyFrom(duration);

        return;
    } else if (!json.GetString() && !config.CastRobust) {
        ythrow yexception() << "Invalid type of JSON field '" << field.name() << "': "
                            << "IsString() failed while "
                            << "CPPTYPE_STRING is expected.";
    }
    TString jsonString = json.GetStringRobust();

    Duration durationFromString;

    if (!util::TimeUtil::FromString(jsonString, &durationFromString)) {
        ythrow yexception() << "error while parsing google.protobuf.Duration from string on field '" <<
                                                                                    field.name() << "'";
    }

    proto.CopyFrom(durationFromString);

}

static void JsonString2Timestamp(const NJson::TJsonValue& json,
                 google::protobuf::Message& proto,
                 const google::protobuf::FieldDescriptor& field,
                 const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;
    if (!json.GetString() && !config.CastRobust) {
        ythrow yexception() << "Invalid type of JSON field '" << field.name() << "': "
                            << "IsString() failed while "
                            << "CPPTYPE_STRING is expected.";
    }
    TString jsonString = json.GetStringRobust();

    Timestamp timestampFromString;

    if (!util::TimeUtil::FromString(jsonString, &timestampFromString)) {
        ythrow yexception() << "error while parsing google.protobuf.Timestamp from string on field '" <<
                                                                                    field.name() << "'";
    }

    proto.CopyFrom(timestampFromString);
}

static void
JsonString2Field(const NJson::TJsonValue& json,
                 google::protobuf::Message& proto,
                 const google::protobuf::FieldDescriptor& field,
                 const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;

    const Reflection* reflection = proto.GetReflection();
    Y_ASSERT(!!reflection);

    if (!json.IsString() && !config.CastRobust) {
        ythrow yexception() << "Invalid type of JSON field '" << field.name() << "': "
                            << "IsString() failed while "
                            << "CPPTYPE_STRING is expected.";
    }
    TString value = json.GetStringRobust();
    for (size_t i = 0, endI = config.StringTransforms.size(); i < endI; ++i) {
        Y_ASSERT(!!config.StringTransforms[i]);
        if (!!config.StringTransforms[i]) {
            if (field.type() == google::protobuf::FieldDescriptor::TYPE_BYTES) {
                config.StringTransforms[i]->TransformBytes(value);
            } else {
                config.StringTransforms[i]->Transform(value);
            }
        }
    }

    if (field.is_repeated())
        reflection->AddString(&proto, &field, std::move(value));
    else
        reflection->SetString(&proto, &field, std::move(value));
}

static bool
HandleString2TimeConversion(const NJson::TJsonValue& json,
                 google::protobuf::Message& proto,
                 const google::protobuf::FieldDescriptor& field,
                 const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;
    auto type = proto.GetDescriptor()->well_known_type();

    if (type == Descriptor::WellKnownType::WELLKNOWNTYPE_DURATION) {
        JsonString2Duration(json, proto, field, config);
        return true;
    } else if (type == Descriptor::WellKnownType::WELLKNOWNTYPE_TIMESTAMP) {
        JsonString2Timestamp(json, proto, field, config);
        return true;
    }
    return false;
}

static const NProtoBuf::EnumValueDescriptor*
FindEnumValue(const NProtoBuf::EnumDescriptor* enumField,
              TStringBuf target, bool (*equals)(TStringBuf, TStringBuf)) {
    for (int i = 0; i < enumField->value_count(); i++) {
        auto* valueDescriptor = enumField->value(i);
        if (equals(valueDescriptor->name(), target)) {
            return valueDescriptor;
        }
    }
    return nullptr;
}

static const NProtoBuf::EnumValueDescriptor*
FindEnumValueByJsonName(const NProtoBuf::EnumDescriptor* enumField, TStringBuf target) {
    for (int i = 0; i < enumField->value_count(); i++) {
        auto* valueDescriptor = enumField->value(i);
        if (valueDescriptor->options().GetExtension(json_enum_value) == target) {
            return valueDescriptor;
        }
    }
    return nullptr;
}


static void
JsonEnum2Field(const NJson::TJsonValue& json,
               google::protobuf::Message& proto,
               const google::protobuf::FieldDescriptor& field,
               const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;

    const Reflection* reflection = proto.GetReflection();
    Y_ASSERT(!!reflection);

    const EnumDescriptor* enumField = field.enum_type();
    Y_ASSERT(!!enumField);

    /// @todo configure name/numerical value
    const EnumValueDescriptor* enumFieldValue = nullptr;

    if (json.IsInteger()) {
        const auto value = json.GetInteger();
        enumFieldValue = enumField->FindValueByNumber(value);
        if (!enumFieldValue) {
            if (config.AllowUnknownEnumValues) {
                return;
            }
            ythrow yexception() << "Invalid integer value of JSON enum field: " << value << ".";
        }
    } else if (json.IsString()) {
        const auto& value = json.GetString();
        if (config.UseJsonEnumValue) {
            enumFieldValue = FindEnumValueByJsonName(enumField, value);
        } else {
            if (config.EnumValueMode == NProtobufJson::TJson2ProtoConfig::EnumCaseInsensetive) {
                enumFieldValue = FindEnumValue(enumField, value, AsciiEqualsIgnoreCase);
            } else if (config.EnumValueMode == NProtobufJson::TJson2ProtoConfig::EnumSnakeCaseInsensitive) {
                enumFieldValue = FindEnumValue(enumField, value, NProtobufJson::EqualsIgnoringCaseAndUnderscores);
            } else {
                enumFieldValue = enumField->FindValueByName(value);
            }
        }
        if (!enumFieldValue) {
            if (config.AllowUnknownEnumValues) {
                return;
            }
            ythrow yexception() << "Invalid string value of JSON enum field: " << TStringBuf(value).Head(100) << ".";
        }
    } else {
        if (config.AllowUnknownEnumValues) {
            return;
        }
        ythrow yexception() << "Invalid type of JSON enum field: not an integer/string.";
    }

    if (field.is_repeated()) {
        reflection->AddEnum(&proto, &field, enumFieldValue);
    } else {
        reflection->SetEnum(&proto, &field, enumFieldValue);
    }
}

static bool HasFieldValue(const NJson::TJsonValue& json, TStringBuf key) {
    const auto t = json[key].GetType();
    return t != NJson::JSON_UNDEFINED && t != NJson::JSON_NULL;
}

static TString ResolveFieldNameInJson(const NJson::TJsonValue& json,
                                       const google::protobuf::FieldDescriptor& field,
                                       const NProtobufJson::TJson2ProtoConfig& config) {
    TString name = GetFieldName(field, config);
    if (!config.AllowFieldNameAliases || HasFieldValue(json, name)) {
        return name;
    }
    if (const TString jsonName = TString(field.json_name()); !jsonName.empty() && jsonName != name && HasFieldValue(json, jsonName)) {
        return jsonName;
    }
    if (const TString fieldName = TString(field.name()); !fieldName.empty() && fieldName != name && HasFieldValue(json, fieldName)) {
        return fieldName;
    }
    return name;
}

static void
Json2SingleField(const NJson::TJsonValue& fieldJson,
                 google::protobuf::Message& proto,
                 const google::protobuf::FieldDescriptor& field,
                 const NProtobufJson::TJson2ProtoConfig& config) {
    using namespace google::protobuf;

    const Reflection* reflection = proto.GetReflection();
    Y_ASSERT(!!reflection);

    switch (field.cpp_type()) {
        JSON_TO_FIELD(CPPTYPE_INT32, field.name(), fieldJson, IsInteger, SetInt32, GetInteger);
        JSON_TO_FIELD(CPPTYPE_INT64, field.name(), fieldJson, IsInteger, SetInt64, GetInteger);
        JSON_TO_FIELD(CPPTYPE_UINT32, field.name(), fieldJson, IsInteger, SetUInt32, GetInteger);
        JSON_TO_FIELD(CPPTYPE_UINT64, field.name(), fieldJson, IsUInteger, SetUInt64, GetUInteger);
        JSON_TO_FIELD(CPPTYPE_DOUBLE, field.name(), fieldJson, IsDouble, SetDouble, GetDouble);
        JSON_TO_FIELD(CPPTYPE_FLOAT, field.name(), fieldJson, IsDouble, SetFloat, GetDouble);
        JSON_TO_FIELD(CPPTYPE_BOOL, field.name(), fieldJson, IsBoolean, SetBool, GetBoolean);

        case FieldDescriptor::CPPTYPE_STRING: {
            JsonString2Field(fieldJson, proto, field, config);
            break;
        }

        case FieldDescriptor::CPPTYPE_ENUM: {
            JsonEnum2Field(fieldJson, proto, field, config);
            break;
        }

        case FieldDescriptor::CPPTYPE_MESSAGE: {
            Message* innerProto = reflection->MutableMessage(&proto, &field);
            Y_ASSERT(!!innerProto);

            if (config.AllowString2TimeConversion &&
                                        HandleString2TimeConversion(fieldJson, *innerProto, field, config)) {
                break;
            }

            NProtobufJson::MergeJson2Proto(fieldJson, *innerProto, config);

            break;
        }

        default:
            ythrow yexception() << "Unknown protobuf field type: "
                                << static_cast<int>(field.cpp_type()) << ".";
    }

}

static void
SetKey(NProtoBuf::Message& proto,
       const NProtoBuf::FieldDescriptor& field,
       const TString& key) {
    using namespace google::protobuf;
    using namespace NProtobufJson;

    const Reflection* reflection = proto.GetReflection();
    TString result;
    switch (field.cpp_type()) {
        case FieldDescriptor::CPPTYPE_INT32:
            reflection->SetInt32(&proto, &field, FromString<int32>(key));
            break;
        case FieldDescriptor::CPPTYPE_INT64:
            reflection->SetInt64(&proto, &field, FromString<int64>(key));
            break;
        case FieldDescriptor::CPPTYPE_UINT32:
            reflection->SetUInt32(&proto, &field, FromString<uint32>(key));
            break;
        case FieldDescriptor::CPPTYPE_UINT64:
            reflection->SetUInt64(&proto, &field, FromString<uint64>(key));
            break;
        case FieldDescriptor::CPPTYPE_BOOL:
            reflection->SetBool(&proto, &field, FromString<bool>(key));
            break;
        case FieldDescriptor::CPPTYPE_STRING:
            reflection->SetString(&proto, &field, TProtoStringType{key});
            break;
        default:
            ythrow yexception() << "Unsupported key type.";
    }
}

static void
Json2RepeatedFieldValue(const NJson::TJsonValue& jsonValue,
                        google::protobuf::Message& proto,
                        const google::protobuf::FieldDescriptor& field,
                        const NProtobufJson::TJson2ProtoConfig& config,
                        const google::protobuf::Reflection* reflection,
                        const TString* key = nullptr) {
    using namespace google::protobuf;

    switch (field.cpp_type()) {
        JSON_TO_FIELD(CPPTYPE_INT32, field.name(), jsonValue, IsInteger, AddInt32, GetInteger);
        JSON_TO_FIELD(CPPTYPE_INT64, field.name(), jsonValue, IsInteger, AddInt64, GetInteger);
        JSON_TO_FIELD(CPPTYPE_UINT32, field.name(), jsonValue, IsInteger, AddUInt32, GetInteger);
        JSON_TO_FIELD(CPPTYPE_UINT64, field.name(), jsonValue, IsUInteger, AddUInt64, GetUInteger);
        JSON_TO_FIELD(CPPTYPE_DOUBLE, field.name(), jsonValue, IsDouble, AddDouble, GetDouble);
        JSON_TO_FIELD(CPPTYPE_FLOAT, field.name(), jsonValue, IsDouble, AddFloat, GetDouble);
        JSON_TO_FIELD(CPPTYPE_BOOL, field.name(), jsonValue, IsBoolean, AddBool, GetBoolean);

        case FieldDescriptor::CPPTYPE_STRING: {
            JsonString2Field(jsonValue, proto, field, config);
            break;
        }

        case FieldDescriptor::CPPTYPE_ENUM: {
            JsonEnum2Field(jsonValue, proto, field, config);
            break;
        }

        case FieldDescriptor::CPPTYPE_MESSAGE: {
            Message* innerProto = reflection->AddMessage(&proto, &field);
            Y_ASSERT(!!innerProto);
            if (key) {
                const FieldDescriptor* keyField = innerProto->GetDescriptor()->map_key();
                Y_ENSURE(keyField, "Map entry key field not found: " << field.name());
                SetKey(*innerProto, *keyField, *key);

                const FieldDescriptor* valueField = innerProto->GetDescriptor()->map_value();
                Y_ENSURE(valueField, "Map entry value field not found.");
                Json2SingleField(jsonValue, *innerProto, *valueField, config);
            } else {
                NProtobufJson::MergeJson2Proto(jsonValue, *innerProto, config);
            }

            break;
        }

        default:
            ythrow yexception() << "Unknown protobuf field type: "
                                << static_cast<int>(field.cpp_type()) << ".";
    }
}

static void
Json2RepeatedField(const NJson::TJsonValue& fieldJson,
                   google::protobuf::Message& proto,
                   const google::protobuf::FieldDescriptor& field,
                   const NProtobufJson::TJson2ProtoConfig& config,
                   TStringBuf name) {
    using namespace google::protobuf;

    bool isMap = fieldJson.GetType() == NJson::JSON_MAP;
    bool treatObjectAsSingleElement = false;
    if (isMap) {
        if (!field.is_map() && !fieldJson.GetMap().empty() && config.VectorizeObjects) {
            treatObjectAsSingleElement = true;
        } else if (!config.MapAsObject) {
            ythrow yexception() << "Map as object representation is not allowed, field: " << field.name();
        } else if (!field.is_map() && !fieldJson.GetMap().empty()) {
            ythrow yexception() << "Field " << field.name() << " is not a map.";
        }
    }

    if (fieldJson.GetType() != NJson::JSON_ARRAY && !config.MapAsObject && !config.VectorizeScalars && !config.ValueVectorizer && !treatObjectAsSingleElement) {
        ythrow yexception() << "JSON field doesn't represent an array for "
                            << name
                            << "(actual type is "
                            << static_cast<int>(fieldJson.GetType()) << ").";
    }

    const Reflection* reflection = proto.GetReflection();
    Y_ASSERT(!!reflection);

    if (treatObjectAsSingleElement) {
        if (config.ReplaceRepeatedFields) {
            reflection->ClearField(&proto, &field);
        }
        Json2RepeatedFieldValue(fieldJson, proto, field, config, reflection);
    } else if (isMap) {
        const THashMap<TString, NJson::TJsonValue>& jsonMap = fieldJson.GetMap();
        for (const auto& x : jsonMap) {
            const TString& key = x.first;
            const NJson::TJsonValue& jsonValue = x.second;
            if (config.UnknownFieldsCollector) {
                config.UnknownFieldsCollector->OnEnterMapItem(key);
            }
            Json2RepeatedFieldValue(jsonValue, proto, field, config, reflection, &key);
            if (config.UnknownFieldsCollector) {
                config.UnknownFieldsCollector->OnLeaveMapItem();
            }
        }
    } else {
        if (config.ReplaceRepeatedFields) {
            reflection->ClearField(&proto, &field);
        }
        if (fieldJson.GetType() == NJson::JSON_ARRAY) {
            const NJson::TJsonValue::TArray& jsonArray = fieldJson.GetArray();
            ui64 id = 0;
            for (const NJson::TJsonValue& jsonValue : jsonArray) {
                if (config.UnknownFieldsCollector) {
                    config.UnknownFieldsCollector->OnEnterArrayItem(id);
                }
                Json2RepeatedFieldValue(jsonValue, proto, field, config, reflection);
                if (config.UnknownFieldsCollector) {
                    config.UnknownFieldsCollector->OnLeaveArrayItem();
                }
                ++id;
            }
        } else if (config.ValueVectorizer) {
            ui64 id = 0;
            for (const NJson::TJsonValue& jsonValue : config.ValueVectorizer(fieldJson)) {
                if (config.UnknownFieldsCollector) {
                    config.UnknownFieldsCollector->OnEnterArrayItem(id);
                }
                Json2RepeatedFieldValue(jsonValue, proto, field, config, reflection);
                if (config.UnknownFieldsCollector) {
                    config.UnknownFieldsCollector->OnLeaveArrayItem();
                }
                ++id;
            }
        } else if (config.VectorizeScalars) {
            Json2RepeatedFieldValue(fieldJson, proto, field, config, reflection);
        }
    }

}

namespace NProtobufJson {
    namespace {
        void MergeFields(const NJson::TJsonValue& json, google::protobuf::Message& proto,
                         const google::protobuf::Descriptor& descriptor, const TJson2ProtoConfig& config) {
            using google::protobuf::FieldDescriptor;
            const auto merge = [&](const FieldDescriptor& field, const TString& name, const NJson::TJsonValue& value) {
                if (value.GetType() == NJson::JSON_UNDEFINED || value.GetType() == NJson::JSON_NULL) {
                    if (config.CheckRequiredFields && field.is_required() && !field.has_default_value() && !proto.GetReflection()->HasField(proto, &field)) {
                        ythrow yexception() << "JSON has no field for required field " << name << ".";
                    }
                    return;
                }
                const bool collect = config.UnknownFieldsCollector && (field.is_repeated() || name);
                if (collect) {
                    config.UnknownFieldsCollector->OnEnterMapItem(name);
                }
                if (field.is_repeated()) {
                    Json2RepeatedField(value, proto, field, config, name);
                } else {
                    // Preserve the legacy behavior for generators returning an empty name.
                    Json2SingleField(name ? value : json, proto, field, config);
                }
                if (collect) {
                    config.UnknownFieldsCollector->OnLeaveMapItem();
                }
            };

            const int count = descriptor.field_count();
            if (config.NameGenerator || config.UseJsonName || config.AllowFieldNameAliases ||
                config.FieldNameMode != TJson2ProtoConfig::FieldNameOriginalCase) {
                for (int i = 0; i < count; ++i) {
                    const auto& field = *descriptor.field(i);
                    const auto name = ResolveFieldNameInJson(json, field, config);
                    merge(field, name, json[name]);
                }
                return;
            }

            const auto& object = json.GetMap();
            using EMode = TJson2ProtoConfig::EFieldTraversalMode;
            bool byKeys = config.FieldTraversalMode == EMode::ByInputKeys ||
                          (config.FieldTraversalMode == EMode::Auto && object.size() < static_cast<size_t>(count));
            // Proto3 forbids required fields. For proto2, check labels before skipping
            // missing fields so that required-field errors keep declaration order.
            if (byKeys && config.CheckRequiredFields &&
                descriptor.file()->syntax() != google::protobuf::FileDescriptor::SYNTAX_PROTO3) {
                for (int i = 0; i < count; ++i) {
                    if (descriptor.field(i)->is_required()) {
                        byKeys = false;
                        break;
                    }
                }
            }
            if (!byKeys) {
                for (int i = 0; i < count; ++i) {
                    const auto& field = *descriptor.field(i);
                    merge(field, field.name(), json[field.name()]);
                }
                return;
            }

            // Keep declaration order for oneof conflicts, callbacks and partial merges on error.
            struct TMatch {
                const FieldDescriptor* Field;
                const NJson::TJsonValue* Value;
            };
            std::vector<TMatch> matches;
            matches.reserve(std::min(object.size(), static_cast<size_t>(count)));
            for (const auto& [key, value] : object) {
                if (const auto* field = descriptor.FindFieldByName(key)) {
                    matches.push_back({field, &value});
                }
            }
            std::sort(matches.begin(), matches.end(), [](const TMatch& a, const TMatch& b) {
                return a.Field->index() < b.Field->index();
            });
            for (const auto& [field, value] : matches) {
                merge(*field, field->name(), *value);
            }
        }

        class TJsonReaderValidationCallbacks: public NJson::TParserCallbacks {
        public:
            TJsonReaderValidationCallbacks(NJson::TJsonValue& value, ui64 maxDepth)
                : TParserCallbacks(value, true)
                , MaxDepth(maxDepth)
            {
            }

            bool OnOpenMap() override {
                return TParserCallbacks::OnOpenMap() && IsWithinDepthLimit(ValuesStack.size());
            }

            bool OnOpenArray() override {
                return TParserCallbacks::OnOpenArray() && IsWithinDepthLimit(ValuesStack.size());
            }

            bool OnMapKey(const TStringBuf& key) override {
                // The previous value is already stored, including null and containers.
                Y_ENSURE(!ValuesStack.back()->Has(key), "duplicate JSON key \"" << key << "\"");
                // ReadJsonTree counts the pending field value as an extra stack entry.
                return TParserCallbacks::OnMapKey(key) && IsWithinDepthLimit(ValuesStack.size() + 1);
            }

        private:
            bool IsWithinDepthLimit(size_t depth) const {
                return MaxDepth == 0 || depth <= MaxDepth;
            }

            const ui64 MaxDepth;
        };

        void ValidateFieldAliases(const NJson::TJsonValue& json, const google::protobuf::Descriptor& descriptor,
                                  const TJson2ProtoConfig& config) {
            const auto& jsonMap = json.GetMap();
            for (int f = 0; f < descriptor.field_count(); ++f) {
                const auto* field = descriptor.field(f);
                THashSet<TString> names{GetFieldName(*field, config)};
                if (!field->json_name().empty()) {
                    names.insert(TString(field->json_name()));
                }
                if (!field->name().empty()) {
                    names.insert(TString(field->name()));
                }

                auto matched = jsonMap.end();
                for (const auto& name : names) {
                    const auto it = jsonMap.find(name);
                    if (it != jsonMap.end()) {
                        Y_ENSURE(matched == jsonMap.end(), "multiple JSON keys \"" << matched->first << "\" and \"" << name
                                                                                   << "\" for field \"" << field->full_name() << "\"");
                        matched = it;
                    }
                }
            }
        }

        void ValidateOneofConflicts(const NJson::TJsonValue& json, const google::protobuf::Descriptor& descriptor,
                                    const TJson2ProtoConfig& config) {
            THashMap<const google::protobuf::OneofDescriptor*, const google::protobuf::FieldDescriptor*> oneofs;
            for (int f = 0; f < descriptor.field_count(); ++f) {
                const auto* field = descriptor.field(f);
                const auto* oneof = field->containing_oneof();
                if (!oneof || !HasFieldValue(json, ResolveFieldNameInJson(json, *field, config))) {
                    continue;
                }

                const auto [it, inserted] = oneofs.emplace(oneof, field);
                Y_ENSURE(inserted, "multiple fields \"" << it->second->name() << "\" and \"" << field->name()
                                                        << "\" for oneof \"" << oneof->full_name() << "\"");
            }
        }
    } // namespace

    void NDetail::ReadJsonTreeWithDuplicateKeyValidation(IInputStream& in, const NJson::TJsonReaderConfig& config, NJson::TJsonValue& value) {
        TJsonReaderValidationCallbacks callbacks(value, config.MaxDepth);
        Y_ENSURE(NJson::ReadJson(&in, &config, &callbacks), "Failed to parse JSON");
    }

    void MergeJson2Proto(const NJson::TJsonValue& json, google::protobuf::Message& proto, const TJson2ProtoConfig& config) {
        if (json.IsNull()) {
            return;
        }

        const google::protobuf::Descriptor* descriptor = proto.GetDescriptor();
        Y_ASSERT(!!descriptor);

        if (descriptor->well_known_type() == google::protobuf::Descriptor::WELLKNOWNTYPE_STRUCT) {
            Y_ENSURE(json.IsMap(), "Failed to merge json to proto for message: " << descriptor->full_name() << ", expected json map.");
            google::protobuf::Struct msg;
            for (const auto& [key, value] : json.GetMap()) {
                google::protobuf::Value valueMsg;
                MergeJson2Proto(value, valueMsg, config);
                (*msg.mutable_fields())[key] = std::move(valueMsg);
            }
            proto.GetReflection()->Swap(&proto, &msg);
            return;
        } else if (descriptor->well_known_type() == google::protobuf::Descriptor::WELLKNOWNTYPE_VALUE) {
            struct TVisitor {
                const NJson::TJsonValue& Source;
                google::protobuf::Value& Target;
                const TJson2ProtoConfig& Config;

                void operator()(NJson::TJsonValue::TUndefined) const {}

                void operator()(std::nullptr_t) const {
                    Target.set_null_value({});
                }

                void operator()(bool value) const {
                    Target.set_bool_value(value);
                }

                // Match GetDouble(): unsupported integer-to-double conversions yield zero.
                void operator()(long long value) const {
                    Target.set_number_value(Source.IsDouble() ? static_cast<double>(value) : 0.0);
                }

                void operator()(unsigned long long value) const {
                    Target.set_number_value(Source.IsDouble() ? static_cast<double>(value) : 0.0);
                }

                void operator()(double value) const {
                    Target.set_number_value(value);
                }

                void operator()(const TString& value) const {
                    Target.set_string_value(value);
                }

                void operator()(const NJson::TJsonValue::TMapType& map) const {
                    auto& fields = *Target.mutable_struct_value()->mutable_fields();
                    for (const auto& [key, value] : map) {
                        google::protobuf::Value valueMsg;
                        MergeJson2Proto(value, valueMsg, Config);
                        fields[key] = std::move(valueMsg);
                    }
                }

                void operator()(const NJson::TJsonValue::TArray& array) const {
                    auto* arrayValue = Target.mutable_list_value();
                    arrayValue->mutable_values()->Reserve(array.size());
                    for (const auto& item : array) {
                        MergeJson2Proto(item, *arrayValue->add_values(), Config);
                    }
                }
            };

            google::protobuf::Value msg;
            json.Visit(TVisitor{json, msg, config});
            proto.GetReflection()->Swap(&proto, &msg);
            return;
        }
        Y_ENSURE(json.IsMap(), "Failed to merge json to proto for message: " << descriptor->full_name() << ", expected json map.");

        if (!config.AllowMultipleFieldAliases && config.AllowFieldNameAliases) {
            ValidateFieldAliases(json, *descriptor, config);
        }
        if (!config.AllowOneofConflicts) {
            ValidateOneofConflicts(json, *descriptor, config);
        }

        MergeFields(json, proto, *descriptor, config);

        if (!config.AllowUnknownFields || config.UnknownFieldsCollector) {
            THashMap<TString, bool> knownFields;
            for (int f = 0, endF = descriptor->field_count(); f < endF; ++f) {
                const google::protobuf::FieldDescriptor* field = descriptor->field(f);
                knownFields[GetFieldName(*field, config)] = 1;
                if (config.AllowFieldNameAliases) {
                    if (const TString jsonName = TString(field->json_name()); !jsonName.empty()) {
                        knownFields[jsonName] = 1;
                    }
                    if (const TString fieldName = TString(field->name()); !fieldName.empty()) {
                        knownFields[fieldName] = 1;
                    }
                }
            }
            for (const auto& f : json.GetMap()) {
                const bool isFieldKnown = knownFields.contains(f.first);
                Y_ENSURE(config.AllowUnknownFields || isFieldKnown, "unknown field \"" << f.first << "\" for \"" << descriptor->full_name() << "\"");
                if (!isFieldKnown) {
                    config.UnknownFieldsCollector->OnUnknownField(f.first, *descriptor);
                }
            }
        }
    }

    void MergeJson2Proto(const TStringBuf& json, google::protobuf::Message& proto, const TJson2ProtoConfig& config) {
        NJson::TJsonReaderConfig jsonCfg;
        jsonCfg.DontValidateUtf8 = true;
        jsonCfg.AllowComments = config.AllowComments;

        NJson::TJsonValue jsonValue;
        if (!config.AllowDuplicateJsonKeys) {
            TJsonReaderValidationCallbacks callbacks(jsonValue, jsonCfg.MaxDepth);
            Y_ENSURE(NJson::ReadJson(json, &jsonCfg, &callbacks), "Failed to parse JSON");
        } else {
            ReadJsonTree(json, &jsonCfg, &jsonValue, /* throwOnError = */ true);
        }

        MergeJson2Proto(jsonValue, proto, config);
    }

    void Json2Proto(const NJson::TJsonValue& json, google::protobuf::Message& proto, const TJson2ProtoConfig& config) {
        proto.Clear();
        MergeJson2Proto(json, proto, config);
    }

    void Json2Proto(const TStringBuf& json, google::protobuf::Message& proto, const TJson2ProtoConfig& config) {
        proto.Clear();
        MergeJson2Proto(json, proto, config);
    }
}
