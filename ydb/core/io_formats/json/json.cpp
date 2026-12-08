#include "json.h"

#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
#include <library/cpp/json/rapidjson_helpers.h>

#include <cmath>
#include <limits>

namespace NKikimr::NFormats {

namespace {

class TRapidJsonCallbacks {
public:
    explicit TRapidJsonCallbacks(NJson::TJsonCallbacks& callbacks)
        : Callbacks(callbacks)
    {
    }

    bool Null() {
        return Callbacks.OnNull();
    }

    bool Bool(bool value) {
        return Callbacks.OnBoolean(value);
    }

    bool Int(int value) {
        return Callbacks.OnInteger(value);
    }

    bool Uint(unsigned value) {
        return Uint64(value);
    }

    bool Int64(i64 value) {
        return Callbacks.OnInteger(value);
    }

    bool Uint64(ui64 value) {
        if (value <= ui64(Max<i64>())) {
            return Callbacks.OnInteger(i64(value));
        }
        return Callbacks.OnUInteger(value);
    }

    bool Double(double value) {
        return Callbacks.OnDouble(value);
    }

    bool RawNumber(const char*, rapidjson::SizeType, bool) {
        return false;
    }

    bool String(const char* value, rapidjson::SizeType length, bool) {
        return Callbacks.OnString(TStringBuf(value, length));
    }

    bool StartObject() {
        return Callbacks.OnOpenMap();
    }

    bool Key(const char* value, rapidjson::SizeType length, bool) {
        return Callbacks.OnMapKey(TStringBuf(value, length));
    }

    bool EndObject(rapidjson::SizeType) {
        return Callbacks.OnCloseMap();
    }

    bool StartArray() {
        return Callbacks.OnOpenArray();
    }

    bool EndArray(rapidjson::SizeType) {
        return Callbacks.OnCloseArray();
    }

private:
    NJson::TJsonCallbacks& Callbacks;
};

void WriteJsonValue(NJson::TJsonWriter& writer, const NJson::TJsonValue& value) {
    if (value.IsMap()) {
        writer.OpenMap();
        for (const auto& [key, item] : value.GetMap()) {
            writer.WriteKey(key);
            WriteJsonValue(writer, item);
        }
        writer.CloseMap();
    } else if (value.IsArray()) {
        writer.OpenArray();
        for (const auto& item : value.GetArray()) {
            WriteJsonValue(writer, item);
        }
        writer.CloseArray();
    } else if (value.GetType() == NJson::JSON_DOUBLE && value.GetDouble() == 0.0 && std::signbit(value.GetDouble())) {
        // Integer parsing of "-0" loses its sign during replication.
        writer.UnsafeWrite("-0.0");
    } else {
        writer.Write(value);
    }
}

} // namespace

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser) {
    NJson::TStringBufStreamWrapper input(body);
    TRapidJsonCallbacks callbacks(parser);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseFullPrecisionFlag;
    return reader.Parse<flags>(input, callbacks) && parser.OnEnd();
}

TString WriteChangeRecordJson(const NJson::TJsonValue& value, const NJson::TJsonWriterConfig& config) {
    TStringStream out;
    NJson::TJsonWriter writer(&out, config, true);
    WriteJsonValue(writer, value);
    writer.Flush();
    return out.Str();
}

NJson::TJsonWriterConfig DefaultJsonWriterConfig() {
    constexpr ui32 doubleNDigits = std::numeric_limits<double>::max_digits10;
    constexpr ui32 floatNDigits = std::numeric_limits<float>::max_digits10;
    constexpr EFloatToStringMode floatMode = EFloatToStringMode::PREC_NDIGITS;
    return NJson::TJsonWriterConfig {
        .DoubleNDigits = doubleNDigits,
        .FloatNDigits = floatNDigits,
        .FloatToStringMode = floatMode,
        .ValidateUtf8 = false,
        .WriteNanAsString = true,
    };
}

NJson::TJsonReaderConfig DefaultJsonReaderConfig() {
    NJson::TJsonReaderConfig config;
    config.DontValidateUtf8 = true;
    return config;
}

} // namespace NKikimr::NFormats
