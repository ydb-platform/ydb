#include "json.h"

#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
#include <contrib/libs/rapidjson/include/rapidjson/stringbuffer.h>
#include <contrib/libs/rapidjson/include/rapidjson/writer.h>
#include <library/cpp/json/rapidjson_helpers.h>

#include <limits>

namespace NKikimr::NFormats {

namespace {

// NJson::ReadJson does not expose kParseFullPrecisionFlag, and its RapidJSON
// callback adapter is private to the JSON library. This bridge lets CDC and
// replication parse doubles exactly with their existing NJson callbacks.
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

class TCompactWriter: public rapidjson::Writer<rapidjson::StringBuffer> {
public:
    using rapidjson::Writer<rapidjson::StringBuffer>::Writer;

    bool RawNumber(const char* value, rapidjson::SizeType length, bool) {
        return RawValue(value, length, rapidjson::kNumberType);
    }
};

class TRawValueCallbacks: public TRapidJsonCallbacks {
public:
    TRawValueCallbacks(TJsonParserWithRawValues& parser, const NJson::TStringBufStreamWrapper& input)
        : TRapidJsonCallbacks(parser)
        , Parser(parser)
        , Input(input)
    {
    }

    bool Null() {
        return RawBegin ? OnRawScalar(true) : TRapidJsonCallbacks::Null();
    }

    bool Bool(bool value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Bool(value);
    }

    bool Int(int value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Int(value);
    }

    bool Uint(unsigned value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Uint(value);
    }

    bool Int64(i64 value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Int64(value);
    }

    bool Uint64(ui64 value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Uint64(value);
    }

    bool Double(double value) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::Double(value);
    }

    bool String(const char* value, rapidjson::SizeType length, bool copy) {
        return RawBegin ? OnRawScalar(false) : TRapidJsonCallbacks::String(value, length, copy);
    }

    bool StartObject() {
        if (RawBegin) {
            ++RawDepth;
            return true;
        }

        return TRapidJsonCallbacks::StartObject();
    }

    bool Key(const char* value, rapidjson::SizeType length, bool copy) {
        if (RawBegin) {
            return true;
        }

        if (!TRapidJsonCallbacks::Key(value, length, copy)) {
            return false;
        }

        if (Parser.ShouldHandleAsRawValue(TStringBuf(value, length))) {
            // RapidJSON has consumed the key but not the colon or whitespace.
            RawBegin = Input.Tell();
        }
        return true;
    }

    bool EndObject(rapidjson::SizeType count) {
        return RawBegin ? OnRawClose() : TRapidJsonCallbacks::EndObject(count);
    }

    bool StartArray() {
        if (RawBegin) {
            ++RawDepth;
            return true;
        }

        return TRapidJsonCallbacks::StartArray();
    }

    bool EndArray(rapidjson::SizeType count) {
        return RawBegin ? OnRawClose() : TRapidJsonCallbacks::EndArray(count);
    }

private:
    bool OnRawScalar(bool isNull) {
        return RawDepth ? true : OnRawEnd(isNull);
    }

    bool OnRawClose() {
        return --RawDepth ? true : OnRawEnd(false);
    }

    bool OnRawEnd(bool isNull) {
        const auto text = Input.Data.SubStr(*RawBegin, Input.Tell() - *RawBegin);
        RawBegin.reset();
        if (isNull) {
            return Parser.OnNull();
        }

        return Parser.OnString(text.Tail(text.find_first_not_of(" \t\n\r:")));
    }

    TJsonParserWithRawValues& Parser;
    const NJson::TStringBufStreamWrapper& Input;
    std::optional<size_t> RawBegin;
    size_t RawDepth = 0;
};

} // namespace

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser) {
    NJson::TStringBufStreamWrapper input(body);
    TRapidJsonCallbacks callbacks(parser);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseFullPrecisionFlag;
    return reader.Parse<flags>(input, callbacks) && parser.OnEnd();
}

bool ReadJsonWithRawValues(TStringBuf body, TJsonParserWithRawValues& parser) {
    NJson::TStringBufStreamWrapper input(body);
    TRawValueCallbacks callbacks(parser, input);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseFullPrecisionFlag;
    return reader.Parse<flags>(input, callbacks) && parser.OnEnd();
}

std::optional<TString> CompactRawJsonString(TStringBuf json) {
    NJson::TStringBufStreamWrapper input(json);
    rapidjson::StringBuffer output;
    TCompactWriter writer(output);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseNumbersAsStringsFlag;
    if (!reader.Parse<flags>(input, writer)) {
        return std::nullopt;
    }

    return TString(output.GetString(), output.GetSize());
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
