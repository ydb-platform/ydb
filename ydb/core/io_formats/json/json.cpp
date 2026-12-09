#include "json.h"
#include "json_number_tokens.h"

#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
#include <library/cpp/json/rapidjson_helpers.h>

#include <util/stream/str.h>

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

class TNumberTokenCallbacks : public TRapidJsonCallbacks {
public:
    TNumberTokenCallbacks(NJson::TJsonCallbacks& callbacks, TVector<TString>& tokens)
        : TRapidJsonCallbacks(callbacks)
        , Tokens(tokens)
    {}

    bool RawNumber(const char* token, rapidjson::SizeType size, bool) {
        Tokens.emplace_back(token, size);
        return Int64(Tokens.size() - 1);
    }

private:
    TVector<TString>& Tokens;
};

} // namespace

bool TJsonNumberTokens::Parse(TStringBuf body) {
    Tree.SetType(NJson::JSON_UNDEFINED);
    Tokens.clear();
    NJson::TStringBufStreamWrapper input(body);
    NJson::TParserCallbacks parser(Tree);
    TNumberTokenCallbacks callbacks(parser, Tokens);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseNumbersAsStringsFlag;
    return reader.Parse<flags>(input, callbacks) && parser.OnEnd();
}

void TJsonNumberTokens::Write(NJson::TJsonWriter& writer, const NJson::TJsonValue& node) const {
    switch (node.GetType()) {
    case NJson::JSON_INTEGER:
        writer.UnsafeWrite(Tokens.at(node.GetInteger()));
        break;
    case NJson::JSON_MAP:
        writer.OpenMap();
        for (const auto& [key, value] : node.GetMap()) {
            writer.WriteKey(key);
            Write(writer, value);
        }
        writer.CloseMap();
        break;
    case NJson::JSON_ARRAY:
        writer.OpenArray();
        for (const auto& value : node.GetArray()) {
            Write(writer, value);
        }
        writer.CloseArray();
        break;
    default:
        writer.Write(node);
    }
}

TString TJsonNumberTokens::Serialize(const NJson::TJsonValue& node) const {
    TStringStream out;
    NJson::TJsonWriter writer(&out, DefaultJsonWriterConfig(), true);
    Write(writer, node);
    writer.Flush();
    return out.Str();
}

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser) {
    NJson::TStringBufStreamWrapper input(body);
    TRapidJsonCallbacks callbacks(parser);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseFullPrecisionFlag;
    return reader.Parse<flags>(input, callbacks) && parser.OnEnd();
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
