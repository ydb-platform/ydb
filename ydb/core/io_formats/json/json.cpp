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
    TNumberTokenCallbacks(NJson::TJsonCallbacks& callbacks, const NJson::TStringBufStreamWrapper& input,
            TJsonNumberTokens& tokens)
        : TRapidJsonCallbacks(callbacks)
        , Input(input)
        , Tokens(tokens)
    {}

    bool RawNumber(const char*, rapidjson::SizeType size, bool) {
        return Int64(Tokens.Add(Input.Tell() - size, size));
    }

private:
    const NJson::TStringBufStreamWrapper& Input;
    TJsonNumberTokens& Tokens;
};

} // namespace

void TJsonNumberTokens::WriteDocument(NJson::TJsonWriter& writer, TStringBuf body) {
    NJson::TStringBufStreamWrapper input(body);
    NJson::TJsonValue tree;
    NJson::TParserCallbacks parser(tree);
    TJsonNumberTokens tokens;
    TNumberTokenCallbacks callbacks(parser, input, tokens);
    rapidjson::Reader reader;
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseNumbersAsStringsFlag;
    Y_ENSURE(reader.Parse<flags>(input, callbacks) && parser.OnEnd(), "Invalid Json column in change record");
    tokens.Write(writer, tree, body);
}

TString CompactJsonPreservingNumbers(TStringBuf body) {
    TStringStream out;
    NJson::TJsonWriter writer(&out, DefaultJsonWriterConfig(), true);
    TJsonNumberTokens::WriteDocument(writer, body);
    writer.Flush();
    return out.Str();
}

i64 TJsonNumberTokens::Add(size_t offset, size_t length) {
    Tokens.push_back({offset, length});
    return Tokens.size() - 1;
}

i64 TJsonNumberTokens::AddEndingAt(TStringBuf body, size_t end) {
    // The full-precision reader has just consumed a valid number. Its typed
    // callbacks expose the end position but do not pass the token length.
    size_t begin = end;
    while (begin && TStringBuf("-+.0123456789eE").Contains(body[begin - 1])) {
        --begin;
    }
    return Add(begin, end - begin);
}

void TJsonNumberTokens::Write(NJson::TJsonWriter& writer, const NJson::TJsonValue& node, TStringBuf body) const {
    switch (node.GetType()) {
    case NJson::JSON_INTEGER: {
        const auto& span = Tokens.at(node.GetInteger());
        writer.UnsafeWrite(body.SubStr(span.Offset, span.Length));
        break;
    }
    case NJson::JSON_MAP:
        writer.OpenMap();
        for (const auto& [key, value] : node.GetMap()) {
            writer.WriteKey(key);
            Write(writer, value, body);
        }
        writer.CloseMap();
        break;
    case NJson::JSON_ARRAY:
        writer.OpenArray();
        for (const auto& value : node.GetArray()) {
            Write(writer, value, body);
        }
        writer.CloseArray();
        break;
    default:
        writer.Write(node);
    }
}

TString TJsonNumberTokens::Serialize(const NJson::TJsonValue& node, TStringBuf body) const {
    TStringStream out;
    NJson::TJsonWriter writer(&out, DefaultJsonWriterConfig(), true);
    Write(writer, node, body);
    writer.Flush();
    return out.Str();
}

bool ReadJsonWithFullPrecision(TStringBuf body, NJson::TJsonCallbacks& parser) {
    NJson::TStringBufStreamWrapper input(body);
    return ReadJsonWithFullPrecision(input, parser);
}

bool ReadJsonWithFullPrecision(NJson::TStringBufStreamWrapper& input, NJson::TJsonCallbacks& parser) {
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
