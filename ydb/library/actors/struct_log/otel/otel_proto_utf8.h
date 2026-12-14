#pragma once

#include <opentelemetry/proto/common/v1/common.pb.h>

#include <util/charset/utf8.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/string/builder.h>

namespace NActors::NStructuredLog {

using TOtelAnyValue = opentelemetry::proto::common::v1::AnyValue;

inline bool IsStrictUtf8(TStringBuf data) {
    return IsUtf<StrictUTF8::Yes>(data);
}

inline void SetOtelAnyValueString(TOtelAnyValue& value, TStringBuf text) {
    if (IsStrictUtf8(text)) {
        value.set_string_value(text.data(), text.size());
    } else {
        value.set_bytes_value(text.data(), text.size());
    }
}

/// Encodes arbitrary bytes as a strict UTF-8 protobuf string (invalid sequences become \xHH).
inline TString EncodeOtelProtoStringField(TStringBuf raw) {
    if (IsStrictUtf8(raw)) {
        return TString(raw);
    }

    static constexpr char HexDigits[] = "0123456789ABCDEF";

    TStringBuilder encoded;
    const auto* begin = reinterpret_cast<const unsigned char*>(raw.data());
    const auto* end = begin + raw.size();
    const auto* p = begin;
    while (p < end) {
        wchar32 rune = 0;
        size_t runeLen = 0;
        const auto readResult = SafeReadUTF8Char<StrictUTF8::Yes>(rune, runeLen, p, end);
        if (readResult == RECODE_OK) {
            encoded.append(reinterpret_cast<const char*>(p), runeLen);
            p += runeLen;
        } else {
            encoded << "\\x" << HexDigits[p[0] >> 4] << HexDigits[p[0] & 0xF];
            ++p;
        }
    }
    return encoded;
}

}  // namespace NActors::NStructuredLog
