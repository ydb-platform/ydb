#include "escaping.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>

#include <array>
#include <utility>

namespace NYql {
namespace {

TString Escape(TStringBuf input, bool binary = false) {
    TString output;
    TStringOutput stream(output);
    if (binary) {
        EscapeBinaryAtom(input, '"', &stream);
    } else {
        EscapeArbitraryAtom(input, '"', &stream);
    }
    return output;
}

void CheckRoundTrip(TStringBuf input, bool binary) {
    const TString encoded = Escape(input, binary);
    const TStringBuf payload = TStringBuf(encoded).SubStr(binary ? 2 : 1);
    TString decoded;
    TStringOutput stream(decoded);
    size_t readBytes = 0;
    const auto status = binary
                            ? UnescapeBinaryAtom(payload, '"', &stream, &readBytes)
                            : UnescapeArbitraryAtom(payload, '"', &stream, &readBytes);
    UNIT_ASSERT_C(status == EUnescapeResult::OK, UnescapeResultToString(status));
    // Binary decoding leaves the closing quote for the caller to consume.
    UNIT_ASSERT_VALUES_EQUAL(readBytes, payload.size() - (binary ? 1 : 0));
    UNIT_ASSERT_STRINGS_EQUAL(decoded, input);
}

} // namespace

Y_UNIT_TEST_SUITE(TAtomEscaping) {
Y_UNIT_TEST(ExactRepresentation) {
    UNIT_ASSERT_STRINGS_EQUAL(Escape(""), "\"\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape(TStringBuf("\0", 1)), "\"\\x00\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape("\a\b\f\n\r\t\v"), "\"\\a\\b\\f\\n\\r\\t\\v\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape("\"\\"), "\"\\\"\\\\\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape("é😀"), "\"\\u00E9\\U0001F600\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape(TStringBuf("\xff\xc3", 2)), "\"\\xFF\\xC3\"");
    UNIT_ASSERT_STRINGS_EQUAL(Escape(TStringBuf("\0\xff", 2), true), "x\"00FF\"");
}

Y_UNIT_TEST(AllShortByteStringsRoundTrip) {
    for (const bool binary : {false, true}) {
        CheckRoundTrip("", binary);
        for (unsigned first = 0; first < 256; ++first) {
            const TString prefix(1, static_cast<char>(first));
            CheckRoundTrip(prefix, binary);
            for (unsigned second = 0; second < 256; ++second) {
                CheckRoundTrip(prefix + TString(1, static_cast<char>(second)), binary);
            }
        }
        CheckRoundTrip("é😀", binary);
    }
}

Y_UNIT_TEST(InvalidEscapes) {
    const std::array<std::pair<TStringBuf, EUnescapeResult>, 6> cases = {{
        {"\\", EUnescapeResult::INVALID_ESCAPE_SEQUENCE},
        {"\\0\"", EUnescapeResult::INVALID_OCTAL},
        {"\\xG0\"", EUnescapeResult::INVALID_HEXADECIMAL},
        {"\\uD800\"", EUnescapeResult::INVALID_UNICODE},
        {"\\U00110000\"", EUnescapeResult::INVALID_UNICODE},
        {"", EUnescapeResult::INVALID_END},
    }};
    for (const auto& [input, expected] : cases) {
        TString output;
        TStringOutput stream(output);
        size_t readBytes = 0;
        const auto status = UnescapeArbitraryAtom(input, '"', &stream, &readBytes);
        UNIT_ASSERT_C(status == expected, UnescapeResultToString(status));
        UNIT_ASSERT(readBytes <= input.size());
    }
}
} // Y_UNIT_TEST_SUITE(TAtomEscaping)

} // namespace NYql
