#include "json_decoder_helpers.h"

#include <library/cpp/sse/sse.h>

#include <contrib/libs/rapidjson/include/rapidjson/error/en.h>
#include <contrib/libs/rapidjson/include/rapidjson/reader.h>

#include <util/generic/ylimits.h>
#include <util/string/builder.h>
#include <util/system/yassert.h>

#include <cstring>
#include <limits>

namespace NMonitoring::NPrivate {
    namespace {

        constexpr size_t BYTE_ONES = std::numeric_limits<size_t>::max() / 0xff;
        constexpr size_t BYTE_LOW_BITS = BYTE_ONES * 0x7f;
        constexpr size_t NOT_FOUND = std::numeric_limits<size_t>::max();
        constexpr TStringBuf METRICS_KEY = "metrics";
        constexpr TStringBuf SENSORS_KEY = "sensors";

        size_t LoadWord(const char* data) noexcept {
            size_t word;
            std::memcpy(&word, data, sizeof(word));
            return word;
        }

        size_t ByteMask(size_t word, char value) noexcept {
            const auto repeated = BYTE_ONES * static_cast<unsigned char>(value);
            const auto difference = word ^ repeated;
            return ~(((difference & BYTE_LOW_BITS) + BYTE_LOW_BITS) | difference | BYTE_LOW_BITS);
        }

        template <typename T>
        bool HasOddBits(T bits) noexcept {
            bool odd = false;
            while (bits != 0) {
                odd = !odd;
                bits &= bits - 1;
            }
            return odd;
        }

        bool HasEvenQuotes(const char* current, const char* end) noexcept {
            bool even = true;

#ifdef ARCADIA_SSE
            constexpr size_t width = sizeof(__m128i);
            const auto quotes = _mm_set1_epi8('"');
            while (static_cast<size_t>(end - current) >= width) {
                const auto value = _mm_loadu_si128(reinterpret_cast<const __m128i*>(current));
                const auto mask = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(value, quotes)));
                even ^= HasOddBits(mask);
                current += width;
            }
#endif

            while (static_cast<size_t>(end - current) >= sizeof(size_t)) {
                even ^= HasOddBits(ByteMask(LoadWord(current), '"'));
                current += sizeof(size_t);
            }

            while (current != end) {
                even ^= *current++ == '"';
            }
            return even;
        }

        const char* FindPreviousByte(const char* begin, const char* current, char value) noexcept {
#ifdef ARCADIA_SSE
            constexpr size_t width = sizeof(__m128i);
            const auto expected = _mm_set1_epi8(value);
            while (static_cast<size_t>(current - begin) >= width) {
                current -= width;
                const auto bytes = _mm_loadu_si128(reinterpret_cast<const __m128i*>(current));
                const auto mask = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(bytes, expected)));
                if (mask != 0) {
                    for (size_t index = width; index != 0; --index) {
                        if (current[index - 1] == value) {
                            return current + index - 1;
                        }
                    }
                }
            }
#endif

            while (static_cast<size_t>(current - begin) >= sizeof(size_t)) {
                current -= sizeof(size_t);
                if (ByteMask(LoadWord(current), value) != 0) {
                    for (size_t index = sizeof(size_t); index != 0; --index) {
                        if (current[index - 1] == value) {
                            return current + index - 1;
                        }
                    }
                }
            }

            while (current != begin) {
                --current;
                if (*current == value) {
                    return current;
                }
            }
            return nullptr;
        }

        bool IsWhitespace(char value) noexcept {
            return value == ' ' || value == '\n' || value == '\r' || value == '\t';
        }

        bool IsEscaped(TStringBuf data, size_t index) noexcept {
            bool escaped = false;
            while (index != 0 && data[--index] == '\\') {
                escaped = !escaped;
            }
            return escaped;
        }

        size_t FindArrayBoundaryBackward(TStringBuf data, size_t to, char boundary) noexcept {
            bool inString = false;
            for (size_t index = data.size(); index > to;) {
                --index;
                const auto value = data[index];
                if (value == '"' && !IsEscaped(data, index)) {
                    inString = !inString;
                } else if (!inString && value == boundary) {
                    return index;
                }
            }
            return NOT_FOUND;
        }

        bool MayBeMetricsArray(TStringBuf data, size_t arrayStart) noexcept {
            size_t index = arrayStart;
            while (index != 0 && IsWhitespace(data[index - 1])) {
                --index;
            }
            if (index == 0 || data[index - 1] != ':') {
                return false;
            }

            --index;
            while (index != 0 && IsWhitespace(data[index - 1])) {
                --index;
            }
            if (index == 0 || data[index - 1] != '"') {
                return false;
            }

            const auto key = data.Head(index - 1).RAfter('"');
            return key == METRICS_KEY || key == SENSORS_KEY || key.Contains('\\');
        }

        size_t FindArrayEnd(TStringBuf data, size_t arrayStart) noexcept {
            const auto* closingBracket = FindPreviousByte(data.data() + arrayStart, data.data() + data.size(), ']');
            if (!closingBracket) {
                return NOT_FOUND;
            }

            const auto closingBracketIndex = static_cast<size_t>(closingBracket - data.data());
            const auto* afterBracket = closingBracket + 1;
            if (!std::memchr(afterBracket, '\\', data.data() + data.size() - afterBracket) &&
                HasEvenQuotes(afterBracket, data.data() + data.size())) {
                return closingBracketIndex;
            }
            return FindArrayBoundaryBackward(data, arrayStart, ']');
        }

        // TODO(SOLOMON-21639): Move the TStringBuf overload to library/cpp/json and remove this copy.
        // Copied from library/cpp/json/json_reader.cpp because TJsonCallbacksWrapper is private to that
        // translation unit. The optimization stays in monlib because downstream canons include source
        // locations from the shared JSON library.
        struct TJsonCallbacksWrapper {
            NJson::TJsonCallbacks& Impl;

            explicit TJsonCallbacksWrapper(NJson::TJsonCallbacks& impl)
                : Impl(impl)
            {
            }

            bool Null() {
                return Impl.OnNull();
            }

            bool Bool(bool value) {
                return Impl.OnBoolean(value);
            }

            template <class T>
            bool ProcessUint(T value) {
                if (Y_LIKELY(value <= ui64(Max<i64>()))) {
                    return Impl.OnInteger(i64(value));
                }
                return Impl.OnUInteger(value);
            }

            bool Int(int value) {
                return Impl.OnInteger(value);
            }

            bool Uint(unsigned value) {
                return ProcessUint(value);
            }

            bool Int64(i64 value) {
                return Impl.OnInteger(value);
            }

            bool Uint64(ui64 value) {
                return ProcessUint(value);
            }

            bool Double(double value) {
                return Impl.OnDouble(value);
            }

            bool RawNumber(const char* value, rapidjson::SizeType size, bool copy) {
                Y_ASSERT(false && "this method should never be called");
                Y_UNUSED(value);
                Y_UNUSED(size);
                Y_UNUSED(copy);
                return true;
            }

            bool String(const char* value, rapidjson::SizeType size, bool copy) {
                Y_ASSERT(copy);
                return Impl.OnString(TStringBuf(value, size));
            }

            bool StartObject() {
                return Impl.OnOpenMap();
            }

            bool Key(const char* value, rapidjson::SizeType size, bool copy) {
                Y_ASSERT(copy);
                return Impl.OnMapKey(TStringBuf(value, size));
            }

            bool EndObject(rapidjson::SizeType memberCount) {
                Y_UNUSED(memberCount);
                return Impl.OnCloseMap();
            }

            bool StartArray() {
                return Impl.OnOpenArray();
            }

            bool EndArray(rapidjson::SizeType elementCount) {
                Y_UNUSED(elementCount);
                return Impl.OnCloseArray();
            }
        };

    } // namespace

    void SkipMetricsArray(rapidjson::MemoryStream& stream, ECommonDataParsingStrategy strategy) noexcept {
        const TStringBuf data(stream.begin_, stream.size_);
        const auto start = stream.Tell();
        const auto end = FindArrayEnd(data, start);
        if (end == NOT_FOUND) {
            return;
        }

        if (strategy == ECommonDataParsingStrategy::CutMetricsArrayValidated) {
            for (auto next = data.find('[', start); next != TStringBuf::npos; next = data.find('[', next + 1)) {
                if (MayBeMetricsArray(data, next)) {
                    return;
                }
            }
        }
        stream.src_ = stream.begin_ + end;
    }

    bool ReadJson(rapidjson::MemoryStream& stream, NJson::TJsonCallbacks* callbacks) {
        TJsonCallbacksWrapper wrapper(*callbacks);
        rapidjson::Reader reader;
        auto result = reader.Parse<rapidjson::kParseValidateEncodingFlag>(stream, wrapper);

        if (result.IsError()) {
            auto reason = TStringBuilder() << "Offset: " << result.Offset()
                                           << ", Code: " << static_cast<int>(result.Code())
                                           << ", Error: " << rapidjson::GetParseError_En(result.Code());
            callbacks->OnError(result.Offset(), reason);
            return false;
        }

        return callbacks->OnEnd();
    }

} // namespace NMonitoring::NPrivate
