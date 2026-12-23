#include "utf8_decoder.h"

#include <yt/yt/core/misc/error.h>

#include <util/charset/utf8.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf ReplacementCharacter = "\uFFFD";

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TUtf8Transcoder::TUtf8Transcoder(bool enableEncoding, bool replaceInvalidUtf8)
    : EnableEncoding_(enableEncoding)
    , ReplaceInvalidUtf8_(replaceInvalidUtf8)
{ }

TStringBuf TUtf8Transcoder::Encode(TStringBuf str)
{
    if (!EnableEncoding_) {
        return ReplaceInvalidUtf8_ ? EnsureValidUtf8(str) : str;
    }

    Buffer_.clear();

    bool isAscii = true;
    for (int i = 0; i < std::ssize(str); ++i) {
        if (ui8(str[i]) < 128) {
            if (!isAscii) {
                Buffer_.push_back(str[i]);
            }
        } else {
            if (isAscii) {
                Buffer_.resize(i);
                std::copy(str.data(), str.data() + i, Buffer_.data());
                isAscii = false;
            }
            Buffer_.push_back('\xC0' | (ui8(str[i]) >> 6));
            Buffer_.push_back('\x80' | (ui8(str[i]) & ~'\xC0'));
        }
    }

    if (isAscii) {
        return str;
    } else {
        return TStringBuf(Buffer_.data(), Buffer_.size());
    }
}

TStringBuf TUtf8Transcoder::Decode(TStringBuf str)
{
    if (!EnableEncoding_) {
        return str;
    }

    Buffer_.clear();

    bool isAscii = true;
    for (int i = 0; i < std::ssize(str); ++i) {
        if (ui8(str[i]) < 128) {
            if (!isAscii) {
                Buffer_.push_back(str[i]);
            }
        } else if ((str[i] & '\xFC') == '\xC0' && i + 1 < std::ssize(str)) {
            if (isAscii) {
                Buffer_.resize(i);
                std::copy(str.data(), str.data() + i, Buffer_.data());
                isAscii = false;
            }
            Buffer_.push_back(((str[i] & '\x03') << 6) | (str[i + 1] & '\x3F'));
            i += 1;
        } else {
            THROW_ERROR_EXCEPTION("Unicode symbols with codes greater than 255 are not supported. "
                 "Please refer to https://ytsaurus.tech/docs/en/user-guide/storage/formats#json and "
                 "consider using encode_utf8=false in format options");
        }
    }

    if (isAscii) {
        return str;
    } else {
        return TStringBuf(Buffer_.data(), Buffer_.size());
    }
}

TStringBuf TUtf8Transcoder::EnsureValidUtf8(TStringBuf str)
{
    const auto* current = str.begin();
    const auto* end = str.end();
    const auto* utf8End = reinterpret_cast<const unsigned char*>(end);
    const auto* validSegmentStart = current;
    bool replaced = false;

    while (current != end) {
        const auto* utf8Current = reinterpret_cast<const unsigned char*>(current);
        wchar32 rune;
        size_t runeSize;
        // Check the width before the shared reader adds it to the input pointer.
        if (UTF8RuneLen(*utf8Current) <= static_cast<size_t>(end - current) &&
            SafeReadUTF8Char<StrictUTF8::Yes>(rune, runeSize, utf8Current, utf8End) == RECODE_OK)
        {
            current += runeSize;
            continue;
        }

        if (!replaced) {
            Buffer_.clear();
            Buffer_.reserve(str.size());
            replaced = true;
        }

        Buffer_.insert(Buffer_.end(), validSegmentStart, current);
        Buffer_.insert(Buffer_.end(), ReplacementCharacter.begin(), ReplacementCharacter.end());
        validSegmentStart = ++current;
    }

    if (!replaced) {
        return str;
    }

    Buffer_.insert(Buffer_.end(), validSegmentStart, end);
    return TStringBuf(Buffer_.data(), Buffer_.size());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
