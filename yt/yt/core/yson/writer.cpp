#include "writer.h"
#include "detail.h"
#include "format.h"

#include <library/cpp/yt/coding/varint.h>

#include <library/cpp/yt/error/text_yson.h>

#include <util/charset/utf8.h>

#include <util/stream/buffer.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <utility>

namespace NYT::NYson {

////////////////////////////////////////////////////////////////////////////////

// Copied from <util/string/escape.cpp>
namespace {

static inline char HexDigit(char value) {
    YT_ASSERT(value < 16);
    if (value < 10)
        return '0' + value;
    else
        return 'A' + value - 10;
}

static inline char OctDigit(char value) {
    YT_ASSERT(value < 8);
    return '0' + value;
}

static inline bool IsPrintable(char c) {
    return c >= 32 && c <= 126;
}

static inline bool IsHexDigit(char c) {
    return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'F') || (c >= 'a' && c <= 'f');
}

static inline bool IsOctDigit(char c) {
    return  c >= '0' && c <= '7';
}

static const size_t ESCAPE_C_BUFFER_SIZE = 4;
static constexpr size_t IntegerToStringBufferSize = 32;
static constexpr size_t DoubleToStringBufferSize = 32;
static constexpr size_t ShortStringMaxLength = 15;

struct TEscapeNeededTable
{
    std::array<bool, 256> Data;

    constexpr TEscapeNeededTable()
        : Data()
    {
        for (int value = 0; value < 256; ++value) {
            Data[value] = value == '"' || value == '\\' || !(value >= 32 && value <= 126);
        }
    }
};

constexpr TEscapeNeededTable EscapeNeededTable;

static inline size_t EscapeC(unsigned char c, char next, char r[ESCAPE_C_BUFFER_SIZE]) {
    // (1) Printable characters go as-is, except backslash and double quote.
    // (2) Characters \r, \n, \t and \0 ... \7 replaced by their simple escape characters (if possible).
    // (3) Otherwise, character is encoded using hexadecimal escape sequence (if possible), or octal.
    if (c == '\"') {
        r[0] = '\\';
        r[1] = '\"';
        return 2;
    } else if (c == '\\') {
        r[0] = '\\';
        r[1] = '\\';
        return 2;
    } else if (IsPrintable(c)) {
        r[0] = c;
        return 1;
    } else if (c == '\r') {
        r[0] = '\\';
        r[1] = 'r';
        return 2;
    } else if (c == '\n') {
        r[0] = '\\';
        r[1] = 'n';
        return 2;
    } else if (c == '\t') {
        r[0] = '\\';
        r[1] = 't';
        return 2;
    } else if (c < 8 && !IsOctDigit(next)) {
        r[0] = '\\';
        r[1] = OctDigit(c);
        return 2;
    } else if (!IsHexDigit(next)) {
        r[0] = '\\';
        r[1] = 'x';
        r[2] = HexDigit((c & 0xF0) >> 4);
        r[3] = HexDigit((c & 0x0F) >> 0);
        return 4;
    } else {
        r[0] = '\\';
        r[1] = OctDigit((c & 0700) >> 6);
        r[2] = OctDigit((c & 0070) >> 3);
        r[3] = OctDigit((c & 0007) >> 0);
        return 4;
    }
}

Y_FORCE_INLINE char GetNextCharOrZero(const char* str, size_t len, size_t index)
{
    return index + 1 < len ? str[index + 1] : 0;
}

Y_NO_INLINE size_t EscapeShortStringToBuffer(char* buffer, TStringBuf value, size_t escapedPosition)
{
    char* current = buffer + escapedPosition + 1;
    for (size_t index = escapedPosition; index < value.length(); ++index) {
        current += EscapeC(
            static_cast<unsigned char>(value[index]),
            GetNextCharOrZero(value.data(), value.length(), index),
            current);
    }
    *current++ = '"';
    return current - buffer;
}

template <class TOutput>
void BufferedEscapeC(const char* str, size_t len, TOutput* output)
{
    size_t literalBegin = 0;
    for (size_t index = 0; index < len; ++index) {
        if (str[index] != '"' && str[index] != '\\' && IsPrintable(str[index])) {
            continue;
        }

        output->Write(str + literalBegin, index - literalBegin);
        literalBegin = index + 1;

        auto* buffer = output->GetDirectWriteBuffer();
        output->AdvanceDirectWrite(EscapeC(str[index], GetNextCharOrZero(str, len, index), buffer));
    }

    output->Write(str + literalBegin, len - literalBegin);
}

template <class TOutput>
void BufferedWriteUtf8String(const char* str, size_t len, TOutput* output)
{
    const auto* ustr = reinterpret_cast<const unsigned char*>(str);
    for (size_t i = 0; i < len;) {
        size_t runeLen;
        YT_VERIFY(RECODE_OK == GetUTF8CharLen(runeLen, ustr + i, ustr + len));
        if (runeLen > 1) {
            output->Write(ustr + i, runeLen);
            i += runeLen;
        } else {
            YT_ASSERT(1 == runeLen);
            // #EscapeC() handles single-byte characters, including control ones like `\t` and `\n`.
            auto* buffer = output->GetDirectWriteBuffer();
            output->AdvanceDirectWrite(EscapeC(ustr[i], GetNextCharOrZero(str, len, i), buffer));
            ++i;
        }
    }
}

// Copies up to 64 bytes: a length in (N, 2N] takes two overlapping N-byte copies of the head and the tail, as in the
// small-size paths of optimized memcpy() implementations. Shorter lengths are checked first since keys are mostly
// short. A variable-length std::memcpy() is a libc call that dispatches on the size, which costs more than the copy
// itself for typical keys and short values.
constexpr size_t MaxShortCopyLength = 64;

Y_FORCE_INLINE void CopyShort(char* destination, const char* source, size_t length)
{
    static_assert(MaxShortCopyLength <= 64);
    YT_ASSERT(length <= MaxShortCopyLength);
    if (length <= 4) {
        for (const char* end = source + length; source != end; ++source, ++destination) {
            *destination = *source;
        }
    } else if (length <= 8) {
        std::memcpy(destination, source, 4);
        std::memcpy(destination + length - 4, source + length - 4, 4);
    } else if (length <= 16) {
        std::memcpy(destination, source, 8);
        std::memcpy(destination + length - 8, source + length - 8, 8);
    } else if (length <= 32) {
        std::memcpy(destination, source, 16);
        std::memcpy(destination + length - 16, source + length - 16, 16);
    } else {
        std::memcpy(destination, source, 32);
        std::memcpy(destination + length - 32, source + length - 32, 32);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TBufferedYsonWriter::TInlineBuffer::TInlineBuffer(IOutputStream* underlyingStream)
    : UnderlyingStream_(underlyingStream)
{
    YT_ASSERT(UnderlyingStream_);
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::Write(const void* data, size_t length)
{
    if (length == 0) [[unlikely]] {
        return;
    }

    if (length < FlushThreshold - Size_) [[likely]] {
        std::memcpy(GetDirectWriteBuffer(), data, length);
        Size_ += length;
    } else {
        WriteSlow(data, length);
    }
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::Write(TStringBuf value)
{
    Write(value.data(), value.length());
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::Write(char value)
{
    *GetDirectWriteBuffer() = value;
    if (++Size_ == FlushThreshold) [[unlikely]] {
        Flush();
    }
}

Y_FORCE_INLINE char* TBufferedYsonWriter::TInlineBuffer::GetDirectWriteBuffer()
{
    return Buffer_ + Size_;
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::AdvanceDirectWrite(size_t length)
{
    YT_ASSERT(Size_ < FlushThreshold);
    YT_ASSERT(length <= MaxDirectWriteSize);
    YT_ASSERT(length <= BufferCapacity - Size_);
    Size_ += length;
    if (Size_ >= FlushThreshold) [[unlikely]] {
        Flush();
    }
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::WriteRepeated(char value, size_t length)
{
    while (length != 0) {
        size_t chunkLength = std::min(length, MaxDirectWriteSize);
        std::memset(GetDirectWriteBuffer(), value, chunkLength);
        AdvanceDirectWrite(chunkLength);
        length -= chunkLength;
    }
}

void TBufferedYsonWriter::TInlineBuffer::WriteSlow(const void* data, size_t length)
{
    if (length >= FlushThreshold) {
        Flush();
        UnderlyingStream_->Write(data, length);
    } else {
        YT_ASSERT(length <= MaxDirectWriteSize);
        std::memcpy(GetDirectWriteBuffer(), data, length);
        AdvanceDirectWrite(length);
    }
}

Y_FORCE_INLINE void TBufferedYsonWriter::TInlineBuffer::Flush()
{
    if (Size_ != 0) {
        size_t size = std::exchange(Size_, 0);
        UnderlyingStream_->Write(Buffer_, size);
    }
}

////////////////////////////////////////////////////////////////////////////////

TBufferedYsonWriter::TBufferedYsonWriter(
    IOutputStream* stream,
    EYsonFormat format,
    EYsonType type,
    bool enableRaw,
    int indent,
    bool passThroughUtf8Characters)
    : Format_(format)
    , Type_(type)
    , EnableRaw_(enableRaw)
    , IndentSize_(std::max(indent, 0))
    , PassThroughUtf8Characters_(passThroughUtf8Characters)
    , Buffer_(stream)
{ }

TBufferedYsonWriter::~TBufferedYsonWriter()
{
    try {
        Buffer_.Flush();
    } catch (...) {
    }
}

void TBufferedYsonWriter::WriteIndent()
{
    if (Depth_ <= 0) {
        return;
    }
    Buffer_.WriteRepeated(' ', static_cast<size_t>(IndentSize_) * Depth_);
}

Y_FORCE_INLINE void TBufferedYsonWriter::EndNode()
{
    if (Depth_ == 0) {
        if (Type_ != EYsonType::Node) {
            Buffer_.Write(NDetail::ItemSeparatorSymbol);
            if (Format_ != EYsonFormat::Binary) {
                Buffer_.Write('\n');
            }
        }
    } else {
        Buffer_.Write(NDetail::ItemSeparatorSymbol);
        if (Format_ == EYsonFormat::Pretty) {
            Buffer_.Write('\n');
        }
    }
}

void TBufferedYsonWriter::BeginCollection(char ch)
{
    ++Depth_;
    EmptyPrettyCollection_ = true;
    Buffer_.Write(ch);
}

void TBufferedYsonWriter::CollectionItem()
{
    if (Format_ == EYsonFormat::Pretty) {
        if (EmptyPrettyCollection_ && Depth_ > 0) {
            Buffer_.Write('\n');
        }
        WriteIndent();
    }
    EmptyPrettyCollection_ = false;
}

void TBufferedYsonWriter::EndCollection(char ch)
{
    --Depth_;
    if (Format_ == EYsonFormat::Pretty && !EmptyPrettyCollection_) {
        WriteIndent();
    }
    EmptyPrettyCollection_ = false;
    Buffer_.Write(ch);
}

void TBufferedYsonWriter::WriteStringScalar(TStringBuf value)
{
    if (Format_ == EYsonFormat::Binary) {
        if (value.length() > std::numeric_limits<i32>::max()) [[unlikely]] {
            THROW_ERROR_EXCEPTION("Binary YSON string length exceeds the signed 32-bit limit")
                .With("length", value.length())
                .With("limit", std::numeric_limits<i32>::max());
        }

        static_assert(MaxDirectWriteSize >= 1 + MaxVarInt32Size);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        buffer[0] = NDetail::StringMarker;
        size_t length = 1 + WriteVarInt32(buffer + 1, static_cast<i32>(value.length()));
        Buffer_.AdvanceDirectWrite(length);
        Buffer_.Write(value.begin(), value.length());
        return;
    }

    if (!PassThroughUtf8Characters_ && value.length() <= ShortStringMaxLength) {
        static_assert(MaxDirectWriteSize >= 2 + ESCAPE_C_BUFFER_SIZE * ShortStringMaxLength);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        buffer[0] = '"';

        size_t index = 0;
        for (; index < value.length(); ++index) {
            if (EscapeNeededTable.Data[static_cast<ui8>(value[index])]) [[unlikely]] {
                break;
            }
            buffer[index + 1] = value[index];
        }

        if (index == value.length()) [[likely]] {
            buffer[value.length() + 1] = '"';
            Buffer_.AdvanceDirectWrite(value.length() + 2);
        } else {
            Buffer_.AdvanceDirectWrite(EscapeShortStringToBuffer(buffer, value, index));
        }
    } else {
        WriteTextStringScalarSlow(value);
    }
}

Y_NO_INLINE void TBufferedYsonWriter::WriteTextStringScalarSlow(TStringBuf value)
{
    Buffer_.Write('"');
    if (PassThroughUtf8Characters_ && IsUtf(value)) {
        BufferedWriteUtf8String(value.data(), value.length(), &Buffer_);
    } else {
        BufferedEscapeC(value.data(), value.length(), &Buffer_);
    }
    Buffer_.Write('"');
}

void TBufferedYsonWriter::OnStringScalar(TStringBuf value)
{
    WriteStringScalar(value);
    EndNode();
}

void TBufferedYsonWriter::OnInt64Scalar(i64 value)
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        DoOnInt64Scalar(value);
        return;
    }

    static_assert(MaxDirectWriteSize >= MaxVarInt64Size + 2);
    auto* buffer = Buffer_.GetDirectWriteBuffer();
    buffer[0] = NDetail::Int64Marker;
    size_t length = 1 + WriteVarInt64(buffer + 1, value);
    buffer[length++] = NDetail::ItemSeparatorSymbol;
    Buffer_.AdvanceDirectWrite(length);
}

Y_NO_INLINE void TBufferedYsonWriter::DoOnInt64Scalar(i64 value)
{
    if (Format_ == EYsonFormat::Binary) {
        static_assert(MaxDirectWriteSize >= MaxVarInt64Size);
        Buffer_.Write(NDetail::Int64Marker);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        Buffer_.AdvanceDirectWrite(WriteVarInt64(buffer, value));
    } else {
        static_assert(MaxDirectWriteSize >= IntegerToStringBufferSize);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        Buffer_.AdvanceDirectWrite(::ToString(value, buffer, IntegerToStringBufferSize));
    }
    EndNode();
}

void TBufferedYsonWriter::OnUint64Scalar(ui64 value)
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        DoOnUint64Scalar(value);
        return;
    }

    static_assert(MaxDirectWriteSize >= MaxVarUint64Size + 2);
    auto* buffer = Buffer_.GetDirectWriteBuffer();
    buffer[0] = NDetail::Uint64Marker;
    size_t length = 1 + WriteVarUint64(buffer + 1, value);
    buffer[length++] = NDetail::ItemSeparatorSymbol;
    Buffer_.AdvanceDirectWrite(length);
}

Y_NO_INLINE void TBufferedYsonWriter::DoOnUint64Scalar(ui64 value)
{
    if (Format_ == EYsonFormat::Binary) {
        static_assert(MaxDirectWriteSize >= MaxVarUint64Size);
        Buffer_.Write(NDetail::Uint64Marker);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        Buffer_.AdvanceDirectWrite(WriteVarUint64(buffer, value));
    } else {
        static_assert(MaxDirectWriteSize >= IntegerToStringBufferSize);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        size_t length = ::ToString(value, buffer, IntegerToStringBufferSize);
        buffer[length++] = 'u';
        Buffer_.AdvanceDirectWrite(length);
    }
    EndNode();
}

void TBufferedYsonWriter::OnDoubleScalar(double value)
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        DoOnDoubleScalar(value);
        return;
    }

    static_assert(MaxDirectWriteSize >= sizeof(double) + 2);
    auto* buffer = Buffer_.GetDirectWriteBuffer();
    buffer[0] = NDetail::DoubleMarker;
    std::memcpy(buffer + 1, &value, sizeof(value));
    buffer[sizeof(value) + 1] = NDetail::ItemSeparatorSymbol;
    Buffer_.AdvanceDirectWrite(sizeof(value) + 2);
}

Y_NO_INLINE void TBufferedYsonWriter::DoOnDoubleScalar(double value)
{
    if (Format_ == EYsonFormat::Binary) {
        Buffer_.Write(NDetail::DoubleMarker);
        Buffer_.Write(&value, sizeof(double));
    } else {
        static_assert(MaxDirectWriteSize >= DoubleToStringBufferSize);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        auto str = TStringBuf(
            buffer,
            NYT::NDetail::FloatToStringWithNanInf(value, buffer, DoubleToStringBufferSize));
        const bool addDecimalPoint =
            str.find('.') == std::string::npos &&
            str.find('e') == std::string::npos &&
            std::isfinite(value);
        Buffer_.AdvanceDirectWrite(str.length());
        if (addDecimalPoint) {
            Buffer_.Write(".");
        }
    }
    EndNode();
}

void TBufferedYsonWriter::OnBooleanScalar(bool value)
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        DoOnBooleanScalar(value);
        return;
    }

    static_assert(MaxDirectWriteSize >= 2);
    auto* buffer = Buffer_.GetDirectWriteBuffer();
    buffer[0] = value ? NDetail::TrueMarker : NDetail::FalseMarker;
    buffer[1] = NDetail::ItemSeparatorSymbol;
    Buffer_.AdvanceDirectWrite(2);
}

Y_NO_INLINE void TBufferedYsonWriter::DoOnBooleanScalar(bool value)
{
    if (Format_ == EYsonFormat::Binary) {
        Buffer_.Write(value ? NDetail::TrueMarker : NDetail::FalseMarker);
    } else {
        Buffer_.Write(value ? TStringBuf("%true") : TStringBuf("%false"));
    }
    EndNode();
}

void TBufferedYsonWriter::OnEntity()
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        DoOnEntity();
        return;
    }

    static_assert(MaxDirectWriteSize >= 2);
    auto* buffer = Buffer_.GetDirectWriteBuffer();
    buffer[0] = NDetail::EntitySymbol;
    buffer[1] = NDetail::ItemSeparatorSymbol;
    Buffer_.AdvanceDirectWrite(2);
}

Y_NO_INLINE void TBufferedYsonWriter::DoOnEntity()
{
    Buffer_.Write(NDetail::EntitySymbol);
    EndNode();
}

void TBufferedYsonWriter::OnBeginList()
{
    BeginCollection(NDetail::BeginListSymbol);
}

void TBufferedYsonWriter::OnListItem()
{
    if (Format_ != EYsonFormat::Binary || Depth_ == 0) [[unlikely]] {
        CollectionItem();
    }
}

void TBufferedYsonWriter::OnEndList()
{
    EndCollection(NDetail::EndListSymbol);
    EndNode();
}

void TBufferedYsonWriter::OnBeginMap()
{
    BeginCollection(NDetail::BeginMapSymbol);
}

void TBufferedYsonWriter::OnKeyedItem(TStringBuf key)
{
    CollectionItem();

    WriteStringScalar(key);

    if (Format_ == EYsonFormat::Pretty) {
        static_assert(MaxDirectWriteSize >= 3);
        auto* buffer = Buffer_.GetDirectWriteBuffer();
        buffer[0] = ' ';
        buffer[1] = NDetail::KeyValueSeparatorSymbol;
        buffer[2] = ' ';
        Buffer_.AdvanceDirectWrite(3);
    } else {
        Buffer_.Write(NDetail::KeyValueSeparatorSymbol);
    }
}

void TBufferedYsonWriter::OnEndMap()
{
    EndCollection(NDetail::EndMapSymbol);
    EndNode();
}

void TBufferedYsonWriter::OnBeginAttributes()
{
    BeginCollection(NDetail::BeginAttributesSymbol);
}

void TBufferedYsonWriter::OnEndAttributes()
{
    EndCollection(NDetail::EndAttributesSymbol);
    if (Format_ == EYsonFormat::Pretty) {
        Buffer_.Write(' ');
    }
}

void TBufferedYsonWriter::OnRaw(TStringBuf yson, EYsonType type)
{
    if (!EnableRaw_) {
        TYsonConsumerBase::OnRaw(yson, type);
        return;
    }

    // A dedicated fragment path allows large writes to tail-call #WriteSlow().
    if (type != EYsonType::Node) {
        Buffer_.Write(yson);
        return;
    }

    Buffer_.Write(yson);
    EndNode();
}

void TBufferedYsonWriter::Flush()
{
    Buffer_.Flush();
}

int TBufferedYsonWriter::GetDepth() const
{
    return Depth_;
}

////////////////////////////////////////////////////////////////////////////////

TBufferedBinaryYsonWriter::TBufferedBinaryYsonWriter(
    IZeroCopyOutput* stream,
    EYsonType type,
    bool enableRaw,
    std::optional<int> nestingLevelLimit)
    : Current_(Buffer_)
    , Limit_(Buffer_ + BufferThreshold)
    , SeparatorDepth_(type != EYsonType::Node ? 1 : 0)
    , SeparatorDepthLimit_(
        std::min(nestingLevelLimit.value_or(std::numeric_limits<int>::max()), std::numeric_limits<int>::max() - 1) +
        (type != EYsonType::Node ? 1 : 0))
    , Stream_(stream)
    , EnableRaw_(enableRaw)
    , TopLevelSeparator_(type != EYsonType::Node)
{
    YT_ASSERT(stream);
}

TBufferedBinaryYsonWriter::~TBufferedBinaryYsonWriter()
{
    try {
        Flush();
    } catch (...) {
    }
}

// Takes |limit| to work around aliasing: tokens are stored through char*, which may alias any object, so reading
// #Limit_ after the stores would reload it from memory. For the same reason, the operations read #Limit_ and
// #SeparatorDepth_ before storing the token.
Y_FORCE_INLINE void TBufferedBinaryYsonWriter::Commit(char* current, char* limit)
{
    Current_ = current;

    if (current >= limit) [[unlikely]] {
        Refill();
    }
}

void TBufferedBinaryYsonWriter::LeaveRegion()
{
    // The unwritten rest of the region becomes the tail.
    CommittedSize_ += Current_ - RegionStart_;
    TailBegin_ = Current_;
    RegionStart_ = nullptr;
    Current_ = Buffer_;
    Limit_ = Buffer_ + BufferThreshold;
}

void TBufferedBinaryYsonWriter::Refill()
{
    if (RegionStart_) {
        // The rest is too small for direct writes; keep it for the buffer contents.
        LeaveRegion();
    } else if (!Overflowed_) {
        // The first overflow is written with #Write(), which is cheaper than #Next() and #Undo() for small documents.
        Overflowed_ = true;
        Flush();
    } else {
        size_t size = Current_ - Buffer_;
        Current_ = Buffer_;
        WriteToRegions({TStringBuf(Buffer_, size)});
    }
}

void TBufferedBinaryYsonWriter::WriteToRegions(std::initializer_list<TStringBuf> parts)
{
    YT_ASSERT(!RegionStart_);
    char* current = TailBegin_;
    char* end = TailEnd_;
    // A throwing #Next() must not leave a tail that was already filled.
    TailBegin_ = nullptr;
    TailEnd_ = nullptr;

    for (auto data : parts) {
        while (!data.empty()) {
            if (current == end) {
                void* region;
                size_t regionSize = Stream_->Next(&region);

                YT_VERIFY(regionSize != 0);

                current = static_cast<char*>(region);
                end = current + regionSize;
            }

            size_t chunkLength = std::min<size_t>(data.length(), end - current);
            std::memcpy(current, data.data(), chunkLength);
            current += chunkLength;
            CommittedSize_ += chunkLength;
            data.Skip(chunkLength);
        }
    }

    if (static_cast<size_t>(end - current) >= MinRegionSize) {
        RegionStart_ = current;
        TailBegin_ = nullptr;
        TailEnd_ = end;
        Current_ = current;
        Limit_ = end - MaxDirectWriteSize;
    } else if (current != end) {
        TailBegin_ = current;
        TailEnd_ = end;
    }
}

void TBufferedBinaryYsonWriter::WriteDataSlow(TStringBuf data)
{
    if (!Overflowed_ || data.length() >= LargeDataSize) {
        // As in #Refill(), the first overflow goes with #Write(). Large data does too, so the stream can pass it
        // through without an extra copy (e.g. #TBufferedOutput).
        Flush();
        Overflowed_ = true;
        Stream_->Write(data.data(), data.length());
        CommittedSize_ += data.length();
        return;
    }

    if (RegionStart_) {
        LeaveRegion();
    }

    size_t size = Current_ - Buffer_;
    Current_ = Buffer_;
    WriteToRegions({TStringBuf(Buffer_, size), data});
}

char* TBufferedBinaryYsonWriter::WriteStringSlow(char* current, TStringBuf value)
{
    Current_ = current;
    WriteDataSlow(value);
    return Current_;
}

void TBufferedBinaryYsonWriter::ThrowDepthLimitExceeded()
{
    THROW_ERROR_EXCEPTION(EErrorCode::DepthLimitExceeded, "Depth limit exceeded while writing YSON")
        .With("limit", SeparatorDepthLimit_ - static_cast<int>(TopLevelSeparator_));
}

void TBufferedBinaryYsonWriter::ThrowStringTooLong(size_t length)
{
    THROW_ERROR_EXCEPTION("Binary YSON string length exceeds the signed 32-bit limit")
        .With("length", length)
        .With("limit", std::numeric_limits<i32>::max());
}

Y_FORCE_INLINE char* TBufferedBinaryYsonWriter::WriteString(char* current, char** limit, TStringBuf value)
{
    // A short string with its header and a separator fits into the slack.
    static_assert(MaxDirectWriteSize >= 1 + MaxVarInt32Size + MaxShortCopyLength + 1);

    if (value.length() > static_cast<size_t>(std::numeric_limits<i32>::max())) [[unlikely]] {
        ThrowStringTooLong(value.length());
    }

    current[0] = NDetail::StringMarker;
    current += 1 + WriteVarInt32(current + 1, static_cast<i32>(value.length()));

    if (value.length() <= MaxShortCopyLength) [[likely]] {
        CopyShort(current, value.data(), value.length());
        return current + value.length();
    }

    // Leave room for one more byte.
    if (value.length() < static_cast<size_t>(*limit + MaxDirectWriteSize - current)) [[likely]] {
        std::memcpy(current, value.data(), value.length());
        return current + value.length();
    }

    current = WriteStringSlow(current, value);
    *limit = Limit_;
    return current;
}

Y_FORCE_INLINE void TBufferedBinaryYsonWriter::WriteData(TStringBuf data)
{
    if (data.empty()) [[unlikely]] {
        return;
    }

    char* current = Current_;
    char* limit = Limit_;

    if (data.length() <= static_cast<size_t>(limit + MaxDirectWriteSize - current)) [[likely]] {
        std::memcpy(current, data.data(), data.length());
        Commit(current + data.length(), limit);
    } else {
        WriteDataSlow(data);
    }
}

void TBufferedBinaryYsonWriter::Flush()
{
    if (TailEnd_) [[unlikely]] {
        FlushSlow();
        return;
    }

    if (Current_ != Buffer_) {
        size_t size = Current_ - Buffer_;
        Current_ = Buffer_;
        Stream_->Write(Buffer_, size);
        CommittedSize_ += size;
    }
}

void TBufferedBinaryYsonWriter::FlushSlow()
{
    if (RegionStart_) {
        LeaveRegion();
    }

    size_t size = Current_ - Buffer_;
    Current_ = Buffer_;
    size_t tailSize = TailEnd_ - TailBegin_;
    size_t chunkLength = std::min(size, tailSize);
    std::memcpy(TailBegin_, Buffer_, chunkLength);
    CommittedSize_ += chunkLength;
    TailBegin_ = nullptr;
    TailEnd_ = nullptr;

    if (chunkLength < tailSize) {
        Stream_->Undo(tailSize - chunkLength);
    } else if (chunkLength < size) {
        Stream_->Write(Buffer_ + chunkLength, size - chunkLength);
        CommittedSize_ += size - chunkLength;
    }
}

int TBufferedBinaryYsonWriter::GetDepth() const
{
    return SeparatorDepth_ - static_cast<int>(TopLevelSeparator_);
}

ui64 TBufferedBinaryYsonWriter::GetTotalWrittenSize() const
{
    return CommittedSize_ + (Current_ - (RegionStart_ ? RegionStart_ : Buffer_));
}

void TBufferedBinaryYsonWriter::OnStringScalar(TStringBuf value)
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current = WriteString(current, &limit, value);
    *current = NDetail::ItemSeparatorSymbol;
    Commit(current + separator, limit);
}

void TBufferedBinaryYsonWriter::OnInt64Scalar(i64 value)
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current[0] = NDetail::Int64Marker;
    current += 1 + WriteVarInt64(current + 1, value);
    *current = NDetail::ItemSeparatorSymbol;
    Commit(current + separator, limit);
}

void TBufferedBinaryYsonWriter::OnUint64Scalar(ui64 value)
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current[0] = NDetail::Uint64Marker;
    current += 1 + WriteVarUint64(current + 1, value);
    *current = NDetail::ItemSeparatorSymbol;
    Commit(current + separator, limit);
}

void TBufferedBinaryYsonWriter::OnDoubleScalar(double value)
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current[0] = NDetail::DoubleMarker;
    std::memcpy(current + 1, &value, sizeof(value));
    current[1 + sizeof(value)] = NDetail::ItemSeparatorSymbol;
    Commit(current + 1 + sizeof(value) + separator, limit);
}

void TBufferedBinaryYsonWriter::OnBooleanScalar(bool value)
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current[0] = value ? NDetail::TrueMarker : NDetail::FalseMarker;
    current[1] = NDetail::ItemSeparatorSymbol;
    Commit(current + 1 + separator, limit);
}

void TBufferedBinaryYsonWriter::OnEntity()
{
    char* current = Current_;
    char* limit = Limit_;
    bool separator = SeparatorDepth_ != 0;
    current[0] = NDetail::EntitySymbol;
    current[1] = NDetail::ItemSeparatorSymbol;
    Commit(current + 1 + separator, limit);
}

Y_FORCE_INLINE void TBufferedBinaryYsonWriter::BeginCollection(char symbol)
{
    if (SeparatorDepth_ >= SeparatorDepthLimit_) [[unlikely]] {
        ThrowDepthLimitExceeded();
    }

    ++SeparatorDepth_;
    char* current = Current_;
    char* limit = Limit_;
    *current = symbol;
    Commit(current + 1, limit);
}

Y_FORCE_INLINE void TBufferedBinaryYsonWriter::EndCollection(char symbol)
{
    bool separator = --SeparatorDepth_ != 0;
    char* current = Current_;
    char* limit = Limit_;
    current[0] = symbol;
    current[1] = NDetail::ItemSeparatorSymbol;
    Commit(current + 1 + separator, limit);
}

void TBufferedBinaryYsonWriter::OnBeginList()
{
    BeginCollection(NDetail::BeginListSymbol);
}

void TBufferedBinaryYsonWriter::OnListItem()
{ }

void TBufferedBinaryYsonWriter::OnEndList()
{
    EndCollection(NDetail::EndListSymbol);
}

void TBufferedBinaryYsonWriter::OnBeginMap()
{
    BeginCollection(NDetail::BeginMapSymbol);
}

void TBufferedBinaryYsonWriter::OnKeyedItem(TStringBuf key)
{
    char* current = Current_;
    char* limit = Limit_;
    current = WriteString(current, &limit, key);
    *current = NDetail::KeyValueSeparatorSymbol;
    Commit(current + 1, limit);
}

void TBufferedBinaryYsonWriter::OnEndMap()
{
    EndCollection(NDetail::EndMapSymbol);
}

void TBufferedBinaryYsonWriter::OnBeginAttributes()
{
    BeginCollection(NDetail::BeginAttributesSymbol);
}

void TBufferedBinaryYsonWriter::OnEndAttributes()
{
    --SeparatorDepth_;
    char* current = Current_;
    char* limit = Limit_;
    *current = NDetail::EndAttributesSymbol;
    Commit(current + 1, limit);
}

void TBufferedBinaryYsonWriter::OnRaw(TStringBuf yson, EYsonType type)
{
    if (!EnableRaw_) {
        TYsonConsumerBase::OnRaw(yson, type);
        return;
    }

    WriteData(yson);

    if (type == EYsonType::Node) {
        char* current = Current_;
        char* limit = Limit_;
        bool separator = SeparatorDepth_ != 0;
        *current = NDetail::ItemSeparatorSymbol;
        Commit(current + separator, limit);
    }
}

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IFlushableYsonConsumer> CreateYsonWriter(
    IZeroCopyOutput* output,
    EYsonFormat format,
    EYsonType type,
    bool enableRaw,
    int indent,
    bool passThroughUtf8Characters)
{
    if (format == EYsonFormat::Binary) {
        return std::make_unique<TBufferedBinaryYsonWriter>(
            output,
            type,
            enableRaw);
    } else {
        return std::make_unique<TBufferedYsonWriter>(
            output,
            format,
            type,
            enableRaw,
            indent,
            passThroughUtf8Characters);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYson
