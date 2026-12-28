#pragma once

#include "public.h"
#include "consumer.h"
#include "token_writer.h"

#include <util/generic/size_literals.h>

#include <initializer_list>

namespace NYT::NYson {

////////////////////////////////////////////////////////////////////////////////

//! A YSON writer supporting all formats that buffers its output.
/*!
 *  Output reaches the underlying stream only when the buffer fills up or on #Flush().
 *  Call #Flush() before observing or bypassing the underlying stream, and to observe errors.
 *  Destruction performs a best-effort flush.
 */
class TBufferedYsonWriter
    : public TYsonConsumerBase
    , public virtual IFlushableYsonConsumer
    , private TNonCopyable
{
public:
    static constexpr int DefaultIndent = 4;

    /*!
     *  \param stream A stream for writing the YSON data to.
     *  \param format A format used for encoding the data.
     *  \param enableRaw Enables inserting raw portions of YSON as-is, without reparse.
     */
    TBufferedYsonWriter(
        IOutputStream* stream,
        EYsonFormat format = EYsonFormat::Binary,
        EYsonType type = EYsonType::Node,
        bool enableRaw = false,
        int indent = DefaultIndent,
        bool passThroughUtf8Characters = false);

    ~TBufferedYsonWriter() override;

    //! Returns the number of serialized bytes pending in the writer's buffer.
    size_t GetBufferedSize() const
    {
        return Buffer_.GetSize();
    }

    void OnStringScalar(TStringBuf value) override;
    void OnInt64Scalar(i64 value) override;
    void OnUint64Scalar(ui64 value) override;
    void OnDoubleScalar(double value) override;
    void OnBooleanScalar(bool value) override;
    void OnEntity() override;

    void OnBeginList() override;
    void OnListItem() override;
    void OnEndList() override;

    void OnBeginMap() override;
    void OnKeyedItem(TStringBuf key) override;
    void OnEndMap() override;

    void OnBeginAttributes() override;
    void OnEndAttributes() override;

    using IYsonConsumer::OnRaw;
    void OnRaw(TStringBuf yson, EYsonType type = EYsonType::Node) override;

    void Flush() override;

    int GetDepth() const;

private:
    class TInlineBuffer
    {
    public:
        // #GetDirectWriteBuffer() exposes at least this many writable bytes.
        static constexpr size_t MaxDirectWriteSize = 64;

        explicit TInlineBuffer(IOutputStream* underlyingStream);

        size_t GetSize() const
        {
            return Size_;
        }

        Y_FORCE_INLINE void Write(const void* data, size_t length);
        Y_FORCE_INLINE void Write(TStringBuf value);
        Y_FORCE_INLINE void Write(char value);

        Y_FORCE_INLINE char* GetDirectWriteBuffer();
        Y_FORCE_INLINE void AdvanceDirectWrite(size_t length);

        Y_FORCE_INLINE void WriteRepeated(char value, size_t length);
        Y_FORCE_INLINE void Flush();

    private:
        static constexpr size_t FlushThreshold = 64;
        static constexpr size_t BufferCapacity = FlushThreshold + MaxDirectWriteSize;

        IOutputStream* const UnderlyingStream_;
        size_t Size_ = 0;
        alignas(16) char Buffer_[BufferCapacity];

        Y_NO_INLINE void WriteSlow(const void* data, size_t length);
    };

    static constexpr size_t MaxDirectWriteSize = TInlineBuffer::MaxDirectWriteSize;

    const EYsonFormat Format_;
    const EYsonType Type_;
    const bool EnableRaw_;
    const int IndentSize_;
    const bool PassThroughUtf8Characters_;

    int Depth_ = 0;
    bool EmptyPrettyCollection_ = true;
    TInlineBuffer Buffer_;

    void WriteIndent();
    void WriteStringScalar(TStringBuf value);
    void WriteTextStringScalarSlow(TStringBuf value);

    void BeginCollection(char ch);
    void CollectionItem();
    void EndCollection(char ch);

    Y_FORCE_INLINE void EndNode();

    void DoOnInt64Scalar(i64 value);
    void DoOnUint64Scalar(ui64 value);
    void DoOnDoubleScalar(double value);
    void DoOnBooleanScalar(bool value);
    void DoOnEntity();
};

////////////////////////////////////////////////////////////////////////////////

//! An optimized version of YSON stream writer.
/*!
 *  Output reaches the underlying stream only when the buffer fills up or on #Flush().
 *  Call #Flush() before observing or bypassing the underlying stream, and to observe errors.
 *  Destruction performs a best-effort flush.
 *  Only binary YSON format is supported.
 */
class TBufferedBinaryYsonWriter final
    : public TYsonConsumerBase
    , public virtual IFlushableYsonConsumer
    , private TNonCopyable
{
public:
    //! Initializes an instance.
    /*!
     *  \param stream A stream for writing the YSON data to.
     *  \param format A format used for encoding the data.
     *  \param enableRaw Enables inserting raw portions of YSON as-is, without reparse.
     */
    TBufferedBinaryYsonWriter(
        IZeroCopyOutput* stream,
        EYsonType type = EYsonType::Node,
        bool enableRaw = true,
        std::optional<int> nestingLevelLimit = std::nullopt);

    ~TBufferedBinaryYsonWriter() override;

    // IYsonConsumer overrides.
    void OnStringScalar(TStringBuf value) override;
    void OnInt64Scalar(i64 value) override;
    void OnUint64Scalar(ui64 value) override;
    void OnDoubleScalar(double value) override;
    void OnBooleanScalar(bool value) override;
    void OnEntity() override;

    void OnBeginList() override;
    void OnListItem() override;
    void OnEndList() override;

    void OnBeginMap() override;
    void OnKeyedItem(TStringBuf key) override;
    void OnEndMap() override;

    void OnBeginAttributes() override;
    void OnEndAttributes() override;

    using IYsonConsumer::OnRaw;
    void OnRaw(TStringBuf yson, EYsonType type = EYsonType::Node) override;

    void Flush() override;

    int GetDepth() const;

    ui64 GetTotalWrittenSize() const;

private:
    static constexpr size_t MaxDirectWriteSize = 96;
    static constexpr size_t BufferThreshold = 416;
    static constexpr size_t BufferCapacity = BufferThreshold + MaxDirectWriteSize;
    static constexpr size_t MinRegionSize = BufferCapacity;
    // Data of at least this size that does not fit goes to #Stream_ with #Write() instead of through the buffer or
    // a new region; copying smaller data is cheaper than a stream call.
    static constexpr size_t LargeDataSize = 4_KB;

    // Each operation starts with #Current_ < #Limit_; [#Current_, #Limit_ + #MaxDirectWriteSize) is writable.
    char* Current_;
    char* Limit_;
    // Depth plus one for non-node streams: a separator follows an item iff it is non-zero.
    int SeparatorDepth_;

    const int SeparatorDepthLimit_;
    IZeroCopyOutput* const Stream_;

    // Non-null while writing directly to a region of #Stream_; the region ends at #TailEnd_.
    char* RegionStart_ = nullptr;
    // While writing to #Buffer_: the reserved unwritten rest of the last region.
    char* TailBegin_ = nullptr;
    // Null iff #Flush() only needs to write #Buffer_.
    char* TailEnd_ = nullptr;
    ui64 CommittedSize_ = 0;
    bool Overflowed_ = false;

    const bool EnableRaw_;
    const bool TopLevelSeparator_;

    alignas(8) char Buffer_[BufferCapacity];

    Y_FORCE_INLINE void Commit(char* current, char* limit);
    Y_FORCE_INLINE char* WriteString(char* current, char** limit, TStringBuf value);
    Y_FORCE_INLINE void WriteData(TStringBuf data);
    Y_FORCE_INLINE void BeginCollection(char symbol);
    Y_FORCE_INLINE void EndCollection(char symbol);

    Y_NO_INLINE void Refill();
    Y_NO_INLINE char* WriteStringSlow(char* current, TStringBuf value);
    Y_NO_INLINE void WriteDataSlow(TStringBuf data);
    Y_NO_INLINE void ThrowDepthLimitExceeded();
    Y_NO_INLINE void ThrowStringTooLong(size_t length);
    Y_NO_INLINE void FlushSlow();
    void LeaveRegion();
    void WriteToRegions(std::initializer_list<TStringBuf> parts);
};

////////////////////////////////////////////////////////////////////////////////

//! Creates either TBufferedYsonWriter or TBufferedBinaryYsonWriter, depending on #format.
std::unique_ptr<IFlushableYsonConsumer> CreateYsonWriter(
    IZeroCopyOutput* output,
    EYsonFormat format,
    EYsonType type,
    bool enableRaw,
    int indent = TBufferedYsonWriter::DefaultIndent,
    bool passThroughUtf8Characters = false);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYson

