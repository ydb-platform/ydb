#ifndef BITMAP_INL_H_
#error "Direct inclusion of this file is not allowed, include bitmap.h"
// For the sake of sane code completion.
#include "bitmap.h"
#endif

#include <array>
#include <cstring>
#include <limits>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

inline void TBitmapOutput::AppendBits(ui64 bits, int bitCount)
{
    constexpr int WordBitCount = std::numeric_limits<ui64>::digits;

    YT_VERIFY(bitCount >= 0 && bitCount <= WordBitCount);

    if (bitCount == 0) {
        return;
    }

    bits &= std::numeric_limits<ui64>::max() >> (WordBitCount - bitCount);
    auto oldBitSize = BitSize_;
    BitSize_ += bitCount;
    Chunks_.resize(GetByteSize(), 0);
    auto byteOffset = oldBitSize / WordBitCount * sizeof(ui64);
    auto byteCount = GetByteSize() - byteOffset;
    std::array<ui64, 2> words{};
    std::memcpy(words.data(), Chunks_.data() + byteOffset, byteCount);
    CopyBitmap(
        words.data(),
        oldBitSize % WordBitCount,
        &bits,
        /*srcOffset*/ 0,
        bitCount);
    std::memcpy(Chunks_.data() + byteOffset, words.data(), byteCount);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
