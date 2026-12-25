#ifndef FORMAT_ENCODER_INL_H_
#error "Direct inclusion of this file is not allowed, include format_encoder.h"
// For the sake of sane code completion.
#include "format_encoder.h"
#endif

#include <iterator>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

template <class TRow, class TConsumeRow>
ssize_t EncodeRows(
    TRange<TRow> rows,
    ssize_t startIndex,
    i64 byteLimit,
    const TBlobOutput& output,
    TConsumeRow consumeRow)
{
    YT_ASSERT(startIndex >= 0 && startIndex <= std::ssize(rows));

    ssize_t index = startIndex;
    while (index < std::ssize(rows)) {
        consumeRow(rows[index++]);
        if (std::ssize(output) > byteLimit) {
            break;
        }
    }
    return index - startIndex;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
