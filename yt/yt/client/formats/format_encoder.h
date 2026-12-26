#pragma once

#include "public.h"

#include <yt/yt/core/misc/blob_output.h>

#include <library/cpp/yt/memory/range.h>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

//! Synchronously encodes rows into the output supplied at construction.
template <class TRowType>
struct IFormatEncoder
{
    using TRow = TRowType;

    virtual ~IFormatEncoder() = default;

    //! Borrows the entire input batch for this call. A nonzero startIndex resumes the same batch.
    //! Returns the number of consumed rows, including skipped rows.
    //! Consumes at least one row if startIndex is below the batch size.
    //! byteLimit is a soft limit on the encoded buffer size. The caller may detach the buffer on return.
    [[nodiscard]] virtual ssize_t Write(TRange<TRow> rows, ssize_t startIndex, i64 byteLimit) = 0;

    //! Writes any trailing data required by the format.
    virtual void Finish() = 0;
};

////////////////////////////////////////////////////////////////////////////////

//! Encodes whole rows until the buffer exceeds the soft limit or the batch ends.
template <class TRow, class TConsumeRow>
[[nodiscard]] ssize_t EncodeRows(
    TRange<TRow> rows,
    ssize_t startIndex,
    i64 byteLimit,
    const TBlobOutput& output,
    TConsumeRow consumeRow);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats

#define FORMAT_ENCODER_INL_H_
#include "format_encoder-inl.h"
#undef FORMAT_ENCODER_INL_H_
