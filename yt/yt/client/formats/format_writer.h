#pragma once

#include "public.h"

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/public.h>

#include <library/cpp/yt/memory/shared_range.h>

#include <util/generic/function_ref.h>

#include <memory>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

template <class TRow>
struct IFormatWriter
    : public virtual TRefCounted
{
    //! The future completes once the entire range has been encoded and written to the output stream.
    //! Wait for the previous write to complete before calling WriteRows or Close.
    //! An encoding or output error is terminal.
    [[nodiscard]] virtual TFuture<void> WriteRows(TSharedRange<TRow> rows) = 0;

    //! Finalizes the format without closing the stream. Subsequent calls return the same future.
    //! WriteRows must not be called after Close.
    [[nodiscard]] virtual TFuture<void> Close() = 0;
};

DEFINE_REFCOUNTED_TYPE(ISchemafulFormatWriter)
DEFINE_REFCOUNTED_TYPE(IVersionedFormatWriter)

template <class TRow>
using TFormatEncoderFactory = TFunctionRef<std::unique_ptr<IFormatEncoder<TRow>>(TBlobOutput*)>;

//! Calls encoderFactory once during construction. The buffer outlives the encoder.
template <class TRow>
TIntrusivePtr<IFormatWriter<TRow>> CreateAsyncFormatWriter(
    NConcurrency::IAsyncOutputStreamPtr stream,
    TFormatEncoderFactory<TRow> encoderFactory);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
