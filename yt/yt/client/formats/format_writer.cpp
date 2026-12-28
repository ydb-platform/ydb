#include "format_writer.h"

#include "format_encoder.h"

#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/versioned_row.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/async_stream.h>

namespace NYT::NFormats {

using namespace NConcurrency;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

template <class TRow>
class TAsyncFormatWriter
    : public IFormatWriter<TRow>
{
public:
    TAsyncFormatWriter(IAsyncOutputStreamPtr stream, TFormatEncoderFactory<TRow> encoderFactory)
        : Stream_(std::move(stream))
        , Encoder_(encoderFactory(&Buffer_))
    { }

    TFuture<void> WriteRows(TSharedRange<TRow> rows) override
    {
        YT_VERIFY(!Closed_);
        YT_VERIFY(Result_.IsSet());

        if (!Result_.GetOrCrash().IsOK()) {
            return Result_;
        }

        auto promise = NewPromise<void>();
        auto context = New<TCancelableContext>();
        promise.OnCanceled(BIND(&TCancelableContext::Cancel, context));
        Result_ = promise.ToFuture();
        ContinueWrite(std::move(rows), /*startIndex*/ 0, promise, context, TError());
        return Result_;
    }

    TFuture<void> Close() override
    {
        if (Closed_) {
            return Result_;
        }

        YT_VERIFY(Result_.IsSet());

        Closed_ = true;
        if (!Result_.GetOrCrash().IsOK()) {
            return Result_;
        }

        try {
            Encoder_->Finish();
            Result_ = FlushBuffer();
        } catch (const std::exception& ex) {
            Result_ = MakeFuture(TError(ex));
        }
        return Result_;
    }

private:
    TBlobOutput Buffer_;

    const IAsyncOutputStreamPtr Stream_;
    const std::unique_ptr<IFormatEncoder<TRow>> Encoder_;

    TFuture<void> Result_ = OKFuture;
    bool Closed_ = false;

    void ContinueWrite(
        TSharedRange<TRow> rows,
        ssize_t startIndex,
        const TPromise<void>& promise,
        const TCancelableContextPtr& context,
        const TError& error)
    {
        if (!error.IsOK()) {
            promise.TrySet(error);
            return;
        }

        try {
            do {
                if (context->IsCanceled()) {
                    promise.TrySet(context->GetCancelationError());
                    return;
                }

                if (startIndex < std::ssize(rows)) {
                    auto consumed = Encoder_->Write(rows, startIndex, RowBufferFlushThreshold);

                    YT_VERIFY(consumed > 0 && consumed <= std::ssize(rows) - startIndex);

                    startIndex += consumed;
                }

                // A format can emit a header even for an empty batch.
                auto future = FlushBuffer();
                if (!future.IsSet()) {
                    context->PropagateTo(future);
                    future.Subscribe(BIND(
                        &TAsyncFormatWriter::ContinueWrite,
                        MakeStrong(this),
                        Passed(std::move(rows)),
                        startIndex,
                        promise,
                        context)
                        .Via(GetCurrentInvoker()));
                    return;
                }
                if (!future.GetOrCrash().IsOK()) {
                    promise.TrySet(future.GetOrCrash());
                    return;
                }
            } while (startIndex < std::ssize(rows));

            promise.TrySet();
        } catch (const std::exception& ex) {
            promise.TrySet(TError(ex));
        }
    }

    TFuture<void> FlushBuffer()
    {
        if (Buffer_.Size() == 0) {
            return OKFuture;
        }

        auto block = Buffer_.Flush();
        auto future = Stream_->Write(block);
        if (!future.IsSet()) {
            // IAsyncOutputStream borrows the buffer until its future is set.
            future.Subscribe(BIND_NO_PROPAGATE([
                block = std::move(block),
                stream = Stream_
            ] (const TError& /*error*/) { }));
        }
        return future;
    }
};

template <class TRow>
TIntrusivePtr<IFormatWriter<TRow>> CreateAsyncFormatWriter(
    IAsyncOutputStreamPtr stream,
    TFormatEncoderFactory<TRow> encoderFactory)
{
    return New<TAsyncFormatWriter<TRow>>(std::move(stream), encoderFactory);
}

template ISchemafulFormatWriterPtr CreateAsyncFormatWriter<TUnversionedRow>(
    IAsyncOutputStreamPtr stream,
    TFormatEncoderFactory<TUnversionedRow> encoderFactory);

template IVersionedFormatWriterPtr CreateAsyncFormatWriter<TVersionedRow>(
    IAsyncOutputStreamPtr stream,
    TFormatEncoderFactory<TVersionedRow> encoderFactory);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
