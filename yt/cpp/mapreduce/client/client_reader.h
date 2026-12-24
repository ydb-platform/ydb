#pragma once

#include <yt/cpp/mapreduce/common/fwd.h>

#include <yt/cpp/mapreduce/interface/abortable_stream.h>

#include <yt/cpp/mapreduce/http/context.h>
#include <yt/cpp/mapreduce/http/requests.h>
#include <yt/cpp/mapreduce/http/http.h>
#include <yt/cpp/mapreduce/http/http_client.h>

namespace NYT {

class TPingableTransaction;

////////////////////////////////////////////////////////////////////////////////

class TClientReader
    : public TRawTableReader
{
public:
    TClientReader(
        const TRichYPath& path,
        const IRawClientPtr& rawClient,
        IClientRetryPolicyPtr clientRetryPolicy,
        ITransactionPingerPtr transactionPinger,
        const TClientContext& context,
        const TTransactionId& transactionId,
        const TFormat& format,
        const TTableReaderOptions& options,
        bool useFormatFromTableAttributes);

    ~TClientReader() override;

    bool Retry(
        const TMaybe<ui32>& rangeIndex,
        const TMaybe<ui64>& rowIndex,
        const std::exception_ptr& error) override;

    void ResetRetries() override;

    bool HasRangeIndices() const override { return true; }

    TMaybe<TTableReaderStatistics> GetStatistics() const override;

    void Abort() override;
    bool IsAborted() const override;

protected:
    size_t DoRead(void* buf, size_t len) override;

private:
    class TStatistics;

    TRichYPath Path_;

    const IRawClientPtr RawClient_;
    const IClientRetryPolicyPtr ClientRetryPolicy_;
    const TClientContext Context_;

    TTransactionId ParentTransactionId_;
    TFormat Format_;
    TTableReaderOptions Options_;

    std::unique_ptr<TPingableTransaction> ReadTransaction_;

    // Protects stream replacement, abort and statistics snapshots.
    TAdaptiveLock Lock_;
    bool AbortRequested_ = false;
    std::unique_ptr<IAbortableInputStream> Input_;
    std::unique_ptr<TStatistics> Statistics_;

    IRequestRetryPolicyPtr CurrentRequestRetryPolicy_;

    NTracing::TTraceContextWrapperPtr TraceContext_;

private:
    void TransformYPath();
    void CreateRequest(const TMaybe<ui32>& rangeIndex = Nothing(), const TMaybe<ui64>& rowIndex = Nothing());
    void EnsureInitialized();
    bool PrepareRetry(const std::exception_ptr& error);
    void SleepBeforeRetry(TDuration duration);
    void FreezeStatistics();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
