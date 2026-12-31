#pragma once

#include "dq_yt_reader_impl.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <yt/yt/core/actions/future.h>

#include <mutex>

namespace NYql::NDqs {

class TRpcReaderContext;
class TRpcAttempt;

namespace NRetrying {

using namespace NKikimr::NMiniKQL;

class TParallelFileInputState : public IInputState
{
public:
    struct TResult
    {
        size_t Input = 0;
        NYT::TErrorOr<NYT::TSharedRef> Value;
    };

    struct TReaderState
    {
        TMaybe<ui64> CurrentRow;
        TMaybe<ui32> CurrentRange;
    };

    struct TInnerState : std::enable_shared_from_this<TInnerState>
    {
        std::unique_ptr<TRpcReaderContext> Context;
        const size_t Inflight;
        std::once_flag CancelOnce;

        // Lock protects the queues, waiter, stream counters and active attempts.
        std::mutex Lock;
        std::queue<TResult> Results;
        NYT::TPromise<void> WaitPromise;
        std::queue<size_t> ReadyReaders;
        std::queue<size_t> ReadyRetries;
        size_t NextFreeReaderIdx = 0;
        size_t OpenStreams = 0;
        size_t Finished = 0;

        TInnerState(std::unique_ptr<TRpcReaderContext> context, size_t inflight);

        void Stop(std::exception_ptr error);
        void Stop(std::unique_lock<std::mutex> guard, std::exception_ptr error);
        void Cancel();
        void UnlockAndNotify(std::unique_lock<std::mutex> guard);
        void Retry(size_t idx, const NYT::TError& cause);
        TMaybe<size_t> GetFreeReader();
        void InputReady(size_t idx);
        void ReadCallback(size_t idx, const std::shared_ptr<TRpcAttempt>& attempt, NYT::TErrorOr<NYT::TSharedRef> result);
        bool CanScheduleRead() const;
    };

    TParallelFileInputState(
        const TMkqlIOSpecs& spec,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        size_t blockSize,
        size_t inflight,
        std::unique_ptr<TRpcReaderContext>&& context);
    ~TParallelFileInputState() override;

    void Stop(std::exception_ptr error = {});
    void SetNextBlockCallback(std::function<void()> cb);

protected:
    bool IsValid() const override;
    NUdf::TUnboxedValue GetCurrent() override;
    void Next() override;
    TString DebugInfo() const override;

    void Finish();
    void RunNext();
    bool NextValue();

private:
    const std::shared_ptr<TInnerState> InnerState_;
    const TMkqlIOSpecs* const Spec_;
    const NKikimr::NMiniKQL::THolderFactory& HolderFactory_;
    const size_t BlockSize_;
    const TVector<size_t>& OriginalIndexes_;

    std::vector<TReaderState> StateByReader_;
    NYT::TRawTableReaderPtr CurrentReader_;
    TMkqlReaderImpl MkqlReader_;
    size_t CurrentInput_ = 0;
    bool Valid_ = true;
    NUdf::TUnboxedValue CurrentValue_;
    NKikimr::NMiniKQL::TSamplingStatTimer TimerAwaiting_;

    void RethrowErrorIfAny() const;
};

class TDqYtReadWrapperRPC : public TDqYtReadWrapperBase<TDqYtReadWrapperRPC, TParallelFileInputState>
{
public:
    using TDqYtReadWrapperBase::TDqYtReadWrapperBase;

    void MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state) const;
};

} // namespace NRetrying
} // namespace NYql::NDqs
