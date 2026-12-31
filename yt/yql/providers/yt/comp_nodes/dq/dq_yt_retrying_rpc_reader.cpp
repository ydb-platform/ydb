#include "dq_yt_retrying_rpc_reader.h"
#include "dq_yt_rpc_helpers.h"

#include <yql/essentials/utils/failure_injector/failure_injector.h>

#include "yt/cpp/mapreduce/common/helpers.h"

#include <yt/yt/library/auth/auth.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/api/rpc_proxy/client_impl.h>
#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>

namespace NYql::NDqs::NRetrying {

using namespace NKikimr::NMiniKQL;

#ifdef RPC_PRINT_TIME
int cnt = 0;
auto beg = std::chrono::steady_clock::now();
std::mutex mtx;
void print_add(int x)
{
    std::lock_guard l(mtx);
    Cerr << (cnt += x) << " (" << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - beg).count() << "ms gone from process start)\n";
}
#endif

TParallelFileInputState::TParallelFileInputState(
    const TMkqlIOSpecs& spec,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    size_t blockSize,
    size_t inflight,
    std::unique_ptr<TRpcReaderContext>&& context)
    : InnerState_(std::make_shared<TInnerState>(std::move(context), inflight))
    , Spec_(&spec)
    , HolderFactory_(holderFactory)
    , BlockSize_(blockSize)
    , OriginalIndexes_(InnerState_->Context->OriginalIndexes)
    , StateByReader_(InnerState_->Context->Inputs.size())
    , TimerAwaiting_(RPCReaderAwaitingStallTime, 100)
{
#ifdef RPC_PRINT_TIME
    print_add(1);
#endif
    YQL_ENSURE(StateByReader_.size() == OriginalIndexes_.size() && inflight);
    InnerState_->Context->Specs = &spec;
    MkqlReader_.SetSpecs(*Spec_, HolderFactory_);
    Next();
}

void TParallelFileInputState::SetNextBlockCallback(std::function<void()> cb)
{
    MkqlReader_.SetNextBlockCallback(std::move(cb));
}

bool TParallelFileInputState::IsValid() const
{
    return Valid_;
}

NUdf::TUnboxedValue TParallelFileInputState::GetCurrent()
{
    if (InnerState_->Context->IsStopped()) {
        RethrowErrorIfAny();
        THROW_ERROR_EXCEPTION(NYT::EErrorCode::Canceled, "YT RPC reader stopped");
    }
    return CurrentValue_;
}

void TParallelFileInputState::Next()
{
    try {
        Valid_ = NextValue();
    } catch (...) {
        Stop(std::current_exception());
        RethrowErrorIfAny();
        throw;
    }
}

TString TParallelFileInputState::DebugInfo() const
{
    return {};
}

void TParallelFileInputState::Finish()
{
    Stop();
    RethrowErrorIfAny();
    TimerAwaiting_.Report(Spec_->JobStats_);
    MkqlReader_.Finish();
}

TParallelFileInputState::~TParallelFileInputState()
{
    Stop();
}

void TParallelFileInputState::Stop(std::exception_ptr error)
{
    InnerState_->Stop(error);
}

void TParallelFileInputState::RethrowErrorIfAny() const
{
    // A consumer holding a row across Yield can observe Stop before the wakeup.
    InnerState_->Cancel();
    try {
        InnerState_->Context->CheckError();
    } catch (const NYT::TErrorException& error) {
        Cerr << "YT RPC Reader exception:\n" << error.Error().GetMessage();
        throw;
    }
}

TParallelFileInputState::TInnerState::TInnerState(std::unique_ptr<TRpcReaderContext> context, size_t inflight)
    : Context(std::move(context))
    , Inflight(inflight)
{ }

void TParallelFileInputState::TInnerState::UnlockAndNotify(std::unique_lock<std::mutex> guard)
{
    auto waiter = std::move(WaitPromise);
    guard.unlock();
    if (waiter) {
        waiter.TrySet();
    }
}

void TParallelFileInputState::TInnerState::Stop(std::exception_ptr error)
{
    Stop(std::unique_lock(Lock), error);
}

void TParallelFileInputState::TInnerState::Stop(std::unique_lock<std::mutex> guard, std::exception_ptr error)
{
    if (Context->Stop(error)) {
        auto waiter = std::move(WaitPromise);
        guard.unlock();
        Cancel();
        if (waiter) {
            waiter.TrySet();
        }
    }
}

void TParallelFileInputState::TInnerState::Cancel()
{
    std::call_once(CancelOnce, [this] { Context->Cancel(); });
}

bool TParallelFileInputState::TInnerState::CanScheduleRead() const
{
    if (!ReadyReaders.empty()) {
        return true;
    }
    return OpenStreams < Inflight && (!ReadyRetries.empty() ||
        (NextFreeReaderIdx < Context->Inputs.size() && (Inflight > 1 || NextFreeReaderIdx == Finished)));
}

void TParallelFileInputState::TInnerState::Retry(size_t idx, const NYT::TError& cause)
{
    std::unique_lock guard(Lock);
    if (Context->IsStopped()) {
        return;
    }
    auto attempt = Context->Inputs[idx].Attempt;
    guard.unlock();
    auto delay = Context->Backoff(attempt, cause);
    guard.lock();
    --OpenStreams;
    guard.unlock();
    delay.Subscribe(BIND([weak = weak_from_this(), idx, attempt, cause] (const NYT::TError& error) {
        if (auto state = weak.lock()) {
            try {
                std::unique_lock guard(state->Lock);
                if (state->Context->IsStopped() || state->Context->Inputs[idx].Attempt != attempt) {
                    return;
                }
                if (!error.IsOK()) {
                    state->Stop(std::move(guard), std::make_exception_ptr(NYT::TErrorException() <<= cause));
                    return;
                }
                state->Context->Inputs[idx].Attempt.reset();
                state->ReadyRetries.push(idx);
                state->UnlockAndNotify(std::move(guard));
            } catch (...) {
                state->Stop(std::current_exception());
            }
        }
    }));
}

// Called under Lock so the caller can pin the selected attempt before Stop.
TMaybe<size_t> TParallelFileInputState::TInnerState::GetFreeReader()
{
    if (Context->IsStopped() || !CanScheduleRead()) {
        return {};
    }
    if (!ReadyReaders.empty()) {
        auto idx = ReadyReaders.front();
        ReadyReaders.pop();
        return idx;
    }
    ++OpenStreams;
    if (ReadyRetries.empty()) {
        return NextFreeReaderIdx++;
    }
    auto idx = ReadyRetries.front();
    ReadyRetries.pop();
    return idx;
}

void TParallelFileInputState::TInnerState::InputReady(size_t idx)
{
    std::lock_guard guard(Lock);
    if (!Context->IsStopped()) {
        ReadyReaders.push(idx);
    }
}

void TParallelFileInputState::TInnerState::ReadCallback(size_t idx, const std::shared_ptr<TRpcAttempt>& attempt, NYT::TErrorOr<NYT::TSharedRef> result)
{
    TFailureInjector::Reach("dq_rpc_reader_read_err_when_empty", [&] {
        result = NYT::TErrorOr<NYT::TSharedRef>(NYT::TError("Failure_On_Read_Callback"));
    });
    const bool transportEos = result.IsOK() && !result.Value();
    if (result.IsOK() && !transportEos) {
        result = ParseRpcBlock(result.Value(), /*arrow*/ false).Payload;
    }

    std::unique_lock guard(Lock);
    auto& input = Context->Inputs[idx];
    if (Context->IsStopped() || input.Attempt != attempt) {
        return;
    }
    if (transportEos) {
        if (input.Phase != ERpcPhase::Finalizing) {
            THROW_ERROR_EXCEPTION(NYT::NRpc::EErrorCode::ProtocolError, "Missing terminal Skiff envelope for input %v", idx);
        }
        guard.unlock();
        attempt->Cancel();
        guard.lock();
        if (Context->IsStopped() || input.Attempt != attempt) {
            return;
        }
        input.Attempt.reset();
        --OpenStreams;
        ++Finished;
        UnlockAndNotify(std::move(guard));
        return;
    }
    if (result.IsOK()) {
        if (input.Phase == ERpcPhase::Finalizing) {
            THROW_ERROR_EXCEPTION(NYT::NRpc::EErrorCode::ProtocolError, "Unexpected block after Skiff EOF for input %v", idx);
        }
        if (result.Value().Empty()) {
            // The server waits for transport EOS feedback before sending its final reply.
            input.Phase = ERpcPhase::Finalizing;
            ReadyReaders.push(idx);
            UnlockAndNotify(std::move(guard));
            return;
        }
    } else {
        // An early LIMIT may never ask for the next block and see a deferred error.
        if (input.Phase != ERpcPhase::First || !Context->CanRetry(idx, result)) {
            Stop(std::move(guard), std::make_exception_ptr(NYT::TErrorException() <<= result));
            return;
        }
    }
    Results.push({idx, std::move(result)});
    UnlockAndNotify(std::move(guard));
}

void TParallelFileInputState::RunNext()
{
    auto& state = *InnerState_;
    std::unique_lock guard(state.Lock);
    while (auto idx = state.GetFreeReader()) {
        auto attempt = state.Context->Inputs[*idx].Attempt;
        if (!attempt) {
            attempt = state.Context->Start(*idx);
        }
        guard.unlock();
        state.Context->Read(attempt).AsUnique().Subscribe(BIND(
            [weak = state.weak_from_this(), idx = *idx, pending = std::weak_ptr(attempt)] (NYT::TErrorOr<NYT::TSharedRef>&& result) {
                auto attempt = pending.lock();
                if (auto state = weak.lock(); state && attempt) {
                    try {
                        state->ReadCallback(idx, attempt, std::move(result));
                    } catch (...) {
                        state->Stop(std::current_exception());
                    }
                }
            }));
        // An ordered prefetch can reach EOF inline. Leave the next table
        // unopened until the current attachment has been delivered.
        if (state.Inflight == 1) {
            return;
        }
        attempt.reset();
        guard.lock();
    }
}

bool TParallelFileInputState::NextValue()
{
    auto& state = *InnerState_;
    auto& context = *state.Context;
    for (;;) {
        if (MkqlReader_.IsValid()) {
            if (state.Inflight > 1) {
                RunNext();
            }
            if (context.IsStopped()) {
                THROW_ERROR_EXCEPTION(NYT::EErrorCode::Canceled, "YT RPC reader stopped");
            }
            CurrentValue_ = MkqlReader_.GetRow();
            if (!Spec_->InputGroups.empty()) {
                CurrentValue_ = HolderFactory_.CreateVariantHolder(CurrentValue_.Release(), Spec_->InputGroups.at(OriginalIndexes_[CurrentInput_]));
            }
            MkqlReader_.Next();
            return true;
        }
        // Lookahead has reached EOF and FetchRecord has released the last row, including a possible Yield.
        if (CurrentReader_) {
            auto& cursor = StateByReader_[CurrentInput_];
            auto next = MkqlReader_.GetRowIndexUnchecked();
            cursor.CurrentRow = next && *next ? TMaybe<ui64>(*next - 1) : Nothing();
            cursor.CurrentRange = MkqlReader_.GetRangeIndexUnchecked();
            CurrentReader_.Reset();
        }
        RunNext();
        std::unique_lock guard(state.Lock);
        if (context.IsStopped()) {
            THROW_ERROR_EXCEPTION(NYT::EErrorCode::Canceled, "YT RPC reader stopped");
        }
        if (state.Results.empty()) {
            if (state.Finished == context.Inputs.size()) {
                return false;
            }
            if (state.CanScheduleRead()) {
                continue;
            }
            state.WaitPromise = NYT::NewPromise<void>();
            auto wait = state.WaitPromise.ToFuture();
            guard.unlock();
            auto timer = Guard(TimerAwaiting_);
            NYT::NConcurrency::WaitFor(wait)
                .ThrowOnError();
            continue;
        }
        auto result = std::move(state.Results.front());
        state.Results.pop();
        CurrentInput_ = result.Input;
        auto& input = context.Inputs[CurrentInput_];
        auto& cursor = StateByReader_[CurrentInput_];
        if (!result.Value.IsOK()) {
            guard.unlock();
            state.Retry(CurrentInput_, result.Value);
            continue;
        }
        input.Phase = ERpcPhase::Processing;
        guard.unlock();
        auto payload = std::move(result.Value.Value());
        context.RecordReadPayload(payload.Size());
        context.ReportReadStats(Spec_->JobStats_);
        CurrentReader_ = MakeIntrusive<TPayloadRPCReader>(std::move(payload));
        MkqlReader_.SetReader(
            *CurrentReader_,
            /*blockCount*/ 1,
            BlockSize_,
            static_cast<ui32>(OriginalIndexes_[CurrentInput_]),
            /*ignoreStreamTableIndex*/ true,
            cursor.CurrentRow,
            cursor.CurrentRange);
        MkqlReader_.Next();
        state.InputReady(CurrentInput_);
        if (state.Inflight == 1) {
            RunNext();
        }
    }
}

void TDqYtReadWrapperRPC::MakeState(TComputationContext& ctx, NUdf::TUnboxedValue& state) const
{
    auto context = CreateRetryingInputStreams(/*isArrow*/ false, Token, ClusterUrl, Timeout, Inflight > 1, Tables, SamplingSpec);
    state = ctx.HolderFactory.Create<TDqYtReadWrapperBase<TDqYtReadWrapperRPC, TParallelFileInputState>::TState>(
        Specs,
        ctx.HolderFactory,
        /*blockSize*/ 4_MB,
        Inflight,
        std::move(context));
}

} // namespace NYql::NDqs::NRetrying
