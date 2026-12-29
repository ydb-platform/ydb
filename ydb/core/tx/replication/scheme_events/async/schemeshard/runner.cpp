#include "actions.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/ptr.h>
#include <util/string/builder.h>

#include <coroutine>
#include <optional>
#include <utility>

namespace NKikimr::NReplication::NSchemeEvents::NAsync {

namespace {

template <typename TReplyEvent>
struct TPipeAwaitOutcome {
    typename TReplyEvent::TPtr Reply;
    bool PipeFailed = false;
};

template <typename TReplyEvent>
class [[nodiscard]] TPipeRequestAwaiter {
public:
    static constexpr bool IsActorAwareAwaiter = true;

    TPipeRequestAwaiter(ui64 tabletId, THolder<NActors::IEventBase> request) noexcept
        : TabletId(tabletId)
        , Request(std::move(request))
    {
    }

    TPipeRequestAwaiter(const TPipeRequestAwaiter&) = delete;
    TPipeRequestAwaiter& operator=(const TPipeRequestAwaiter&) = delete;

    ~TPipeRequestAwaiter() {
        Detach();
    }

    TPipeRequestAwaiter& CoAwaitByValue() && noexcept {
        return *this;
    }

    bool await_ready() const noexcept {
        return false;
    }

    template <typename TPromise>
    void await_suspend(std::coroutine_handle<TPromise> parent) {
        NActors::IActor& actor = parent.promise().GetActor();
        Continuation = parent;
        CallerId = actor.SelfId();
        Bridge.Reset(new TBridge(this));
        HelperActorId = NActors::TActivationContext::Register(
            new TPipeRequestActor(CallerId, TabletId, std::move(Request), Bridge),
            CallerId);
    }

    std::coroutine_handle<> await_cancel(std::coroutine_handle<> cancellationHandle) noexcept {
        if (Detach()) {
            return cancellationHandle;
        }
        return {};
    }

    TPipeAwaitOutcome<TReplyEvent> await_resume() noexcept {
        return std::move(Outcome);
    }

private:
    class TBridge final
        : public TThrRefBase
        , public NActors::TActorRunnableItem::TImpl<TBridge>
    {
    public:
        explicit TBridge(TPipeRequestAwaiter* awaiter) noexcept
            : Awaiter(awaiter)
        {
        }

        void DoRun(NActors::IActor* actor) noexcept {
            if (actor && Awaiter) {
                Awaiter->OnCompleted(std::move(Outcome));
            }
            UnRef();
        }

        TPipeRequestAwaiter* Awaiter = nullptr;
        TPipeAwaitOutcome<TReplyEvent> Outcome;
    };

    class TPipeRequestActor final : public NActors::TActorBootstrapped<TPipeRequestActor> {
    public:
        TPipeRequestActor(
            NActors::TActorId callerId,
            ui64 tabletId,
            THolder<NActors::IEventBase> request,
            TIntrusivePtr<TBridge> bridge)
            : CallerId(callerId)
            , TabletId(tabletId)
            , Request(std::move(request))
            , Bridge(std::move(bridge))
        {
        }

        void Bootstrap() {
            this->Become(&TPipeRequestActor::StateWork);
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries();
            PipeClientId = this->Register(NTabletPipe::CreateClient(this->SelfId(), TabletId, pipeConfig));
            NTabletPipe::SendData(this->SelfId(), PipeClientId, Request.Release());
        }

    private:
        STRICT_STFUNC(StateWork,
            hFunc(TReplyEvent, HandleReply);
            hFunc(TEvTabletPipe::TEvClientConnected, HandleConnected);
            sFunc(TEvTabletPipe::TEvClientDestroyed, HandleDestroyed);
            sFunc(NActors::TEvents::TEvPoison, HandlePoison);
        )

        void HandleReply(typename TReplyEvent::TPtr& ev) {
            Finish(TPipeAwaitOutcome<TReplyEvent>{.Reply = std::move(ev)});
        }

        void HandleConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
            if (ev->Get()->Status != NKikimrProto::OK) {
                Finish(TPipeAwaitOutcome<TReplyEvent>{.PipeFailed = true});
            }
        }

        void HandleDestroyed() {
            Finish(TPipeAwaitOutcome<TReplyEvent>{.PipeFailed = true});
        }

        void HandlePoison() {
            if (Finished) {
                return;
            }
            Finished = true;
            NTabletPipe::CloseAndForgetClient(NActors::TActorIdentity(this->SelfId()), PipeClientId);
            this->PassAway();
        }

        void Finish(TPipeAwaitOutcome<TReplyEvent> outcome) {
            if (Finished) {
                return;
            }
            Finished = true;
            NTabletPipe::CloseAndForgetClient(NActors::TActorIdentity(this->SelfId()), PipeClientId);
            Bridge->Outcome = std::move(outcome);
            Bridge->Ref();
            this->Send(
                CallerId,
                new NActors::TEvents::TEvResumeRunnable(Bridge.Get()),
                NActors::TEvents::TEvResumeRunnable::EventFlags);
            this->PassAway();
        }

        const NActors::TActorId CallerId;
        const ui64 TabletId;
        THolder<NActors::IEventBase> Request;
        TIntrusivePtr<TBridge> Bridge;
        NActors::TActorId PipeClientId;
        bool Finished = false;
    };

    void OnCompleted(TPipeAwaitOutcome<TReplyEvent> outcome) noexcept {
        Outcome = std::move(outcome);
        Bridge->Awaiter = nullptr;
        Bridge.Reset();
        HelperActorId = {};
        Continuation.resume();
    }

    bool Detach() noexcept {
        if (!Bridge) {
            return false;
        }
        Bridge->Awaiter = nullptr;
        Bridge.Reset();
        if (HelperActorId && NActors::TlsActivationContext) {
            NActors::TActivationContext::Send(
                new NActors::IEventHandle(HelperActorId, CallerId, new NActors::TEvents::TEvPoison()));
            HelperActorId = {};
        }
        return true;
    }

    const ui64 TabletId;
    THolder<NActors::IEventBase> Request;
    NActors::TActorId CallerId;
    NActors::TActorId HelperActorId;
    std::coroutine_handle<> Continuation;
    TIntrusivePtr<TBridge> Bridge;
    TPipeAwaitOutcome<TReplyEvent> Outcome;
};

template <typename TReplyEvent, typename TResponse, typename TMakeRequest, typename THandleReply>
NActors::async<TCallResult<TResponse>> ExecutePipeRequestAttempts(
    ui64 tabletId,
    TStringBuf actionName,
    const TMakeRequest& makeRequest,
    const THandleReply& handleReply,
    const TRetryPolicy& retryPolicy,
    TString& lastRetryReason)
{
    for (ui32 attempt = 1; ; ++attempt) {
        auto outcome = co_await TPipeRequestAwaiter<TReplyEvent>(
            tabletId,
            THolder<NActors::IEventBase>(makeRequest().Release()));

        if (outcome.Reply) {
            if (auto handled = handleReply(*outcome.Reply->Get(), lastRetryReason)) {
                co_return std::move(*handled);
            }
        } else {
            lastRetryReason = TStringBuilder()
                << "Pipe failure during " << actionName << " on SchemeShard " << tabletId;
        }

        if (!retryPolicy.HasNextAttempt(attempt)) {
            co_return TError{.Reason = lastRetryReason, .Retriable = true};
        }
        if (const TDuration delay = retryPolicy.ComputeDelay(attempt); delay > TDuration::Zero()) {
            co_await NActors::AsyncSleepFor(delay);
        }
    }
}

template <typename TReplyEvent, typename TResponse, typename TMakeRequest, typename THandleReply>
NActors::async<TCallResult<TResponse>> ExecutePipeRequest(
    ui64 tabletId,
    TStringBuf actionName,
    TMakeRequest makeRequest,
    THandleReply handleReply,
    TRetryPolicy retryPolicy)
{
    if (tabletId == 0) {
        co_return TError{
            .Reason = TStringBuilder() << actionName << " requires non-zero TabletId",
            .Retriable = false,
        };
    }

    if (!retryPolicy.HasNextAttempt(0)) {
        co_return TError{
            .Reason = TStringBuilder() << actionName << " retry policy allows zero attempts",
            .Retriable = false,
        };
    }

    if (retryPolicy.TotalTimeout == TDuration::Zero()) {
        co_return TTimeout{
            .Reason = TStringBuilder() << "Timed out before " << actionName << " attempt",
        };
    }

    TString lastRetryReason;
    auto outcome = co_await NActors::WithTimeout(
        retryPolicy.TotalTimeout,
        ExecutePipeRequestAttempts<TReplyEvent, TResponse>(
            tabletId,
            actionName,
            makeRequest,
            handleReply,
            retryPolicy,
            lastRetryReason));
    if (!outcome) {
        co_return TTimeout{
            .Reason = lastRetryReason.empty()
                ? TString(TStringBuilder() << "Timed out waiting for " << actionName << " reply")
                : lastRetryReason,
        };
    }

    co_return std::move(*outcome);
}

}

NActors::async<TSchemeShard::TDescribeScheme::TResult> TSchemeShard::TDescribeScheme::ExecuteAction(
    TRequest request,
    TRetryPolicy retryPolicy)
{
    if (!request.PathId && request.Path.empty()) {
        co_return TError{
            .Reason = "SchemeShard::DescribeScheme requires PathId or Path",
            .Retriable = false,
        };
    }

    const ui64 tabletId = request.TabletId;
    co_return co_await ExecutePipeRequest<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, TResponse>(
        tabletId,
        Name,
        [request = std::move(request)]() {
            auto describe = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>();
            if (request.PathId) {
                describe->Record.SetSchemeshardId(request.PathId.OwnerId);
                describe->Record.SetPathId(request.PathId.LocalPathId);
            } else {
                describe->Record.SetPath(request.Path);
            }
            auto* options = describe->Record.MutableOptions();
            options->SetReturnSecretValue(request.ReturnSecretValue);
            options->SetShowPrivateTable(request.ShowPrivateTable);
            options->SetReturnChildren(request.ReturnChildren);
            options->SetReturnPartitioningInfo(request.ReturnPartitioningInfo);
            options->SetReturnPartitionConfig(request.ReturnPartitionConfig);
            return describe;
        },
        [](const NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult& reply,
           TString& retryReason) -> std::optional<TResult>
        {
            const auto& record = reply.GetRecord();
            switch (record.GetStatus()) {
                case NKikimrScheme::StatusSuccess:
                    return TResult(record);
                case NKikimrScheme::StatusPathDoesNotExist:
                    return TResult(TNotFound{
                        .Reason = TStringBuilder() << "Path not found on SchemeShard: " << record.GetReason(),
                    });
                case NKikimrScheme::StatusNotAvailable:
                    retryReason = TStringBuilder() << "SchemeShard temporarily unavailable: " << record.GetReason();
                    return std::nullopt;
                default:
                    return TResult(TError{
                        .Reason = TStringBuilder() << "SchemeShard::DescribeScheme failed: status="
                            << NKikimrScheme::EStatus_Name(record.GetStatus())
                            << ", reason=" << record.GetReason(),
                        .Retriable = false,
                    });
            }
        },
        retryPolicy);
}

NActors::async<TSchemeShard::TDescribeLogin::TResult> TSchemeShard::TDescribeLogin::ExecuteAction(
    TRequest request,
    TRetryPolicy retryPolicy)
{
    const ui64 tabletId = request.TabletId;
    co_return co_await ExecutePipeRequest<NSchemeShard::TEvSchemeShard::TEvListUsersResult, TResponse>(
        tabletId,
        Name,
        [request = std::move(request)]() {
            auto listUsers = MakeHolder<NSchemeShard::TEvSchemeShard::TEvListUsers>();
            if (!request.User.empty()) {
                listUsers->Record.SetUser(request.User);
            }
            return listUsers;
        },
        [](const NSchemeShard::TEvSchemeShard::TEvListUsersResult& reply,
           TString&) -> std::optional<TResult>
        {
            return TResult(reply.Record);
        },
        retryPolicy);
}

}
