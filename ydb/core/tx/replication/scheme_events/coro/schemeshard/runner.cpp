#include "actions.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <util/string/builder.h>

#include <optional>

namespace NKikimr::NReplication::NSchemeEvents::NCoro {

namespace {

class TPipeClientGuard {
public:
    TPipeClientGuard(NActors::TActorIdentity selfIdentity, NActors::TActorId pipeClientId)
        : SelfIdentity(selfIdentity)
        , PipeClientId(pipeClientId)
    {
    }

    ~TPipeClientGuard() {
        ClosePipe();
    }

    TPipeClientGuard(const TPipeClientGuard&) = delete;
    TPipeClientGuard& operator=(const TPipeClientGuard&) = delete;

    void ClosePipe() {
        if (PipeClientId && NActors::TlsActivationContext) {
            NTabletPipe::CloseClient(SelfIdentity, PipeClientId);
        }
        PipeClientId = NActors::TActorId();
    }

private:
    NActors::TActorIdentity SelfIdentity;
    NActors::TActorId PipeClientId;
};

template <typename TReplyEvent, typename TResponse, typename TMakeRequest, typename THandleReply>
TAwaitResult<TResponse> ExecutePipeRequest(
    ui64 tabletId,
    TStringBuf actionName,
    TMakeRequest makeRequest,
    THandleReply handleReply,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    if (tabletId == 0) {
        return TError{
            .Reason = TStringBuilder() << actionName << " requires non-zero TabletId",
            .Retriable = false,
        };
    }

    if (!retryPolicy.HasNextAttempt(0)) {
        return TError{
            .Reason = TStringBuilder() << actionName << " retry policy allows zero attempts",
            .Retriable = false,
        };
    }

    const TMonotonic deadline = runtime.GetMonotonic() + retryPolicy.TotalTimeout;
    TString lastRetryReason;

    for (ui32 attempt = 1; ; ++attempt) {
        if (runtime.GetMonotonic() >= deadline) {
            return TTimeout{
                .Reason = lastRetryReason.empty()
                    ? TString(TStringBuilder() << "Timed out before " << actionName << " attempt")
                    : lastRetryReason,
            };
        }

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries();
        const NActors::TActorId pipeClientId = runtime.RegisterActor(
            NTabletPipe::CreateClient(runtime.GetSelfId(), tabletId, pipeConfig));
        TPipeClientGuard pipeGuard(runtime.GetSelfIdentity(), pipeClientId);

        const ui64 cookie = runtime.AllocateCookie();
        NTabletPipe::SendData(
            runtime.GetSelfId(),
            pipeClientId,
            THolder<NActors::IEventBase>(makeRequest().Release()),
            cookie);

        auto event = runtime.WaitMatchingEvent(
            [cookie, pipeClientId](const NActors::IEventHandle& handle) {
                const ui32 eventType = handle.GetTypeRewrite();
                if (eventType == TReplyEvent::EventType) {
                    return handle.Cookie == cookie;
                }
                if (eventType == TEvTabletPipe::TEvClientConnected::EventType) {
                    const auto* connected = handle.CastAsLocal<TEvTabletPipe::TEvClientConnected>();
                    return connected != nullptr
                        && connected->ClientId == pipeClientId
                        && connected->Status != NKikimrProto::OK;
                }
                if (eventType == TEvTabletPipe::TEvClientDestroyed::EventType) {
                    const auto* destroyed = handle.CastAsLocal<TEvTabletPipe::TEvClientDestroyed>();
                    return destroyed != nullptr && destroyed->ClientId == pipeClientId;
                }
                return false;
            },
            deadline);

        pipeGuard.ClosePipe();

        if (!event) {
            return TTimeout{
                .Reason = TStringBuilder() << "Timed out waiting for " << actionName << " reply",
            };
        }

        if (event->GetTypeRewrite() == TReplyEvent::EventType) {
            auto* reply = event->Get<TReplyEvent>();
            if (auto handled = handleReply(*reply, lastRetryReason)) {
                return std::move(*handled);
            }
        } else {
            lastRetryReason = TStringBuilder()
                << "Pipe failure during " << actionName << " on SchemeShard " << tabletId;
        }

        if (!retryPolicy.HasNextAttempt(attempt)) {
            return TError{.Reason = lastRetryReason, .Retriable = true};
        }
        const TMonotonic wakeTime = runtime.GetMonotonic() + retryPolicy.ComputeDelay(attempt);
        if (wakeTime >= deadline) {
            return TTimeout{.Reason = lastRetryReason};
        }
        runtime.SleepUntil(wakeTime);
    }
}

}

TSchemeShard::TDescribeScheme::TResult TSchemeShard::TDescribeScheme::ExecuteAction(
    const TRequest& request,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    if (!request.PathId && request.Path.empty()) {
        return TError{
            .Reason = "SchemeShard::DescribeScheme requires PathId or Path",
            .Retriable = false,
        };
    }

    return ExecutePipeRequest<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, TResponse>(
        request.TabletId,
        Name,
        [&request]() {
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
        runtime,
        retryPolicy);
}

TSchemeShard::TDescribeLogin::TResult TSchemeShard::TDescribeLogin::ExecuteAction(
    const TRequest& request,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    return ExecutePipeRequest<NSchemeShard::TEvSchemeShard::TEvListUsersResult, TResponse>(
        request.TabletId,
        Name,
        [&request]() {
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
        runtime,
        retryPolicy);
}

}
