#include "actions.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents::NCoro {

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

TSchemeShard::TDescribeLogin::TResponse ParseListUsersReply(
    const NKikimrScheme::TEvListUsersResult& record)
{
    TSchemeShard::TDescribeLogin::TResponse response;
    response.Users.reserve(record.UsersSize());
    for (const auto& protoUser : record.GetUsers()) {
        response.Users.push_back(TSchemeShard::TDescribeLogin::TUserSnapshot{
            .Name = protoUser.GetName(),
            .IsEnabled = protoUser.GetIsEnabled(),
            .IsLockedOut = protoUser.GetIsLockedOut(),
            .PasswordHashes = protoUser.GetPasswordHashes(),
        });
    }
    return response;
}

}

TSchemeShard::TDescribeLogin::TResult TSchemeShard::TDescribeLogin::ExecuteAction(
    const TRequest& request,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    if (request.TabletId == 0) {
        return TError{
            .Reason = "SchemeShard::DescribeLogin requires non-zero TabletId",
            .Retriable = false,
        };
    }

    if (!retryPolicy.HasNextAttempt(0)) {
        return TError{
            .Reason = "SchemeShard::DescribeLogin retry policy allows zero attempts",
            .Retriable = false,
        };
    }

    const TMonotonic deadline = runtime.GetMonotonic() + retryPolicy.TotalTimeout;
    TString lastRetryReason;

    for (ui32 attempt = 1; ; ++attempt) {
        if (runtime.GetMonotonic() >= deadline) {
            return TTimeout{
                .Reason = lastRetryReason.empty()
                    ? TString("Timed out before SchemeShard::DescribeLogin attempt")
                    : lastRetryReason,
            };
        }

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries();
        const NActors::TActorId pipeClientId = runtime.RegisterActor(
            NTabletPipe::CreateClient(runtime.GetSelfId(), request.TabletId, pipeConfig));
        TPipeClientGuard pipeGuard(runtime.GetSelfIdentity(), pipeClientId);

        const ui64 cookie = runtime.AllocateCookie();
        auto listUsersRequest = MakeHolder<NSchemeShard::TEvSchemeShard::TEvListUsers>();
        if (!request.User.empty()) {
            listUsersRequest->Record.SetUser(request.User);
        }
        NTabletPipe::SendData(
            runtime.GetSelfId(),
            pipeClientId,
            THolder<NActors::IEventBase>(listUsersRequest.Release()),
            cookie);

        auto event = runtime.WaitMatchingEvent(
            [cookie, pipeClientId](const NActors::IEventHandle& handle) {
                const ui32 eventType = handle.GetTypeRewrite();
                if (eventType == NSchemeShard::TEvSchemeShard::TEvListUsersResult::EventType) {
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
            return TTimeout{.Reason = "Timed out waiting for SchemeShard::DescribeLogin reply"};
        }

        if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::TEvListUsersResult::EventType) {
            auto* reply = event->Get<NSchemeShard::TEvSchemeShard::TEvListUsersResult>();
            return ParseListUsersReply(reply->Record);
        }

        lastRetryReason = TStringBuilder()
            << "Pipe failure while describing login on SchemeShard " << request.TabletId;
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
