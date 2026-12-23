#pragma once

#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/library/actors/core/actor.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <optional>
#include <variant>

namespace NKikimr::NKqp {

// Runs on the owner's mailbox. The owner schedules timeouts and chooses whether to retry.
class TColumnExpressionValidationClient {
public:
    enum class ERouteMode { PreferLocal, BoardOnly };
    enum class ERouteOrigin { DirectLocal, DiscoveredLocal, Board };

    struct TAttemptOptions {
        TString LogicalDatabase;
        TInstant Deadline;
        ui64 Cookie;
        ERouteMode Mode = ERouteMode::PreferLocal;
    };

    struct TRoute {
        ERouteOrigin Origin;
        ui32 NodeId;
        bool IsLocal;
    };

    enum class EFailure {
        InvalidDatabase,
        DiscoveryError,
        EmptyBoard,
        RequestTooLarge,
        Undelivered,
        KqpError,
        Expired,
        LateSuccess,
        MissingResult,
    };

    struct TNotHandled {};
    struct TPending {};
    struct TReadyToSend {};

    struct TSuccess {
        ui64 Cookie;
        TRoute Route;
        NKikimrSchemeOp::TTableDescription Columns;
    };

    struct TFailure {
        ui64 Cookie;
        std::optional<TRoute> Route;
        EFailure Kind;
        Ydb::StatusIds::StatusCode Status;
        bool DeadlineExpired;
        TString Message;
        NYql::TIssues Issues;

        bool IsLocalKqpUnavailable() const;
        TString GetErrorMessage() const;
    };

    using TStep = std::variant<TNotHandled, TPending, TReadyToSend, TSuccess, TFailure>;

    // Cookies increase for the lifetime of the owner, including after Stop().
    TStep Begin(const NActors::TActorContext& ctx, TAttemptOptions options,
        const NKikimrSchemeOp::TTableDescription& schema, const THashSet<TString>* targets = nullptr);

    // Consumes discovery replies, validation responses, and delivery failures for validation requests.
    // Unmatched events of these types, including stale delivery failures, return TPending.
    // Other events return TNotHandled.
    TStep Handle(const NActors::TActorContext& ctx, NActors::IEventHandle& event);
    TStep Dispatch(const NActors::TActorContext& ctx);

    // A matching timeout and Stop() end the attempt locally. KQP may still have the previous request
    // queued or running and return OVERLOADED on retry from the same actor, even with a fresh cookie.
    TStep OnTimeout(const NActors::TActorContext& ctx, ui64 cookie);
    void Stop(const NActors::TActorContext& ctx);
    bool IsActive() const;

private:
    enum class EState { Idle, Discovering, Ready, InFlight };

    bool MatchesReply(const NActors::IEventHandle& event) const;
    TReadyToSend SetRoute(const NActors::TActorContext& ctx, ERouteOrigin origin, ui32 node, const TString& computeDatabase);
    TStep HandleValidationResponse(const NActors::TActorContext& ctx, NKikimrKqp::TEvValidateColumnExpressionsResponse& response);
    TFailure Expire(const NActors::TActorContext& ctx);
    TFailure Fail(const NActors::TActorContext& ctx, EFailure kind, Ydb::StatusIds::StatusCode status, TString message);

    EState State = EState::Idle;
    ui64 Cookie = 0;
    TInstant Deadline;
    NActors::TActorId Discoverer;
    std::optional<TRoute> Route;
    THolder<NPrivateEvents::TEvValidateColumnExpressionsRequest> Request;
};

} // namespace NKikimr::NKqp
