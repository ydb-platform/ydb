#pragma once

#include "settings.h"
#include "iam_errors.h"
#include <ydb/core/util/async_backoff.h>

#include <ydb/core/base/iam_delegation.h>

#include <ydb/core/security/token_manager/token_manager.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/grpc/actor_client/grpc_service_client.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/ycloud/api/events.h>

#include <google/rpc/status.pb.h>
#include <grpcpp/support/status_code_enum.h>

#include <util/generic/guid.h>
#include <util/generic/yexception.h>

#include <concepts>
#include <functional>

namespace NKikimr::NIamDelegation {

inline bool IsLocalIamEvent(const NActors::IEventHandle& event) {
    return !event.InterconnectSession && event.OriginScopeId == NActors::TScopeId::LocallyGenerated;
}

enum class EIamFailureKind { Permanent, Transient };
class TIamCallError : public yexception {
public:
    explicit TIamCallError(Ydb::StatusIds::StatusCode status, EIamFailureKind kind = EIamFailureKind::Permanent)
        : Status(status)
        , Kind(kind)
    {}

    const Ydb::StatusIds::StatusCode Status;
    const EIamFailureKind Kind;
};

// Owned by the long-lived subscribing actor and accessed only in its mailbox, including by
// nested coroutines. Updates do not include expiry; any unsuccessful update invalidates the cache.
struct TIamCallCredentials {
    TString Token;
    TEvTokenManager::TStatus Status{TEvTokenManager::TStatus::ECode::NOT_READY, {}};
    NActors::TAsyncEvent Updated;
};

// The coroutines below are nested ones and must be awaited from a coroutine of the owning actor.
NActors::async<TString> GetIamCallToken(TIamCallCredentials& credentials, IMonotonicTimeProvider& clock, TMonotonic deadline);

enum class EIamCallStage { BeforeDispatch, MutationDispatched, Polling };

// Reject work at or beyond its absolute deadline.
void CheckIamCallDeadline(TMonotonic now, TMonotonic deadline, EIamCallStage stage,
    EDelegationOperationOutcome outcome = EDelegationOperationOutcome::Unknown);

TMonotonic GetIamGrpcDeadline(TMonotonic deadline, TMonotonic actorBefore, TMonotonic grpcNow, TMonotonic actorAfter);

// Common part of the IAM delegation service actors: their calls are authorized with the system service
// account token cached from token-manager updates, and an exception that escapes a handler or a
// top-level coroutine is logged and the actor lives on (the request it was serving is lost, its sender
// times out; the others are not).
template <class TDerived>
class TIamActorBase : public NActors::TActorWithExceptionHandler<NActors::TActorBootstrapped<TDerived>> {
protected:
    using TBase = NActors::TActorWithExceptionHandler<NActors::TActorBootstrapped<TDerived>>;

    TIamActorBase(TIamDelegationSettings settings, TIntrusivePtr<NActors::IMonotonicTimeProvider> timeProvider)
        : Settings(std::move(settings))
        , Clock(timeProvider ? std::move(timeProvider) : NActors::CreateDefaultMonotonicTimeProvider())
        , RetryBackoff(TDuration::Seconds(1), TDuration::Minutes(1), Clock)
    {
        static_assert(std::derived_from<TDerived, TIamActorBase>, "TDerived must derive from TIamActorBase<TDerived>");
    }

    using TBase::OnUnhandledException;
    bool OnUnhandledException(const std::exception&) override {
        YDB_LOG_ERROR_COMP(NKikimrServices::IAM_DELEGATION, "Unhandled exception in an IAM delegation actor",
            {"actor", TBase::SelfId()});
        return true;
    }


protected:
    const TIamDelegationSettings Settings;
    const TIntrusivePtr<NActors::IMonotonicTimeProvider> Clock;
    TIamCallCredentials Credentials;
    TAsyncBackoff RetryBackoff;
};

} // namespace NKikimr::NIamDelegation
