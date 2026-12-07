#include "iam_delegation_service.h"
#include "iam_actor_base.h"

#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/ycloud/api/operation_service.h>
#include <ydb/library/ycloud/api/service_control_service.h>
#include <ydb/library/ycloud/impl/operation_service.h>
#include <ydb/library/ycloud/impl/service_control_service.h>
#include <util/generic/scope.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IAM_DELEGATION

namespace NKikimr::NIamDelegation {

using namespace NActors;
using TOperation = ydb::yc::priv::operation::Operation;
using TControlEvents = NCloud::TEvServiceControlService;
using TOperationEvents = NCloud::TEvOperationService;

class TIamDelegationService : public TIamActorBase<TIamDelegationService> {
    using TBase = TIamActorBase<TIamDelegationService>;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::IAM_DELEGATION_SERVICE_ACTOR;
    }

    TIamDelegationService(const TIamDelegationSettings& settings, TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
        : TBase(settings, std::move(timeProvider))
    {}

    void Bootstrap() {
        if (const auto issue = Settings.ValidateForDelegation()) {
            YDB_LOG_ERROR("Invalid IAM delegation settings", {"reason", issue});
            PassAway();
            return;
        }
        Become(&TThis::StateWork);
        // One subscriber for the service lifetime; token manager has no unsubscribe API.
        Send(MakeTokenManagerID(), new TEvTokenManager::TEvSubscribeUpdateToken(Settings.Config.GetSystemTokenName()),
            IEventHandle::FlagTrackDelivery);
        NCloud::TServiceControlServiceSettings control(Settings.Config.GetServiceControlEndpoint(), "ydb-iam-delegation");
        control.EnableSsl = Settings.Config.GetEnableSsl();
        control.RequestTimeoutMs = Settings.RequestTimeout.MilliSeconds();
        ServiceControlClient = Register(NCloud::CreateServiceControlService(control));
        NCloud::TOperationServiceSettings operations(Settings.Config.GetServiceControlEndpoint(), "ydb-iam-delegation");
        operations.EnableSsl = Settings.Config.GetEnableSsl();
        operations.RequestTimeoutMs = Settings.RequestTimeout.MilliSeconds();
        OperationClient = Register(NCloud::CreateOperationService(operations));
        YDB_LOG_INFO("Delegation service started", {"serviceId", Settings.Config.GetServiceId()},
            {"microserviceId", Settings.Config.GetMicroserviceId()},
            {"serviceControlEndpoint", Settings.Config.GetServiceControlEndpoint()});
    }

    STFUNC(StateWork) {
        if (!IsLocalIamEvent(*ev)) {
            return;
        }
        STRICT_STFUNC_BODY(
            hFunc(TEvIamDelegation::TEvSetupDelegation, HandleSetup);
            hFunc(TEvIamDelegation::TEvRevokeDelegation, HandleRevoke);
            // late replies after a timeout
            IgnoreFunc(TControlEvents::TEvSetupDelegationResponse);
            IgnoreFunc(TControlEvents::TEvRevokeDelegationResponse);
            IgnoreFunc(TOperationEvents::TEvGetOperationResponse);
            hFunc(TEvTokenManager::TEvUpdateToken, HandleToken);
            hFunc(TEvents::TEvUndelivered, HandleUndelivered);
            cFunc(TEvents::TEvPoison::EventType, BeginShutdown);
        )
    }

    STFUNC(StateDying) {
        Y_UNUSED(ev); // PassAway may be waiting for coroutine tasks
    }

private:
    TMonotonic Now() const { return Clock->Now(); }

    void HandleToken(TEvTokenManager::TEvUpdateToken::TPtr& ev) {
        const auto& update = *ev->Get();
        if (update.Id != Settings.Config.GetSystemTokenName()) {
            return;
        }
        Credentials.Status = update.Status;
        Credentials.Token = update.Status.Code == TEvTokenManager::TStatus::ECode::SUCCESS ? update.Token : TString();
        Credentials.Updated.NotifyAll();
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvTokenManager::TEvSubscribeUpdateToken::EventType) {
            Credentials.Token.clear();
            Credentials.Status = {TEvTokenManager::TStatus::ECode::ERROR, "token manager is not available"};
            Credentials.Updated.NotifyAll();
        }
        // Timed-out client waits no longer intercept their undelivered replies.
    }

    void BeginShutdown() {
        Become(&TThis::StateDying);
        auto* system = TActivationContext::ActorSystem();
        // KQP uses the unqualified name to decide when it can start a successor.
        // Release it last, after retiring this actor's node-qualified address.
        for (const auto address : {MakeIamDelegationServiceId(SelfId().NodeId()), MakeIamDelegationServiceId()}) {
            if (system->LookupLocalService(address) == SelfId()) {
                system->RegisterLocalService(address, {});
            }
        }
        Send(ServiceControlClient, new TEvents::TEvPoison());
        Send(OperationClient, new TEvents::TEvPoison());
        PassAway();
    }

    // top-level coroutine: one task per request
    void HandleSetup(TEvIamDelegation::TEvSetupDelegation::TPtr ev) {
        const TActorId replyTo = ev->Sender;
        const ui64 cookie = ev->Cookie;
        const TDelegationSpec spec = std::move(ev->Get()->Spec);
        TString subject = std::move(ev->Get()->SubjectId);
        ev.Reset();

        YDB_LOG_INFO("SetupDelegation", {"spec", spec.ToString()}, {"subjectId", subject});
        TDelegationResult result = co_await Run(spec, std::move(subject), EIamMutation::Setup);
        if (result.IsSuccess()) {
            YDB_LOG_INFO("SetupDelegation done", {"spec", spec.ToString()});
        } else {
            YDB_LOG_WARN("SetupDelegation failed", {"spec", spec.ToString()},
                {"status", result.Status}, {"issues", result.Issues.ToOneLineString()});
        }
        Send(replyTo, new TEvIamDelegation::TEvSetupDelegationResult(std::move(result)), 0, cookie);
    }

    void HandleRevoke(TEvIamDelegation::TEvRevokeDelegation::TPtr ev) {
        const TActorId replyTo = ev->Sender;
        const ui64 cookie = ev->Cookie;
        const TDelegationSpec spec = std::move(ev->Get()->Spec);
        ev.Reset();

        YDB_LOG_INFO("RevokeDelegation", {"spec", spec.ToString()});
        TDelegationResult result = co_await Run(spec, TString(), EIamMutation::Revoke);
        if (result.IsSuccess()) {
            YDB_LOG_INFO("RevokeDelegation done", {"spec", spec.ToString()});
        } else {
            YDB_LOG_WARN("RevokeDelegation failed", {"spec", spec.ToString()},
                {"status", result.Status}, {"issues", result.Issues.ToOneLineString()});
        }
        Send(replyTo, new TEvIamDelegation::TEvRevokeDelegationResult(std::move(result)), 0, cookie);
    }

    async<TAsyncBackoff::TAdmission> WaitForAdmission(TMonotonic deadline) {
        try {
            // After admission, token refresh and the RPC can each take RequestTimeout.
            // The final second allows the RPC timeout reply to reach this actor.
            co_return co_await RetryBackoff.Wait(Settings.RequestTimeout * 2 + TDuration::Seconds(1), deadline);
        } catch (const TAsyncBackoff::TWaitTimeout&) {
            throw TIamCallError(Ydb::StatusIds::TIMEOUT, EIamFailureKind::Transient) << "IAM service retry deadline exceeded before dispatch";
        }
    }

    // Shared scheduling never replays a mutation. A request ID is correlation
    // metadata; IAM does not guarantee idempotency for it.
    template<class TRequest, class TResponse>
    async<std::optional<TOperation>> CallOnce(TActorId client, THolder<TRequest> request,
            TStringBuf method, EIamMutation call, TDelegationResult& result,
            TString operationId = {}, TMonotonic deadline = TMonotonic::Max()) {
        deadline = Min(deadline, Now() + Settings.RequestRetryTimeout);
        co_await GetIamCallToken(Credentials, *Clock, deadline);
        auto admission = co_await WaitForAdmission(deadline);
        auto stage = EIamCallStage::BeforeDispatch;
        Y_DEFER {
            if (!admission.IsPending()) {
                return;
            }
            if (stage == EIamCallStage::BeforeDispatch) {
                admission.ReleaseUnused();
            } else {
                admission.OnError();
            }
        };
        // Re-read after cooldown to observe token rotation. Local credential
        // failures do not assert an IAM service outage.
        const TString token = co_await GetIamCallToken(Credentials, *Clock, admission.GetDeadline());
        request->Token = token;
        request->RequestId = CreateGuidAsString();
        const auto responseDeadline = Min(admission.GetDeadline(), Now() + Settings.RequestTimeout + TDuration::Seconds(1));
        auto response = co_await WithDeadline(responseDeadline, [&]() -> async<IEventHandle::TPtr> {
            const auto actorBefore = Now();
            const auto grpcNow = TMonotonic::Now();
            request->Deadline = GetIamGrpcDeadline(responseDeadline, actorBefore, grpcNow, Now());
            const auto cookie = AllocateWaitCookie();
            if (operationId.empty()) {
                result.Outcome = EDelegationOperationOutcome::Unknown;
            }
            Send(client, request.Release(), IEventHandle::FlagTrackDelivery, cookie);
            stage = operationId.empty() ? EIamCallStage::MutationDispatched : EIamCallStage::Polling;
            for (;;) {
                auto reply = co_await ActorWaitForEvent<IEventHandle>(cookie);
                if (IsLocalIamEvent(*reply)) {
                    co_return reply;
                }
            }
        });
        auto* handle = response ? response->Get() : nullptr;
        auto* reply = handle && handle->GetTypeRewrite() == TResponse::EventType ? handle->template Get<TResponse>() : nullptr;
        auto* undelivered = handle && handle->GetTypeRewrite() == TEvents::TEvUndelivered::EventType
            ? handle->template Get<TEvents::TEvUndelivered>() : nullptr;
        // The deadline governs the caller's status. Preserve what the reply that
        // won the wait proves about submission, even when processed at expiry.
        if (operationId.empty()) {
            if (undelivered && undelivered->SourceType == TRequest::EventType && !undelivered->Unsure
                    && undelivered->Reason == TEvents::TEvUndelivered::ReasonActorUnknown) {
                result.Outcome = EDelegationOperationOutcome::Failed;
            } else if (reply) {
                if (reply->Status.Ok() && !reply->Response.id().empty()) {
                    result.OperationId = reply->Response.id();
                    result.Outcome = EDelegationOperationOutcome::Accepted;
                } else if (call == EIamMutation::Revoke && IsDelegationReferenceNotFound(reply->Status)) {
                    result.Outcome = EDelegationOperationOutcome::Succeeded;
                } else if (IsDefiniteMutationRefusal(reply->Status, call)) {
                    result.Outcome = EDelegationOperationOutcome::Failed;
                }
            }
        }
        CheckIamCallDeadline(Now(), deadline, stage, result.Outcome);
        if (!handle) {
            throw TIamCallError(Ydb::StatusIds::TIMEOUT, EIamFailureKind::Transient) << "IAM response was not received; outcome is unknown";
        }
        if (undelivered) {
            if (result.Outcome == EDelegationOperationOutcome::Failed) {
                throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "IAM client is unavailable; request was not delivered";
            }
            throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "IAM client is unavailable; outcome is unknown";
        }
        if (!reply) {
            throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "Unexpected IAM response; outcome is unknown";
        }
        const auto& status = reply->Status;
        const auto health = IamServiceHealth(status);
        if (health == EIamServiceHealth::Healthy) {
            admission.OnSuccess();
        } else {
            admission.OnError();
        }
        if (!status.Ok()) {
            if (status.InternalError) {
                throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "IAM client transport failed; outcome is unknown";
            }
            if (result.Outcome == EDelegationOperationOutcome::Succeeded) {
                co_return std::nullopt;
            }
            const bool retryWithNewToken = !operationId.empty() && health == EIamServiceHealth::CredentialsRejected
                && !Credentials.Token.empty() && Credentials.Token != token;
            throw TIamCallError(MapGrpcStatus(status.GRpcStatusCode),
                    (IsRetryableGrpcStatus(status) || retryWithNewToken) ? EIamFailureKind::Transient : EIamFailureKind::Permanent)
                << "IAM request failed with gRPC status " << status.GRpcStatusCode << ExplainIamFailure(status, method);
        }
        auto& operation = reply->Response;
        if (operation.id().empty() || (!operationId.empty() && operation.id() != operationId)) {
            throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM returned a missing or mismatched operation ID; outcome is unknown";
        }
        co_return std::move(operation);
    }

    template<class TRequestProto>
    void FillBinding(TRequestProto& proto, const TDelegationSpec& spec) const {
        proto.set_service_id(Settings.Config.GetServiceId());
        proto.set_microservice_id(Settings.Config.GetMicroserviceId());
        proto.mutable_resource()->set_id(spec.CloudId);
        proto.mutable_resource()->set_type(Settings.Config.GetResourceType());
        proto.set_target_service_account_id(spec.ServiceAccountId);
        proto.mutable_referrer()->set_id(spec.ReferrerId);
        proto.mutable_referrer()->set_type(Settings.ReferrerType);
        proto.set_with_references(false);
    }

    async<TDelegationResult> Run(const TDelegationSpec& spec, TString subject, EIamMutation call) {
        TDelegationResult result;
        result.Outcome = EDelegationOperationOutcome::Failed;
        try {
            if (spec.ServiceAccountId.empty() || spec.CloudId.empty() || spec.ReferrerId.empty()
                    || (call == EIamMutation::Setup && subject.empty())) {
                co_return TDelegationResult::Error(Ydb::StatusIds::BAD_REQUEST, "Complete IAM binding and setup subject are required", result.Outcome);
            }
            std::optional<TOperation> operation;
            const TStringBuf mutationMethod = call == EIamMutation::Setup ? "ServiceControl.SetupDelegation" : "ServiceControl.RevokeDelegation";
            if (call == EIamMutation::Setup) {
                auto request = MakeHolder<TControlEvents::TEvSetupDelegationRequest>();
                FillBinding(request->Request, spec);
                request->Request.set_on_behalf_of_subject_id(subject);
                operation = co_await CallOnce<TControlEvents::TEvSetupDelegationRequest,
                    TControlEvents::TEvSetupDelegationResponse>(ServiceControlClient, std::move(request), mutationMethod, call, result);
            } else {
                auto request = MakeHolder<TControlEvents::TEvRevokeDelegationRequest>();
                FillBinding(request->Request, spec);
                operation = co_await CallOnce<TControlEvents::TEvRevokeDelegationRequest,
                    TControlEvents::TEvRevokeDelegationResponse>(ServiceControlClient, std::move(request), mutationMethod, call, result);
            }
            if (!operation) {
                co_return TDelegationResult::Success();
            }
            const auto pollDeadline = Now() + Settings.OperationPollTimeout;
            while (!operation->done()) {
                CheckIamCallDeadline(Now(), pollDeadline, EIamCallStage::Polling);
                co_await AsyncSleepUntil(Min(pollDeadline, Now() + Settings.OperationPollInterval));
                CheckIamCallDeadline(Now(), pollDeadline, EIamCallStage::Polling);
                auto request = MakeHolder<TOperationEvents::TEvGetOperationRequest>();
                request->Request.set_operation_id(operation->id());
                try {
                    operation = co_await CallOnce<TOperationEvents::TEvGetOperationRequest,
                        TOperationEvents::TEvGetOperationResponse>(OperationClient, std::move(request),
                            "OperationService.Get", call, result, operation->id(), pollDeadline);
                } catch (const TIamCallError& error) {
                    // Repeating a read of a known operation is safe. Transient
                    // failures share the same gate; no per-operation counter.
                    if (error.Kind != EIamFailureKind::Transient) {
                        throw;
                    }
                    CheckIamCallDeadline(Now(), pollDeadline, EIamCallStage::Polling);
                }
            }
            if (operation->has_error()) {
                if (call == EIamMutation::Revoke && IsDelegationReferenceNotFound(operation->error())) {
                    co_return TDelegationResult::Success(std::move(result.OperationId));
                }
                if (operation->error().code() == grpc::StatusCode::OK) {
                    throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM returned a success-coded operation error; outcome is unknown";
                }
                result.Outcome = EDelegationOperationOutcome::Failed;
                throw TIamCallError(MapGrpcStatus(operation->error().code()))
                    << "IAM operation failed with gRPC status " << operation->error().code()
                    << ExplainIamFailure(operation->error(), mutationMethod);
            }
            if (!operation->has_response()) {
                throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM completed the operation without a result; outcome is unknown";
            }
            co_return TDelegationResult::Success(std::move(result.OperationId));
        } catch (const TIamCallError& error) {
            co_return TDelegationResult::Error(error.Status, error.what(), result.Outcome, std::move(result.OperationId));
        } catch (const std::exception&) {
            co_return TDelegationResult::Error(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected IAM operation failure",
                result.Outcome, std::move(result.OperationId));
        }
    }

private:
    TActorId ServiceControlClient;
    TActorId OperationClient;
};

IActor* CreateIamDelegationService(const TIamDelegationSettings& settings,
        TIntrusivePtr<IMonotonicTimeProvider> timeProvider) {
    return new TIamDelegationService(settings, std::move(timeProvider));
}

} // namespace NKikimr::NIamDelegation
