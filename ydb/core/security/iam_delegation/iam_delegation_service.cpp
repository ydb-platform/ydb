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

namespace {

class TIamDelegationService : public TIamActorBase<TIamDelegationService> {
    using TBase = TIamActorBase<TIamDelegationService>;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::IAM_DELEGATION_SERVICE_ACTOR;
    }

    TIamDelegationService(const TIamDelegationSettings& settings, TIntrusivePtr<IMonotonicTimeProvider> timeProvider);
    void Bootstrap();

private:
    STFUNC(StateWork);
    STFUNC(StateDying);
    void HandleToken(TEvTokenManager::TEvUpdateToken::TPtr& ev);
    void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev);
    void BeginShutdown();
    void HandleSetup(TEvIamDelegation::TEvSetupDelegation::TPtr ev);
    void HandleRevoke(TEvIamDelegation::TEvRevokeDelegation::TPtr ev);

    TMonotonic Now() const { return Clock->Now(); }
    async<TDelegationResult> Run(const TDelegationSpec& spec, TString subject, EIamMutation call);
    async<std::optional<TOperation>> SubmitMutation(const TDelegationSpec& spec, const TString& subject,
        EIamMutation call, TDelegationResult& result);
    async<void> PollUntilDone(EIamMutation call, TOperation& operation, TDelegationResult& result);

    template<class TRequestProto>
    void FillBinding(const TDelegationSpec& spec, TRequestProto& proto) const;

    async<TAsyncBackoff::TAdmission> WaitForAdmission(TMonotonic deadline);
    template<class TResponse, class TRequest>
    async<std::optional<TOperation>> CallOnce(TActorId client, THolder<TRequest> request, TStringBuf method,
        EIamMutation call, TString operationId, TMonotonic deadline, TDelegationResult& result);
    template<class TRequest>
    async<IEventHandle::TPtr> Dispatch(TActorId client, THolder<TRequest> request, TMonotonic deadline,
        EIamCallStage dispatchedStage, EIamCallStage& stage, TDelegationResult& result);

private:
    TActorId ServiceControlClient;
    TActorId OperationClient;
};

TStringBuf MutationMethod(EIamMutation call) {
    return call == EIamMutation::Setup ? "ServiceControl.SetupDelegation" : "ServiceControl.RevokeDelegation";
}

TString MissingBindingFields(const TDelegationSpec& spec, const TString& subject, EIamMutation call) {
    TStringBuilder missing;
    if (spec.ServiceAccountId.empty()) {
        missing << " ServiceAccountId";
    }
    if (spec.CloudId.empty()) {
        missing << " CloudId";
    }
    if (spec.ReferrerId.empty()) {
        missing << " ReferrerId";
    }
    if (call == EIamMutation::Setup && subject.empty()) {
        missing << " SubjectId";
    }
    return missing;
}

TStringBuf OutcomeName(EDelegationOperationOutcome outcome) {
    switch (outcome) {
        case EDelegationOperationOutcome::Unknown: return "Unknown";
        case EDelegationOperationOutcome::Accepted: return "Accepted";
        case EDelegationOperationOutcome::Succeeded: return "Succeeded";
        case EDelegationOperationOutcome::Failed: return "Failed";
    }
    Y_ABORT("Invalid IAM delegation outcome");
}

void LogResult(EIamMutation call, const TDelegationSpec& spec, const TDelegationResult& result) {
    if (result.IsSuccess()) {
        YDB_LOG_INFO("IAM delegation completed", {"method", MutationMethod(call)}, {"spec", spec.ToString()},
            {"outcome", OutcomeName(result.Outcome)}, {"operationId", result.OperationId});
    } else {
        YDB_LOG_WARN("IAM delegation failed", {"method", MutationMethod(call)}, {"spec", spec.ToString()},
            {"status", result.Status}, {"issues", result.Issues.ToOneLineString()},
            {"outcome", OutcomeName(result.Outcome)}, {"operationId", result.OperationId});
    }
}

template<class TRequest, class TResponse>
TResponse& CheckedReply(IEventHandle* handle, EIamMutation call, TMonotonic now, TMonotonic deadline,
    EIamCallStage stage, TDelegationResult& result)
{
    auto* reply = handle && handle->GetTypeRewrite() == TResponse::EventType ? handle->Get<TResponse>() : nullptr;
    auto* undelivered = handle && handle->GetTypeRewrite() == TEvents::TEvUndelivered::EventType
        ? handle->Get<TEvents::TEvUndelivered>() : nullptr;
    if (stage == EIamCallStage::MutationDispatched && undelivered && undelivered->SourceType == TRequest::EventType
        && !undelivered->Unsure && undelivered->Reason == TEvents::TEvUndelivered::ReasonActorUnknown)
    {
        result.Outcome = EDelegationOperationOutcome::Failed;
    }
    if (stage == EIamCallStage::MutationDispatched && reply) {
        if (reply->Status.Ok() && !reply->Response.id().empty()) {
            result.OperationId = reply->Response.id();
            result.Outcome = EDelegationOperationOutcome::Accepted;
        } else if (call == EIamMutation::Revoke && IsDelegationReferenceNotFound(reply->Status)) {
            result.Outcome = EDelegationOperationOutcome::Succeeded;
        } else if (IsDefiniteMutationRefusal(reply->Status, call)) {
            result.Outcome = EDelegationOperationOutcome::Failed;
        }
    }
    CheckIamCallDeadline(now, deadline, stage, result.Outcome);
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
    return *reply;
}

std::optional<TOperation> ReadOperation(const NYdbGrpc::TGrpcStatus& status, TOperation& operation,
    TStringBuf method, const TString& operationId, const TString& token, const TIamCallCredentials& credentials,
    EDelegationOperationOutcome outcome, TAsyncBackoff::TAdmission& admission)
{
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
        if (outcome == EDelegationOperationOutcome::Succeeded) {
            return std::nullopt;
        }
        const bool retryWithNewToken = !operationId.empty() && health == EIamServiceHealth::CredentialsRejected
            && !credentials.Token.empty() && credentials.Token != token;
        throw TIamCallError(MapGrpcStatus(status.GRpcStatusCode),
                (IsRetryableGrpcStatus(status) || retryWithNewToken) ? EIamFailureKind::Transient : EIamFailureKind::Permanent)
            << method << " failed with gRPC status " << status.GRpcStatusCode << ExplainIamFailure(status, method);
    }
    if (operation.id().empty() || (!operationId.empty() && operation.id() != operationId)) {
        throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM returned a missing or mismatched operation ID; outcome is unknown";
    }
    return std::move(operation);
}

TDelegationResult CompletedResult(const TOperation& operation, EIamMutation call, TDelegationResult& result) {
    if (operation.has_error()) {
        if (call == EIamMutation::Revoke && IsDelegationReferenceNotFound(operation.error())) {
            return TDelegationResult::Success(std::move(result.OperationId));
        }
        if (operation.error().code() == grpc::StatusCode::OK) {
            throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM returned a success-coded operation error; outcome is unknown";
        }
        result.Outcome = EDelegationOperationOutcome::Failed;
        throw TIamCallError(MapGrpcStatus(operation.error().code()))
            << MutationMethod(call) << " operation failed with gRPC status " << operation.error().code()
            << ExplainIamFailure(operation.error(), MutationMethod(call));
    }
    if (!operation.has_response()) {
        throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM completed the operation without a result; outcome is unknown";
    }
    return TDelegationResult::Success(std::move(result.OperationId));
}

TIamDelegationService::TIamDelegationService(const TIamDelegationSettings& settings, TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
    : TBase(settings, std::move(timeProvider))
{}

void TIamDelegationService::Bootstrap() {
    if (const auto issue = Settings.ValidateForDelegation()) {
        YDB_LOG_ERROR("Invalid IAM delegation settings", {"reason", issue});
        PassAway();
        return;
    }
    Become(&TThis::StateWork);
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

STFUNC(TIamDelegationService::StateWork) {
    if (!IsLocalIamEvent(*ev)) {
        return;
    }
    STRICT_STFUNC_BODY(
        hFunc(TEvIamDelegation::TEvSetupDelegation, HandleSetup);
        hFunc(TEvIamDelegation::TEvRevokeDelegation, HandleRevoke);
        IgnoreFunc(TControlEvents::TEvSetupDelegationResponse);
        IgnoreFunc(TControlEvents::TEvRevokeDelegationResponse);
        IgnoreFunc(TOperationEvents::TEvGetOperationResponse);
        hFunc(TEvTokenManager::TEvUpdateToken, HandleToken);
        hFunc(TEvents::TEvUndelivered, HandleUndelivered);
        cFunc(TEvents::TEvPoison::EventType, BeginShutdown);
    )
}

STFUNC(TIamDelegationService::StateDying) {
    Y_UNUSED(ev);
}

void TIamDelegationService::HandleToken(TEvTokenManager::TEvUpdateToken::TPtr& ev) {
    const auto& update = *ev->Get();
    if (update.Id != Settings.Config.GetSystemTokenName()) {
        return;
    }
    Credentials.Status = update.Status;
    Credentials.Token = update.Status.Code == TEvTokenManager::TStatus::ECode::SUCCESS ? update.Token : TString();
    Credentials.Updated.NotifyAll();
}

void TIamDelegationService::HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
    if (ev->Get()->SourceType == TEvTokenManager::TEvSubscribeUpdateToken::EventType) {
        Credentials.Token.clear();
        Credentials.Status = {TEvTokenManager::TStatus::ECode::ERROR, "token manager is not available"};
        Credentials.Updated.NotifyAll();
    }
}

void TIamDelegationService::BeginShutdown() {
    Become(&TThis::StateDying);
    auto* system = TActivationContext::ActorSystem();
    for (const auto address : {MakeIamDelegationServiceId(SelfId().NodeId()), MakeIamDelegationServiceId()}) {
        if (system->LookupLocalService(address) == SelfId()) {
            system->RegisterLocalService(address, {});
        }
    }
    Send(ServiceControlClient, new TEvents::TEvPoison());
    Send(OperationClient, new TEvents::TEvPoison());
    PassAway();
}

void TIamDelegationService::HandleSetup(TEvIamDelegation::TEvSetupDelegation::TPtr ev) {
    const TActorId replyTo = ev->Sender;
    const ui64 cookie = ev->Cookie;
    const TDelegationSpec spec = std::move(ev->Get()->Spec);
    TString subject = std::move(ev->Get()->SubjectId);
    ev.Reset();

    YDB_LOG_INFO("SetupDelegation", {"spec", spec.ToString()}, {"subjectId", subject});
    TDelegationResult result = co_await Run(spec, std::move(subject), EIamMutation::Setup);
    LogResult(EIamMutation::Setup, spec, result);
    Send(replyTo, new TEvIamDelegation::TEvSetupDelegationResult(std::move(result)), 0, cookie);
}

void TIamDelegationService::HandleRevoke(TEvIamDelegation::TEvRevokeDelegation::TPtr ev) {
    const TActorId replyTo = ev->Sender;
    const ui64 cookie = ev->Cookie;
    const TDelegationSpec spec = std::move(ev->Get()->Spec);
    ev.Reset();

    YDB_LOG_INFO("RevokeDelegation", {"spec", spec.ToString()});
    TDelegationResult result = co_await Run(spec, TString(), EIamMutation::Revoke);
    LogResult(EIamMutation::Revoke, spec, result);
    Send(replyTo, new TEvIamDelegation::TEvRevokeDelegationResult(std::move(result)), 0, cookie);
}

async<TAsyncBackoff::TAdmission> TIamDelegationService::WaitForAdmission(TMonotonic deadline) {
    try {
        co_return co_await RetryBackoff.Wait(Settings.RequestTimeout * 2 + TDuration::Seconds(1), deadline);
    } catch (const TAsyncBackoff::TWaitTimeout&) {
        throw TIamCallError(Ydb::StatusIds::TIMEOUT, EIamFailureKind::Transient) << "IAM service retry deadline exceeded before dispatch";
    }
}

template<class TRequestProto>
void TIamDelegationService::FillBinding(const TDelegationSpec& spec, TRequestProto& proto) const {
    proto.set_service_id(Settings.Config.GetServiceId());
    proto.set_microservice_id(Settings.Config.GetMicroserviceId());
    proto.mutable_resource()->set_id(spec.CloudId);
    proto.mutable_resource()->set_type(Settings.Config.GetResourceType());
    proto.set_target_service_account_id(spec.ServiceAccountId);
    proto.mutable_referrer()->set_id(spec.ReferrerId);
    proto.mutable_referrer()->set_type(Settings.ReferrerType);
    proto.set_with_references(false);
}

template<class TRequest>
async<IEventHandle::TPtr> TIamDelegationService::Dispatch(TActorId client, THolder<TRequest> request,
    TMonotonic deadline, EIamCallStage dispatchedStage, EIamCallStage& stage, TDelegationResult& result)
{
    const auto actorBefore = Now();
    const auto grpcNow = TMonotonic::Now();
    request->Deadline = GetIamGrpcDeadline(deadline, actorBefore, grpcNow, Now());
    const auto cookie = AllocateWaitCookie();
    if (dispatchedStage == EIamCallStage::MutationDispatched) {
        result.Outcome = EDelegationOperationOutcome::Unknown;
    }
    Send(client, request.Release(), IEventHandle::FlagTrackDelivery, cookie);
    stage = dispatchedStage;
    for (;;) {
        auto reply = co_await ActorWaitForEvent<IEventHandle>(cookie);
        if (IsLocalIamEvent(*reply)) {
            co_return reply;
        }
    }
}

template<class TResponse, class TRequest>
async<std::optional<TOperation>> TIamDelegationService::CallOnce(TActorId client, THolder<TRequest> request,
    TStringBuf method, EIamMutation call, TString operationId, TMonotonic deadline, TDelegationResult& result)
{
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
    const TString token = co_await GetIamCallToken(Credentials, *Clock, admission.GetDeadline());
    request->Token = token;
    request->RequestId = CreateGuidAsString();
    const auto responseDeadline = Min(admission.GetDeadline(), Now() + Settings.RequestTimeout + TDuration::Seconds(1));
    const auto dispatchedStage = operationId.empty() ? EIamCallStage::MutationDispatched : EIamCallStage::Polling;
    auto response = co_await WithDeadline(responseDeadline,
        Dispatch(client, std::move(request), responseDeadline, dispatchedStage, stage, result));
    auto& reply = CheckedReply<TRequest, TResponse>(response ? response->Get() : nullptr, call, Now(), deadline, stage, result);
    co_return ReadOperation(reply.Status, reply.Response, method, operationId, token, Credentials, result.Outcome, admission);
}

async<std::optional<TOperation>> TIamDelegationService::SubmitMutation(const TDelegationSpec& spec,
    const TString& subject, EIamMutation call, TDelegationResult& result)
{
    if (call == EIamMutation::Setup) {
        auto request = MakeHolder<TControlEvents::TEvSetupDelegationRequest>();
        FillBinding(spec, request->Request);
        request->Request.set_on_behalf_of_subject_id(subject);
        co_return co_await CallOnce<TControlEvents::TEvSetupDelegationResponse>(ServiceControlClient,
            std::move(request), MutationMethod(call), call, {}, TMonotonic::Max(), result);
    }
    auto request = MakeHolder<TControlEvents::TEvRevokeDelegationRequest>();
    FillBinding(spec, request->Request);
    co_return co_await CallOnce<TControlEvents::TEvRevokeDelegationResponse>(ServiceControlClient,
        std::move(request), MutationMethod(call), call, {}, TMonotonic::Max(), result);
}

async<void> TIamDelegationService::PollUntilDone(EIamMutation call, TOperation& operation, TDelegationResult& result) {
    const auto deadline = Now() + Settings.OperationPollTimeout;
    while (!operation.done()) {
        CheckIamCallDeadline(Now(), deadline, EIamCallStage::Polling);
        co_await AsyncSleepUntil(Min(deadline, Now() + Settings.OperationPollInterval));
        CheckIamCallDeadline(Now(), deadline, EIamCallStage::Polling);
        auto request = MakeHolder<TOperationEvents::TEvGetOperationRequest>();
        request->Request.set_operation_id(operation.id());
        try {
            auto next = co_await CallOnce<TOperationEvents::TEvGetOperationResponse>(OperationClient,
                std::move(request), "OperationService.Get", call, operation.id(), deadline, result);
            operation = std::move(*next);
        } catch (const TIamCallError& error) {
            if (error.Kind != EIamFailureKind::Transient) {
                throw;
            }
            CheckIamCallDeadline(Now(), deadline, EIamCallStage::Polling);
        }
    }
}

async<TDelegationResult> TIamDelegationService::Run(const TDelegationSpec& spec, TString subject, EIamMutation call) {
    if (const auto missing = MissingBindingFields(spec, subject, call)) {
        co_return TDelegationResult::Error(Ydb::StatusIds::BAD_REQUEST,
            TStringBuilder() << "Missing IAM delegation fields:" << missing, EDelegationOperationOutcome::Failed, {});
    }

    TDelegationResult result;
    result.Outcome = EDelegationOperationOutcome::Failed;
    try {
        auto operation = co_await SubmitMutation(spec, subject, call, result);
        if (!operation) {
            co_return TDelegationResult::Success({});
        }
        co_await PollUntilDone(call, *operation, result);
        co_return CompletedResult(*operation, call, result);
    } catch (const TIamCallError& error) {
        co_return TDelegationResult::Error(error.Status, error.what(), result.Outcome, std::move(result.OperationId));
    } catch (const std::exception&) {
        co_return TDelegationResult::Error(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected IAM operation failure",
            result.Outcome, std::move(result.OperationId));
    }
}

}

IActor* CreateIamDelegationService(const TIamDelegationSettings& settings,
    TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
{
    return new TIamDelegationService(settings, std::move(timeProvider));
}

}
