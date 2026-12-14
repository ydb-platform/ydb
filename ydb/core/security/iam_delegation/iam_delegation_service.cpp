#include "iam_delegation_service.h"
#include "iam_actor_base.h"

#include <google/rpc/code.pb.h>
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

struct TRequestProgress {
    EDelegationOperationOutcome Outcome = EDelegationOperationOutcome::Failed;
    TString IamOperationId;
    Ydb::StatusIds::StatusCode LastTransientPollStatus = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    ui64 PollRetries = 0;
    bool HasUnansweredPoll = false;
};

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
    async<TDelegationResult> Run(const TDelegationSpec& spec, TString subject, EDelegationAction action);
    async<std::optional<TOperation>> SubmitDelegationAction(const TDelegationSpec& spec, const TString& subject,
        EDelegationAction action, TRequestProgress& progress);
    async<void> PollUntilDone(EDelegationAction action, TOperation& operation, TRequestProgress& progress);

    template<class TRequestProto>
    void FillBinding(const TDelegationSpec& spec, TRequestProto& proto) const;

    async<TAsyncBackoff::TAdmission> WaitForAdmission(TMonotonic deadline);
    template<class TResponse, class TRequest>
    async<std::optional<TOperation>> CallOnce(TActorId client, THolder<TRequest> request, TStringBuf method,
        EDelegationAction action, EIamCallStage dispatchedStage, TString expectedOperationId,
        TMonotonic deadline, TRequestProgress& progress);
    template<class TRequest>
    async<IEventHandle::TPtr> Dispatch(TActorId client, THolder<TRequest> request, TMonotonic deadline,
        EIamCallStage dispatchedStage, EIamCallStage& stage, TRequestProgress& progress);

private:
    TActorId ServiceControlClient;
    TActorId OperationClient;
};

TStringBuf DelegationMethod(const EDelegationAction action) {
    return action == EDelegationAction::Setup ? "ServiceControl.SetupDelegation" : "ServiceControl.RevokeDelegation";
}

TString MissingBindingFields(const TDelegationSpec& spec, const TString& subject, const EDelegationAction action) {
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
    if (action == EDelegationAction::Setup && subject.empty()) {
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
    return "Invalid";
}

void LogResult(const EDelegationAction action, const TDelegationSpec& spec, const TDelegationResult& result,
    const TRequestProgress& progress) {
    if (result.IsSuccess()) {
        YDB_LOG_INFO("IAM delegation completed", {"method", DelegationMethod(action)}, {"spec", spec.ToString()},
            {"outcome", OutcomeName(result.Outcome)}, {"operationId", result.IamOperationId});
    } else {
        YDB_LOG_WARN("IAM delegation failed", {"method", DelegationMethod(action)}, {"spec", spec.ToString()},
            {"status", result.Status}, {"issues", result.Issues.ToOneLineString()},
            {"lastTransientPollStatus", Ydb::StatusIds::StatusCode_Name(progress.LastTransientPollStatus)},
            {"pollRetries", progress.PollRetries},
            {"outcome", OutcomeName(result.Outcome)}, {"operationId", result.IamOperationId});
    }
}

EDelegationOperationOutcome OperationOutcome(const TOperation& operation, const EDelegationAction action) {
    if (operation.done()) {
        if (operation.has_response()) {
            return EDelegationOperationOutcome::Succeeded;
        }
        if (operation.has_error() && operation.error().code() != google::rpc::OK
            && google::rpc::Code_IsValid(operation.error().code())) {
            if (action == EDelegationAction::Revoke && IsDelegationReferenceNotFound(operation.error())) {
                return EDelegationOperationOutcome::Succeeded;
            }
            return EDelegationOperationOutcome::Failed;
        }
    }
    return EDelegationOperationOutcome::Accepted;
}

TDelegationResult CompletedResult(const TOperation& operation, const EDelegationAction action) {
    const auto outcome = OperationOutcome(operation, action);
    if (outcome == EDelegationOperationOutcome::Succeeded) {
        return TDelegationResult::Success(operation.id());
    }
    if (outcome == EDelegationOperationOutcome::Failed) {
        const auto method = DelegationMethod(action);
        const auto& error = operation.error();
        return TDelegationResult::Error(MapGrpcStatus(error.code()), TStringBuilder()
            << method << " operation failed with gRPC status " << error.code() << ExplainIamFailure(error, method),
            outcome, operation.id());
    }
    return TDelegationResult::Error(Ydb::StatusIds::INTERNAL_ERROR, operation.has_error()
        ? "IAM returned an invalid operation error code; outcome is unknown"
        : "IAM completed the operation without a result; outcome is unknown", outcome, operation.id());
}

template<class TRequest, class TResponse>
TResponse& CheckedReply(IEventHandle* handle, const EDelegationAction action, TMonotonic now, TMonotonic deadline,
    EIamCallStage stage, TRequestProgress& progress)
{
    auto* reply = handle && handle->GetTypeRewrite() == TResponse::EventType ? handle->Get<TResponse>() : nullptr;
    auto* undelivered = handle && handle->GetTypeRewrite() == TEvents::TEvUndelivered::EventType
        ? handle->Get<TEvents::TEvUndelivered>() : nullptr;
    if (stage == EIamCallStage::DelegationActionDispatched && undelivered && undelivered->SourceType == TRequest::EventType
        && !undelivered->Unsure && undelivered->Reason == TEvents::TEvUndelivered::ReasonActorUnknown)
    {
        progress.Outcome = EDelegationOperationOutcome::Failed;
    }
    if (stage == EIamCallStage::DelegationActionDispatched && reply) {
        if (reply->Status.Ok() && !reply->Response.id().empty()) {
            progress.IamOperationId = reply->Response.id();
            progress.Outcome = EDelegationOperationOutcome::Accepted;
        } else if (action == EDelegationAction::Revoke && IsDelegationReferenceNotFound(reply->Status)) {
            progress.Outcome = EDelegationOperationOutcome::Succeeded;
        } else if (IsDefiniteActionRefusal(reply->Status, action)) {
            progress.Outcome = EDelegationOperationOutcome::Failed;
        }
    }
    if (now >= deadline && reply && reply->Status.Ok() && !progress.IamOperationId.empty()
        && reply->Response.id() == progress.IamOperationId)
    {
        progress.Outcome = OperationOutcome(reply->Response, action);
    }
    CheckIamCallDeadline(now, deadline, stage, progress.Outcome);
    if (!handle) {
        throw TIamCallError(Ydb::StatusIds::TIMEOUT, EIamFailureKind::Transient) << "IAM response was not received; outcome is unknown";
    }
    if (undelivered) {
        if (progress.Outcome == EDelegationOperationOutcome::Failed) {
            throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "IAM client is unavailable; request was not delivered";
        }
        throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "IAM client is unavailable; outcome is unknown";
    }
    if (!reply) {
        throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "Unexpected IAM response; outcome is unknown";
    }
    return *reply;
}

std::optional<TOperation> ReadOperation(const NYdbGrpc::TGrpcStatus& status, TOperation&& operation,
    TStringBuf method, EIamCallStage stage, const TString& expectedOperationId, const TString& token, const TIamCallCredentials& credentials,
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
        const bool retryWithNewToken = stage == EIamCallStage::Polling && health == EIamServiceHealth::CredentialsRejected
            && !credentials.Token.empty() && credentials.Token != token;
        throw TIamCallError(MapGrpcStatus(status.GRpcStatusCode),
                (IsRetryableGrpcStatus(status) || retryWithNewToken) ? EIamFailureKind::Transient : EIamFailureKind::Permanent)
            << method << " failed with gRPC status " << status.GRpcStatusCode << ExplainIamFailure(status, method);
    }
    if (operation.id().empty() || (stage == EIamCallStage::Polling && operation.id() != expectedOperationId)) {
        throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "IAM returned a missing or mismatched operation ID; outcome is unknown";
    }
    return std::move(operation);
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
    TDelegationResult result = co_await Run(spec, std::move(subject), EDelegationAction::Setup);
    Send(replyTo, new TEvIamDelegation::TEvSetupDelegationResult(std::move(result)), 0, cookie);
}

void TIamDelegationService::HandleRevoke(TEvIamDelegation::TEvRevokeDelegation::TPtr ev) {
    const TActorId replyTo = ev->Sender;
    const ui64 cookie = ev->Cookie;
    const TDelegationSpec spec = std::move(ev->Get()->Spec);
    ev.Reset();

    YDB_LOG_INFO("RevokeDelegation", {"spec", spec.ToString()});
    TDelegationResult result = co_await Run(spec, TString(), EDelegationAction::Revoke);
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
    TMonotonic deadline, EIamCallStage dispatchedStage, EIamCallStage& stage, TRequestProgress& progress)
{
    const auto actorBefore = Now();
    const auto grpcNow = TMonotonic::Now();
    request->Deadline = GetIamGrpcDeadline(deadline, actorBefore, grpcNow, Now());
    const auto cookie = AllocateWaitCookie();
    if (dispatchedStage == EIamCallStage::DelegationActionDispatched) {
        progress.Outcome = EDelegationOperationOutcome::Unknown;
    } else {
        if (progress.HasUnansweredPoll) {
            ++progress.PollRetries;
        }
        progress.HasUnansweredPoll = true;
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
    TStringBuf method, const EDelegationAction action, EIamCallStage dispatchedStage, TString expectedOperationId,
    TMonotonic deadline, TRequestProgress& progress)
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
    auto response = co_await WithDeadline(responseDeadline,
        Dispatch(client, std::move(request), responseDeadline, dispatchedStage, stage, progress));
    auto& reply = CheckedReply<TRequest, TResponse>(response ? response->Get() : nullptr, action, Now(), deadline, stage, progress);
    co_return ReadOperation(reply.Status, std::move(reply.Response), method, stage, expectedOperationId, token,
        Credentials, progress.Outcome, admission);
}

async<std::optional<TOperation>> TIamDelegationService::SubmitDelegationAction(const TDelegationSpec& spec,
    const TString& subject, const EDelegationAction action, TRequestProgress& progress)
{
    if (action == EDelegationAction::Setup) {
        auto request = MakeHolder<TControlEvents::TEvSetupDelegationRequest>();
        FillBinding(spec, request->Request);
        request->Request.set_on_behalf_of_subject_id(subject);
        co_return co_await CallOnce<TControlEvents::TEvSetupDelegationResponse>(ServiceControlClient,
            std::move(request), DelegationMethod(action), action, EIamCallStage::DelegationActionDispatched,
            /* expectedOperationId */ {}, TMonotonic::Max(), progress);
    }
    auto request = MakeHolder<TControlEvents::TEvRevokeDelegationRequest>();
    FillBinding(spec, request->Request);
    co_return co_await CallOnce<TControlEvents::TEvRevokeDelegationResponse>(ServiceControlClient,
        std::move(request), DelegationMethod(action), action, EIamCallStage::DelegationActionDispatched,
        /* expectedOperationId */ {}, TMonotonic::Max(), progress);
}

async<void> TIamDelegationService::PollUntilDone(const EDelegationAction action, TOperation& operation, TRequestProgress& progress) {
    const auto deadline = Now() + Settings.OperationPollTimeout;
    while (!operation.done()) {
        CheckIamCallDeadline(Now(), deadline, EIamCallStage::Polling);
        co_await AsyncSleepUntil(Min(deadline, Now() + Settings.OperationPollInterval));
        CheckIamCallDeadline(Now(), deadline, EIamCallStage::Polling);
        auto request = MakeHolder<TOperationEvents::TEvGetOperationRequest>();
        request->Request.set_operation_id(operation.id());
        try {
            auto next = co_await CallOnce<TOperationEvents::TEvGetOperationResponse>(OperationClient,
                std::move(request), "OperationService.Get", action, EIamCallStage::Polling, operation.id(), deadline, progress);
            if (!next) {
                throw TIamCallError(Ydb::StatusIds::INTERNAL_ERROR) << "Operation.Get returned no operation";
            }
            progress.HasUnansweredPoll = false;
            operation = std::move(*next);
        } catch (const TIamCallError& error) {
            if (error.Kind != EIamFailureKind::Transient) {
                throw;
            }
            progress.LastTransientPollStatus = error.Status;
        }
    }
}

async<TDelegationResult> TIamDelegationService::Run(const TDelegationSpec& spec, TString subject, const EDelegationAction action) {
    TRequestProgress progress;
    if (const auto missing = MissingBindingFields(spec, subject, action)) {
        auto result = TDelegationResult::Error(Ydb::StatusIds::BAD_REQUEST,
            TStringBuilder() << "Missing IAM delegation fields:" << missing,
            EDelegationOperationOutcome::Failed, /* operationId */ {});
        LogResult(action, spec, result, progress);
        co_return result;
    }

    TDelegationResult result;
    try {
        auto operation = co_await SubmitDelegationAction(spec, subject, action, progress);
        if (operation) {
            // Poll by ID only if IAM returned a pending operation.
            co_await PollUntilDone(action, *operation, progress);
            result = CompletedResult(*operation, action);
        } else {
            result = TDelegationResult::Success(/* operationId */ {});
        }
    } catch (const TIamCallError& error) {
        result = TDelegationResult::Error(error.Status, error.what(), progress.Outcome, std::move(progress.IamOperationId));
    } catch (const std::exception&) {
        result = TDelegationResult::Error(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected IAM operation failure",
            progress.Outcome, std::move(progress.IamOperationId));
    }
    LogResult(action, spec, result, progress);
    co_return result;
}

}

IActor* CreateIamDelegationService(const TIamDelegationSettings& settings,
    TIntrusivePtr<IMonotonicTimeProvider> timeProvider)
{
    return new TIamDelegationService(settings, std::move(timeProvider));
}

}
