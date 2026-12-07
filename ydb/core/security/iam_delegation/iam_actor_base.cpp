#include "iam_actor_base.h"

#include <algorithm>

namespace NKikimr::NIamDelegation {

namespace {

NActors::async<void> WaitSystemToken(TIamCallCredentials& credentials) {
    while (credentials.Status.Code == TEvTokenManager::TStatus::ECode::NOT_READY) {
        co_await credentials.Updated.Wait();
    }
}

} // namespace

void CheckIamCallDeadline(TMonotonic now, TMonotonic deadline, EIamCallStage stage, EDelegationOperationOutcome outcome) {
    if (now < deadline) {
        return;
    }
    switch (stage) {
        case EIamCallStage::BeforeDispatch:
            throw TIamCallError(Ydb::StatusIds::TIMEOUT, EIamFailureKind::Transient) << "IAM request deadline exceeded before dispatch";
        case EIamCallStage::MutationDispatched:
            throw TIamCallError(Ydb::StatusIds::TIMEOUT) << "IAM response deadline exceeded"
                << (outcome == EDelegationOperationOutcome::Unknown ? "; mutation outcome is unknown" : "");
        case EIamCallStage::Polling:
            throw TIamCallError(Ydb::StatusIds::TIMEOUT) << "IAM operation polling deadline exceeded";
    }
}

TMonotonic GetIamGrpcDeadline(TMonotonic deadline, TMonotonic actorBefore, TMonotonic grpcNow, TMonotonic actorAfter) {
    CheckIamCallDeadline(actorAfter, deadline, EIamCallStage::BeforeDispatch);
    // On the real clock grpcNow is between the actor samples, preserving the absolute deadline.
    // In a virtual runtime the actor samples are equal during dispatch, preserving the remaining budget.
    const auto actorAtGrpcSample = std::clamp(grpcNow, actorBefore, actorAfter);
    return grpcNow + (deadline - actorAtGrpcSample);
}

NActors::async<TString> GetIamCallToken(TIamCallCredentials& credentials, IMonotonicTimeProvider& clock, TMonotonic deadline) {
    CheckIamCallDeadline(clock.Now(), deadline, EIamCallStage::BeforeDispatch);
    if (credentials.Status.Code == TEvTokenManager::TStatus::ECode::NOT_READY) {
        const auto tokenDeadline = Min(deadline, clock.Now() + TIamDelegationSettings::RequestTimeout);
        const bool ready = co_await NActors::WithDeadline(tokenDeadline, &WaitSystemToken, std::ref(credentials));
        CheckIamCallDeadline(clock.Now(), deadline, EIamCallStage::BeforeDispatch);
        if (!ready) {
            throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "timeout while obtaining the system service account token";
        }
    }
    if (credentials.Status.Code != TEvTokenManager::TStatus::ECode::SUCCESS) {
        throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "system service account token is unavailable";
    }
    if (credentials.Token.empty()) {
        throw TIamCallError(Ydb::StatusIds::UNAVAILABLE, EIamFailureKind::Transient) << "system service account token is empty";
    }
    co_return credentials.Token;
}

} // namespace NKikimr::NIamDelegation
