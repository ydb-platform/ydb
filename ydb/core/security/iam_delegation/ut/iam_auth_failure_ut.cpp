#include <ydb/core/security/iam_delegation/iam_errors.h>

#include <ydb/public/api/client/yc_private/iam/service_control_service.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <google/rpc/error_details.pb.h>

#include <utility>

namespace NKikimr::NIamDelegation {
namespace {

constexpr TStringBuf Sentinel = "credential-sentinel-never-expose";

void CheckAuthenticationFailure(const NYdbGrpc::TGrpcStatus& status, EDelegationFailureReason expected) {
    UNIT_ASSERT(!IsRetryableGrpcStatus(status));
    const auto reasons = ExtractIamFailureReasons(status);
    UNIT_ASSERT_VALUES_EQUAL(reasons.size(), 1);
    UNIT_ASSERT(reasons.front() == expected);
    UNIT_ASSERT(!ExplainIamFailure(status).Contains(Sentinel));
}

}

Y_UNIT_TEST_SUITE(IamAuthenticationFailures) {
    Y_UNIT_TEST(OnlyAnUnambiguousMissingReferenceAcknowledgesRevoke) {
        NYdbGrpc::TGrpcStatus status;
        status.GRpcStatusCode = grpc::StatusCode::NOT_FOUND;
        google::rpc::Status details;
        details.set_code(grpc::StatusCode::NOT_FOUND);
        details.add_details()->PackFrom(google::rpc::DebugInfo{});
        google::rpc::PreconditionFailure failure;
        failure.add_violations()->set_type("DELEGATION_REFERENCE_NOT_FOUND");
        details.add_details()->PackFrom(failure);
        status.Details = details.SerializeAsString();
        UNIT_ASSERT(IsDelegationReferenceNotFound(status));

        details.set_code(grpc::StatusCode::PERMISSION_DENIED);
        status.Details = details.SerializeAsString();
        UNIT_ASSERT(!IsDelegationReferenceNotFound(status));
        details.set_code(grpc::StatusCode::NOT_FOUND);
        failure.add_violations()->set_type("SERVICE_NOT_FOUND");
        details.mutable_details(1)->PackFrom(failure);
        status.Details = details.SerializeAsString();
        UNIT_ASSERT(!IsDelegationReferenceNotFound(status));
        status.Details = "malformed";
        UNIT_ASSERT(!IsDelegationReferenceNotFound(status));
    }

    Y_UNIT_TEST(AuthenticationAndPermissionFailuresHaveDifferentReasons) {
        NYdbGrpc::TGrpcStatus status;
        status.GRpcStatusCode = grpc::StatusCode::UNAUTHENTICATED;
        status.Msg = TString(Sentinel);
        CheckAuthenticationFailure(status, EDelegationFailureReason::AuthenticationFailed);
        const auto authentication = ExplainIamFailure(status);
        status.GRpcStatusCode = grpc::StatusCode::PERMISSION_DENIED;
        CheckAuthenticationFailure(status, EDelegationFailureReason::PermissionDenied);
        UNIT_ASSERT(!authentication.empty() && !ExplainIamFailure(status).empty() && authentication != ExplainIamFailure(status));
    }

    Y_UNIT_TEST(TransportCodeTakesPrecedenceOverContradictoryDetails) {
        for (auto code : {grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            NYdbGrpc::TGrpcStatus status;
            status.GRpcStatusCode = code;
            google::rpc::Status details;
            details.set_code(code == grpc::StatusCode::UNAUTHENTICATED
                ? grpc::StatusCode::PERMISSION_DENIED : grpc::StatusCode::UNAUTHENTICATED);
            details.set_message(TString(Sentinel));
            status.Details = details.SerializeAsString();
            CheckAuthenticationFailure(status, code == grpc::StatusCode::UNAUTHENTICATED
                ? EDelegationFailureReason::AuthenticationFailed : EDelegationFailureReason::PermissionDenied);
        }
    }

    Y_UNIT_TEST(MalformedAndOversizedDetailsCannotHideAuthenticationKind) {
        NYdbGrpc::TGrpcStatus malformed;
        malformed.GRpcStatusCode = grpc::StatusCode::UNAUTHENTICATED;
        malformed.Details = "malformed";
        CheckAuthenticationFailure(malformed, EDelegationFailureReason::AuthenticationFailed);

        google::rpc::PreconditionFailure failure;
        auto* violation = failure.add_violations();
        violation->set_type("SUBJECT_NOT_FOUND");
        violation->set_description(TString(64 * 1024, 'x'));
        google::rpc::Status details;
        details.set_code(grpc::StatusCode::PERMISSION_DENIED);
        details.add_details()->PackFrom(failure);
        NYdbGrpc::TGrpcStatus oversized;
        oversized.GRpcStatusCode = grpc::StatusCode::PERMISSION_DENIED;
        oversized.Details = details.SerializeAsString();
        CheckAuthenticationFailure(oversized, EDelegationFailureReason::PermissionDenied);
    }

    Y_UNIT_TEST(UnauthenticatedIgnoresSubjectNotFoundDetail) {
        google::rpc::Status details;
        details.set_code(grpc::StatusCode::UNAUTHENTICATED);
        google::rpc::PreconditionFailure failure;
        failure.add_violations()->set_type("SUBJECT_NOT_FOUND");
        details.add_details()->PackFrom(failure);
        NYdbGrpc::TGrpcStatus status;
        status.GRpcStatusCode = grpc::StatusCode::UNAUTHENTICATED;
        status.Details = details.SerializeAsString();
        CheckAuthenticationFailure(status, EDelegationFailureReason::AuthenticationFailed);
    }

    Y_UNIT_TEST(OnlyUnambiguousDirectValidationRefusalsProveFailure) {
        google::rpc::Status error;
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        error.add_details()->PackFrom(google::rpc::DebugInfo{});
        auto* detail = error.add_details();
        const auto definite = [&](const EDelegationAction action) {
            NYdbGrpc::TGrpcStatus status;
            status.GRpcStatusCode = grpc::StatusCode::FAILED_PRECONDITION;
            status.Details = error.SerializeAsString();
            return IsDefiniteActionRefusal(status, action);
        };
        google::rpc::PreconditionFailure failure;
        auto* reason = failure.add_violations();
        reason->set_type("BAD_SERVICE_ACCOUNT_CLOUD");
        detail->PackFrom(failure);
        UNIT_ASSERT(definite(EDelegationAction::Setup));
        UNIT_ASSERT(!definite(EDelegationAction::Revoke));
        reason->set_type("BAD_RESOURCE_TYPE");
        detail->PackFrom(failure);
        UNIT_ASSERT(definite(EDelegationAction::Setup));
        UNIT_ASSERT(definite(EDelegationAction::Revoke));
        failure.add_violations()->set_type("UNRECOGNIZED_REASON");
        detail->PackFrom(failure);
        UNIT_ASSERT(!definite(EDelegationAction::Setup));
        failure.mutable_violations()->RemoveLast();
        detail->PackFrom(failure);
        error.add_details()->set_type_url("type.googleapis.com/other.Failure");
        UNIT_ASSERT(!definite(EDelegationAction::Setup));
    }

    Y_UNIT_TEST(OnlyTheDisabledServiceReasonIsAllowlisted) {
        google::rpc::Status error;
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        const auto definite = [&] {
            NYdbGrpc::TGrpcStatus status;
            status.GRpcStatusCode = grpc::StatusCode::FAILED_PRECONDITION;
            status.Details = error.SerializeAsString();
            return IsDefiniteActionRefusal(status, EDelegationAction::Setup);
        };
        UNIT_ASSERT(!definite());
        using TFailure = yandex::cloud::priv::iam::v1::ServiceRequiredFailure;
        TFailure failure;
        auto* detail = error.add_details();
        for (const auto reason : {TFailure::REASON_UNSPECIFIED, static_cast<TFailure::Reason>(127)}) {
            failure.set_reason(reason);
            detail->PackFrom(failure);
            UNIT_ASSERT(ExtractIamFailureReasons(error).empty());
            UNIT_ASSERT(!definite());
        }
        detail->set_value("\x20");
        UNIT_ASSERT(ExtractIamFailureReasons(error).empty());
        UNIT_ASSERT(!definite());

        failure.set_reason(TFailure::SERVICE_NOT_ENABLED);
        detail->PackFrom(failure);
        UNIT_ASSERT(definite());
        NYdbGrpc::TGrpcStatus transport;
        transport.GRpcStatusCode = grpc::StatusCode::FAILED_PRECONDITION;
        transport.Details = error.SerializeAsString();
        UNIT_ASSERT_VALUES_EQUAL(ExtractIamFailureReasons(transport).size(), 1u);
        error.set_code(grpc::StatusCode::NOT_FOUND);
        transport.Details = error.SerializeAsString();
        UNIT_ASSERT(ExtractIamFailureReasons(transport).empty());
        UNIT_ASSERT(ExplainIamFailure(transport).empty());
        UNIT_ASSERT(ExtractIamFailureReasons(error).empty());
        UNIT_ASSERT(!definite());
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        detail->set_type_url("type.googleapis.com/other.ServiceRequiredFailure");
        UNIT_ASSERT(!definite());
        UNIT_ASSERT(ExtractIamFailureReasons(error).empty());
    }

    Y_UNIT_TEST(SharedHintsPreserveTheReportedFailureType) {
        for (const auto& [reported, other] : {
                std::pair{"SYSTEM_FOLDER_NOT_FOUND", "SERVICE_NOT_ENABLED"},
                std::pair{"AGENT_SA_NOT_FOUND", "SERVICE_NOT_ENABLED"},
                std::pair{"RESOURCE_CONTAINER_SETTINGS_NOT_FOUND", "SERVICE_NOT_ENABLED"},
                std::pair{"BAD_SUBJECT_TYPE", "SUBJECT_NOT_FOUND"}}) {
            google::rpc::PreconditionFailure details;
            auto* violation = details.add_violations();
            violation->set_type(reported);
            violation->set_description(TString(Sentinel));
            google::rpc::Status terminal;
            terminal.set_code(grpc::StatusCode::FAILED_PRECONDITION);
            terminal.add_details()->PackFrom(details);
            NYdbGrpc::TGrpcStatus transport;
            transport.GRpcStatusCode = terminal.code();
            transport.Details = terminal.SerializeAsString();
            for (const auto& issue : {ExplainIamFailure(terminal), ExplainIamFailure(transport)}) {
                UNIT_ASSERT_STRING_CONTAINS(issue, reported);
                UNIT_ASSERT(!issue.Contains(other));
                UNIT_ASSERT(!issue.Contains(Sentinel));
            }
        }
    }

    Y_UNIT_TEST(InternalTransportErrorsDoNotBlameCredentialsOrPermissions) {
        for (auto code : {grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            NYdbGrpc::TGrpcStatus status;
            status.InternalError = true;
            status.GRpcStatusCode = code;
            google::rpc::Status details;
            details.set_code(code);
            status.Details = details.SerializeAsString();
            UNIT_ASSERT(IsRetryableGrpcStatus(status));
            UNIT_ASSERT(ExtractIamFailureReasons(status).empty());
            UNIT_ASSERT(ExplainIamFailure(status).empty());
        }
    }

    Y_UNIT_TEST(TerminalOperationStatusKeepsAuthenticationKind) {
        for (auto code : {grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            google::rpc::Status status;
            status.set_code(code);
            status.set_message(TString(Sentinel));
            const auto reasons = ExtractIamFailureReasons(status);
            UNIT_ASSERT_VALUES_EQUAL(reasons.size(), 1);
            UNIT_ASSERT(reasons.front() == (code == grpc::StatusCode::UNAUTHENTICATED
                ? EDelegationFailureReason::AuthenticationFailed : EDelegationFailureReason::PermissionDenied));
            UNIT_ASSERT(!ExplainIamFailure(status).Contains(Sentinel));
        }
    }
}

}
