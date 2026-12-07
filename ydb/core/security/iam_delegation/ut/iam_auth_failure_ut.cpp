#include <ydb/core/security/iam_delegation/iam_errors.h>

#include <library/cpp/testing/unittest/registar.h>
#include <google/rpc/error_details.pb.h>

#include <utility>

namespace NKikimr::NIamDelegation {
namespace {

constexpr TStringBuf Sentinel = "credential-sentinel-never-expose";

void CheckAuthenticationFailure(const NYdbGrpc::TGrpcStatus& status, TStringBuf expected) {
    UNIT_ASSERT(!IsRetryableGrpcStatus(status));
    const auto reasons = ExtractIamFailureReasons(status);
    UNIT_ASSERT_VALUES_EQUAL(reasons.size(), 1);
    UNIT_ASSERT_STRING_CONTAINS(ExplainIamFailure(status), expected);
    UNIT_ASSERT(!ExplainIamFailure(status).Contains(Sentinel));
}

} // namespace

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
        CheckAuthenticationFailure(status, "authentication failed");
        const auto authentication = ExtractIamFailureReasons(status);
        status.GRpcStatusCode = grpc::StatusCode::PERMISSION_DENIED;
        CheckAuthenticationFailure(status, "permission denied");
        UNIT_ASSERT(authentication != ExtractIamFailureReasons(status));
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
                ? "authentication failed" : "permission denied");
        }
    }

    Y_UNIT_TEST(MalformedAndOversizedDetailsCannotHideAuthenticationKind) {
        for (auto code : {grpc::StatusCode::UNAUTHENTICATED, grpc::StatusCode::PERMISSION_DENIED}) {
            for (const auto& details : {TString("malformed"), TString(65537, 'x')}) {
                NYdbGrpc::TGrpcStatus status;
                status.GRpcStatusCode = code;
                status.Details = details;
                CheckAuthenticationFailure(status, code == grpc::StatusCode::UNAUTHENTICATED
                    ? "authentication failed" : "permission denied");
            }
        }
    }

    Y_UNIT_TEST(AuthenticationFailureIgnoresUntrustedBusinessPrerequisites) {
        NYdbGrpc::TGrpcStatus status;
        status.GRpcStatusCode = grpc::StatusCode::UNAUTHENTICATED;
        google::rpc::Status details;
        details.set_code(grpc::StatusCode::PERMISSION_DENIED);
        google::rpc::PreconditionFailure prerequisites;
        auto* violation = prerequisites.add_violations();
        violation->set_type("SUBJECT_NOT_FOUND");
        details.add_details()->PackFrom(prerequisites);
        status.Details = details.SerializeAsString();
        CheckAuthenticationFailure(status, "authentication failed");
        UNIT_ASSERT(!ExplainIamFailure(status).Contains("subject"));
    }

    Y_UNIT_TEST(OnlyUnambiguousDirectValidationRefusalsProveFailure) {
        google::rpc::Status error;
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        error.add_details()->PackFrom(google::rpc::DebugInfo{});
        auto* detail = error.add_details();
        const auto definite = [&](EIamMutation mutation) {
            NYdbGrpc::TGrpcStatus status;
            status.GRpcStatusCode = grpc::StatusCode::FAILED_PRECONDITION;
            status.Details = error.SerializeAsString();
            return IsDefiniteMutationRefusal(status, mutation);
        };
        google::rpc::PreconditionFailure failure;
        auto* reason = failure.add_violations();
        reason->set_type("BAD_SERVICE_ACCOUNT_CLOUD");
        detail->PackFrom(failure);
        UNIT_ASSERT(definite(EIamMutation::Setup));
        UNIT_ASSERT(!definite(EIamMutation::Revoke));
        reason->set_type("BAD_RESOURCE_TYPE");
        detail->PackFrom(failure);
        UNIT_ASSERT(definite(EIamMutation::Setup));
        UNIT_ASSERT(definite(EIamMutation::Revoke));
        failure.add_violations()->set_type("UNRECOGNIZED_REASON");
        detail->PackFrom(failure);
        UNIT_ASSERT(!definite(EIamMutation::Setup));
        failure.mutable_violations()->RemoveLast();
        detail->PackFrom(failure);
        error.add_details()->set_type_url("type.googleapis.com/other.Failure");
        UNIT_ASSERT(!definite(EIamMutation::Setup));
    }

    Y_UNIT_TEST(OnlyTheDisabledServiceReasonIsAllowlisted) {
        google::rpc::Status error;
        error.set_code(grpc::StatusCode::FAILED_PRECONDITION);
        const auto definite = [&] {
            NYdbGrpc::TGrpcStatus status;
            status.GRpcStatusCode = grpc::StatusCode::FAILED_PRECONDITION;
            status.Details = error.SerializeAsString();
            return IsDefiniteMutationRefusal(status, EIamMutation::Setup);
        };
        UNIT_ASSERT(!definite());
        auto* detail = error.add_details();
        detail->set_type_url("type.googleapis.com/yandex.cloud.priv.iam.v1.ServiceRequiredFailure");
        for (const char* value : {"", "\x20\x02", "\x20\x7f", "\x20"}) {
            detail->set_value(value);
            UNIT_ASSERT(ExtractIamFailureReasons(error).empty());
            UNIT_ASSERT(!definite());
        }
        detail->set_value("\x20\x01");
        UNIT_ASSERT(definite());
        error.set_code(grpc::StatusCode::NOT_FOUND);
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
            UNIT_ASSERT_VALUES_EQUAL(ExtractIamFailureReasons(status).size(), 1);
            UNIT_ASSERT_STRING_CONTAINS(ExplainIamFailure(status), code == grpc::StatusCode::UNAUTHENTICATED
                ? "authentication failed" : "permission denied");
            UNIT_ASSERT(!ExplainIamFailure(status).Contains(Sentinel));
        }
    }
}

} // namespace NKikimr::NIamDelegation
