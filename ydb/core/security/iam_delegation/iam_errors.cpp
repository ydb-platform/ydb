#include "iam_errors.h"
#include "policy/diagnostics.h"

#include <ydb/public/api/client/yc_private/iam/service_control_service.pb.h>
#include <google/rpc/error_details.pb.h>

#include <algorithm>
#include <util/string/builder.h>

namespace NKikimr::NIamDelegation {

bool IsRetryableGrpcStatus(const NYdbGrpc::TGrpcStatus& status) {
    if (status.InternalError) {
        return true;
    }
    switch (status.GRpcStatusCode) {
        case grpc::StatusCode::UNAVAILABLE:
        case grpc::StatusCode::DEADLINE_EXCEEDED:
        case grpc::StatusCode::RESOURCE_EXHAUSTED:
        case grpc::StatusCode::UNKNOWN:
        case grpc::StatusCode::INTERNAL:
        case grpc::StatusCode::ABORTED:
            return true;
        default:
            return false;
    }
}

TStringBuf HintForIamFailureType(TStringBuf type) {
    if (type == "SERVICE_NOT_FOUND") {
        return "check the configured ServiceId and MicroserviceId";
    }
    if (type == "BAD_RESOURCE_TYPE") {
        return "check the configured delegation ResourceType";
    }
    if (type == "BAD_SERVICE_ACCOUNT_CLOUD") {
        return "the service account does not belong to the cloud of the delegation, set RESOURCE to the cloud of the service account";
    }
    if (type == "SERVICE_NOT_ENABLED" || type == "SYSTEM_FOLDER_NOT_FOUND" || type == "AGENT_SA_NOT_FOUND"
        || type == "RESOURCE_CONTAINER_SETTINGS_NOT_FOUND")
    {
        return "the YDB service is not enabled in the cloud of the delegation, it must be enabled in the cloud of the service account (RESOURCE)";
    }
    if (type == "RESOURCE_CONTAINER_NOT_FOUND") {
        return "the cloud of the delegation does not exist, check RESOURCE";
    }
    if (type == "SERVICE_ACCOUNT_NOT_FOUND") {
        return "check SERVICE_ACCOUNT_ID";
    }
    if (type == "SUBJECT_NOT_FOUND" || type == "BAD_SUBJECT_TYPE") {
        return "the user running the statement is not a subject a delegation can be made on behalf of";
    }
    return {};
}

namespace {
constexpr size_t MaxIamFailureDetailsBytes = 64 * 1024;
struct TIamFailureType {
    TStringBuf Type;
    EDelegationFailureReason Reason;
};
constexpr TIamFailureType SafeFailureTypes[] = {
    {"SERVICE_NOT_FOUND", EDelegationFailureReason::ServiceNotFound},
    {"BAD_RESOURCE_TYPE", EDelegationFailureReason::BadResourceType},
    {"BAD_SERVICE_ACCOUNT_CLOUD", EDelegationFailureReason::WrongCloud},
    {"SERVICE_NOT_ENABLED", EDelegationFailureReason::ServiceNotEnabled},
    {"SYSTEM_FOLDER_NOT_FOUND", EDelegationFailureReason::SystemFolderNotFound},
    {"AGENT_SA_NOT_FOUND", EDelegationFailureReason::AgentServiceAccountNotFound},
    {"RESOURCE_CONTAINER_SETTINGS_NOT_FOUND", EDelegationFailureReason::ResourceContainerSettingsNotFound},
    {"RESOURCE_CONTAINER_NOT_FOUND", EDelegationFailureReason::CloudNotFound},
    {"SERVICE_ACCOUNT_NOT_FOUND", EDelegationFailureReason::ServiceAccountNotFound},
    {"SUBJECT_NOT_FOUND", EDelegationFailureReason::SubjectNotDelegatable},
    {"BAD_SUBJECT_TYPE", EDelegationFailureReason::BadSubjectType},
};
bool IsServiceNotEnabled(const google::protobuf::Any& detail) {
    using TFailure = yandex::cloud::priv::iam::v1::ServiceRequiredFailure;
    TFailure failure;
    return detail.UnpackTo(&failure) && failure.reason() == TFailure::SERVICE_NOT_ENABLED;
}
} // namespace

bool IsDelegationReferenceNotFound(const NYdbGrpc::TGrpcStatus& status) {
    if (status.InternalError || status.GRpcStatusCode != grpc::StatusCode::NOT_FOUND ||
        status.Details.size() > MaxIamFailureDetailsBytes) {
        return false;
    }
    google::rpc::Status details;
    return details.ParseFromString(status.Details) && IsDelegationReferenceNotFound(details);
}

bool IsDelegationReferenceNotFound(const google::rpc::Status& status) {
    if (status.code() != grpc::StatusCode::NOT_FOUND || status.ByteSizeLong() > MaxIamFailureDetailsBytes) {
        return false;
    }
    bool absent = false;
    for (const auto& detail : status.details()) {
        if (detail.Is<google::rpc::DebugInfo>() || detail.Is<google::rpc::RequestInfo>()) {
            continue;
        }
        google::rpc::PreconditionFailure failure;
        if (!detail.UnpackTo(&failure) || failure.violations().empty()) {
            return false;
        }
        for (const auto& violation : failure.violations()) {
            if (violation.type() != "DELEGATION_REFERENCE_NOT_FOUND") {
                return false;
            }
            absent = true;
        }
    }
    return absent;
}

TVector<EDelegationFailureReason> ExtractIamFailureReasons(const google::rpc::Status& status) {
    TVector<EDelegationFailureReason> reasons;
    if (status.code() == grpc::StatusCode::UNAUTHENTICATED) {
        // Rejected credentials cannot establish a business prerequisite failure.
        reasons.push_back(EDelegationFailureReason::AuthenticationFailed);
        return reasons;
    }
    if (status.code() == grpc::StatusCode::PERMISSION_DENIED) {
        reasons.push_back(EDelegationFailureReason::PermissionDenied);
    }
    if (status.ByteSizeLong() > MaxIamFailureDetailsBytes) {
        return reasons;
    }
    const auto addReason = [&](EDelegationFailureReason reason) {
        if (std::find(reasons.begin(), reasons.end(), reason) == reasons.end()) {
            reasons.push_back(reason);
        }
    };
    for (const auto& detail : status.details()) {
        if (status.code() == grpc::StatusCode::FAILED_PRECONDITION && IsServiceNotEnabled(detail)) {
            addReason(EDelegationFailureReason::ServiceNotEnabled);
            continue;
        }
        google::rpc::PreconditionFailure failure;
        if (!detail.Is<google::rpc::PreconditionFailure>() || !detail.UnpackTo(&failure)) {
            continue;
        }
        for (const auto& violation : failure.violations()) {
            for (const auto& known : SafeFailureTypes) {
                if (TStringBuf(violation.type()) == known.Type) {
                    addReason(known.Reason);
                    break;
                }
            }
        }
    }
    return reasons;
}

TVector<EDelegationFailureReason> ExtractIamFailureReasons(const NYdbGrpc::TGrpcStatus& status) {
    if (status.InternalError) {
        return {};
    }
    google::rpc::Status details;
    if (status.Details.size() > MaxIamFailureDetailsBytes || !details.ParseFromString(status.Details)) {
        details.Clear();
    }
    // The actual reply code wins over an untrusted or malformed details payload.
    details.set_code(status.GRpcStatusCode);
    return ExtractIamFailureReasons(details);
}

namespace {
TString ExplainFailureReasons(const TVector<EDelegationFailureReason>& reasons, TStringBuf method) {
    TStringBuilder out;
    for (const auto reason : reasons) {
        if (reason == EDelegationFailureReason::AuthenticationFailed) {
            out << "; " << NDiagnostics::AuthenticationFailed;
            continue;
        }
        if (reason == EDelegationFailureReason::PermissionDenied) {
            out << "; " << NDiagnostics::PermissionDenied;
            if (const auto rights = NDiagnostics::RequiredRights(method); !rights.empty()) {
                out << "; " << rights;
            }
            continue;
        }
        for (const auto& known : SafeFailureTypes) {
            if (known.Reason == reason) {
                out << "; " << known.Type << ": " << HintForIamFailureType(known.Type);
                break;
            }
        }
    }
    return out;
}
} // namespace

TString ExplainIamFailure(const google::rpc::Status& status, TStringBuf method) {
    return ExplainFailureReasons(ExtractIamFailureReasons(status), method);
}

TString ExplainIamFailure(const NYdbGrpc::TGrpcStatus& status, TStringBuf method) {
    return ExplainFailureReasons(ExtractIamFailureReasons(status), method);
}

EIamServiceHealth IamServiceHealth(const NYdbGrpc::TGrpcStatus& status) {
    if (status.InternalError || IsRetryableGrpcStatus(status)) {
        return EIamServiceHealth::Unavailable;
    }
    if (status.GRpcStatusCode == grpc::StatusCode::UNAUTHENTICATED) {
        return EIamServiceHealth::CredentialsRejected;
    }
    // A binding refusal proves the service is reachable; it cannot throttle
    // unrelated bindings just because they share the same system identity.
    return EIamServiceHealth::Healthy;
}

bool IsDefiniteMutationRefusal(const NYdbGrpc::TGrpcStatus& status, EIamMutation mutation) {
    if (status.InternalError) {
        return false;
    }
    switch (static_cast<grpc::StatusCode>(status.GRpcStatusCode)) {
        case grpc::StatusCode::FAILED_PRECONDITION: {
            google::rpc::Status details;
            if (status.Details.size() > MaxIamFailureDetailsBytes || !details.ParseFromString(status.Details)
                    || details.code() != status.GRpcStatusCode) {
                return false;
            }
            // The provider emits one business detail, optionally alongside
            // request/debug metadata. Mixed or unfamiliar reasons are inconclusive.
            const google::protobuf::Any* reason = nullptr;
            for (const auto& detail : details.details()) {
                if (detail.Is<google::rpc::DebugInfo>() || detail.Is<google::rpc::RequestInfo>()) {
                    continue;
                }
                if (reason) {
                    return false;
                }
                reason = &detail;
            }
            if (!reason) {
                return false;
            }
            if (IsServiceNotEnabled(*reason)) {
                return true;
            }
            google::rpc::PreconditionFailure failure;
            if (!reason->UnpackTo(&failure) || failure.violations_size() != 1) {
                return false;
            }
            const auto& type = failure.violations(0).type();
            return type == "BAD_RESOURCE_TYPE" || (mutation == EIamMutation::Setup && type == "BAD_SERVICE_ACCOUNT_CLOUD");
        }
        case grpc::StatusCode::UNAUTHENTICATED:
        case grpc::StatusCode::PERMISSION_DENIED:
        case grpc::StatusCode::INVALID_ARGUMENT:
        case grpc::StatusCode::OUT_OF_RANGE:
        case grpc::StatusCode::NOT_FOUND:
        case grpc::StatusCode::UNIMPLEMENTED:
            return true;
        default:
            return false;
    }
}

Ydb::StatusIds::StatusCode MapGrpcStatus(int code) {
    switch (static_cast<grpc::StatusCode>(code)) {
        case grpc::StatusCode::OK:
            return Ydb::StatusIds::SUCCESS;
        case grpc::StatusCode::PERMISSION_DENIED:
        case grpc::StatusCode::UNAUTHENTICATED:
            return Ydb::StatusIds::UNAUTHORIZED;
        case grpc::StatusCode::INVALID_ARGUMENT:
        case grpc::StatusCode::FAILED_PRECONDITION:
        case grpc::StatusCode::OUT_OF_RANGE:
        case grpc::StatusCode::ALREADY_EXISTS:
            return Ydb::StatusIds::BAD_REQUEST;
        case grpc::StatusCode::NOT_FOUND:
            return Ydb::StatusIds::NOT_FOUND;
        case grpc::StatusCode::UNIMPLEMENTED:
            return Ydb::StatusIds::UNSUPPORTED;
        case grpc::StatusCode::DEADLINE_EXCEEDED:
            return Ydb::StatusIds::TIMEOUT;
        case grpc::StatusCode::RESOURCE_EXHAUSTED:
            return Ydb::StatusIds::OVERLOADED;
        case grpc::StatusCode::CANCELLED:
            return Ydb::StatusIds::CANCELLED;
        case grpc::StatusCode::INTERNAL:
        case grpc::StatusCode::DATA_LOSS:
            return Ydb::StatusIds::INTERNAL_ERROR;
        default: // UNAVAILABLE, UNKNOWN, ABORTED and anything new: a transport-level problem
            return Ydb::StatusIds::UNAVAILABLE;
    }
}

} // namespace NKikimr::NIamDelegation
