#pragma once

#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>
#include <google/rpc/status.pb.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NIamDelegation {

enum class EDelegationFailureReason {
    WrongCloud,
    ServiceNotEnabled,
    CloudNotFound,
    ServiceAccountNotFound,
    SubjectNotDelegatable,
    AuthenticationFailed,
    PermissionDenied,
    SystemFolderNotFound,
    AgentServiceAccountNotFound,
    ResourceContainerSettingsNotFound,
    BadSubjectType,
    ServiceNotFound,
    BadResourceType,
};

bool IsRetryableGrpcStatus(const NYdbGrpc::TGrpcStatus& status);
bool IsDelegationReferenceNotFound(const NYdbGrpc::TGrpcStatus& status);
bool IsDelegationReferenceNotFound(const google::rpc::Status& status);

TStringBuf HintForIamFailureType(TStringBuf type);

TString ExplainIamFailure(const google::rpc::Status& status, TStringBuf method = {});

TString ExplainIamFailure(const NYdbGrpc::TGrpcStatus& status, TStringBuf method = {});

TVector<EDelegationFailureReason> ExtractIamFailureReasons(const google::rpc::Status& status);
TVector<EDelegationFailureReason> ExtractIamFailureReasons(const NYdbGrpc::TGrpcStatus& status);

enum class EIamServiceHealth {
    Healthy,
    Unavailable,
    CredentialsRejected,
};
EIamServiceHealth IamServiceHealth(const NYdbGrpc::TGrpcStatus& status);

enum class EDelegationAction {
    Setup,
    Revoke,
};
bool IsDefiniteActionRefusal(const NYdbGrpc::TGrpcStatus& status, EDelegationAction action);
Ydb::StatusIds::StatusCode MapGrpcStatus(int code);

}
