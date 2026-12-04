#pragma once

#include <util/generic/string.h>

namespace NKikimrBlobStorage {
class TConfigRequest;
class TConfigResponse;
}

namespace NKikimr::NBsController {

void RedactOperationLogEntry(NKikimrBlobStorage::TConfigRequest& request);
void RedactOperationLogEntry(NKikimrBlobStorage::TConfigResponse& response);
TString RedactAndFormatOperationLogRequest(NKikimrBlobStorage::TConfigRequest& scratchRequest);

template <typename T>
TString SerializeForOperationLog(const T& message) {
    T diagnostic = message;
    RedactOperationLogEntry(diagnostic);
    return diagnostic.SerializeAsString();
}

void AuditLogCommitConfigTransaction(
    const TString& peer,
    const TString& userSID,
    const TString& sanitizedToken,
    const TString& oldMainConfig,
    const TString& oldStorageConfig,
    const TString& newMainConfig,
    const TString& newStorageConfig,
    const TString& reason,
    bool success);

} // namespace NKikimr::NBsController
