#include "bsc_audit.h"

#include <ydb/core/audit/audit_log.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/util/address_classifier.h>
#include <ydb/library/protobuf_printer/security_printer.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>

#include <google/protobuf/any.pb.h>

namespace NKikimr::NBsController {

static const TString COMPONENT_NAME = "bsc";
static const TString EMPTY_VALUE = "{none}";

void RedactOperationLogEntry(NKikimrBlobStorage::TConfigRequest& request) {
    NKikimrBlobStorage::TStorageConfig storageConfig;
    const bool hasStorageConfig = request.HasStorageConfig() && request.GetStorageConfig().UnpackTo(&storageConfig);
    ClearSensitiveFields(request, /*discardUnknownFields=*/true);
    if (hasStorageConfig) {
        ClearSensitiveFields(storageConfig, /*discardUnknownFields=*/true);
        if (!request.MutableStorageConfig()->PackFrom(storageConfig)) {
            request.ClearStorageConfig();
        }
    }
}

void RedactOperationLogEntry(NKikimrBlobStorage::TConfigResponse& response) {
    ClearSensitiveFields(response, /*discardUnknownFields=*/true);
}

TString RedactAndFormatOperationLogRequest(NKikimrBlobStorage::TConfigRequest& scratchRequest) {
    RedactOperationLogEntry(scratchRequest);
    // Expand the scrubbed storage config to display its generation and fingerprint.
    google::protobuf::TextFormat::Printer printer;
    printer.SetExpandAny(true);
    TString result;
    printer.PrintToString(scratchRequest, &result);
    return result;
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
    bool success)
{
    AUDIT_LOG(
        const auto peerName = NKikimr::NAddressClassifier::ExtractAddress(peer);
        AUDIT_PART("component", COMPONENT_NAME)
        AUDIT_PART("remote_address", (!peerName.empty() ? peerName : EMPTY_VALUE))
        AUDIT_PART("subject", (!userSID.empty() ? userSID : EMPTY_VALUE))
        AUDIT_PART("sanitized_token", (!sanitizedToken.empty() ? sanitizedToken : EMPTY_VALUE))
        AUDIT_PART("status", success ? "SUCCESS" : "ERROR")
        AUDIT_PART("reason", reason, !reason.empty())
        AUDIT_PART("operation", "REPLACE CONFIG")
        const auto oldConfigForAudit = NYaml::ConfigBundleTextForDiagnostics(oldMainConfig, oldStorageConfig);
        const auto newConfigForAudit = NYaml::ConfigBundleTextForDiagnostics(newMainConfig, newStorageConfig);
        AUDIT_PART("old_config", oldConfigForAudit)
        AUDIT_PART("new_config", newConfigForAudit)
    );
}

} // namespace NKikimr::NBsController
