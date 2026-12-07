#include "settings.h"

#include <ydb/core/base/iam_config.h>

#include <contrib/libs/grpc/src/core/lib/address_utils/parse_address.h>
#include <util/string/builder.h>
#include <util/system/env.h>

namespace NKikimr::NIamDelegation {

TIamDelegationSettings TIamDelegationSettings::FromConfig(const NKikimrConfig::TIamConfig& iamConfig) {
    TIamDelegationSettings settings;
    settings.Config = iamConfig;
    return settings;
}

TIamDelegationSettings TIamDelegationSettings::FromConfig(const NKikimrConfig::TIamConfig& iamConfig, const NKikimrReplication::TReplicationDefaults& replicationDefaults) {
    auto settings = FromConfig(iamConfig);
    ApplyIamServiceControlDefaults(settings.Config, replicationDefaults.GetIamServiceControl());
    return settings;
}

namespace {

bool CanUsePlaintext(const TString& endpoint) {
    // The gRPC name proxy skips unix: targets, but its address proxy can also
    // remap a resolved Unix socket. The transport must stay local in both stages.
    if (!GetEnv("GRPC_ADDRESS_HTTP_PROXY").empty()) {
        return false;
    }
    const auto uri = grpc_core::URI::Parse(endpoint);
    if (!uri.ok() || uri->scheme() != "unix" || !uri->authority().empty()) {
        return false;
    }
    const auto& path = uri->path();
    grpc_resolved_address address;
    return path.StartsWith('/') && path.size() > 1 && !path.Contains(',') && !path.Contains('\0')
        && grpc_parse_unix(*uri, &address);
}

// The identity of YDB as a cloud service, needed by every IAM call this feature makes. All three identity
// fields are required by IAM: the agent service account a delegation is granted to is named
// yc.<ServiceId>.<MicroserviceId>.<cloud>.agent, and IAM checks that both exist in its service registry.
void CollectMissingIdentity(const TIamDelegationSettings& settings, TStringBuilder& missing) {
    if (settings.Config.GetServiceId().empty()) {
        missing << " ServiceId";
    }
    if (settings.Config.GetMicroserviceId().empty()) {
        missing << " MicroserviceId";
    }
    if (settings.Config.GetResourceType().empty()) {
        missing << " ResourceType";
    }
}

} // namespace

TString TIamDelegationSettings::ValidateForDelegation() const {
    TStringBuilder missing;
    CollectMissingIdentity(*this, missing);
    if (Config.GetSystemTokenName().empty()) {
        missing << " SystemTokenName";
    }
    if (Config.GetServiceControlEndpoint().empty()) {
        missing << " ServiceControlEndpoint";
    }
    if (!missing.empty()) {
        return TStringBuilder() << "Setting up and revoking IAM delegations is not configured, missing IamConfig fields:" << missing;
    }
    if (!Config.GetEnableSsl() && !CanUsePlaintext(Config.GetServiceControlEndpoint())) {
        return "IAM control-plane TLS is required unless ServiceControlEndpoint is a local Unix socket and the gRPC address proxy is disabled";
    }
    return {};
}

} // namespace NKikimr::NIamDelegation
