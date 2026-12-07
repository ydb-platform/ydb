#pragma once

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/replication.pb.h>

namespace NKikimr::NIamDelegation {

inline void ApplyIamServiceControlDefaults(NKikimrConfig::TIamConfig& config,
        const NKikimrReplication::TReplicationDefaults::TIamServiceControl& shared) {
    if (config.GetTokenServiceEndpoint().empty() && shared.HasEndpoint()) {
        config.SetTokenServiceEndpoint(shared.GetEndpoint());
    }
    if (config.GetServiceId().empty() && shared.HasServiceId()) {
        config.SetServiceId(shared.GetServiceId());
    }
    if (config.GetMicroserviceId().empty() && shared.HasMicroserviceId()) {
        config.SetMicroserviceId(shared.GetMicroserviceId());
    }
    if (config.GetResourceType().empty() && shared.HasResourceType()) {
        config.SetResourceType(shared.GetResourceType());
    }
}

} // namespace NKikimr::NIamDelegation
