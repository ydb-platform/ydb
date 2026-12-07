#pragma once

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/replication.pb.h>

namespace NKikimr::NIamDelegation {

inline bool ApplyIamServiceControlDefaults(NKikimrConfig::TIamConfig& config,
        const NKikimrReplication::TReplicationDefaults::TIamServiceControl& shared) {
    bool changed = false;
    if (config.GetTokenServiceEndpoint().empty() && shared.HasEndpoint()) {
        changed |= !config.HasTokenServiceEndpoint() || !shared.GetEndpoint().empty();
        config.SetTokenServiceEndpoint(shared.GetEndpoint());
    }
    if (config.GetServiceId().empty() && shared.HasServiceId()) {
        changed |= !config.HasServiceId() || !shared.GetServiceId().empty();
        config.SetServiceId(shared.GetServiceId());
    }
    if (config.GetMicroserviceId().empty() && shared.HasMicroserviceId()) {
        changed |= !config.HasMicroserviceId() || !shared.GetMicroserviceId().empty();
        config.SetMicroserviceId(shared.GetMicroserviceId());
    }
    if (config.GetResourceType().empty() && shared.HasResourceType()) {
        changed |= !config.HasResourceType() || !shared.GetResourceType().empty();
        config.SetResourceType(shared.GetResourceType());
    }
    return changed;
}

} // namespace NKikimr::NIamDelegation
