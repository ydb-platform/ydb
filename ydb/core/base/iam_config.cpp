#include "iam_config.h"

#include <ydb/core/protos/auth.pb.h>
#include <ydb/core/protos/replication.pb.h>

namespace NKikimr::NIamDelegation {

void FillMissingIamDelegationSettingsFromReplication(
    const NKikimrReplication::TReplicationDefaults& defaults, NKikimrProto::TIamDelegationConfig& config)
{
    const auto& shared = defaults.GetIamServiceControl();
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

}
