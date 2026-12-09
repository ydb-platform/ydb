#pragma once

namespace NKikimrProto {
    class TIamDelegationConfig;
}

namespace NKikimrReplication {
    class TReplicationDefaults;
}

namespace NKikimr::NIamDelegation {

void ApplyIamServiceControlDefaults(
    const NKikimrReplication::TReplicationDefaults& defaults, NKikimrProto::TIamDelegationConfig& config);

}
