#pragma once

namespace NKikimrProto {
    class TIamDelegationConfig;
}

namespace NKikimrReplication {
    class TReplicationDefaults;
}

namespace NKikimr::NIamDelegation {

// Temporary fallback for existing replication configurations.
void FillMissingIamDelegationSettingsFromReplication(
    const NKikimrReplication::TReplicationDefaults& defaults, NKikimrProto::TIamDelegationConfig& config);

}
