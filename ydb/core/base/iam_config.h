#pragma once

namespace NKikimrConfig {
    class TIamConfig;
}

namespace NKikimrReplication {
    class TReplicationDefaults;
}

namespace NKikimr::NIamDelegation {

bool ApplyIamServiceControlDefaults(
    const NKikimrReplication::TReplicationDefaults& defaults, NKikimrConfig::TIamConfig& config);

}
