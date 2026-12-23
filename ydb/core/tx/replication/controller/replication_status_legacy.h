#pragma once

#include "replication.h"
#include "replication_status.h"

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NReplication::NController {

struct TLegacyReplicationState {
    TReplication::EState State;
    TReplication::EState DesiredState;
    bool DeferredAlter;

    bool operator==(const TLegacyReplicationState&) const = default;
};

TLegacyReplicationState MakeLegacyState(const TReplicationStatus& status);

TReplicationStatus RestoreStatus(
    const TLegacyReplicationState& legacy,
    const TString& issue,
    const std::optional<TReplicationStatus::TRecord>& saved);

}
