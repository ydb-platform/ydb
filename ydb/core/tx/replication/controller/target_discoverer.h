#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NKikimr::NReplication::NController {

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config, TPathId cdcOwner = {}, ui64 discoveryRevision = 0);

}
