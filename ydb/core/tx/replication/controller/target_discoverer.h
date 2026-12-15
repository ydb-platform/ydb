#pragma once

#include "private_events.h"

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NKikimr::NReplication::NController {

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config, TPathId cdcOwner = {}, ui64 discoveryRevision = 0);

// Retry discovery while a user changefeed is still scanning.
bool CollectChangefeeds(TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry& table,
    const NYdb::NTable::TTableDescription& description);

// The table target and its index targets, as discovery adds them.
TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ExpandTableTargets(const TString& srcPath,
    const TString& dstPath, const NYdb::NTable::TTableDescription& desc);

}
