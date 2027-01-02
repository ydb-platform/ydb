#pragma once

#include "private_events.h"

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NYdb::inline Dev::NTopic {
    class TTopicDescription;
}

namespace NKikimr::NReplication::NController {

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config, const TPathId& cdcOwner = {}, ui64 discoveryRevision = 0);

// Retry discovery while a user changefeed is still scanning.
bool CollectChangefeeds(TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry& table,
    const NYdb::NTable::TTableDescription& description, bool fromBackup = false);

// The table target and its index targets, as discovery adds them.
TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ExpandTableTargets(const TString& srcPath,
    const TString& dstPath, const NYdb::NTable::TTableDescription& desc);

// An index that would get a target of its own but is still being built at the source; empty if none.
TString FindBuildingIndex(const NYdb::NTable::TTableDescription& desc);

// Why a source topic cannot be replicated; empty if it can. The CDC-topic check needs its parent and stays in discovery.
TString CheckTopic(bool rowConsistency, const NYdb::NTopic::TTopicDescription& description);

TString CheckTopicConsumer(const NYdb::NTopic::TTopicDescription& description, const TString& consumerName);

}
