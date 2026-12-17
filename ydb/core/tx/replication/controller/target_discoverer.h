#pragma once

#include <ydb/core/base/defs.h>

namespace NKikimrReplication {
    class TReplicationConfig;
}

namespace NKikimr::NReplication::NController {

IActor* CreateTargetDiscoverer(const TActorId& parent, ui64 rid, const TActorId& proxy,
    const NKikimrReplication::TReplicationConfig& config);

<<<<<<< HEAD
=======
// The table target and its index targets, as discovery adds them.
TVector<TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry> ExpandTableTargets(const TString& srcPath,
    const TString& dstPath, const NYdb::NTable::TTableDescription& desc);

// An index that would get a target of its own but is still being built at the source; empty if none.
TString FindBuildingIndex(const NYdb::NTable::TTableDescription& desc);

// Why a source topic cannot be replicated; empty if it can. The CDC-topic check needs its parent and stays in discovery.
TString CheckTopic(bool rowConsistency, const NYdb::NTopic::TTopicDescription& description);

>>>>>>> ce59b8f6af3 (remove check for already splitted topics)
}
