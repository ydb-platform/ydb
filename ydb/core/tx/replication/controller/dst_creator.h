#pragma once

#include "replication.h"

namespace NKikimrSchemeOp {
    class TTableReplicationConfig;
}

namespace NKikimr::NReplication::NController {

struct TTopicMirrorSettings;

enum class EReplicationMode {
    ReadOnly,
};

enum class EConsistencyLevel {
    Row,
    Global,
};

void FillReplicationConfig(
    NKikimrSchemeOp::TTableReplicationConfig& out,
    EReplicationMode mode,
    EConsistencyLevel consistency);
bool CheckReplicationConfig(
    const NKikimrSchemeOp::TTableReplicationConfig& in,
    EReplicationMode mode,
    EConsistencyLevel consistency,
    TString& error);

IActor* CreateDstCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool probeOnly = false);
IActor* CreateDstCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
    const TString& database, const TPathId& pathId,
    ui64 rid, ui64 tid, TReplication::ETargetKind kind, const TString& srcPath, const TString& dstPath,
    EReplicationMode mode = EReplicationMode::ReadOnly,
    EConsistencyLevel consistency = EConsistencyLevel::Row, bool initialScan = true,
    TReplication::EState desiredState = TReplication::EState::Ready,
<<<<<<< HEAD
    bool switchover = false);

=======
    bool switchover = false,
    const TString& streamName = {}, const TString& streamPath = {},
    bool strictOwnership = false, bool probeOnly = false); // probeOnly: report only whether the destination is ours
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
IActor* CreateDstTopicCreator(const TActorId& parent, ui64 schemeShardId, const TActorId& proxy,
    const TString& database, const TPathId& pathId,
    ui64 rid, ui64 tid, const TString& srcPath, const TString& dstPath,
    TTopicMirrorSettings&& topicMirror, bool switchover = false);

}
