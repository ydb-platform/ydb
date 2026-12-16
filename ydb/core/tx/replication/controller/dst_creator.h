#pragma once

#include "replication.h"
#include "required.h"

#include <util/generic/hash_set.h>

#include <optional>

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

struct TDstCreatorSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<TActorId> Proxy;
    TRequired<TString> Database;
    TRequired<TPathId> PathId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ETargetKind> Kind;
    TRequired<TString> SrcPath;
    TRequired<TString> DstPath;
    EReplicationMode Mode = EReplicationMode::ReadOnly;
    EConsistencyLevel Consistency = EConsistencyLevel::Row;
    bool InitialScan = true;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    bool Switchover = false;
    TString StreamName;
    TString StreamPath;
    bool StrictOwnership = false;
    bool ProbeOnly = false; // report only whether the destination is ours
    std::optional<THashSet<TString>> IndexTargets; // src paths of the table's index targets relative to it; unset skips the check
};

struct TDstTopicCreatorSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<TActorId> Proxy;
    TRequired<TString> Database;
    TRequired<TPathId> PathId;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TString> SrcPath;
    TRequired<TString> DstPath;
    bool Switchover = false;
};

IActor* CreateDstCreator(TReplication* replication, ui64 targetId, const TActorContext& ctx, bool probeOnly = false);
<<<<<<< HEAD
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
=======
IActor* CreateDstCreator(TDstCreatorSettings settings);
IActor* CreateDstTopicCreator(TDstTopicCreatorSettings settings, TTopicMirrorSettings&& topicMirror);
>>>>>>> 63cddd8cc40 (refactor: checked settings for replication actors and kind hooks on ITarget (#63085))

}
