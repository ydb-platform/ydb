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
struct TDstCreatorSettings {
    TActorId Parent;
    ui64 SchemeShardId = 0;
    TActorId Proxy;
    TString Database;
    TPathId PathId;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    TString SrcPath;
    TString DstPath;
    EReplicationMode Mode = EReplicationMode::ReadOnly;
    EConsistencyLevel Consistency = EConsistencyLevel::Row;
    bool InitialScan = true;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    bool Switchover = false;
    TString StreamName;
    TString StreamPath;
    bool StrictOwnership = false;
    bool ProbeOnly = false; // report only whether the destination is ours
};

struct TDstTopicCreatorSettings {
    TActorId Parent;
    ui64 SchemeShardId = 0;
    TActorId Proxy;
    TString Database;
    TPathId PathId;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TString SrcPath;
    TString DstPath;
    bool Switchover = false;
};

IActor* CreateDstCreator(TDstCreatorSettings settings);
IActor* CreateDstTopicCreator(TDstTopicCreatorSettings settings, TTopicMirrorSettings&& topicMirror);

}
