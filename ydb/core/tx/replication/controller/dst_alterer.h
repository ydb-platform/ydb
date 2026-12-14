#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

struct TTopicMirrorSettings;

IActor* CreateDstAlterer(TReplication* replication, ui64 targetId, const TActorContext& ctx);
struct TDstAltererSettings {
    TActorId Parent;
    ui64 SchemeShardId = 0;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    TPathId DstPathId;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    TPathId ReplicationPathId;
};

struct TDstTopicAltererSettings {
    TActorId Parent;
    ui64 SchemeShardId = 0;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TPathId DstPathId;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    bool Switchover = false;
    TPathId ReplicationPathId;
    ui32 PartitionCount = 0;
};

IActor* CreateDstAlterer(TDstAltererSettings settings);
IActor* CreateDstTopicAlterer(TDstTopicAltererSettings settings, TTopicMirrorSettings&& topicMirror);

}
