#pragma once

#include "replication.h"

namespace NKikimr::NReplication::NController {

IActor* CreateDstRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx);
struct TDstRemoverSettings {
    TActorId Parent;
    ui64 SchemeShardId = 0;
    TActorId Proxy;
    ui64 ReplicationId = 0;
    ui64 TargetId = 0;
    TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    TPathId DstPathId;
    TPathId ReplicationPathId;
};

IActor* CreateDstRemover(TDstRemoverSettings settings);

}
