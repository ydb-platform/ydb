#pragma once

#include "replication.h"
#include "required.h"

namespace NKikimr::NReplication::NController {

struct TDstRemoverSettings {
    TRequired<TActorId> Parent;
    TRequired<ui64> SchemeShardId;
    TRequired<TActorId> Proxy;
    TRequired<ui64> ReplicationId;
    TRequired<ui64> TargetId;
    TRequired<TReplication::ETargetKind> Kind;
    TRequired<TPathId> DstPathId;
    TPathId ReplicationPathId;
    bool KeepUnmarked = false;
};

IActor* CreateDstRemover(TReplication* replication, ui64 targetId, const TActorContext& ctx);
IActor* CreateDstRemover(TDstRemoverSettings settings);

}
