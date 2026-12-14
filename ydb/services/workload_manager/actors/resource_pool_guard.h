#pragma once

#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NWorkloadManager {

NActors::TActorId MakeResourcePoolGuardId(ui32 nodeId);
NActors::IActor* CreateResourcePoolGuard();

}   // namespace NKikimr::NWorkloadManager
