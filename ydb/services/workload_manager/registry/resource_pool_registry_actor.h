#pragma once

#include <ydb/library/actors/core/actor.h>
#include <ydb/services/workload_manager/common/service_id.h>

namespace NKikimr::NWorkloadManager {

NActors::IActor* CreateResourcePoolRegistryActor();

}   // namespace NKikimr::NWorkloadManager
