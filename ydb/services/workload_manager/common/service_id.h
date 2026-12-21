#pragma once

#include <ydb/library/actors/core/actorid.h>

namespace NKikimr::NWorkloadManager {

inline NActors::TActorId MakeServiceId(ui32 nodeId) {
    static constexpr TStringBuf name = "kqp_workld";
    return NActors::TActorId(nodeId, name);
}

inline NActors::TActorId MakeResourcePoolRegistryId(ui32 nodeId) {
    return NActors::TActorId(nodeId, "wlm_pools");
}

}   // namespace NKikimr::NWorkloadManager
