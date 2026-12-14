#pragma once

#include <ydb/library/actors/core/actorid.h>

namespace NKikimr::NWorkloadManager {

inline NActors::TActorId MakeServiceId(ui32 nodeId) {
    static constexpr TStringBuf name = "kqp_workld";
    return NActors::TActorId(nodeId, name);
}

}   // namespace NKikimr::NWorkloadManager
