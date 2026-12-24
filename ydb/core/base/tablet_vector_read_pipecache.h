#pragma once

#include <ydb/library/actors/core/actorid.h>

#include <util/system/yassert.h>

namespace NKikimr {

inline constexpr ui32 VectorReadFollowerPipeCacheCount = 32;

inline NActors::TActorId MakeVectorReadFollowerPipeCacheID(ui32 index) {
    Y_ABORT_UNLESS(index < VectorReadFollowerPipeCacheCount);
    char name[12] = "VecReadPipe";
    name[11] = static_cast<char>(index);
    return NActors::TActorId(0, TStringBuf(name, sizeof(name)));
}

}
