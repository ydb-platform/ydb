#pragma once

#include <ydb/core/kqp/common/warmup/warmup.h>

namespace NKikimr::NKqp {

NActors::IActor* CreateKqpWarmupActor(
    const TKqpWarmupConfig& config,
    const TString& database = {},
    const TString& cluster = {},
    TVector<NActors::TActorId> notifyActorIds = {});

// How many warmup compilations may run at once. A positive configured value is used as is;
// 0 means one per thread of the user pool, where compile actors run (the CPU count if the pool is unknown).
// Call it on an actor system thread.
ui32 ResolveWarmupMaxConcurrentCompilations(ui32 configured);

} // namespace NKikimr::NKqp
