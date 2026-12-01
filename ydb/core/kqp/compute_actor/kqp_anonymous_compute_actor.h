#pragma once

#include "kqp_compute_task_queue.h"

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>

namespace NKikimr::NKqp::NComputeActor {

NActors::IActor* CreateKqpAnonymousComputeActor(TKqpComputeTaskQueuePtr queue, TDuration activationBudget);

TKqpComputeTaskQueuePtr StartKqpAnonymousComputeActors(NActors::TActorSystem* actorSystem, ui32 poolId, ui32 count,
    TDuration activationBudget, const ::NMonitoring::TDynamicCounterPtr& counters);

} // namespace NKikimr::NKqp::NComputeActor
