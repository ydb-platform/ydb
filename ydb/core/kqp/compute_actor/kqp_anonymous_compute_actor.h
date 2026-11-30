#pragma once

#include "kqp_compute_task_queue.h"

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>

namespace NKikimr::NKqp::NComputeActor {

// A worker that isn't bound to any task: it takes the next run from the node queue, executes it on its own thread
// and takes the next one, while the queue isn't empty and the activation budget isn't spent. Then it wakes itself
// up again (the queue still has work) or parks in the queue till the next Enqueue().
NActors::IActor* CreateKqpAnonymousComputeActor(TKqpComputeTaskQueuePtr queue, TDuration activationBudget);

// Creates the queue and registers `count` workers in `poolId`, the queue wakes the parked workers through `actorSystem`.
TKqpComputeTaskQueuePtr StartKqpAnonymousComputeActors(NActors::TActorSystem* actorSystem, ui32 poolId, ui32 count,
    TDuration activationBudget, const ::NMonitoring::TDynamicCounterPtr& counters);

} // namespace NKikimr::NKqp::NComputeActor
