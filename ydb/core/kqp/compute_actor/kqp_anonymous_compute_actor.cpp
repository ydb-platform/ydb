#include "kqp_anonymous_compute_actor.h"

#include <ydb/library/services/services.pb.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr::NKqp::NComputeActor {

namespace {

using namespace NActors;

class TKqpAnonymousComputeActor : public TActorBootstrapped<TKqpAnonymousComputeActor> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPUTE_ACTOR;
    }

    TKqpAnonymousComputeActor(TKqpComputeTaskQueuePtr queue, TDuration activationBudget)
        : Queue(std::move(queue))
        , ActivationBudget(activationBudget)
    {
    }

    void Bootstrap() {
        Become(&TKqpAnonymousComputeActor::StateWork);
        Drain();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvWakeup::EventType, Drain);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    void Drain() {
        const auto deadline = TMonotonic::Now() + ActivationBudget;
        while (auto run = Queue->Take(SelfId())) {
            run->Execute();
            if (TMonotonic::Now() >= deadline) {
                // not parked: the queue may still have work, let the other actors of the pool run in between
                Send(SelfId(), new TEvents::TEvWakeup());
                return;
            }
        }
        // parked by Take(), Enqueue() sends the wakeup
    }

private:
    const TKqpComputeTaskQueuePtr Queue;
    const TDuration ActivationBudget;
};

} // namespace

IActor* CreateKqpAnonymousComputeActor(TKqpComputeTaskQueuePtr queue, TDuration activationBudget) {
    return new TKqpAnonymousComputeActor(std::move(queue), activationBudget);
}

TKqpComputeTaskQueuePtr StartKqpAnonymousComputeActors(TActorSystem* actorSystem, ui32 poolId, ui32 count,
    TDuration activationBudget, const ::NMonitoring::TDynamicCounterPtr& counters)
{
    Y_ABORT_UNLESS(actorSystem);
    Y_ABORT_UNLESS(count > 0);

    auto queue = std::make_shared<TKqpComputeTaskQueue>(
        [actorSystem](const TActorId& worker) {
            actorSystem->Send(worker, new TEvents::TEvWakeup());
        },
        TKqpComputeTaskQueue::TCounters(counters));

    for (ui32 i = 0; i < count; ++i) {
        actorSystem->Register(CreateKqpAnonymousComputeActor(queue, activationBudget), TMailboxType::HTSwap, poolId);
    }
    return queue;
}

} // namespace NKikimr::NKqp::NComputeActor
