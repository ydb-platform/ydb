#include "kqp_generic_plan_build.h"
#include "kqp_compile_service.h"

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {

TGenericPlanFuture TGenericPlanBuildRegistry::JoinOrStartLocked(const TGenericPlanKey& key,
    const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build)
{
    if (!Owner.SupportsGenericPlans()) {
        return {};
    }
    auto& builds = Pending[key];
    for (const auto& pending : builds) {
        if (TGenericPlanTableStats::MayMatch(sizes, pending->Sizes)) {
            return pending->Result.GetFuture();
        }
    }

    auto pending = std::make_shared<TPending>(TPending{sizes, NThreading::NewPromise<TGenericPlanPtr>()});
    // The intrusive reference keeps the concrete cache and its lock alive until completion.
    build.OnFinish = [this, owner = TKqpQueryCachePtr(&Owner), key, pending](TGenericPlanPtr plan) {
        {
            TGuard<TAdaptiveLock> guard(Lock);
            auto it = Pending.find(key);
            Erase(it->second, pending);
            if (it->second.empty()) {
                Pending.erase(it);
            }
        }
        // Subscribers can enter the compiler again.
        pending->Result.SetValue(std::move(plan));
    };
    builds.push_back(std::move(pending));
    return {};
}

} // namespace NKikimr::NKqp
