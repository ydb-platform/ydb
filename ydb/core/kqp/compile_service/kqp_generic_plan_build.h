#pragma once

#include <ydb/core/kqp/common/simple/generic_plan.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/hash.h>
#include <util/system/spinlock.h>

#include <functional>
#include <memory>
#include <utility>

namespace NKikimr::NKqp {

class TKqpQueryCache;

// A compilation owns its reservation until it publishes a plan or leaves without one.
class TGenericPlanBuild {
public:
    TGenericPlanBuild() = default;
    TGenericPlanBuild(const TGenericPlanBuild&) = delete;
    TGenericPlanBuild& operator=(const TGenericPlanBuild&) = delete;

    ~TGenericPlanBuild() {
        Finish({});
    }

    void Finish(TGenericPlanPtr plan) {
        if (auto notify = std::exchange(OnFinish, {})) {
            notify(std::move(plan));
        }
    }

private:
    friend class TGenericPlanBuildRegistry;
    std::function<void(TGenericPlanPtr)> OnFinish;
};

// A miss and a reservation must be atomic with respect to publication. Each cache
// owns its registry and uses the same lock for both storage and in-flight builds.
class TGenericPlanBuildRegistry {
public:
    TGenericPlanBuildRegistry(TKqpQueryCache& owner, TAdaptiveLock& lock)
        : Owner(owner)
        , Lock(lock)
    {}

    TGenericPlanFuture JoinOrStartLocked(const TGenericPlanKey& key,
        const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build);

private:
    TKqpQueryCache& Owner;
    TAdaptiveLock& Lock;
    struct TPending {
        TVector<TGenericPlanTableStats> Sizes;
        NThreading::TPromise<TGenericPlanPtr> Result;
    };
    // Config generation belongs to the key. Clear retires resident plans, owners finish their own waiters.
    THashMap<TGenericPlanKey, TVector<std::shared_ptr<TPending>>> Pending;
};

} // namespace NKikimr::NKqp
