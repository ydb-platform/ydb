#pragma once

#include <ydb/core/kqp/common/compile_cache/kqp_cache.h>
#include <ydb/core/kqp/common/simple/generic_plan.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/hash.h>

#include <memory>
#include <utility>

namespace NKikimr::NKqp {

struct TGenericPlanSize {
    size_t operator()(const TGenericPlanPtr& plan) const { return plan->ByteSize(); }
};

class TGenericPlanCache final
    : private TKqpCache<TGenericPlanCache, TGenericPlanKey, TGenericPlanPtr, TGenericPlanSize>
{
    using TBase = TKqpCache<TGenericPlanCache, TGenericPlanKey, TGenericPlanPtr, TGenericPlanSize>;
    friend TBase;

    struct TPending {
        TGenericPlanKey Key;
        TVector<TGenericPlanTableStats> Sizes;
        NThreading::TPromise<TGenericPlanPtr> Result;
    };

public:
    TGenericPlanCache(size_t maxBytes, TDuration ttl, const ::NMonitoring::TDynamicCounterPtr& counters);

    // One compilation can own a reservation, or wait for another owner. A retry
    // releases the previous reservation before looking up a different size class.
    class TBuild {
    public:
        explicit TBuild(std::shared_ptr<TGenericPlanCache> cache)
            : Cache(std::move(cache))
        {}

        TBuild(const TBuild&) = delete;
        TBuild& operator=(const TBuild&) = delete;
        ~TBuild() { Finish({}); }

        // An empty future elects this compilation to build the plan.
        TGenericPlanFuture FindOrStart(const TGenericPlanKey& key, const TVector<TGenericPlanTableStats>& sizes);
        void Finish(TGenericPlanPtr plan);

        bool BelongsTo(const std::shared_ptr<TGenericPlanCache>& cache) const { return Cache == cache; }

    private:
        const std::shared_ptr<TGenericPlanCache> Cache;
        std::shared_ptr<TPending> Reservation;
    };

    using TBase::Clear;
    using TBase::Size;
    using TBase::TotalWeight;

    void Publish(const TGenericPlanPtr& plan);
    void EraseIfCurrent(const TGenericPlan& candidate);
    void EraseExpired();

private:
    static TInstant Now();
    void OnDropped(const TEvicted& evicted);
    void OnCleared();

    const size_t MaxBytes;
    const ::NMonitoring::TDynamicCounters::TCounterPtr Bytes;
    const ::NMonitoring::TDynamicCounters::TCounterPtr Entries;
    const ::NMonitoring::TDynamicCounters::TCounterPtr Evictions;

    // Config generation is part of the key. Clear retires resident plans only.
    THashMap<TGenericPlanKey, TVector<std::shared_ptr<TPending>>> Pending;
};

} // namespace NKikimr::NKqp
