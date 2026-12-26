#include "kqp_generic_plan_cache.h"

#include <ydb/core/base/appdata.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NKqp {

TGenericPlanCache::TGenericPlanCache(size_t maxBytes, TDuration ttl, const ::NMonitoring::TDynamicCounterPtr& counters)
    : TBase(maxBytes, ttl)
    , MaxBytes(maxBytes)
    , Bytes(counters->GetCounter("Compilation/GenericPlanCache/Bytes"))
    , Entries(counters->GetCounter("Compilation/GenericPlanCache/Entries"))
    , Evictions(counters->GetCounter("Compilation/GenericPlanCache/Evictions", true))
{}

TInstant TGenericPlanCache::Now() {
    return TAppData::TimeProvider->Now();
}

TGenericPlanFuture TGenericPlanCache::TBuild::FindOrStart(const TGenericPlanKey& key,
    const TVector<TGenericPlanTableStats>& sizes)
{
    Finish({});
    if (!Cache->MaxBytes) {
        return {};
    }

    // Lookup and reservation must be atomic with respect to publication.
    const auto now = Now();
    TDropped dropped;
    TGuard<TAdaptiveLock> guard(Cache->Lock);
    TGenericPlanPtr hit;
    Cache->FindEntryLocked(key, [&](const TGenericPlanPtr& plan) {
        if (TGenericPlanTableStats::MayMatch(sizes, plan->Sizes)) {
            hit = plan;
        }
        return bool(hit);
    }, now, dropped);
    if (hit) {
        return NThreading::MakeFuture(std::move(hit));
    }

    auto& builds = Cache->Pending[key];
    for (const auto& pending : builds) {
        if (TGenericPlanTableStats::MayMatch(sizes, pending->Sizes)) {
            return pending->Result.GetFuture();
        }
    }
    Reservation = std::make_shared<TPending>(TPending{key, sizes, NThreading::NewPromise<TGenericPlanPtr>()});
    builds.push_back(Reservation);
    return {};
}

void TGenericPlanCache::TBuild::Finish(TGenericPlanPtr plan) {
    auto pending = std::move(Reservation);
    if (!pending) {
        return;
    }
    {
        TGuard<TAdaptiveLock> guard(Cache->Lock);
        auto it = Cache->Pending.find(pending->Key);
        Erase(it->second, pending);
        if (it->second.empty()) {
            Cache->Pending.erase(it);
        }
    }
    // Subscribers can enter the compiler again.
    pending->Result.SetValue(std::move(plan));
}

void TGenericPlanCache::Publish(const TGenericPlanPtr& plan) {
    const size_t bytes = plan->ByteSize();
    if (!MaxBytes || bytes > MaxBytes) {
        return;
    }
    const auto now = Now();
    TDropped dropped;
    TGuard<TAdaptiveLock> guard(Lock);
    const auto inserted = InsertLocked(plan->Key, plan, now, dropped);
    Bytes->Add(bytes);
    Entries->Inc();
    Evictions->Add(inserted.Evicted);
}

void TGenericPlanCache::EraseIfCurrent(const TGenericPlan& candidate) {
    const auto now = NowFor(false);
    TDropped dropped;
    TGuard<TAdaptiveLock> guard(Lock);
    const auto* entry = FindEntryLocked(candidate.Key, false, now, dropped);
    if (entry && entry->get() == &candidate) {
        EraseLocked(candidate.Key, dropped);
    }
}

void TGenericPlanCache::EraseExpired() {
    Evictions->Add(TBase::EraseExpired());
}

void TGenericPlanCache::OnDropped(const TEvicted& evicted) {
    Bytes->Sub(evicted.Value->ByteSize());
    Entries->Dec();
}

void TGenericPlanCache::OnCleared() {
    *Bytes = 0;
    *Entries = 0;
}

} // namespace NKikimr::NKqp
