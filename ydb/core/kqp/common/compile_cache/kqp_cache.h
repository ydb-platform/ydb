#pragma once

#include "cache_storage.h"

#include <util/system/spinlock.h>

#include <atomic>

namespace NKikimr::NKqp {

// OnDropped and OnCleared run under Lock. Declare TDropped before the guard so
// destruction of evicted query plans or peephole fragments happens after unlocking.
template <typename TDerived, typename TKey, typename TValue, typename TSizeProvider = TUniformSizeProvider<TValue>>
class TKqpCache {
public:
    using TStorage = TCacheStorage<TKey, TValue, TSizeProvider>;
    using TEvicted = typename TStorage::TEvicted;
    using TDropped = typename TStorage::TDropped;

    TKqpCache(size_t maxSize, TDuration ttl)
        : Storage(maxSize, ttl)
        , TtlEnabled(ttl != TDuration::Zero())
    {}

    TValue Find(const TKey& key, bool promote) {
        const TInstant now = NowFor(promote);
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        const TValue* found = FindEntryLocked(key, promote, now, dropped);
        return found ? *found : TValue();
    }

    size_t Insert(const TKey& key, TValue value) {
        const TInstant now = TDerived::Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        return InsertLocked(key, std::move(value), now, dropped).Evicted;
    }

    size_t EraseExpired() {
        const TInstant now = TDerived::Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        return EraseExpiredLocked(now, dropped);
    }

    void Clear() {
        ClearWith([this] { Self().OnCleared(); });
    }

    // Returns the entries the new capacity evicted.
    size_t SetLimits(size_t maxSize, TDuration ttl) {
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        return SetLimitsLocked(maxSize, ttl, dropped);
    }

    size_t Size() const {
        TGuard<TAdaptiveLock> guard(Lock);
        return Storage.Size();
    }

    size_t TotalWeight() const {
        TGuard<TAdaptiveLock> guard(Lock);
        return Storage.TotalWeight();
    }

protected:
    template <typename F>
    void ClearWith(F&& onCleared) {
        typename TStorage::TRetiredEntries retired;
        TGuard<TAdaptiveLock> guard(Lock);
        Storage.DetachEntries(retired);
        onCleared();
    }

    // Sampled before locking, so it reads no state the lock guards.
    TInstant NowFor(bool promote) const {
        return (promote || TtlEnabled.load(std::memory_order_relaxed)) ? TDerived::Now() : TInstant::Zero();
    }

    template <typename TShouldPromote>
    TValue* FindEntryLocked(const TKey& key, TShouldPromote promote, TInstant now, TDropped& dropped) {
        if (now == TInstant::Zero() && Storage.HasTtl()) {
            now = TDerived::Now();  // a TTL turned on after NowFor
        }
        const size_t before = dropped.size();
        auto* found = Storage.Find(key, promote, now, dropped);
        LazyExpired += Notify(before, dropped);
        return found;
    }

    typename TStorage::TInsertion InsertLocked(const TKey& key, TValue value, TInstant now, TDropped& dropped) {
        const size_t before = dropped.size();
        auto insertion = Storage.Insert(key, std::move(value), now, dropped);
        Notify(before, dropped);
        return insertion;
    }

    bool EraseLocked(const TKey& key, TDropped& dropped) {
        const size_t before = dropped.size();
        Storage.Erase(key, dropped);
        return Notify(before, dropped) != 0;
    }

    // Reports the entries retired on lookup since the previous sweep as well, so the owner's
    // eviction accounting sees every expiry exactly once.
    size_t EraseExpiredLocked(TInstant now, TDropped& dropped) {
        const size_t before = dropped.size();
        Storage.EraseExpired(now, dropped);
        return Notify(before, dropped) + std::exchange(LazyExpired, size_t(0));
    }

    size_t SetLimitsLocked(size_t maxSize, TDuration ttl, TDropped& dropped) {
        const size_t before = dropped.size();
        Storage.SetLimits(maxSize, ttl, dropped);
        TtlEnabled.store(ttl != TDuration::Zero(), std::memory_order_relaxed);
        return Notify(before, dropped);
    }

    size_t SizeLocked() const {
        return Storage.Size();
    }

    template <typename F>
    void ForEachLocked(F&& f) const {
        Storage.ForEach(std::forward<F>(f));
    }

    mutable TAdaptiveLock Lock;

private:
    size_t Notify(size_t from, const TDropped& dropped) {
        for (size_t i = from; i < dropped.size(); ++i) {
            Self().OnDropped(dropped[i]);
        }
        return dropped.size() - from;
    }

    TDerived& Self() {
        return static_cast<TDerived&>(*this);
    }

    TStorage Storage;
    // Mirrors the TTL of Storage for NowFor, which runs without the lock.
    std::atomic<bool> TtlEnabled;
    size_t LazyExpired = 0;   // expired entries retired by lookups, not yet reported by a sweep
};

} // namespace NKikimr::NKqp
