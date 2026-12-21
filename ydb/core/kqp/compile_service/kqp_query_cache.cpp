// The query cache on TKqpCache (ydb/core/kqp/common/compile_cache), selected by EnableCompileCacheV2.
// TKqpQueryCacheV1 in kqp_compile_service.cpp is the fallback until the rollout is over.

#include "kqp_compile_service.h"

#include <ydb/core/kqp/common/compile_cache/kqp_cache.h>

#include <atomic>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/memory/blob.h>
#include <util/system/spinlock.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPILE_SERVICE

namespace NKikimr::NKqp {

namespace {

// TODO(anely-d): make the per-node graph budget configurable.
constexpr ui64 PreCboGraphBudget = 64_MB;

// Mutable only under the cache lock.
struct TQueryCacheEntryV2 {
    TQueryCacheRecord Record;
    // Successful client plan deliveries over the lifetime of this UID.
    ui64 AccessCount = 0;
    TString ReplayMessage;
    TInstant LastReplayTime = TInstant::Zero();
    ui64 BodyBytes = 0;
    // The index borrows this UID. Its storage survives moves and in-place Record replacement.
    TBlob Uid = {};

    ui64 Size() const { return BodyBytes + ReplayMessage.size(); }
    ui64 PreCboGraphBytes() const { return Record.GetSource() ? BodyBytes : 0; }
};

using TQueryCacheKey = std::variant<TStringBuf, TGenericPlanKey>;
using TCacheEntry = std::variant<TQueryCacheEntryV2, TGenericPlanPtr>;

class TKqpQueryCacheV2 final
    : public TKqpQueryCache
    , private TKqpCache<TKqpQueryCacheV2, TQueryCacheKey, TCacheEntry>
{
    using TBase = TKqpCache<TKqpQueryCacheV2, TQueryCacheKey, TCacheEntry>;
    using TEvicted = TBase::TEvicted;
    using TDropped = TBase::TDropped;
    friend TBase;

public:
    // At zero capacity only an explicit PREPARE can occupy the single UID slot.
    TKqpQueryCacheV2(size_t maxEntries, TDuration ttl, TIntrusivePtr<TKqpCounters> counters)
        : TBase(Max<size_t>(maxEntries, 1), ttl)
        , Enabled(maxEntries != 0)
        , Counters(std::move(counters))
    {}

    bool SupportsPreCboCache() const override { return Enabled; }

    size_t Configure(size_t maxEntries, TDuration ttl) override {
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        const size_t evicted = SetLimitsLocked(Max<size_t>(maxEntries, 1), ttl, dropped);
        Enabled = maxEntries != 0;
        if (!Enabled) {
            // At zero capacity text lookups miss; prepared UIDs stay reachable.
            QueryIndex.clear();
        }
        return evicted;
    }
    bool CountsAccesses() const override { return true; }

    TQueryCachePublication Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write) override {
        Y_ENSURE(result->Query);
        YQL_ENSURE(result->PreparedQuery);
        const auto accepts = [&](const TQueryCacheEntryV2& entry) { return write.Accepts(entry.Record); };
        if (!write.Content) {
            Y_ENSURE(!write.ExpectedEntries.empty(), "Keeping a record needs the record to keep");
            return CountDeliveries(result->Uid, write.Deliveries, accepts);
        }
        const auto& content = *write.Content;
        if (const auto* graph = std::get_if<TCacheGraph>(&content)) {
            Y_ENSURE(graph->Graph);
            // The optimizer returned the graph it resumed from: keep the published metadata and token.
            auto kept = CountDeliveries(result->Uid, write.Deliveries, [&](const TQueryCacheEntryV2& entry) {
                const auto* previous = entry.Record.GetSource();
                return previous && previous->PreCboGraph == graph->Graph && previous->Info->Query == *result->Query
                    && accepts(entry);
            });
            if (kept.Outcome == ECachePublication::Kept) {
                kept.Outcome = ECachePublication::Unchanged;
                return kept;
            }
        }
        const bool canInsert = write.ExpectedEntries.empty() && write.OnMiss != ECacheMissPolicy::Skip
            && (Enabled || write.OnMiss == ECacheMissPolicy::InsertPrepared);
        const auto missed = write.ExpectedEntries.empty() && write.OnMiss == ECacheMissPolicy::Insert && !Enabled
            ? ECachePublication::Disabled : ECachePublication::Missing;
        // A replace-only miss needs neither graph metadata nor a traversal of the physical plan.
        if (!canInsert && !write.Republish && !LookupByUid(result->Uid, false)) {
            return {.Outcome = missed};
        }
        // Built before locking; the republished and the alias entries may go unused.
        auto fresh = MakeEntry(result, content, write.Deliveries.Count);
        std::optional<TQueryCacheEntryV2> republished;
        if (write.Republish) {
            republished = MakeEntry(write.Republish, content, write.Deliveries.Count);
        }
        std::optional<TQueryCacheEntryV2> alias;
        if (write.TypedAlias) {
            alias = MakeEntry(write.TypedAlias, TCachePlan{}, 0);
        }
        const TInstant now = Now();

        TQueryCacheRecord rejected;
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindEntryLocked(result->Uid, accepts, now, dropped);
        if (!entry && republished && !write.ExpectedEntries.empty() && !FindByQueryImpl(*result->Query, false, now, dropped)) {
            auto [stored, evicted] = InsertNewLocked(write.Republish, std::move(*republished), false, now, dropped);
            AccountLocked(*stored, write.Republish, rejected);
            return {.Record = stored->Record, .Outcome = ECachePublication::Republished, .Evicted = evicted};
        }
        if (entry && !accepts(*entry)) {
            return {.Record = entry->Record, .Outcome = ECachePublication::Conflict};
        }
        if (!entry && !canInsert) {
            return {.Outcome = missed};
        }
        const bool inserted = !entry;
        size_t evicted = 0;
        if (entry && entry->Record.GetQuery() == *result->Query) {
            SubtractEntry(*entry);
            entry->AccessCount += write.Deliveries.Count;
            std::swap(entry->Record, fresh.Record);
            entry->BodyBytes = fresh.BodyBytes;
        } else {
            const bool pgModeChanged = entry && entry->Record.GetQuery().DisablePgCompatibility() != result->Query->DisablePgCompatibility();
            if (entry) {
                fresh.AccessCount += entry->AccessCount;
                fresh.ReplayMessage = entry->ReplayMessage;
                fresh.LastReplayTime = entry->LastReplayTime;
            }
            std::tie(entry, evicted) = InsertNewLocked(result, std::move(fresh), pgModeChanged, now, dropped);
        }
        AccountLocked(*entry, result, rejected);
        TQueryCachePublication published{
            .Record = entry->Record,
            .Outcome = inserted ? ECachePublication::Inserted : ECachePublication::Replaced,
            .Evicted = evicted,
        };

        // The alias never evicts the plan it aliases: the plan is the newest record, so a capacity of two
        // keeps both.
        if (inserted && alias && Enabled && CapacityLocked() > 1) {
            if (const TString* aliasUid = QueryIndex.FindPtr(*write.TypedAlias->Query)) {
                FindByUidImpl(TString(*aliasUid), /*promote=*/true, now, dropped);
            } else {
                auto [stored, aliasEvicted] = InsertNewLocked(write.TypedAlias, std::move(*alias), false, now, dropped);
                AccountLocked(*stored, write.TypedAlias, rejected);
                published.Evicted += aliasEvicted;
            }
        }
        return published;
    }

    void MarkWarmupInsert(const TString& uid) override {
        if (AtomicGet(WarmupWindowClosedAtomic)) {
            return;
        }
        TGuard<TAdaptiveLock> guard(Lock);
        MarkWarmupInsertLocked(uid);
    }

    void AttachReplayMessage(const TString uid, TString replayMessage) override {
        const TInstant now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);

        if (auto* entry = FindByUidImpl(uid, false, now, dropped)) {
            CacheBytes = CacheBytes - entry->ReplayMessage.size() + replayMessage.size();
            if (Counters) {
                *Counters->CompileQueryCacheBytes = CacheBytes;
            }
            entry->ReplayMessage = std::move(replayMessage);
            entry->LastReplayTime = now;
        }
    }

    TString ReplayMessageByUid(const TString uid, TDuration timeout) override {
        const TInstant now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);

        if (auto* entry = FindByUidImpl(uid, false, now, dropped)) {
            if (entry->LastReplayTime + timeout < now) {
                entry->LastReplayTime = now;
                return entry->ReplayMessage;
            }
        }
        return "";
    }

    TQueryCacheRecord LookupByUid(const TString& uid, bool promote) override {
        const TInstant now = NowFor(promote);
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindByUidImpl(uid, promote, now, dropped);
        return entry ? entry->Record : TQueryCacheRecord{};
    }

    TQueryCacheRecord LookupByQuery(const TKqpQueryId& query, bool promote) override {
        const TInstant now = NowFor(promote);
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindByQueryImpl(query, promote, now, dropped);
        return entry ? entry->Record : TQueryCacheRecord{};
    }

    TQueryCacheRead Lookup(const TQueryCacheLookupKey& key, const TQueryCacheReadOptions& options) override {
        const auto now = NowFor(options.Promote);
        const bool countAccess = options.Warmup != EWarmupAttributionMode::Warmup;
        TQueryCacheRead read{};
        {
            TDropped dropped;
            TGuard<TAdaptiveLock> guard(Lock);
            // A hit the filter rejects is neither promoted nor counted: find without promoting first.
            auto* entry = key.Uid ? FindByUidImpl(*key.Uid, false, now, dropped, key.DisablePgCompatibility)
                                  : FindByQueryImpl(*key.Query, false, now, dropped);
            read = {entry ? entry->Record : TQueryCacheRecord{}, SizeLocked(), CacheBytes};
            if (entry && !options.HasExpensiveFilter) {
                if (!options.Accept(read.Record)) {
                    read.Record = {};
                    return read;
                }
                AcceptHitLocked(*entry, options.Promote, countAccess, now, dropped);
            }
        }
        if (read.Record && options.HasExpensiveFilter) {
            // Validate session-local names outside the shared lock. Promote and count only the same publication.
            if (!options.Accept(read.Record)) {
                read.Record = {};
                return read;
            }
            if (auto plan = read.Record.GetPlan()) {
                TDropped dropped;
                TGuard<TAdaptiveLock> guard(Lock);
                auto* entry = FindByUidImpl(plan->Uid, false, now, dropped);
                if (entry && entry->Record.GetPlan() == plan) {
                    AcceptHitLocked(*entry, options.Promote, countAccess, now, dropped);
                }
            }
        }
        auto plan = read.Record.GetPlan();
        if (plan || !read.Record) {
            read.CountWarmup = ObserveWarmupLookup(options.Warmup, plan);
        }
        return read;
    }

    void ReportLookup(const TKqpDbCountersPtr& dbCounters, bool hit) const override {
        if (Counters) {
            Counters->ReportQueryCacheHit(dbCounters, hit);
        }
    }

    bool EraseIfCurrent(const TString& uid, const TQueryCacheEntryToken& expected) override {
        const TInstant now = NowFor(false);
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindByUidImpl(uid, false, now, dropped);
        if (!entry) {
            return false;
        }
        return entry->Record.Matches(expected) && EraseLocked(uid, dropped);
    }

    bool EraseByUid(const TString& uid) override {
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        return EraseLocked(uid, dropped);
    }

    size_t Size() const override {
        return TBase::Size();
    }

    ui64 Bytes() const override {
        TGuard<TAdaptiveLock> guard(Lock);
        return CacheBytes;
    }

    TVector<TQueryCacheView::TEntry> ListEntries() const override {
        TGuard<TAdaptiveLock> guard(Lock);
        TVector<TQueryCacheView::TEntry> out;
        out.reserve(SizeLocked());
        ForEachLocked([&](const TString&, const TQueryCacheEntryV2& entry, TInstant touchedAt) {
            if (auto* source = entry.Record.GetSource()) {
                out.push_back({source->Info, touchedAt, entry.AccessCount});
            } else {
                out.push_back({entry->Record.GetPlan(), touchedAt, entry->AccessCount});
            }
        });
        return out;
    }

    size_t EraseExpiredQueries() override {
        const auto expired = TBase::EraseExpired();
        if (Counters && expired) {
            Counters->CompileQueryCacheEvicted->Add(expired);
        }
        return expired;
    }

    void Clear() override {
        decltype(QueryIndex) retiredQueries;
        decltype(WarmupPendingHitUids) retiredWarmupUids;
        ClearWith([&] {
            QueryIndex.swap(retiredQueries);
            WarmupPendingHitUids.swap(retiredWarmupUids);
            CacheBytes = 0;
            PreCboGraphBytes = 0;
            PreCboGraphs = 0;
            UpdateCounters();
            WarmupWindowStart.reset();
            AtomicSet(WarmupWindowClosedAtomic, 0);
            AtomicSet(WarmupHasPendingAtomic, 0);
        });
    }

private:
    static TInstant Now() {
        return TAppData::TimeProvider->Now();
    }

    // An accepted plan hit refreshes the TTL and the LRU position on request and counts the delivery.
    void AcceptHitLocked(TQueryCacheEntryV2& entry, bool promote, bool countAccess, TInstant now, TDropped& dropped) {
        const auto plan = entry.Record.GetPlan();
        if (!plan) {
            return;
        }
        if (promote) {
            FindEntryLocked(plan->Uid, true, now, dropped);
        }
        if (countAccess) {
            ++entry.AccessCount;
        }
    }

    // Stores a new record under the UID of the result; returns it and the records the capacity evicted.
    std::pair<TQueryCacheEntryV2*, size_t> InsertNewLocked(const TKqpCompileResult::TConstPtr& result,
        TQueryCacheEntryV2 fresh, bool pgModeChanged, TInstant now, TDropped& dropped)
    {
        // Drop hooks remove the old text mapping and return the bytes of all retired entries.
        auto stored = InsertLocked(result->Uid, std::move(fresh), now, dropped);
        if (Enabled) {
            if (pgModeChanged) {
                QueryIndex.try_emplace(*result->Query, result->Uid);
            } else {
                // Older prepared UIDs retain their own LRU lifetime.
                QueryIndex[*result->Query] = result->Uid;
            }
        }
        return {&stored.Value, stored.Evicted};
    }

    // Counts a stored record in the totals; a graph over the budget gives way to the plan, released after
    // unlocking through `rejected`.
    void AccountLocked(TQueryCacheEntryV2& entry, const TKqpCompileResult::TConstPtr& result, TQueryCacheRecord& rejected) {
        if (entry.PreCboGraphBytes() > PreCboGraphBudget - PreCboGraphBytes) {
            rejected = std::move(entry.Record);
            entry.Record = result;
            entry.BodyBytes = result->PreparedQuery->ByteSize();
        }
        CacheBytes += entry.Size();
        PreCboGraphBytes += entry.PreCboGraphBytes();
    }

    // Adds the deliveries to the record of the UID if it matches (Kept); a TTL refresh also promotes it.
    // Otherwise reports Missing, or Conflict with the record the UID holds.
    template <typename TMatches>
    TQueryCachePublication CountDeliveries(const TString& uid, TPlanDeliveries deliveries, TMatches matches) {
        const TInstant now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindEntryLocked(uid, [&](const TQueryCacheEntryV2& entry) {
            return deliveries.RefreshTtl && matches(entry);
        }, now, dropped);
        if (!entry) {
            return {};
        }
        if (!matches(*entry)) {
            return {.Record = entry->Record, .Outcome = ECachePublication::Conflict};
        }
        entry->AccessCount += deliveries.Count;
        return {.Record = entry->Record, .Outcome = ECachePublication::Kept};
    }

    void OnDropped(const TEvicted& evicted) {
        const auto& entry = evicted.Value;
        CacheBytes -= entry.Size();
        if (entry.Record.GetPreCboEntry()) {
            PreCboGraphBytes -= entry.BodyBytes;
            --PreCboGraphs;
        }
    }

    void OnDropped(const TEvicted& evicted) {
        if (const auto* plan = std::get_if<TGenericPlanPtr>(&evicted.Value)) {
            CacheBytes -= (*plan)->ByteSize();
            UpdateCounters();
            return;
        }
        const auto& entry = std::get<TQueryCacheEntryV2>(evicted.Value);
        SubtractEntry(entry);
        UpdateCounters();

        // Only if the text still maps to this uid: a late drop of a replaced entry must not take
        // the live mapping with it.
        auto it = QueryIndex.find(entry.Record.GetQuery());
        if (it != QueryIndex.end() && it->second == std::get<TStringBuf>(evicted.Key)) {
            QueryIndex.erase(it);
        }
    }

    // Builds an entry without the lock: the plan size is the expensive part.
    static TQueryCacheEntryV2 MakeEntry(const TKqpCompileResult::TConstPtr& compileResult,
        const TCacheContent& content, ui64 accesses) {
        if (std::holds_alternative<TCachePlan>(content)) {
            return TQueryCacheEntryV2{
                .Record = compileResult,
                .AccessCount = accesses,
                .BodyBytes = compileResult->PreparedQuery->ByteSize(),
            };
        }
        const auto* graph = std::get_if<TCacheGraph>(&content);
        Y_ENSURE(graph || std::holds_alternative<TCacheQuery>(content));
        auto info = std::make_shared<TQuerySourceInfo>(compileResult->Uid, *compileResult->Query,
            compileResult->CompiledAt, compileResult->CompilationDuration, compileResult->Issues, compileResult->CompileMeta);
        for (const auto& table : compileResult->PreparedQuery->GetQueryTables()) {
            info->TablePaths.push_back(table.Path);
        }
        return TQueryCacheEntryV2{
            .Record = TQuerySource{std::move(info), graph ? graph->Graph : nullptr},
            .AccessCount = accesses,
            .BodyBytes = graph ? graph->Graph->ByteSize() : 0,
        };
    }

    template <typename TShouldPromote>
    TQueryCacheEntryV2* FindQueryLocked(const TString& uid, TShouldPromote promote, TInstant now, TDropped& dropped) {
        auto* entry = FindEntryLocked(uid, [&](const TCacheEntry& value) {
            return promote(std::get<TQueryCacheEntryV2>(value));
        }, now, dropped);
        return entry ? &std::get<TQueryCacheEntryV2>(*entry) : nullptr;
    }

    TQueryCacheEntryV2* FindByUidImpl(const TString& uid, bool promote, TInstant now, TDropped& dropped, std::optional<bool> mode = {}) {
        // A graph lookup only starts a compilation. Refresh its TTL on successful delivery.
        auto* entry = FindEntryLocked(uid, [promote, mode](const TQueryCacheEntryV2& entry) {
            return promote && !entry.Record.GetSource() && (!mode || entry.Record.GetQuery().DisablePgCompatibility() == *mode);
        }, now, dropped);
        return entry && (!mode || entry->Record.GetQuery().DisablePgCompatibility() == *mode) ? entry : nullptr;
    }

    TQueryCacheEntryV2* FindByQueryImpl(const TKqpQueryId& query, bool promote, TInstant now, TDropped& dropped) {
        const TString* uid = QueryIndex.FindPtr(query);
        // The copy is required: a lazy expiry of the entry forgets this very mapping.
        return uid ? FindByUidImpl(TString(*uid), promote, now, dropped) : nullptr;
    }

    bool ObserveWarmupLookup(EWarmupAttributionMode mode, const TKqpCompileResult::TConstPtr& plan) {
        if (mode == EWarmupAttributionMode::Warmup && plan) {
            MarkWarmupInsert(plan->Uid);
        }
        if (mode != EWarmupAttributionMode::Client || AtomicGet(WarmupWindowClosedAtomic) || !AtomicGet(WarmupHasPendingAtomic)) {
            return false;
        }
        const auto now = Now();
        TGuard<TAdaptiveLock> guard(Lock);
        return RefreshWarmupWindowLocked(now) && (!plan || WarmupPendingHitUids.erase(plan->Uid));
    }

    void MarkWarmupInsertLocked(const TString& uid) {
        if (AtomicGet(WarmupWindowClosedAtomic)) {
            return;
        }
        WarmupPendingHitUids.insert(uid);
        AtomicSet(WarmupHasPendingAtomic, 1);
    }

    // Opens the window on the first access with something pending; closes it for good once it has
    // lasted WarmupObservationWindow. Returns whether the window is open.
    bool RefreshWarmupWindowLocked(TInstant now) {
        if (AtomicGet(WarmupWindowClosedAtomic)) {
            return false;
        }
        if (!WarmupWindowStart) {
            if (WarmupPendingHitUids.empty()) {
                return false;
            }
            WarmupWindowStart = now;
            return true;
        }
        if (now - *WarmupWindowStart >= WarmupObservationWindow) {
            AtomicSet(WarmupWindowClosedAtomic, 1);
            WarmupPendingHitUids.clear();
            return false;
        }
        return true;
    }

    ui64 CacheBytes = 0;
    ui64 PreCboGraphBytes = 0;
    // Read without the lock by Publish and SupportsPreCboCache.
    std::atomic<bool> Enabled;
    // One UID for text lookup. Other prepared UIDs remain addressable directly.
    THashMap<TKqpQueryId, TString> QueryIndex;

    // Warmup window: guarded by Lock, except the two atomics, which are written under Lock and
    // read without it.
    THashSet<TString> WarmupPendingHitUids;
    std::optional<TInstant> WarmupWindowStart;
    TAtomic WarmupWindowClosedAtomic = 0;
    TAtomic WarmupHasPendingAtomic = 0;
};

} // anonymous namespace

TKqpQueryCachePtr CreateKqpQueryCache(bool compileCacheV2, size_t size, TDuration ttl, TIntrusivePtr<TKqpCounters> counters) {
    if (counters) {
        *counters->CompileQueryCacheVersion = compileCacheV2 ? 2 : 1;
        *counters->PreCboGraphBudgetBytes = compileCacheV2 ? PreCboGraphBudget : 0;
    }
    if (compileCacheV2) {
        return MakeIntrusive<TKqpQueryCacheV2>(size, ttl, std::move(counters));
    }
    return MakeIntrusive<TKqpQueryCacheV1>(size, ttl);
}

} // namespace NKikimr::NKqp
