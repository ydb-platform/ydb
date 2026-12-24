// The query cache on TKqpCache (ydb/core/kqp/common/compile_cache), selected by EnableCompileCacheV2.
// TKqpQueryCacheV1 in kqp_compile_service.cpp is the fallback until the rollout is over.

#include "kqp_compile_service.h"

#include <ydb/core/kqp/common/compile_cache/kqp_cache.h>
#include <ydb/library/security/util.h>

#include <atomic>
#include <map>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/memory/blob.h>
#include <util/system/spinlock.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPILE_SERVICE

namespace NKikimr::NKqp {

namespace {

// TODO(anely-d): make the per-node graph budget configurable.
constexpr ui64 PreCboGraphBudget = 64_MB;

// A UID keeps the signature of its first publication, including while it stores only text.
// Parameter order is immaterial. Compare serialized MiniKQL types without retaining the plan.
using TParameterSignature = std::map<TString, TString>;

TParameterSignature GetSignature(const TKqpCompileResult& result) {
    TParameterSignature signature;
    for (const auto& param : result.PreparedQuery->GetParameters()) {
        signature.emplace(param.GetName(), param.GetType().SerializeAsString());
    }
    return signature;
}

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
    TParameterSignature Signature = {};

    ui64 Size() const { return BodyBytes + ReplayMessage.size(); }
    ui64 PreCboGraphBytes() const { return Record.GetSource() && Record.GetSource()->PreCboGraph ? BodyBytes : 0; }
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
    bool SupportsGenericPlans() const override { return Enabled; }
    bool CountsAccesses() const override { return true; }

    size_t Configure(size_t maxEntries, TDuration ttl) override {
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        const size_t evicted = SetLimitsLocked(Max<size_t>(maxEntries, 1), ttl, dropped);
        Enabled = maxEntries != 0;
        if (!Enabled) {
            // At zero capacity text lookups miss; prepared UIDs stay reachable.
            QueryIndex.clear();
        }
        if (Counters && evicted) {
            Counters->CompileQueryCacheEvicted->Add(evicted);
        }
        return evicted;
    }

    TQueryCachePublication Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write) override {
        Y_ENSURE(result->Query);
        YQL_ENSURE(result->PreparedQuery);
        auto signature = GetSignature(*result);
        if (const auto* keep = std::get_if<TCacheKeep>(&write)) {
            return CountDeliveries(result->Uid, signature, keep->Deliveries, [&](const TQueryCacheEntryV2& entry) {
                return entry.Record.Matches(keep->Revision);
            });
        }
        const auto* replace = std::get_if<TCacheReplace>(&write);
        const auto* insert = std::get_if<TCacheInsert>(&write);
        const auto accepts = [&](const TQueryCacheEntryV2& entry) {
            return replace && entry.Record.Matches(replace->Revision);
        };
        const auto& value = replace ? replace->Value : insert->Value;
        const auto& content = value.Content;
        // Text-only entries are visible through the compile cache view and warmup.
        if (std::holds_alternative<TCacheQuery>(content) && IsQueryWithSensitiveInfo(result->Query->Text())) {
            if (replace) {
                EraseIfCurrent(result->Uid, replace->Revision);
            }
            return {};
        }
        const auto* graph = std::get_if<TCacheGraph>(&content);
        Y_ENSURE(!graph || graph->Graph);
        if (graph && replace) {
            // The optimizer returned the graph it resumed from: keep the published metadata and revision.
            auto kept = CountDeliveries(result->Uid, signature, value.Deliveries, [&](const TQueryCacheEntryV2& entry) {
                const auto* previous = entry.Record.GetSource();
                return previous && previous->PreCboGraph == graph->Graph && previous->Info->Query == *result->Query
                    && accepts(entry);
            });
            if (kept.Outcome == ECachePublication::Kept) {
                kept.Outcome = ECachePublication::Unchanged;
                return kept;
            }
        }
        const bool canInsert = insert && (Enabled || insert->Prepared);
        const auto missed = insert ? ECachePublication::Disabled : ECachePublication::Missing;
        // A replace-only miss needs neither graph metadata nor a traversal of the physical plan.
        if (!canInsert && !LookupByUid(result->Uid, false)) {
            return {.Outcome = missed};
        }
        auto fresh = MakeEntry(result, content, value.Deliveries.Count);
        fresh.Signature = std::move(signature);
        const TInstant now = Now();

        TQueryCacheRecord rejected;
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindQueryLocked(result->Uid, accepts, now, dropped);
        if (entry && !accepts(*entry)) {
            return {.Record = entry->Record, .Outcome = ECachePublication::Conflict};
        }
        if (!entry && !canInsert) {
            return {.Outcome = missed};
        }
        if (entry && entry->Signature != fresh.Signature) {
            if (IsQueryWithSensitiveInfo(entry->Record.GetQuery().Text())) {
                EraseLocked(result->Uid, dropped);
                return {.Outcome = ECachePublication::Incompatible};
            }
            // Discard the incompatible plan, keeping the original UID, query and signature.
            // A subsequent compilation from text must pass the same check.
            // The new result may also have different metadata. Keep the original query's metadata.
            const auto* source = entry->Record.GetSource();
            auto text = source ? TQueryCacheRecord(TQuerySource{source->Info, nullptr})
                               : MakeEntry(entry->Record.GetPlan(), TCacheQuery{}, 0).Record;
            RemoveTypedKeyLocked(*entry, result->Uid);
            SubtractEntry(*entry);
            rejected = std::move(entry->Record);
            entry->Record = std::move(text);
            entry->Record.Revision = {++LastRevision};
            entry->BodyBytes = 0;
            entry->ReplayMessage.clear();
            entry->LastReplayTime = TInstant::Zero();
            CacheBytes += entry->Size();
            UpdateCounters();
            return {.Record = entry->Record, .Outcome = ECachePublication::Incompatible};
        }
        const bool inserted = !entry;
        size_t evicted = 0;
        if (entry && entry->Record.GetQuery() == *result->Query) {
            RemoveTypedKeyLocked(*entry, result->Uid);
            SubtractEntry(*entry);
            entry->AccessCount += value.Deliveries.Count;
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
        const bool budgetRejected = FinalizePublicationLocked(*entry, result, value.TypedKey, now, dropped, rejected);
        return {
            .Record = entry->Record,
            .Outcome = inserted ? ECachePublication::Inserted : ECachePublication::Replaced,
            .Evicted = evicted,
            .BudgetRejected = budgetRejected,
        };
    }

    bool PublishGenericPlan(const TGenericPlanPtr& plan) override {
        if (!Enabled) {
            return false;
        }
        const auto bytes = plan->ByteSize();
        const auto now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        const auto stored = InsertLocked(plan->Key, plan, now, dropped);
        CacheBytes += bytes;
        UpdateCounters();
        return stored.Evicted != 0;
    }

    TGenericPlanFuture FindOrStartGenericPlanBuild(const TGenericPlanKey& key,
        const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build) override
    {
        build.Finish({});
        const auto now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        TGenericPlanPtr hit;
        FindEntryLocked(key, [&](const TCacheEntry& entry) {
            const auto& plan = std::get<TGenericPlanPtr>(entry);
            if (TGenericPlanTableStats::MayMatch(sizes, plan->Sizes)) {
                hit = plan;
            }
            return bool(hit);
        }, now, dropped);
        if (hit) {
            return NThreading::MakeFuture(std::move(hit));
        }
        return GenericBuilds.JoinOrStartLocked(key, sizes, build);
    }

    void EraseIfCurrent(const TGenericPlan& candidate) override {
        const auto now = NowFor(false);
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindEntryLocked(candidate.Key, false, now, dropped);
        if (entry && std::get<TGenericPlanPtr>(*entry).get() == &candidate) {
            EraseLocked(candidate.Key, dropped);
        }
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
            if (entry) {
                read.Record = entry->Record;
            }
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
                if (entry && entry->Record.Matches(read.Record.Revision)) {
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
        const auto* revision = std::get_if<TQueryCacheRevision>(&expected);
        return revision && entry->Record.Matches(*revision) && EraseLocked(uid, dropped);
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
        ForEachLocked([&](const TQueryCacheKey&, const TCacheEntry& value, TInstant touchedAt) {
            const auto* entry = std::get_if<TQueryCacheEntryV2>(&value);
            if (!entry) {
                return;
            }
            if (auto* source = entry->Record.GetSource()) {
                out.push_back({source->Info, touchedAt, entry->AccessCount});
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
        fresh.Uid = TBlob::Copy(result->Uid.data(), result->Uid.size());
        const auto uid = fresh.Uid.AsStringBuf();
        auto stored = InsertLocked(uid, std::move(fresh), now, dropped);
        if (Counters && stored.Evicted) {
            Counters->CompileQueryCacheEvicted->Add(stored.Evicted);
        }
        if (Enabled) {
            if (pgModeChanged) {
                QueryIndex.try_emplace(*result->Query, result->Uid);
            } else {
                // Superseded UIDs remain reachable by UID only. Do not leave their
                // inferred key discoverable after the canonical key moves.
                if (auto* previous = FindByQueryImpl(*result->Query, false, now, dropped);
                    previous && previous->Record.GetPlan() && previous->Record.GetQuery() == *result->Query) {
                    RemoveTypedKeyLocked(*previous, previous->Record.GetPlan()->Uid);
                }
                QueryIndex[*result->Query] = result->Uid;
            }
        }
        return {&std::get<TQueryCacheEntryV2>(stored.Value), stored.Evicted};
    }

    // Assign the revision to the final content, including a plan substituted for an oversized graph.
    // The displaced graph is released after unlocking through `rejected`.
    bool FinalizePublicationLocked(TQueryCacheEntryV2& entry, const TKqpCompileResult::TConstPtr& result,
        const std::shared_ptr<const TKqpQueryId>& typedKey, TInstant now, TDropped& dropped, TQueryCacheRecord& rejected)
    {
        const bool budgetRejected = entry.PreCboGraphBytes() > PreCboGraphBudget - PreCboGraphBytes;
        if (budgetRejected) {
            if (Counters) {
                Counters->PreCboGraphBudgetRejected->Inc();
            }
            rejected = std::move(entry.Record);
            entry.Record = result;
            entry.BodyBytes = result->PreparedQuery->ByteSize();
        }
        // An older prepared UID can still be reached by UID after its text key moved.
        // Only the current text owner can publish a second key. Probe without touching a
        // competing entry's TTL, allowing lazy expiry to free the key in this same write.
        entry.Record.TypedKey = typedKey;
        if (typedKey && entry.Record.GetPlan() && Enabled) {
            const auto* owner = QueryIndex.FindPtr(entry.Record.GetQuery());
            if (owner && *owner == result->Uid && !FindByQueryImpl(*typedKey, false, now, dropped)) {
                QueryIndex.emplace(*typedKey, result->Uid);
            }
        }
        entry.Record.Revision = {++LastRevision};
        CacheBytes += entry.Size();
        if (const auto* source = entry.Record.GetSource(); source && source->PreCboGraph) {
            PreCboGraphBytes += entry.BodyBytes;
            ++PreCboGraphs;
            if (Counters) {
                Counters->PreCboGraphStored->Inc();
            }
        }
        UpdateCounters();
        return budgetRejected;
    }

    // Adds the deliveries to the record of the UID if it matches (Kept); a TTL refresh also promotes it.
    // Otherwise reports Missing, or Conflict with the record the UID holds.
    template <typename TMatches>
    TQueryCachePublication CountDeliveries(const TString& uid, const TParameterSignature& signature,
        TPlanDeliveries deliveries, TMatches matches) {
        const TInstant now = Now();
        TDropped dropped;
        TGuard<TAdaptiveLock> guard(Lock);
        auto* entry = FindQueryLocked(uid, [&](const TQueryCacheEntryV2& entry) {
            return deliveries.RefreshTtl && matches(entry) && entry.Signature == signature;
        }, now, dropped);
        if (!entry) {
            return {};
        }
        if (!matches(*entry)) {
            return {.Record = entry->Record, .Outcome = ECachePublication::Conflict};
        }
        if (entry->Signature != signature) {
            return {.Record = entry->Record, .Outcome = ECachePublication::Incompatible};
        }
        entry->AccessCount += deliveries.Count;
        return {.Record = entry->Record, .Outcome = ECachePublication::Kept};
    }

    void RemoveKeyLocked(const TKqpQueryId& key, TStringBuf uid) {
        auto it = QueryIndex.find(key);
        if (it != QueryIndex.end() && it->second == uid) {
            QueryIndex.erase(it);
        }
    }

    void RemoveTypedKeyLocked(const TQueryCacheEntryV2& entry, TStringBuf uid) {
        // An in-flight lookup may still recompile through this signature. Removing
        // the name from the index must not mutate the record of that revision.
        if (entry.Record.TypedKey) {
            RemoveKeyLocked(*entry.Record.TypedKey, uid);
        }
    }

    void UpdateCounters() const {
        if (Counters) {
            *Counters->CompileQueryCacheSize = SizeLocked();
            *Counters->CompileQueryCacheBytes = CacheBytes;
            *Counters->PreCboGraphs = PreCboGraphs;
            *Counters->PreCboGraphBytes = PreCboGraphBytes;
        }
    }

    void SubtractEntry(const TQueryCacheEntryV2& entry) {
        CacheBytes -= entry.Size();
        if (const auto* source = entry.Record.GetSource(); source && source->PreCboGraph) {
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

        const auto uid = std::get<TStringBuf>(evicted.Key);
        RemoveKeyLocked(entry.Record.GetQuery(), uid);
        RemoveTypedKeyLocked(entry, uid);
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
        auto* entry = FindQueryLocked(uid, [promote, mode](const TQueryCacheEntryV2& entry) {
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
    size_t PreCboGraphs = 0;
    ui64 LastRevision = 0;
    std::atomic<bool> Enabled;
    const TIntrusivePtr<TKqpCounters> Counters;
    TGenericPlanBuildRegistry GenericBuilds{*this, Lock};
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
