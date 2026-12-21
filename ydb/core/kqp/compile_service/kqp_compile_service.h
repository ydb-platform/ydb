#pragma once

#include "kqp_generic_plan_build.h"

#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/compile_cache/types.h>
#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/generic/algorithm.h>
#include <util/generic/function_ref.h>
#include <util/generic/variant.h>
#include <util/system/spinlock.h>

#include <optional>
#include <utility>

namespace NKikimr {
namespace NPathAliasing {
class TPathNormalizer;
}

namespace NKqp {

class TKqpDbCounters;

enum class ECompileActorAction {
    COMPILE,
    SPLIT,
};

inline bool IsCompileInterrupted(Ydb::StatusIds::StatusCode status) {
    return status == Ydb::StatusIds::TIMEOUT || status == Ydb::StatusIds::CANCELLED;
}

// How a cache lookup participates in warmup observation-window accounting.
// Default `None` is fail-safe: new call sites don't pollute counters.
enum class EWarmupAttributionMode {
    None,    // no side effects, no counters
    Client,  // consume pending mark on hit (+inc hit/miss counters)
    Warmup,  // mark uid on hit (validation), nothing else
};

// Metadata of a query that its UID compiles again on every lookup.
struct TQuerySourceInfo {
    TString Uid;
    TKqpQueryId Query;
    TInstant CompiledAt;
    TDuration Duration;
    NYql::TIssues Issues;
    TMaybe<NJson::TJsonValue> CompileMeta;
    TVector<TString> TablePaths = {};
};

// What a UID without a plan compiles from: the pre-CBO graph the optimizer resumes from, or the text
// alone when the plan is uncacheable.
struct TQuerySource {
    std::shared_ptr<const TQuerySourceInfo> Info;
    TPreCboGraphPtr PreCboGraph;  // null: compile from text
};

class TQueryCacheRecord {
public:
    TQueryCacheRecord() = default;
    TQueryCacheRecord(TKqpCompileResult::TConstPtr plan) : Body(std::move(plan)) {}
    TQueryCacheRecord(TQuerySource source) : Body(std::move(source)) {}

    TKqpCompileResult::TConstPtr GetPlan() const {
        auto* plan = std::get_if<TKqpCompileResult::TConstPtr>(&Body);
        return plan ? *plan : nullptr;
    }

    const TQuerySource* GetSource() const {
        return std::get_if<TQuerySource>(&Body);
    }

    // Whether the token names this very publication: the plan, or the metadata of the source.
    bool Matches(const TQueryCacheEntryToken& token) const {
        const auto current = token.lock();
        if (const auto* source = GetSource()) {
            return source->Info == current;
        }
        return current && GetPlan() == current;
    }

    // The token that names this publication; empty without a record.
    TQueryCacheEntryToken GetToken() const {
        if (const auto* source = GetSource()) {
            return source->Info;
        }
        return GetPlan();
    }

    bool HasTempTablesNameClashes(const TKqpTempTablesState::TConstPtr& tables) const;

    explicit operator bool() const { return GetSource() || GetPlan(); }
    const TKqpQueryId& GetQuery() const {
        if (auto* source = GetSource()) {
            return source->Info->Query;
        }
        return *std::get<TKqpCompileResult::TConstPtr>(Body)->Query;
    }

private:
    std::variant<TKqpCompileResult::TConstPtr, TQuerySource> Body;
};

// A UID selects a prepared query. Otherwise the normalized query is the lookup key.
struct TQueryCacheLookupKey {
    const TString* Uid;
    const TKqpQueryId* Query;
    bool DisablePgCompatibility;
};

struct TQueryCacheReadOptions {
    bool Promote;
    EWarmupAttributionMode Warmup;
    bool HasExpensiveFilter;
    TFunctionRef<bool(const TQueryCacheRecord&)> Accept;
};

struct TQueryCacheRead {
    TQueryCacheRecord Record;
    // V1 returns a size snapshot. V2 publishes its gauges on mutation.
    size_t Entries = 0;
    ui64 Bytes = 0;
    bool CountWarmup = false;
};

struct TQueryCacheLookupContext {
    bool DisablePgCompatibility;
    bool Promote;
    const NACLib::TSID& UserSid;
    const TKqpTempTablesState::TConstPtr& TempTables;
    const TIntrusivePtr<TKqpCounters>& Counters;
    const TIntrusivePtr<TKqpDbCounters>& DbCounters;
    const TActorId& Sender;
    const TActorContext& ActorContext;
    EWarmupAttributionMode Warmup;
};

enum class ECacheMissPolicy {
    Skip,
    Insert,
    InsertPrepared,
};

struct TPlanDeliveries {
    ui64 Count = 0;
    bool RefreshTtl = false;
};

// What a publication stores under the UID of a compile result.
struct TCachePlan {};                           // the physical plan
struct TCacheGraph { TPreCboGraphPtr Graph; };  // the pre-CBO graph; the same graph keeps its record
struct TCacheQuery {};                          // only the query of an uncacheable plan: compile from text
using TCacheContent = std::variant<TCachePlan, TCacheGraph, TCacheQuery>;

struct TQueryCacheWrite {
    // None leaves the expected record as it is and counts the deliveries on it.
    std::optional<TCacheContent> Content = TCachePlan{};
    TPlanDeliveries Deliveries = {};
    // When nothing is under the UID. Ignored with expected entries.
    ECacheMissPolicy OnMiss = ECacheMissPolicy::Skip;
    // If not empty, the write applies only while the UID holds one of these publications: an absent UID,
    // another record or an expired token rejects it. The record is replaced in place: its UID, accesses and
    // replay stay.
    TStackVec<TQueryCacheEntryToken, 1> ExpectedEntries = {};
    // Stored under its own UID instead when the expected entries are gone and nothing answers the query:
    // a PREPARE compiled from text outlives the source it was to replace.
    TKqpCompileResult::TConstPtr Republish = {};
    // The plan under the query key with the parameter types it inferred, stored with a newly inserted plan
    // unless that key is published already or the cache cannot hold both.
    TKqpCompileResult::TConstPtr TypedAlias = {};

    bool Accepts(const TQueryCacheRecord& current) const {
        return ExpectedEntries.empty() || AnyOf(ExpectedEntries, [&](const auto& token) { return current.Matches(token); });
    }
};

// What a publication did.
enum class ECachePublication {
    Missing,      // nothing under the UID, or the expected record is gone; nothing stored
    Conflict,     // the UID holds another record than the write expected; Record is that record
    Disabled,     // automatic insertion is off at zero capacity; nothing stored
    Inserted,     // a new record under the UID
    Replaced,     // the record under the UID changed in place
    Unchanged,    // the UID holds this very graph already
    Kept,         // no content: the expected record counted the deliveries
    Republished,  // stored under the UID of TQueryCacheWrite::Republish
};

struct TQueryCachePublication {
    TQueryCacheRecord Record;  // the record under the UID of the result, or of Republish, after the write
    ECachePublication Outcome = ECachePublication::Missing;
    size_t Evicted = 0;        // records the capacity evicted
};

class TQueryCacheView {
public:
    struct TEntry {
        std::variant<TKqpCompileResult::TConstPtr, std::shared_ptr<const TQuerySourceInfo>> Info;
        TInstant LastTouched;
        std::optional<ui64> AccessCount = {};

        const TString& GetUid() const {
            return std::visit([](const auto& info) -> const TString& { return info->Uid; }, Info);
        }
        void SerializeTo(NKikimrKqp::TCompileCacheQueryInfo* to) const;
    };

    struct TUidComparator {
        bool operator()(const TEntry& a, const TEntry& b) const {
            return a.GetUid() < b.GetUid();
        }
    };

    struct TUidLowerBoundComparator {
        bool operator()(const TEntry& entry, const TString& uid) const {
            return entry.GetUid() < uid;
        }
    };

    struct TUidUpperBoundComparator {
        bool operator()(const TString& uid, const TEntry& entry) const {
            return uid < entry.GetUid();
        }
    };

public:
    TQueryCacheView() = default;
    void Clear();
    void Insert(const TString& uid, const TKqpCompileResult::TConstPtr& compileResult, TInstant now);
    void Erase(const TString& uid);
    void Replace(const TString& uid, const TKqpCompileResult::TConstPtr& newResult);
    void Touch(const TString& uid, TInstant now);
    TVector<TEntry> ListEntries() const;
    size_t Size() const noexcept { return Entries_.size(); }
    bool Contains(const TString& uid) const { return Index_.contains(uid); }
private:
    TVector<TEntry> Entries_;
    THashMap<TString, ui32> Index_;
};

// Node-wide cache of compiled queries, shared by the session actors, the compile service and the
// KQP proxy. Thread-safe. Two implementations live behind this interface, selected once at node
// start by the EnableCompileCacheV2 feature flag: TKqpQueryCacheV1 below and the one built on
// TKqpCache (kqp_query_cache.cpp). The interface exists only for the rollout: once V2 is the
// default everywhere, V1 and the interface go away and V2 becomes the concrete TKqpQueryCache.
class TKqpQueryCache: public TThrRefBase {
public:
    // Opens lazily on first non-warmup access with non-empty pending set,
    // closes once after the duration (no timer, checked on access).
    static constexpr TDuration WarmupObservationWindow = TDuration::Minutes(5);

    virtual bool SupportsPreCboCache() const { return false; }
    virtual bool SupportsGenericPlans() const = 0;

    // V2 owns per-entry access counts and cache metrics. V1 leaves both to its callers.
    virtual bool CountsAccesses() const { return false; }

    // Applies the write to the UID of the result atomically; returns the record left under the UID.
    virtual TQueryCachePublication Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write = {}) = 0;

    // Idempotent; no-op once the window is closed.
    virtual void MarkWarmupInsert(const TString& uid) = 0;

    virtual void AttachReplayMessage(const TString uid, TString replayMessage) = 0;

    virtual TString ReplayMessageByUid(const TString uid, TDuration timeout) = 0;

    TKqpCompileResult::TConstPtr FindByUid(const TString& uid, bool promote) { return LookupByUid(uid, promote).GetPlan(); }
    virtual TQueryCacheRecord LookupByUid(const TString& uid, bool promote) = 0;

    TKqpCompileResult::TConstPtr FindByQuery(const TKqpQueryId& query, bool promote) { return LookupByQuery(query, promote).GetPlan(); }
    virtual TQueryCacheRecord LookupByQuery(const TKqpQueryId& query, bool promote) = 0;

    virtual TQueryCacheRead Lookup(const TQueryCacheLookupKey& key, const TQueryCacheReadOptions& options) = 0;

    virtual bool EraseByUid(const TString& uid) = 0;

    virtual bool EraseIfCurrent(const TString& uid, const TQueryCacheEntryToken& entry) = 0;

    virtual size_t Size() const = 0;

    virtual ui64 Bytes() const = 0;

    virtual TVector<TQueryCacheView::TEntry> ListEntries() const = 0;

    virtual size_t EraseExpiredQueries() = 0;

    // Applies the configured capacity (0: only explicit PREPAREs) and TTL; returns the entries evicted.
    virtual size_t Configure(size_t maxEntries, TDuration ttl) = 0;

    virtual void Clear() = 0;
};

// Cache is shared between query sessions, compile service and kqp proxy.
// Currently we don't use RW lock, because of cache promotions during lookup:
// in benchmark both versions (RW spinlock and adaptive W spinlock) show same
// performance. Might consider RW lock again in future.
class TKqpQueryCacheV1: public TKqpQueryCache {
public:
    TKqpQueryCacheV1(size_t size, TDuration ttl)
        : List(size)
        , Ttl(ttl)
        , GenericPlansEnabled(size != 0) {}

    bool SupportsGenericPlans() const override { return GenericPlansEnabled; }

    TQueryCachePublication Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write) override;

    TGenericPlanFuture FindOrStartGenericPlanBuild(const TGenericPlanKey& key, const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build) override;
    bool PublishGenericPlan(const TGenericPlanPtr& plan) override;
    void EraseIfCurrent(const TGenericPlan& candidate) override;

    // Idempotent; no-op once the window is closed.
    void MarkWarmupInsert(const TString& uid) override;

    void AttachReplayMessage(const TString uid, TString replayMessage) override;

    TString ReplayMessageByUid(const TString uid, TDuration timeout) override;

    TQueryCacheRecord LookupByUid(const TString& uid, bool promote) override {
        TGuard<TAdaptiveLock> guard(Lock);
        return FindByUidImpl(uid, promote);
    }

    TQueryCacheRecord LookupByQuery(const TKqpQueryId& query, bool promote) override {
        TGuard<TAdaptiveLock> guard(Lock);
        return FindByQueryImpl(query, promote);
    }

    TQueryCacheRead Lookup(const TQueryCacheLookupKey& key, const TQueryCacheReadOptions& options) override;

    bool EraseByUid(const TString& uid) override {
        TGuard<TAdaptiveLock> guard(Lock);
        return EraseByUidImpl(uid);
    }

    bool EraseIfCurrent(const TString& uid, const TQueryCacheEntryToken& entry) override {
        TGuard<TAdaptiveLock> guard(Lock);
        const auto current = FindByUidImpl(uid, false);
        return current && current == entry.lock() && EraseByUidImpl(uid);
    }

    size_t Size() const override {
        TGuard<TAdaptiveLock> guard(Lock);
        return SizeImpl();
    }

    ui64 Bytes() const override {
        TGuard<TAdaptiveLock> guard(Lock);
        return BytesImpl();
    }

    ui64 BytesImpl() const {
        return ByteSize;
    }

    TVector<TQueryCacheView::TEntry> ListEntries() const override;
    size_t EraseExpiredQueries() override;

    size_t Configure(size_t size, TDuration ttl) override;

    void Clear() override;

private:
    TKqpCompileResult::TConstPtr FindByUidImpl(const TString& uid, bool promote, std::optional<bool> disablePgCompatibility = std::nullopt);
    TKqpCompileResult::TConstPtr FindByQueryImpl(const TKqpQueryId& query, bool promote);
    bool EraseByUidImpl(const TString& uid);

    size_t SizeImpl() const {
        return Index.size();
    }

    void EraseQueryIndex(const TKqpCompileResult& compileResult);
    void InsertQuery(const TKqpCompileResult::TConstPtr& compileResult);

    void DecBytes(ui64 bytes) {
        if (bytes > ByteSize) {
            ByteSize = 0;
        } else {
            ByteSize -= bytes;
        }
    }

    void IncBytes(ui64 bytes) {
        ByteSize += bytes;
    }

private:
    struct TCacheEntry {
        std::variant<TKqpCompileResult::TConstPtr, TGenericPlanPtr> Body;
        TInstant ExpiredAt;
        TString ReplayMessage = "";
        TInstant LastReplayTime = TInstant::Zero();
    };

    using TQueryCacheKey = std::variant<TString, TGenericPlanKey>;
    using TList = TLRUList<TQueryCacheKey, TCacheEntry>;
    using TItem = TList::TItem;

    bool InsertLocked(const TQueryCacheKey& key, TCacheEntry entry, TInstant touchedAt = {});
    void ForgetLocked(const TItem& unlinked);
    void ReplaceLocked(TItem& item, const TKqpCompileResult::TConstPtr& compileResult);
    // Forgets an item the LRU list has already removed.
    void RetireLocked(const TItem& item);

private:
    TList List;
    THashSet<TItem, TItem::THash, TItem::TEqualTo> Index;
    THashMap<TKqpQueryId, TString, THash<TKqpQueryId>> QueryIndex;
    ui64 ByteSize = 0;
    TDuration Ttl;

    TQueryCacheView CacheView;
    TAdaptiveLock Lock;
    const bool GenericPlansEnabled;
    TGenericPlanBuildRegistry GenericBuilds{*this, Lock};

    // Guarded by Lock (except the two atomics below).
    THashSet<TString> WarmupPendingHitUids;
    TInstant WarmupWindowStart = TInstant::Zero();
    bool WarmupWindowOpened = false;

    // Lock-free fast-path: in steady state (window closed) accounting helpers
    // bail out before touching Lock. Written under Lock, read without it.
    TAtomic WarmupWindowClosedAtomic = 0;
    TAtomic WarmupHasPendingAtomic = 0;

    // Must be called under Lock. May transition open -> closed on expiry.
    bool RefreshWarmupWindowStateImpl();
    void MarkWarmupInsertLocked(const TString& uid);

    bool WarmupAccountingIsNoopFast() const {
        return AtomicGet(WarmupWindowClosedAtomic) || !AtomicGet(WarmupHasPendingAtomic);
    }

    bool TryConsumeWarmupHitImpl(const TString& uid) {
        if (!RefreshWarmupWindowStateImpl()) {
            return false;
        }
        return WarmupPendingHitUids.erase(uid) != 0;
    }
    bool ShouldCountWarmupMissImpl() {
        return RefreshWarmupWindowStateImpl();
    }

};

using TKqpQueryCachePtr = TIntrusivePtr<TKqpQueryCache>;

TQueryCacheRecord LookupCachedQuery(TKqpQueryCache& cache, const TMaybe<TString>& uid,
    TMaybe<TKqpQueryId>& query, const TQueryCacheLookupContext& request);

// `compileCacheV2` selects the implementation (the EnableCompileCacheV2 feature flag, read once at
// node start); `size` is a number of entries, `ttl == Zero` disables expiry.
TKqpQueryCachePtr CreateKqpQueryCache(bool compileCacheV2, size_t size, TDuration ttl, TIntrusivePtr<TKqpCounters> counters = {});

bool HasTempTablesNameClashes(
    TKqpCompileResult::TConstPtr compileResult,
    TKqpTempTablesState::TConstPtr tempTablesState,
    bool withSessionId = false);

IActor* CreateKqpCompileService(
    TKqpQueryCachePtr queryCache, bool compileCacheV2,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
    const TKqpSettings::TConstPtr& kqpSettings, TIntrusivePtr<TModuleResolverState> moduleResolverState,
    TIntrusivePtr<TKqpCounters> counters, std::shared_ptr<IQueryReplayBackendFactory> queryReplayFactory,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup
    );

IActor* CreateKqpCompileComputationPatternService(const NKikimrConfig::TTableServiceConfig& serviceConfig,
    TIntrusivePtr<TKqpCounters> counters);

IActor* CreateKqpCompileActor(const TActorId& owner, const TKqpSettings::TConstPtr& kqpSettings,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    const std::shared_ptr<const NPathAliasing::TPathNormalizer>& pathNormalizer,
    const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
    TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
    const TString& uid, const TKqpQueryId& query,
    const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
    TKqpDbCountersPtr dbCounters, const TGUCSettings::TPtr& gUCSettings, const TMaybe<TString>& applicationName,
    const TIntrusivePtr<TUserRequestContext>& userRequestContext, NWilson::TTraceId traceId = {},
    TKqpTempTablesState::TConstPtr tempTablesState = nullptr,
    ECompileActorAction compileAction = ECompileActorAction::COMPILE,
    bool collectFullDiagnostics = false,
    std::shared_ptr<NYql::TExprContext> ctx = nullptr,
    NYql::TExprNode::TPtr expr = nullptr,
    bool usePessimisticLocks = false, TOptimizerInput optimizerInput = {},
    std::shared_ptr<const TGenericPlanSettings> genericPlan = {});

IActor* CreateKqpCompileRequestActor(const TActorId& owner, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TMaybe<TString>& uid,
    TMaybe<TKqpQueryId>&& query, bool keepInCache, const TInstant& deadline, TKqpDbCountersPtr dbCounters,
    ui64 cookie, NLWTrace::TOrbit orbit = {}, NWilson::TTraceId = {});

} // namespace NKqp
} // namespace NKikimr
