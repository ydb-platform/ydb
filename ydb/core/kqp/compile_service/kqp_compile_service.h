#pragma once

#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/compile_cache/types.h>
#include <ydb/core/kqp/common/simple/generic_plan.h>
#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>

#include <library/cpp/threading/future/future.h>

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

// Metadata retained for a resumable query, independently of its optimizer graph.
struct TPreCboCacheEntryInfo {
    TString Uid;
    TKqpQueryId Query;
    TInstant CompiledAt;
    TDuration Duration;
    NYql::TIssues Issues;
    TMaybe<NJson::TJsonValue> CompileMeta;
    TVector<TString> TablePaths = {};
};

struct TPreCboCacheEntry {
    std::shared_ptr<const TPreCboCacheEntryInfo> Info;
    TPreCboGraphPtr PreCboGraph;
};

class TQueryCacheRecord {
public:
    TQueryCacheRecord() = default;
    TQueryCacheRecord(TKqpCompileResult::TConstPtr plan) : Body(std::move(plan)) {}
    TQueryCacheRecord(TPreCboCacheEntry source) : Body(std::move(source)) {}

    TKqpCompileResult::TConstPtr GetPlan() const {
        auto* plan = std::get_if<TKqpCompileResult::TConstPtr>(&Body);
        return plan ? *plan : nullptr;
    }

    const TPreCboCacheEntry* GetPreCboEntry() const {
        return std::get_if<TPreCboCacheEntry>(&Body);
    }

    bool MatchesSource(const TQueryCacheEntryToken& token) const {
        const auto* source = GetPreCboEntry();
        return source && source->Info == token.lock();
    }

    bool HasTempTablesNameClashes(const TKqpTempTablesState::TConstPtr& tables) const;

    explicit operator bool() const { return GetPreCboEntry() || GetPlan(); }
    const TKqpQueryId& GetQuery() const {
        if (auto* source = GetPreCboEntry()) {
            return source->Info->Query;
        }
        return *std::get<TKqpCompileResult::TConstPtr>(Body)->Query;
    }

private:
    std::variant<TKqpCompileResult::TConstPtr, TPreCboCacheEntry> Body;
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
    // V1 reports size on lookup. V2 publishes its gauges under the cache lock on mutation.
    std::optional<size_t> Entries;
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

struct TQueryCacheWrite {
    TPreCboGraphPtr PreCboGraph = {};
    TPlanDeliveries Deliveries = {};
    ECacheMissPolicy OnMiss = ECacheMissPolicy::Skip;
    // An expired expected token also rejects publication.
    std::optional<TQueryCacheEntryToken> ExpectedSource = {};
};

struct TQueryCachePublication {
    TQueryCacheRecord Record;
    bool Inserted = false;
    size_t Evicted = 0;
    bool BudgetRejected = false;
};

class TQueryCacheView {
public:
    struct TEntry {
        std::variant<TKqpCompileResult::TConstPtr, std::shared_ptr<const TPreCboCacheEntryInfo>> Info;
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

// Only UID entries participate in text lookup, replay and the compile cache view.
using TQueryCacheKey = std::variant<TString, TGenericPlanKey>;

// Node-wide cache of compiled queries, shared by the session actors, the compile service and the
// KQP proxy. Thread-safe. Two implementations live behind this interface, selected once at node
// start by the EnableCompileCacheV2 feature flag: TKqpQueryCacheV1 below and the one built on
// TKqpCache (kqp_query_cache.cpp). The interface exists only for the rollout: once V2 is the
// default everywhere, V1 and the interface go away and V2 becomes the concrete TKqpQueryCache.
class TKqpQueryCache: public TThrRefBase {
protected:
    explicit TKqpQueryCache(size_t capacity)
        : Enabled(capacity != 0) {}

    const bool Enabled;

public:
    // Opens lazily on first non-warmup access with non-empty pending set,
    // closes once after the duration (no timer, checked on access).
    static constexpr TDuration WarmupObservationWindow = TDuration::Minutes(5);

    virtual bool SupportsPreCboCache() const { return false; }
    bool SupportsGenericPlans() const { return Enabled; }

    // V2 counts AccessCount itself; for V1 the session counts, as before.
    virtual bool CountsAccesses() const { return false; }

    virtual TQueryCachePublication Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write = {}) = 0;

    // A candidate or a future of the current build. Empty sizes defer the statistics check to the caller.
    // An empty future elects the caller to build.
    virtual TGenericPlanFuture FindOrStartGenericPlanBuild(const TGenericPlanKey& key, const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build) = 0;
    virtual bool PublishGenericPlan(const TGenericPlanPtr& plan) = 0; // true on capacity eviction
    virtual void EraseIfCurrent(const TGenericPlan& candidate) = 0;

    virtual void CountSourceAccesses(const TString&, const TQueryCacheEntryToken&, TPlanDeliveries) {}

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

    virtual void Clear() = 0;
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

// Cache is shared between query sessions, compile service and kqp proxy.
// Currently we don't use RW lock, because of cache promotions during lookup:
// in benchmark both versions (RW spinlock and adaptive W spinlock) show same
// performance. Might consider RW lock again in future.
class TKqpQueryCacheV1: public TKqpQueryCache {
public:
    TKqpQueryCacheV1(size_t size, TDuration ttl)
        : TKqpQueryCache(size)
        , List(size)
        , Ttl(ttl) {}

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

    using TList = TLRUList<TQueryCacheKey, TCacheEntry>;
    using TItem = TList::TItem;

    bool InsertLocked(const TQueryCacheKey& key, TCacheEntry entry);
    void ForgetLocked(const TItem& unlinked);
    void ReplaceLocked(TItem& item, const TKqpCompileResult::TConstPtr& compileResult);

private:
    TList List;
    THashSet<TItem, TItem::THash, TItem::TEqualTo> Index;
    THashMap<TKqpQueryId, TString, THash<TKqpQueryId>> QueryIndex;
    ui64 ByteSize = 0;
    TDuration Ttl;

    TQueryCacheView CacheView;
    TAdaptiveLock Lock;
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
