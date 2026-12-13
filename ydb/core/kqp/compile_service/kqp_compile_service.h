#pragma once

#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/simple/fdw_plan.h>
#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>

#include <library/cpp/threading/future/future.h>

#include <util/system/spinlock.h>
#include <util/generic/variant.h>

#include <optional>

namespace NKikimr {
namespace NPathAliasing {
class TPathNormalizer;
}

namespace NKqp {

class TKqpDbCounters;
class TFdwPlanBuild;

enum class ECompileActorAction {
    COMPILE,
    SPLIT,
};

// How a cache lookup participates in warmup observation-window accounting.
// Default `None` is fail-safe: new call sites don't pollute counters.
enum class EWarmupAttributionMode {
    None,    // no side effects, no counters
    Client,  // consume pending mark on hit (+inc hit/miss counters)
    Warmup,  // mark uid on hit (validation), nothing else
};

class TKqpQueryCacheSnapshot {
public:
    struct TEntry {
        TKqpCompileResult::TConstPtr CompileResult;
        TInstant LastTouched;
    };

    struct TUidComparator {
        bool operator()(const TEntry& a, const TEntry& b) const {
            return a.CompileResult->Uid < b.CompileResult->Uid;
        }
    };

    struct TUidLowerBoundComparator {
        bool operator()(const TEntry& entry, const TString& uid) const {
            return entry.CompileResult->Uid < uid;
        }
    };

    struct TUidUpperBoundComparator {
        bool operator()(const TString& uid, const TEntry& entry) const {
            return uid < entry.CompileResult->Uid;
        }
    };

public:
    TKqpQueryCacheSnapshot() = default;
    void Clear();
    void Insert(const TString& uid, const TKqpCompileResult::TConstPtr& compileResult, TInstant now);
    void Erase(const TString& uid);
    void Replace(const TString& uid, const TKqpCompileResult::TConstPtr& newResult);
    void Touch(const TString& uid, TInstant now);
    TVector<TEntry> GetSnapshot() const;
    size_t Size() const noexcept { return Entries_.size(); }
    bool Contains(const TString& uid) const { return Index_.contains(uid); }
private:
    TVector<TEntry> Entries_;
    THashMap<TString, ui32> Index_;
};

// Cache is shared between query sessions, compile service and kqp proxy.
// Currently we don't use RW lock, because of cache promotions during lookup:
// in benchmark both versions (RW spinlock and adaptive W spinlock) show same
// performance. Might consider RW lock again in future.
class TKqpQueryCache: public TThrRefBase {
public:
    // Opens lazily on first non-warmup access with non-empty pending set,
    // closes once after the duration (no timer, checked on access).
    static constexpr TDuration WarmupObservationWindow = TDuration::Minutes(5);

    TKqpQueryCache(size_t size, TDuration ttl)
        : List(size)
        , Ttl(ttl) {}

    bool Insert(const TKqpCompileResult::TConstPtr& compileResult);

    // Idempotent; no-op once the window is closed.
    void MarkWarmupInsert(const TString& uid);

    void AttachReplayMessage(const TString uid, TString replayMessage);

    TString ReplayMessageByUid(const TString uid, TDuration timeout);

    TKqpCompileResult::TConstPtr FindByUid(const TString& uid, bool promote) {
        TGuard<TAdaptiveLock> guard(Lock);
        return FindByUidImpl(uid, promote);
    }

    bool Replace(const TKqpCompileResult::TConstPtr& compileResult);
    bool Insert(const std::shared_ptr<const TFdwGenericPlan>& plan);
    TFdwPlanFuture FindOrStartFdwBuild(const TFdwGenericPlanKey& key, const TVector<TFdwTableSize>& sizes, TFdwPlanBuild& build);
    void EraseIfCurrent(const TFdwGenericPlan& candidate);
    // Every generic plan compiled from this text, whatever the schemas of its tables were. The caller
    // picks the one whose signature fits its own tables and promotes it with TouchFdwPlan.
    TVector<TFdwPlanPtr> FindFdwPlansByText(const TFdwGenericPlanKey& textKey);
    void TouchFdwPlan(const TFdwGenericPlan& plan);
    // Publishes a query a session bound to a generic plan outside the compiler: promotes the plan, then
    // inserts the result. Answers with the entry another session published for the same text meanwhile,
    // and with nothing when the config generation moved on: the cache was cleared under the caller.
    TKqpCompileResult::TConstPtr InsertBound(const TKqpCompileResult::TConstPtr& compileResult, const TFdwGenericPlan& plan,
        ui64 expectedGeneration);

    // The compile service bumps it on every table service config change; keys of generic plans carry it.
    ui64 GetConfigGeneration() const {
        return AtomicGet(ConfigGeneration);
    }
    void SetConfigGeneration(ui64 generation) {
        AtomicSet(ConfigGeneration, generation);
    }

    TKqpCompileResult::TConstPtr FindByQuery(const TKqpQueryId& query, bool promote) {
        TGuard<TAdaptiveLock> guard(Lock);
        return FindByQueryImpl(query, promote);
    }

    // find by either uid or query.
    // warmupAttribution defaults to None so new callers don't pollute counters.
    TKqpCompileResult::TConstPtr Find(
        const TMaybe<TString>& uid,
        TMaybe<TKqpQueryId>& query,
        bool disablePgCompatibility,
        TKqpTempTablesState::TConstPtr tempTablesState,
        bool promote,
        const NACLib::TSID& userSid,
        TIntrusivePtr<TKqpCounters> counters,
        TIntrusivePtr<TKqpDbCounters>& dbCounters,
        const TActorId& sender,
        const TActorContext& ctx,
        EWarmupAttributionMode warmupAttribution = EWarmupAttributionMode::None);

    bool EraseByUid(const TString& uid) {
        TGuard<TAdaptiveLock> guard(Lock);
        return EraseByUidImpl(uid);
    }

    bool EraseIfCurrent(const TKqpCompileResult::TConstPtr& compileResult) {
        TGuard<TAdaptiveLock> guard(Lock);
        const auto& uid = compileResult->Uid;
        return FindByUidImpl(uid, false) == compileResult && EraseByUidImpl(uid);
    }

    size_t Size() const {
        TGuard<TAdaptiveLock> guard(Lock);
        return SizeImpl();
    }

    ui64 Bytes() const {
        TGuard<TAdaptiveLock> guard(Lock);
        return BytesImpl();
    }

    ui64 BytesImpl() const {
        return ByteSize;
    }

    TVector<TKqpQueryCacheSnapshot::TEntry> GetSnapshot() const;
    size_t EraseExpiredQueries();

    void Clear();

private:
    TKqpCompileResult::TConstPtr FindByUidImpl(const TString& uid, bool promote, std::optional<bool> disablePgCompatibility = std::nullopt);
    TKqpCompileResult::TConstPtr FindByQueryImpl(const TKqpQueryId& query, bool promote);
    // Callers hold Lock.
    bool InsertImpl(const TKqpCompileResult::TConstPtr& compileResult);
    void TouchFdwPlanImpl(const TFdwGenericPlan& plan);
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
        TKqpCompileResult::TConstPtr CompileResult;
        TInstant ExpiredAt;
        TString ReplayMessage = "";
        TInstant LastReplayTime = TInstant::Zero();
        std::shared_ptr<const TFdwGenericPlan> GenericPlan = {};
    };

    // Bound queries and generic graphs share capacity, TTL and eviction order.
    using TList = TLRUList<std::variant<TString, TFdwGenericPlanKey>, TCacheEntry>;
    using TItem = TList::TItem;

    bool AddToLru(TItem& item);
    void Forget(const TItem& unlinked);

private:
    struct TPendingFdwPlan {
        TVector<TFdwTableSize> Sizes;
        NThreading::TPromise<TFdwPlanPtr> Result;
    };
    THashMap<TFdwGenericPlanKey, TVector<std::shared_ptr<TPendingFdwPlan>>> PendingFdwPlans;
    THashMap<TFdwGenericPlanKey, TVector<TFdwPlanPtr>> FdwPlansByText; // text key -> entries of Index
    TAtomic ConfigGeneration = 0;
    TList List;
    THashSet<TItem, TItem::THash> Index;
    THashMap<TKqpQueryId, TString, THash<TKqpQueryId>> QueryIndex;
    ui64 ByteSize = 0;
    TDuration Ttl;

    TKqpQueryCacheSnapshot Snapshot;
    TAdaptiveLock Lock;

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

    void AccountWarmupHitImpl(
        const TKqpCompileResult::TConstPtr& compileResult,
        EWarmupAttributionMode mode,
        const TIntrusivePtr<TKqpCounters>& counters);

    void AccountWarmupMissImpl(
        EWarmupAttributionMode mode,
        const TIntrusivePtr<TKqpCounters>& counters);
};

using TKqpQueryCachePtr = TIntrusivePtr<TKqpQueryCache>;

bool HasTempTablesNameClashes(
    TKqpCompileResult::TConstPtr compileResult,
    TKqpTempTablesState::TConstPtr tempTablesState,
    bool withSessionId = false);

// Whether a query of this shape compiles with the new RBO; the compile actor and the session actor agree.
bool ShouldUseNewRBO(const NKikimrConfig::TTableServiceConfig& config, const TKqpQueryId& queryId);

IActor* CreateKqpCompileService(
    TKqpQueryCachePtr queryCache,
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
    bool usePessimisticLocks = false,
    std::shared_ptr<TFdwPlanRequest> fdwPlan = {});

IActor* CreateKqpCompileRequestActor(const TActorId& owner, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TMaybe<TString>& uid,
    TMaybe<TKqpQueryId>&& query, bool keepInCache, const TInstant& deadline, TKqpDbCountersPtr dbCounters,
    ui64 cookie, NLWTrace::TOrbit orbit = {}, NWilson::TTraceId = {});

} // namespace NKqp
} // namespace NKikimr
