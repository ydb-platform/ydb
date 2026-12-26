#include "kqp_compile_service.h"
#include "kqp_column_expression_validation.h"
#include "peephole_cache.h"
#include "helpers/kqp_compile_service_helpers.h"

#include <ydb/core/kqp/tracing/kqp_trace_flow.h>
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/common/kqp_lwtrace_probes.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>
#include <ydb/public/api/protos/ydb_operation.pb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/scheduler_cookie.h>
#include <library/cpp/cache/cache.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/escape.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPILE_SERVICE

LWTRACE_USING(KQP_PROVIDER);

namespace NKikimr {
namespace NKqp {

using namespace NKikimrConfig;
using namespace NYql;

struct TKqpCompileSettings {
    TKqpCompileSettings(bool keepInCache, bool isQueryActionPrepare,
        const TInstant& deadline, ECompileActorAction action = ECompileActorAction::COMPILE,
        bool isWarmupCompilation = false)
        : KeepInCache(keepInCache)
        , IsQueryActionPrepare(isQueryActionPrepare)
        , Deadline(deadline)
        , Action(action)
        , IsWarmupCompilation(isWarmupCompilation)
    {}

    bool KeepInCache;
    bool IsQueryActionPrepare;
    TInstant Deadline;
    ECompileActorAction Action;
    bool IsWarmupCompilation = false;
};

struct TKqpCompileRequest {
    TKqpCompileRequest(const TActorId& sender, const TString& uid, TKqpQueryId query, const TKqpCompileSettings& compileSettings,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress, TKqpDbCountersPtr dbCounters, const TGUCSettings::TPtr& gUCSettings,
        const TMaybe<TString>& applicationName, ui64 cookie, std::shared_ptr<std::atomic<bool>> intrestedInResult,
        const TIntrusivePtr<TUserRequestContext>& userRequestContext, NLWTrace::TOrbit orbit = {}, NWilson::TSpan span = {},
        TKqpTempTablesState::TConstPtr tempTablesState = {},
        std::shared_ptr<NYql::TExprContext> splitCtx = nullptr,
        NYql::TExprNode::TPtr splitExpr = nullptr,
        bool usePessimisticLocks = false, bool collectDiagnostics = false)
        : Sender(sender)
        , Query(std::move(query))
        , Uid(uid)
        , CompileSettings(compileSettings)
        , UserToken(userToken)
        , ClientAddress(clientAddress)
        , DbCounters(dbCounters)
        , GUCSettings(gUCSettings)
        , ApplicationName(applicationName)
        , UserRequestContext(userRequestContext)
        , Orbit(std::move(orbit))
        , CompileServiceSpan(std::move(span))
        , Cookie(cookie)
        , TempTablesState(std::move(tempTablesState))
        , IntrestedInResult(std::move(intrestedInResult))
        , SplitCtx(std::move(splitCtx))
        , SplitExpr(std::move(splitExpr))
        , UsePessimisticLocks(usePessimisticLocks)
        , CollectDiagnostics(collectDiagnostics)
    {}

    TActorId Sender;
    TKqpQueryId Query;
    TString Uid;
    TKqpCompileSettings CompileSettings;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString ClientAddress;
    TKqpDbCountersPtr DbCounters;
    TGUCSettings::TPtr GUCSettings;
    TMaybe<TString> ApplicationName;
    TActorId CompileActor;
    std::shared_ptr<TGenericPlanBuild> GenericPlanBuild;

    TIntrusivePtr<TUserRequestContext> UserRequestContext;
    NLWTrace::TOrbit Orbit;
    NWilson::TSpan CompileServiceSpan;
    NWilson::TSpan WaitSpan;
    ui64 Cookie;
    TKqpTempTablesState::TConstPtr TempTablesState;
    std::shared_ptr<std::atomic<bool>> IntrestedInResult;

    std::shared_ptr<NYql::TExprContext> SplitCtx;
    NYql::TExprNode::TPtr SplitExpr;

    bool UsePessimisticLocks;
    bool CollectDiagnostics = false;
    // Internal recompiles do not count as client cache accesses, including after a retry.
    bool IsRecompile = false;
    bool ByUid = false;
    bool RetriedPrepare = false;
    TKqpStatsCompile PreviousCompileStats;
    // Per-attempt cache state. A PREPARE restarted from text keeps its client context and deadline.
    struct TCompileAttempt {
        struct TFresh { bool operator==(const TFresh&) const = default; };
        struct TBound {
            TQueryCacheRevision Revision;
            std::shared_ptr<const TQueryParameterSignature> Signature;
            bool operator==(const TBound&) const = default;
        };
        struct TOrphan { bool operator==(const TOrphan&) const = default; };

        // Only a new UID may be inserted. A supplied UID without a record stays private in V2.
        std::variant<TFresh, TBound, TOrphan> Binding;
        std::optional<TQuerySource> Source;
        bool HasInferredKey = false;
        bool Rejected = false;
        bool RevalidatePgCompatibility = false;
        bool HasExecutionSettingsOverride = false;
        bool MayBindTables = false;
        bool SkipExactCache = false; // set from the compile actor's reply
        bool EnablePreCboCache = false;
        bool StartedWithSourceGraph = false;
        IPeepholeLookupPtr PeepholeLookup;

        bool IsFresh() const { return std::holds_alternative<TFresh>(Binding); }
        TQueryCacheRevision BoundRevision() const {
            const auto* bound = std::get_if<TBound>(&Binding);
            return bound ? bound->Revision : TQueryCacheRevision{};
        }
        bool MatchesSignature(const TKqpCompileResult& result) const {
            const auto* bound = std::get_if<TBound>(&Binding);
            return !bound || *bound->Signature == TQueryParameterSignature(result);
        }
    };
    TCompileAttempt Attempt;
    ui64 ConfigGeneration = 0;

    bool IsClientPrepare() const {
        return CompileSettings.IsQueryActionPrepare && !CompileSettings.IsWarmupCompilation;
    }

    bool HasTempTables() const { return TempTablesState && !TempTablesState->TempTables.empty(); }

    void BindCacheEntry(const TQueryCacheRecord& record, TQueryCacheRevision observed = {}) {
        if (!record.Revision) {
            Attempt.Binding = TCompileAttempt::TOrphan{};
            return;
        }
        // A late recompile stays bound to the revision the session actually saw.
        Attempt.Binding = TCompileAttempt::TBound{observed ? observed : record.Revision, record.Signature};
        Attempt.HasInferredKey = bool(record.TypedKey);
        if (const auto* source = record.GetSource()) {
            Attempt.Source = *source;
        }
    }

    void ApplyExecutionSettings() {
        if (!GUCSettings) {
            GUCSettings = std::make_shared<TGUCSettings>();
        }
        // EXECUTE by UID supplies these settings independently of the prepared key.
        auto executionKey = Query.WithChangedExecutionSettings(UsePessimisticLocks, TKqpEncodedGUC::Encode(*GUCSettings));
        Attempt.HasExecutionSettingsOverride = executionKey.has_value();
        if (executionKey) {
            Query = std::move(*executionKey);
        }
    }

    void RestartPrepareFromText() {
        Uid = CreateGuidAsString();
        Attempt = {};
        CompileQueueEnqueuedAt = TInstant::Now();
    }

    // A prepared record with an inferred signature has an untyped primary key.
    // Only its secondary lookup supplies the compiler with explicit types.
    bool IsTypedRecompile() const {
        return Attempt.HasInferredKey && Query.QueryParameterTypes();
    }

    bool CanShareCompilation() const { return !Attempt.HasExecutionSettingsOverride && !HasTempTables(); }

    // A bound execution stays private even when diagnostics or an unsupported program
    // prevent generic reuse. PREPARE and UID recompilations keep their exact entries.
    // Whether the query declares bindings is known only after the compile actor parses it.
    bool CanBindTables(bool bindingsEnabled) const {
        // Table API ExecuteDataQuery also returns a reusable UID when KeepInCache is set.
        const auto type = Query.Settings().QueryType;
        return bindingsEnabled && (type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY
            || type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY)
            && CompileSettings.KeepInCache && !CompileSettings.IsQueryActionPrepare
            && Attempt.IsFresh() && CompileSettings.Action == ECompileActorAction::COMPILE;
    }

    bool CanUseGenericPlan() const {
        // A plan found by text cannot tell a session temporary table from the table it shadows.
        if (!Attempt.MayBindTables || CollectDiagnostics || SplitExpr || HasTempTables()) {
            return false;
        }
        if (Query.Settings().Syntax != Ydb::Query::Syntax::SYNTAX_YQL_V1) {
            return false;
        }
        // Only a prefix filter. The SQL parser validates the pragma and finds its end.
        const TStringBuf sql = Query.Text();
        return AsciiHasPrefixIgnoreCase(sql, "PRAGMA ydb.TableBindings")
            || AsciiHasPrefixIgnoreCase(sql, "PRAGMA ydb.table_bindings")
            || AsciiHasPrefixIgnoreCase(sql, "PRAGMA kikimr.TableBindings")
            || AsciiHasPrefixIgnoreCase(sql, "PRAGMA kikimr.table_bindings");
    }

    bool CanUseSourceGraph(TKqpQueryCache& cache) const {
        return Attempt.EnablePreCboCache && Attempt.Source && Attempt.Source->PreCboGraph
            && !Attempt.RevalidatePgCompatibility && !Attempt.Rejected
            && cache.LookupByUid(Uid, /*promote=*/false).Matches(Attempt.BoundRevision());
    }

    TInstant CompileQueueEnqueuedAt = TInstant::Now();

    bool IsPastDeadline(TInstant now) const {
        return CompileSettings.Deadline && CompileSettings.Deadline < now;
    }

    bool IsIntrestedInResult() const {
        return IntrestedInResult->load();
    }
};

struct TColumnExpressionValidationRequest {
    NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr Event;
    TInstant EnqueuedAt;
    ui64 FootprintBytes = 0;
};

class TKqpRequestsQueue {
    using TRequestsList = TList<TKqpCompileRequest>;
    using TRequestsIterator = TRequestsList::iterator;

    struct TRequestsIteratorHash {
        inline size_t operator()(const TRequestsIterator& iterator) const {
            return THash<TKqpCompileRequest*>()(&*iterator);
        }
    };

    using TRequestsIteratorSet = THashSet<TRequestsIterator, TRequestsIteratorHash>;

public:
    using TJoinable = TVector<TRequestsIterator>;

    TKqpRequestsQueue(TIntrusivePtr<TKqpCounters> counters, size_t maxSize)
        : Counters(counters)
        , MaxSize(maxSize) {}

    std::optional<TKqpCompileRequest> Enqueue(TKqpCompileRequest&& request) {
        if (Size() >= MaxSize) {
            return request;
        }

        Queue.push_back(std::move(request));
        auto it = std::prev(Queue.end());
        QueryIndex[it->Query].insert(it);
        return std::nullopt;
    }

    TMaybe<TKqpCompileRequest> Dequeue(const TInstant& now) {
        auto it = Queue.begin();

        while (it != Queue.end()) {
            auto& request = *it;
            auto curIt = it++;

            if (!request.IsIntrestedInResult()) {
                auto result = std::move(request);
                EndQueryTraceSpan(result.WaitSpan, Ydb::StatusIds::CANCELLED);
                EndQueryTraceSpan(result.CompileServiceSpan, Ydb::StatusIds::CANCELLED);
                YDB_LOG_DEBUG_CTX(*TlsActivationContext, "Drop compilation request because session is not longer wait for response");
                if (auto qIt = QueryIndex.find(result.Query); qIt != QueryIndex.end()) {
                    qIt->second.erase(curIt);
                    if (qIt->second.empty()) {
                        QueryIndex.erase(qIt);
                    }
                }
                Queue.erase(curIt);
                continue;
            }

            if (!ActiveRequests.contains(request.Query)) {
                auto result = std::move(request);

                Counters->ReportCompileQueueWaitTime(now - result.CompileQueueEnqueuedAt);
                if (auto qIt = QueryIndex.find(result.Query); qIt != QueryIndex.end()) {
                    qIt->second.erase(curIt);
                    if (qIt->second.empty()) {
                        QueryIndex.erase(qIt);
                    }
                }
                Queue.erase(curIt);

                return result;
            }
        }

        return {};
    }

    // The waiting requests that may take the result of the active one; the service completes or defers them.
    TJoinable GetJoinable(const TKqpCompileRequest& active, bool isolateContexts) const {
        TJoinable result;
        if (const auto* waiting = QueryIndex.FindPtr(active.Query)) {
            const auto now = TAppData::TimeProvider->Now();
            for (auto it : *waiting) {
                // Leave canceled and expired V2 waiters to the regular dequeue path.
                if (isolateContexts && (!it->IsIntrestedInResult() || it->IsPastDeadline(now))) {
                    continue;
                }
                // A diagnostic request needs its own compilation even if the SQL text matches.
                if (active.Attempt.SkipExactCache && active.CollectDiagnostics != it->CollectDiagnostics) {
                    continue;
                }
                // In V2 a request after a configuration change compiles under the new configuration.
                if ((it->Attempt.IsFresh() || it->Uid == active.Uid)
                    && (!isolateContexts || (it->ConfigGeneration == active.ConfigGeneration && CanJoinCompilation(active, *it)))) {
                    result.push_back(it);
                }
            }
        }
        return result;
    }

    TRequestsList Extract(const TKqpQueryId& query, const TJoinable& joinable) {
        TRequestsList result;
        if (!joinable.empty()) {
            auto it = QueryIndex.find(query);
            for (auto waiting : joinable) {
                it->second.erase(waiting);
                result.splice(result.end(), Queue, waiting);
            }
            if (it->second.empty()) {
                QueryIndex.erase(it);
            }
        }
        return result;
    }

    size_t Size() const {
        return Queue.size();
    }

    TKqpCompileRequest FinishActiveRequest(const TKqpQueryId& query) {
        auto it = ActiveRequests.find(query);
        Y_ENSURE(it != ActiveRequests.end());

        auto request = std::move(it->second);
        ActiveRequests.erase(it);

        return request;
    }

    size_t ActiveRequestsCount() const {
        return ActiveRequests.size();
    }

    void AddActiveRequest(TKqpCompileRequest&& request) {
        auto result = ActiveRequests.emplace(request.Query, std::move(request));
        Y_ENSURE(result.second);
    }

private:
    static bool CanJoinCompilation(const TKqpCompileRequest& active, const TKqpCompileRequest& waiting) {
        return active.CanShareCompilation() && waiting.CanShareCompilation()
            && active.Attempt.Binding == waiting.Attempt.Binding
            && active.Attempt.Rejected == waiting.Attempt.Rejected;
    }

    TIntrusivePtr<TKqpCounters> Counters;
    size_t MaxSize = 0;
    TRequestsList Queue;
    THashMap<TKqpQueryId, TRequestsIteratorSet> QueryIndex;
    THashMap<TKqpQueryId, TKqpCompileRequest> ActiveRequests;
};

class TColumnExpressionValidationQueue {
    using TRequestsList = TList<TColumnExpressionValidationRequest>;
    using TLimits = TTableServiceConfig::TColumnExpressionValidationConfig;

public:
    TColumnExpressionValidationQueue(TIntrusivePtr<TKqpCounters> counters, const TLimits& limits)
        : Counters(counters)
        , MaxSize(limits.GetMaxQueuedRequests())
        , MaxBytes(limits.GetMaxQueuedBytes())
    {}

    void SetLimits(const TLimits& limits) {
        MaxSize = limits.GetMaxQueuedRequests();
        MaxBytes = limits.GetMaxQueuedBytes();
    }

    size_t Size() const {
        return Queue.size();
    }

    bool IsFull() const {
        return Size() >= MaxSize;
    }

    bool HasByteCapacity(ui64 bytes) const {
        return QueuedBytes <= MaxBytes && bytes <= MaxBytes - QueuedBytes;
    }

    bool Contains(const TActorId& sender) const {
        return QueuedBySender.contains(sender);
    }

    TInstant GetNextDeadline() const {
        return Queue.empty() ? TInstant::Max() : NextDeadline;
    }

    void Enqueue(TColumnExpressionValidationRequest&& request) {
        NextDeadline = Min(GetNextDeadline(), GetDeadline(request));
        QueuedBytes += request.FootprintBytes;
        const auto it = Queue.emplace(Queue.end(), std::move(request));
        QueuedBySender.emplace(it->Event->Sender, it);
    }

    std::optional<TColumnExpressionValidationRequest> Dequeue(TInstant now) {
        if (Queue.empty()) {
            return {};
        }

        auto request = std::move(Queue.front());
        Counters->ReportColumnExpressionValidationQueueWaitTime(now - request.EnqueuedAt);
        QueuedBytes -= request.FootprintBytes;
        QueuedBySender.erase(request.Event->Sender);
        Queue.pop_front();
        return request;
    }

    template <class TReply>
    void Expire(TInstant now, TReply&& reply) {
        if (now < GetNextDeadline()) {
            return;
        }

        NextDeadline = TInstant::Max();
        const auto waitEndedAt = TAppData::TimeProvider->Now();
        for (auto it = QueuedBySender.begin(); it != QueuedBySender.end();) {
            const auto& request = *it->second;
            const auto deadline = GetDeadline(request);
            if (deadline > now) {
                NextDeadline = Min(NextDeadline, deadline);
                ++it;
                continue;
            }
            Counters->ReportColumnExpressionValidationQueueWaitTime(waitEndedAt - request.EnqueuedAt);
            reply(*request.Event);
            QueuedBytes -= request.FootprintBytes;
            Queue.erase(it->second);
            QueuedBySender.erase(it++);
        }
    }

private:
    static TInstant GetDeadline(const TColumnExpressionValidationRequest& request) {
        return TInstant::MicroSeconds(request.Event->Get()->Record.GetDeadlineMicros());
    }

    TIntrusivePtr<TKqpCounters> Counters;
    size_t MaxSize;
    ui64 MaxBytes;
    ui64 QueuedBytes = 0;
    TRequestsList Queue;
    THashMap<TActorId, TRequestsList::iterator> QueuedBySender;
    // Dispatch may leave an earlier deadline until the next expiry sweep.
    TInstant NextDeadline = TInstant::Max();
};

class TKqpCompileService : public TActorBootstrapped<TKqpCompileService> {
    enum class EWaitForUid { None, ClientPrepares, AllPrepares };

    // Everything one compile result does with the cache, decided at once: a single write, applied
    // atomically by the cache, and how the requests that need a published UID proceed.
    struct TCachePublication {
        TKqpCompileResult::TConstPtr Result;
        std::optional<TQueryCacheWrite> Write;
        EWaitForUid WaitForUid = EWaitForUid::None;
        bool RetryUnpublishedPrepare = false;
        bool AttachReplayWithoutPublication = false;

        bool NeedsPublishedUid(const TKqpCompileRequest& request) const {
            return (WaitForUid == EWaitForUid::AllPrepares && request.CompileSettings.IsQueryActionPrepare)
                || (WaitForUid == EWaitForUid::ClientPrepares && request.IsClientPrepare());
        }
    };

    // The V1 compatibility rules can be removed once the V2 rollout is complete.
    TCachePublication DecideCachePublication(const TKqpCompileRequest& active, const TKqpRequestsQueue::TJoinable& waiting,
        const TKqpCompileResult::TConstPtr& result, const TOptimizerCacheOutput& output, bool stale, bool tableClash) const
    {
        const auto& attempt = active.Attempt;
        const bool allowCache = result->AllowCache;
        TCachePublication rule;
        rule.Result = result;
        if (!CompileCacheV2) {
            const bool explicitPrepare = active.IsClientPrepare();
            const bool insertOnMiss = active.CompileSettings.KeepInCache;
            // V1 may replace a cached UID with an uncacheable plan on an ordinary recompile.
            if (!stale && !tableClash && (allowCache || !attempt.RevalidatePgCompatibility)) {
                if (allowCache && !attempt.RevalidatePgCompatibility && insertOnMiss) {
                    TCacheValue value;
                    if (explicitPrepare) {
                        value.TypedKey = MakeTypedKey(*result);
                    }
                    rule.Write = TCacheInsert{std::move(value), explicitPrepare};
                } else {
                    rule.Write = TCacheReplace{{}}; // V1 replaces by UID alone.
                }
            }
            if (attempt.RevalidatePgCompatibility) {
                rule.WaitForUid = EWaitForUid::AllPrepares;
            }
            rule.AttachReplayWithoutPublication = !stale && !attempt.SkipExactCache && !(attempt.RevalidatePgCompatibility && (!allowCache || tableClash));
            return rule;
        }

        TPlanDeliveries deliveries;
        bool explicitPrepare = false;
        bool returnExecutionId = false;
        // A late cacheable plan still helps the next attempt. Only live clients
        // count as deliveries or need a prepared UID.
        bool wantsInsert = active.CompileSettings.KeepInCache;
        const auto collect = [&](const TKqpCompileRequest& request) {
            if (!request.IsRecompile && !request.CompileSettings.IsWarmupCompilation) {
                ++deliveries.Count;
                deliveries.RefreshTtl |= request.CompileSettings.KeepInCache;
                // Query Service sets keep_in_cache even for DDL. Only Table API
                // ExecuteDataQuery exposes a prepared ID for this flag.
                returnExecutionId |= request.CompileSettings.KeepInCache
                    && request.Query.Settings().QueryType == NKikimrKqp::QUERY_TYPE_SQL_DML;
            }
            explicitPrepare |= request.IsClientPrepare();
            wantsInsert |= request.IsClientPrepare() || request.CompileSettings.KeepInCache;
        };
        const bool activeWaiting = active.IsIntrestedInResult() && !active.IsPastDeadline(TAppData::TimeProvider->Now());
        if (activeWaiting) {
            collect(active);
        }
        for (auto it : waiting) {
            collect(*it);
        }
        const auto& source = attempt.Source;
        const bool rejected = attempt.Rejected || (attempt.StartedWithSourceGraph && output.ShouldInvalidateInputGraph);
        const bool uncacheable = !allowCache && !tableClash && !attempt.RevalidatePgCompatibility;

        rule.WaitForUid = EWaitForUid::ClientPrepares;
        // A client must have published this result or read it from the cache.
        // Warmup never needs a client handle.
        rule.RetryUnpublishedPrepare = active.IsClientPrepare();
        const auto bound = attempt.BoundRevision();
        if (stale || (attempt.IsFresh() ? !wantsInsert : !bound)) {
            return rule;
        }

        // A typed recompile serves the caller with its explicit types, but the UID
        // always stores the canonical query, even when only its text survives.
        if (active.IsTypedRecompile()) {
            auto key = *result->Query;
            key.SetQueryParameterTypes(nullptr);
            rule.Result = result->CopyWithQuery(std::move(key));
        }
        if (source && (!active.CanShareCompilation() || (uncacheable && !rejected))) {
            // A private or an uncacheable result leaves the source it compiled from in place.
            rule.Write = TCacheKeep{bound, deliveries};
            return rule;
        }
        if (attempt.HasExecutionSettingsOverride) {
            return rule;
        }

        TCacheValue value{.Deliveries = deliveries};
        // A prepared TRUNCATE must stay bound to the original table. Neither
        // recompiling the text nor resuming a graph preserves that binding.
        const bool truncate = result->PreparedQuery->HasUnsafeTruncate();
        if (uncacheable) {
            if (truncate) {
                return rule;
            }
            // Preserve a rejected UID or one the client can actually execute.
            if (bound ? !rejected : !(explicitPrepare || returnExecutionId)) {
                return rule;
            }
            value.Content = TCacheQuery{};
        } else if (allowCache && !tableClash) {
            if (!truncate && attempt.EnablePreCboCache && !attempt.SkipExactCache && output.PreCboGraph) {
                value.Content = TCacheGraph{output.PreCboGraph};
            }
        } else {
            return rule;
        }
        // Keep the inferred key across text-only and graph publications. Only a
        // physical plan makes it discoverable by a typed text lookup.
        if (explicitPrepare || attempt.HasInferredKey) {
            value.TypedKey = MakeTypedKey(*rule.Result);
        }
        if (bound) {
            rule.Write = TCacheReplace{bound, std::move(value)};
        } else {
            rule.Write = TCacheInsert{std::move(value), explicitPrepare};
        }
        return rule;
    }

    enum class EDatabaseType {
        Unknown,
        Dedicated,
        Unsupported,
    };

    struct TEvCheckDatabaseType : TEventLocal<TEvCheckDatabaseType, TEvents::ES_PRIVATE> {};

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPILE_SERVICE;
    }

    TKqpCompileService(
        TKqpQueryCachePtr queryCache, bool compileCacheV2,
        const TTableServiceConfig& tableServiceConfig, const TQueryServiceConfig& queryServiceConfig,
        const TKqpSettings::TConstPtr& kqpSettings,
        TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
        std::shared_ptr<IQueryReplayBackendFactory> queryReplayFactory,
        std::optional<TKqpFederatedQuerySetup> federatedQuerySetup
        )
        : QueryCache(std::move(queryCache))
        , CompileCacheV2(compileCacheV2)
        , TableServiceConfig(tableServiceConfig)
        , QueryServiceConfig(queryServiceConfig)
        , KqpSettings(kqpSettings)
        , ModuleResolverState(moduleResolverState)
        , Counters(counters)
        , RequestsQueue(Counters, TableServiceConfig.GetCompileRequestQueueSize())
        , ValidationQueue(Counters, TableServiceConfig.GetColumnExpressionValidationConfig())
        , QueryReplayFactory(std::move(queryReplayFactory))
        , FederatedQuerySetup(federatedQuerySetup)
    {}

    void Bootstrap(const TActorContext& ctx) {
        PathNormalizer = AppData(ctx)->GetPathNormalizer();
        UpdatePreCboGraphEnabled();
        HandleFeatureFlagsChanged();
        Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvSubscribe("KQP peephole cache"));

        QueryReplayBackend.Reset(CreateQueryReplayBackend(TableServiceConfig, Counters, QueryReplayFactory));
        ui32 tableServiceConfigKind = (ui32) NKikimrConsole::TConfigItem::TableServiceConfigItem;
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
             new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(
                 {tableServiceConfigKind, NKikimrConsole::TConfigItem::ResourcePathPrefixMappingItem}),
             IEventHandle::FlagTrackDelivery);

        Become(&TKqpCompileService::MainState);
        StartCheckQueriesTtlTimer();
        const auto& tenant = AppData()->TenantName;
        ServingComputeDatabase = CanonizePath(tenant.empty() ? AppData()->DomainsInfo->GetDomain()->Name : tenant);
        Send(MakeTenantPoolRootID(), new TEvents::TEvSubscribe());
        if (tenant == CanonizePath(AppData()->DomainsInfo->GetDomain()->Name)) {
            DatabaseType = EDatabaseType::Dedicated;
        } else if (!tenant.empty()) {
            CheckDatabaseType();
        }
    }

private:
    STFUNC(MainState) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvKqp::TEvCompileRequest, Handle);
            HFunc(TEvKqp::TEvCompileResponse, Handle);
            HFunc(TEvKqp::TEvCompileInvalidateRequest, Handle);
            HFunc(TEvKqp::TEvRecompileRequest, Handle);
            HFunc(TEvKqp::TEvSplitResponse, Handle);

            HFunc(NPrivateEvents::TEvValidateColumnExpressionsRequest, Handle);
            HFunc(TEvColumnExpressionValidationDone, Handle);
            hFunc(TEvTenantPool::TEvTenantPoolStatus, Handle);

            hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, HandleConfig);
            HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, HandleConfig);
            sFunc(TEvFeatureFlags::TEvChanged, HandleFeatureFlagsChanged);
            hFunc(TEvents::TEvUndelivered, HandleUndelivery);

            hFunc(TEvKqp::TEvListQueryCacheQueriesRequest, Handle);
            hFunc(NConsole::TEvConsole::TEvGetTenantStatusResponse, HandleDatabaseType);
            cFunc(TEvCheckDatabaseType::EventType, CheckDatabaseType);
            case TEvPipeCache::TEvDeliveryProblem::EventType:
                break; // The scheduled database type check retries failed requests.

            HFunc(TEvents::TEvWakeup, HandleWakeup);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        default:
            Y_ABORT("TKqpCompileService: unexpected event 0x%08" PRIx32, ev->GetTypeRewrite());
        }
    }

private:
    void ReplyValidation(const TActorId& sender, ui64 cookie, THolder<NPrivateEvents::TEvValidateColumnExpressionsResponse> response) {
        Counters->ReportColumnExpressionValidationStatus(response->Record.GetStatus());
        Send(sender, response.Release(), 0, cookie);
    }

    void ReplyValidationError(const TActorId& sender, ui64 cookie, Ydb::StatusIds::StatusCode status, TString error) {
        auto response = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsResponse>();
        response->Record.SetStatus(status);
        NYql::IssueToMessage(NYql::TIssue(std::move(error)), response->Record.AddIssues());
        ReplyValidation(sender, cookie, std::move(response));
    }

    void ReplyValidationError(const IEventHandle& request, Ydb::StatusIds::StatusCode status, TString error) {
        ReplyValidationError(request.Sender, request.Cookie, status, std::move(error));
    }

    void Handle(NPrivateEvents::TEvValidateColumnExpressionsRequest::TPtr& ev, const TActorContext& ctx) {
        const auto& record = ev->Get()->Record;
        if (!record.HasInput()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::UNAVAILABLE, "Unsupported KQP column expression validation request");
        }
        if (!record.HasDeadlineMicros()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::BAD_REQUEST, "Column expression validation request is missing DeadlineMicros");
        }

        const auto now = ctx.Now();
        if (ValidationQueue.GetNextDeadline() <= now) {
            ProcessValidationQueue(ctx);
        }
        if (TInstant::MicroSeconds(record.GetDeadlineMicros()) <= now) {
            return ReplyValidationError(*ev, Ydb::StatusIds::TIMEOUT, "KQP column expression validation timed out");
        }

        const auto& limits = TableServiceConfig.GetColumnExpressionValidationConfig();
        const auto& input = record.GetInput();
        const ui64 columns = ui64(input.ArbitraryDefaultsSize()) + input.GeneratedSize() + input.ContextColumnsSize();
        if (columns > limits.GetMaxColumns()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::BAD_REQUEST,
                "Column expression validation request exceeds the column count safety limit");
        }
        const ui64 bytes = record.ByteSizeLong();
        if (bytes > limits.GetMaxRequestBytes()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::BAD_REQUEST,
                "Column expression validation request exceeds the serialized byte safety limit");
        }

        if (ActiveColumnExpressionValidations.contains(ev->Sender) || ValidationQueue.Contains(ev->Sender)) {
            return ReplyValidationError(*ev, Ydb::StatusIds::OVERLOADED, "KQP column expression validation is busy");
        }

        const ui64 footprintBytes = record.SpaceUsedLong();
        if (footprintBytes > limits.GetMaxQueuedBytes()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::BAD_REQUEST,
                "Column expression validation request exceeds the decoded memory byte safety limit");
        }
        if (!ValidationQueue.HasByteCapacity(footprintBytes)) {
            return ReplyValidationError(*ev, Ydb::StatusIds::OVERLOADED,
                "Exceeded column expression validation queue memory byte budget");
        }
        const auto enqueuedAt = TAppData::TimeProvider->Now();
        if (ValidationQueue.IsFull()) {
            ProcessValidationQueue(ctx);
            if (ValidationQueue.IsFull() && !HasValidationSlot()) {
                return ReplyValidationError(*ev, Ydb::StatusIds::OVERLOADED,
                    "Exceeded maximum number of requests in column expression validation queue.");
            }
        }
        ValidationQueue.Enqueue({std::move(ev), enqueuedAt, footprintBytes});
        ProcessValidationQueue(ctx);
    }

    void Handle(TEvTenantPool::TEvTenantPoolStatus::TPtr& ev) {
        // The resource exchanger publishes the first assigned tenant from the same pool status.
        const auto& slots = ev->Get()->Record.GetSlots();
        const auto assigned = std::find_if(slots.begin(), slots.end(), [](const auto& slot) {
            return slot.HasAssignedTenant() && !slot.GetAssignedTenant().empty();
        });
        auto database = assigned != slots.end() ? CanonizePath(assigned->GetAssignedTenant()) : TString{};
        if (ServingComputeDatabase != database) {
            ServingComputeDatabase = std::move(database);
            ++ServingComputeDatabaseGeneration;
        }
    }

    void Handle(TEvColumnExpressionValidationDone::TPtr& ev, const TActorContext& ctx) {
        auto& done = *ev->Get();
        const auto active = ActiveColumnExpressionValidations.find(done.RequestSender);
        Y_ABORT_UNLESS(active != ActiveColumnExpressionValidations.end() && active->second.Worker == ev->Sender);

        if (active->second.AssignmentGeneration != ServingComputeDatabaseGeneration) {
            ReplyValidationError(done.RequestSender, active->second.Cookie, Ydb::StatusIds::UNAVAILABLE,
                "KQP compute database assignment changed during column expression validation");
        } else {
            ReplyValidation(done.RequestSender, active->second.Cookie, std::move(done.Response));
        }

        ActiveColumnExpressionValidations.erase(active);
        ProcessValidationQueue(ctx);
    }

    void CheckDatabaseType() {
        DatabaseTypeCheckScheduled = false;
        if (DatabaseType != EDatabaseType::Unknown) {
            return;
        }
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(MakeConsoleID()));
        if (!AppData()->FeatureFlags.GetEnableCompileCacheView() || AppData()->TenantName.empty()) {
            return;
        }
        auto request = MakeHolder<NConsole::TEvConsole::TEvGetTenantStatusRequest>();
        request->Record.MutableRequest()->set_path(AppData()->TenantName);
        Send(MakePipePerNodeCacheID(false),
            new TEvPipeCache::TEvForward(request.Release(), MakeConsoleID(), true),
            IEventHandle::FlagTrackDelivery);

        const auto delayMs = DatabaseTypeRetryDelay.MilliSeconds();
        Schedule(TDuration::MilliSeconds(delayMs + AppData()->RandomProvider->GenRand() % delayMs),
            new TEvCheckDatabaseType());
        DatabaseTypeCheckScheduled = true;
        DatabaseTypeRetryDelay = Min(DatabaseTypeRetryDelay * 2, TDuration::Seconds(30));
    }

    void HandleDatabaseType(NConsole::TEvConsole::TEvGetTenantStatusResponse::TPtr& ev) {
        if (DatabaseType != EDatabaseType::Unknown) {
            return;
        }
        const auto& operation = ev->Get()->Record.GetResponse().operation();
        Ydb::Cms::GetDatabaseStatusResult status;
        if (!operation.ready() || operation.status() != Ydb::StatusIds::SUCCESS
            || !operation.result().UnpackTo(&status)
            || CanonizePath(status.path()) != CanonizePath(AppData()->TenantName))
        {
            return;
        }
        if (status.has_serverless_resources() || status.has_required_shared_resources()) {
            DatabaseType = EDatabaseType::Unsupported;
        } else if (status.has_required_resources()) {
            DatabaseType = EDatabaseType::Dedicated;
        } else {
            return;
        }
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(MakeConsoleID()));
    }

    void PassAway() override {
        Send(MakeTenantPoolRootID(), new TEvents::TEvUnsubscribe());
        Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvUnsubscribe());
        if (PeepholeCache) {
            PeepholeCache->Clear();
        }
        if (DatabaseType == EDatabaseType::Unknown) {
            Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(MakeConsoleID()));
        }
        TActorBootstrapped::PassAway();
    }

    void HandleConfig(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr&) {
        YDB_LOG_INFO_CTX(*TlsActivationContext, "Subscribed for config changes");
    }

    void Handle(TEvKqp::TEvListQueryCacheQueriesRequest::TPtr& ev) {
        const auto& request = ev->Get()->Record;
        const auto& tenant = request.GetTenantName();
        auto response = std::make_unique<TEvKqp::TEvListQueryCacheQueriesResponse>();

        // Only expose cache entries for the node's tenant.
        if (AppData()->TenantName != tenant) {
            response->Record.SetNodeId(SelfId().NodeId());
            response->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);

            NYql::TIssues issues;
            issues.AddIssue(NYql::TIssue("Compile cache view is not available for this database"));
            NYql::IssuesToMessage(issues, response->Record.MutableIssues());

            Send(ev->Sender, response.release());
            return;
        }

        if (AppData()->FeatureFlags.GetEnableCompileCacheView() && DatabaseType != EDatabaseType::Dedicated) {
            response->Record.SetNodeId(SelfId().NodeId());
            NYql::TIssues issues;
            if (DatabaseType == EDatabaseType::Unknown) {
                if (!DatabaseTypeCheckScheduled) {
                    CheckDatabaseType();
                }
                response->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
                issues.AddIssue(NYql::TIssue("Compile cache view is unavailable until the database resource type is known"));
            } else {
                response->Record.SetStatus(Ydb::StatusIds::UNSUPPORTED);
                issues.AddIssue(MakeIssue(NKikimrIssues::TIssuesIds::ACCESS_DENIED,
                    "Compile cache view and warmup are not supported for serverless or shared resource databases"));
            }
            NYql::IssuesToMessage(issues, response->Record.MutableIssues());
            Send(ev->Sender, response.release());
            return;
        }

        // An empty scan checks database eligibility without taking a cache snapshot.
        if (request.HasLimit() && request.GetLimit() == 0) {
            response->Record.SetFinished(true);
            response->Record.SetNodeId(SelfId().NodeId());
            Send(ev->Sender, response.release());
            return;
        }

        auto entries = QueryCache->ListEntries();
        YDB_LOG_DEBUG("Got query compile cache request",
            {"entryCount", entries.size()});
        if (entries.empty()) {
            response->Record.SetFinished(true);
            response->Record.SetNodeId(SelfId().NodeId());
            Send(ev->Sender, response.release());
            return;
        }

        std::sort(entries.begin(), entries.end(), TQueryCacheView::TUidComparator{});

        auto startIt = entries.begin();
        auto endIt = entries.end();

        if (request.HasQueryIdStart() and not request.GetQueryIdStart().empty()) {
            auto QueryIdStart = ev->Get()->Record.GetQueryIdStart();
            if (request.GetQueryIdStartInclusive()) {
                startIt = std::lower_bound(entries.begin(), entries.end(), QueryIdStart, TQueryCacheView::TUidLowerBoundComparator{});
            } else {
                startIt = std::upper_bound(entries.begin(), entries.end(), QueryIdStart, TQueryCacheView::TUidUpperBoundComparator{});
            }
        }

        if (request.HasQueryIdEnd() and not request.GetQueryIdEnd().empty()) {
            auto QueryIdEnd = ev->Get()->Record.GetQueryIdEnd();
            if (request.GetQueryIdEndInclusive()) {
                endIt = std::upper_bound(entries.begin(), entries.end(), QueryIdEnd, TQueryCacheView::TUidUpperBoundComparator{});
            } else {
                endIt = std::lower_bound(entries.begin(), entries.end(), QueryIdEnd, TQueryCacheView::TUidLowerBoundComparator{});
            }
        }

        // Exclusive borders or an inverted interval leave the start after the end;
        // iterating from there would run past the snapshot.
        if (startIt > endIt) {
            startIt = endIt;
        }

        const ui64 batchLimit = std::min(16_MB, static_cast<ui64>(ev->Get()->Record.GetFreeSpace()));

        bool firstRecordSent = false;
        bool finished = true;
        auto& record = response->Record;

        auto currentIt = startIt;
        for (; currentIt != endIt; ++currentIt) {
            currentIt->SerializeTo(record.AddCacheCacheQueries());
            const ui64 msgSize = record.ByteSizeLong();

            if (firstRecordSent && msgSize > batchLimit) {
                record.MutableCacheCacheQueries()->RemoveLast();
                finished = false;
                break;
            }
            firstRecordSent = true;
        }

        record.SetFinished(finished);
        if (!finished) {
            record.SetContinuationToken(currentIt->GetUid());
        }
        record.SetNodeId(SelfId().NodeId());
        Send(ev->Sender, response.release());
    }

    void HandleFeatureFlagsChanged() {
        ConfigurePeepholeCache(false);
    }

    void ConfigurePeepholeCache(bool invalidate) {
        const bool enabled = CompileCacheV2 && TableServiceConfig.GetEnableNewRBO() && AppData()->FeatureFlags.GetEnableKqpPeepholeCache();
        if (enabled == bool(PeepholeCache) && !invalidate) {
            return;
        }
        // In-flight optimizers can still look up fragments in the cleared cache and count misses.
        if (PeepholeCache) {
            PeepholeCache->Clear();
        }
        // TODO(anely-d): Make this node-wide budget configurable through TableServiceConfig.
        constexpr size_t Budget = 64_MB;
        PeepholeCache = enabled ? std::make_shared<TKqpPeepholeCache>(Budget, Counters->PeepholeCache) : nullptr;
    }

    void HandleConfig(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev, const TActorContext& ctx) {
        auto &event = ev->Get()->Record;
        const bool aliasesChanged = ev->Get()->PathNormalizer.has_value()
            && *ev->Get()->PathNormalizer != PathNormalizer;
        if (ev->Get()->PathNormalizer.has_value()) {
            PathNormalizer = *ev->Get()->PathNormalizer;
        }

        const auto& next = event.GetConfig().GetTableServiceConfig();
        const bool ttlChanged = next.GetCompileQueryCacheTTLSec() != TableServiceConfig.GetCompileQueryCacheTTLSec();
        const bool limitsChanged = ttlChanged || next.GetCompileQueryCacheSize() != TableServiceConfig.GetCompileQueryCacheSize();
        auto diff = ShouldInvalidateCompileCache(TableServiceConfig, next);
        if (aliasesChanged || diff.has_value()) {
            YDB_LOG_NOTICE("Query cache was invalidated due to config change, config change differencer",
                {"output", diff.value_or("path aliases changed")});

            QueryCache->Clear();
            ++ConfigGeneration;
        }

        TableServiceConfig.Swap(event.MutableConfig()->MutableTableServiceConfig());
        ValidationQueue.SetLimits(TableServiceConfig.GetColumnExpressionValidationConfig());
        ConfigurePeepholeCache(aliasesChanged || diff.has_value());
        if (CompileCacheV2 && limitsChanged) {
            QueryCache->Configure(TableServiceConfig.GetCompileQueryCacheSize(),
                TDuration::Seconds(TableServiceConfig.GetCompileQueryCacheTTLSec()));
            if (ttlChanged) {
                StartCheckQueriesTtlTimer();
            }
        }
        YDB_LOG_INFO_CTX(*TlsActivationContext, "Updated config");
        UpdatePreCboGraphEnabled();

        auto responseEv = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationResponse>(event);
        Send(ev->Sender, responseEv.Release(), IEventHandle::FlagTrackDelivery, ev->Cookie);
        ProcessValidationQueue(ctx);
    }

    void UpdatePreCboGraphEnabled() {
        *Counters->PreCboGraphEnabled = QueryCache->SupportsPreCboCache() && TableServiceConfig.GetEnableNewRBO()
            && TableServiceConfig.GetNewRBORolloutRatio() > 0 && TableServiceConfig.GetEnableNewRboPreCboSnapshot();
    }

    void HandleUndelivery(TEvents::TEvUndelivered::TPtr& ev) {
        switch (ev->Get()->SourceType) {
            case TEvPipeCache::EvForward:
                break;
            case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
                YDB_LOG_CRIT_CTX(*TlsActivationContext, "Failed to deliver subscription request to config dispatcher");
                break;
            case NConsole::TEvConsole::EvConfigNotificationResponse:
                YDB_LOG_ERROR_CTX(*TlsActivationContext, "Failed to deliver config notification response");
                break;
            default:
                YDB_LOG_ERROR_CTX(*TlsActivationContext, "Undelivered event with unexpected source",
                    {"type", ev->Get()->SourceType});
                break;
        }
    }

    void Handle(TEvKqp::TEvCompileRequest::TPtr& ev, const TActorContext& ctx) {
        const auto& query = ev->Get()->Query;
        LWTRACK(KqpCompileServiceHandleRequest,
            ev->Get()->Orbit,
            query ? TString(query->UserSid()) : "");

        try {
            PerformRequest(ev, ctx);
        }
        catch (const std::exception& e) {
            LogException("TEvCompileRequest", ev->Sender, e, ctx);
            ReplyInternalError(ev->Sender, "", e.what(), ctx, ev->Cookie, std::move(ev->Get()->Orbit), {});
        }
    }

    void PerformRequest(TEvKqp::TEvCompileRequest::TPtr& ev, const TActorContext& ctx) {
        auto& request = *ev->Get();

        YDB_LOG_DEBUG_CTX(ctx, "Performing compile request",
            {"spanIdPtr", ev->TraceId.GetSpanIdPtr()});

        NWilson::TSpan compileServiceSpan(TWilsonKqp::CompileService, std::move(ev->TraceId), "Get query plan");
        // The compile service works concurrently with its requester.
        MarkSpawn(compileServiceSpan);

        YDB_LOG_DEBUG_CTX(ctx, "Received compile request",
            {"sender", ev->Sender},
            {"queryUid", (request.Uid ? *request.Uid : "<empty>")},
            {"queryText", (request.Query ? EscapeC(request.Query->Text()) : "<empty>")},
            {"keepInCache", request.KeepInCache},
            {"split", request.Split},
            {"userRequestContext", *request.UserRequestContext});

        auto userSid = request.UserToken->GetUserSID();
        auto dbCounters = request.DbCounters;
        if (!dbCounters && request.Query) {
            dbCounters = Counters->GetDbCounters(TString(request.Query->Database()));
        }

        const bool disablePgCompatibility = request.DisablePgCompatibility
            ? *request.DisablePgCompatibility
            : AppData(ctx)->FeatureFlags.GetDisablePgCompatibility();
        auto record = LookupCachedQuery(*QueryCache, request.Uid, request.Query, {
            .DisablePgCompatibility = disablePgCompatibility,
            .Promote = request.KeepInCache,
            .UserSid = userSid,
            .TempTables = request.TempTablesState,
            .Counters = Counters,
            .DbCounters = dbCounters,
            .Sender = ev->Sender,
            .ActorContext = ctx,
            .Warmup = request.IsWarmupCompilation ? EWarmupAttributionMode::Warmup : EWarmupAttributionMode::Client,
        });

        TString revalidateUid;
        if (request.Uid && !record) {
            const auto previous = QueryCache->LookupByUid(*request.Uid, false);
            const auto previousPlan = previous.GetPlan();
            if (previous && previous.GetQuery().DisablePgCompatibility() != disablePgCompatibility
                && (!previousPlan || !previousPlan->PreparedQuery->HasUnsafeTruncate())
                && previous.GetQuery().UserSid() == userSid
                && !previous.HasTempTablesNameClashes(request.TempTablesState))
            {
                revalidateUid = *request.Uid;
                record = previous;
                if (!previous.GetSource()) {
                    request.Query = previous.GetQuery();
                    request.Query->SetDisablePgCompatibility(disablePgCompatibility);
                    request.GUCSettings = std::make_shared<TGUCSettings>(request.Query->DecodeGUCSettings());
                    request.UsePessimisticLocks = request.Query->Settings().UsePessimisticLocks;
                    request.Uid.Clear();
                    if (request.KeepInCache) {
                        QueryCache->FindByUid(revalidateUid, true);
                    }
                }
            }
        }

        const auto* source = record.GetSource();
        if (revalidateUid.empty() && record.GetPlan()) {
            ReplyFromCache(ev->Sender, record, ctx, ev->Cookie, std::move(ev->Get()->Orbit), std::move(compileServiceSpan));
            return;
        }
        if (request.Uid && !source) {
            ReportCacheMiss(dbCounters);
            YDB_LOG_DEBUG_CTX(ctx, "Query not found",
                {"sender", ev->Sender},
                {"queryUid", *request.Uid});

            NYql::TIssue issue(NYql::TPosition(), TStringBuilder() << "Query not found: " << *request.Uid);
            ReplyError(ev->Sender, *request.Uid, Ydb::StatusIds::NOT_FOUND, {issue}, ctx, ev->Cookie,
                std::move(ev->Get()->Orbit), std::move(compileServiceSpan));
            return;
        }

        Counters->ReportCompileRequestCompile(dbCounters);

        LWTRACK(KqpCompileServiceEnqueued,
            ev->Get()->Orbit,
            ev->Get()->Query ? TString(ev->Get()->Query->UserSid()) : "");

        TKqpCompileSettings compileSettings(
            request.KeepInCache,
            request.IsQueryActionPrepare,
            request.Deadline,
            ev->Get()->Split
                ? ECompileActorAction::SPLIT
                : ECompileActorAction::COMPILE,
            request.IsWarmupCompilation);
        const TString uid = source ? source->Info->Uid : (revalidateUid.empty() ? CreateGuidAsString() : revalidateUid);
        TKqpCompileRequest compileRequest(ev->Sender, uid,
            source ? source->Info->Query : std::move(*request.Query),
            compileSettings, request.UserToken, request.ClientAddress, dbCounters, request.GUCSettings, request.ApplicationName, ev->Cookie, std::move(ev->Get()->IntrestedInResult),
            ev->Get()->UserRequestContext, std::move(ev->Get()->Orbit), std::move(compileServiceSpan),
            std::move(ev->Get()->TempTablesState), request.SplitCtx, std::move(request.SplitExpr), request.UsePessimisticLocks, request.CollectDiagnostics);
        compileRequest.ByUid = request.Uid.Defined() || !revalidateUid.empty();
        compileRequest.Attempt.RevalidatePgCompatibility = !revalidateUid.empty();
        if (record) {
            compileRequest.BindCacheEntry(record);
        }

        if (source) {
            compileRequest.ApplyExecutionSettings();
            compileRequest.Query.SetDisablePgCompatibility(disablePgCompatibility);
        }

        // Report the miss before queueing, even if the request is later rejected,
        // times out or is cancelled. SPLIT is not a cache lookup.
        if (compileSettings.Action == ECompileActorAction::COMPILE) {
            ReportCacheMiss(compileRequest.DbCounters);
        }

        EnqueueCompileRequest(std::move(compileRequest), ctx);
    }

    void Handle(TEvKqp::TEvRecompileRequest::TPtr& ev, const TActorContext& ctx) {
        try {
            PerformRequest(ev, ctx);
        }
        catch (const std::exception& e) {
            LogException("TEvRecompileRequest", ev->Sender, e, ctx);
            ReplyInternalError(ev->Sender, "", e.what(), ctx, ev->Cookie, std::move(ev->Get()->Orbit), {});
        }
    }

    void PerformRequest(TEvKqp::TEvRecompileRequest::TPtr& ev, const TActorContext& ctx) {
        auto& request = *ev->Get();

        YDB_LOG_DEBUG_CTX(ctx, "Received recompile request",
            {"sender", ev->Sender});

        auto dbCounters = request.DbCounters;
        Counters->ReportRecompileRequestGet(dbCounters);

        const bool disablePgCompatibility = request.DisablePgCompatibility
            ? *request.DisablePgCompatibility
            : AppData(ctx)->FeatureFlags.GetDisablePgCompatibility();
        auto record = QueryCache->LookupByUid(request.Uid, false);
        if (record.HasTempTablesNameClashes(request.TempTablesState)) {
            record = {};
        }
        // Resume a cached pre-CBO graph under the requester's identity.
        if (record.GetSource() && record.GetQuery().UserSid() != request.UserToken->GetUserSID()) {
            record = {};
        }
        // A late typed recompile must not inherit another revision's query or graph.
        if (CompileCacheV2 && request.Query && request.Query->QueryParameterTypes()
            && request.PreviousPlan.Revision && !record.Matches(request.PreviousPlan.Revision)) {
            record = {};
        }
        auto compileResult = record.GetPlan();
        const bool modeChanged = record && record.GetQuery().DisablePgCompatibility() != disablePgCompatibility;

        if (record || request.Query) {
            Counters->ReportCompileRequestCompile(dbCounters);

            NWilson::TSpan compileServiceSpan(TWilsonKqp::CompileService, ev->Get() ? std::move(ev->TraceId) : NWilson::TTraceId(), "Get query plan");
            MarkSpawn(compileServiceSpan);

            TKqpCompileSettings compileSettings(
                true,
                request.IsQueryActionPrepare,
                request.Deadline,
                ev->Get()->Split
                    ? ECompileActorAction::SPLIT
                    : ECompileActorAction::COMPILE,
                CompileCacheV2 && request.IsWarmupCompilation);
            auto query = request.Query ? *request.Query : record.GetQuery();
            if (record && CompileCacheV2) {
                // Resolve the original lookup in the observed PG mode, then compile it
                // in the requested mode. UID callers always use the canonical query.
                query.SetDisablePgCompatibility(record.GetQuery().DisablePgCompatibility());
                if (!compileResult || !record.TypedKey || !(*record.TypedKey == query)) {
                    query = record.GetQuery();
                }
            } else if (compileResult && !modeChanged) {
                query.SetDisablePgCompatibility(disablePgCompatibility);
                query.SetUserSid(compileResult->Query->UserSid());
                if (query != *compileResult->Query) {
                    YDB_LOG_WARN_CTX(ctx, "QueryId in recompile request and queryId in cache are different queryId in queryId",
                        {"request", query.SerializeToString()},
                        {"cache", compileResult->Query->SerializeToString()});
                }
                query = *compileResult->Query;
            } else if (modeChanged && !request.Query) {
                request.GUCSettings = std::make_shared<TGUCSettings>(query.DecodeGUCSettings());
                request.UsePessimisticLocks = query.Settings().UsePessimisticLocks;
            }
            query.SetDisablePgCompatibility(disablePgCompatibility);
            TKqpCompileRequest compileRequest(ev->Sender, request.Uid, std::move(query),
                compileSettings, request.UserToken, request.ClientAddress, dbCounters, request.GUCSettings, request.ApplicationName,
                ev->Cookie, std::move(ev->Get()->IntrestedInResult),
                ev->Get()->UserRequestContext,
                ev->Get() ? std::move(ev->Get()->Orbit) : NLWTrace::TOrbit(),
                std::move(compileServiceSpan), std::move(ev->Get()->TempTablesState), nullptr, nullptr,
                request.UsePessimisticLocks, request.CollectDiagnostics);
            compileRequest.Attempt.RevalidatePgCompatibility = modeChanged;

            compileRequest.ByUid = !request.Query;
            compileRequest.IsRecompile = true;
            compileRequest.BindCacheEntry(record, request.PreviousPlan.Revision);
            if (record && CompileCacheV2) {
                compileRequest.ApplyExecutionSettings();
                // Private execution settings affect eligibility to discard a shared entry, never its identity.
                compileRequest.Attempt.Rejected = record.Matches(request.PreviousPlan.PlanOrigin())
                    && !modeChanged && !compileRequest.Attempt.HasExecutionSettingsOverride
                    && (!compileRequest.HasTempTables() || compileResult)
                    && record.GetQuery().UserSid() == request.UserToken->GetUserSID();
            }
            EnqueueCompileRequest(std::move(compileRequest), ctx);
            return;
        } else {
            YDB_LOG_DEBUG_CTX(ctx, "Query not found",
                {"sender", ev->Sender},
                {"queryUid", request.Uid});

            NYql::TIssue issue(NYql::TPosition(), TStringBuilder() << "Query not found: " << request.Uid);

            NWilson::TSpan compileServiceSpan(TWilsonKqp::CompileService, ev->Get() ? std::move(ev->TraceId) : NWilson::TTraceId(), "Get query plan");
            MarkSpawn(compileServiceSpan);

            ReplyError(ev->Sender, request.Uid, Ydb::StatusIds::NOT_FOUND, {issue}, ctx,
                ev->Cookie, std::move(ev->Get()->Orbit), std::move(compileServiceSpan));
            return;
        }
    }

    void Handle(TEvKqp::TEvCompileResponse::TPtr& ev, const TActorContext& ctx) {
        auto compileActorId = ev->Sender;
        const auto& compileResult = ev->Get()->CompileResult;
        auto& compileStats = ev->Get()->Stats;

        Y_ABORT_UNLESS(compileResult->Query);

        auto compileRequest = RequestsQueue.FinishActiveRequest(*compileResult->Query);
        // Wake waiters even when this compilation timed out, split, or produced an uncacheable result.
        Y_DEFER {
            if (compileRequest.GenericPlanBuild) {
                compileRequest.GenericPlanBuild->Finish({});
            }
        };
        Y_ABORT_UNLESS(compileRequest.CompileActor == compileActorId);
        Y_ABORT_UNLESS(compileRequest.Uid == compileResult->Uid);
        compileRequest.Attempt.SkipExactCache = compileRequest.Attempt.MayBindTables && ev->Get()->TableBindings;
        LinkDependsOn(compileRequest.WaitSpan, ev->TraceId);
        EndQueryTraceSpan(compileRequest.WaitSpan, compileResult->Status);

        YDB_LOG_DEBUG_CTX(ctx, "Received response",
            {"sender", compileRequest.Sender},
            {"status", compileResult->Status},
            {"compileActor", ev->Sender});

        // One observation per compile actor, even when several requests share its result.
        // RBO returns the input graph on restore. A fresh snapshot or a lookup alone is not a resume.
        const auto& output = ev->Get()->CacheOutput;
        const bool resumed = compileRequest.Attempt.StartedWithSourceGraph && !output.ShouldInvalidateInputGraph
            && output.PreCboGraph == compileRequest.Attempt.Source->PreCboGraph;
        const char* graphStatus = compileRequest.Attempt.StartedWithSourceGraph ? "attempted" : "none";
        if (output.ShouldInvalidateInputGraph) {
            graphStatus = "rejected";
            Counters->ReportPreCboGraphRejected(compileRequest.DbCounters);
            if (GraphRejectionLog.Kick()) {
                YDB_LOG_INFO_CTX(ctx, "Optimizer rejected cached pre-CBO graph", {"queryUid", compileRequest.Uid});
            }
        } else if (resumed) {
            graphStatus = "resumed";
            Counters->ReportPreCboGraphResumed(compileRequest.DbCounters);
            YDB_LOG_DEBUG_CTX(ctx, "Resumed compilation from cached pre-CBO graph",
                {"queryUid", compileRequest.Uid}, {"graphBytes", output.PreCboGraph->ByteSize()},
                {"usedBytes", Counters->PreCboGraphBytes->Val()});
        }

        if (compileResult->NeedToSplit) {
            Reply(compileRequest.Sender, compileResult, compileStats, ctx,
                compileRequest.Cookie, std::move(compileRequest.Orbit), std::move(compileRequest.CompileServiceSpan),
                {}, graphStatus);
            ProcessQueue(ctx);
            return;
        }

        if (compileResult->Status == Ydb::StatusIds::SUCCESS) {
            auto& duration = resumed ? Counters->PreCboGraphDuration : Counters->WithoutPreCboGraphDuration;
            auto& cpu = resumed ? Counters->PreCboGraphCpuTimeUs : Counters->WithoutPreCboGraphCpuTimeUs;
            duration->Collect(TDuration::MicroSeconds(compileStats.DurationUs).MilliSeconds());
            cpu->Add(compileStats.CpuTimeUs);
        }

        const bool hasTempTablesNameClashes = HasTempTablesNameClashes(compileResult, compileRequest.TempTablesState, true);
        const bool isStale = compileRequest.ConfigGeneration != ConfigGeneration;
        TPlanReuse reuse;
        TKqpCompileResult::TConstPtr incompatible;

        try {
            if (compileResult->Status == Ydb::StatusIds::SUCCESS) {
                auto waiting = RequestsQueue.GetJoinable(compileRequest, /*isolateContexts=*/CompileCacheV2);
                const bool hasUnsafeTruncate = compileResult->PreparedQuery->HasUnsafeTruncate();
                if (hasUnsafeTruncate && !CompileCacheV2) {
                    // V1 joins by query text even if a temporary table shadows the target in one session.
                    EraseIf(waiting, [&](auto it) {
                        return hasTempTablesNameClashes || HasTempTablesNameClashes(compileResult, it->TempTablesState);
                    });
                }
                const auto rule = DecideCachePublication(compileRequest, waiting, compileResult, ev->Get()->CacheOutput,
                    isStale, hasTempTablesNameClashes);
                if (isStale) {
                    YDB_LOG_DEBUG_CTX(ctx, "Skipped caching compile result from stale config generation",
                        {"queryUid", compileResult->Uid},
                        {"requestGeneration", compileRequest.ConfigGeneration},
                        {"currentGeneration", ConfigGeneration});
                }
                // A text-only insert provides a UID but cannot share a plan, even with in-flight waiters.
                const auto* insert = rule.Write ? std::get_if<TCacheInsert>(&*rule.Write) : nullptr;
                if (compileRequest.GenericPlanBuild && ev->Get()->CapturedGenericPlan && insert
                    && !std::holds_alternative<TCacheQuery>(insert->Value.Content)) {
                    const auto& plan = ev->Get()->CapturedGenericPlan;
                    YQL_ENSURE(plan->Execution.Llvm);
                    if (QueryCache->PublishGenericPlan(plan)) {
                        Counters->CompileQueryCacheEvicted->Inc();
                    }
                    compileRequest.GenericPlanBuild->Finish(plan);
                }
                // A bound execution is private. A joined PREPARE still needs a physical plan.
                const bool publishExact = !compileRequest.Attempt.SkipExactCache || AnyOf(waiting, [](auto it) {
                    return it->CompileSettings.IsQueryActionPrepare;
                });
                const auto published = publishExact ? UpdateQueryCache(ctx, compileRequest, rule) : TQueryCachePublication{};
                if (!isStale && PeepholeCache && compileRequest.Attempt.PeepholeLookup == PeepholeCache) {
                    PeepholeCache->Publish(std::move(ev->Get()->CacheOutput.NewPeephole));
                }
                const bool stored = Stored(published.Outcome);
                reuse = PlanReuse(published, compileRequest, ev->Get()->CacheOutput);
                // A successful publication already checked the bound signature. If the
                // entry disappeared, changed revision or could not be written, check it here.
                if (published.Outcome == ECachePublication::Incompatible
                    || (!reuse.Revision && !compileRequest.Attempt.MatchesSignature(*compileResult))) {
                    NYql::TIssue issue(NYql::TPosition(), "Prepared query parameter types have changed");
                    incompatible = TKqpCompileResult::Make(compileResult->Uid, Ydb::StatusIds::NOT_FOUND,
                        {issue}, ETableReadType::Other);
                }

                if (ev->Get()->ReplayMessage && !QueryReplayBackend->IsNull()) {
                    QueryReplayBackend->Collect(*ev->Get()->ReplayMessage);
                    if (stored || rule.AttachReplayWithoutPublication) {
                        QueryCache->AttachReplayMessage(compileResult->Uid, *ev->Get()->ReplayMessage);
                    }
                }

                // On conflict Record belongs to a different compilation.
                const bool hasPreparedUid = CompileCacheV2 ? bool(reuse.Revision) : bool(published.Record);
                TStringBuf unsupportedPrepare;
                if (hasTempTablesNameClashes) {
                    unsupportedPrepare = "Cannot prepare a query that references a temporary table";
                } else if (hasUnsafeTruncate && !compileResult->AllowCache) {
                    unsupportedPrepare = "Cannot prepare TRUNCATE without a cacheable plan bound to the original table";
                } else if (published.Outcome == ECachePublication::SensitiveText) {
                    unsupportedPrepare = "Cannot prepare a query that requires caching sensitive SQL text";
                }
                if (!hasPreparedUid && !CompileCacheV2) {
                    // V1 leaves PREPARE waiters queued for their own compilation.
                    EraseIf(waiting, [&](auto it) { return rule.NeedsPublishedUid(*it); });
                }
                auto requests = RequestsQueue.Extract(compileRequest.Query, waiting);
                // Metadata loaded for the active request may predate any of its waiters.
                auto joined = reuse;
                joined.CheckDependencies = CompileCacheV2;
                for (auto& request : requests) {
                    if (!hasPreparedUid && rule.NeedsPublishedUid(request)) {
                        request.WaitSpan.EndOk();
                        HandleUnpublishedPrepare(std::move(request), compileStats, unsupportedPrepare, ctx);
                        continue;
                    }
                    LWTRACK(KqpCompileServiceGetCompilation, request.Orbit, TString(request.Query.UserSid()), compileActorId.ToString());
                    MarkJoinedCompilation(request.CompileServiceSpan, compileRequest.CompileServiceSpan);
                    LinkDependsOn(request.WaitSpan, ev->TraceId);
                    EndQueryTraceSpan(request.WaitSpan, compileResult->Status);
                    ReplyCompiled(request, incompatible && request.ByUid ? incompatible : compileResult,
                        compileStats, joined, ctx, graphStatus);
                }
                if (!hasPreparedUid && rule.RetryUnpublishedPrepare) {
                    HandleUnpublishedPrepare(std::move(compileRequest), compileStats, unsupportedPrepare, ctx);
                    return;
                }
            } else if (compileRequest.Attempt.Source) {
                // A failed recompile from text drops the source the session rejected.
                const bool failedFromText = compileResult->Status != Ydb::StatusIds::UNAVAILABLE
                    && !IsCompileInterrupted(compileResult->Status) && compileRequest.Attempt.Rejected;
                if (ev->Get()->CacheOutput.ShouldInvalidateInputGraph || failedFromText) {
                    QueryCache->EraseIfCurrent(compileRequest.Uid, compileRequest.Attempt.BoundRevision());
                }
            } else if (!isStale && !hasTempTablesNameClashes && !compileRequest.Attempt.RevalidatePgCompatibility
                && !compileRequest.Attempt.HasExecutionSettingsOverride) {
                if (CompileCacheV2) {
                    if (compileRequest.CanShareCompilation() && compileRequest.Attempt.Rejected) {
                        QueryCache->EraseIfCurrent(compileResult->Uid, compileRequest.Attempt.BoundRevision());
                    }
                } else {
                    const auto current = QueryCache->FindByUid(compileResult->Uid, false);
                    if (current && current->Query->DisablePgCompatibility() == compileRequest.Query.DisablePgCompatibility()) {
                        QueryCache->EraseByUid(compileResult->Uid);
                    }
                }
            }

            LWTRACK(KqpCompileServiceGetCompilation, compileRequest.Orbit, TString(compileRequest.Query.UserSid()), compileActorId.ToString());
            ReplyCompiled(compileRequest, incompatible && compileRequest.ByUid ? incompatible : compileResult,
                compileStats, reuse, ctx, graphStatus);
        }
        catch (const std::exception& e) {
            LogException("TEvCompileResponse", ev->Sender, e, ctx);
            ReplyInternalError(compileRequest.Sender, compileResult->Uid, e.what(), ctx,
                compileRequest.Cookie, std::move(compileRequest.Orbit), std::move(compileRequest.CompileServiceSpan));
        }

        ProcessQueue(ctx);
    }

    void Handle(TEvKqp::TEvCompileInvalidateRequest::TPtr& ev, const TActorContext& ctx) {
        try {
            PerformRequest(ev, ctx);
        }
        catch (const std::exception& e) {
            LogException("TEvCompileInvalidateRequest", ev->Sender, e, ctx);
        }
    }

    void PerformRequest(TEvKqp::TEvCompileInvalidateRequest::TPtr& ev, const TActorContext& ctx) {
        Y_UNUSED(ctx);
        const auto& request = *ev->Get();

        YDB_LOG_DEBUG_CTX(ctx, "Received invalidate request",
            {"sender", ev->Sender},
            {"queryUid", request.Uid});

        auto dbCounters = request.DbCounters;
        Counters->ReportCompileRequestInvalidate(dbCounters);

        QueryCache->EraseIfCurrent(request.Uid, request.PlanOrigin);
        if (auto plan = request.GenericPlan.lock()) {
            QueryCache->EraseIfCurrent(*plan);
        }
    }

    void HandleWakeup(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
        const auto tag = ev->Get()->Tag;
        if (tag == TtlSchedule) {
            return HandleTtlTimer(ctx);
        }
        if (tag == ScheduledValidationDeadline.MicroSeconds()) {
            ScheduledValidationDeadline = TInstant::Max();
            ValidationDeadlineCookie.Detach();
            ProcessValidationQueue(ctx);
        }
    }

    void HandleTtlTimer(const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Received check queries TTL timeout");
        ReportLegacyEvictions(QueryCache->EraseExpiredQueries());
        ScheduleTtlSweep();
    }

    void ReportCacheMiss(const TKqpDbCountersPtr& dbCounters) const {
        if (QueryCache->CountsAccesses()) {
            QueryCache->ReportLookup(dbCounters, false);
        } else {
            Counters->ReportQueryCacheHit(dbCounters, false);
        }
    }

    void ReportLegacyEvictions(size_t evicted) const {
        if (evicted && !QueryCache->CountsAccesses()) {
            Counters->CompileQueryCacheEvicted->Add(evicted);
        }
    }

    TQueryCachePublication UpdateQueryCache(const TActorContext& ctx, const TKqpCompileRequest& request,
        const TCachePublication& rule)
    {
        if (!rule.Write) {
            return {};
        }
        const auto& result = rule.Result;
        const auto published = QueryCache->Publish(result, *rule.Write);
        ReportLegacyEvictions(published.Evicted);
        if (published.BudgetRejected) {
            YDB_LOG_DEBUG_CTX(ctx, "Pre-CBO graph exceeds remaining cache budget, stored the plan",
                {"queryUid", result->Uid}, {"usedBytes", Counters->PreCboGraphBytes->Val()},
                {"budgetBytes", Counters->PreCboGraphBudgetBytes->Val()});
        }
        if (published.Outcome == ECachePublication::Inserted) {
            YDB_LOG_DEBUG_CTX(ctx, "Insert query into compile cache",
                {"queryId", result->Query->SerializeToString()});
            if (!CompileCacheV2 && request.IsClientPrepare()) {
                const auto& typed = std::get<TCacheInsert>(*rule.Write).Value.TypedKey;
                // TODO(anely-d): in V1 the separate typed plan can outlive a replacement of the primary entry.
                if (typed && !QueryCache->LookupByQuery(*typed, true)) {
                    ReportLegacyEvictions(QueryCache->Publish(WithNewUid(*result, *typed), TCacheInsert{}).Evicted);
                }
            }
        }
        const auto* source = published.Record.GetSource();
        const bool plan = !source || source->PreCboGraph;
        if (Stored(published.Outcome) && plan && request.CompileSettings.IsWarmupCompilation && !request.Attempt.RevalidatePgCompatibility) {
            QueryCache->MarkWarmupInsert(result->Uid);
        }
        return published;
    }

    // This result is what the UID holds now.
    static bool Stored(ECachePublication outcome) {
        return outcome == ECachePublication::Inserted || outcome == ECachePublication::Replaced
            || outcome == ECachePublication::Unchanged;
    }

    // EXECUTE with typed parameters can find a plan prepared with inferred types.
    static std::shared_ptr<const TKqpQueryId> MakeTypedKey(const TKqpCompileResult& result) {
        YQL_ENSURE(result.Query && result.PreparedQuery);
        if (result.Query->QueryParameterTypes() || result.PreparedQuery->GetParameters().empty()) {
            return {};
        }
        auto query = std::make_shared<TKqpQueryId>(*result.Query);
        auto queryParameterTypes = std::make_shared<std::map<TString, Ydb::Type>>();
        for (const auto& param : result.PreparedQuery->GetParameters()) {
            Ydb::Type paramType;
            ConvertMiniKQLTypeToYdbType(param.GetType(), paramType);
            queryParameterTypes->insert({param.GetName(), paramType});
        }
        query->SetQueryParameterTypes(std::move(queryParameterTypes));
        return query;
    }

    // A query-only record keeps the UID live. A private compilation can invalidate a kept
    // graph only when the optimizer actually resumed from it and returned it.
    static TPlanReuse PlanReuse(const TQueryCachePublication& published, const TKqpCompileRequest& request,
        const TOptimizerCacheOutput& output)
    {
        const bool stored = Stored(published.Outcome);
        if (!stored && published.Outcome != ECachePublication::Kept) {
            return {};
        }
        const auto& record = published.Record;
        const auto* source = record.GetSource();
        const auto& input = request.Attempt.Source;
        const bool resumedGraph = request.Attempt.StartedWithSourceGraph && input && input->PreCboGraph
            && output.PreCboGraph == input->PreCboGraph;
        return {
            .Revision = record.Revision,
            .IsPlanOrigin = record.GetPlan() || (source && source->PreCboGraph && (stored || resumedGraph)),
        };
    }

    void HandleUnpublishedPrepare(TKqpCompileRequest&& request, const TKqpStatsCompile& stats,
        TStringBuf unsupported, const TActorContext& ctx)
    {
        const auto deadline = request.CompileSettings.Deadline;
        const bool expired = deadline && deadline < TAppData::TimeProvider->Now();
        if (expired || !unsupported.empty() || request.RetriedPrepare) {
            auto status = Ydb::StatusIds::UNAVAILABLE;
            TString message = "Could not publish a prepared query ID after retry";
            if (expired) {
                Counters->ReportCompileRequestTimeout(request.DbCounters);
                status = Ydb::StatusIds::TIMEOUT;
                message = "Compilation timed out.";
            } else if (!unsupported.empty()) {
                status = Ydb::StatusIds::UNSUPPORTED;
                message = unsupported;
            }
            NYql::TIssue issue(NYql::TPosition(), message);
            auto failure = TKqpCompileResult::Make("", status, {issue}, ETableReadType::Other);
            ReplyCompiled(request, failure, stats, {}, ctx);
            ProcessQueue(ctx);
            return;
        }
        request.RetriedPrepare = true;
        request.PreviousCompileStats = stats;
        request.RestartPrepareFromText();
        EnqueueCompileRequest(std::move(request), ctx);
    }

    void EnqueueCompileRequest(TKqpCompileRequest&& compileRequest, const TActorContext& ctx) {
        compileRequest.ConfigGeneration = ConfigGeneration;
        compileRequest.WaitSpan = compileRequest.CompileServiceSpan.CreateChild(
            TComponentTracingLevels::TQueryProcessor::Detailed, "Wait for compiler", NWilson::EFlags::AUTO_END);
        auto overflow = RequestsQueue.Enqueue(std::move(compileRequest));
        if (overflow) {
            EndQueryTraceSpan(overflow->WaitSpan, Ydb::StatusIds::OVERLOADED);
            Counters->ReportCompileRequestRejected(overflow->DbCounters);
            YDB_LOG_WARN_CTX(ctx, "Requests queue size limit exceeded",
                {"sender", overflow->Sender},
                {"queueSize", RequestsQueue.Size()});
            NYql::TIssue issue(NYql::TPosition(),
                "Exceeded maximum number of requests in compile service queue.");
            ReplyError(overflow->Sender, "", Ydb::StatusIds::OVERLOADED, {issue}, ctx,
                overflow->Cookie, std::move(overflow->Orbit), std::move(overflow->CompileServiceSpan));
        } else {
            YDB_LOG_DEBUG_CTX(ctx, "Added request to queue",
                {"queueSize", RequestsQueue.Size()});
        }
        // A retry can reach even the overflow path just after freeing an active slot.
        ProcessQueue(ctx);
    }

    void Handle(TEvKqp::TEvSplitResponse::TPtr& ev, const TActorContext& ctx) {
        auto& query = ev->Get()->Query;
        auto compileRequest = RequestsQueue.FinishActiveRequest(query);
        LinkDependsOn(compileRequest.WaitSpan, ev->TraceId);
        EndQueryTraceSpan(compileRequest.WaitSpan, ev->Get()->Status);
        EndQueryTraceSpan(compileRequest.CompileServiceSpan, ev->Get()->Status);
        ctx.Send(compileRequest.Sender, ev->Release(), 0, compileRequest.Cookie);
        ProcessQueue(ctx);
    }

private:
    static std::shared_ptr<TKqpCompileResult> WithNewUid(const TKqpCompileResult& result, TKqpQueryId query) {
        auto copy = TKqpCompileResult::Make(CreateGuidAsString(), result.Status, result.Issues, result.MaxReadType,
            result.CompilationDuration, std::move(query), result.CompileMeta, result.NeedToSplit, result.CommandTagName,
            result.ReplayMessageUserView);
        copy->AllowCache = result.AllowCache;
        copy->UsedNewRbo = result.UsedNewRbo;
        copy->PreparedQuery = result.PreparedQuery;
        return copy;
    }

    bool HasValidationSlot() const {
        return ActiveColumnExpressionValidations.size()
            < TableServiceConfig.GetColumnExpressionValidationConfig().GetMaxActiveRequests();
    }

    void ScheduleValidationDeadline(const TActorContext& ctx) {
        const auto deadline = ValidationQueue.GetNextDeadline();
        if (deadline == ScheduledValidationDeadline) {
            return;
        }
        ScheduledValidationDeadline = deadline;
        if (deadline == TInstant::Max()) {
            ValidationDeadlineCookie.Detach();
        } else {
            ValidationDeadlineCookie.Reset(ISchedulerCookie::Make2Way());
            ctx.Schedule(deadline, new TEvents::TEvWakeup(deadline.MicroSeconds()), ValidationDeadlineCookie.Get());
        }
    }

    void ProcessValidationQueue(const TActorContext& ctx) {
        ValidationQueue.Expire(ctx.Now(), [&](const IEventHandle& request) {
            ReplyValidationError(request, Ydb::StatusIds::TIMEOUT, "KQP column expression validation timed out");
        });
        const auto processStartedAt = TAppData::TimeProvider->Now();
        while (HasValidationSlot()) {
            auto request = ValidationQueue.Dequeue(processStartedAt);
            if (!request) {
                break;
            }
            StartValidation(std::move(*request), ctx);
        }
        *Counters->ColumnExpressionValidationQueueSize = ValidationQueue.Size();
        ScheduleValidationDeadline(ctx);
    }

    void StartValidation(TColumnExpressionValidationRequest&& request, const TActorContext& ctx) {
        auto& ev = request.Event;
        const auto& record = ev->Get()->Record;
        if (TInstant::MicroSeconds(record.GetDeadlineMicros()) <= ctx.Now()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::TIMEOUT, "KQP column expression validation timed out");
        }
        if (record.HasExpectedComputeDatabase() && ServingComputeDatabase != record.GetExpectedComputeDatabase()) {
            return ReplyValidationError(*ev, Ydb::StatusIds::UNAVAILABLE, "KQP node does not serve the expected compute database");
        }
        auto [it, inserted] = ActiveColumnExpressionValidations.try_emplace(ev->Sender, ev->Cookie);
        Y_ENSURE(inserted);
        it->second.AssignmentGeneration = ServingComputeDatabaseGeneration;
        const auto deadline = Min(TInstant::MicroSeconds(record.GetDeadlineMicros()),
            ctx.Now() + TDuration::MilliSeconds(TableServiceConfig.GetCompileTimeoutMs()));
        ev->Get()->Record.SetDeadlineMicros(deadline.MicroSeconds());
        it->second.Worker = Register(CreateColumnExpressionValidationWorker(std::move(ev), TableServiceConfig,
            KqpSettings, ModuleResolverState));
    }

    void ProcessQueue(const TActorContext& ctx) {
        auto maxActiveRequests = TableServiceConfig.GetCompileMaxActiveRequests();
        TInstant processStartedAt = TInstant::Now();
        while (RequestsQueue.ActiveRequestsCount() < maxActiveRequests) {
            auto request = RequestsQueue.Dequeue(processStartedAt);
            if (!request) {
                break;
            }

            if (request->IsPastDeadline(TAppData::TimeProvider->Now())) {
                YDB_LOG_DEBUG_CTX(ctx, "Compilation timed out",
                    {"sender", request->Sender},
                    {"deadline", request->CompileSettings.Deadline});

                EndQueryTraceSpan(request->WaitSpan, Ydb::StatusIds::TIMEOUT);
                Counters->ReportCompileRequestTimeout(request->DbCounters);

                NYql::TIssue issue(NYql::TPosition(), "Compilation timed out.");
                ReplyError(request->Sender, "", Ydb::StatusIds::TIMEOUT, {issue}, ctx,
                    request->Cookie, std::move(request->Orbit), std::move(request->CompileServiceSpan));
            } else {
                StartCompilation(std::move(*request), ctx);
            }
        }

        *Counters->CompileQueueSize = RequestsQueue.Size();
    }

    void StartCompilation(TKqpCompileRequest&& request, const TActorContext& ctx) {
        request.WaitSpan.EndOk();
        // A config change clears the cache. Drop the old graph, but keep a rejection
        // bound to its original revision so it can never target a replacement.
        if (CompileCacheV2 && request.ConfigGeneration != ConfigGeneration) {
            if (request.IsClientPrepare() && !request.Attempt.HasExecutionSettingsOverride) {
                request.RestartPrepareFromText();
            } else {
                request.Attempt.Source.reset();
            }
        }
        request.ConfigGeneration = ConfigGeneration;
        TOptimizerInput optimizerInput;
        const bool compilingQuery = request.CompileSettings.Action == ECompileActorAction::COMPILE;
        // A graph built with explicit argument types cannot be resumed by the untyped UID.
        request.Attempt.EnablePreCboCache = compilingQuery && !request.IsTypedRecompile()
            && QueryCache->SupportsPreCboCache() && TableServiceConfig.GetEnableNewRBO()
            && !request.Query.Settings().IsAnalyze && request.CanShareCompilation()
            && (request.CompileSettings.KeepInCache || request.Attempt.Source);
        request.Attempt.PeepholeLookup = compilingQuery ? PeepholeCache : nullptr;
        optimizerInput.PeepholeLookup = request.Attempt.PeepholeLookup;
        optimizerInput.EnablePreCboCache = request.Attempt.EnablePreCboCache;
        if (request.CanUseSourceGraph(*QueryCache)) {
            optimizerInput.PreCboGraph = request.Attempt.Source->PreCboGraph;
            request.Attempt.StartedWithSourceGraph = true;
            Counters->ReportPreCboGraphAttempt(request.DbCounters);
        }
        request.Attempt.MayBindTables = request.CanBindTables(AppData(ctx)->FeatureFlags.GetEnableFdwTempTableCache());
        std::shared_ptr<TGenericPlanSettings> genericPlan;
        if (request.CanUseGenericPlan() && QueryCache->SupportsGenericPlans()) {
            genericPlan = std::make_shared<TGenericPlanSettings>();
            genericPlan->QueryContext = request.Query.CompilationContextKey();
            genericPlan->DisablePgCompatibility = request.Query.DisablePgCompatibility();
            genericPlan->ConfigGeneration = ConfigGeneration;
            request.GenericPlanBuild = std::make_shared<TGenericPlanBuild>();
            genericPlan->Lookup = [cache = QueryCache, build = request.GenericPlanBuild](const TGenericPlanKey& key, const TVector<TGenericPlanTableStats>& sizes) {
                return cache->FindOrStartGenericPlanBuild(key, sizes, *build);
            };
            genericPlan->Reject = [cache = QueryCache](const TGenericPlan& candidate) {
                cache->EraseIfCurrent(candidate);
            };
        }
        auto compileActor = CreateKqpCompileActor(ctx.SelfID, KqpSettings, TableServiceConfig, PathNormalizer, QueryServiceConfig, ModuleResolverState, Counters,
            request.Uid, request.Query, request.UserToken, request.ClientAddress, FederatedQuerySetup, request.DbCounters, request.GUCSettings, request.ApplicationName, request.UserRequestContext,
            request.CompileServiceSpan.GetTraceId(), request.TempTablesState, request.CompileSettings.Action, request.CollectDiagnostics,
            request.SplitCtx, std::move(request.SplitExpr), request.UsePessimisticLocks, std::move(optimizerInput), std::move(genericPlan));
        auto compileActorId = ctx.Register(compileActor, TMailboxType::HTSwap,
            AppData(ctx)->UserPoolId);
        request.WaitSpan = request.CompileServiceSpan.CreateChild(
            TComponentTracingLevels::TQueryProcessor::Detailed, "Await compilation", NWilson::EFlags::AUTO_END);

        YDB_LOG_DEBUG_CTX(ctx, "Created compile actor",
            {"sender", request.Sender},
            {"compileActor", compileActorId});
        request.CompileActor = compileActorId;

        RequestsQueue.AddActiveRequest(std::move(request));
    }

    // Starts the sweeps for the current TTL; a wakeup of the previous schedule finds a stale tag and stops.
    void StartCheckQueriesTtlTimer() {
        if (CompileCacheV2) {
            ++TtlSchedule;
        }
        ScheduleTtlSweep();
    }

    void ScheduleTtlSweep() {
        if (const auto ttl = TableServiceConfig.GetCompileQueryCacheTTLSec()) {
            Schedule(TDuration::Seconds(ttl), new TEvents::TEvWakeup(TtlSchedule));
        }
    }

    void ReplyCompiled(TKqpCompileRequest& request, const TKqpCompileResult::TConstPtr& result,
        TKqpStatsCompile stats, TPlanReuse reuse, const TActorContext& ctx, const char* graphStatus = "none")
    {
        // Joined requests can have different retry histories. Never mutate the shared statistics.
        stats.AddPreviousTime(request.PreviousCompileStats);
        Reply(request.Sender, result, stats, ctx, request.Cookie, std::move(request.Orbit),
            std::move(request.CompileServiceSpan), reuse, graphStatus);
    }

    void Reply(const TActorId& sender, const TKqpCompileResult::TConstPtr& compileResult,
        const TKqpStatsCompile& compileStats, const TActorContext& ctx, ui64 cookie,
        NLWTrace::TOrbit orbit, NWilson::TSpan span, TPlanReuse reuse = {}, const char* graphStatus = "none")
    {
        const auto& query = compileResult->Query;
        LWTRACK(KqpCompileServiceReply,
            orbit,
            query ? TString(query->UserSid()) : "",
            compileResult->Issues.ToString());

        YDB_LOG_DEBUG_CTX(ctx, "Send response",
            {"sender", sender},
            {"queryUid", compileResult->Uid},
            {"status", compileResult->Status});

        auto responseEv = MakeHolder<TEvKqp::TEvCompileResponse>(compileResult, std::move(orbit));
        responseEv->Stats = compileStats;
        responseEv->Reuse = reuse;

        if (span) {
            span.Attribute("ydb.actor.type", TString("TKqpCompileService"));
            span.Attribute("ydb.compile.cache_hit", compileStats.IsCacheHit());
            span.Attribute("ydb.compile.pre_cbo_graph", TString(graphStatus));
            span.Attribute("ydb.cpu_us", static_cast<i64>(compileStats.CpuTimeUs));
            EndQueryTraceSpan(span, compileResult->Status);
        }

        ctx.Send(sender, responseEv.Release(), 0, cookie);
    }

    void ReplyFromCache(const TActorId& sender, const TQueryCacheRecord& record,
        const TActorContext& ctx, ui64 cookie, NLWTrace::TOrbit orbit, NWilson::TSpan span)
    {
        const auto compileResult = record.GetPlan();
        TKqpStatsCompile stats;
        stats.FromCache = true;

        if (auto replayMessage = QueryCache->ReplayMessageByUid(compileResult->Uid, TDuration::Seconds(TableServiceConfig.GetQueryReplayCacheUploadTTLSec()))) {
            QueryReplayBackend->Collect(replayMessage);
        }

        LWTRACK(KqpCompileServiceReplyFromCache, orbit);
        Reply(sender, compileResult, stats, ctx, cookie, std::move(orbit), std::move(span), TPlanReuse::Cached(record.Revision));
    }

    void ReplyError(const TActorId& sender, const TString& uid, Ydb::StatusIds::StatusCode status,
        const TIssues& issues, const TActorContext& ctx, ui64 cookie, NLWTrace::TOrbit orbit, NWilson::TSpan span)
    {
        LWTRACK(KqpCompileServiceReplyError, orbit);
        Reply(sender, TKqpCompileResult::Make(uid, status, issues, ETableReadType::Other), TKqpStatsCompile{}, ctx, cookie, std::move(orbit), std::move(span));
    }

    void ReplyInternalError(const TActorId& sender, const TString& uid, const TString& message,
        const TActorContext& ctx, ui64 cookie, NLWTrace::TOrbit orbit, NWilson::TSpan span)
    {
        NYql::TIssue issue(NYql::TPosition(), TStringBuilder() << "Internal error during query compilation.");
        issue.AddSubIssue(MakeIntrusive<TIssue>(NYql::TPosition(), message));

        LWTRACK(KqpCompileServiceReplyInternalError, orbit);
        ReplyError(sender, uid, Ydb::StatusIds::INTERNAL_ERROR, {issue}, ctx, cookie, std::move(orbit), std::move(span));
    }

    static void LogException(const TString& scope, const TActorId& sender, const std::exception& e,
        const TActorContext& ctx)
    {
        YDB_LOG_CRIT_CTX(ctx, "Exception",
            {"scope", scope},
            {"sender", sender},
            {"message", e.what()});
    }

private:
    TKqpQueryCachePtr QueryCache;
    const bool CompileCacheV2;
    NActors::TTrivialLogThrottler GraphRejectionLog{TDuration::Minutes(1)};
    std::shared_ptr<TKqpPeepholeCache> PeepholeCache;
    EDatabaseType DatabaseType = EDatabaseType::Unknown;
    bool DatabaseTypeCheckScheduled = false;
    TDuration DatabaseTypeRetryDelay = TDuration::Seconds(1);

    TTableServiceConfig TableServiceConfig;
    struct TActiveColumnExpressionValidation {
        ui64 Cookie;
        TActorId Worker = {};
        ui64 AssignmentGeneration = 0;
    };
    THashMap<TActorId, TActiveColumnExpressionValidation> ActiveColumnExpressionValidations;
    TString ServingComputeDatabase;
    ui64 ServingComputeDatabaseGeneration = 0;
    std::shared_ptr<const NPathAliasing::TPathNormalizer> PathNormalizer;

    ui64 ConfigGeneration = 0;
    ui64 TtlSchedule = 0;
    TQueryServiceConfig QueryServiceConfig;
    TKqpSettings::TConstPtr KqpSettings;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;
    TIntrusivePtr<TKqpCounters> Counters;
    THolder<IQueryReplayBackend> QueryReplayBackend;

    TKqpRequestsQueue RequestsQueue;
    TColumnExpressionValidationQueue ValidationQueue;
    TInstant ScheduledValidationDeadline = TInstant::Max();
    TSchedulerCookieHolder ValidationDeadlineCookie;
    std::shared_ptr<IQueryReplayBackendFactory> QueryReplayFactory;
    std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;

};


void TQueryCacheView::TEntry::SerializeTo(NKikimrKqp::TCompileCacheQueryInfo* to) const {
    if (const auto* plan = std::get_if<TKqpCompileResult::TConstPtr>(&Info)) {
        (*plan)->SerializeTo(to, LastTouched.MicroSeconds());
        if (AccessCount) {
            to->SetAccessCount(*AccessCount);
        }
    } else {
        const auto& info = *std::get<std::shared_ptr<const TQuerySourceInfo>>(Info);
        SerializeCompileCacheQuery(to, info.Uid, &info.Query, info.CompiledAt, info.Duration,
            info.Issues, info.CompileMeta, AccessCount.value(), LastTouched.MicroSeconds());
    }
}

void TQueryCacheView::Clear() {
    Entries_.clear();
    Index_.clear();
}

void TQueryCacheView::Insert(const TString& uid, const TKqpCompileResult::TConstPtr& compileResult, TInstant now) {
    Y_ABORT_UNLESS(compileResult, "Cache view insert: null CompileResult");
    auto [it, inserted] = Index_.emplace(uid, static_cast<ui32>(Entries_.size()));
    Y_ABORT_UNLESS(inserted, "Cache view insert: duplicate uid");

    Entries_.push_back(TEntry{compileResult, now});
}

void TQueryCacheView::Erase(const TString& uid) {
    auto it = Index_.find(uid);
    if (it == Index_.end()) {
        return;
    }
    const ui32 pos = it->second;
    const ui32 last = static_cast<ui32>(Entries_.size() - 1);

    if (pos != last) {
        Entries_[pos] = Entries_[last];
        const TString& movedUid = Entries_[pos].GetUid();
        Index_[movedUid] = pos;
    }
    Entries_.pop_back();
    Index_.erase(it);
}

void TQueryCacheView::Touch(const TString& uid, TInstant now) {
    auto it = Index_.find(uid);
    if (it == Index_.end()) {
        return;
    }
    Entries_[it->second].LastTouched = now;
}

TVector<TQueryCacheView::TEntry> TQueryCacheView::ListEntries() const {
    return Entries_;
}



// QueryCache

TQueryCachePublication TKqpQueryCacheV1::Publish(const TKqpCompileResult::TConstPtr& result, const TQueryCacheWrite& write) {
    if (std::holds_alternative<TCacheKeep>(write)) {
        return {};
    }
    TGuard<TAdaptiveLock> guard(Lock);
    const TQueryCacheKey key = result->Uid;
    auto it = Index.find(key);
    if (it != Index.end()) {
        ReplaceLocked(const_cast<TItem&>(*it), result);
        return {.Record = result, .Outcome = ECachePublication::Replaced};
    }
    if (!std::holds_alternative<TCacheInsert>(write)) {
        return {};
    }
    const auto ts = TInstant::Now();
    InsertQuery(result);
    return {.Record = result, .Outcome = ECachePublication::Inserted, .Evicted = InsertLocked(key, {result, TAppData::TimeProvider->Now() + Ttl}, ts)};
}

bool TKqpQueryCacheV1::PublishGenericPlan(const TGenericPlanPtr& plan) {
    const auto bytes = plan->ByteSize();
    const TQueryCacheKey key = plan->Key;
    TGuard<TAdaptiveLock> guard(Lock);
    if (!SupportsGenericPlans()) {
        return false;
    }
    if (auto it = Index.find(key); it != Index.end()) {
        List.Erase(&const_cast<TItem&>(*it));
        ForgetLocked(*it);
    }
    IncBytes(bytes);
    return InsertLocked(key, {plan, TAppData::TimeProvider->Now() + Ttl});
}

TGenericPlanFuture TKqpQueryCacheV1::FindOrStartGenericPlanBuild(const TGenericPlanKey& key,
    const TVector<TGenericPlanTableStats>& sizes, TGenericPlanBuild& build)
{
    build.Finish({});
    TGuard<TAdaptiveLock> guard(Lock);
    if (auto it = Index.find(TQueryCacheKey(key)); it != Index.end()) {
        auto& item = const_cast<TItem&>(*it);
        const auto& plan = std::get<TGenericPlanPtr>(item.Value.Body);
        if (TGenericPlanTableStats::MayMatch(sizes, plan->Sizes)) {
            item.Value.ExpiredAt = TAppData::TimeProvider->Now() + Ttl;
            List.Promote(&item);
            return NThreading::MakeFuture(plan);
        }
    }
    return GenericBuilds.JoinOrStartLocked(key, sizes, build);
}

void TKqpQueryCacheV1::EraseIfCurrent(const TGenericPlan& candidate) {
    TGuard<TAdaptiveLock> guard(Lock);
    auto it = Index.find(TQueryCacheKey(candidate.Key));
    if (it != Index.end() && std::get<TGenericPlanPtr>(it->Value.Body).get() == &candidate) {
        List.Erase(&const_cast<TItem&>(*it));
        ForgetLocked(*it);
    }
}

bool TKqpQueryCacheV1::InsertLocked(const TQueryCacheKey& key, TCacheEntry entry, TInstant touchedAt) {
    auto [it, inserted] = Index.emplace(key, std::move(entry));
    Y_ABORT_UNLESS(inserted);
    auto* victim = List.Insert(&const_cast<TItem&>(*it));
    if (const auto* result = std::get_if<TKqpCompileResult::TConstPtr>(&it->Value.Body)) {
        CacheView.Insert((*result)->Uid, *result, touchedAt);
        IncBytes((*result)->PreparedQuery->ByteSize());
    }
    if (victim) {
        ForgetLocked(*victim);
        return true;
    }
    Y_ABORT_UNLESS(List.GetSize() == Index.size());
    return false;
}

void TKqpQueryCacheV1::ForgetLocked(const TItem& unlinked) {
    const auto& entry = unlinked.Value;
    if (auto* plan = std::get_if<TGenericPlanPtr>(&entry.Body)) {
        DecBytes((*plan)->ByteSize());
    } else {
        const auto& result = *std::get<TKqpCompileResult::TConstPtr>(entry.Body);
        DecBytes(result.PreparedQuery->ByteSize());
        CacheView.Erase(result.Uid);
        EraseQueryIndex(result);
    }
    Index.erase(unlinked);
    Y_ABORT_UNLESS(List.GetSize() == Index.size());
}

void TKqpQueryCacheV1::AttachReplayMessage(const TString uid, TString replayMessage) {
    TGuard<TAdaptiveLock> guard(Lock);

    auto it = Index.find(TQueryCacheKey(uid));
    if (it != Index.end()) {
        TItem* item = &const_cast<TItem&>(*it);
        DecBytes(item->Value.ReplayMessage.size());
        item->Value.ReplayMessage = replayMessage;
        auto ts = TInstant::Now();
        item->Value.LastReplayTime = ts;
        CacheView.Touch(uid, ts);
        IncBytes(replayMessage.size());
    }
}

TString TKqpQueryCacheV1::ReplayMessageByUid(const TString uid, TDuration timeout) {
    TGuard<TAdaptiveLock> guard(Lock);

    auto it = Index.find(TQueryCacheKey(uid));
    if (it != Index.end()) {
        TInstant& lastReplayTime = const_cast<TItem&>(*it).Value.LastReplayTime;
        TInstant now = TInstant::Now();
        if (lastReplayTime + timeout < now) {
            lastReplayTime = now;
            CacheView.Touch(uid, now);
            return it->Value.ReplayMessage;
        }
    }
    return "";
}

TKqpCompileResult::TConstPtr TKqpQueryCacheV1::FindByUidImpl(const TString& uid, bool promote, std::optional<bool> disablePgCompatibility) {
    auto it = Index.find(TQueryCacheKey(uid));
    if (it != Index.end()) {
        TItem* item = &const_cast<TItem&>(*it);
        const auto& result = std::get<TKqpCompileResult::TConstPtr>(item->Value.Body);
        if (disablePgCompatibility && result->Query->DisablePgCompatibility() != *disablePgCompatibility) {
            return nullptr;
        }
        if (promote) {
            auto ts = TAppData::TimeProvider->Now();
            item->Value.ExpiredAt = ts + Ttl;
            List.Promote(item);
            CacheView.Touch(uid, ts);
        }

        return result;
    }

    return nullptr;
}

TKqpCompileResult::TConstPtr TKqpQueryCacheV1::FindByQueryImpl(const TKqpQueryId& query, bool promote) {
    auto uid = QueryIndex.FindPtr(query);
    if (!uid) {
        return nullptr;
    }

    return FindByUidImpl(*uid, promote);
}

bool TKqpQueryCacheV1::EraseByUidImpl(const TString& uid) {
    auto it = Index.find(TQueryCacheKey(uid));
    if (it == Index.end()) {
        return false;
    }

    TItem* item = &const_cast<TItem&>(*it);
    List.Erase(item);
    DecBytes(item->Value.ReplayMessage.size());
    ForgetLocked(*item);
    return true;
}

void TKqpQueryCacheV1::ReplaceLocked(TItem& item, const TKqpCompileResult::TConstPtr& compileResult) {
    const auto& previous = *std::get<TKqpCompileResult::TConstPtr>(item.Value.Body);
    if (*previous.Query != *compileResult->Query) {
        // Preserve the existing text lookup when this prepared UID changes mode.
        QueryIndex.try_emplace(*compileResult->Query, compileResult->Uid);
        EraseQueryIndex(previous);
        DecBytes(previous.PreparedQuery->ByteSize());
        IncBytes(compileResult->PreparedQuery->ByteSize());
    }
    CacheView.Erase(previous.Uid);
    item.Value.Body = compileResult;
    CacheView.Insert(compileResult->Uid, compileResult, TInstant::Now());
}

TQueryCacheRead TKqpQueryCacheV1::Lookup(const TQueryCacheLookupKey& key, const TQueryCacheReadOptions& options) {
    TGuard<TAdaptiveLock> guard(Lock);
    auto plan = key.Uid ? FindByUidImpl(*key.Uid, options.Promote, key.DisablePgCompatibility)
                        : FindByQueryImpl(*key.Query, options.Promote);
    TQueryCacheRead read{plan, SizeImpl(), BytesImpl()};
    if (plan && !options.Accept(read.Record)) {
        read.Record = {};
        return read;
    }
    // V1 attributes a hit or a true miss in the same critical section as the lookup.
    if (options.Warmup == EWarmupAttributionMode::Warmup && plan) {
        MarkWarmupInsertLocked(plan->Uid);
    } else if (options.Warmup == EWarmupAttributionMode::Client && !WarmupAccountingIsNoopFast()) {
        read.CountWarmup = plan ? TryConsumeWarmupHitImpl(plan->Uid) : ShouldCountWarmupMissImpl();
    }
    return read;
}

TQueryCacheRecord LookupCachedQuery(TKqpQueryCache& cache, const TMaybe<TString>& uid,
    TMaybe<TKqpQueryId>& query, const TQueryCacheLookupContext& request)
{
    if (!uid) {
        Y_ENSURE(query);
        query->SetDisablePgCompatibility(request.DisablePgCompatibility);
        if (query->UserSid().empty()) {
            query->SetUserSid(request.UserSid);
        } else {
            Y_ENSURE(query->UserSid() == request.UserSid);
        }
        YDB_LOG_DEBUG_CTX(request.ActorContext, "Try to find query by queryId", {"queryId", query->SerializeToString()});
    } else {
        request.Counters->ReportCompileRequestGet(request.DbCounters);
    }

    const bool hasTempTables = request.TempTables && !request.TempTables->TempTables.empty();
    std::optional<TString> rejectedOwnerSid;
    const auto accept = [&](const TQueryCacheRecord& record) {
        if (hasTempTables && record.HasTempTablesNameClashes(request.TempTables)) {
            return false;
        }
        if (uid && record.GetQuery().UserSid() != request.UserSid) {
            rejectedOwnerSid.emplace(record.GetQuery().UserSid());
            return false;
        }
        return true;
    };
    auto read = cache.Lookup({uid.Get(), query.Get(), request.DisablePgCompatibility},
        {request.Promote, request.Warmup, hasTempTables, accept});
    if (rejectedOwnerSid) {
        YDB_LOG_NOTICE_CTX(request.ActorContext, "Non-matching user sid for query",
            {"sender", request.Sender}, {"queryUid", *uid},
            {"expectedSid", *rejectedOwnerSid}, {"actualSid", request.UserSid});
    }
    const bool countsAccesses = cache.CountsAccesses();
    if (!countsAccesses) {
        *request.Counters->CompileQueryCacheSize = read.Entries;
        *request.Counters->CompileQueryCacheBytes = read.Bytes;
    }
    if (auto plan = read.Record.GetPlan()) {
        if (countsAccesses) {
            cache.ReportLookup(request.DbCounters, true);
        } else {
            request.Counters->ReportQueryCacheHit(request.DbCounters, true);
        }
        if (read.CountWarmup) {
            request.Counters->WarmupHitsInWindow->Inc();
            request.Counters->WarmupSavedCompileMs->Add(plan->CompilationDuration.MilliSeconds());
        }
        YDB_LOG_DEBUG_CTX(request.ActorContext, "Served query from cache",
            {"sender", request.Sender}, {"queryUid", plan->Uid});
    } else if (read.CountWarmup) {
        request.Counters->WarmupMissesInWindow->Inc();
    }
    return read.Record;
}

TVector<TQueryCacheView::TEntry> TKqpQueryCacheV1::ListEntries() const {
    TGuard<TAdaptiveLock> guard(Lock);
    return CacheView.ListEntries();
}

size_t TKqpQueryCacheV1::EraseExpiredQueries() {
    TGuard<TAdaptiveLock> guard(Lock);

    auto prevSize = SizeImpl();

    auto now = TAppData::TimeProvider->Now();
    while (List.GetSize() && List.GetOldest()->Value.ExpiredAt <= now) {
        auto* oldest = List.GetOldest();
        List.Erase(oldest);
        DecBytes(oldest->Value.ReplayMessage.size());
        ForgetLocked(*oldest);
    }

    Y_ABORT_UNLESS(List.GetSize() == Index.size());
    return prevSize - SizeImpl();
}

void TKqpQueryCacheV1::Clear() {
    TGuard<TAdaptiveLock> guard(Lock);

    List = TList(List.GetMaxSize());
    Index.clear();
    QueryIndex.clear();
    ByteSize = 0;
    CacheView.Clear();
    WarmupPendingHitUids.clear();
    WarmupWindowStart = TInstant::Zero();
    WarmupWindowOpened = false;
    AtomicSet(WarmupWindowClosedAtomic, 0);
    AtomicSet(WarmupHasPendingAtomic, 0);
}

void TKqpQueryCacheV1::MarkWarmupInsert(const TString& uid) {
    if (AtomicGet(WarmupWindowClosedAtomic)) {
        return;
    }
    TGuard<TAdaptiveLock> guard(Lock);
    MarkWarmupInsertLocked(uid);
}

void TKqpQueryCacheV1::MarkWarmupInsertLocked(const TString& uid) {
    if (AtomicGet(WarmupWindowClosedAtomic)) {
        return;
    }
    WarmupPendingHitUids.insert(uid);
    AtomicSet(WarmupHasPendingAtomic, 1);
}

bool TKqpQueryCacheV1::RefreshWarmupWindowStateImpl() {
    if (AtomicGet(WarmupWindowClosedAtomic)) {
        return false;
    }
    if (!WarmupWindowOpened) {
        if (WarmupPendingHitUids.empty()) {
            return false;
        }
        WarmupWindowOpened = true;
        WarmupWindowStart = TAppData::TimeProvider->Now();
        return true;
    }
    if (TAppData::TimeProvider->Now() - WarmupWindowStart >= WarmupObservationWindow) {
        WarmupWindowOpened = false;
        AtomicSet(WarmupWindowClosedAtomic, 1);
        WarmupPendingHitUids.clear();
        return false;
    }
    return true;
}

void TKqpQueryCacheV1::EraseQueryIndex(const TKqpCompileResult& compileResult) {
    auto it = QueryIndex.find(*compileResult.Query);
    if (it != QueryIndex.end() && it->second == compileResult.Uid) {
        QueryIndex.erase(it);
    }
}

void TKqpQueryCacheV1::InsertQuery(const TKqpCompileResult::TConstPtr& compileResult) {
    Y_ENSURE(compileResult->Query);
    auto& query = *compileResult->Query;

    YQL_ENSURE(compileResult->PreparedQuery);

    auto queryIt = QueryIndex.emplace(query, compileResult->Uid);
    if (!queryIt.second) {
        EraseByUidImpl(compileResult->Uid);
        QueryIndex.erase(query);
    }
    Y_ENSURE(queryIt.second);
}

//

bool TQueryCacheRecord::HasTempTablesNameClashes(const TKqpTempTablesState::TConstPtr& tables) const {
    if (!tables || tables->TempTables.empty()) {
        return false;
    }
    if (const auto* source = GetSource()) {
        return AnyOf(source->Info->TablePaths, [&](const TString& path) {
            return tables->TempTables.contains(path);
        });
    }
    return NKqp::HasTempTablesNameClashes(GetPlan(), tables);
}

bool HasTempTablesNameClashes(
    TKqpCompileResult::TConstPtr compileResult,
    TKqpTempTablesState::TConstPtr tempTablesState,
    bool withSessionId)
{
    if (!compileResult) {
        return false;
    }
    if (!compileResult->PreparedQuery) {
        return false;
    }

    return compileResult->PreparedQuery->HasTempTables(tempTablesState, withSessionId);
}

IActor* CreateKqpCompileService(
    TKqpQueryCachePtr queryCache, bool compileCacheV2,
    const TTableServiceConfig& tableServiceConfig, const TQueryServiceConfig& queryServiceConfig,
    const TKqpSettings::TConstPtr& kqpSettings, TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
    std::shared_ptr<IQueryReplayBackendFactory> queryReplayFactory,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup)
{
    return new TKqpCompileService(
        std::move(queryCache), compileCacheV2,
        tableServiceConfig, queryServiceConfig, kqpSettings, moduleResolverState, counters,
                                  std::move(queryReplayFactory), federatedQuerySetup);
}

} // namespace NKqp
} // namespace NKikimr
