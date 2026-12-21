#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/ut/common/kqp_compile_cache_helpers.h>
#include <ydb/core/kqp/compile_service/kqp_compile_service.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>

#include <ydb/library/testlib/helpers.h>

#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/size_literals.h>

namespace NKikimr::NKqp {

namespace {

// TKqpQueryCache reads TAppData::TimeProvider; the fixture swaps it for a manual clock.
class TManualClock : public ITimeProvider {
public:
    TInstant Now() override {
        return Current;
    }

    void Advance(TDuration delta) {
        Current += delta;
    }

private:
    TInstant Current = TInstant::Seconds(1000);
};

struct TClockFixture {
    TClockFixture()
        : Clock(MakeIntrusive<TManualClock>())
        , Saved(TAppData::TimeProvider)
    {
        TAppData::TimeProvider = Clock;
    }

    ~TClockFixture() {
        TAppData::TimeProvider = Saved;
    }

    TIntrusivePtr<TManualClock> Clock;
    TIntrusivePtr<ITimeProvider> Saved;
};

TKqpQueryId MakeQueryId(const TString& text) {
    return TKqpQueryId("db", "/Root", "", "user@builtin", text,
        TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, TGUCSettings());
}

// `planBytes` controls PreparedQuery->ByteSize(), the unit the cache accounts in Bytes().
TKqpCompileResult::TConstPtr MakeResult(const TString& uid, const TString& text, size_t planBytes = 16) {
    auto result = TKqpCompileResult::Make(uid, Ydb::StatusIds::SUCCESS, NYql::TIssues(), ETableReadType::Other,
        TDuration::Zero(), MakeQueryId(text));
    auto* proto = new NKikimrKqp::TPreparedQuery();
    proto->SetText(TString(planBytes, 'x'));
    result->PreparedQuery = std::make_shared<TPreparedQueryHolder>(proto, nullptr, /*noFillTables=*/true);
    return result;
}

ui64 PlanBytes(const TKqpCompileResult::TConstPtr& result) {
    return result->PreparedQuery->ByteSize();
}

TGenericPlanPtr MakeGenericPlan(const TString& text, TVector<TGenericPlanTableStats> sizes = {}, ui64 generation = 0) {
    return std::make_shared<TGenericPlan>(TGenericPlan{
        .Key = TGenericPlanKey("context", false, generation, text),
        .Sizes = std::move(sizes),
        .PreparedQuery = {},
        .FixedTables = {},
        .AllowCache = false,
        .CommandTagName = {},
    });
}

TVector<TString> ListedUids(const TKqpQueryCache& cache) {
    TVector<TString> uids;
    for (const auto& entry : cache.ListEntries()) {
        uids.push_back(entry.GetUid());
    }
    Sort(uids);
    return uids;
}

TInstant LastTouched(const TKqpQueryCache& cache, const TString& uid) {
    for (const auto& entry : cache.ListEntries()) {
        if (entry.GetUid() == uid) {
            return entry.LastTouched;
        }
    }
    return TInstant::Zero();
}

// The sys view row of `uid`, built the way the sys view builds it.
NKikimrKqp::TCompileCacheQueryInfo Row(const TKqpQueryCache& cache, const TString& uid) {
    NKikimrKqp::TCompileCacheQueryInfo row;
    for (const auto& entry : cache.ListEntries()) {
        if (entry.GetUid() == uid) {
            entry.SerializeTo(&row);
        }
    }
    return row;
}

TPreCboGraphPtr MakePreCboGraph(ui64 bytes) {
    return std::make_shared<const NTest::TFakePreCboGraph>(bytes);
}

// LookupCachedQuery needs a TActorContext, so each call runs inside a one-shot actor.
class TCallInActor : public NActors::TActorBootstrapped<TCallInActor> {
public:
    TCallInActor(std::function<void(const TActorContext&)> call, NActors::TActorId done)
        : Call(std::move(call))
        , Done(done)
    {}

    void Bootstrap(const TActorContext& ctx) {
        Call(ctx);
        Send(Done, new NActors::TEvents::TEvWakeup());
        PassAway();
    }

private:
    std::function<void(const TActorContext&)> Call;
    NActors::TActorId Done;
};

// A bare actor runtime that knows the KQP log components: lookup logs through the actor context.
class TKqpLogRuntime : public NActors::TTestActorRuntimeBase {
public:
    TKqpLogRuntime() {
        InitNodes();
        AppendToLogSettings(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
            NKikimrServices::EServiceKikimr_Name<NActors::NLog::EComponent>);
        IsInitialized = true;
    }
};

struct TLookupFixture {

    TQueryCacheRecord ByText(TKqpQueryCache& cache, const TString& text, const TString& userSid,
        TKqpTempTablesState::TConstPtr tempTables = nullptr,
        EWarmupAttributionMode mode = EWarmupAttributionMode::None)
    {
        return Run(cache, Nothing(), MakeQueryId(text), userSid, std::move(tempTables), mode);
    }

    TQueryCacheRecord ByUid(TKqpQueryCache& cache, const TString& uid, const TString& userSid,
        TKqpTempTablesState::TConstPtr tempTables = nullptr)
    {
        return Run(cache, uid, Nothing(), userSid, std::move(tempTables));
    }

    TQueryCacheRecord Run(TKqpQueryCache& cache, TMaybe<TString> uid, TMaybe<TKqpQueryId> query,
        const TString& userSid, TKqpTempTablesState::TConstPtr tempTables,
        EWarmupAttributionMode mode = EWarmupAttributionMode::None)
    {
        TQueryCacheRecord record;
        const NActors::TActorId done = Runtime.AllocateEdgeActor();
        Runtime.Register(new TCallInActor([&](const TActorContext& ctx) {
            TKqpDbCountersPtr dbCounters;
            record = LookupCachedQuery(cache, uid, query, {true, true, userSid, tempTables, Counters, dbCounters, done, ctx, mode});
        }, done));
        Runtime.GrabEdgeEvent<NActors::TEvents::TEvWakeup>(done);
        return record;
    }

    TKqpLogRuntime Runtime;
    ::NMonitoring::TDynamicCounterPtr Root = MakeIntrusive<::NMonitoring::TDynamicCounters>();
    TIntrusivePtr<TKqpCounters> Counters = MakeIntrusive<TKqpCounters>(Root);
};

} // namespace

Y_UNIT_TEST_SUITE(KqpQueryCache) {

    Y_UNIT_TEST_TWIN(LookupCountersHaveOneOwner, V2) {
        TClockFixture clock;
        TLookupFixture lookup;
        // Give the caller and cache different counters so a hit attributed to the wrong one is visible.
        auto root = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto counters = MakeIntrusive<TKqpCounters>(root);
        auto cache = CreateKqpQueryCache(V2, 1, TDuration::Zero(), counters);
        cache->Publish(MakeResult("p", "SELECT 1"), {.OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(lookup.ByText(*cache, "SELECT 1", "user@builtin").GetPlan());
        const auto hits = [](const auto& group) {
            return GetServiceCounters(group, "ydb")->GetNamedCounter("name", "table.query.compilation.cache_hits", true)->Val();
        };
        UNIT_ASSERT_VALUES_EQUAL(hits(root), V2 ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(hits(lookup.Root), V2 ? 0 : 1);
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheSize->Val(), V2 ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->CompileQueryCacheSize->Val(), V2 ? 0 : 1);
    }

    Y_UNIT_TEST_TWIN(EntriesAndIndexes, V2) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(V2, /*size=*/2, TDuration::Minutes(1));
        TKqpQueryCache& cache = *cacheHolder;
        auto a = MakeResult("a", "SELECT 1", 10);
        auto b = MakeResult("b", "SELECT 2", 20);
        auto c = MakeResult("c", "SELECT 3", 30);

        // An insert is found by uid and by text, and is accounted in bytes and the listing.
        UNIT_ASSERT(!cache.Publish(a, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT(!cache.Publish(b, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), a);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 2"), false), b);
        UNIT_ASSERT(!cache.FindByUid("missing", false));
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 4"), false));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a) + PlanBytes(b));
        UNIT_ASSERT_EQUAL(ListedUids(cache), (TVector<TString>{"a", "b"}));

        // A promoting lookup moves `a` up and stamps it in the listing, so the overflow evicts `b`
        // together with its text mapping.
        clock.Clock->Advance(TDuration::Seconds(1));
        UNIT_ASSERT(cache.FindByUid("a", /*promote=*/true));
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(cache, "a"), clock.Clock->Now());
        UNIT_ASSERT(cache.Publish(c, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT(!cache.FindByUid("b", false));
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 2"), false));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a) + PlanBytes(c));
        UNIT_ASSERT_EQUAL(ListedUids(cache), (TVector<TString>{"a", "c"}));

        // Erase drops the entry with its text mapping and bytes; a second erase is a no-op.
        UNIT_ASSERT(cache.EraseByUid("c"));
        UNIT_ASSERT(!cache.EraseByUid("c"));
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 3"), false));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a));

        // Clear drops everything and leaves a reusable cache.
        cache.Clear();
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 0);
        UNIT_ASSERT(cache.ListEntries().empty());
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 1"), false));
        auto first = MakeResult("u1", "SELECT 1", 10);
        UNIT_ASSERT(!cache.Publish(first, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), first);

        if (!V2) {
            return;   // V1 throws on a second entry for the same text and does not re-account Replace
        }

        // The new UID takes text lookup. The original UID remains executable.
        auto second = MakeResult("u2", "SELECT 1", 30);
        UNIT_ASSERT(!cache.Publish(second, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
        UNIT_ASSERT_EQUAL(cache.FindByUid("u1", false), first);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), second);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(first) + PlanBytes(second));
        UNIT_ASSERT(cache.EraseByUid("u1"));

        // Reinserting the same uid replaces the entry without losing the text mapping.
        auto third = MakeResult("u2", "SELECT 1", 50);
        UNIT_ASSERT(!cache.Publish(third, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), third);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(third));

        // Replace with the same text swaps the plan in place and re-accounts it; an unknown uid is a no-op.
        auto replaced = MakeResult("u2", "SELECT 1", 70);
        cache.Publish(replaced, {.OnMiss = ECacheMissPolicy::Skip});
        cache.Publish(MakeResult("missing", "SELECT 2"));
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), replaced);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(replaced));

        // Replace with another text under the same uid moves the text mapping.
        auto moved = MakeResult("u2", "SELECT 5", 40);
        cache.Publish(moved, {.OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 1"), false));
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 5"), false), moved);
        UNIT_ASSERT_EQUAL(cache.FindByUid("u2", false), moved);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(moved));
    }

    Y_UNIT_TEST_TWIN(GenericPlansShareQueryLru, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 2, TDuration::Minutes(1));
        const auto first = MakeResult("a", "SELECT 1");
        const auto second = MakeResult("b", "SELECT 2");
        const auto plan = MakeGenericPlan("a", {{4, 100}});
        UNIT_ASSERT(!cache->PublishGenericPlan(plan));
        cache->Publish(first, {.OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(first) + plan->ByteSize());
        if (V2) {
            // V1 does not deduct replay bytes on LRU eviction.
            cache->AttachReplayMessage("a", "replay");
        }
        UNIT_ASSERT_EQUAL(ListedUids(*cache), TVector<TString>{"a"});

        // A hit on the generic plan makes the UID the victim, including its replay and text index.
        TGenericPlanBuild build;
        UNIT_ASSERT_EQUAL(cache->FindOrStartGenericPlanBuild(plan->Key, {{6, 150}}, build).GetValue(), plan);
        UNIT_ASSERT(cache->Publish(second, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT(!cache->LookupByUid("a", false));
        UNIT_ASSERT(!cache->LookupByQuery(*first->Query, false));
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(second) + plan->ByteSize());

        // An incompatible lookup must leave the generic plan at the eviction end.
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {{64, 1600}}, build).Initialized());
        UNIT_ASSERT(cache->Publish(first, {.OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, plan->Sizes, build).Initialized());
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(first) + PlanBytes(second));
        UNIT_ASSERT(cache->PublishGenericPlan(plan));
        UNIT_ASSERT(!cache->LookupByQuery(*second->Query, false));
        UNIT_ASSERT_EQUAL(ListedUids(*cache), TVector<TString>{"a"});
    }

    Y_UNIT_TEST_TWIN(GenericPlanReplacementExpiryAndClear, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 2, TDuration::Seconds(10));
        const auto old = MakeGenericPlan("SELECT 1");
        const auto plan = MakeGenericPlan("SELECT 1", {{4, 100}});
        cache->PublishGenericPlan(old);
        UNIT_ASSERT(!cache->PublishGenericPlan(plan));
        cache->EraseIfCurrent(*old);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), plan->ByteSize());
        TGenericPlanBuild build;
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_EQUAL(cache->FindOrStartGenericPlanBuild(plan->Key, plan->Sizes, build).GetValue(), plan);
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 0);
        clock.Clock->Advance(TDuration::Seconds(5));
        if (V2) {
            UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, plan->Sizes, build).Initialized());
            UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 0);

        cache->PublishGenericPlan(plan);
        cache->EraseIfCurrent(*plan);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 0);
        cache->PublishGenericPlan(plan);
        cache->Clear();
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 0);
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, plan->Sizes, build).Initialized());
    }

    Y_UNIT_TEST_TWIN(GenericPlanWaitersShareCompatibleBuild, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 2, TDuration::Minutes(1));
        const auto plan = MakeGenericPlan("SELECT 1", {{4, 100}});
        TGenericPlanBuild owner, waiter, other;
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, plan->Sizes, owner).Initialized());
        const auto waiting = cache->FindOrStartGenericPlanBuild(plan->Key, {{6, 150}}, waiter);
        UNIT_ASSERT(waiting.Initialized() && !waiting.HasValue());
        const TVector<TGenericPlanTableStats> large{{64, 1600}};
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, large, other).Initialized());
        const auto failed = cache->FindOrStartGenericPlanBuild(plan->Key, large, waiter);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 0);
        cache->PublishGenericPlan(plan);
        owner.Finish(plan);
        UNIT_ASSERT(waiting.HasValue() && waiting.GetValue() == plan);

        // A config change isolates the next generation while the previous build still has waiters.
        cache->Clear();
        const auto next = MakeGenericPlan("SELECT 1", large, 1);
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(next->Key, large, owner).Initialized());
        other.Finish({});
        UNIT_ASSERT(failed.HasValue() && !failed.GetValue());
    }

    Y_UNIT_TEST_TWIN(GenericPlanDoesNotEvictPrepareAtZeroCapacity, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 0, TDuration::Minutes(1));
        const auto prepared = MakeResult("a", "SELECT 1");
        cache->Publish(prepared, {.OnMiss = ECacheMissPolicy::InsertPrepared});
        const auto plan = MakeGenericPlan("SELECT 1");
        TGenericPlanBuild owner, waiter;
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {}, owner).Initialized());
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {}, waiter).Initialized());
        UNIT_ASSERT(!cache->PublishGenericPlan(plan));
        UNIT_ASSERT_EQUAL(cache->FindByUid("a", false), prepared);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(prepared));
    }

    Y_UNIT_TEST_TWIN(ZeroSize, V2) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(V2, /*size=*/0, TDuration::Zero());
        TKqpQueryCache& cache = *cacheHolder;
        cache.Publish(MakeResult("a", "SELECT 1"), {.OnMiss = ECacheMissPolicy::Insert});
        cache.Publish(MakeResult("b", "SELECT 2"), {.OnMiss = ECacheMissPolicy::Insert});
        if (V2) {
            // Automatic insertion is disabled at zero capacity.
            UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
            UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 2"), false));
        } else {
            // V1 keeps one entry: TLRUList never evicts its last item.
            UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
            UNIT_ASSERT(cache.FindByQuery(MakeQueryId("SELECT 2"), false));
        }

        // New limits apply at once: a capacity evicts the least recent entries, zero turns automatic
        // insertion and the text index off again.
        cache.Configure(2, TDuration::Zero());
        for (const TString uid : {"c", "d", "e"}) {
            cache.Publish(MakeResult(uid, "SELECT " + uid), {.OnMiss = ECacheMissPolicy::Insert});
        }
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
        UNIT_ASSERT(cache.FindByQuery(MakeQueryId("SELECT e"), false));
        cache.Configure(0, TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(bool(cache.FindByQuery(MakeQueryId("SELECT e"), false)), !V2);
    }

    Y_UNIT_TEST(SkippedPublicationDoesNotMeasurePlan) {
        TClockFixture clock;
        auto result = TKqpCompileResult::Make("u", Ydb::StatusIds::SUCCESS, NYql::TIssues(), ETableReadType::Other,
            TDuration::Zero(), MakeQueryId("SELECT 1"));
        auto* proto = new NKikimrKqp::TPreparedQuery();
        proto->SetText("SELECT 1");
        result->PreparedQuery = std::make_shared<TPreparedQueryHolder>(proto, nullptr, /*noFillTables=*/true);

        auto disabled = CreateKqpQueryCache(true, 0, TDuration::Zero());
        auto enabled = CreateKqpQueryCache(true, 1, TDuration::Zero());
        disabled->Publish(result, {.OnMiss = ECacheMissPolicy::Insert});
        enabled->Publish(result, {.OnMiss = ECacheMissPolicy::Skip});
        // Protobuf records the serialized size when ByteSize() visits the message.
        UNIT_ASSERT_VALUES_EQUAL(proto->GetCachedSize(), 0);
        disabled->Publish(result, {.OnMiss = ECacheMissPolicy::InsertPrepared});
        UNIT_ASSERT_GT(proto->GetCachedSize(), 0);
    }

    // V2 only: V1 serves expired entries until the sweep and reads the wall clock for replay.
    Y_UNIT_TEST(TtlSweepDropsExpiredAndPromoteExtends) {
        constexpr bool V2 = true;
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(V2, /*size=*/10, TDuration::Seconds(10));
        TKqpQueryCache& cache = *cacheHolder;

        auto a = MakeResult("a", "SELECT 1");
        auto b = MakeResult("b", "SELECT 2");
        cache.Publish(a, {.OnMiss = ECacheMissPolicy::Insert});
        cache.Publish(b, {.OnMiss = ECacheMissPolicy::Insert});

        // A promote at +5s pushes `a` to +15s; `b` still expires at +10s.
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT(cache.FindByUid("a", /*promote=*/true));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 0);

        // At +11s `b` is expired: a lookup misses and retires it. The next sweep still reports
        // that expiry, so eviction accounting does not lose it, and reports it only once.
        clock.Clock->Advance(TDuration::Seconds(6));
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 2"), false));
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a));
        UNIT_ASSERT_EQUAL(ListedUids(cache), TVector<TString>{"a"});
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 0);
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), a);

        // At +16s `a` is expired too; this time the sweep gets it first.
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 0);

        // A new TTL applies to the entries already stored; zero turns expiry off.
        cache.Publish(a, {.OnMiss = ECacheMissPolicy::Insert});
        cache.Configure(10, TDuration::Seconds(2));
        clock.Clock->Advance(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 1);
        cache.Publish(a, {.OnMiss = ECacheMissPolicy::Insert});
        cache.Configure(10, TDuration::Zero());
        clock.Clock->Advance(TDuration::Days(1));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 0);
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), a);
    }

    Y_UNIT_TEST_TWIN(AttachingReplayPreservesLruAndTtl, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 2, TDuration::Seconds(10));
        cache->Publish(MakeResult("a", "SELECT a"), {.OnMiss = ECacheMissPolicy::Insert});
        cache->Publish(MakeResult("b", "SELECT b"), {.OnMiss = ECacheMissPolicy::Insert});
        clock.Clock->Advance(TDuration::Seconds(5));
        cache->AttachReplayMessage("a", "replay a");
        cache->Publish(MakeResult("c", "SELECT c"), {.OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(!cache->FindByUid("a", false));

        const auto touched = LastTouched(*cache, "b");
        cache->AttachReplayMessage("b", "replay b");
        if (V2) {
            UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "b"), touched);
        }
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 1);
        UNIT_ASSERT(!cache->FindByUid("b", false));
        UNIT_ASSERT(cache->FindByUid("c", false));
    }

    Y_UNIT_TEST_TWIN(ReplayMessages, V2) {
        TClockFixture clock;
        // The TTL must outlive the replay timeouts below: fetching the replay message does not extend it.
        auto cacheHolder = CreateKqpQueryCache(V2, /*size=*/10, TDuration::Minutes(10));
        TKqpQueryCache& cache = *cacheHolder;

        auto a = MakeResult("a", "SELECT 1");
        cache.Publish(a, {.OnMiss = ECacheMissPolicy::Insert});

        // The attached message is counted in bytes and handed out at most once per timeout.
        const TString message = "replay-message";
        const auto timeout = TDuration::Seconds(30);
        cache.AttachReplayMessage("a", message);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a) + message.size());
        UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("missing", timeout), "");
        if (V2) {   // V1 times the replay hand-out by the wall clock, not by TimeProvider
            UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("a", timeout), "");   // just attached
            clock.Clock->Advance(timeout + TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("a", timeout), message);
            UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("a", timeout), "");   // within the timeout again
        }

        // Re-attaching swaps the accounted size, not adds to it.
        const TString shorter = "short";
        cache.AttachReplayMessage("a", shorter);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(a) + shorter.size());

        // Replace keeps the attached message and its accounting alongside the new plan.
        if (V2) {   // V1 does not re-account the plan on Replace
            auto recompiled = MakeResult("a", "SELECT 1", 48);
            cache.Publish(recompiled, {.OnMiss = ECacheMissPolicy::Skip});
            UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(recompiled) + shorter.size());
            clock.Clock->Advance(timeout + TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("a", timeout), shorter);
        }

        // Erase takes the message bytes with the entry.
        UNIT_ASSERT(cache.EraseByUid("a"));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 0);
    }
}

Y_UNIT_TEST_SUITE(KqpQueryCacheSnapshots) {

    Y_UNIT_TEST(GenericPlanAndPreCboShareCapacity) {
        TClockFixture clock;
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto cache = CreateKqpQueryCache(true, 1, TDuration::Zero(), counters);
        const auto result = MakeResult("a", "SELECT 1");
        const auto plan = MakeGenericPlan("SELECT 1");
        const TQueryCacheWrite write{.PreCboGraph = MakePreCboGraph(100), .OnMiss = ECacheMissPolicy::Insert};
        cache->Publish(result, write);
        UNIT_ASSERT(cache->PublishGenericPlan(plan));
        UNIT_ASSERT(!cache->LookupByQuery(*result->Query, false));
        UNIT_ASSERT(cache->ListEntries().empty());
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), plan->ByteSize());
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheBytes->Val(), plan->ByteSize());
        UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphs->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphBytes->Val(), 0);
        UNIT_ASSERT(cache->Publish(result, write).Evicted);
        UNIT_ASSERT(cache->LookupByUid("a", false).GetPreCboEntry());
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 100);
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheBytes->Val(), 100);
        UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphs->Val(), 1);
    }

    // A graph record keeps the query and the sys view fields, never a plan; plan lookups skip it.
    Y_UNIT_TEST(SnapshotRecord) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(/*compileCacheV2=*/true, /*size=*/10, TDuration::Zero());
        TKqpQueryCache& cache = *cacheHolder;
        UNIT_ASSERT(cache.SupportsPreCboCache());
        UNIT_ASSERT(cache.CountsAccesses());

        auto compiled = MakeResult("a", "SELECT 1", 40);
        auto graph = MakePreCboGraph(100);
        cache.Publish(compiled, {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1}, .OnMiss = ECacheMissPolicy::Insert});

        auto record = cache.LookupByUid("a", false);
        UNIT_ASSERT(record.GetSource());
        UNIT_ASSERT(!record.GetPlan());
        UNIT_ASSERT_EQUAL(record.GetSource()->PreCboGraph, graph);
        UNIT_ASSERT_EQUAL(record.GetQuery(), MakeQueryId("SELECT 1"));
        UNIT_ASSERT(cache.LookupByQuery(MakeQueryId("SELECT 1"), false).GetSource());
        UNIT_ASSERT(!cache.FindByUid("a", false));
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 1"), false));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 100);

        auto row = Row(cache, "a");
        UNIT_ASSERT_VALUES_EQUAL(row.GetQueryId(), "a");
        UNIT_ASSERT_VALUES_EQUAL(row.GetQuery(), "SELECT 1");
        UNIT_ASSERT_VALUES_EQUAL(row.GetUserSID(), "user@builtin");
        UNIT_ASSERT_VALUES_EQUAL(row.GetAccessCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(row.GetCompiledQueryAt(), compiled->CompiledAt.MicroSeconds());

        // Plan and graph replace each other under the same uid; the counter is kept.
        auto recompiled = MakeResult("a", "SELECT 1", 60);
        cache.Publish(recompiled, {.Deliveries = {.Count = 2}, .OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), recompiled);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(recompiled));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "a").GetAccessCount(), 3);
        cache.Publish(recompiled, {.Content = TCacheGraph{MakePreCboGraph(70)}, .OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 70);

        // A plan takes text lookup while the old graph stays accessible by UID.
        auto other = MakeResult("b", "SELECT 1");
        cache.Publish(other, {.OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), other);
        cache.Publish(MakeResult("c", "SELECT 2"), {.Content = TCacheGraph{MakePreCboGraph(10)}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(cache.EraseByUid("c"));
        UNIT_ASSERT(!cache.LookupByQuery(MakeQueryId("SELECT 2"), false));

        // Invalidation erases only the publication its token names: a plan's token never erases a graph,
        // a graph's token never erases a plan.
        const auto graphToken = cache.LookupByUid("a", false).GetSource()->Info;
        UNIT_ASSERT(!cache.EraseIfCurrent("a", recompiled));
        cache.Publish(recompiled, {.OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT(!cache.EraseIfCurrent("a", graphToken));
        UNIT_ASSERT(cache.EraseIfCurrent("a", recompiled));
        UNIT_ASSERT(!cache.LookupByUid("a", false));

        // An uncacheable result keeps only its query: a source record without a graph, which takes no
        // graph budget and leads both lookups to a compilation from text.
        const auto bytes = cache.Bytes();
        cache.Publish(MakeResult("d", "SELECT 3", 50), {.Content = TCacheQuery{}, .Deliveries = {.Count = 1},
            .OnMiss = ECacheMissPolicy::Insert});
        const auto queryOnly = cache.LookupByUid("d", false);
        UNIT_ASSERT(queryOnly.GetSource() && !queryOnly.GetSource()->PreCboGraph);
        UNIT_ASSERT(!queryOnly.GetPlan());
        UNIT_ASSERT(cache.LookupByQuery(MakeQueryId("SELECT 3"), false).Matches(queryOnly.GetSource()->Info));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "d").GetAccessCount(), 1);

        // A write bound to the current publication replaces it in place, plan or source alike: the UID keeps
        // its accesses and replay. Bound to another publication, it writes nothing; Keep only counts.
        const auto plan = MakeResult("e", "SELECT 4", 50);
        cache.Publish(plan, {.Deliveries = {.Count = 3}, .OnMiss = ECacheMissPolicy::Insert});
        cache.AttachReplayMessage("e", "replay");
        const auto conflict = cache.Publish(plan, {.Content = TCacheQuery{}, .ExpectedEntries = {recompiled}});
        UNIT_ASSERT(conflict.Outcome == ECachePublication::Conflict && conflict.Record.GetPlan() == plan);
        const auto replaced = cache.Publish(plan, {.Content = TCacheQuery{}, .Deliveries = {.Count = 1}, .ExpectedEntries = {plan}});
        UNIT_ASSERT(replaced.Record.GetSource() && replaced.Outcome == ECachePublication::Replaced);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "e").GetAccessCount(), 4);
        clock.Clock->Advance(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("e", TDuration::Zero()), "replay");
        const auto token = replaced.Record.GetToken();
        UNIT_ASSERT(cache.Publish(plan, {.Content = std::nullopt, .Deliveries = {.Count = 1}, .ExpectedEntries = {token}}).Record.Matches(token));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "e").GetAccessCount(), 5);
        UNIT_ASSERT(cache.Publish(plan, {.Content = std::nullopt, .ExpectedEntries = {plan}}).Outcome == ECachePublication::Conflict);
        UNIT_ASSERT(cache.Publish(MakeResult("f", "SELECT 5"), {.Content = std::nullopt, .ExpectedEntries = {plan}}).Outcome
            == ECachePublication::Missing);
        UNIT_ASSERT(CreateKqpQueryCache(true, 0, TDuration::Zero())->Publish(plan, {.OnMiss = ECacheMissPolicy::Insert}).Outcome
            == ECachePublication::Disabled);
    }

    // Lookup serves sessions (plans only) and the compile service, and counts the accesses.
    Y_UNIT_TEST(LookupFiltersAndCounts) {
        TClockFixture clock;
        TLookupFixture lookup;
        auto cacheHolder = CreateKqpQueryCache(/*compileCacheV2=*/true, /*size=*/10, TDuration::Seconds(10));
        TKqpQueryCache& cache = *cacheHolder;
        cache.Publish(MakeResult("p", "SELECT p"), {.Deliveries = {.Count = 1}, .OnMiss = ECacheMissPolicy::Insert});
        cache.Publish(MakeResult("s", "SELECT s"), {.Content = TCacheGraph{MakePreCboGraph(10)}, .Deliveries = {.Count = 1}, .OnMiss = ECacheMissPolicy::Insert});
        const TString user = "user@builtin";
        clock.Clock->Advance(TDuration::Seconds(5));

        UNIT_ASSERT(lookup.ByText(cache, "SELECT p", user).GetPlan());
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "p").GetAccessCount(), 2);

        // A hit the filter rejects neither counts nor extends the record.
        const auto touched = LastTouched(cache, "p");
        clock.Clock->Advance(TDuration::Seconds(1));
        UNIT_ASSERT(!lookup.ByUid(cache, "p", "other@builtin"));
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(cache, "p"), touched);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "p").GetAccessCount(), 2);

        // Retrieving a graph by text or UID starts a compilation. Neither lookup delivers a plan.
        UNIT_ASSERT(lookup.ByText(cache, "SELECT s", user).GetSource());
        UNIT_ASSERT(lookup.ByUid(cache, "s", user).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "s").GetAccessCount(), 1);

        // Another user's uid is a miss and is not counted.
        UNIT_ASSERT(!lookup.ByUid(cache, "s", "other@builtin"));
        UNIT_ASSERT(!lookup.ByUid(cache, "p", "other@builtin"));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "s").GetAccessCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "p").GetAccessCount(), 2);

        // A cold compile in a session with temp tables still needs the original UID.
        auto tempTables = NTest::SomeTempTables();
        UNIT_ASSERT(lookup.ByText(cache, "SELECT s", user, tempTables).GetSource());
        UNIT_ASSERT(lookup.ByUid(cache, "s", user, tempTables).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "s").GetAccessCount(), 1);

        // A warmup lookup is not a client use.
        UNIT_ASSERT(lookup.ByText(cache, "SELECT p", user, nullptr, EWarmupAttributionMode::Warmup).GetPlan());
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "p").GetAccessCount(), 2);

        // The compile service's own existence checks do not count.
        UNIT_ASSERT(cache.LookupByUid("p", false));
        UNIT_ASSERT(cache.LookupByQuery(MakeQueryId("SELECT p"), false));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "p").GetAccessCount(), 2);

        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 1);
        UNIT_ASSERT(!cache.LookupByUid("s", false));
    }

    Y_UNIT_TEST(UnchangedGraphCountsDeliveriesAndRespectsPromotion) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Seconds(10));
        const auto keep = MakeResult("keep", "SELECT 1");
        const auto expire = MakeResult("expire", "SELECT 2");
        const auto graph = MakePreCboGraph(4);
        for (const auto& plan : {keep, expire}) {
            cache->Publish(plan, {.Content = TCacheGraph{graph}, .OnMiss = ECacheMissPolicy::Insert});
        }
        const auto inserted = LastTouched(*cache, "expire");
        clock.Clock->Advance(TDuration::Seconds(5));
        const auto refreshed = clock.Clock->Now();
        cache->Publish(keep, {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1, .RefreshTtl = true}});
        cache->Publish(expire, {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1, .RefreshTtl = false}});
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "expire").GetAccessCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "expire"), inserted);

        clock.Clock->Advance(TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 1);
        UNIT_ASSERT(!cache->LookupByUid("expire", false));
        UNIT_ASSERT(cache->LookupByUid("keep", false));

        cache->Publish(keep, {.Content = TCacheGraph{graph}});
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "keep"), refreshed);
        cache->Publish(keep, {.Content = TCacheGraph{MakePreCboGraph(4)}});
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "keep"), clock.Clock->Now());
    }

    Y_UNIT_TEST(BypassRefreshesOnlyCurrentSnapshotOnPromotingDelivery) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Seconds(10));
        const auto plan = MakeResult("s", "SELECT s");
        cache->Publish(plan, {.Content = TCacheGraph{MakePreCboGraph(4)}, .OnMiss = ECacheMissPolicy::Insert});
        const auto first = *cache->LookupByUid("s", false).GetSource();
        clock.Clock->Advance(TDuration::Seconds(6));
        cache->Publish(plan, {.Content = std::nullopt, .Deliveries = {.Count = 1, .RefreshTtl = true}, .ExpectedEntries = {first.Info}});
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT(cache->LookupByUid("s", false).GetSource());
        cache->Publish(plan, {.Content = TCacheGraph{MakePreCboGraph(8)}, .OnMiss = ECacheMissPolicy::Skip});
        const auto replaced = LastTouched(*cache, "s");
        clock.Clock->Advance(TDuration::Seconds(6));
        cache->Publish(plan, {.Content = std::nullopt, .Deliveries = {.Count = 1, .RefreshTtl = true}, .ExpectedEntries = {first.Info}});
        // Bound to a source that was replaced or is gone, a publication writes nothing, not even where a miss would
        // insert.
        TQueryCacheWrite staleWrite{.Deliveries = {.Count = 1}, .OnMiss = ECacheMissPolicy::InsertPrepared, .ExpectedEntries = {first.Info}};
        UNIT_ASSERT(cache->Publish(plan, staleWrite).Outcome == ECachePublication::Conflict);
        const auto current = *cache->LookupByUid("s", false).GetSource();
        cache->Publish(plan, {.Content = std::nullopt, .Deliveries = {.Count = 1, .RefreshTtl = false}, .ExpectedEntries = {current.Info}});
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "s"), replaced);
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "s").GetAccessCount(), 2);
        clock.Clock->Advance(TDuration::Seconds(4));
        UNIT_ASSERT(cache->Publish(plan, staleWrite).Outcome == ECachePublication::Missing);
        UNIT_ASSERT(!cache->LookupByUid("s", false));
    }

    Y_UNIT_TEST(WarmupWindowCountsFirstHitAndSubsequentMisses) {
        TClockFixture clock;
        TLookupFixture lookup;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Zero());
        auto plan = MakeResult("p", "SELECT p");
        cache->Publish(plan, {.OnMiss = ECacheMissPolicy::Insert});
        const auto find = [&](const TString& text, EWarmupAttributionMode mode) {
            return lookup.ByText(*cache, text, "user@builtin", nullptr, mode);
        };

        using EMode = EWarmupAttributionMode;
        UNIT_ASSERT(!find("miss", EMode::Client));
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupMissesInWindow->Val(), 0);
        UNIT_ASSERT(find("SELECT p", EMode::Warmup));
        UNIT_ASSERT(find("SELECT p", EMode::Client));
        UNIT_ASSERT(find("SELECT p", EMode::Client));
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupHitsInWindow->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupSavedCompileMs->Val(), plan->CompilationDuration.MilliSeconds());
        UNIT_ASSERT(!find("miss", EMode::Client));
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupMissesInWindow->Val(), 1);

        clock.Clock->Advance(TKqpQueryCache::WarmupObservationWindow);
        UNIT_ASSERT(!find("miss", EMode::Client));
        UNIT_ASSERT(find("SELECT p", EMode::Warmup));
        UNIT_ASSERT(find("SELECT p", EMode::Client));
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupHitsInWindow->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookup.Counters->WarmupMissesInWindow->Val(), 1);
    }

    Y_UNIT_TEST(GraphGaugesFollowCacheMutations) {
        TClockFixture clock;
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Seconds(10), counters);
        auto check = [&](size_t count, ui64 bytes) {
            UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphs->Val(), count);
            UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphBytes->Val(), bytes);
            UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheSize->Val(), cache->Size());
            UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheBytes->Val(), cache->Bytes());
        };

        auto a = MakeResult("a", "SELECT 1");
        auto b = MakeResult("b", "SELECT 2");
        cache->Publish(a, {.PreCboGraph = MakePreCboGraph(40), .OnMiss = ECacheMissPolicy::Insert});
        cache->AttachReplayMessage("a", "replay");
        check(1, 40);
        cache->Publish(a, {.PreCboGraph = MakePreCboGraph(20)});
        cache->Publish(b, {.PreCboGraph = MakePreCboGraph(10), .OnMiss = ECacheMissPolicy::Insert});
        check(2, 30);
        cache->Publish(a, {});
        check(1, 10);
        clock.Clock->Advance(TDuration::Seconds(10));
        UNIT_ASSERT(!cache->LookupByUid("b", false)); // lazy expiry
        check(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheEvicted->Val(), 2);
        check(0, 0);
        cache->Publish(a, {.OnMiss = ECacheMissPolicy::Insert});
        cache->Publish(MakeResult("c", "SELECT 3"), {.OnMiss = ECacheMissPolicy::Insert});
        cache->Publish(b, {.PreCboGraph = MakePreCboGraph(10), .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheEvicted->Val(), 3);
        UNIT_ASSERT(cache->EraseByUid("c"));
        check(1, 10);
        cache->Clear();
        check(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheEvicted->Val(), 3);
    }

    // Snapshots have their own byte budget: one that does not fit is stored as its plan.
    Y_UNIT_TEST(SnapshotBudget) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(/*compileCacheV2=*/true, /*size=*/10, TDuration::Zero());
        TKqpQueryCache& cache = *cacheHolder;

        cache.Publish(MakeResult("a", "SELECT 1"), {.Content = TCacheGraph{MakePreCboGraph(60_MB)}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        auto fallback = cache.Publish(MakeResult("b", "SELECT 2"), {.Content = TCacheGraph{MakePreCboGraph(8_MB)}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(fallback.Outcome == ECachePublication::Inserted);
        UNIT_ASSERT(fallback.Record.GetPlan());
        UNIT_ASSERT_EQUAL(fallback.Record.GetPlan(), cache.LookupByUid("b", false).GetPlan());

        // A replacement first gives back the share of the graph it replaces.
        cache.Publish(MakeResult("a", "SELECT 1"), {.Content = TCacheGraph{MakePreCboGraph(64_MB)}, .OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());

        // A dropped graph gives its bytes back.
        UNIT_ASSERT(cache.EraseByUid("a"));
        cache.Publish(MakeResult("c", "SELECT 3"), {.Content = TCacheGraph{MakePreCboGraph(64_MB)}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(cache.LookupByUid("c", false).GetSource());

        auto one = CreateKqpQueryCache(true, 1, TDuration::Zero());
        one->Publish(MakeResult("a", "SELECT 1"), {.Content = TCacheGraph{MakePreCboGraph(60_MB)}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT(one->Publish(MakeResult("b", "SELECT 2"), {.Content = TCacheGraph{MakePreCboGraph(8_MB)}, .OnMiss = ECacheMissPolicy::Insert}).Evicted);
        UNIT_ASSERT(one->LookupByUid("b", false).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(one->Bytes(), 8_MB);
    }

    Y_UNIT_TEST(ReplaceMovesUidToAnOccupiedQueryKey) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Zero());
        cache->Publish(MakeResult("a", "SELECT 1"), {.Content = TCacheGraph{MakePreCboGraph(4_MB)}, .Deliveries = {.Count = 1}, .OnMiss = ECacheMissPolicy::Insert});
        cache->Publish(MakeResult("b", "SELECT 2"), {.Content = TCacheGraph{MakePreCboGraph(60_MB)}, .Deliveries = {.Count = 9}, .OnMiss = ECacheMissPolicy::Insert});

        auto graph = MakePreCboGraph(64_MB);
        cache->Publish(MakeResult("a", "SELECT 2"), {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 2}, .OnMiss = ECacheMissPolicy::Skip});
        UNIT_ASSERT(!cache->LookupByQuery(MakeQueryId("SELECT 1"), false));
        UNIT_ASSERT(cache->LookupByUid("b", false).GetSource());
        // The other UID keeps its budget. The moved UID takes text lookup and falls back to a plan.
        auto plan = cache->FindByQuery(MakeQueryId("SELECT 2"), false);
        UNIT_ASSERT(plan);
        UNIT_ASSERT_VALUES_EQUAL(plan->Uid, "a");
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "a").GetAccessCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 60_MB + PlanBytes(plan));
    }

    // V1 stores plans only and leaves the access count to the session.
    Y_UNIT_TEST(V1IgnoresSnapshotsAndAccesses) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(/*compileCacheV2=*/false, /*size=*/10, TDuration::Zero());
        TKqpQueryCache& cache = *cacheHolder;
        UNIT_ASSERT(!cache.SupportsPreCboCache());
        UNIT_ASSERT(!cache.CountsAccesses());

        auto compiled = MakeResult("a", "SELECT 1");
        cache.Publish(compiled, {.Content = TCacheGraph{MakePreCboGraph(10)}, .Deliveries = {.Count = 5}, .OnMiss = ECacheMissPolicy::Insert});
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), compiled);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "a").GetAccessCount(), 0);
    }
}

} // namespace NKikimr::NKqp
