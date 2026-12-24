#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/ut/common/kqp_compile_cache_helpers.h>
#include <ydb/core/kqp/compile_service/kqp_compile_service.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/scheme/scheme_type_id.h>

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

std::shared_ptr<const TKqpQueryId> WithInferredType(const TKqpQueryId& query, Ydb::Type::PrimitiveTypeId type) {
    auto typed = std::make_shared<TKqpQueryId>(query);
    auto types = std::make_shared<TKqpQueryId::TParameterTypes>();
    (*types)["$x"].set_type_id(type);
    typed->SetQueryParameterTypes(std::move(types));
    return typed;
}

// `planBytes` controls PreparedQuery->ByteSize(), the unit the cache accounts in Bytes().
TKqpCompileResult::TConstPtr MakeResult(const TString& uid, TKqpQueryId query, size_t planBytes = 16) {
    auto result = TKqpCompileResult::Make(uid, Ydb::StatusIds::SUCCESS, NYql::TIssues(), ETableReadType::Other,
        TDuration::Zero(), std::move(query));
    auto* proto = new NKikimrKqp::TPreparedQuery();
    proto->SetText(TString(planBytes, 'x'));
    result->PreparedQuery = std::make_shared<TPreparedQueryHolder>(proto, nullptr, /*noFillTables=*/true);
    return result;
}

TKqpCompileResult::TConstPtr MakeResult(const TString& uid, const TString& text, size_t planBytes = 16) {
    return MakeResult(uid, MakeQueryId(text), planBytes);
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
        cache->Publish(MakeResult("p", "SELECT 1"), TCacheInsert{});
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
        UNIT_ASSERT(!cache.Publish(a, TCacheInsert{}).Evicted);
        UNIT_ASSERT(!cache.Publish(b, TCacheInsert{}).Evicted);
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
        UNIT_ASSERT(cache.Publish(c, TCacheInsert{}).Evicted);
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
        UNIT_ASSERT(!cache.Publish(first, TCacheInsert{}).Evicted);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), first);

        if (!V2) {
            return;   // V1 throws on a second entry for the same text.
        }

        // The new UID takes text lookup. The original UID remains executable.
        auto second = MakeResult("u2", "SELECT 1", 30);
        UNIT_ASSERT(!cache.Publish(second, TCacheInsert{}).Evicted);
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
        UNIT_ASSERT_EQUAL(cache.FindByUid("u1", false), first);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), second);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(first) + PlanBytes(second));
        UNIT_ASSERT(cache.EraseByUid("u1"));

        // Replacing an existing UID requires its revision and keeps the text mapping.
        auto third = MakeResult("u2", "SELECT 1", 50);
        const auto secondRevision = cache.LookupByUid("u2", false).Revision;
        UNIT_ASSERT(cache.Publish(third, TCacheInsert{}).Outcome == ECachePublication::Conflict);
        const auto thirdRevision = cache.Publish(third, TCacheReplace{secondRevision}).Record.Revision;
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), third);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(third));

        // Replace with the same text swaps the plan in place and re-accounts it; an unknown uid is a no-op.
        auto replaced = MakeResult("u2", "SELECT 1", 70);
        const auto replacedRevision = cache.Publish(replaced, TCacheReplace{thirdRevision}).Record.Revision;
        cache.Publish(MakeResult("missing", "SELECT 2"), TCacheReplace{replacedRevision});
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), replaced);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(replaced));

        // Replace with another text under the same uid moves the text mapping.
        auto moved = MakeResult("u2", "SELECT 5", 40);
        cache.Publish(moved, TCacheReplace{replacedRevision});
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
        cache->Publish(first, TCacheInsert{});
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
        UNIT_ASSERT(cache->Publish(second, TCacheInsert{}).Evicted);
        UNIT_ASSERT(!cache->LookupByUid("a", false));
        UNIT_ASSERT(!cache->LookupByQuery(*first->Query, false));
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(second) + plan->ByteSize());

        // An incompatible lookup must leave the generic plan at the eviction end.
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {{64, 1600}}, build).Initialized());
        UNIT_ASSERT(cache->Publish(first, TCacheInsert{}).Evicted);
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
        cache->Publish(prepared, TCacheInsert{.Prepared = true});
        const auto plan = MakeGenericPlan("SELECT 1");
        TGenericPlanBuild owner, waiter;
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {}, owner).Initialized());
        UNIT_ASSERT(!cache->FindOrStartGenericPlanBuild(plan->Key, {}, waiter).Initialized());
        UNIT_ASSERT(!cache->PublishGenericPlan(plan));
        UNIT_ASSERT_EQUAL(cache->FindByUid("a", false), prepared);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(prepared));
    }

    Y_UNIT_TEST(V1InvalidatesByPlanIdentity) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(false, 2, TDuration::Zero());
        const auto plan = MakeResult("a", "SELECT 1");
        const auto replacement = MakeResult("a", "SELECT 1");
        UNIT_ASSERT(!cache->Publish(plan, TCacheInsert{}).Record.Revision);
        UNIT_ASSERT(!cache->Publish(replacement, TCacheReplace{{}}).Record.Revision);
        UNIT_ASSERT(!cache->EraseIfCurrent("a", std::weak_ptr<const TKqpCompileResult>(plan)));
        UNIT_ASSERT(cache->EraseIfCurrent("a", std::weak_ptr<const TKqpCompileResult>(replacement)));
    }

    Y_UNIT_TEST(RevisionSurvivesNeitherReplacementNorClear) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Zero());
        const auto plan = MakeResult("a", "SELECT 1");
        const auto first = cache->Publish(plan, TCacheInsert{}).Record.Revision;
        UNIT_ASSERT(first);
        UNIT_ASSERT(cache->LookupByQuery(*plan->Query, true).Matches(first));
        const auto second = cache->Publish(plan, TCacheReplace{first}).Record.Revision;
        UNIT_ASSERT(second && second != first);
        UNIT_ASSERT(!cache->EraseIfCurrent("a", first));

        cache->Clear();
        const auto third = cache->Publish(plan, TCacheInsert{}).Record.Revision;
        UNIT_ASSERT(third && third != first && third != second);
        UNIT_ASSERT(!cache->EraseIfCurrent("a", {}));
        UNIT_ASSERT(!cache->EraseIfCurrent("a", second));
        UNIT_ASSERT(cache->Publish(plan, TCacheReplace{first}).Outcome == ECachePublication::Conflict);
        UNIT_ASSERT(cache->LookupByUid("a", false).Matches(third));
        UNIT_ASSERT(cache->EraseIfCurrent("a", third));
    }

    Y_UNIT_TEST(ReplacementPreservesParameterTypesAcrossGraphAndText) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 1, TDuration::Zero());
        const auto make = [](const TString& first, const TString& second) {
            auto result = TKqpCompileResult::Make("u", Ydb::StatusIds::SUCCESS, NYql::TIssues(),
                ETableReadType::Other, TDuration::Zero(), MakeQueryId("SELECT $x, $y"));
            auto* proto = new NKikimrKqp::TPreparedQuery();
            for (const auto& name : {first, second}) {
                auto* param = proto->AddParameters();
                param->SetName(name);
                param->MutableType()->SetKind(NKikimrMiniKQL::Data);
                const auto scheme = name == "$x" ? NScheme::NTypeIds::Int64 : NScheme::NTypeIds::Uint64;
                param->MutableType()->MutableData()->SetScheme(scheme);
            }
            result->PreparedQuery = std::make_shared<TPreparedQueryHolder>(proto, nullptr, /*noFillTables=*/true);
            return result;
        };
        const auto plan = make("$x", "$y");
        const auto first = cache->Publish(plan, TCacheInsert{});
        const auto graph = MakePreCboGraph(4);
        const auto reordered = cache->Publish(make("$y", "$x"),
            TCacheReplace{first.Record.Revision, {.Content = TCacheGraph{graph}}});
        UNIT_ASSERT(reordered.Outcome == ECachePublication::Replaced);
        const auto changed = make("$x", "$z");
        const auto rejected = cache->Publish(changed,
            TCacheReplace{reordered.Record.Revision, {.Content = TCacheGraph{graph}}});
        UNIT_ASSERT(rejected.Outcome == ECachePublication::Incompatible);
        UNIT_ASSERT(rejected.Record.GetSource() && !rejected.Record.GetSource()->PreCboGraph);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 0);
        const auto again = cache->Publish(changed, TCacheReplace{rejected.Record.Revision});
        UNIT_ASSERT(again.Outcome == ECachePublication::Incompatible);
        UNIT_ASSERT(cache->Publish(plan, TCacheReplace{again.Record.Revision}).Outcome == ECachePublication::Replaced);
        UNIT_ASSERT_EQUAL(cache->LookupByUid("u", false).GetPlan(), plan);
    }

    Y_UNIT_TEST(TypedKeySharesRevisionAccountingAndLifetime) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 1, TDuration::Seconds(10));
        const auto plan = MakeResult("a", "SELECT $x");
        const auto typed = WithInferredType(*plan->Query, Ydb::Type::INT64);
        const auto other = WithInferredType(*plan->Query, Ydb::Type::UINT64);
        const auto first = cache->Publish(plan, TCacheInsert{.Value = {.TypedKey = typed}, .Prepared = true});
        UNIT_ASSERT(!first.Evicted);
        const auto hit = cache->Lookup({nullptr, typed.get(), typed->DisablePgCompatibility()},
            {false, EWarmupAttributionMode::Client, false, [](const TQueryCacheRecord&) { return true; }}).Record;
        UNIT_ASSERT(hit.Matches(first.Record.Revision));
        UNIT_ASSERT_EQUAL(hit.GetPlan(), plan);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), PlanBytes(plan));
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "a").GetAccessCount(), 1);

        const auto graph = cache->Publish(plan,
            TCacheReplace{hit.Revision, {.Content = TCacheGraph{MakePreCboGraph(4)}, .TypedKey = typed}});
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
        UNIT_ASSERT(cache->LookupByQuery(*plan->Query, false).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "a").GetAccessCount(), 1);
        const auto replaced = cache->Publish(plan, TCacheReplace{graph.Record.Revision, {.TypedKey = other}});
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
        UNIT_ASSERT(cache->LookupByQuery(*other, false).Matches(replaced.Record.Revision));
        UNIT_ASSERT(!cache->EraseIfCurrent("a", hit.Revision));
        const auto text = cache->Publish(plan, TCacheReplace{replaced.Record.Revision, {.Content = TCacheQuery{}}});
        UNIT_ASSERT(!cache->LookupByQuery(*other, false));
        UNIT_ASSERT(cache->LookupByQuery(*plan->Query, false).Matches(text.Record.Revision));
        cache->Publish(plan, TCacheReplace{text.Record.Revision, {.TypedKey = typed}});
        UNIT_ASSERT(cache->EraseIfCurrent("a", cache->LookupByQuery(*typed, false).Revision));
        UNIT_ASSERT(!cache->LookupByQuery(*plan->Query, false));
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), 0);
    }

    Y_UNIT_TEST(TypedKeySharesPromotionEvictionAndExpiry) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Seconds(10));
        const auto plan = MakeResult("a", "SELECT $x");
        const auto typed = WithInferredType(*plan->Query, Ydb::Type::INT64);
        const TCacheInsert prepare{.Value = {.TypedKey = typed}, .Prepared = true};
        cache->Publish(plan, prepare);
        cache->Publish(MakeResult("b", "SELECT 2"), TCacheInsert{});
        clock.Clock->Advance(TDuration::Seconds(6));
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, true), plan);
        cache->Publish(MakeResult("c", "SELECT 3"), TCacheInsert{});
        UNIT_ASSERT(!cache->LookupByUid("b", false));
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*plan->Query, false), plan);
        clock.Clock->Advance(TDuration::Seconds(6));
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
        UNIT_ASSERT(!cache->LookupByQuery(*plan->Query, false));
        cache->Publish(plan, prepare);
        cache->Configure(1, TDuration::Zero());
        cache->Publish(MakeResult("e", "SELECT 5"), TCacheInsert{});
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
        UNIT_ASSERT(!cache->LookupByQuery(*plan->Query, false));
        // Reusing the UID with an unrelated query would expose a dangling binding.
        const auto other = MakeResult("a", "SELECT 42");
        cache->Publish(other, TCacheInsert{});
        UNIT_ASSERT(!cache->LookupByQuery(*typed, false));
    }

    Y_UNIT_TEST(TypedKeyCollisionDoesNotTouchOrRemoveAnotherOwner) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 3, TDuration::Seconds(10));
        const auto plan = MakeResult("a", "SELECT $x");
        const auto typed = WithInferredType(*plan->Query, Ydb::Type::INT64);
        const auto independent = MakeResult("b", *typed);
        cache->Publish(independent, TCacheInsert{});
        const auto touched = LastTouched(*cache, "b");
        clock.Clock->Advance(TDuration::Seconds(6));
        const TCacheInsert prepare{.Value = {.TypedKey = typed}, .Prepared = true};
        cache->Publish(plan, prepare);
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, false), independent);
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "b"), touched);
        UNIT_ASSERT(cache->EraseByUid("a"));
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, false), independent);

        // Lazy expiry frees the secondary key during this publication.
        clock.Clock->Advance(TDuration::Seconds(5));
        cache->Publish(plan, prepare);
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, false), plan);
        UNIT_ASSERT_VALUES_EQUAL(cache->Size(), 1);
        const auto newer = MakeResult("c", *plan->Query);
        const auto oldRevision = cache->LookupByUid("a", false).Revision;
        const auto moved = cache->Publish(newer, prepare).Record.Revision;
        UNIT_ASSERT(cache->LookupByQuery(*plan->Query, false).Matches(moved));
        UNIT_ASSERT(cache->LookupByQuery(*typed, false).Matches(moved));
        // A valid replacement of the older UID cannot take either name back.
        cache->Publish(plan, TCacheReplace{oldRevision, {.TypedKey = typed}});
        UNIT_ASSERT_EQUAL(cache->FindByUid("a", false), plan);
        UNIT_ASSERT(cache->LookupByQuery(*plan->Query, false).Matches(moved));
        UNIT_ASSERT(cache->LookupByQuery(*typed, false).Matches(moved));
        UNIT_ASSERT(cache->EraseByUid("a"));
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, false), newer);
        cache->Publish(independent, TCacheInsert{});
        UNIT_ASSERT(cache->EraseByUid("c"));
        UNIT_ASSERT_EQUAL(cache->FindByQuery(*typed, false), independent);
    }

    Y_UNIT_TEST_TWIN(ZeroSize, V2) {
        TClockFixture clock;
        auto cacheHolder = CreateKqpQueryCache(V2, /*size=*/0, TDuration::Zero());
        TKqpQueryCache& cache = *cacheHolder;
        cache.Publish(MakeResult("a", "SELECT 1"), TCacheInsert{});
        cache.Publish(MakeResult("b", "SELECT 2"), TCacheInsert{});
        if (V2) {
            // Automatic insertion is disabled at zero capacity.
            UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 0);
            UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT 2"), false));
        } else {
            // V1 keeps one entry: TLRUList never evicts its last item.
            UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
            UNIT_ASSERT(cache.FindByQuery(MakeQueryId("SELECT 2"), false));
            return;
        }

        // New limits apply at once: a capacity evicts the least recent entries, zero turns automatic
        // insertion and the text index off again.
        cache.Configure(2, TDuration::Zero());
        for (const TString uid : {"c", "d", "e"}) {
            cache.Publish(MakeResult(uid, "SELECT " + uid), TCacheInsert{});
        }
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 2);
        UNIT_ASSERT(cache.FindByQuery(MakeQueryId("SELECT e"), false));
        cache.Configure(0, TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(cache.Size(), 1);
        UNIT_ASSERT(!cache.FindByQuery(MakeQueryId("SELECT e"), false));
    }

    Y_UNIT_TEST(SensitiveTextCannotBePublished) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 1, TDuration::Zero());
        const auto plan = MakeResult("u", "CREATE USER test_user PASSWORD 'test-only';");
        const auto published = cache->Publish(plan, TCacheInsert{.Value = {.Content = TCacheQuery{}}, .Prepared = true});
        UNIT_ASSERT(!published.Record);
        UNIT_ASSERT(cache->ListEntries().empty());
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
        disabled->Publish(result, TCacheInsert{});
        enabled->Publish(result, TCacheReplace{{1}});
        // Protobuf records the serialized size when ByteSize() visits the message.
        UNIT_ASSERT_VALUES_EQUAL(proto->GetCachedSize(), 0);
        disabled->Publish(result, TCacheInsert{.Prepared = true});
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
        cache.Publish(a, TCacheInsert{});
        cache.Publish(b, TCacheInsert{});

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
        cache.Publish(a, TCacheInsert{});
        cache.Configure(10, TDuration::Seconds(2));
        clock.Clock->Advance(TDuration::Seconds(3));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 1);
        cache.Publish(a, TCacheInsert{});
        cache.Configure(10, TDuration::Zero());
        clock.Clock->Advance(TDuration::Days(1));
        UNIT_ASSERT_VALUES_EQUAL(cache.EraseExpiredQueries(), 0);
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), a);
    }

    Y_UNIT_TEST_TWIN(AttachingReplayPreservesLruAndTtl, V2) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(V2, 2, TDuration::Seconds(10));
        cache->Publish(MakeResult("a", "SELECT a"), TCacheInsert{});
        cache->Publish(MakeResult("b", "SELECT b"), TCacheInsert{});
        clock.Clock->Advance(TDuration::Seconds(5));
        cache->AttachReplayMessage("a", "replay a");
        cache->Publish(MakeResult("c", "SELECT c"), TCacheInsert{});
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
        cache.Publish(a, TCacheInsert{});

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
        if (V2) {   // This check advances the simulated replay clock.
            auto recompiled = MakeResult("a", "SELECT 1", 48);
            cache.Publish(recompiled, TCacheReplace{cache.LookupByUid("a", false).Revision});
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
        const TCacheInsert write{.Value = {.Content = TCacheGraph{MakePreCboGraph(100)}}};
        cache->Publish(result, write);
        UNIT_ASSERT(cache->PublishGenericPlan(plan));
        UNIT_ASSERT(!cache->LookupByQuery(*result->Query, false));
        UNIT_ASSERT(cache->ListEntries().empty());
        UNIT_ASSERT_VALUES_EQUAL(cache->Bytes(), plan->ByteSize());
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheBytes->Val(), plan->ByteSize());
        UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphs->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters->PreCboGraphBytes->Val(), 0);
        UNIT_ASSERT(cache->Publish(result, write).Evicted);
        UNIT_ASSERT(cache->LookupByUid("a", false).GetSource());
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
        cache.Publish(compiled, TCacheInsert{.Value = {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1}}});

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
        const auto physical = cache.Publish(recompiled, TCacheReplace{record.Revision, {.Deliveries = {.Count = 2}}});
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), recompiled);
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), PlanBytes(recompiled));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "a").GetAccessCount(), 3);
        cache.Publish(recompiled, TCacheReplace{physical.Record.Revision, {.Content = TCacheGraph{MakePreCboGraph(70)}}});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), 70);

        // A plan takes text lookup while the old graph stays accessible by UID.
        auto other = MakeResult("b", "SELECT 1");
        cache.Publish(other, TCacheInsert{});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        UNIT_ASSERT_EQUAL(cache.FindByQuery(MakeQueryId("SELECT 1"), false), other);
        cache.Publish(MakeResult("c", "SELECT 2"), TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(10)}}});
        UNIT_ASSERT(cache.EraseByUid("c"));
        UNIT_ASSERT(!cache.LookupByQuery(MakeQueryId("SELECT 2"), false));

        // Publishing the same physical plan again still creates a distinct revision.
        const auto graphRevision = cache.LookupByUid("a", false).Revision;
        UNIT_ASSERT(!cache.EraseIfCurrent("a", physical.Record.Revision));
        const auto restored = cache.Publish(recompiled, TCacheReplace{graphRevision});
        UNIT_ASSERT(!cache.EraseIfCurrent("a", graphRevision));
        UNIT_ASSERT(!cache.EraseIfCurrent("a", physical.Record.Revision));
        UNIT_ASSERT(cache.EraseIfCurrent("a", restored.Record.Revision));
        UNIT_ASSERT(!cache.LookupByUid("a", false));

        // An uncacheable result keeps only its query: a source record without a graph, which takes no
        // graph budget and leads both lookups to a compilation from text.
        const auto bytes = cache.Bytes();
        cache.Publish(MakeResult("d", "SELECT 3", 50), TCacheInsert{.Value = {.Content = TCacheQuery{}, .Deliveries = {.Count = 1}}});
        const auto queryOnly = cache.LookupByUid("d", false);
        UNIT_ASSERT(queryOnly.GetSource() && !queryOnly.GetSource()->PreCboGraph);
        UNIT_ASSERT(!queryOnly.GetPlan());
        UNIT_ASSERT(cache.LookupByQuery(MakeQueryId("SELECT 3"), false).Matches(queryOnly.Revision));
        UNIT_ASSERT_VALUES_EQUAL(cache.Bytes(), bytes);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "d").GetAccessCount(), 1);

        // A write bound to the current publication replaces it in place, plan or source alike: the UID keeps
        // its accesses and replay. Bound to another publication, it writes nothing; Keep only counts.
        const auto plan = MakeResult("e", "SELECT 4", 50);
        const auto published = cache.Publish(plan, TCacheInsert{.Value = {.Deliveries = {.Count = 3}}});
        cache.AttachReplayMessage("e", "replay");
        const auto conflict = cache.Publish(plan, TCacheReplace{restored.Record.Revision, {.Content = TCacheQuery{}}});
        UNIT_ASSERT(conflict.Outcome == ECachePublication::Conflict && conflict.Record.GetPlan() == plan);
        const auto replaced = cache.Publish(plan,
            TCacheReplace{published.Record.Revision, {.Content = TCacheQuery{}, .Deliveries = {.Count = 1}}});
        UNIT_ASSERT(replaced.Record.GetSource() && replaced.Outcome == ECachePublication::Replaced);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "e").GetAccessCount(), 4);
        clock.Clock->Advance(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(cache.ReplayMessageByUid("e", TDuration::Zero()), "replay");
        const auto revision = replaced.Record.Revision;
        UNIT_ASSERT(cache.Publish(plan, TCacheKeep{revision, {.Count = 1}}).Record.Matches(revision));
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "e").GetAccessCount(), 5);
        UNIT_ASSERT(cache.Publish(plan, TCacheKeep{published.Record.Revision}).Outcome == ECachePublication::Conflict);
        UNIT_ASSERT(cache.Publish(MakeResult("f", "SELECT 5"), TCacheKeep{published.Record.Revision}).Outcome
            == ECachePublication::Missing);
        UNIT_ASSERT(CreateKqpQueryCache(true, 0, TDuration::Zero())->Publish(plan, TCacheInsert{}).Outcome
            == ECachePublication::Disabled);
    }

    // Lookup serves sessions (plans only) and the compile service, and counts the accesses.
    Y_UNIT_TEST(LookupFiltersAndCounts) {
        TClockFixture clock;
        TLookupFixture lookup;
        auto cacheHolder = CreateKqpQueryCache(/*compileCacheV2=*/true, /*size=*/10, TDuration::Seconds(10));
        TKqpQueryCache& cache = *cacheHolder;
        cache.Publish(MakeResult("p", "SELECT p"), TCacheInsert{.Value = {.Deliveries = {.Count = 1}}});
        cache.Publish(MakeResult("s", "SELECT s"),
            TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(10)}, .Deliveries = {.Count = 1}}});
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
        const TCacheInsert insert{.Value = {.Content = TCacheGraph{graph}}};
        const auto keepRevision = cache->Publish(keep, insert).Record.Revision;
        const auto expireRevision = cache->Publish(expire, insert).Record.Revision;
        const auto inserted = LastTouched(*cache, "expire");
        clock.Clock->Advance(TDuration::Seconds(5));
        const auto refreshed = clock.Clock->Now();
        cache->Publish(keep, TCacheReplace{keepRevision,
            {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1, .RefreshTtl = true}}});
        cache->Publish(expire, TCacheReplace{expireRevision,
            {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 1, .RefreshTtl = false}}});
        UNIT_ASSERT_VALUES_EQUAL(Row(*cache, "expire").GetAccessCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "expire"), inserted);

        clock.Clock->Advance(TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 1);
        UNIT_ASSERT(!cache->LookupByUid("expire", false));
        UNIT_ASSERT(cache->LookupByUid("keep", false));

        const auto unchanged = cache->Publish(keep, TCacheReplace{keepRevision, {.Content = TCacheGraph{graph}}});
        UNIT_ASSERT(unchanged.Outcome == ECachePublication::Unchanged && unchanged.Record.Matches(keepRevision));
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "keep"), refreshed);
        cache->Publish(keep, TCacheReplace{keepRevision, {.Content = TCacheGraph{MakePreCboGraph(4)}}});
        UNIT_ASSERT_VALUES_EQUAL(LastTouched(*cache, "keep"), clock.Clock->Now());
    }

    Y_UNIT_TEST(BypassRefreshesOnlyCurrentSnapshotOnPromotingDelivery) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Seconds(10));
        const auto plan = MakeResult("s", "SELECT s");
        cache->Publish(plan, TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(4)}}});
        const auto first = cache->LookupByUid("s", false).Revision;
        clock.Clock->Advance(TDuration::Seconds(6));
        cache->Publish(plan, TCacheKeep{first, {.Count = 1, .RefreshTtl = true}});
        clock.Clock->Advance(TDuration::Seconds(5));
        UNIT_ASSERT(cache->LookupByUid("s", false).GetSource());
        cache->Publish(plan, TCacheReplace{first, {.Content = TCacheGraph{MakePreCboGraph(8)}}});
        const auto replaced = LastTouched(*cache, "s");
        clock.Clock->Advance(TDuration::Seconds(6));
        cache->Publish(plan, TCacheKeep{first, {.Count = 1, .RefreshTtl = true}});
        // Bound to a source that was replaced or is gone, a publication writes nothing, not even where a miss would
        // insert.
        TCacheReplace staleWrite{first, {.Deliveries = {.Count = 1}}};
        UNIT_ASSERT(cache->Publish(plan, staleWrite).Outcome == ECachePublication::Conflict);
        const auto current = cache->LookupByUid("s", false).Revision;
        cache->Publish(plan, TCacheKeep{current, {.Count = 1, .RefreshTtl = false}});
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
        cache->Publish(plan, TCacheInsert{});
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
        cache->Publish(a, TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(40)}}});
        cache->AttachReplayMessage("a", "replay");
        check(1, 40);
        cache->Publish(a, TCacheReplace{cache->LookupByUid("a", false).Revision, {.Content = TCacheGraph{MakePreCboGraph(20)}}});
        cache->Publish(b, TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(10)}}});
        check(2, 30);
        cache->Publish(a, TCacheReplace{cache->LookupByUid("a", false).Revision});
        check(1, 10);
        clock.Clock->Advance(TDuration::Seconds(10));
        UNIT_ASSERT(!cache->LookupByUid("b", false)); // lazy expiry
        check(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(cache->EraseExpiredQueries(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters->CompileQueryCacheEvicted->Val(), 2);
        check(0, 0);
        cache->Publish(a, TCacheInsert{});
        cache->Publish(MakeResult("c", "SELECT 3"), TCacheInsert{});
        cache->Publish(b, TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(10)}}});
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

        cache.Publish(MakeResult("a", "SELECT 1"), TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(60_MB)}}});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());
        auto fallback = cache.Publish(MakeResult("b", "SELECT 2"), TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(8_MB)}}});
        UNIT_ASSERT(fallback.Outcome == ECachePublication::Inserted);
        UNIT_ASSERT(fallback.BudgetRejected);
        UNIT_ASSERT(fallback.Record.GetPlan());
        UNIT_ASSERT_EQUAL(fallback.Record.GetPlan(), cache.LookupByUid("b", false).GetPlan());

        // A replacement first gives back the share of the graph it replaces.
        cache.Publish(MakeResult("a", "SELECT 1"),
            TCacheReplace{cache.LookupByUid("a", false).Revision, {.Content = TCacheGraph{MakePreCboGraph(64_MB)}}});
        UNIT_ASSERT(cache.LookupByUid("a", false).GetSource());

        // A dropped graph gives its bytes back.
        UNIT_ASSERT(cache.EraseByUid("a"));
        cache.Publish(MakeResult("c", "SELECT 3"), TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(64_MB)}}});
        UNIT_ASSERT(cache.LookupByUid("c", false).GetSource());

        auto one = CreateKqpQueryCache(true, 1, TDuration::Zero());
        one->Publish(MakeResult("a", "SELECT 1"), TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(60_MB)}}});
        const auto published = one->Publish(MakeResult("b", "SELECT 2"),
            TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(8_MB)}}});
        UNIT_ASSERT(published.Evicted);
        UNIT_ASSERT(!published.BudgetRejected);
        UNIT_ASSERT(one->LookupByUid("b", false).GetSource());
        UNIT_ASSERT_VALUES_EQUAL(one->Bytes(), 8_MB);
    }

    Y_UNIT_TEST(ReplaceMovesUidToAnOccupiedQueryKey) {
        TClockFixture clock;
        auto cache = CreateKqpQueryCache(true, 2, TDuration::Zero());
        cache->Publish(MakeResult("a", "SELECT 1"),
            TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(4_MB)}, .Deliveries = {.Count = 1}}});
        cache->Publish(MakeResult("b", "SELECT 2"),
            TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(60_MB)}, .Deliveries = {.Count = 9}}});

        auto graph = MakePreCboGraph(64_MB);
        cache->Publish(MakeResult("a", "SELECT 2"), TCacheReplace{cache->LookupByUid("a", false).Revision,
            {.Content = TCacheGraph{graph}, .Deliveries = {.Count = 2}}});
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
        cache.Publish(compiled, TCacheInsert{.Value = {.Content = TCacheGraph{MakePreCboGraph(10)}, .Deliveries = {.Count = 5}}});
        UNIT_ASSERT_EQUAL(cache.FindByUid("a", false), compiled);
        UNIT_ASSERT_VALUES_EQUAL(Row(cache, "a").GetAccessCount(), 0);
    }
}

} // namespace NKikimr::NKqp
