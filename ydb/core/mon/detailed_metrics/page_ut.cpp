#include <ydb/core/base/detailed_metrics_counters.h>
#include <ydb/core/mon/detailed_metrics/page.h>
#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/str.h>
#include <util/system/event.h>
#include <future>

namespace NKikimr::NDetailedMetrics {
using namespace NMonitoring;
namespace {
struct TRequest : TMonService2HttpRequest {
    using TMonService2HttpRequest::TMonService2HttpRequest;
    TCgiParameters Params{TStringBuf(PathInfo).After('?')};
    std::function<void()> OnOutput;
    const TCgiParameters& GetParams() const override { return Params; }
    TStringBuf GetUri() const override { return PathInfo; }
    TStringBuf GetPathInfo() const override { return PathInfo.StartsWith('?') ? TStringBuf{} : TStringBuf(PathInfo); }
    IOutputStream& Output() override {
        if (OnOutput) std::exchange(OnOutput, {})();
        return *Out;
    }
};
struct TOnVisit : TDynamicCounters {
    explicit TOnVisit(std::function<void()> visit) : Visit(std::move(visit)) {}
    EVisibility Visibility() const override { Visit(); return TDynamicCounters::Visibility(); }
    std::function<void()> Visit;
};
struct TFixture : NUnitTest::TBaseFixture {
    TDynamicCounterPtr Root = MakeIntrusive<TDynamicCounters>();
    TDynamicCounterPtr Service = Root->GetSubgroup("counters", "ydb_detailed");
    TDynamicCounterPtr Host = Service->GetSubgroup("host", "");
    TMap<ui64, TIntrusivePtr<TDynamicCountersPage>> Pages;
    std::function<void()> OnOutput;
    auto Database(const TString& name, const TString& project = {}) {
        auto parent = project ? Host->GetSubgroup("monitoring_project_id", project) : Host;
        auto db = MakeIntrusive<TDatabaseCounters>();
        parent->RegisterSubgroup("database", name, db);
        return db;
    }
    static auto Leaves(TDynamicCounterPtr table, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            table->GetSubgroup("tablet_id", ToString(i))->GetSubgroup("follower_id", "0")->GetNamedCounter("name", "leaf", true)->Set(17);
        }
        return table;
    }
    static auto Table(TDynamicCounterPtr db, size_t leaves = 0, const TString& name = "T") {
        auto table = db->GetSubgroup("table", name);
        table->GetNamedCounter("name", "rows")->Set(3);
        return Leaves(table, leaves);
    }
    TString Response(ui64 limit, const TString& path) {
        TStringStream out;
        TRequest request(&out, nullptr, nullptr, nullptr, path, nullptr);
        request.OnOutput = OnOutput;
        auto& page = Pages[limit];
        if (!page) page = MakeDetailedCountersPage("counters", "Counters", Root, limit);
        page->Output(request);
        return out.Str().substr(out.Str().find("\r\n\r\n") + 4);
    }
    auto Pull(ui64 limit, const TString& path = "/counters=ydb_detailed/spack") {
        TStringStream wire(Response(limit, path));
        TCollectingConsumer decoded;
        DecodeSpackV1(&wire, &decoded);
        return std::move(decoded.Metrics);
    }
    using TCounts = TMap<TString, std::pair<size_t, size_t>>; // rollups and leaves by database
    auto Counts(ui64 limit, const TString& path = "/counters=ydb_detailed/spack") {
        TCounts counts;
        for (const auto& metric : Pull(limit, path)) {
            auto& [rollups, leaves] = counts[metric.Labels.Find("database")->Value()];
            if (metric.Labels.Find("tablet_id")) {
                ++leaves;
            } else {
                ++rollups;
                UNIT_ASSERT_VALUES_EQUAL((*metric.Values)[0].GetValue().AsDouble(), 3);
            }
        }
        return counts;
    }
};
}
Y_UNIT_TEST_SUITE(TDetailedMetricsScrape) {
    Y_UNIT_TEST_F(PathOrderAndImmediateRecovery, TFixture) {
        Table(Database("C"), 1);
        Table(Database("B"), 2);
        auto a = Table(Database("A"), 4);
        UNIT_ASSERT((Counts(1650) == TCounts{{"A", {1, 4}}, {"B", {1, 0}}, {"C", {1, 1}}}));
        Leaves(a, 5); // Three mandatory rollups plus five A leaves fill eight native slots.
        UNIT_ASSERT_VALUES_EQUAL(Counts(1650).at("A").second, 5);
        Leaves(a, 6);
        UNIT_ASSERT_VALUES_EQUAL(Counts(1650).at("A").second, 0);
        a->RemoveSubgroup("tablet_id", "5");
        UNIT_ASSERT_VALUES_EQUAL(Counts(1650).at("A").second, 5);
    }
    Y_UNIT_TEST_F(ProjectOrderAndWholeDatabaseRollback, TFixture) {
        Table(Database("A", "second"), 4);
        auto first = Database("Z", "first");
        Table(first, 2, "table1");
        auto last = Table(first, 3, "table2");
        UNIT_ASSERT((Counts(1750) == TCounts{{"A", {1, 0}}, {"Z", {2, 5}}}));
        Leaves(last, 4);
        UNIT_ASSERT((Counts(1750) == TCounts{{"A", {1, 4}}, {"Z", {2, 0}}}));
    }
    Y_UNIT_TEST_F(PublicServiceAndDirectInspection, TFixture) {
        auto db = MakeIntrusive<TDatabaseCounters>();
        auto table = Table(db);
        UNIT_ASSERT(Pull(0).empty());
        Host->GetSubgroup("monitoring_project_id", "p")->RegisterSubgroup("database", "A", db);
        UNIT_ASSERT_VALUES_EQUAL(Pull(0).size(), 1);
        Leaves(table, 1);
        UNIT_ASSERT_VALUES_EQUAL(Counts(0, "?labels=counters=ydb_detailed&@format=spack&spackVersion=1.4").at("A").second, 0);
        UNIT_ASSERT_VALUES_EQUAL(Counts(0, "/counters=ydb_detailed/private/spack").at("A").second, 1);
        for (const TString format : {"json", "prometheus"}) {
            const TString path = "/counters=ydb_detailed/name_label=name/" + format;
            const auto body = Response(0, path);
            UNIT_ASSERT(body.Contains("rows") && !body.Contains("tablet_id"));
            UNIT_ASSERT(Response(10000, path).Contains("tablet_id"));
        }
        auto utils = Root->GetSubgroup("counters", "utils")->GetSubgroup("database", "A")->GetSubgroup("slot", "static");
        UNIT_ASSERT(!Response(10000, "/json").Contains("DetailedMetricsRollupBudgetExceeded"));
        UNIT_ASSERT_VALUES_EQUAL(Pull(1).size(), 1);
        auto subsystem = utils->FindSubgroup("subsystem", "detailed_metrics");
        UNIT_ASSERT(subsystem);
        UNIT_ASSERT_VALUES_EQUAL(subsystem->GetCounter("DetailedMetricsRollupBudgetExceeded", true)->Val(), 1);
    }
    Y_UNIT_TEST_F(ReplacementAfterResolution, TFixture) {
        Table(Database("A"), 1);
        auto replacement = MakeIntrusive<TDynamicCounters>(TCountableBase::EVisibility::Private);
        Table(replacement->GetSubgroup("database", "B"), 1);
        OnOutput = [&] { Root->ReplaceSubgroup("counters", "ydb_detailed", replacement); };
        UNIT_ASSERT_VALUES_EQUAL(Counts(0).at("A").second, 0);
        UNIT_ASSERT(Pull(10000).empty());
    }
    Y_UNIT_TEST_F(SplitAfterRollups, TFixture) {
        auto db = Database("A");
        Table(db, 1);
        Table(Database("B"), 1);
        Host->RegisterSubgroup("z", "after-databases", MakeIntrusive<TOnVisit>([&] {
            TLightWriteGuard guard(db->ReportLock);
            Table(db, 1, "new");
            ++db->PublishedGeneration;
        }));
        const auto first = Counts(10000);
        UNIT_ASSERT((first == TCounts{{"A", {1, 0}}, {"B", {1, 1}}}));
        Host->RemoveSubgroup("z", "after-databases");
        UNIT_ASSERT_VALUES_EQUAL(Counts(10000).at("A").second, 2);
    }
    Y_UNIT_TEST_F(TabletPagesStopAtTheBudget, TFixture) {
        auto db = Database("A");
        auto table = Table(db);
        size_t visits = 0;
        for (size_t i = 0; i < 150; ++i) {
            auto tablet = MakeIntrusive<TOnVisit>([&] {
                if (++visits == 65) {
                    TLightWriteGuard write(db->ReportLock);
                    ++db->PublishedGeneration;
                }
            });
            tablet->GetNamedCounter("name", "leaf");
            table->RegisterSubgroup("tablet_id", ToString(i), tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(Pull(0).size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(visits, 0);
        UNIT_ASSERT_VALUES_EQUAL(Pull(1000).size(), 1);
        UNIT_ASSERT(visits > 0 && visits < 64);
        visits = 0;
        UNIT_ASSERT_VALUES_EQUAL(Counts(1000000).at("A").second, 0);
        UNIT_ASSERT_VALUES_EQUAL(Counts(1000000).at("A").second, 150);
    }
    Y_UNIT_TEST_F(NativeByteBoundaries, TFixture) {
        auto table = Table(Database("A"));
        auto leaf = table->GetSubgroup("tablet_id", "0")->GetSubgroup("follower_id", "0");
#ifdef _sse2_
        constexpr ui32 bytesFor57Strings = 9468;
#else
        constexpr ui32 bytesFor57Strings = 9468 + 4 * (127 - 63);
#endif
        for (auto [count, bytes] : {std::pair{18u, 4636u}, std::pair{45u, 9428u}, std::pair{46u, bytesFor57Strings}}) {
            for (ui32 i = 0; i < count; ++i) leaf->GetNamedCounter("name", "m" + ToString(i));
            UNIT_ASSERT_VALUES_EQUAL(Pull(bytes).size(), count + 1);
            UNIT_ASSERT_VALUES_EQUAL(Pull(bytes - 1).size(), 1);
        }
        Host = Service->GetSubgroup("database", "outer")->GetSubgroup("host", "edge")
            ->GetSubgroup("ignored", TString(1025, 'x'))->GetSubgroup("host", "");
        Service->RemoveSubgroup("host", "");
        Table(Database("inside"), 1);
        UNIT_ASSERT_VALUES_EQUAL(Pull(644).size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Pull(643).size(), 1);
    }
    Y_UNIT_TEST_F(HistogramPublication, TFixture) {
        auto db = Database("A");
        auto table = Table(db);
        auto hist = table->GetNamedHistogram("name", "latency", ExplicitHistogram({10, 100}), true);
        hist->Collect(5.0, 2);
        TManualEvent started;
        OnOutput = [&] { started.Signal(); };
        TLightWriteGuard writer(db->ReportLock);
        hist->Reset();
        auto pull = std::async(std::launch::async, [&] { return Pull(10000); });
        started.Wait();
        hist->Collect(5.0, 7);
        hist->Collect(50.0, 3);
        writer.Release();
        const auto metrics = pull.get();
        auto* metric = FindIfPtr(metrics, [](const auto& m) { return m.Kind == EMetricType::HIST_RATE; });
        UNIT_ASSERT(metric);
        const auto* snapshot = (*metric->Values)[0].GetValue().AsHistogram();
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Value(0), 7);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Value(1), 3);
    }
}
}
