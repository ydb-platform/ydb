#include <ydb/core/mon/detailed_metrics/database.h>
#include <ydb/core/mon/detailed_metrics/page.h>

#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/system/event.h>
#include <algorithm>
#include <future>

namespace NKikimr::NDetailedMetrics {
    using namespace NMonitoring;

    namespace {
        class TRequest : public TMonService2HttpRequest {
        public:
            TRequest(IOutputStream* out, TString path, TString uri)
                : TMonService2HttpRequest(out, nullptr, nullptr, nullptr, path, nullptr)
                , Uri(std::move(uri))
            {}

            TStringBuf GetUri() const override { return Uri; }
            TString Uri;
        };

        struct TFixture {
            TDynamicCounterPtr Root = MakeIntrusive<TDynamicCounters>();
            TDynamicCounterPtr Host = Root->GetSubgroup("counters", "ydb_detailed")->GetSubgroup("host", "");

            static TDynamicCounterPtr AddTable(TDynamicCounterPtr db, const TString& name = "T") {
                auto table = db->GetSubgroup("table", name);
                table->GetNamedCounter("name", "rows")->Set(3);
                return table;
            }

            static void AddLeaf(TDynamicCounterPtr table, size_t id) {
                auto group = table->GetSubgroup("tablet_id", ToString(id))->GetSubgroup("follower_id", "0");
                group->GetNamedCounter("name", "leaf", true)->Set(17);
            }

            TString Response(ui64 limit, const TString& path, const TString& uri) {
                TDetailedCountersPage page("counters", "Counters", Root, limit);
                TStringStream out;
                TRequest request(&out, path, uri);
                page.Output(request);
                const auto endHeaders = out.Str().find("\r\n\r\n");
                UNIT_ASSERT_UNEQUAL(endHeaders, TString::npos);
                return out.Str().substr(endHeaders + 4);
            }

            TVector<TMetricData> Pull(ui64 limit, const TString& path = "/counters=ydb_detailed/spack",
                    const TString& uri = "/counters/counters=ydb_detailed/spack") {
                const TString body = Response(limit, path, uri);
                TStringInput wire(body);
                TCollectingConsumer decoded;
                DecodeSpackV1(&wire, &decoded);
                return std::move(decoded.Metrics);
            }
        };

        size_t Leaves(const TVector<TMetricData>& metrics, TStringBuf database = {}) {
            return std::count_if(metrics.begin(), metrics.end(), [&](const auto& metric) {
                const auto db = metric.Labels.Find("database");
                return metric.Labels.Find("tablet_id").Defined() && (database.empty() || (db && db->Value() == database));
            });
        }
    }

    Y_UNIT_TEST_SUITE(TDetailedMetricsScrape) {
        Y_UNIT_TEST(PathPrioritySkipsOneDatabaseAndContinuesOnSameScrape) {
            TFixture f;
            for (const auto& [db, count] : TVector<std::pair<TString, size_t>>{{"C", 1}, {"B", 2}, {"A", 4}}) {
                auto table = f.AddTable(f.Host->GetSubgroup("database", db));
                for (size_t i = 0; i < count; ++i) {
                    f.AddLeaf(table, i);
                }
            }
            const auto scrape = f.Pull(1650);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(scrape, "A"), 4);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(scrape, "B"), 0);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(scrape, "C"), 1);
            UNIT_ASSERT_VALUES_EQUAL(scrape.size(), 8);
            for (const auto& metric : scrape) {
                if (!metric.Labels.Find("tablet_id")) {
                    UNIT_ASSERT_VALUES_EQUAL((*metric.Values)[0].GetValue().AsDouble(), 3);
                }
            }
        }

        Y_UNIT_TEST(FirstPullAcrossCapacityBoundaryAndImmediateRecovery) {
            TFixture f;
            auto table = f.AddTable(f.Host->GetSubgroup("database", "A"));
            for (size_t i = 0; i < 7; ++i) {
                f.AddLeaf(table, i);
            }
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(1650)), 7);
            f.AddLeaf(table, 7);
            UNIT_ASSERT_VALUES_EQUAL(f.Pull(1650).size(), 1);
            table->RemoveSubgroup("tablet_id", "7");
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(1650)), 7);
        }

        Y_UNIT_TEST(ZeroLimitAfterLeaflessReportAndUnattachedDatabase) {
            TFixture f;
            auto db = MakeIntrusive<TDatabaseCounters>();
            auto table = f.AddTable(db);
            UNIT_ASSERT(f.Pull(0).empty());
            f.Host->RegisterSubgroup("database", "A", db);
            UNIT_ASSERT_VALUES_EQUAL(f.Pull(0).size(), 1);
            f.AddLeaf(table, 0);
            auto scrape = f.Pull(0, {}, "/counters?labels=counters=ydb_detailed&@format=spack");
            UNIT_ASSERT_VALUES_EQUAL(scrape.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(scrape), 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Pull(1).size(), 1);
            auto floor = f.Root->FindSubgroup("counters", "utils")->FindSubgroup("subsystem", "detailed_metrics")
                ->FindCounter("DetailedMetricsRollupBudgetExceeded");
            UNIT_ASSERT(floor && floor->Val() == 1);
        }

        Y_UNIT_TEST(PublicFormatsFoldWhileDirectInspectionShowsLeaves) {
            TFixture f;
            const auto project = f.Root->FindSubgroup("counters", "ydb_detailed")->GetSubgroup("monitoring_project_id", "p");
            auto table = f.AddTable(project->GetSubgroup("database", "A"));
            f.AddLeaf(table, 1);
            const auto detail = f.Pull(0, "/counters=ydb_detailed/monitoring_project_id=p/spack");
            UNIT_ASSERT_VALUES_EQUAL(Leaves(detail), 1);
            for (const TString format : {"json", "prometheus"}) {
                const TString path = "/counters=ydb_detailed/name_label=name/" + format;
                const auto folded = f.Response(0, path, "/counters" + path);
                UNIT_ASSERT_C(folded.Contains("rows") && !folded.Contains("tablet_id"), folded);
                const auto published = f.Response(10000, path, "/counters" + path);
                UNIT_ASSERT_C(published.Contains("tablet_id"), published);
            }
        }

        Y_UNIT_TEST(WholeReportVisibilityAndCumulativeValues) {
            TFixture f;
            auto db = MakeIntrusive<TDatabaseCounters>();
            f.Host->RegisterSubgroup("database", "A", db);
            auto table = f.AddTable(db);
            for (size_t i = 0; i < 7; ++i) {
                f.AddLeaf(table, i);
            }
            TManualEvent started;
            std::future<TVector<TMetricData>> scrape;
            {
                TWriteGuard report(db->ReportLock);
                f.AddLeaf(table, 7);
                scrape = std::async(std::launch::async, [&] {
                    started.Signal();
                    return f.Pull(1650);
                });
                started.Wait();
                table->RemoveSubgroup("tablet_id", "0");
            }
            const auto received = scrape.get();
            UNIT_ASSERT_VALUES_EQUAL(Leaves(received), 7);
            for (const auto& metric : received) {
                if (metric.Labels.Find("tablet_id")) {
                    UNIT_ASSERT_VALUES_EQUAL((*metric.Values)[0].GetValue().AsUint64(), 17);
                }
            }
        }
    }
}
