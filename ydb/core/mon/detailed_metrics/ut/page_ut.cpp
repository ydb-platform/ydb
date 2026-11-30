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
            IOutputStream& Output() override {
                if (BeforeOutput) {
                    std::exchange(BeforeOutput, {})();
                }
                return TMonService2HttpRequest::Output();
            }
            std::function<void()> BeforeOutput;
            TString Uri;
        };

        struct TOnVisit : TDynamicCounters {
            explicit TOnVisit(std::function<void()> visit) : Visit(std::move(visit)) {}
            EVisibility Visibility() const override {
                Visit();
                return TDynamicCounters::Visibility();
            }
            std::function<void()> Visit;
        };

        struct TFixture {
            std::function<void()> BeforeOutput;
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
                request.BeforeOutput = BeforeOutput;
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

        Y_UNIT_TEST(ReplacementAfterResolutionStillFoldsSelectedService) {
            TFixture f;
            f.AddLeaf(f.AddTable(f.Host->GetSubgroup("database", "A")), 1);
            auto replacement = MakeIntrusive<TDynamicCounters>(TCountableBase::EVisibility::Private);
            f.AddLeaf(f.AddTable(replacement->GetSubgroup("database", "B")), 2);
            f.BeforeOutput = [&] { f.Root->ReplaceSubgroup("counters", "ydb_detailed", replacement); };
            const auto scrape = f.Pull(0);
            UNIT_ASSERT_VALUES_EQUAL(scrape.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(scrape), 0);
            f.BeforeOutput = {};
            UNIT_ASSERT(f.Pull(10000).empty());
        }

        Y_UNIT_TEST(SplitBetweenPassesFoldsOnlyThatDatabaseForOnePull) {
            TFixture f;
            auto db = MakeIntrusive<TDatabaseCounters>();
            f.Host->RegisterSubgroup("database", "A", db);
            f.AddLeaf(f.AddTable(db), 1);
            f.AddLeaf(f.AddTable(f.Host->GetSubgroup("database", "B")), 2);
            // This sibling sorts after the databases. Its first visit forces a report
            // after A's rollups were captured and before any leaves are admitted.
            bool split = false;
            f.Host->RegisterSubgroup("z", "after-databases", MakeIntrusive<TOnVisit>([&] {
                if (!std::exchange(split, true)) {
                    TWriteGuard guard(db->ReportLock);
                    f.AddLeaf(f.AddTable(db, "new"), 3);
                    ++db->PublishedGeneration;
                }
            }));
            const auto first = f.Pull(10000);
            UNIT_ASSERT(split);
            UNIT_ASSERT_VALUES_EQUAL(first.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(first, "A"), 0);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(first, "B"), 1);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(10000), "A"), 2);
        }

        Y_UNIT_TEST(TabletPagesStopAtTheBudget) {
            TFixture f;
            auto table = f.AddTable(f.Host->GetSubgroup("database", "A"));
            size_t visits = 0;
            for (size_t i = 0; i < 150; ++i) {
                auto tablet = MakeIntrusive<TOnVisit>([&] { ++visits; });
                tablet->GetNamedCounter("name", "leaf")->Set(17);
                table->RegisterSubgroup("tablet_id", ToString(i), tablet);
            }
            UNIT_ASSERT_VALUES_EQUAL(f.Pull(0).size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(visits, 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Pull(1000).size(), 1);
            UNIT_ASSERT(visits > 0 && visits < 64);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(1000000)), 150);
        }

        Y_UNIT_TEST(SmallStringIndexNativeBoundaries) {
            TFixture f;
            auto table = f.AddTable(f.Host->GetSubgroup("database", "A"));
            auto leaf = table->GetSubgroup("tablet_id", "0")->GetSubgroup("follower_id", "0");
            // These limits are native eager UA BytesSize() for 29 and 57 interned strings.
            for (auto [count, limit] : {std::pair{18u, 4636u}, std::pair{46u, 9468u}}) {
                for (ui32 i = 0; i < count; ++i) {
                    leaf->GetNamedCounter("name", "m" + ToString(i))->Set(i);
                }
                UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(limit)), count);
                UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(limit - 1)), 0);
            }
        }

        Y_UNIT_TEST(RepeatedAndOversizedWrapperLabelsUseNativeInputCharge) {
            TFixture f;
            auto service = f.Root->FindSubgroup("counters", "ydb_detailed");
            auto wrapper = service->GetSubgroup("database", "outer")->GetSubgroup("host", "edge")
                ->GetSubgroup("ignored", TString(1025, 'x'));
            auto db = wrapper->GetSubgroup("host", "")->GetSubgroup("database", "inside");
            f.AddLeaf(f.AddTable(db), 1);
            // Native charge after the input discards the oversized label and repeated keys.
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(644)), 1);
            UNIT_ASSERT_VALUES_EQUAL(Leaves(f.Pull(643)), 0);
        }

        Y_UNIT_TEST(CumulativeHistogramPublishedAsOneValue) {
            TFixture f;
            auto db = MakeIntrusive<TDatabaseCounters>();
            f.Host->RegisterSubgroup("database", "A", db);
            auto table = f.AddTable(db);
            table->RegisterSubgroup("probe", "lock", MakeIntrusive<TOnVisit>([&] {
                const bool unlocked = db->ReportLock.TryAcquireWrite();
                if (unlocked) {
                    db->ReportLock.ReleaseWrite();
                }
                UNIT_ASSERT_C(!unlocked, "histogram capture must hold the database read lock");
            }));
            auto hist = table->GetNamedHistogram("name", "latency", ExplicitHistogram({10, 100}), true);
            hist->Collect(5.0, 2);
            TManualEvent started;
            std::future<TVector<TMetricData>> scrape;
            {
                TWriteGuard guard(db->ReportLock);
                hist->Reset();
                scrape = std::async(std::launch::async, [&] {
                    f.BeforeOutput = [&] { started.Signal(); };
                    return f.Pull(10000);
                });
                started.Wait();
                hist->Collect(5.0, 7);
                hist->Collect(50.0, 3);
                ++db->PublishedGeneration;
            }
            const auto result = scrape.get();
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 2);
            const auto metric = std::find_if(result.begin(), result.end(), [](const auto& m) {
                return m.Kind == EMetricType::HIST_RATE;
            });
            UNIT_ASSERT(metric != result.end());
            const auto* snapshot = (*metric->Values)[0].GetValue().AsHistogram();
            UNIT_ASSERT_VALUES_EQUAL(snapshot->Value(0), 7);
            UNIT_ASSERT_VALUES_EQUAL(snapshot->Value(1), 3);
        }
    }
}
