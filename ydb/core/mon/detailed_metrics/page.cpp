#include "page.h"
#include "database.h"

#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/vector.h>

#include <bit>
#include <optional>

namespace NKikimr::NDetailedMetrics {
    using namespace NMonitoring;

    namespace {
        using TPath = TVector<std::pair<TString, TString>>;

        struct TCharge {
            ui64 Series = 0;
            ui64 Values = 0;
            ui64 StringBytes = 0;
            THashSet<TString> Strings;

            void Intern(const TString& s, const TCharge& accepted) {
                if (!accepted.Strings.contains(s) && Strings.insert(s).second) {
                    StringBytes += sizeof(ui16) + s.size();
                }
            }

            // Eager UA SPACK input on 64-bit Linux. Metric slots grow by powers of two.
            // Each unique string occupies a length-prefixed buffer entry and one 32-bit
            // hash index slot. Budget the index at its 7/8 load factor.
            ui64 With(const TCharge& next) const {
                const ui64 count = Series + next.Series;
                const ui64 strings = Strings.size() + next.Strings.size();
                const ui64 stringBytes = StringBytes + next.StringBytes;
                const ui64 slots = strings ? std::bit_ceil(strings + (strings - 1) / 7 + 1) - 1 : 0;
                return 184 + (count ? 104 * std::bit_ceil(count) : 0) + Values + next.Values
                    + (stringBytes ? std::bit_ceil(stringBytes) : 0) + 4 * slots;
            }

            void Commit(TCharge& next) {
                Series += next.Series;
                Values += next.Values;
                StringBytes += next.StringBytes;
                Strings.insert(next.Strings.begin(), next.Strings.end());
            }
        };

        struct TSample {
            TString Name, Value;
            ui64 Scalar;
            IHistogramSnapshotPtr Histogram;
            bool Derivative, MemOnly;
        };

        struct TGroup {
            TPath Path;
            TVector<TSample> Samples;

            void Write(ICountableConsumer& out) const {
                for (const auto& [name, value] : Path) {
                    out.OnGroupBegin(name, value, nullptr);
                }
                for (const auto& sample : Samples) {
                    if (sample.Histogram) {
                        out.OnHistogramSnapshot(sample.Name, sample.Value, sample.Histogram, sample.Derivative, sample.MemOnly);
                    } else {
                        TCounterForPtr counter(sample.Derivative, TCountableBase::EVisibility::Public, sample.MemOnly);
                        counter.Set(sample.Scalar);
                        out.OnCounter(sample.Name, sample.Value, &counter);
                    }
                }
                for (auto i = Path.rbegin(); i != Path.rend(); ++i) {
                    out.OnGroupEnd(i->first, i->second, nullptr);
                }
            }
        };

        struct TTable {
            TPath Path;
            TDynamicCounterPtr Group;
        };

        struct TDatabase {
            TIntrusivePtr<TDatabaseCounters> Owner;
            TVector<TTable> Tables;
        };

        class TScrape {
        public:
            TScrape(ICountableConsumer& out, ui64 limit)
                : Out(out)
                , Limit(limit)
            {}

            bool Write(TDynamicCounters& root) {
                Out.OnGroupBegin({}, {}, &root);
                TPath path;
                Capture(root, path, true);
                Emit();
                const bool oversizedRollups = Limit && Accepted.Series && Accepted.With(Pending) > Limit;
                if (!oversizedRollups && Limit) {
                    for (const auto& [_, tables] : Databases) {
                        if (CaptureLeaves(tables)) {
                            Emit();
                        } else {
                            Pending = {};
                            Groups.clear();
                        }
                    }
                }
                Out.OnGroupEnd({}, {}, &root);
                return oversizedRollups;
            }

        private:
            void Emit() {
                for (const auto& group : Groups) {
                    group.Write(Out);
                }
                Accepted.Commit(Pending);
                Pending = {};
                Groups.clear();
            }

            bool CaptureLeaves(const TDatabase& database) {
                std::optional<TReadGuard> guard;
                if (database.Owner) {
                    guard.emplace(database.Owner->ReportLock);
                }
                for (const auto& table : database.Tables) {
                    auto path = table.Path;
                    for (const auto& [key, child] : table.Group->ReadSnapshot()) {
                        if (key.LabelName == "tablet_id" && IsVisible(child->Visibility(), Out.Visibility())) {
                            if (auto* tablets = dynamic_cast<TDynamicCounters*>(child.Get())) {
                                path.emplace_back(key.LabelName, key.LabelValue);
                                if (!Capture(*tablets, path, false)) {
                                    return false;
                                }
                                path.pop_back();
                            }
                        }
                    }
                }
                return true;
            }

            bool Capture(TDynamicCounters& node, TPath& path, bool rollups, TDatabaseCounters* owner = nullptr) {
                std::optional<TReadGuard> guard;
                if (auto* database = dynamic_cast<TDatabaseCounters*>(&node)) {
                    owner = database;
                    guard.emplace(database->ReportLock);
                }
                const bool table = rollups && !path.empty() && path.back().first == "table";
                if (table && Limit) {
                    std::pair<TString, TString> database;
                    for (const auto& [name, value] : path) {
                        if (name == "monitoring_project_id") {
                            database.first = value;
                        } else if (name == "database") {
                            database.second = value;
                        }
                    }
                    auto& entry = Databases[database];
                    entry.Owner = owner;
                    entry.Tables.push_back({path, &node});
                }

                TGroup group;
                for (const auto& [key, child] : node.ReadSnapshot()) {
                    if (!IsVisible(child->Visibility(), Out.Visibility())) {
                        continue;
                    }
                    if (auto* subgroup = dynamic_cast<TDynamicCounters*>(child.Get())) {
                        if (table && key.LabelName == "tablet_id") {
                            continue;
                        }
                        path.emplace_back(key.LabelName, key.LabelValue);
                        if (!Capture(*subgroup, path, rollups, owner)) {
                            return false;
                        }
                        path.pop_back();
                        continue;
                    }

                    TSample sample{key.LabelName, key.LabelValue, 0, {}, false, child->IsMemOnly()};
                    if (const auto* counter = dynamic_cast<const TCounterForPtr*>(child.Get())) {
                        sample.Scalar = counter->Val();
                        sample.Derivative = counter->ForDerivative();
                    } else if (const auto* hist = dynamic_cast<const THistogramCounter*>(child.Get())) {
                        sample.Histogram = hist->Snapshot();
                        sample.Derivative = hist->ForDerivative();
                        Pending.Values += 24 + 16ull * sample.Histogram->Count();
                    } else {
                        continue;
                    }
                    if (group.Samples.empty()) {
                        group.Path = path;
                        for (const auto& [name, value] : path) {
                            Pending.Intern(name, Accepted);
                            Pending.Intern(value, Accepted);
                        }
                    }
                    Pending.Intern(key.LabelName, Accepted);
                    Pending.Intern(key.LabelValue, Accepted);
                    ++Pending.Series;
                    // One point; three label pairs fit inline, including the metric name.
                    Pending.Values += 16 + 8 * (path.size() > 2 ? path.size() - 2 : 0);
                    if (!rollups && Accepted.With(Pending) > Limit) {
                        return false;
                    }
                    group.Samples.push_back(std::move(sample));
                }
                if (!group.Samples.empty()) {
                    Groups.push_back(std::move(group));
                }
                return true;
            }

            ICountableConsumer& Out;
            const ui64 Limit;
            TMap<std::pair<TString, TString>, TDatabase> Databases;
            TCharge Accepted;
            TCharge Pending;
            TVector<TGroup> Groups;
        };
    }

    TDetailedCountersPage::TDetailedCountersPage(const TString& path, const TString& title, TDynamicCounterPtr root, ui64 limit)
        : TDynamicCountersPage(path, title, root)
        , Root(std::move(root))
        , Limit(limit)
        , OversizedRollups(Root->GetSubgroup("counters", "utils")->GetSubgroup("subsystem", "detailed_metrics")
            ->GetCounter("DetailedMetricsRollupBudgetExceeded", true))
    {}

    void TDetailedCountersPage::AcceptCounters(TDynamicCounters& counters, ICountableConsumer& consumer) const {
        if (consumer.Visibility() == TCountableBase::EVisibility::Public &&
            Root->FindSubgroup("counters", "ydb_detailed").Get() == &counters) {
            if (TScrape(consumer, Limit).Write(counters)) {
                ++*OversizedRollups;
            }
        } else {
            TDynamicCountersPage::AcceptCounters(counters, consumer);
        }
    }
}
