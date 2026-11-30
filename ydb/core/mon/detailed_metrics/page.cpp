#include "page.h"
#include "database.h"

#include <util/generic/hash_set.h>
#include <util/generic/is_in.h>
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
            // hash index slot. Up to 63 slots the native 16-wide index leaves
            // one slot empty at capacities 15, 31 and 63. Larger tables grow at 7/8.
            ui64 With(const TCharge& next) const {
                const ui64 count = Series + next.Series;
                const ui64 strings = Strings.size() + next.Strings.size();
                const ui64 stringBytes = StringBytes + next.StringBytes;
                const ui64 slack = strings < 15 ? 0 : strings < 63 ? 1 : (strings - 1) / 7;
                const ui64 slots = std::bit_ceil(strings + slack + 1) - 1;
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
            ui64 Generation = 0;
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
                for (const auto& table : database.Tables) {
                    auto path = table.Path;
                    std::optional<TString> after;
                    for (;;) {
                        std::optional<TReadGuard> guard;
                        if (database.Owner) {
                            guard.emplace(database.Owner->ReportLock);
                            if (database.Generation != database.Owner->PublishedGeneration) {
                                return false;
                            }
                        }
                        const auto page = table.Group->ReadLabelPage("tablet_id", after ? &*after : nullptr);
                        if (page.empty()) {
                            break;
                        }
                        for (const auto& [key, child] : page) {
                            auto* tablets = dynamic_cast<TDynamicCounters*>(child.Get());
                            if (tablets && IsVisible(child->Visibility(), Out.Visibility())) {
                                path.emplace_back(key.LabelName, key.LabelValue);
                                if (!Capture(*tablets, path, false)) {
                                    return false;
                                }
                                path.pop_back();
                            }
                        }
                        after = page.back().first.LabelValue;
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
                    entry.Generation = owner ? owner->PublishedGeneration : 0;
                    entry.Tables.push_back({path, &node});
                }

                TGroup group;
                TStackVec<TStringBuf, 8> pathNames;
                auto chargeLabel = [&](const TString& name, const TString& value) {
                    // Eager UA ingestion skips oversized labels and retains the first value per name.
                    if (name.size() > 1024 || value.size() > 1024 || IsIn(pathNames, TStringBuf(name))) {
                        return false;
                    }
                    Pending.Intern(name, Accepted);
                    Pending.Intern(value, Accepted);
                    return true;
                };
                for (const auto& [key, child] : table ? node.ReadSnapshotExcept("tablet_id") : node.ReadSnapshot()) {
                    if (!IsVisible(child->Visibility(), Out.Visibility())) {
                        continue;
                    }
                    if (auto* subgroup = dynamic_cast<TDynamicCounters*>(child.Get())) {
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
                    } else {
                        continue;
                    }
                    if (group.Samples.empty()) {
                        group.Path = path;
                        if (Limit) {
                            for (const auto& [name, value] : group.Path) {
                                if (chargeLabel(name, value)) {
                                    pathNames.push_back(name);
                                }
                            }
                        }
                    }
                    if (Limit) {
                        const size_t labels = pathNames.size() + chargeLabel(key.LabelName, key.LabelValue);
                        ++Pending.Series;
                        Pending.Values += 16 + 8 * (labels > 3 ? labels - 3 : 0);
                        if (sample.Histogram) {
                            Pending.Values += 24 + 16ull * sample.Histogram->Count();
                        }
                        if (!rollups && Accepted.With(Pending) > Limit) {
                            return false;
                        }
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
        , Limit(limit)
        , OversizedRollups(root->GetSubgroup("counters", "utils")->GetSubgroup("subsystem", "detailed_metrics")
            ->GetCounter("DetailedMetricsRollupBudgetExceeded", true))
    {}

    void TDetailedCountersPage::AcceptCounters(TDynamicCounters& counters, ICountableConsumer& consumer, TStringBuf serviceLabel) const {
        if (consumer.Visibility() == TCountableBase::EVisibility::Public &&
            serviceLabel == "counters=ydb_detailed" && IsVisible(counters.Visibility(), consumer.Visibility())) {
            if (TScrape(consumer, Limit).Write(counters)) {
                ++*OversizedRollups;
            }
        } else {
            TDynamicCountersPage::AcceptCounters(counters, consumer, serviceLabel);
        }
    }
}
