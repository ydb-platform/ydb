#include "page.h"
#include <ydb/core/base/counters.h>
#include <ydb/core/base/detailed_metrics_counters.h>
#include <util/generic/algorithm.h>
#include <util/generic/adaptor.h>
#include <util/generic/hash_set.h>
#include <bit>
#include <optional>

namespace NKikimr::NDetailedMetrics {
using namespace NMonitoring;
namespace {
using TPath = TVector<std::pair<TString, TString>>;
struct TSize {
    ui64 Series = 0, Values = 0, StringBytes = 0;
    // Eager SPACK input on 64-bit Linux: 184-byte header and 104 bytes per allocated metric slot.
    // The string pool rounds its buffer to a power of two and keeps a 32-bit index per hash slot.
    ui64 Bytes(size_t strings) const {
        // The agent's Abseil index uses groups of 16 slots with SSE2, 8 otherwise.
#ifdef _sse2_
        constexpr size_t width = 16;
#else
        constexpr size_t width = 8;
#endif
        const ui64 slack = strings < width - 1 ? 0 : strings < 4 * width - 1 ? 1 : (strings - 1) / 7;
        return 184 + 104 * (Series ? std::bit_ceil(Series) : 0) + Values
            + (StringBytes ? std::bit_ceil(StringBytes) : 0) + 4 * (std::bit_ceil(strings + slack + 1) - 1);
    }
};
struct TSample {
    TString Name, Value;
    ui64 Scalar = 0;
    IHistogramSnapshotPtr Histogram;
    bool Derivative, MemOnly;
    void Write(ICountableConsumer& out) const {
        if (Histogram) {
            out.OnHistogramSnapshot(Name, Value, Histogram, Derivative, MemOnly);
        } else {
            TCounterForPtr counter(Derivative, TCountableBase::EVisibility::Public, MemOnly);
            counter.Set(Scalar);
            out.OnCounter(Name, Value, &counter);
        }
    }
};
struct TTable {
    TString Name;
    TDynamicCounterPtr Group;
};
struct TDatabase {
    TPath Path;
    TIntrusivePtr<TDatabaseCounters> Owner;
    ui64 Generation;
    TVector<TTable> Tables;
};
struct TScrape {
    ICountableConsumer& Out;
    const ui64 Limit;
    TMultiMap<std::pair<TString, TString>, TDatabase> Databases;
    TVector<std::pair<TPath, TVector<TSample>>> Groups;
    TSize Size;
    THashSet<TString> Strings;
    TVector<TString> NewStrings;

    void Intern(const TString& s) {
        if (Strings.insert(s).second) {
            NewStrings.push_back(s);
            Size.StringBytes += sizeof(ui16) + s.size();
        }
    }
    void Emit() {
        for (const auto& [path, samples] : Groups) {
            for (const auto& [k, v] : path) Out.OnGroupBegin(k, v, nullptr);
            for (const auto& sample : samples) sample.Write(Out);
            for (const auto& [k, v] : Reversed(path)) Out.OnGroupEnd(k, v, nullptr);
        }
        Groups.clear();
        NewStrings.clear();
    }
    bool Capture(TDynamicCounters& node, TPath& path, bool rollups, TDatabase* database = nullptr) {
        auto* db = rollups ? dynamic_cast<TDatabaseCounters*>(&node) : nullptr;
        std::optional<TLightReadGuard> guard;
        if (db) {
            guard.emplace(db->ReportLock);
            if (Limit) {
                std::pair<TString, TString> key;
                for (const auto& [k, v] : path) {
                    if (k == "monitoring_project_id") key.first = v;
                    if (k == "database") key.second = v;
                }
                database = &Databases.emplace(key, TDatabase{path, db, db->PublishedGeneration, {}})->second;
            }
        }
        const bool table = rollups && !path.empty() && path.back().first == "table";
        if (table && database) {
            database->Tables.push_back({path.back().second, &node});
        }
        TVector<TSample> samples;
        TStackVec<TString, 8> names;
        // UA discards oversized labels and keeps the first valid value for each name.
        auto label = [&](const TString& k, const TString& v) {
            if (k.size() > 1024 || v.size() > 1024 || Find(names, k) != names.end()) return false;
            Intern(k);
            Intern(v);
            return true;
        };
        for (const auto& [id, child] : table ? node.ReadSnapshotExcept("tablet_id") : node.ReadSnapshot()) {
            const auto& [k, v] = id;
            if (!IsVisible(child->Visibility(), Out.Visibility())) continue;
            if (auto* sub = dynamic_cast<TDynamicCounters*>(child.Get())) {
                path.emplace_back(k, v);
                if (!Capture(*sub, path, rollups, database)) return false;
                path.pop_back();
                continue;
            }
            TSample sample{k, v, 0, {}, false, child->IsMemOnly()};
            if (auto* c = dynamic_cast<TCounterForPtr*>(child.Get())) {
                sample.Scalar = c->Val();
                sample.Derivative = c->ForDerivative();
            } else if (auto* h = dynamic_cast<THistogramCounter*>(child.Get())) {
                sample.Histogram = h->Snapshot();
                sample.Derivative = h->ForDerivative();
            } else {
                continue;
            }
            if (Limit) {
                if (samples.empty()) {
                    for (const auto& [name, value] : path) {
                        if (label(name, value)) names.push_back(name);
                    }
                }
                const ui64 labels = names.size() + label(k, v);
                ++Size.Series;
                // One 16-byte point. Three label pairs fit inline.
                Size.Values += 16 + (labels > 3 ? 8 * (labels - 3) : 0);
                if (sample.Histogram) Size.Values += 24 + 16ull * sample.Histogram->Count();
                if (!rollups && Size.Bytes(Strings.size()) > Limit) return false;
            }
            samples.push_back(std::move(sample));
        }
        if (samples) Groups.emplace_back(path, std::move(samples));
        if (db) {
            guard.reset();
            Emit(); // Mandatory rollups can be encoded one database at a time.
        }
        return true;
    }
    bool Leaves(const TDatabase& db, const TTable& table) {
        auto path = db.Path;
        path.emplace_back("table", table.Name);
        std::optional<TString> after;
        for (;;) {
            const auto page = table.Group->ReadLabelPage("tablet_id", after ? &*after : nullptr);
            // Validate the previous page, including on the final empty read.
            // A concurrent publication discards all staged detail for this database.
            {
                TLightReadGuard guard(db.Owner->ReportLock);
                if (db.Owner->PublishedGeneration != db.Generation) return false;
            }
            if (page.empty()) return true;
            for (const auto& [id, child] : page) {
                auto* group = dynamic_cast<TDynamicCounters*>(child.Get());
                if (!group || !IsVisible(group->Visibility(), Out.Visibility())) continue;
                path.emplace_back(id.LabelName, id.LabelValue);
                if (!Capture(*group, path, false)) return false;
                path.pop_back();
            }
            after = page.back().first.LabelValue;
        }
    }
    bool Write(TDynamicCounters& root) {
        Out.OnGroupBegin({}, {}, &root);
        TPath path;
        Capture(root, path, true);
        Emit();
        const bool oversized = Limit && Size.Series && Size.Bytes(Strings.size()) > Limit;
        if (!oversized) {
            for (const auto& [_, db] : Databases) {
                const TSize before = Size;
                if (AllOf(db.Tables, [&](const auto& t) { return Leaves(db, t); })) {
                    Emit();
                } else {
                    for (const auto& s : NewStrings) Strings.erase(s);
                    NewStrings.clear();
                    Groups.clear();
                    Size = before;
                }
            }
        }
        Out.OnGroupEnd({}, {}, &root);
        return oversized;
    }
};
}
TIntrusivePtr<TDynamicCountersPage> MakeDetailedCountersPage(const TString& path, const TString& title, TDynamicCounterPtr root, ui64 limit) {
    auto page = MakeIntrusive<TDynamicCountersPage>(path, title, root);
    page->PublicExport = {"counters", "ydb_detailed", [limit, root](TDynamicCounters& group, ICountableConsumer& out) {
        if (TScrape{.Out = out, .Limit = limit}.Write(group)) {
            GetServiceCounters(root, "utils")->GetSubgroup("subsystem", "detailed_metrics")
                ->GetCounter("DetailedMetricsRollupBudgetExceeded", true)->Inc();
        }
    }};
    return page;
}
}
