#include "counter_sampler.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/subsystems/metric_system.h>
#include <ydb/library/actors/metrics/lines/dynamic_group_line.h>
#include <util/digest/city.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NKikimr::NInMemoryMetricsMonitoring {
namespace {
using namespace NActors;
using namespace ::NMonitoring;

uint128 HashLabel(uint128 parent, TStringBuf name, TStringBuf value) {
    return CityHash128WithSeed(value.data(), value.size(),
        CityHash128WithSeed(name.data(), name.size(), parent));
}

struct TPage {
    TVector<TDynamicGroupField> Fields;
    TVector<TLineNumericValue> Values;
    uint128 SchemaId{};
};

// Accept visits siblings in key order. Stable buckets limit schema changes to
// a subset of pages when a producer adds or removes a counter.
class TCounterVisitor final : public ICountableConsumer {
public:
    explicit TCounterVisitor(const THashMap<uint128, ui64>& previousTotals)
        : PreviousTotals(previousTotals)
    {}

    std::array<TVector<TPage>, 128> Buckets;
    THashMap<uint128, ui64> CurrentTotals;

private:
    const THashMap<uint128, ui64>& PreviousTotals;
    TVector<NActors::TLabel> Labels;
    TVector<uint128> GroupIds{{0, 0}};

    void OnGroupBegin(const TString& name, const TString& value, const TDynamicCounters*) override {
        if (name || value) {
            Labels.push_back({name, value});
            GroupIds.push_back(HashLabel(GroupIds.back(), name, value));
        }
    }

    void OnGroupEnd(const TString& name, const TString& value, const TDynamicCounters*) override {
        if (name || value) {
            Labels.pop_back();
            GroupIds.pop_back();
        }
    }

    void Add(TString fieldName, uint128 id, EGroupValueType type, TLineNumericValue value, bool delta = false) {
        auto& pages = Buckets[id.first % Buckets.size()];
        if (pages.empty() || pages.back().Fields.size() == TDynamicGroupSchema::MaxFields) {
            pages.emplace_back();
        }
        TPage& page = pages.back();
        // Keep delta chunks distinct from previously stored totals for the same fields.
        ui64 format = static_cast<ui64>(type) | (ui64(delta) << 8);
        const ui64 identity[] = {id.first, id.second, format};
        page.SchemaId = CityHash128WithSeed(reinterpret_cast<const char*>(identity), sizeof(identity), page.SchemaId);
        page.Fields.push_back({std::move(fieldName), Labels, type});
        page.Values.push_back(value);
    }

    void AddDelta(const TString& field, uint128 id, ui64 total) {
        CurrentTotals.emplace(id, total);
        auto previous = PreviousTotals.find(id);
        if (previous != PreviousTotals.end() && total >= previous->second) {
            Add(field, id, EGroupValueType::Unsigned, total - previous->second, /*delta=*/true);
        }
    }

    TString ServiceMetric() const {
        for (const NActors::TLabel& label : Labels) {
            if (label.Name == "counters" && !label.Value.empty()) {
                return TStringBuilder() << DynamicCountersPrefix << label.Value;
            }
        }
        return {};
    }

    void PushSensor(const TString& name, const TString& value) {
        if (name != "sensor" && std::none_of(Labels.begin(), Labels.end(),
                [](const NActors::TLabel& label) { return label.Name == "sensor"; })) {
            Labels.push_back({"sensor", value});
        }
        Labels.push_back({name, value});
    }

    void OnCounter(const TString& name, const TString& value, const TCounterForPtr* counter) override {
        TString fieldName = ServiceMetric();
        if (fieldName.empty()) {
            return;
        }
        size_t depth = Labels.size();
        PushSensor(name, value);
        uint128 id = HashLabel(GroupIds.back(), name, value);
        if (counter->ForDerivative()) {
            TCounterForPtr::TValueBase total = counter->Val();
            if (total >= 0) {
                AddDelta(fieldName, id, total);
            }
        } else {
            Add(std::move(fieldName), id, EGroupValueType::Signed, i64(counter->Val()));
        }
        Labels.resize(depth);
    }

    void OnHistogram(const TString& name, const TString& value, IHistogramSnapshotPtr snapshot, bool derivative) override {
        TString field = ServiceMetric();
        if (field.empty()) {
            return;
        }
        size_t depth = Labels.size();
        PushSensor(name, value);
        Labels.push_back({"histogram_type", derivative ? "rate" : "gauge"});
        uint128 histogram = HashLabel(HashLabel(GroupIds.back(), name, value),
            Labels.back().Name, Labels.back().Value);
        for (ui32 i = 0; i < snapshot->Count(); ++i) {
            TBucketBound bound = snapshot->UpperBound(i);
            TString upper = bound == Max<double>() ? TString("+Inf") : ToString(bound);
            Labels.push_back({"upper_bound", upper});
            uint128 id = HashLabel(histogram, field, upper);
            TBucketValue count = snapshot->Value(i);
            if (derivative) {
                AddDelta(field, id, count);
            } else {
                Add(field, id, EGroupValueType::Unsigned, count);
            }
            Labels.pop_back();
        }
        Labels.resize(depth);
    }
};

class TCounterSampler final : public TActorBootstrapped<TCounterSampler> {
    struct TWriter {
        TDynamicGroupLine Line;
        TVector<TLineNumericValue> Pending;
    };
    TIntrusivePtr<TDynamicCounters> Counters;
    THashMap<uint128, TWriter> Writers;
    ui64 NextPageGeneration = 0;
    THashMap<uint128, ui64> PreviousTotals;

    void Collect() {
        Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup());
        IMetricSystem* metrics = GetMetricSystem();
        if (!metrics) {
            return;
        }
        TCounterVisitor sample(PreviousTotals);
        Counters->Accept({}, {}, sample);
        // Keep only series seen on this tick. Append retries reuse the computed deltas.
        PreviousTotals.swap(sample.CurrentTotals);
        THashMap<uint128, TWriter> next;
        bool pending = false;
        for (auto& bucket : sample.Buckets) {
            for (TPage& page : bucket) {
                TWriter& writer = next[page.SchemaId];
                if (auto old = Writers.find(page.SchemaId); old != Writers.end()) {
                    writer.Line = std::move(old->second.Line);
                }
                if (!writer.Line) {
                    TString name = TStringBuilder() << DynamicCountersPrefix << "page."
                        << page.SchemaId.first << '.' << page.SchemaId.second << '.' << ++NextPageGeneration;
                    writer.Line = TDynamicGroupLine::Create(metrics, name, std::move(page.Fields));
                }
                if (writer.Line && !writer.Line.Append(page.Values)) {
                    writer.Pending = std::move(page.Values);
                    pending = true;
                }
            }
        }
        Writers.swap(next);
        if (pending) {
            // Registration and refill happen on another mailbox. Retry this
            // observation once, without resampling or blocking the actor.
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(1));
        }
    }

    void Wakeup(TEvents::TEvWakeup::TPtr ev) {
        if (!ev->Get()->Tag) {
            Collect();
            return;
        }
        for (auto& [_, writer] : Writers) {
            if (!writer.Pending.empty()) {
                writer.Line.Append(writer.Pending);
                writer.Pending.clear();
            }
        }
    }

public:
    explicit TCounterSampler(TIntrusivePtr<TDynamicCounters> counters)
        : Counters(std::move(counters))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Collect();
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvents::TEvWakeup, Wakeup)
        cFunc(TEvents::TSystem::Poison, PassAway)
    )
};
} // namespace

NActors::IActor* CreateCounterSampler(TIntrusivePtr<::NMonitoring::TDynamicCounters> counters) {
    return new TCounterSampler(std::move(counters));
}
} // namespace NKikimr::NInMemoryMetricsMonitoring
