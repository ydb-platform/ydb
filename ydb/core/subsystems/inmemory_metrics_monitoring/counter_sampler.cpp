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
    std::array<TVector<TPage>, 128> Buckets;

private:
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

    void Add(TString fieldName, uint128 id, EGroupValueType type, TLineNumericValue value) {
        auto& pages = Buckets[id.first % Buckets.size()];
        if (pages.empty() || pages.back().Fields.size() == TDynamicGroupSchema::MaxFields) {
            pages.emplace_back();
        }
        auto& page = pages.back();
        const ui64 identity[] = {id.first, id.second, static_cast<ui64>(type)};
        page.SchemaId = CityHash128WithSeed(reinterpret_cast<const char*>(identity), sizeof(identity), page.SchemaId);
        page.Fields.push_back({std::move(fieldName), Labels, type});
        page.Values.push_back(value);
    }

    TString ServiceMetric() const {
        for (const auto& label : Labels) {
            if (label.Name == "counters" && !label.Value.empty()) {
                return TStringBuilder() << DynamicCountersPrefix << label.Value;
            }
        }
        return {};
    }

    void PushSensor(const TString& name, const TString& value) {
        if (name != "sensor" && std::none_of(Labels.begin(), Labels.end(),
                [](const auto& label) { return label.Name == "sensor"; })) {
            Labels.push_back({"sensor", value});
        }
        Labels.push_back({name, value});
    }

    void OnCounter(const TString& name, const TString& value, const TCounterForPtr* counter) override {
        TString fieldName = ServiceMetric();
        if (fieldName.empty()) {
            return;
        }
        const auto depth = Labels.size();
        PushSensor(name, value);
        const auto id = HashLabel(GroupIds.back(), name, value);
        if (counter->ForDerivative()) {
            Add(std::move(fieldName), id, EGroupValueType::Unsigned, ui64(counter->Val()));
        } else {
            Add(std::move(fieldName), id, EGroupValueType::Signed, i64(counter->Val()));
        }
        Labels.resize(depth);
    }

    void OnHistogram(const TString& name, const TString& value, IHistogramSnapshotPtr snapshot, bool derivative) override {
        const TString field = ServiceMetric();
        if (field.empty()) {
            return;
        }
        const auto depth = Labels.size();
        PushSensor(name, value);
        Labels.push_back({"histogram_type", derivative ? "rate" : "gauge"});
        const auto histogram = HashLabel(HashLabel(GroupIds.back(), name, value),
            Labels.back().Name, Labels.back().Value);
        for (ui32 i = 0; i < snapshot->Count(); ++i) {
            const double bound = snapshot->UpperBound(i);
            const TString upper = bound == Max<double>() ? TString("+Inf") : ToString(bound);
            Labels.push_back({"upper_bound", upper});
            Add(field, HashLabel(histogram, field, upper), EGroupValueType::Unsigned, snapshot->Value(i));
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

    void Collect() {
        Schedule(TDuration::Seconds(15), new TEvents::TEvWakeup());
        auto* metrics = GetMetricSystem();
        if (!metrics) {
            return;
        }
        TCounterVisitor sample;
        Counters->Accept({}, {}, sample);
        THashMap<uint128, TWriter> next;
        bool pending = false;
        for (auto& bucket : sample.Buckets) {
            for (auto& page : bucket) {
                auto& writer = next[page.SchemaId];
                if (auto old = Writers.find(page.SchemaId); old != Writers.end()) {
                    writer.Line = std::move(old->second.Line);
                }
                if (!writer.Line) {
                    const TString name = TStringBuilder() << DynamicCountersPrefix << "page."
                        << page.SchemaId.first << '.' << page.SchemaId.second;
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
