#include "sensor_set.h"
#include "private.h"

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/monlib/metrics/summary_snapshot.h>

namespace NYT::NProfiling {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = SolomonLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

template <class TCube, class TState>
typename TCube::TProjectionCookie& GetProjectionCookie(TState& state)
{
    if constexpr (std::is_same_v<TState, THistogramState>) {
        return std::get<typename TCube::TProjectionCookie>(state.ProjectionCookie);
    } else {
        return state.ProjectionCookie;
    }
}

template <class TCube, class TState>
void AddToCube(TCube* cube, TState* state)
{
    state->ProjectionCookie = cube->AddAll(*state->TagSet);
    // The tag set is needed only to rebuild projections when a dynamic tag is renamed.
    if (state->TagSet->DynamicTags().empty()) {
        state->TagSet.reset();
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSensorSet::TSensorSet(
    TSensorOptions options,
    i64 iteration,
    int windowSize,
    int gridFactor)
    : Options_(std::move(options))
    , GridFactor_(gridFactor)
    , CountersCube_{windowSize, iteration}
    , TimeCountersCube_{windowSize, iteration}
    , GaugesCube_{windowSize, iteration}
    , SummariesCube_{windowSize, iteration}
    , TimersCube_{windowSize, iteration}
    , TimeHistogramsCube_{windowSize, iteration}
    , GaugeHistogramsCube_{windowSize, iteration}
    , RateHistogramsCube_{windowSize, iteration}
{ }

bool TSensorSet::IsEmpty() const
{
    return Counters_.empty() &&
        Gauges_.empty() &&
        Summaries_.empty() &&
        Timers_.empty() &&
        TimeHistograms_.empty() &&
        GaugeHistograms_.empty() &&
        RateHistograms_.empty();
}

void TSensorSet::Profile(const TWeakProfiler& profiler)
{
    CubeSize_ = profiler.Gauge("/cube_size");
    SensorsEmitted_ = profiler.Gauge("/sensors_emitted");
}

void TSensorSet::ValidateOptions(const TSensorOptions& options)
{
    if (!Options_.IsCompatibleWith(options)) {
        OnError(TError("Conflicting sensor settings")
            .With("current", ToString(Options_))
            .With("provided", ToString(options)));
    }
}

void TSensorSet::AddCounter(TCounterStatePtr counter)
{
    InitializeType(ESensorType::Counter);
    AddToCube(&CountersCube_, counter.Get());
    Counters_.emplace(std::move(counter));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddGauge(TGaugeStatePtr gauge)
{
    InitializeType(ESensorType::Gauge);
    AddToCube(&GaugesCube_, gauge.Get());
    Gauges_.emplace(std::move(gauge));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddSummary(TSummaryStatePtr summary)
{
    InitializeType(ESensorType::Summary);
    AddToCube(&SummariesCube_, summary.Get());
    Summaries_.emplace(std::move(summary));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddTimerSummary(TTimerSummaryStatePtr timer)
{
    InitializeType(ESensorType::Timer);
    AddToCube(&TimersCube_, timer.Get());
    Timers_.emplace(std::move(timer));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddTimeCounter(TTimeCounterStatePtr counter)
{
    InitializeType(ESensorType::TimeCounter);
    AddToCube(&TimeCountersCube_, counter.Get());
    TimeCounters_.emplace(std::move(counter));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddTimeHistogram(THistogramStatePtr histogram)
{
    InitializeType(ESensorType::TimeHistogram);
    AddToCube(&TimeHistogramsCube_, histogram.Get());
    TimeHistograms_.emplace(std::move(histogram));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddGaugeHistogram(THistogramStatePtr histogram)
{
    InitializeType(ESensorType::GaugeHistogram);
    AddToCube(&GaugeHistogramsCube_, histogram.Get());
    GaugeHistograms_.emplace(std::move(histogram));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::AddRateHistogram(THistogramStatePtr histogram)
{
    InitializeType(ESensorType::RateHistogram);
    AddToCube(&RateHistogramsCube_, histogram.Get());
    RateHistograms_.emplace(std::move(histogram));
    CubeSize_.Update(GetCubeSize());
}

void TSensorSet::RenameDynamicTag(const TDynamicTagPtr& dynamicTag, TTagId newTag)
{
    auto doRename = [&] (auto& cube, const auto& sensors) {
        using TCube = std::remove_reference_t<decltype(cube)>;

        for (const auto& sensor : sensors) {
            if (!sensor->TagSet) {
                continue;
            }
            for (auto [tag, index] : sensor->TagSet->DynamicTags()) {
                if (tag == dynamicTag) {
                    cube.RemoveAll(std::move(GetProjectionCookie<TCube>(*sensor)));
                    sensor->TagSet->SetTagId(index, newTag);
                    sensor->ProjectionCookie = cube.AddAll(*sensor->TagSet);
                }
            }
        }
    };

    doRename(CountersCube_, Counters_);
    doRename(GaugesCube_, Gauges_);
    doRename(SummariesCube_, Summaries_);
    doRename(TimersCube_, Timers_);
    doRename(TimeHistogramsCube_, TimeHistograms_);
    doRename(GaugeHistogramsCube_, GaugeHistograms_);
    doRename(RateHistogramsCube_, RateHistograms_);
}

int TSensorSet::Collect()
{
    int count = 0;

    auto collect = [&] (auto& set, auto& cube, auto doRead) {
        using TElement = typename std::remove_reference_t<decltype(set)>::key_type;
        using TCube = std::remove_reference_t<decltype(cube)>;

        std::deque<TElement> toRemove;

        cube.StartIteration();
        for (auto it = set.begin(); it != set.end(); ) {
            auto currentIt = it++;
            if (it != set.end()) {
                Y_PREFETCH_READ(it->Get(), 3);
            }

            const auto& counter = *currentIt;
            auto [value, ok] = doRead(counter);
            if (!ok) {
                toRemove.push_back(counter);
                continue;
            }

            if (Options_.Sparse && IsZeroValue(value)) {
                continue;
            }

            cube.UpdateAll(GetProjectionCookie<TCube>(*counter), value);
        }
        cube.FinishIteration();

        for (const auto& removed : toRemove) {
            cube.RemoveAll(std::move(GetProjectionCookie<TCube>(*removed)));
            set.erase(removed);
        }

        count += cube.GetProjections().size();
    };

    collect(Counters_, CountersCube_, [] (const auto& counter) -> std::pair<i64, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {0, false};
        }

        try {
            auto value = counter->Reader();

            auto delta = value - counter->LastValue;
            counter->LastValue = value;
            return {delta, true};
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Counter read failed")
                .With(ex);
            return {0, false};
        }
    });

    collect(TimeCounters_, TimeCountersCube_, [] (const auto& counter) -> std::pair<TDuration, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {TDuration::Zero(), false};
        }

        auto value = owner->GetValue();

        auto delta = value - counter->LastValue;
        counter->LastValue = value;
        return {delta, true};
    });

    collect(Gauges_, GaugesCube_, [] (const auto& counter) -> std::pair<double, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {0, false};
        }

        try {
            auto value = counter->Reader();

            return {value, true};
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Gauge read failed")
                .With(ex);
            return {0, false};
        }
    });

    collect(Summaries_, SummariesCube_, [] (const auto& counter) -> std::pair<TSummarySnapshot<double>, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {{}, false};
        }

        auto value = owner->GetSummaryAndReset();
        return {value, true};
    });

    collect(Timers_, TimersCube_, [] (const auto& counter) -> std::pair<TSummarySnapshot<TDuration>, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {{}, false};
        }

        auto value = owner->GetSummaryAndReset();
        return {value, true};
    });

    collect(TimeHistograms_, TimeHistogramsCube_, [] (const auto& counter) -> std::pair<TTimeHistogramSnapshot, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {{}, false};
        }

        auto value = owner->GetSnapshot(true);
        return {TTimeHistogramSnapshot(value), true};
    });

    collect(GaugeHistograms_, GaugeHistogramsCube_, [] (const auto& counter) -> std::pair<TGaugeHistogramSnapshot, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {{}, false};
        }

        auto value = owner->GetSnapshot(false);
        return {TGaugeHistogramSnapshot(value), true};
    });

    collect(RateHistograms_, RateHistogramsCube_, [] (const auto& counter) -> std::pair<TRateHistogramSnapshot, bool> {
        auto owner = counter->Owner.Lock();
        if (!owner) {
            return {{}, false};
        }

        auto value = owner->GetSnapshot(true);
        return {TRateHistogramSnapshot(value), true};
    });

    return count;
}

void TSensorSet::ReadSensors(
    TStringBuf name,
    TReadOptions readOptions,
    TTagWriter* tagWriter,
    ::NMonitoring::IMetricConsumer* consumer) const
{
    if (!Error_.IsOK()) {
        return;
    }

    readOptions.Sparse = Options_.Sparse;
    readOptions.Global = Options_.Global;
    if (Options_.DisableSensorsRename.has_value()) {
        readOptions.DisableSensorsRename = Options_.DisableSensorsRename.value();
    }
    readOptions.DisableDefault = Options_.DisableDefault;
    readOptions.MemOnly = Options_.MemOnly;
    if (Options_.SummaryPolicy != ESummaryPolicy::Default) {
        // Use summary option from sensor if specified.
        readOptions.SummaryPolicy = Options_.SummaryPolicy;
    }

    int sensorsEmitted = 0;

    sensorsEmitted += CountersCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += TimeCountersCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += GaugesCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += SummariesCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += TimersCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += TimeHistogramsCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += GaugeHistogramsCube_.ReadSensors(name, readOptions, tagWriter, consumer);
    sensorsEmitted += RateHistogramsCube_.ReadSensors(name, readOptions, tagWriter, consumer);

    SensorsEmitted_.Update(sensorsEmitted);
}

int TSensorSet::ReadSensorValues(
    const TTagIdList& tagIds,
    int index,
    TReadOptions readOptions,
    const TTagRegistry& tagRegistry,
    TFluentAny fluent) const
{
    if (!Error_.IsOK()) {
        THROW_ERROR_EXCEPTION("Broken sensor")
            .With(Error_);
    }

    if (Options_.SummaryPolicy != ESummaryPolicy::Default) {
        readOptions.SummaryPolicy = Options_.SummaryPolicy;
    }

    if (Options_.DisableSensorsRename.has_value()) {
        readOptions.DisableSensorsRename = Options_.DisableSensorsRename.value();
    }

    int valuesRead = 0;
    valuesRead += CountersCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += TimeCountersCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += GaugesCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += SummariesCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += TimersCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += TimeHistogramsCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += GaugeHistogramsCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);
    valuesRead += RateHistogramsCube_.ReadSensorValues(tagIds, index, readOptions, tagRegistry, fluent);

    return valuesRead;
}

int TSensorSet::GetGridFactor() const
{
    return GridFactor_;
}

int TSensorSet::GetObjectCount() const
{
    return Counters_.size() +
        TimeCounters_.size() +
        Gauges_.size() +
        Summaries_.size() +
        Timers_.size() +
        TimeHistograms_.size() +
        GaugeHistograms_.size() +
        RateHistograms_.size();
}

int TSensorSet::GetCubeSize() const
{
    return CountersCube_.GetSize() +
        TimeCountersCube_.GetSize() +
        GaugesCube_.GetSize() +
        SummariesCube_.GetSize() +
        TimersCube_.GetSize() +
        TimeHistogramsCube_.GetSize() +
        GaugeHistogramsCube_.GetSize() +
        RateHistogramsCube_.GetSize();
}

const TError& TSensorSet::GetError() const
{
    return Error_;
}

std::optional<ESensorType> TSensorSet::GetType() const
{
    return Type_;
}

void TSensorSet::OnError(TError error)
{
    if (Error_.IsOK()) {
        Error_ = std::move(error);
    }
}

void TSensorSet::InitializeType(ESensorType type)
{
    if (Options_.DisableProjections) {
        return;
    }

    if (Type_ && *Type_ != type) {
        OnError(TError("Conflicting sensor types")
            .With("expected", *Type_)
            .With("provided", type));
    }

    if (!Type_) {
        Type_ = type;
    }
}

void TSensorSet::DumpCube(NProto::TCube *cube, const std::vector<TTagIdList>& extraProjections) const
{
    cube->set_sparse(Options_.Sparse);
    cube->set_global(Options_.Global);
    cube->set_disable_default(Options_.DisableDefault);
    if (Options_.DisableSensorsRename.has_value()) {
        cube->set_disable_sensors_rename(Options_.DisableSensorsRename.value());
    }
    cube->set_summary_policy(ToProto(Options_.SummaryPolicy));

    CountersCube_.DumpCube(cube, extraProjections);
    TimeCountersCube_.DumpCube(cube, extraProjections);
    GaugesCube_.DumpCube(cube, extraProjections);
    SummariesCube_.DumpCube(cube, extraProjections);
    TimersCube_.DumpCube(cube, extraProjections);
    TimeHistogramsCube_.DumpCube(cube, extraProjections);
    GaugeHistogramsCube_.DumpCube(cube, extraProjections);
    RateHistogramsCube_.DumpCube(cube, extraProjections);
}

void TSensorSet::ReconfigureWindowSize(int newWindowSize)
{
    auto reconfigure = [&] (auto& cube, const auto& sensors) {
        using TCube = std::remove_reference_t<decltype(cube)>;

        cube.ReconfigureWindowSize(newWindowSize);
        for (const auto& sensor : sensors) {
            cube.RebindProjectionCookie(&GetProjectionCookie<TCube>(*sensor));
        }
    };

    // The exporter holds its writer lock through both migration and rebinding.
    reconfigure(CountersCube_, Counters_);
    reconfigure(TimeCountersCube_, TimeCounters_);
    reconfigure(GaugesCube_, Gauges_);
    reconfigure(SummariesCube_, Summaries_);
    reconfigure(TimersCube_, Timers_);
    reconfigure(TimeHistogramsCube_, TimeHistograms_);
    reconfigure(GaugeHistogramsCube_, GaugeHistograms_);
    reconfigure(RateHistogramsCube_, RateHistograms_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
