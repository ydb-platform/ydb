#include "exporter.h"

#include "config.h"
#include "private.h"
#include "sensor_service.h"
#include "helpers.h"

#include <yt/yt/build/build.h>

#include <yt/yt/core/http/http.h>
#include <yt/yt/core/http/server.h>
#include <yt/yt/core/http/helpers.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/proc.h>

#include <library/cpp/monlib/encode/json/json.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/monlib/encode/prometheus/prometheus.h>

#include <library/cpp/cgiparam/cgiparam.h>

#include <util/datetime/base.h>

#include <util/stream/str.h>

namespace NYT::NProfiling {

using namespace NConcurrency;
using namespace NHttp;
using namespace NYTree;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = SolomonLogger;

////////////////////////////////////////////////////////////////////////////////

TSolomonFetchArgs ParseSolomonFetchArgs(TStringBuf rawQuery, std::optional<TStringBuf> gridHeader)
{
    TSolomonFetchArgs args;

    TCgiParameters params(rawQuery);

    if (auto it = params.Find("period"); it != params.end()) {
        args.Period = TDuration::Parse(it->second);
    }

    if (auto it = params.Find("now"); it != params.end()) {
        args.Now = TInstant::ParseIso8601(it->second);
    }

    if (gridHeader) {
        int gridSeconds;
        if (!TryFromString<int>(*gridHeader, gridSeconds)) {
            THROW_ERROR_EXCEPTION("Invalid value of \"X-Solomon-GridSec\" header")
                .With("value", std::string(*gridHeader));
        }
        args.Grid = TDuration::Seconds(gridSeconds);
    }

    return args;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

TDuration GetGridStepOrThrow(const TSolomonExporterConfig& config, const std::optional<std::string>& shard)
{
    if (!shard) {
        return config.GridStep;
    }

    auto it = config.Shards.find(*shard);
    if (it == config.Shards.end()) {
        THROW_ERROR_EXCEPTION("Unknown shard %Qv", *shard);
    }
    return it->second->GridStep.value_or(config.GridStep);
}

std::function<bool(TStringBuf)> ApplyMetricsAllowDenyRuleToFilter(
    std::function<bool(TStringBuf)>&& filter,
    const TSolomonExporterMetricsAllowDenyRule& rule)
{
    auto& prefixes = !rule.AllowPrefixes.empty() ? rule.AllowPrefixes : rule.DenyPrefixes;
    bool shouldPreserve = !rule.AllowPrefixes.empty();
    return [=, originalFilter{std::move(filter)}] (TStringBuf sensorName) {
        for (const auto& prefix : prefixes) {
            if (sensorName.StartsWith(prefix)) {
                return shouldPreserve && originalFilter(sensorName);
            }
        }
        return !shouldPreserve && originalFilter(sensorName);
    };
}

std::function<bool(TStringBuf)> ApplyMetricsAllowDenyRulesToFilter(
    std::function<bool(TStringBuf)>&& filter,
    const TSolomonExporterMetricsAllowDenyRules& rules,
    const std::optional<std::string>& shard)
{
    if (shard) {
        auto it = rules.Shards.find(*shard);
        if (it != rules.Shards.end() && !it->second.Empty()) {
            filter = ApplyMetricsAllowDenyRuleToFilter(std::move(filter), it->second);
        }
    }
    if (!rules.Global.Empty()) {
        filter = ApplyMetricsAllowDenyRuleToFilter(std::move(filter), rules.Global);
    }

    return filter;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSolomonExporter::TSolomonExporter(
    TSolomonExporterConfigPtr config,
    TSolomonRegistryPtr registry)
    : Config_(std::move(config))
    , Registry_(registry ? registry : TSolomonRegistry::Get())
    , ControlQueue_(New<TActionQueue>("ProfControl"))
    , OffloadThreadPool_(CreateThreadPool(
        Config_->ThreadPoolSize,
        "ProfOffload",
        {.PollingPeriod = Config_->ThreadPoolPollingPeriod}))
    , EncodingOffloadThreadPool_(CreateThreadPool(
        Config_->EncodingThreadPoolSize,
        "ProfEncode",
        {.PollingPeriod = Config_->EncodingThreadPoolPollingPeriod}))
{
    if (Config_->EnableSelfProfiling) {
        Registry_->Profile(TWeakProfiler{Registry_, ""});
    }

    CollectionStartDelay_ = Registry_->GetSelfProfiler().Timer("/collection_delay");
    WindowErrors_ = Registry_->GetSelfProfiler().Counter("/window_error_count");
    ReadDelays_ = Registry_->GetSelfProfiler().Counter("/read_delay_count");
    ResponseCacheMiss_ = Registry_->GetSelfProfiler().Counter("/response_cache_miss");
    ResponseCacheHit_ = Registry_->GetSelfProfiler().Counter("/response_cache_hit");

    for (const auto& [name, config] : Config_->Shards) {
        LastShardFetch_[name] = std::nullopt;
    }

    Registry_->SetWindowSize(Config_->WindowSize);
    Registry_->SetProducerCollectionBatchSize(Config_->ProducerCollectionBatchSize);
    Registry_->SetGridFactor([config = Config_] (TStringBuf name) -> int {
        auto shard = config->MatchShard(name);
        if (!shard) {
            return 1;
        }

        if (!shard->GridStep) {
            return 1;
        }

        return shard->GridStep->GetValue() / config->GridStep.GetValue();
    });
    Registry_->SetLabelSanitizationPolicy(Config_->LabelSanitizationPolicy);

    if (Config_->ReportBuildInfo) {
        TProfiler profiler{registry, ""};

        profiler
            .WithRequiredTag("version", GetVersion())
            .AddFuncGauge("/build/version", MakeStrong(this), [] { return 1.0; });
    }

    if (Config_->ReportKernelVersion) {
        TProfiler profiler{registry, ""};

        profiler
            .WithRequiredTag("kernel_version", GetLinuxKernelVersion())
            .AddFuncGauge("/host/kernel_version", MakeStrong(this), [] { return 1.0; });
    }

    if (Config_->ReportRestart) {
        TProfiler profiler{registry, ""};

        for (auto window : {1, 5, 30}) {
            profiler
                .WithRequiredTag("window", ToString(window) + "min")
                .AddFuncGauge("/server/restarted", MakeStrong(this), [this, window] {
                    return (TInstant::Now() - StartTime_ < TDuration::Minutes(window)) ? 1.0 : 0.0;
                });
        }
    }
}

void TSolomonExporter::Register(TStringBuf prefix, const NYT::NHttp::IServerPtr& server)
{
    Register(prefix, server->GetPathMatcher());
}

void TSolomonExporter::Register(TStringBuf prefix, const NYT::NHttp::IRequestPathMatcherPtr& handlers)
{
    handlers->Add(Format("%v/", prefix), BIND(&TSolomonExporter::HandleIndex, MakeStrong(this), prefix));
    handlers->Add(Format("%v/sensors", prefix), BIND(&TSolomonExporter::HandleDebugSensors, MakeStrong(this)));
    handlers->Add(Format("%v/tags", prefix), BIND(&TSolomonExporter::HandleDebugTags, MakeStrong(this)));
    handlers->Add(Format("%v/status", prefix), BIND(&TSolomonExporter::HandleStatus, MakeStrong(this)));
    handlers->Add(Format("%v/all", prefix), BIND(&TSolomonExporter::HandleShard, MakeStrong(this), std::nullopt));

    for (const auto& [shardName, shard] : Config_->Shards) {
        handlers->Add(
            Format("%v/shard/%v", prefix, shardName),
            BIND(&TSolomonExporter::HandleShard, MakeStrong(this), shardName));
    }
}

void TSolomonExporter::Start()
{
    if (!Config_->Enable) {
        YT_TLOG_INFO("Solomon exporter is disabled, disabling registry and skipping sensor collection");
        Registry_->Disable();
        return;
    }

    CollectorFuture_ = BIND([this, this_ = MakeStrong(this)] {
        try {
            DoCollect();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Sensor collector crashed")
                .With(ex);
        }
    })
        .AsyncVia(ControlQueue_->GetInvoker())
        .Run();
}

void TSolomonExporter::Stop()
{
    Stopped_ = true;
    CollectorFuture_.Cancel(TError("Stopped"));
    ControlQueue_->Shutdown();
    OffloadThreadPool_->Shutdown();
    EncodingOffloadThreadPool_->Shutdown();
}

void TSolomonExporter::Reconfigure(const TSolomonExporterDynamicConfigPtr& dynamicConfig)
{
    if (!Stopped_) {
        ControlQueue_->GetInvoker()->Invoke(
            BIND_NO_PROPAGATE(&TSolomonExporter::DoReconfigure, MakeWeak(this), dynamicConfig));
    }
}

void TSolomonExporter::DoReconfigure(TSolomonExporterDynamicConfigPtr dynamicConfig)
{
    auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&Lock_))
        .ValueOrThrow();

    auto config = Config_->ApplyDynamic(dynamicConfig);
    OffloadThreadPool_->SetThreadCount(config->ThreadPoolSize);
    OffloadThreadPool_->SetPollingPeriod(config->ThreadPoolPollingPeriod);

    bool clearResponseCache = false;
    if (MetricsAllowDenyRules_ != dynamicConfig->MetricsAllowDenyRules) {
        MetricsAllowDenyRules_ = dynamicConfig->MetricsAllowDenyRules;
        clearResponseCache = true;
    }

    int newWindowSize = dynamicConfig->WindowSize.value_or(config->WindowSize);
    if (newWindowSize != Registry_->GetWindowSize()) {
        if (int excess = std::ssize(Window_) - newWindowSize; excess > 0) {
            Window_.erase(Window_.begin(), Window_.begin() + excess);
            Window_.shrink_to_fit();
        }
        Registry_->ReconfigureWindowSize(newWindowSize);
        clearResponseCache = true;
    }

    if (clearResponseCache) {
        auto cacheGuard = Guard(CacheLock_);
        ResponseCache_.clear();
    }
}

void TSolomonExporter::TransferSensors()
{
    std::vector<TRemoteProcessPtr> processes;
    {
        auto processGuard = Guard(RemoteProcessLock_);
        processes = {RemoteProcessList_.begin(), RemoteProcessList_.end()};
    }

    // NB: DumpSensors may block; do not invoke it under the spinlock.
    std::vector<std::pair<TFuture<TSharedRef>, TRemoteProcessPtr>> remoteFutures;
    remoteFutures.reserve(processes.size());
    for (const auto& process : processes) {
        try {
            auto asyncDump = process->DumpSensors();
            remoteFutures.emplace_back(asyncDump, process);
        } catch (const std::exception& ex) {
            remoteFutures.emplace_back(MakeFuture<TSharedRef>(TError(ex)), process);
        }
    }

    std::vector<TRemoteProcessPtr> deadProcesses;
    for (const auto& [dumpFuture, process] : remoteFutures) {
        // Use BlockingGet(), because we want to lock current thread while data structure is updating.
        auto result = dumpFuture.BlockingGet();

        if (result.IsOK()) {
            try {
                NProto::TSensorDump sensorDump;
                DeserializeProto(&sensorDump, result.Value());
                process->Registry.Transfer(sensorDump);
            } catch (const std::exception& ex) {
                result = TError(ex);
            }
        }

        if (!result.IsOK()) {
            process->Registry.Detach();
            deadProcesses.push_back(process);
        }
    }

    {
        auto processGuard = Guard(RemoteProcessLock_);
        for (const auto& process : deadProcesses) {
            RemoteProcessList_.erase(process);
        }
    }
}

void TSolomonExporter::DoCollect()
{
    auto nowUnix = TInstant::Now().GetValue();
    nowUnix -= (nowUnix % Config_->GridStep.GetValue());
    auto nextGridTime = TInstant::FromValue(nowUnix) + Config_->GridStep;

    auto waitUntil = [] (auto deadline) {
        auto now = TInstant::Now();
        if (now >= deadline) {
            Yield();
            return;
        }
        TDelayedExecutor::WaitForDuration(deadline - now);
    };

    // Compute start time. Zero iteration time should be aligned with each GridStep.
    while (true) {
        bool aligned = true;
        for (const auto& [name, shard] : Config_->Shards) {
            if (shard->GridStep && nextGridTime.GetValue() % shard->GridStep->GetValue() != 0) {
                aligned = false;
            }
        }

        if (aligned) {
            break;
        }

        nextGridTime += Config_->GridStep;
    }

    YT_TLOG_DEBUG("Sensor collector started")
        .With("StartTime", nextGridTime);
    while (true) {
        CleanResponseCache();

        waitUntil(nextGridTime);

        auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&Lock_))
            .ValueOrThrow();

        auto delay = TInstant::Now() - nextGridTime;
        CollectionStartDelay_.Record(delay);

        YT_TLOG_DEBUG("Started sensor collection")
            .With("Delay", delay);
        Registry_->ProcessRegistrations();

        auto iteration = Registry_->GetNextIteration();
        Registry_->Collect(OffloadThreadPool_->GetInvoker());

        TransferSensors();

        Window_.emplace_back(iteration, nextGridTime);
        if (Window_.size() > static_cast<size_t>(Registry_->GetWindowSize())) {
            Window_.erase(Window_.begin());
        }

        YT_TLOG_DEBUG("Finished sensor collection")
            .With("Delay", TInstant::Now() - nextGridTime);
        nextGridTime += Config_->GridStep;
    }
}

constexpr auto IndexPage = R"EOF(
<!DOCTYPE html>
<html>
<body>
<a href="%vsensors">sensors top</a>
<br/>
<a href="%vtags">tags top</a>
<br/>
<a href="%vstatus">status</a>
<br/>
<a href="%vall">metrics from all shards</a>
<br/>
<a href="%vshard/{shard_name}">metrics from `shard_name`</a>
</body>
</html>
)EOF";

void TSolomonExporter::HandleIndex(TStringBuf prefix, const IRequestPtr& req, const IResponseWriterPtr& rsp)
{
    auto prefixWithSlash = Format("%v/", prefix);

    if (req->GetUrl().Path != prefix && req->GetUrl().Path != prefixWithSlash) {
        rsp->SetStatus(EStatusCode::NotFound);
        WaitFor(rsp->WriteBody(TSharedRef::FromString(std::string("Not found"))))
            .ThrowOnError();
        return;
    }

    rsp->SetStatus(EStatusCode::OK);
    rsp->GetHeaders()->Add("Content-Type", "text/html; charset=UTF-8");

    auto prefixWithSlashOrEmpty = !prefix.empty() ? std::string(prefixWithSlash) : std::string(prefix);
    auto indexPageFormatted = Format(IndexPage, prefixWithSlashOrEmpty, prefixWithSlashOrEmpty, prefixWithSlashOrEmpty, prefixWithSlashOrEmpty, prefixWithSlashOrEmpty);

    WaitFor(rsp->WriteBody(TSharedRef::FromString(indexPageFormatted)))
        .ThrowOnError();
}

void TSolomonExporter::HandleStatus(const IRequestPtr&, const IResponseWriterPtr& rsp)
{
    auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
        .ValueOrThrow();

    auto sensors = Registry_->ListSensors();
    THashMap<std::string, TError> invalidSensors;
    for (const auto& sensor : sensors) {
        if (sensor.Error.IsOK()) {
            continue;
        }

        invalidSensors[sensor.Name] = sensor.Error;
    }

    rsp->SetStatus(EStatusCode::OK);
    ReplyJson(rsp, [&] (auto consumer) {
        auto statusGuard = Guard(StatusLock_);

        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("start_time").Value(StartTime_)
                .Item("last_fetch").Value(LastFetch_)
                .Item("last_shard_fetch").DoMapFor(LastShardFetch_, [] (auto fluent, auto time) {
                    fluent
                        .Item(time.first).Value(time.second);
                })
                .Item("window").Value(Window_)
                .Item("sensor_errors").DoMapFor(invalidSensors, [] (auto fluent, auto sensor) {
                    fluent
                        .Item(sensor.first).Value(sensor.second);
                })
                .Item("dynamic_tags").Value(Registry_->GetDynamicTags())
                .Item("metrics_allow_deny_rules").Value(MetricsAllowDenyRules_)
            .EndMap();
    });
}

void TSolomonExporter::HandleDebugSensors(const IRequestPtr&, const IResponseWriterPtr& rsp)
{
    auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
        .ValueOrThrow();

    rsp->SetStatus(EStatusCode::OK);
    rsp->GetHeaders()->Add("Content-Type", "text/plain; charset=UTF-8");

    auto sensors = Registry_->ListSensors();
    std::sort(sensors.begin(), sensors.end(), [] (const auto& a, const auto& b) {
        return std::tie(a.CubeSize, a.Name) > std::tie(b.CubeSize, b.Name);
    });

    TStringStream out;
    out << "# cube_size object_count name error" << Endl;
    for (const auto& sensor : sensors) {
        out << sensor.CubeSize << " " << sensor.ObjectCount << " " << sensor.Name;

        if (!sensor.Error.IsOK()) {
            out << " " << ToString(sensor.Error);
        }

        out << Endl;
    }

    WaitFor(rsp->WriteBody(TSharedRef::FromString(out.Str())))
        .ThrowOnError();
}

void TSolomonExporter::HandleDebugTags(const IRequestPtr&, const IResponseWriterPtr& rsp)
{
    auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
        .ValueOrThrow();

    rsp->SetStatus(EStatusCode::OK);
    rsp->GetHeaders()->Add("Content-Type", "text/plain; charset=UTF-8");

    auto tags = Registry_->GetTagRegistry().GetTopByKey();
    std::vector<std::pair<std::string, size_t>> tagList{tags.begin(), tags.end()};
    std::sort(tagList.begin(), tagList.end(), [] (auto a, auto b) {
        return std::tie(a.second, a.first) > std::tie(b.second, b.first);
    });

    TStringStream out;
    out << "# value_count tag_name" << Endl;
    for (const auto& tag : tagList) {
        out << tag.second << " " << tag.first << Endl;
    }

    WaitFor(rsp->WriteBody(TSharedRef::FromString(out.Str())))
        .ThrowOnError();
}

std::optional<std::string> TSolomonExporter::ReadJson(const TReadOptions& options, std::optional<std::string> shard)
{
    TStringStream buffer;
    auto encoder = NMonitoring::BufferedEncoderJson(&buffer);
    if (ReadSensors(std::move(encoder), options, shard)) {
        return buffer.Str();
    }
    return {};
}

std::optional<std::string> TSolomonExporter::ReadSpack(const TReadOptions& options, std::optional<std::string> shard)
{
    TStringStream buffer;
    auto encoder = NMonitoring::EncoderSpackV1(
        &buffer,
        NMonitoring::ETimePrecision::SECONDS,
        NMonitoring::ECompression::ZSTD);
    if (ReadSensors(std::move(encoder), options, shard)) {
        return buffer.Str();
    }
    return {};
}

bool TSolomonExporter::ReadSensors(
    NMonitoring::IMetricEncoderPtr encoder,
    const TReadOptions& options,
    std::optional<std::string> shard)
{
    auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
        .ValueOrThrow();

    if (Window_.empty()) {
        return false;
    }

    // Read last value.
    auto readOptions = options;
    readOptions.Times.emplace_back(std::vector<int>{Registry_->IndexOf(Window_.back().first)}, TInstant::Zero());
    readOptions.EnableHistogramCompat = true;

    readOptions.SummaryPolicy |= Config_->GetSummaryPolicy();
    ValidateSummaryPolicy(readOptions.SummaryPolicy);

    readOptions.MarkAggregates |= Config_->MarkAggregates;
    readOptions.EnableSolomonAggregates |= Config_->EnableSolomonAggregates;
    readOptions.ExportGlobalsAsMemOnly |= Config_->ExportGlobalsAsMemOnly;
    if (!readOptions.Host && Config_->Host) {
        readOptions.Host = Config_->Host;
    }
    if (readOptions.InstanceTags.empty() && !Config_->InstanceTags.empty()) {
        readOptions.InstanceTags.reserve(Config_->InstanceTags.size());
        for (auto&& [k, v] : Config_->InstanceTags) {
            readOptions.InstanceTags.emplace_back(k, v);
        }
    }

    if (shard) {
        readOptions.SensorFilter = [&, name = shard.value()] (TStringBuf sensorName) {
            return Config_->MatchShard(sensorName) == Config_->Shards[name];
        };
    } else {
        readOptions.SensorFilter = [this] (TStringBuf sensorName) {
            return FilterDefaultGrid(sensorName);
        };
    }
    if (!MetricsAllowDenyRules_.Empty()) {
        readOptions.SensorFilter = ApplyMetricsAllowDenyRulesToFilter(
            std::move(readOptions.SensorFilter),
            MetricsAllowDenyRules_,
            shard);
    }

    encoder->OnStreamBegin();
    Registry_->ReadSensors(readOptions, encoder.Get());
    encoder->OnStreamEnd();
    guard->Release();
    encoder->Close();
    return true;
}

void TSolomonExporter::ReadSensorsForFetch(
    const TSolomonFetchArgs& args,
    ::NMonitoring::IMetricConsumer* consumer,
    const std::optional<std::string>& shard)
{
    auto Logger = NProfiling::Logger().WithTag("Shard", shard);

    auto gridStep = GetGridStepOrThrow(*Config_, shard);
    ValidateFetchArgs(args, gridStep);

    auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
        .ValueOrThrow();

    DoReadSensorsForFetch(args, gridStep, shard, consumer, &guard, Logger);
}

void TSolomonExporter::ValidateFetchArgs(const TSolomonFetchArgs& args, TDuration gridStep)
{
    if (args.Now.has_value() != args.Period.has_value()) {
        THROW_ERROR_EXCEPTION("Both \"period\" and \"now\" must be present in request")
            .With("now", args.Now)
            .With("period", args.Period);
    }

    ValidatePeriodAndGrid(args.Period, args.Grid, gridStep);
}

void TSolomonExporter::DoReadSensorsForFetch(
    const TSolomonFetchArgs& args,
    TDuration gridStep,
    const std::optional<std::string>& shard,
    ::NMonitoring::IMetricConsumer* consumer,
    TIntrusivePtr<TAsyncLockReaderGuard>* guard,
    const NLogging::TLogger& Logger)
{
    if (Window_.empty()) {
        WindowErrors_.Increment();
        THROW_ERROR_EXCEPTION("Window is empty");
    }

    TShardConfigPtr shardConfig;
    if (shard) {
        shardConfig = GetOrCrash(Config_->Shards, *shard);
    }

    TReadWindow readWindow;
    if (args.Period) {
        if (auto errorOrWindow = SelectReadWindow(*args.Now, *args.Period, args.Grid, gridStep); !errorOrWindow.IsOK()) {
            ReadDelays_.Increment();
            YT_TLOG_DEBUG("Delaying sensor read")
                .With("Delay", Config_->ReadDelay)
                .With(errorOrWindow);

            (*guard)->Release();
            TDelayedExecutor::WaitForDuration(Config_->ReadDelay);
            *guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
                .ValueOrThrow();

            if (auto errorOrWindow = SelectReadWindow(*args.Now, *args.Period, args.Grid, gridStep); !errorOrWindow.IsOK()) {
                WindowErrors_.Increment();
                THROW_ERROR errorOrWindow;
            } else {
                readWindow = errorOrWindow.Value();
            }
        } else {
            readWindow = errorOrWindow.Value();
        }
    } else {
        YT_TLOG_DEBUG("Timestamp query arguments are missing; returning last value");

        int gridFactor = gridStep / Config_->GridStep;
        for (auto i = std::ssize(Window_) - 1; i >= 0; --i) {
            auto [iteration, time] = Window_[i];
            if (iteration % gridFactor == 0) {
                readWindow.emplace_back(std::vector<int>{Registry_->IndexOf(iteration / gridFactor)}, time);
                break;
            }
        }

        if (readWindow.empty()) {
            THROW_ERROR_EXCEPTION("Can't find latest timestamp")
                .With("first_iteration", Window_[0].first)
                .With("grid_factor", gridFactor)
                .With("window_size", Window_.size());
        }
    }

    TReadOptions options;
    options.Host = Config_->Host;
    options.InstanceTags = std::vector<TTag>{Config_->InstanceTags.begin(), Config_->InstanceTags.end()};

    if (Config_->ConvertCountersToRateForSolomon && args.IsSolomonPull) {
        options.ConvertCountersToRateGauge = true;
        options.RenameConvertedCounters = Config_->RenameConvertedCounters;

        options.RateDenominator = gridStep.SecondsFloat();
        if (args.Grid) {
            options.RateDenominator = args.Grid->SecondsFloat();
        }
    }
    if (Config_->ConvertCountersToDeltaGauge && args.IsSolomonPull) {
        options.ConvertCountersToDeltaGauge = true;
    }
    if (Config_->EnableHistogramCompat && args.IsSolomonPull) {
        options.EnableHistogramCompat = true;
    }
    options.SplitRateHistogramIntoGauges = Config_->SplitRateHistogramIntoGauges;

    options.EnableSolomonAggregationWorkaround = args.IsSolomonPull;
    options.Times = readWindow;
    options.SummaryPolicy = Config_->GetSummaryPolicy();
    options.MarkAggregates = Config_->MarkAggregates;
    options.EnableSolomonAggregates = Config_->EnableSolomonAggregates;
    options.ExportGlobalsAsMemOnly = Config_->ExportGlobalsAsMemOnly;
    options.ReportTimestampsForRateMetrics = Config_->ReportTimestampsForRateMetrics;
    options.StripSensorsNamePrefix = Config_->StripSensorsNamePrefix;
    options.LingerWindowSize = Config_->LingerTimeout / gridStep;

    if (shardConfig) {
        options.SensorFilter = [&] (TStringBuf sensorName) {
            return Config_->MatchShard(sensorName) == shardConfig;
        };
        options.StripSensorsNamePrefix |= shardConfig->StripSensorsNamePrefix;
    } else {
        options.SensorFilter = [this] (TStringBuf sensorName) {
            return FilterDefaultGrid(sensorName);
        };
    }

    if (!MetricsAllowDenyRules_.Empty()) {
        options.SensorFilter = ApplyMetricsAllowDenyRulesToFilter(
            std::move(options.SensorFilter),
            MetricsAllowDenyRules_,
            shard);
    }

    {
        auto statusGuard = Guard(StatusLock_);
        if (shard) {
            LastShardFetch_[*shard] = TInstant::Now();
        } else {
            LastFetch_ = TInstant::Now();
        }
    }

    Registry_->ReadSensors(options, consumer);
}

void TSolomonExporter::HandleShard(
    const std::optional<std::string>& name,
    const IRequestPtr& req,
    const IResponseWriterPtr& rsp)
{
    auto reply = BIND(&TSolomonExporter::DoHandleShard, MakeStrong(this), name, req, rsp)
        .AsyncVia(OffloadThreadPool_->GetInvoker())
        .Run();

    WaitFor(reply)
        .ThrowOnError();
}

void TSolomonExporter::DoHandleShard(
    const std::optional<std::string>& name,
    const IRequestPtr& req,
    const IResponseWriterPtr& rsp)
{
    TPromise<TSharedRef> responsePromise = NewPromise<TSharedRef>();

    auto Logger = NProfiling::Logger().WithTag("Shard", name);

    try {
        auto outputEncodingContext = CreateOutputEncodingContextFromHeaders(req->GetHeaders());
        FillResponseHeaders(outputEncodingContext, rsp->GetHeaders());

        std::optional<TStringBuf> gridHeader;
        if (const auto* header = req->GetHeaders()->Find("X-Solomon-GridSec")) {
            gridHeader = *header;
        }
        auto args = ParseSolomonFetchArgs(req->GetUrl().RawQuery, gridHeader);
        args.IsSolomonPull = outputEncodingContext.IsSolomonPull;

        auto gridStep = GetGridStepOrThrow(*Config_, name);
        ValidateFetchArgs(args, gridStep);

        auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&Lock_))
            .ValueOrThrow();

        std::optional<TCacheKey> cacheKey;
        if (args.Now && args.Period) {
            cacheKey = TCacheKey{
                .Shard = name,
                .Format = outputEncodingContext.Format,
                .Compression = outputEncodingContext.Compression,
                .Now = *args.Now,
                .Period = *args.Period,
                .Grid = args.Grid,
            };
        }

        auto solomonCluster = req->GetHeaders()->Find("X-Solomon-ClusterId");
        YT_TLOG_DEBUG("Processing sensor pull")
            .With("Format", outputEncodingContext.Format)
            .With("Compression", outputEncodingContext.Compression)
            .With("SolomonCluster", solomonCluster ? *solomonCluster : "")
            .With("Now", args.Now)
            .With("Period", args.Period)
            .With("Grid", args.Grid);

        if (cacheKey) {
            auto cacheGuard = Guard(CacheLock_);

            auto cacheHitIt = ResponseCache_.find(*cacheKey);
            if (cacheHitIt != ResponseCache_.end() && !(cacheHitIt->second.IsSet() && !cacheHitIt->second.GetOrCrash().IsOK())) {
                YT_TLOG_DEBUG("Replying from cache");

                ResponseCacheHit_.Increment();

                auto cachedResponse = cacheHitIt->second;
                cacheGuard.Release();
                guard->Release();

                rsp->SetStatus(EStatusCode::OK);
                WaitFor(rsp->WriteBody(WaitFor(cachedResponse).ValueOrThrow()))
                    .ThrowOnError();

                return;
            }

            ResponseCache_[*cacheKey] = responsePromise.ToFuture();
            ResponseCacheMiss_.Increment();
        }

        outputEncodingContext.Encoder->OnStreamBegin();
        DoReadSensorsForFetch(args, gridStep, name, outputEncodingContext.Encoder.Get(), &guard, Logger);
        outputEncodingContext.Encoder->OnStreamEnd();

        guard->Release();

        // NB(eshcherbin): Offload inner representation to binary/text format encoding (including compression).
        auto encodeFuture = BIND([buffer = outputEncodingContext.EncoderBuffer, encoder = std::move(outputEncodingContext.Encoder)] {
            encoder->Close();
        })
            .AsyncVia(EncodingOffloadThreadPool_->GetInvoker())
            .Run();
        WaitFor(encodeFuture)
            .ThrowOnError();

        rsp->SetStatus(EStatusCode::OK);

        auto replyBlob = TSharedRef::FromString(outputEncodingContext.EncoderBuffer->Str());
        responsePromise.Set(replyBlob);

        WaitFor(rsp->WriteBody(replyBlob))
            .ThrowOnError();
    } catch(const std::exception& ex) {
        YT_TLOG_DEBUG("Failed to export sensors")
            .With(ex);
        responsePromise.TrySet(TError(ex));

        if (!rsp->AreHeadersFlushed()) {
            try {
                rsp->SetStatus(EStatusCode::InternalServerError);
                rsp->GetHeaders()->Remove("Content-Type");
                rsp->GetHeaders()->Remove("Content-Encoding");

                // Send only message. It should be displayed nicely in Solomon UI.
                WaitFor(rsp->WriteBody(TSharedRef::FromString(TError(ex).GetMessage())))
                    .ThrowOnError();
            } catch (const std::exception& ex) {
                YT_TLOG_DEBUG("Failed to send export error")
                    .With(ex);
            }
        }
    }
}

void TSolomonExporter::ValidatePeriodAndGrid(std::optional<TDuration> period, std::optional<TDuration> readGridStep, TDuration gridStep)
{
    if (!period) {
        return;
    }

    if (*period < gridStep) {
        THROW_ERROR_EXCEPTION("Period cannot be lower than grid step")
            .With("period", *period)
            .With("grid_step", gridStep);
    }

    if (period->GetValue() % gridStep.GetValue() != 0) {
        THROW_ERROR_EXCEPTION("Period must be multiple of grid step")
            .With("period", *period)
            .With("grid_step", gridStep);
    }

    if (readGridStep) {
        if (*readGridStep < gridStep) {
            THROW_ERROR_EXCEPTION("Server grid step cannot be lower than client grid step")
                .With("server_grid_step", *readGridStep)
                .With("grid_step", gridStep);
        }

        if (readGridStep->GetValue() % gridStep.GetValue() != 0) {
            THROW_ERROR_EXCEPTION("Server grid step must be multiple of client grid step")
                .With("server_grid_step", *readGridStep)
                .With("grid_step", gridStep);
        }

        if (*readGridStep > *period) {
            THROW_ERROR_EXCEPTION("Server grid step cannot be greater than fetch period")
                .With("server_grid_step", *readGridStep)
                .With("period", *period);
        }

        if (period->GetValue() % readGridStep->GetValue() != 0) {
            THROW_ERROR_EXCEPTION("Server grid step must be multiple of fetch period")
                .With("server_grid_step", *readGridStep)
                .With("period", *period);
        }
    }
}

IYPathServicePtr TSolomonExporter::GetSensorService()
{
    return CreateSensorService(Config_, Registry_, MakeStrong(this));
}

const TSolomonRegistryPtr& TSolomonExporter::GetRegistry() const
{
    return Registry_;
}

TErrorOr<TReadWindow> TSolomonExporter::SelectReadWindow(
    TInstant now,
    TDuration period,
    std::optional<TDuration> readGridStep,
    TDuration gridStep)
{
    TReadWindow readWindow;

    int gridSubsample = 1;
    if (readGridStep) {
        gridSubsample = *readGridStep / gridStep;
    }

    int gridFactor = gridStep / Config_->GridStep;

    for (auto [iteration, time] : Window_) {
        if (iteration % gridFactor != 0) {
            continue;
        }

        int index = Registry_->IndexOf(iteration / gridFactor);
        if (time >= now - period && time < now) {
            if (readWindow.empty() ||
                readWindow.back().first.size() >= static_cast<size_t>(gridSubsample))
            {
                readWindow.emplace_back(std::vector<int>{index}, time);
            } else {
                readWindow.back().first.push_back(index);
                readWindow.back().second = time;
            }
        }
    }

    auto readGrid = gridStep;
    if (readGridStep) {
        readGrid = *readGridStep;
    }

    if (readWindow.size() != period / readGrid ||
        readWindow.empty() ||
        readWindow.back().first.size() != static_cast<size_t>(gridSubsample))
    {
        return TError("Read query is outside of window")
            .With("now", now)
            .With("period", period)
            .With("grid", readGridStep)
            .With("window_first", Window_.front().second)
            .With("window_last", Window_.back().second);
    }

    return readWindow;
}

void TSolomonExporter::CleanResponseCache()
{
    auto guard = Guard(CacheLock_);

    std::vector<TCacheKey> toRemove;
    for (const auto& [key, response] : ResponseCache_) {
        if (key.Now < TInstant::Now() - Config_->ResponseCacheTtl) {
            toRemove.push_back(key);
        }
    }

    for (const auto& removedKey : toRemove) {
        ResponseCache_.erase(removedKey);
    }
}

void TSolomonExporter::ValidateSummaryPolicy(ESummaryPolicy policy)
{
    static const TError SummaryPolicyError("Invalid summary policy in read options");

    auto summaryPolicyConflicts = GetSummaryPolicyConflicts(policy);
    if (summaryPolicyConflicts.AllPolicyWithSpecifiedAggregates) {
        THROW_ERROR SummaryPolicyError
            .With(TError("%Qlv policy can be used only without specified policies", ESummaryPolicy::All))
            .With("policy", policy);
    }
    if (summaryPolicyConflicts.OmitNameLabelSuffixWithSeveralAggregates) {
        THROW_ERROR SummaryPolicyError
            .With(TError("%Qlv option can be used only with single specified policy", ESummaryPolicy::OmitNameLabelSuffix))
            .With("policy", policy);
    }
}

bool TSolomonExporter::FilterDefaultGrid(TStringBuf sensorName)
{
    auto shard = Config_->MatchShard(sensorName);
    if (shard && shard->GridStep) {
        return Config_->GridStep == *shard->GridStep;
    }

    return true;
}

TSharedRef TSolomonExporter::DumpSensors()
{
    auto tagSet = TTagSet();
    if (Config_->Host) {
        tagSet.AddRequiredTag(TTag("host", *Config_->Host));
    }
    for (const auto& [key, value] : Config_->InstanceTags) {
        tagSet.AddRequiredTag(TTag(key, value));
    }

    return DumpSensors(std::move(tagSet));
}

TSharedRef TSolomonExporter::DumpSensors(TTagSet customTagSet)
{
    auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&Lock_))
        .ValueOrThrow();

    Registry_->ProcessRegistrations();
    Registry_->Collect(OffloadThreadPool_->GetInvoker());

    return SerializeProtoToRef(Registry_->DumpSensors(std::move(customTagSet)));
}

void TSolomonExporter::AttachRemoteProcess(TCallback<TFuture<TSharedRef>()> dumpSensors)
{
    auto guard = Guard(RemoteProcessLock_);
    RemoteProcessList_.insert(New<TRemoteProcess>(dumpSensors, Registry_.Get()));
}

////////////////////////////////////////////////////////////////////////////////

TSolomonExporter::TCacheKey::operator size_t() const
{
    size_t hash = 0;
    HashCombine(hash, Shard);
    HashCombine(hash, static_cast<int>(Format));
    HashCombine(hash, static_cast<int>(Compression));
    HashCombine(hash, Now);
    HashCombine(hash, Period);
    HashCombine(hash, Grid);
    return hash;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
