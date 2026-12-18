#include "config.h"

#include "private.h"

namespace NYT::NProfiling {

////////////////////////////////////////////////////////////////////////////////

TSolomonRegistryConfigPtr TSolomonRegistryConfig::ApplyDynamic(
    const TSolomonRegistryDynamicConfigPtr& dynamicConfig) const
{
    auto result = New<TSolomonRegistryConfig>();
    result->EnableRseq = EnableRseq;
    NYTree::UpdateYsonStructField(result->EnableRseq, dynamicConfig->EnableRseq);
    result->Postprocess();
    return result;
}

void TSolomonRegistryConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_rseq", &TThis::EnableRseq)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TSolomonRegistryDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_rseq", &TThis::EnableRseq)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TSolomonExporterMetricsAllowDenyRule::Register(TRegistrar registrar)
{
    registrar.Parameter("allow_prefixes", &TThis::AllowPrefixes)
        .Default();
    registrar.Parameter("deny_prefixes", &TThis::DenyPrefixes)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        if (!config->AllowPrefixes.empty() && !config->DenyPrefixes.empty()) {
            THROW_ERROR_EXCEPTION("\"allow_prefixes\" and \"deny_prefixes\" are mutually exclusive");
        }
    });
}

bool TSolomonExporterMetricsAllowDenyRule::Empty() const
{
    return AllowPrefixes.empty() && DenyPrefixes.empty();
}

////////////////////////////////////////////////////////////////////////////////

void TSolomonExporterMetricsAllowDenyRules::Register(TRegistrar registrar)
{
    registrar.Parameter("shards", &TThis::Shards)
        .Default();
    registrar.Parameter("global", &TThis::Global)
        .Default();
}

bool TSolomonExporterMetricsAllowDenyRules::Empty() const
{
    return Shards.empty() && Global.Empty();
}

////////////////////////////////////////////////////////////////////////////////

void TSolomonExporterDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .Default();
    registrar.Parameter("thread_pool_polling_period", &TThis::ThreadPoolPollingPeriod)
        .Default();
    registrar.Parameter("metrics_allow_deny_rules", &TThis::MetricsAllowDenyRules)
        .Default();
    registrar.Parameter("window_size", &TThis::WindowSize)
        .Default()
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

TSolomonExporterConfigPtr TSolomonExporterConfig::ApplyDynamic(
    const TSolomonExporterDynamicConfigPtr& dynamicConfig) const
{
    auto result = CloneYsonStruct(MakeStrong(this));
    NYTree::UpdateYsonStructField(result->ThreadPoolSize, dynamicConfig->ThreadPoolSize);
    NYTree::UpdateYsonStructField(result->ThreadPoolPollingPeriod, dynamicConfig->ThreadPoolPollingPeriod);
    result->Postprocess();
    return result;
}

////////////////////////////////////////////////////////////////////////////////

void TShardConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("filter", &TThis::Filter)
        .Default();

    registrar.Parameter("grid_step", &TThis::GridStep)
        .Default();

    registrar.Parameter("strip_sensors_name_prefix", &TThis::StripSensorsNamePrefix)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TSolomonExporterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);

    registrar.Parameter("grid_step", &TThis::GridStep)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("linger_timeout", &TThis::LingerTimeout)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("window_size", &TThis::WindowSize)
        .Default(12)
        .GreaterThan(0);

    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .Default(1);
    registrar.Parameter("encoding_thread_pool_size", &TThis::EncodingThreadPoolSize)
        .Default(1);
    registrar.Parameter("thread_pool_polling_period", &TThis::ThreadPoolPollingPeriod)
        .Default(TDuration::MilliSeconds(10));
    registrar.Parameter("encoding_thread_pool_polling_period", &TThis::EncodingThreadPoolPollingPeriod)
        .Default(TDuration::MilliSeconds(10));

    registrar.Parameter("convert_counters_to_rate_for_solomon", &TThis::ConvertCountersToRateForSolomon)
        .Alias("convert_counters_to_rate")
        .Default(true);
    registrar.Parameter("rename_converted_counters", &TThis::RenameConvertedCounters)
        .Default(true);
    registrar.Parameter("convert_counters_to_delta_gauge", &TThis::ConvertCountersToDeltaGauge)
        .Default(false);
    registrar.Parameter("enable_histogram_compat", &TThis::EnableHistogramCompat)
        .Default(false);
    registrar.Parameter("split_rate_histogram_into_gauges", &TThis::SplitRateHistogramIntoGauges)
        .Default(false);
    registrar.Parameter("report_timestamps_for_rate_metrics", &TThis::ReportTimestampsForRateMetrics)
        .Default(true);

    registrar.Parameter("export_summary", &TThis::ExportSummary)
        .Default(false);
    registrar.Parameter("export_summary_as_sum", &TThis::ExportSummaryAsSum)
        .Default(false);
    registrar.Parameter("export_summary_as_max", &TThis::ExportSummaryAsMax)
        .Default(true);
    registrar.Parameter("export_summary_as_min", &TThis::ExportSummaryAsMin)
        .Default(false);
    registrar.Parameter("export_summary_as_avg", &TThis::ExportSummaryAsAvg)
        .Default(false);

    registrar.Parameter("mark_aggregates", &TThis::MarkAggregates)
        .Default(true);
    registrar.Parameter("enable_solomon_aggregates", &TThis::EnableSolomonAggregates)
        .Default(false);
    registrar.Parameter("export_globals_as_mem_only", &TThis::ExportGlobalsAsMemOnly)
        .Default(false);

    registrar.Parameter("strip_sensors_name_prefix", &TThis::StripSensorsNamePrefix)
        .Default(false);

    registrar.Parameter("enable_self_profiling", &TThis::EnableSelfProfiling)
        .Default(true);

    registrar.Parameter("report_build_info", &TThis::ReportBuildInfo)
        .Default(true);

    registrar.Parameter("report_kernel_version", &TThis::ReportKernelVersion)
        .Default(true);

    registrar.Parameter("report_restart", &TThis::ReportRestart)
        .Default(true);

    registrar.Parameter("read_delay", &TThis::ReadDelay)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("host", &TThis::Host)
        .Default();

    registrar.Parameter("instance_tags", &TThis::InstanceTags)
        .Default();

    registrar.Parameter("shards", &TThis::Shards)
        .Default();

    registrar.Parameter("response_cache_ttl", &TThis::ResponseCacheTtl)
        .Default(TDuration::Minutes(2));

    registrar.Parameter("update_sensor_service_tree_period", &TThis::UpdateSensorServiceTreePeriod)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("producer_collection_batch_size", &TThis::ProducerCollectionBatchSize)
        .Default(DefaultProducerCollectionBatchSize)
        .GreaterThan(0);

    registrar.Parameter("label_sanitization_policy", &TThis::LabelSanitizationPolicy)
        .Default(ELabelSanitizationPolicy::None);

    registrar.Postprocessor([] (TThis* config) {
        if (config->LingerTimeout.GetValue() % config->GridStep.GetValue() != 0) {
            THROW_ERROR_EXCEPTION("\"linger_timeout\" must be multiple of \"grid_step\"");
        }
    });

    registrar.Postprocessor([] (TThis* config) {
        if (config->ConvertCountersToRateForSolomon && config->ConvertCountersToDeltaGauge) {
            THROW_ERROR_EXCEPTION("\"convert_counters_to_rate_for_solomon\" and \"convert_counters_to_delta_gauge\" both set to true");
        }
    });

    registrar.Postprocessor([] (TThis* config) {
        for (const auto& [name, shard] : config->Shards) {
            if (!shard->GridStep) {
                continue;
            }

            if (shard->GridStep < config->GridStep) {
                THROW_ERROR_EXCEPTION("shard \"grid_step\" must be greater than global \"grid_step\"");
            }

            if (shard->GridStep->GetValue() % config->GridStep.GetValue() != 0) {
                THROW_ERROR_EXCEPTION("shard \"grid_step\" must be multiple of global \"grid_step\"");
            }

            if (config->LingerTimeout.GetValue() % shard->GridStep->GetValue() != 0) {
                THROW_ERROR_EXCEPTION("\"linger_timeout\" must be multiple shard \"grid_step\"");
            }
        }
    });
}

TShardConfigPtr TSolomonExporterConfig::MatchShard(TStringBuf sensorName)
{
    TShardConfigPtr matchedShard;
    int matchSize = -1;

    for (const auto& [name, config] : Shards) {
        for (auto prefix : config->Filter) {
            if (!sensorName.starts_with(prefix)) {
                continue;
            }

            if (std::ssize(prefix) > matchSize) {
                matchSize = prefix.size();
                matchedShard = config;
            }
        }
    }

    return matchedShard;
}

ESummaryPolicy TSolomonExporterConfig::GetSummaryPolicy() const
{
    auto policy = ESummaryPolicy::Default;
    if (ExportSummary) {
        policy |= ESummaryPolicy::All;
    }
    if (ExportSummaryAsSum) {
        policy |= ESummaryPolicy::Sum;
    }
    if (ExportSummaryAsMax) {
        policy |= ESummaryPolicy::Max;
    }
    if (ExportSummaryAsMin) {
        policy |= ESummaryPolicy::Min;
    }
    if (ExportSummaryAsAvg) {
        policy |= ESummaryPolicy::Avg;
    }

    return policy;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
