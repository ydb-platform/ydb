#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NProfiling {

////////////////////////////////////////////////////////////////////////////////

struct TShardConfig
    : public NYTree::TYsonStruct
{
    std::vector<std::string> Filter;

    std::optional<TDuration> GridStep;

    bool StripSensorsNamePrefix;

    REGISTER_YSON_STRUCT(TShardConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TShardConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSolomonRegistryConfig
    : public NYTree::TYsonStruct
{
    //! Enables the lock-free rseq fast path for hot sensors. Off by default; even when on, a
    //! hot sensor uses it only if a runtime safety probe passes (see
    //! TSolomonRegistry::IsRseqEnabled). The choice is read when a hot sensor is constructed.
    bool EnableRseq;

    TSolomonRegistryConfigPtr ApplyDynamic(const TSolomonRegistryDynamicConfigPtr& dynamicConfig) const;

    REGISTER_YSON_STRUCT(TSolomonRegistryConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSolomonRegistryConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSolomonRegistryDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<bool> EnableRseq;

    REGISTER_YSON_STRUCT(TSolomonRegistryDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSolomonRegistryDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSolomonExporterMetricsAllowDenyRule
    : public NYTree::TYsonStructLite
{
    THashSet<std::string> AllowPrefixes;
    THashSet<std::string> DenyPrefixes;

    bool Empty() const;

    REGISTER_YSON_STRUCT_LITE(TSolomonExporterMetricsAllowDenyRule);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TSolomonExporterMetricsAllowDenyRules
    : public NYTree::TYsonStructLite
{
    // These rules apply only to the corresponding shard endpoint, i.e. "/solomon/shard/<shard>".
    THashMap<std::string, TSolomonExporterMetricsAllowDenyRule> Shards;
    // These rules apply to every endpoint, in addition to any shard-specific rule.
    TSolomonExporterMetricsAllowDenyRule Global;

    bool Empty() const;

    REGISTER_YSON_STRUCT_LITE(TSolomonExporterMetricsAllowDenyRules);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TSolomonExporterDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<int> ThreadPoolSize;
    std::optional<TDuration> ThreadPoolPollingPeriod;
    // Used primarily in the case of an emergency to reduce the number of metrics sent to Monium.
    TSolomonExporterMetricsAllowDenyRules MetricsAllowDenyRules;
    std::optional<int> WindowSize;

    REGISTER_YSON_STRUCT(TSolomonExporterDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSolomonExporterDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSolomonExporterConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    TDuration GridStep;

    TDuration LingerTimeout;

    int WindowSize;

    int ThreadPoolSize;
    int EncodingThreadPoolSize;
    TDuration ThreadPoolPollingPeriod;
    TDuration EncodingThreadPoolPollingPeriod;

    bool ConvertCountersToRateForSolomon;
    bool RenameConvertedCounters;
    bool ConvertCountersToDeltaGauge;
    bool EnableHistogramCompat;
    bool SplitRateHistogramIntoGauges;
    bool ReportTimestampsForRateMetrics;

    bool ExportSummary;
    bool ExportSummaryAsSum;
    bool ExportSummaryAsMax;
    bool ExportSummaryAsMin;
    bool ExportSummaryAsAvg;

    bool MarkAggregates;
    // Enable support of all available solomon aggregation methods.
    bool EnableSolomonAggregates;
    // Export all global metrics as memonly.
    bool ExportGlobalsAsMemOnly;

    bool StripSensorsNamePrefix;

    bool EnableCoreProfilingCompatibility;

    bool EnableSelfProfiling;

    bool ReportBuildInfo;

    bool ReportKernelVersion;

    bool ReportRestart;

    TDuration ResponseCacheTtl;

    TDuration ReadDelay;

    std::optional<std::string> Host;

    THashMap<std::string, std::string> InstanceTags;

    THashMap<std::string, TShardConfigPtr> Shards;

    TDuration UpdateSensorServiceTreePeriod;

    int ProducerCollectionBatchSize;

    ELabelSanitizationPolicy LabelSanitizationPolicy;

    TSolomonExporterConfigPtr ApplyDynamic(const TSolomonExporterDynamicConfigPtr& dynamicConfig) const;

    TShardConfigPtr MatchShard(TStringBuf sensorName);

    ESummaryPolicy GetSummaryPolicy() const;

    REGISTER_YSON_STRUCT(TSolomonExporterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSolomonExporterConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NProfiling
