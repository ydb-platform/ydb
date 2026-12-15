#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/query.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <memory>
#include <optional>

namespace NFq {

// timelineError receives the reason when the timeline could not be built; the
// statistics are still returned, and *timeline is left empty in that case.
TString GetV1StatFromV2Plan(const TString& plan, double* cpuUsage = nullptr, TString* timeline = nullptr, TString* timelineError = nullptr);
TString GetV1StatFromV2PlanV2(const TString& plan);
TString GetPrettyStatistics(const TString& statistics);
THashMap<TString, i64> AggregateStats(TStringBuf plan);

TString FormatDurationMs(ui64 durationMs);
TString FormatDurationUs(ui64 durationUs);
TString FormatInstant(TInstant instant);
TDuration ParseDuration(TStringBuf str);

struct TPublicStat {
    std::optional<int> MemoryUsageBytes = 0;
    std::optional<int> CpuUsageUs = 0;
    std::optional<int> InputBytes = 0;
    std::optional<int> OutputBytes = 0;
    std::optional<int> SourceInputRecords = 0;
    std::optional<int> SinkOutputRecords = 0;
    std::optional<int> RunningTasks = 0;
};

TPublicStat GetPublicStat(const TString& statistics);

struct IPlanStatProcessor {
    virtual ~IPlanStatProcessor() = default;
    virtual NYdb::NQuery::EStatsMode GetStatsMode() = 0;
    virtual TString ConvertPlan(const TString& plan) = 0;
    virtual TString GetPlanVisualization(const TString& plan) = 0;
    virtual TString GetQueryStat(const TString& plan, double& cpuUsage, TString* timeline, TString* timelineError) = 0;
    virtual TPublicStat GetPublicStat(const TString& stat) = 0;
    virtual THashMap<TString, i64> GetFlatStat(TStringBuf plan) = 0;
};

std::unique_ptr<IPlanStatProcessor> CreateStatProcessor(const TString& statViewName);

}   // namespace NFq
