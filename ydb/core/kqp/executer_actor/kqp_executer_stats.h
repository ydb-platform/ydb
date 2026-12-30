#pragma once

#include <ydb/core/kqp/common/stats/progress.h>

#include <array>
#include <optional>

#include "kqp_tasks_graph.h"
#include <ydb/core/kqp/common/simple/current_query_stats.h>
#include <ydb/core/kqp/query_plan/query_plan.h>

#include <ydb/core/protos/cs_scan_stats.pb.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/library/yql/dq/actors/protos/dq_events.pb.h>
#include <ydb/library/yql/dq/actors/protos/dq_stats.pb.h>
#include <ydb/library/yql/dq/runtime/dq_tasks_counters.h>

namespace NKikimr {
namespace NKqp {

NYql::NDqProto::EDqStatsMode GetDqStatsMode(Ydb::Table::QueryStatsCollection::Mode mode);
NYql::NDqProto::EDqStatsMode GetDqStatsModeShard(Ydb::Table::QueryStatsCollection::Mode mode);

bool CollectBasicStats(Ydb::Table::QueryStatsCollection::Mode statsMode);
bool CollectFullStats(Ydb::Table::QueryStatsCollection::Mode statsMode);
bool CollectProfileStats(Ydb::Table::QueryStatsCollection::Mode statsMode);

struct TMinStats {
    std::vector<ui64> Values;
    ui64 MinValue = 0;

    void Resize(ui32 count);
    void Set(ui32 index, ui64 value);
    void SetNonZero(ui32 index, ui64 value);
};

struct TMaxStats {
    std::vector<ui64> Values;
    ui64 MaxValue = 0;

    void Resize(ui32 count);
    void SetNonZero(ui32 index, ui64 value);
};

struct TSumStats {
    std::vector<ui64> Values;
    ui64 Sum = 0;
    ui64 Scale = 1; // TODO: convert to template

    void Resize(ui32 count);
    void SetNonZero(ui32 index, ui64 value);
    ui64 ExportAggStats(NYql::NDqProto::TDqStatsAggr& stats);
};

struct TTimeSeriesStats : public TSumStats {
    using TSumStats::ExportAggStats;

    ui32 HistorySampleCount = 0;
    std::vector<std::pair<ui64, ui64>> History;

    void ExportHistory(ui64 baseTimeMs, NYql::NDqProto::TDqStatsAggr& stats);
    ui64 ExportAggStats(ui64 baseTimeMs, NYql::NDqProto::TDqStatsAggr& stats);
    void SetNonZero(ui32 index, ui64 value);
    void Pack();
    void AppendHistory();
};

struct TPartitionedStats : public TTimeSeriesStats {
    std::vector<std::vector<ui64>> Parts;

    void ResizeByTasks(ui32 taskCount);
    void ResizeByParts(ui32 partCount, ui32 taskCount);
    void SetNonZeroAggSum(ui32 taskIndex, ui32 partIndex, ui64 value, bool recordTimeSeries);
    void SetNonZeroAggMin(ui32 taskIndex, ui32 partIndex, ui64 value, bool recordTimeSeries);
    void SetNonZeroAggMax(ui32 taskIndex, ui32 partIndex, ui64 value, bool recordTimeSeries);
};

enum EPartitionedAggKind {
    PartitionedAggSum,
    PartitionedAggMin,
    PartitionedAggMax,
};

struct TTimeMultiSeriesStats {
    std::unordered_map<TString, ui32> Indices;
    ui32 TaskCount = 0;
    ui32 PartCount = 0;

    void SetNonZero(TPartitionedStats& stats, ui32 taskIndex, const TString& key, ui64 value, bool recordTimeSeries, EPartitionedAggKind aggKind);
};

template <typename T>
struct THistoryStats {
    T Value;
    std::vector<std::pair<ui64, T>> History;
    ui32 HistorySampleCount = 0;
    void Append(T value);
    void AppendHistory(ui64 nowMs);
    void Pack();
};

struct TQueryMemoryStats {
    struct TUsage {
        ui64 Task = 0;
        ui64 Extra = 0;
        ui64 Channel = 0;
        ui64 Arrow = 0;

        ui64 Total() const {
            return Task + Extra + Channel + Arrow;
        }
    };

    // A replacement manager can start on the same node before the old one's last report arrives.
    THashMap<NActors::TActorId, TUsage> ByManager;
    THistoryStats<TUsage> Usage;

    void Update(const NActors::TActorId& manager, const NYql::NDqProto::TDqQueryMemory& memory, ui64 nowMs);
    void Export(ui64 baseTimeMs, NYql::NDqProto::TDqExecutionStats& stats);
};

struct TExternalStats : public TTimeMultiSeriesStats {
    TPartitionedStats ExternalRows;
    TPartitionedStats ExternalBytes;
    TPartitionedStats FirstMessageMs;
    TPartitionedStats LastMessageMs;
    TPartitionedStats CpuTimeUs;
    TPartitionedStats WaitInputTimeUs;
    TPartitionedStats WaitOutputTimeUs;
    TPartitionedStats Finished;
    ui32 PartitionCount = 0;

    void Resize(ui32 taskCount);
    void SetHistorySampleCount(ui32 historySampleCount);
    void ExportHistory(ui64 baseTimeMs, NYql::NDqProto::TDqExternalAggrStats& stats);
};

struct TMetricInfo {

    TMetricInfo(ui32 sc = 0, ui32 ts = 0) : ScalarCount(sc), TimeSeriesCount(ts) {}

    TMetricInfo operator+(TMetricInfo other) {
        return TMetricInfo(ScalarCount + other.ScalarCount, TimeSeriesCount + other.TimeSeriesCount);
    }
    TMetricInfo& operator+=(TMetricInfo other) {
        ScalarCount += other.ScalarCount;
        TimeSeriesCount += other.TimeSeriesCount;
        return *this;
    }
    TMetricInfo operator*(ui32 m) {
        return TMetricInfo(ScalarCount * m, TimeSeriesCount * m);
    }

    ui32 ScalarCount;
    ui32 TimeSeriesCount;
};

struct TAsyncStats {
    // Data
    TTimeSeriesStats Bytes;
    std::vector<ui64> DecompressedBytes;
    std::vector<ui64> Rows;
    std::vector<ui64> Chunks;
    std::vector<ui64> Splits;
    // Time
    std::vector<ui64> FirstMessageMs;
    std::vector<ui64> PauseMessageMs;
    std::vector<ui64> ResumeMessageMs;
    std::vector<ui64> LastMessageMs;
    TTimeSeriesStats WaitTimeUs;
    std::vector<ui64> WaitPeriods;
    std::vector<ui64> ActiveTimeUs;

    void Resize(ui32 taskCount);
    static TMetricInfo EstimateMem() {
        return TMetricInfo(10, 2);
    }
    void SetHistorySampleCount(ui32 historySampleCount);
    void ExportHistory(ui64 baseTimeMs, NYql::NDqProto::TDqAsyncStatsAggr& stats);
};

struct TAsyncBufferStats {

    TAsyncBufferStats() = default;
    TAsyncBufferStats(ui32 taskCount) {
        Resize(taskCount);
    }

    TExternalStats External;
    TAsyncStats Ingress;
    TAsyncStats Push;
    TAsyncStats Pop;
    TAsyncStats Egress;
    std::vector<ui64> LocalBytes;

    void Resize(ui32 taskCount);
    static TMetricInfo EstimateMem() {
        return TAsyncStats::EstimateMem() * 4;
    }
    void SetHistorySampleCount(ui32 historySampleCount);
    void ExportHistory(ui64 baseTimeMs, NYql::NDqProto::TDqAsyncBufferStatsAggr& stats);
};

struct TTableStats {

    TTableStats() = default;
    TTableStats(ui32 taskCount) {
        Resize(taskCount);
    }

    std::vector<ui64> ReadRows;
    std::vector<ui64> ReadBytes;
    std::vector<ui64> WriteRows;
    std::vector<ui64> WriteBytes;
    std::vector<ui64> EraseRows;
    std::vector<ui64> EraseBytes;

    std::vector<ui64> AffectedPartitions;
    std::vector<ui64> AffectedRows;

    void Resize(ui32 taskCount);
    static TMetricInfo EstimateMem() {
        return TMetricInfo(8);
    }
};

struct TOperatorStats {

    TOperatorStats() = default;

    TOperatorStats(ui32 taskCount) {
        Resize(taskCount);
    }

    std::vector<ui64> Rows;
    std::vector<ui64> Bytes;

    NYql::NDq::TOperatorType OperatorType;

    void Resize(ui32 taskCount);
    static TMetricInfo EstimateMem() {
        return TMetricInfo(2);
    }
};

struct TStageNodeStats {
    ui32 Tasks = 0;
    ui32 Finished = 0;
};

struct TStageExecutionStats {

    NYql::NDq::TStageId StageId;

    std::map<ui32, ui32> Task2Index;

    TTimeSeriesStats CpuTimeUs;
    std::vector<ui64> SourceCpuTimeUs;

    std::vector<ui64> InputRows;
    std::vector<ui64> InputBytes;
    std::vector<ui64> OutputRows;
    std::vector<ui64> OutputBytes;
    std::vector<ui64> ResultRows;
    std::vector<ui64> ResultBytes;
    std::vector<ui64> IngressRows;
    std::vector<ui64> IngressBytes;
    std::vector<ui64> IngressDecompressedBytes;
    std::vector<ui64> EgressRows;
    std::vector<ui64> EgressBytes;

    std::vector<ui64> FinishTimeMs;
    std::vector<ui64> StartTimeMs;
    std::vector<ui64> DurationUs;
    TTimeSeriesStats WaitInputTimeUs;
    TTimeSeriesStats WaitOutputTimeUs;
    TMinStats CurrentWaitInputTimeUs;
    TMinStats CurrentWaitOutputTimeUs;
    ui64 UpdateTimeMs = 0;

    TTimeSeriesStats SpillingComputeBytes;
    TTimeSeriesStats SpillingChannelBytes;
    TTimeSeriesStats SpillingComputeTimeUs;
    TTimeSeriesStats SpillingChannelTimeUs;

    std::map<TString, TTableStats> Tables;
    std::map<TString, TAsyncBufferStats> Ingress;
    std::map<TString, TAsyncBufferStats> Egress;
    std::unordered_map<ui32, TAsyncBufferStats> Input;
    std::unordered_map<ui32, TAsyncBufferStats> Output;

    std::map<TString, TOperatorStats> Joins;
    std::map<TString, TOperatorStats> Filters;
    std::map<TString, TOperatorStats> Aggregations;

    std::unordered_map<TString, std::vector<ui64>> Mkql;

    TSumStats MaxMemoryUsage;
    TTimeSeriesStats MemoryUsage;

    ui32 HistorySampleCount = 0;
    ui32 TaskCount = 0; // up rounded to multiple of 4, actual is Task2Index.size()
    std::vector<bool> Finished;
    ui32 FinishedCount = 0;
    std::vector<ui32> TaskNodeId; // per task index, 0 until the node is known
    std::map<ui32, TStageNodeStats> Nodes;
    std::vector<TStageExecutionStats*> InputStages;
    std::vector<TStageExecutionStats*> OutputStages;
    std::unordered_map<ui32, NYql::NDqProto::TDqComputeActorStats> ComputeActors;
    std::optional<NColumnShard::TScanStats> CsScanStats;

    TStageExecutionStats() {
        MemoryUsage.Scale = 1_MB;
    }
    void Resize(ui32 taskCount);
    ui32 EstimateMem() {
        TMetricInfo info(16, 8);
        info += TAsyncBufferStats::EstimateMem() * (Ingress.size() + Egress.size() + Input.size() + Output.size());
        info += TTableStats::EstimateMem() * Tables.size();
        info += TOperatorStats::EstimateMem() * (Joins.size() + Filters.size() + Aggregations.size());
        return (info.ScalarCount * TaskCount + info.TimeSeriesCount * HistorySampleCount * 2) * sizeof(ui64);
    }
    void SetHistorySampleCount(ui32 historySampleCount);
    // First non-zero node wins, later calls for the same task are no-ops.
    void SetTaskNode(ui32 index, ui32 nodeId);
    ui64 UpdateAsyncStats(ui32 index, TAsyncStats& aggrAsyncStats, const NYql::NDqProto::TDqAsyncBufferStats& asyncStats);
    ui64 UpdateStats(ui32 nodeId, const NYql::NDqProto::TDqTaskStats& taskStats, NYql::NDqProto::EComputeState state, ui64 memoryUsage, ui64 maxMemoryUsage, ui64 durationUs);
    bool IsDeadlocked(ui64 deadline) const;
    bool IsFinished() const;
};

struct TGlobalMemoryUsage {
    ui64 MemPhysicalUsage = 0;
    ui64 MemSysAllocated = 0;
    ui64 MemSysFragmented = 0;
    ui64 MemArrowDefault = 0;
    ui64 MemMkqlAllocated = 0;
    ui64 MemMkqlFreeList = 0;
    ui64 InputInflightBytes = 0;
    ui64 OutputInflightBytes = 0;
    ui64 LocalInflightBytes = 0;
    ui64 MemQueryAllocated = 0;
};

struct TNodeExecutionStats {
    ui32 NodeId = 0;

    std::map<ui32, ui32> Task2Index;
    ui32 TaskCount = 0; // up rounded to multiple of 4, actual is Task2Index.size()
    std::vector<bool> Finished;
    ui32 FinishedCount = 0;

    ui32 HistorySampleCount = 0;

    TTimeSeriesStats CpuTimeUs;
    TSumStats MaxMemoryUsage;
    TTimeSeriesStats MemoryUsage;

    TTimeSeriesStats InputBytes;
    TTimeSeriesStats OutputBytes;
    TTimeSeriesStats ResultBytes;

    TTimeSeriesStats IngressBytes;
    TTimeSeriesStats EgressBytes;

    TTimeSeriesStats SpillingComputeBytes;
    TTimeSeriesStats SpillingChannelBytes;
    TTimeSeriesStats SpillingComputeTimeUs;
    TTimeSeriesStats SpillingChannelTimeUs;

    THistoryStats<TGlobalMemoryUsage> GlobalMemoryUsage;

    TNodeExecutionStats() {
        MemoryUsage.Scale = 1_MB;
    }
    void Resize(ui32 taskCount);
    void SetHistorySampleCount(ui32 historySampleCount);
    void UpdateStats(const NYql::NDqProto::TDqTaskStats& taskStats, NYql::NDqProto::EComputeState state, ui64 memoryUsage, ui64 maxMemoryUsage);
    void UpdateStats(const NYql::NDqProto::TEvNodeState& state);
};

struct TExternalPartitionStat {
    ui64 ExternalRows = 0;
    ui64 ExternalBytes = 0;
    ui64 FirstMessageMs = 0;
    ui64 LastMessageMs = 0;
    ui64 CpuTimeUs;
    ui64 WaitInputTimeUs;
    ui64 WaitOutputTimeUs;
    bool Finished = false;
    TExternalPartitionStat() = default;
    TExternalPartitionStat(ui64 externalRows, ui64 externalBytes, ui64 firstMessageMs, ui64 lastMessageMs, ui64 cpuTimeUs, ui64 waitInputTimeUs, ui64 waitOutputTimeUs, bool finished)
    : ExternalRows(externalRows), ExternalBytes(externalBytes), FirstMessageMs(firstMessageMs), LastMessageMs(lastMessageMs), CpuTimeUs(cpuTimeUs), WaitInputTimeUs(waitInputTimeUs), WaitOutputTimeUs(waitOutputTimeUs), Finished(finished)
    {}
};

struct TIngressExternalPartitionStat {
    TString Name;
    std::map<TString, TExternalPartitionStat> Stat;
    TIngressExternalPartitionStat() = default;
    TIngressExternalPartitionStat(const TString& name) : Name(name) {}
};

struct TStorageTableStats {
    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;
    ui64 WriteRows = 0;
    ui64 WriteBytes = 0;
    ui64 EraseRows = 0;
    ui64 EraseBytes = 0;
    ui64 AffectedPartitions = 0;
    std::optional<ui64> AffectedRows;
};

struct TQueryTableStats {

    TQueryTableStats() = default;
    TQueryTableStats(ui32 taskCount) {
        Resize(taskCount);
    }

    TSumStats ReadRows;
    TSumStats ReadBytes;
    TSumStats WriteRows;
    TSumStats WriteBytes;
    TSumStats EraseRows;
    TSumStats EraseBytes;
    TSumStats AffectedRows;
    TSumStats AffectedPartitions;
    TStorageTableStats StorageStats;
    ui64 AffectedPartitionsUniqueCount = 0;

    void Resize(ui32 taskCount);
};

struct TAggExecStat {
    ui64 CpuTimeMs = 0;
    ui64 DurationSeconds = 0;
    ui64 MemoryUsageBytes = 0;
    ui64 TasksCount = 0;
    ui64 InputBytes = 0;
    ui64 OutputBytes = 0;
    ui64 HopInputEventsCount = 0;
    ui64 HopLateEventsCount = 0;
};

struct TQueryExecutionStats {
private:
    struct TCurrentTaskStats {
        ui64 MemoryBytes = 0;
        ui64 ReadIngressBytes = 0;
    };
    std::vector<TCurrentTaskStats> CurrentTaskStats;
    ui64 CurrentMemoryBytes = 0;
    ui64 CurrentReadIngressBytes = 0;
    ui64 CurrentStatsSequenceNo = 0;
    bool CollectCurrentQueryStats = false;
    std::unordered_map<ui32, std::map<ui32, ui32>> ShardsCountByNode;
    std::unordered_map<ui32, bool> UseLlvmByStageId;
    THashMap<ui32, TNodeExecutionStats> NodeStats;
    TQueryMemoryStats QueryMemory;
    std::unordered_map<ui32, TIngressExternalPartitionStat> ExternalPartitionStats; // FIXME: several ingresses
    ui64 BaseTimeMs = 0;
    std::unordered_map<ui32, TDuration> LongestTaskDurations;
    void ExportAggAsyncStats(TAsyncStats& data, NYql::NDqProto::TDqAsyncStatsAggr& stats);
    void ExportAggAsyncBufferStats(TAsyncBufferStats& data, NYql::NDqProto::TDqAsyncBufferStatsAggr& stats);
public:
    THashMap<ui64, TStageExecutionStats> StageStats;
    const Ydb::Table::QueryStatsCollection::Mode StatsMode;
    const TKqpTasksGraph* const TasksGraph = nullptr;
    NYql::NDqProto::TDqExecutionStats* const Result;
    std::optional<ui32> DeadlockedStageId;
    ui64 DeadlockTimeoutUs;

    // common stats
    ui64 StorageCpuTimeUs = 0;
    TSumStats ComputeCpuTimeUs;

    // basic stats
    ui32 TaskCount = 0;
    ui32 TaskCount4 = 0;
    std::map<TString, TQueryTableStats> Tables;

    std::unordered_set<ui64> AffectedShards;
    ui64 ResultBytes = 0;
    ui64 ResultRows = 0;
    TDuration ExecuterCpuTime;

    TInstant StartTs;
    TInstant FinishTs;

    std::unordered_map<TString, NYql::NDqProto::TDqTableStats*> TableStats;
    std::unordered_map<TString, std::unordered_set<ui64>> TableShards;

    NKqpProto::TKqpExecutionExtraStats ExtraStats;

    // full stats
    ui32 HistorySampleCount = 0;

    // profile stats
    TDuration ResolveCpuTime;
    TDuration ResolveWallTime;

    bool CollectStatsByLongTasks = false;

    TQueryExecutionStats(Ydb::Table::QueryStatsCollection::Mode statsMode, const TKqpTasksGraph* const tasksGraph,
        NYql::NDqProto::TDqExecutionStats* const result, ui64 deadlockTimeoutMs, bool collectCurrentQueryStats = false)
        : StatsMode(statsMode)
        , TasksGraph(tasksGraph)
        , Result(result)
        , DeadlockTimeoutUs(deadlockTimeoutMs * 1000)
    {
        CollectCurrentQueryStats = collectCurrentQueryStats;
        HistorySampleCount = 32;
    }

    ui64 GetCpuTimeUs() const {
        return StorageCpuTimeUs + ComputeCpuTimeUs.Sum;
    }

    void Prepare();

    void AddNodeShardsCount(const ui32 stageId, const ui32 nodeId, const ui32 shardsCount) {
        Y_ABORT_UNLESS(ShardsCountByNode[stageId].emplace(nodeId, shardsCount).second);
    }
    void SetUseLlvm(const ui32 stageId, const bool value) {
        Y_ABORT_UNLESS(UseLlvmByStageId.emplace(stageId, value).second);
    }

    void AddDatashardPrepareStats(NKikimrQueryStats::TTxStats&& txStats);
    void AddDatashardStats(
        NYql::NDqProto::TDqComputeActorStats&& stats,
        NKikimrQueryStats::TTxStats&& txStats,
        TDuration collectLongTaskStatsTimeout = TDuration::Max()
    );
    void AddDatashardStats(NKikimrQueryStats::TTxStats&& txStats);
    void AddBufferStats(NYql::NDqProto::TDqTaskStats&& taskStats);

    ui64 LocksBrokenAsBreaker = 0;
    ui64 LocksBrokenAsVictim = 0;
    TVector<ui64> BreakerQuerySpanIds;

    struct TDeferredBreakerInfo {
        ui64 QuerySpanId = 0;
        ui32 NodeId = 0;
    };
    TVector<TDeferredBreakerInfo> DeferredBreakers;

    void CollectLockStats(const NKikimrQueryStats::TTxStats& txStats);

    void UpdateQueryTables(const NYql::NDqProto::TDqTaskStats& taskStats, NKikimrQueryStats::TTxStats* txStats);
    void UpdateStorageTables(const NYql::NDqProto::TDqTaskStats& taskStats, NKikimrQueryStats::TTxStats* txStats);
    void UpdateTaskStats(ui32 nodeId, ui64 taskId, const NYql::NDqProto::TDqComputeActorStats& stats, NKikimrQueryStats::TTxStats* txStats,
        NYql::NDqProto::EComputeState state, TDuration collectLongTaskStatsTimeout);
    void UpdateNodeStats(const NActors::TActorId& manager, const NYql::NDqProto::TEvNodeState& state);
    void AddCsScanStats(ui64 stageId, NColumnShard::TScanStats&& delta);
    TColumnResolverFactory GetColumnResolverFactory() const;
    void ExportExecStats(NYql::NDqProto::TDqExecutionStats& stats);
    void FillStageDurationUs(NYql::NDqProto::TDqStageStats& stats);
    ui64 EstimateCollectMem();
    ui64 EstimateFinishMem();
    void ExportAggExecStats(TAggExecStat* metrics);
    TCurrentQueryResources GetCurrentQueryResources() const;
    TCurrentExecStatsReport TakeCurrentStats(bool finished = false);
};

class TProgressStat {
public:
    using TEntry = TProgressStatEntry;

    TProgressStat() = default;

    void Set(const NYql::NDqProto::TDqComputeActorStats& stats);

    void Update();

    TEntry GetLastUsage() const;

private:
    TEntry Total;
    TEntry Cur;
};

struct TBatchOperationTableStats {
    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;
    ui64 WriteRows = 0;
    ui64 WriteBytes = 0;
    ui64 EraseRows = 0;
    ui64 EraseBytes = 0;
    std::optional<ui64> AffectedRows;
};

struct TBatchOperationExecutionStats {
public:
    TBatchOperationExecutionStats(Ydb::Table::QueryStatsCollection::Mode statsMode, bool collectAffectedRows);

    void TakeExecStats(NYql::NDqProto::TDqExecutionStats&& stats);

    void ExportExecStats(NYql::NDqProto::TDqExecutionStats& stats) const;

public:
    const Ydb::Table::QueryStatsCollection::Mode StatsMode;
    const bool CollectAffectedRows;

    // Local stats
    TInstant StartTs = TInstant::Max();
    TInstant FinishTs = TInstant::Max();
    std::unordered_set<ui64> AffectedPartitions;

    // Per-table accumulated stats from child executers
    std::unordered_map<std::string, TBatchOperationTableStats> TableStats;

    // Common accumulated stats from child executers
    ui64 CpuTimeUs = 0;
    ui64 DurationUs = 0;
    ui64 ExecutersCpuTimeUs = 0;
};

} // namespace NKqp
} // namespace NKikimr
