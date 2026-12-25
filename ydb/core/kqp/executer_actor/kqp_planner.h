#pragma once

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/kqp_streaming_query_controller.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_actor.h>
#include <ydb/core/kqp/executer_actor/kqp_executer_stats.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/rm_service/kqp_resource_estimation.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <util/string/vector.h>

#include <utility>


namespace NKikimr::NKqp {

class TExecutionTrace;
class IQueryQuotaManager;

struct TKqpStatsReportingSettings {
    bool WithProgressStats = false;
    bool CollectCurrentQueryStats = false;
    TMaybe<NYql::NDq::TReportStatsSettings> RemoteReportStatsSettings;
    TMaybe<NYql::NDq::TReportStatsSettings> LocalReportStatsSettings;
};

TKqpStatsReportingSettings MakeStatsReportingSettings(const TUserRequestContext& context, TDuration progressStatsPeriod);

class TKqpPlanner {

    struct TRequestData {
        TVector<ui64> TaskIds;
        ui32 Flag;
        ui64 NodeId;
        ui32 RetryNumber = 0;
        ui32 CurrentDelay = 0;
        std::unique_ptr<TEvKqpNode::TEvStartKqpTasksRequest> SerializedRequest;

        explicit TRequestData(TVector<ui64>&& taskIds, ui64 flag, ui64 nodeId)
            : TaskIds(std::move(taskIds))
            , Flag(flag)
            , NodeId(nodeId)
        {}
    };

    using TLogFunc = std::function<void(TStringBuf message)>;

public:
    struct TArgs {
        TKqpTasksGraph& TasksGraph;
        const ui64 TxId;
        const TActorId Executer;
        const TString& Database;
        const TIntrusiveConstPtr<NACLib::TUserToken>& UserToken;
        const TInstant Deadline;
        const Ydb::Table::QueryStatsCollection::Mode& StatsMode;
        const TKqpStatsReportingSettings& StatsReportingSettings;
        const TMaybe<NKikimrKqp::TRlPath>& RlPath;
        NWilson::TSpan& ExecuterSpan;
        const TExecutionTrace* Trace = nullptr;
        TVector<NKikimrKqp::TKqpNodeResources> ResourcesSnapshot;
        const NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig& ExecuterRetriesConfig;
        const ui64 MkqlMemoryLimit;
        const NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;
        const bool AllowSinglePartitionOpt;
        const std::optional<TKqpFederatedQuerySetup>& FederatedQuerySetup;
        const ui64 OutputChunkMaxSize = 0;
        const TGUCSettings::TPtr GUCSettings;
        const bool MayRunTasksLocally = false;
        const std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager>& ResourceManager_;
        const std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory>& CaFactory_;
        const NKikimrConfig::TTableServiceConfig::EBlockTrackingMode BlockTrackingMode;
        const TMaybe<ui8> ArrayBufferMinFillPercentage;
        const TMaybe<size_t> BufferPageAllocSize;
        NScheduler::NHdrf::NDynamic::TQueryPtr Query;
        const bool EnableCheckpoints;
        const bool EnableWatermarks;
        IKqpStreamingQueryController* StreamingQuery = nullptr;
    };

    TKqpPlanner(TKqpPlanner::TArgs&& args);
    std::pair<bool, std::unique_ptr<TEvKqp::TEvAbortExecution>> SendStartKqpTasksRequest(
        ui32 requestId, const TActorId& target, bool isShutdown = false);
    bool TryReserveLocalCompute();
    std::unique_ptr<IEventHandle> PlanExecution();
    std::unique_ptr<IEventHandle> AssignTasksToNodes();
    bool AcknowledgeCA(ui64 taskId, TActorId computeActor, const NYql::NDqProto::TEvComputeActorState* state);
    bool CompletedCA(ui64 taskId, TActorId computeActor);
    void TaskNotStarted(ui64 taskId);
    void RequestNotStarted(ui64 requestId);
    TProgressStat::TEntry CalculateConsumptionUpdate();
    void ShiftConsumption();
    void Submit();
    void BeginShutdown() {
        ShuttingDown = true;
    }
    ui32 GetCurrentRetryDelay(ui32 requestId);
    void Unsubscribe();

    const THashSet<TActorId>& GetAllComputeActors() const;
    const THashMap<TActorId, TProgressStat>& GetPendingComputeActors() const;
    const THashSet<ui64>& GetPendingComputeTasks() const;
    TMaybe<ui64> GetActualNodeIdForTask(ui64 taskId) const;

    void PropagateChannelsUpdates(const THashMap<TActorId, THashSet<ui64>>& updates);
    void CollectTaskChannelsUpdates(const TKqpTasksGraph::TTaskType& task, THashMap<TActorId, THashSet<ui64>>& updates);

    auto GetUnassignedTasksCount() const {
        return UnassignedTasks.size();
    }

private:

    const IKqpGateway::TKqpSnapshot& GetSnapshot() const;
    void EnsureQueryQuotaManager();
    std::unique_ptr<IEventHandle> ExecuteDataComputeTask(ui64 taskId, ui32 computeTasksSize,
        NYql::NDqProto::TDqTask* taskDesc = nullptr, NScheduler::TSchedulableMemory* initialMemory = nullptr);
    bool TryPlaceOnRemoteNodes();
    void PrepareToProcess();
    TString GetEstimationsInfo() const;

    void ConfigureTaskChannels(NYql::NDqProto::TDqTask& task) const;
    NYql::NDqProto::TDqTask* PrepareTaskForExecution(const TTask& task, NYql::NDqProto::TDqTask* sharedProgram = nullptr);
    std::unique_ptr<TEvKqpNode::TEvStartKqpTasksRequest> SerializeRequest(const TRequestData& requestData);
    ui32 CalcSendMessageFlagsForNode(ui32 nodeId);

    void LogMemoryStatistics(const TLogFunc& logFunc);
    void PrepareCheckpoints();
    void SendReadyState();

private:
    const ui64 TxId;
    const TActorId ExecuterId;
    TVector<ui64> UnassignedTasks;
    THashMap<ui64 /* shardId */, TVector<ui64 /* taskId */>> TasksPerNode;
    TString Database;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TInstant Deadline;
    const Ydb::Table::QueryStatsCollection::Mode StatsMode;
    const TKqpStatsReportingSettings StatsReportingSettings;
    const TMaybe<NKikimrKqp::TRlPath> RlPath;
    THashSet<ui32> TrackingNodes;
    TVector<NKikimrKqp::TKqpNodeResources> ResourcesSnapshot;
    NWilson::TSpan& ExecuterSpan;
    const TExecutionTrace* Trace;
    const NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig& ExecuterRetriesConfig;
    ui64 LocalRunMemoryEst = 0;
    TVector<TTaskResourceEstimation> ResourceEstimations;
    TVector<TRequestData> Requests;
    TKqpTasksGraph& TasksGraph;
    ui64 MkqlMemoryLimit;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;

    THashSet<TActorId> AllComputeActors; // All compute actors which was acknowledged
    THashMap<TActorId, TProgressStat> PendingComputeActors; // Running compute actors (pure and DS)
    THashSet<ui64> PendingComputeTasks; // Not started yet, waiting resources

    const TIntrusivePtr<TUserRequestContext>& UserRequestContext;
    const std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    const ui64 OutputChunkMaxSize;
    const TGUCSettings::TPtr GUCSettings;
    TString SerializedGUCSettings;
    std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> ResourceManager_;
    std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
    std::shared_ptr<IQueryQuotaManager> QueryQuotaManager;
    NYql::NDq::IMemoryQuotaManager::TPtr ArrowQuotaManager;
    struct TLocalComputeLimits {
        ui64 Light;
        ui64 Heavy;
    };
    std::optional<TLocalComputeLimits> ReservedLocalCompute;
    bool LocalComputeAdmissionFailed = false;
    TVector<TProgressStat> LastStats;
    const NKikimrConfig::TTableServiceConfig::EBlockTrackingMode BlockTrackingMode;
    const TMaybe<ui8> ArrayBufferMinFillPercentage;
    const TMaybe<size_t> BufferPageAllocSize;
    NScheduler::NHdrf::NDynamic::TQueryPtr Query;
    bool EnableCheckpoints;
    const bool EnableWatermarks;
    IKqpStreamingQueryController* const StreamingQuery;
    bool ReadyStateSent = false;
    bool ShuttingDown = false;
public:
    static bool UseMockEmptyPlanner;  // for tests: if true then use TKqpMockEmptyPlanner that leads to the error
    THashMap<ui32, TActorId> ResultChannels;
};

std::unique_ptr<TKqpPlanner> CreateKqpPlanner(TKqpPlanner::TArgs args);

} // namespace NKikimr::NKqp
