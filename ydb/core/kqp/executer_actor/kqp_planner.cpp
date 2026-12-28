#include "kqp_planner.h"

#include "kqp_executer_stats.h"
#include "kqp_planner_strategy.h"

#include <ydb/core/kqp/tracing/kqp_execution_rendering.h>

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/base/appdata.h>

#include <util/generic/set.h>

#include <ydb/core/kqp/compute_actor/kqp_pure_compute_actor.h>
#include <ydb/core/kqp/node_service/kqp_query_control_plane.h>
#include <ydb/core/kqp/common/control.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

using namespace NActors;

namespace NKikimr::NKqp {

static std::atomic<ui64> MaxTaskSize = 48_MB;
static std::atomic<ui64> MaxStartKqpTasksRequestSize = 128_MB;

void SetMaxTaskSize(ui64 size) {
    MaxTaskSize.store(size, std::memory_order_relaxed);
}

ui64 GetMaxTaskSize() {
    return MaxTaskSize.load(std::memory_order_relaxed);
}

void SetMaxStartKqpTasksRequestSize(ui64 size) {
    MaxStartKqpTasksRequestSize.store(size, std::memory_order_relaxed);
}

ui64 GetMaxStartKqpTasksRequestSize() {
    return MaxStartKqpTasksRequestSize.load(std::memory_order_relaxed);
}

using namespace NYql;

namespace {

std::unique_ptr<TEvKqp::TEvAbortExecution> CheckRequestSize(ui64 TxId, const TIntrusivePtr<TUserRequestContext>& UserRequestContext,
        ui64 nodeId, const TEvKqpNode::TEvStartKqpTasksRequest& request) {
    // Count the shared program for each logical task, but only once in the wire size below.
    THashMap<ui32, size_t> programSizes;
    for (const auto& [stageId, program] : request.Record.GetStagePrograms()) {
        programSizes.emplace(stageId, program.ByteSizeLong());
    }
    for (const auto& task : request.Record.GetTasks()) {
        size_t size = task.ByteSizeLong();
        if (auto it = programSizes.find(task.GetStageId()); it != programSizes.end()) {
            size += it->second;
        }
        if (size > GetMaxTaskSize()) {
            YDB_LOG_ERROR("Abort execution: task size exceeds limit",
                {"txId", TxId},
                {"ctx", *UserRequestContext},
                {"taskId", task.GetId()},
                {"taskSize", size},
                {"maxTaskSize", GetMaxTaskSize()});
            return std::make_unique<TEvKqp::TEvAbortExecution>(NYql::NDqProto::StatusIds::LIMIT_EXCEEDED,
                TStringBuilder() << "Datashard program size limit exceeded (" << size << " > " << GetMaxTaskSize() << ")");
        }
    }

    // This event has no external payload, so ByteSizeLong() covers the entire request.
    const auto limit = GetMaxStartKqpTasksRequestSize();
    const auto size = request.Record.ByteSizeLong();
    if (size > limit) {
        YDB_LOG_ERROR("Abort execution: TEvStartKqpTasksRequest size exceeds limit",
            {"txId", TxId},
            {"traceId", UserRequestContext->TraceId},
            {"nodeId", nodeId},
            {"tasksCount", request.Record.TasksSize()},
            {"requestSize", size},
            {"maxRequestSize", limit});
        return std::make_unique<TEvKqp::TEvAbortExecution>(NYql::NDqProto::StatusIds::LIMIT_EXCEEDED,
            TStringBuilder() << "TEvStartKqpTasksRequest size limit exceeded (" << size << " > " << limit << ")");
    }
    return nullptr;
}

std::unique_ptr<IEventHandle> MakeActorStartFailureError(const TActorId& executerId, const TString& reason,
    NYql::NDqProto::StatusIds::StatusCode status) {
    auto ev = std::make_unique<TEvKqp::TEvAbortExecution>(status, reason);
    return std::make_unique<IEventHandle>(executerId, executerId, ev.release());
}

void BuildInitialTaskResources(const TKqpTasksGraph& graph, ui64 taskId, TTaskResourceEstimation& ret) {
    const auto& task = graph.GetTask(taskId);
    const auto& stageInfo = graph.GetStageInfo(task.StageId);
    const NKqpProto::TKqpPhyStage& stage = stageInfo.Meta.GetStage(stageInfo.Id);
    const auto& opts = stage.GetProgram().GetSettings();
    ret.TaskId = task.Id;
    ret.ChannelBuffersCount += task.Inputs.size() ? 1 : 0;
    ret.ChannelBuffersCount += task.Outputs.size() ? 1 : 0;
    ret.HeavyProgram = opts.GetHasMapJoin();
}

bool NeedToRunLocally(const TTask& task) {
    for (const auto& output : task.Outputs) {
        if (output.Type == TTaskOutputType::Sink && output.SinkType == KqpTableSinkName) {
            if (output.Meta.SinkUsesBufferActor) {
                return true;
            }
        } else if (output.Transform && output.Transform->Type == NYql::KqpTableSinkName) {
            // Always run RETURNING on session node.
            return true;
        }
    }
    return false;
}

bool LimitCPU(TIntrusivePtr<TUserRequestContext> ctx) {
    return ctx->PoolId && ctx->PoolConfig.has_value() && ctx->PoolConfig->TotalCpuLimitPercentPerNode > 0;
}

}

TKqpStatsReportingSettings MakeStatsReportingSettings(const TUserRequestContext& context, TDuration progressStatsPeriod) {
    TKqpStatsReportingSettings settings;
    settings.CollectCurrentQueryStats = context.CurrentQueryStatsInterval != TDuration::Zero();
    settings.WithProgressStats = progressStatsPeriod != TDuration::Zero();

    if (context.IsStreamingQuery) {
        settings.RemoteReportStatsSettings = NYql::NDq::TReportStatsSettings{
            TDuration::Seconds(1), TDuration::Seconds(5)};
    }
    if (settings.CollectCurrentQueryStats) {
        const auto interval = context.CurrentQueryStatsInterval;
        // Remote tasks already send periodic stats. Only local tasks need an extra timer.
        const auto minInterval = progressStatsPeriod ? Min(progressStatsPeriod, interval) : interval;
        settings.LocalReportStatsSettings = NYql::NDq::TReportStatsSettings{minInterval, interval, /* DelayFirstReport */ true};
    }
    return settings;
}

bool TKqpPlanner::UseMockEmptyPlanner = false;

// Task can allocate extra memory during execution.
// So, we estimate total memory amount required for task as apriori task size multiplied by this constant.
constexpr ui32 MEMORY_ESTIMATION_OVERFLOW = 2;

TKqpPlanner::TKqpPlanner(TKqpPlanner::TArgs&& args)
    : TxId(args.TxId)
    , ExecuterId(args.Executer)
    , Database(args.Database)
    , UserToken(args.UserToken)
    , Deadline(args.Deadline)
    , StatsMode(args.StatsMode)
    , StatsReportingSettings(args.StatsReportingSettings)
    , RlPath(args.RlPath)
    , ResourcesSnapshot(std::move(args.ResourcesSnapshot))
    , ExecuterSpan(args.ExecuterSpan)
    , Trace(args.Trace)
    , ExecuterRetriesConfig(args.ExecuterRetriesConfig)
    , TasksGraph(args.TasksGraph)
    , MkqlMemoryLimit(args.MkqlMemoryLimit)
    , AsyncIoFactory(args.AsyncIoFactory)
    , UserRequestContext(args.TasksGraph.GetMeta().UserRequestContext)
    , FederatedQuerySetup(args.FederatedQuerySetup)
    , OutputChunkMaxSize(args.OutputChunkMaxSize)
    , GUCSettings(std::move(args.GUCSettings))
    , ResourceManager_(args.ResourceManager_)
    , CaFactory_(args.CaFactory_)
    , BlockTrackingMode(args.BlockTrackingMode)
    , ArrayBufferMinFillPercentage(args.ArrayBufferMinFillPercentage)
    , BufferPageAllocSize(args.BufferPageAllocSize)
    , Query(args.Query)
    , EnableCheckpoints(args.EnableCheckpoints)
    , EnableWatermarks(args.EnableWatermarks)
    , StreamingQuery(args.StreamingQuery)
{
    Y_UNUSED(MkqlMemoryLimit);
    if (GUCSettings) {
        SerializedGUCSettings = GUCSettings->SerializeToString();
    }

    if (LimitCPU(UserRequestContext)) {
        TasksGraph.GetMeta().SinglePartitionOptAllowed = false;
    }
}

// ResourcesSnapshot, ResourceEstimations

void TKqpPlanner::LogMemoryStatistics(const TLogFunc& logFunc) {
    uint64_t totalMemory = 0;
    uint32_t totalComputeActors = 0;
    for (auto& node : ResourcesSnapshot) {
        logFunc(TStringBuilder() << "[AvailableResources] node #" << node.GetNodeId()
            << " memory: " << (node.GetTotalMemory() - node.GetUsedMemory())
            << ", ca: " << node.GetAvailableComputeActors());
        totalMemory += (node.GetTotalMemory() - node.GetUsedMemory());
        totalComputeActors += node.GetAvailableComputeActors();
    }
    logFunc(TStringBuilder() << "Total nodes: " << ResourcesSnapshot.size() << ", total memory: " << totalMemory << ", total CA:" << totalComputeActors);

    totalMemory = 0;
    for (const auto& task : ResourceEstimations) {
        logFunc(TStringBuilder() << "[TaskResources] task: " << task.TaskId << ", memory: " << task.TotalMemoryLimit);
        totalMemory += task.TotalMemoryLimit;
    }
    logFunc(TStringBuilder() << "Total tasks: " << ResourceEstimations.size() << ", total memory: " << totalMemory);
}

std::pair<bool, std::unique_ptr<TEvKqp::TEvAbortExecution>> TKqpPlanner::SendStartKqpTasksRequest(
        ui32 requestId, const TActorId& target, bool isShutdown) {
    YQL_ENSURE(requestId < Requests.size());

    auto& requestData = Requests[requestId];

    if (requestData.RetryNumber == ExecuterRetriesConfig.GetMaxRetryNumber() + 1) {
        return {false, nullptr};
    }

    std::unique_ptr<TEvKqpNode::TEvStartKqpTasksRequest> ev;
    if (Y_LIKELY(requestData.SerializedRequest)) {
        ev.reset(requestData.SerializedRequest.release());
    } else {
        ev = SerializeRequest(requestData);
        if (auto error = CheckRequestSize(TxId, UserRequestContext, target.NodeId(), *ev)) {
            // Once these tasks leave the pending set, the executer must abort before processing another FINISHED.
            RequestNotStarted(requestId);
            return {false, std::move(error)};
        }
    }

    if (isShutdown) {
        requestData.RetryNumber = ExecuterRetriesConfig.GetMaxRetryNumber();
        YQL_ENSURE(requestData.NodeId != target.NodeId());
        YDB_LOG_DEBUG("Try to retry after NODE_SHUTTING_DOWN, run tasks locally",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"requestId", requestId});
        requestData.NodeId = target.NodeId();
        TlsActivationContext->Send(std::make_unique<NActors::IEventHandle>(target, ExecuterId, ev.release(),
            CalcSendMessageFlagsForNode(target.NodeId()), requestId, nullptr, ExecuterSpan.GetTraceId()));
        return {true, nullptr};
    }

    // Keep sorted reads on the executor. An older worker can ignore their ordering requirement.
    const auto canRelocate = [&] {
        return !AnyOf(requestData.TaskIds, [&](ui64 taskId) {
            return AnyOf(TasksGraph.GetTask(taskId).Inputs, [](const auto& input) {
                return input.Meta.FullTextSourceSettings && input.Meta.FullTextSourceSettings->GetSorted();
            });
        });
    };
    if (requestData.RetryNumber == ExecuterRetriesConfig.GetMaxRetryNumber() && canRelocate()) {
        YDB_LOG_ERROR("Retry failed by retries limit",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"requestId", requestId});
        TMaybe<ui32> targetNode;
        for (size_t i = 0; i < ResourcesSnapshot.size(); ++i) {
            if (!TrackingNodes.contains(ResourcesSnapshot[i].GetNodeId())) {
                targetNode = ResourcesSnapshot[i].GetNodeId();
                break;
            }
        }
        if (targetNode) {
            YDB_LOG_DEBUG("Try to retry to another node",
                {"txId", TxId},
                {"ctx", *UserRequestContext},
                {"nodeId", *targetNode},
                {"requestId", requestId});
            auto anotherTarget = MakeKqpNodeServiceID(*targetNode);
            requestData.NodeId = *targetNode;
            TlsActivationContext->Send(std::make_unique<NActors::IEventHandle>(anotherTarget, ExecuterId, ev.release(),
                CalcSendMessageFlagsForNode(*targetNode), requestId,  nullptr, ExecuterSpan.GetTraceId()));
            requestData.RetryNumber++;
            return {true, nullptr};
        }
        YDB_LOG_ERROR("Retry failed because all nodes are busy",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"requestId", requestId});
        return {false, nullptr};
    }

    if (requestData.RetryNumber >= 1) {
        YDB_LOG_DEBUG("Try to retry by ActorUnknown reason",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"nodeId", target.NodeId()},
            {"requestId", requestId});
    }

    requestData.RetryNumber++;

    TlsActivationContext->Send(std::make_unique<NActors::IEventHandle>(target, ExecuterId, ev.release(),
        requestData.Flag, requestId,  nullptr, ExecuterSpan.GetTraceId()));
    return {true, nullptr};
}

std::unique_ptr<TEvKqpNode::TEvStartKqpTasksRequest> TKqpPlanner::SerializeRequest(const TRequestData& requestData) {
    auto result = std::make_unique<TEvKqpNode::TEvStartKqpTasksRequest>(TasksGraph.GetMeta().GetArenaIntrusivePtr());
    auto& request = result->Record;
    request.SetTxId(TxId);
    if (AppData()->FeatureFlags.GetEnableShuttingDownNodeState()) {
        request.SetSupportShuttingDown(true);
    }
    const auto& lockTxId = TasksGraph.GetMeta().LockTxId;
    if (lockTxId) {
        request.SetLockTxId(*lockTxId);
        request.SetLockNodeId(TasksGraph.GetMeta().LockNodeId);
    }
    if (TasksGraph.GetMeta().LockMode) {
        request.SetLockMode(*TasksGraph.GetMeta().LockMode);
    }
    ActorIdToProto(ExecuterId, request.MutableExecuterActorId());

    if (Deadline) {
        TDuration timeout = Deadline - TAppData::TimeProvider->Now();
        request.MutableRuntimeSettings()->SetTimeoutMs(timeout.MilliSeconds());
    }

    // Only share within this request: a stage can have a single task on one node
    // and many on another. Retries build their own self-contained dictionary.
    // TODO(KIKIMR-27292): After rollout, drop the flag check. Singletons still use inline programs.
    if (requestData.TaskIds.size() > 1 && AppData()->FeatureFlags.GetEnableKqpStageProgramSharing()) {
        THashSet<ui32> seen;
        for (ui64 taskId : requestData.TaskIds) {
            const ui32 stageId = TasksGraph.GetTask(taskId).StageId.StageId;
            if (!seen.insert(stageId).second) {
                (*request.MutableStagePrograms())[stageId];
            }
        }
    }
    auto& programs = *request.MutableStagePrograms();
    for (ui64 taskId : requestData.TaskIds) {
        const auto& task = TasksGraph.GetTask(taskId);
        auto it = programs.find(task.StageId.StageId);
        auto* serializedTask = PrepareTaskForExecution(task, it == programs.end() ? nullptr : &it->second);
        request.AddTasks()->Swap(serializedTask);
    }

    request.MutableRuntimeSettings()->SetStatsMode(GetDqStatsMode(StatsMode));
    request.MutableRuntimeSettings()->SetWithProgressStats(StatsReportingSettings.WithProgressStats);
    request.SetStartAllOrFail(true);
    request.MutableRuntimeSettings()->SetExecType(NYql::NDqProto::TComputeRuntimeSettings::DATA);
    request.MutableRuntimeSettings()->SetUseSpilling(TasksGraph.GetMeta().AllowWithSpilling);

    if (RlPath) {
        auto rlPath = request.MutableRuntimeSettings()->MutableRlPath();
        rlPath->SetCoordinationNode(RlPath->GetCoordinationNode());
        rlPath->SetResourcePath(RlPath->GetResourcePath());
        rlPath->SetDatabase(Database);
        if (UserToken)
            rlPath->SetToken(UserToken->GetSerializedToken());
    }

    if (GetSnapshot().IsValid()) {
        request.MutableSnapshot()->SetTxId(GetSnapshot().TxId);
        request.MutableSnapshot()->SetStep(GetSnapshot().Step);
    }

    if (OutputChunkMaxSize) {
        request.SetOutputChunkMaxSize(OutputChunkMaxSize);
    }

    if (SerializedGUCSettings) {
        request.SetSerializedGUCSettings(SerializedGUCSettings);
    }

    request.SetDatabase(Database);
    request.SetDatabaseId(UserRequestContext->DatabaseId);
    request.SetPoolId(UserRequestContext->PoolId);
    request.SetUseBatchPool(UserRequestContext->UseBatchPool);

    if (UserRequestContext->PoolConfig.has_value()) {
        // Only for the nodes without FeatureFlags.EnableComputeSchedulerMemory (or of the older versions) - otherwise the
        // memory limit of the pool is taken by the compute scheduler from the pool config
        request.SetMemoryPoolPercent(UserRequestContext->PoolConfig->TotalMemoryLimitPercentPerNode);
        request.SetPoolMaxCpuShare(UserRequestContext->PoolConfig->TotalCpuLimitPercentPerNode / 100.0);
    }

    if (StatsReportingSettings.RemoteReportStatsSettings) {
        request.MutableRuntimeSettings()->SetMinStatsSendIntervalMs(StatsReportingSettings.RemoteReportStatsSettings->MinInterval.MilliSeconds());
        request.MutableRuntimeSettings()->SetMaxStatsSendIntervalMs(StatsReportingSettings.RemoteReportStatsSettings->MaxInterval.MilliSeconds());
    }

    if (UserToken) {
        request.SetUserToken(UserToken->SerializeAsString());
    }

    request.SetEnableWatermarks(EnableWatermarks);

    return result;
}

void TKqpPlanner::Submit() {
    for (size_t reqId = 0; reqId < Requests.size(); ++reqId) {
        ui64 nodeId = Requests[reqId].NodeId;
        auto target = MakeKqpNodeServiceID(nodeId);
        auto [_, error] = SendStartKqpTasksRequest(reqId, target);
        YQL_ENSURE(!error); // PlanExecution has already checked the initial request.
    }

    if (ExecuterSpan) {
        ExecuterSpan.Attribute("requestsCnt", static_cast<long>(Requests.size()));
    }
}

ui32 TKqpPlanner::GetCurrentRetryDelay(ui32 requestId) {
    auto& requestData = Requests[requestId];
    if (requestData.CurrentDelay == 0) {
        requestData.CurrentDelay = ExecuterRetriesConfig.GetMinDelayToRetryMs();
        return requestData.CurrentDelay;
    }
    requestData.CurrentDelay *= 2;
    requestData.CurrentDelay = Min(requestData.CurrentDelay, ExecuterRetriesConfig.GetMaxDelayToRetryMs());
    requestData.CurrentDelay = requestData.CurrentDelay * AppData()->RandomProvider->Uniform(100, 120) / 100;
    return requestData.CurrentDelay;
}

std::unique_ptr<IEventHandle> TKqpPlanner::AssignTasksToNodes() {
    if (LocalComputeAdmissionFailed && TryPlaceOnRemoteNodes()) {
        return nullptr;
    }

    for (const auto& task : TasksGraph.GetTasks()) {
        if (task.Meta.ExpectedNodeId) {
            TasksPerNode[*task.Meta.ExpectedNodeId].emplace_back(task.Id);
        } else {
            UnassignedTasks.emplace_back(task.Id);
        }
    }

    if (UnassignedTasks.empty()) {
        return nullptr;
    }

    PrepareToProcess();

    auto localResources = ResourceManager_->GetLocalResources();
    Y_UNUSED(MEMORY_ESTIMATION_OVERFLOW);

    auto placingOptions = ResourceManager_->GetPlacingOptions();

    ui64 nonParallelLimit = placingOptions.MaxNonParallelTasksExecutionLimit;
    if (TasksGraph.GetMeta().MayRunTasksLocally) {
        // not applied to column shards and external sources
        nonParallelLimit = placingOptions.MaxNonParallelDataQueryTasksLimit;
    }

    bool singleNodeExecutionMakeSence = (
        ResourceEstimations.size() <= nonParallelLimit ||
        // all readers are located on the one node.
        TasksPerNode.size() == 1
    );

    if (LocalRunMemoryEst * MEMORY_ESTIMATION_OVERFLOW <= localResources.Memory &&
        ResourceEstimations.size() <= localResources.ExecutionUnits &&
        singleNodeExecutionMakeSence)
    {
        ui64 localNodeId = ExecuterId.NodeId();
        for(ui64 taskId: UnassignedTasks) {
            TasksPerNode[localNodeId].push_back(taskId);
            TasksGraph.GetTask(taskId).Meta.ExpectedNodeId = localNodeId;
        }

        return nullptr;
    }

    if (ResourcesSnapshot.empty()) {
        ResourcesSnapshot = std::move(ResourceManager_->GetClusterResources());
    }

    if (ResourcesSnapshot.empty() || (ResourcesSnapshot.size() == 1 && ResourcesSnapshot[0].GetNodeId() == ExecuterId.NodeId())) {
        // try to run without memory overflow settings
        if (LocalRunMemoryEst <= localResources.Memory &&
            ResourceEstimations.size() <= localResources.ExecutionUnits)
        {
            ui64 localNodeId = ExecuterId.NodeId();
            for(ui64 taskId: UnassignedTasks) {
                TasksPerNode[localNodeId].push_back(taskId);
                TasksGraph.GetTask(taskId).Meta.ExpectedNodeId = localNodeId;
            }

            return nullptr;
        }

        YDB_LOG_ERROR("Not enough resources to execute query locally and no information about other nodes",
            {"txId", TxId},
            {"ctx", *UserRequestContext});
        auto ev = MakeHolder<TEvKqp::TEvAbortExecution>(NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
            "Not enough resources to execute query locally and no information about other nodes (estimation: "
            + ToString(LocalRunMemoryEst) + ";" + GetEstimationsInfo() + ")");

        return std::make_unique<IEventHandle>(ExecuterId, ExecuterId, ev.Release());
    }

    std::vector<ui64> deepestTasks;
    ui64 maxLevel = 0;
    for(auto& task: TasksGraph.GetTasks()) {
        const auto& stageInfo = TasksGraph.GetStageInfo(task.StageId);
        const NKqpProto::TKqpPhyStage& stage = stageInfo.Meta.GetStage(stageInfo.Id);
        const ui64 stageLevel = stage.GetProgram().GetSettings().GetStageLevel();

        if (stageLevel > maxLevel) {
            maxLevel = stageLevel;
            deepestTasks.clear();
        }

        if (stageLevel == maxLevel) {
            deepestTasks.push_back(task.Id);
        }
    }

    const ui64 selfNodeId = ExecuterId.NodeId();
    IKqpPlannerStrategy::TFixedAssignments fixedAssignments;
    for (const auto& [nodeId, tasks] : TasksPerNode) {
        for (ui64 taskId : tasks) {
            fixedAssignments.emplace(taskId, nodeId);
        }
    }

    if (deepestTasks.size() <= placingOptions.MaxNonParallelTopStageExecutionLimit) {
        // looks like the merge / union all connection
        for (ui64 taskId : deepestTasks) {
            fixedAssignments.emplace(taskId, selfNodeId);
        }
    }
    for (ui64 taskId : UnassignedTasks) {
        if (!fixedAssignments.contains(taskId) && NeedToRunLocally(TasksGraph.GetTask(taskId))) {
            fixedAssignments.emplace(taskId, selfNodeId);
        }
    }

    auto planner = (UseMockEmptyPlanner ? CreateKqpMockEmptyPlanner() : CreateKqpGreedyPlanner());  // KqpMockEmptyPlanner is a mock planner for tests

    auto ctx = TlsActivationContext->AsActorContext();
    if (ctx.LoggerSettings() && ctx.LoggerSettings()->Satisfies(NActors::NLog::PRI_DEBUG, NKikimrServices::KQP_EXECUTER)) {
        planner->SetLogFunc([TxId = TxId, &UserRequestContext = UserRequestContext](TStringBuf msg) { YDB_LOG_DEBUG("Planner debug message",
                                                                                                          {"txId", TxId},
                                                                                                          {"ctx", *UserRequestContext},
                                                                                                          {"msg", msg}); });
    }

    LogMemoryStatistics([TxId = TxId, &UserRequestContext = UserRequestContext](TStringBuf msg) { YDB_LOG_DEBUG("Memory statistics before task planning",
                                                                                                      {"txId", TxId},
                                                                                                      {"ctx", *UserRequestContext},
                                                                                                      {"msg", msg}); });

    TString selfNodeDC;

    TVector<const NKikimrKqp::TKqpNodeResources*> allNodes;
    TVector<const NKikimrKqp::TKqpNodeResources*> executerDcNodes;
    allNodes.reserve(ResourcesSnapshot.size());

    for (const auto& snapNode: ResourcesSnapshot) {
        const TString& dc = snapNode.GetKqpProxyNodeResources().GetDataCenterId();
        if (snapNode.GetNodeId() == selfNodeId) {
            selfNodeDC = dc;
            break;
        }
    }

    for (const auto& snapNode: ResourcesSnapshot) {
        allNodes.push_back(&snapNode);
        if (selfNodeDC == snapNode.GetKqpProxyNodeResources().GetDataCenterId()) {
            executerDcNodes.push_back(&snapNode);
        }
    }

    std::optional<TVector<IKqpPlannerStrategy::TResult>> plan;

    if (!executerDcNodes.empty() && placingOptions.PreferLocalDatacenterExecution) {
        plan = planner->Plan(executerDcNodes, ResourceEstimations, fixedAssignments);
    }

    if (!plan) {
        plan = planner->Plan(allNodes, ResourceEstimations, fixedAssignments);
    }

    // Keep successful snapshot-based placement. On failure, retry with the capacity
    // we already read from the local RM, without waiting for gossip.
    if (!plan && localResources.ExecutionUnits) {
        auto retryNodes = allNodes;
        auto local = std::find_if(retryNodes.begin(), retryNodes.end(), [selfNodeId](const auto* node) {
            return node->GetNodeId() == selfNodeId;
        });
        if (local != retryNodes.end() &&
            (localResources.Memory > (*local)->GetTotalMemory() - (*local)->GetUsedMemory() ||
             localResources.ExecutionUnits > (*local)->GetAvailableComputeActors()))
        {
            // This entry is only an input to greedy; leave the cached snapshot intact.
            NKikimrKqp::TKqpNodeResources liveLocal = **local;
            liveLocal.SetTotalMemory(localResources.Memory);
            liveLocal.SetUsedMemory(0);
            liveLocal.SetAvailableComputeActors(localResources.ExecutionUnits);
            *local = &liveLocal;
            plan = planner->Plan(retryNodes, ResourceEstimations, fixedAssignments);
        }
    }

    if (!plan) {
        LogMemoryStatistics([TxId = TxId, &UserRequestContext = UserRequestContext](TStringBuf msg) {
            YDB_LOG_ERROR("Memory statistics after failed task planning",
                {"txId", TxId},
                {"ctx", *UserRequestContext},
                {"msg", msg});
        });

        auto ev = MakeHolder<TEvKqp::TEvAbortExecution>(NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
            TStringBuilder() << "Not enough resources to execute query. " << "TraceId: " << UserRequestContext->TraceId);
        return std::make_unique<IEventHandle>(ExecuterId, ExecuterId, ev.Release());
    }

    for (ui64 taskId : UnassignedTasks) {
        if (const auto* nodeId = fixedAssignments.FindPtr(taskId)) {
            TasksPerNode[*nodeId].push_back(taskId);
            TasksGraph.GetTask(taskId).Meta.ExpectedNodeId = *nodeId;
        }
    }
    for (const auto& group : *plan) {
        for (ui64 taskId : group.TaskIds) {
            TasksPerNode[group.NodeId].push_back(taskId);
            TasksGraph.GetTask(taskId).Meta.ExpectedNodeId = group.NodeId;
        }
    }

    return nullptr;
}

bool TKqpPlanner::TryPlaceOnRemoteNodes() {
    if (ResourcesSnapshot.empty()) {
        ResourcesSnapshot = ResourceManager_->GetClusterResources();
    }

    TVector<const NKikimrKqp::TKqpNodeResources*> otherNodes;
    for (const auto& node : ResourcesSnapshot) {
        if (node.GetNodeId() != ExecuterId.NodeId()) {
            otherNodes.push_back(&node);
        }
    }
    if (otherNodes.empty()) {
        return false;
    }

    // These are pure compute tasks for a covered HNSW search. On admission
    // failure, let other nodes run them without optional local preferences.
    TVector<TTaskResourceEstimation> estimates;
    const auto& tasks = TasksGraph.GetTasks();
    estimates.reserve(tasks.size());
    for (const auto& task : tasks) {
        BuildInitialTaskResources(TasksGraph, task.Id, estimates.emplace_back());
        ResourceManager_->EstimateTaskResources(estimates.back(), tasks.size());
    }
    Sort(estimates, [](const auto& l, const auto& r) { return l.TotalMemoryLimit > r.TotalMemoryLimit; });

    auto plan = CreateKqpGreedyPlanner()->Plan(otherNodes, estimates, {});
    if (!plan) {
        return false;
    }
    for (auto& group : *plan) {
        for (const auto taskId : group.TaskIds) {
            TasksGraph.GetTask(taskId).Meta.ExpectedNodeId = group.NodeId;
        }
        TasksPerNode.emplace(group.NodeId, std::move(group.TaskIds));
    }
    return true;
}

const IKqpGateway::TKqpSnapshot& TKqpPlanner::GetSnapshot() const {
    return TasksGraph.GetMeta().Snapshot;
}

void TKqpPlanner::ConfigureTaskChannels(NYql::NDqProto::TDqTask& task) const {
    if (ArrayBufferMinFillPercentage) {
        task.SetArrayBufferMinFillPercentage(*ArrayBufferMinFillPercentage);
    }
    if (BufferPageAllocSize) {
        task.SetBufferPageAllocSize(*BufferPageAllocSize);
    }

    const auto channelVersion = TasksGraph.GetMeta().DqChannelVersion;
    task.SetDqChannelVersion(channelVersion);
    // V1 result channels don't forward the packer version properly, so V1 packer in a V1 channel can break query result deserialization
    if (channelVersion >= 2u) {
        task.SetValuePackerVersion(NDqProto::VALUE_PACKER_VERSION_V1);
    }
}

NYql::NDqProto::TDqTask* TKqpPlanner::PrepareTaskForExecution(const TTask& task, NYql::NDqProto::TDqTask* sharedProgram) {
    auto* result = TasksGraph.ArenaSerializeTaskToProto(task, true, sharedProgram);
    ConfigureTaskChannels(*result);
    if (Trace) {
        Trace->AnnotateTask({task.StageId.TxId, task.StageId.StageId}, *result);
    }
    return result;
}

void TKqpPlanner::EnsureQueryQuotaManager() {
    if (!QueryQuotaManager && NScheduler::IsMemoryScheduled()) {
        // the pool limits the memory in the scheduler, not in the resource manager
        QueryQuotaManager = CreateQueryQuotaManager(MakeIntrusive<NRm::TTxState>(
            ResourceManager_, TxId, TInstant::Now(), UserRequestContext->PoolId, /* memoryPoolPercent */ 100.0, Database,
            CaFactory_->GetVerboseMemoryLimitException()),
            NScheduler::CreateSchedulableMemory(
                Query,
                UserRequestContext->DatabaseId),
            CaFactory_->EnableTaskAwareMemoryAvailability.load());
    }

    if (!QueryQuotaManager) {
        double memoryPoolPercent = 100;
        if (UserRequestContext->PoolConfig.has_value()) {
            memoryPoolPercent = UserRequestContext->PoolConfig->TotalMemoryLimitPercentPerNode;
        }

        QueryQuotaManager = CreateQueryQuotaManager(MakeIntrusive<NRm::TTxState>(
            ResourceManager_, TxId, TInstant::Now(), UserRequestContext->PoolId, memoryPoolPercent, Database,
            CaFactory_->GetVerboseMemoryLimitException()), CaFactory_->EnableTaskAwareMemoryAvailability.load());
    }
}

bool TKqpPlanner::TryReserveLocalCompute() {
    const auto light = CaFactory_->MkqlLightProgramMemoryLimit.load();
    const auto heavy = CaFactory_->MkqlHeavyProgramMemoryLimit.load();
    const auto& tasks = TasksGraph.GetTasks();
    const bool schedulerMemory = NScheduler::IsMemoryScheduled();
    const ui64 initialMemory = tasks.size() * light;
    ui64 elasticMemory = 0;
    ui64 estimatedMemory = 0;
    for (const auto& task : tasks) {
        if (schedulerMemory) {
            const auto& stage = TasksGraph.GetStageInfo(task.StageId).Meta.GetStage(task.StageId);
            elasticMemory += EstimateTaskElasticMemory(stage.GetProgram(), light, light, heavy);
        } else {
            TTaskResourceEstimation estimate;
            BuildInitialTaskResources(TasksGraph, task.Id, estimate);
            ResourceManager_->EstimateTaskResources(estimate, tasks.size());
            estimatedMemory += estimate.TotalMemoryLimit;
        }
    }
    // Legacy admission charges initial task memory to the arena without checking
    // its capacity. Apply the live memory check before bypassing normal placement.
    if (!schedulerMemory && Max(initialMemory, estimatedMemory) > ResourceManager_->GetLocalResources().Memory) {
        LocalComputeAdmissionFailed = true;
        return false;
    }
    EnsureQueryQuotaManager();
    if (!QueryQuotaManager->AllocateTasks(tasks.size(), initialMemory, elasticMemory)) {
        LocalComputeAdmissionFailed = true;
        return false;
    }

    // Reserve all local tasks together so admission is settled before any
    // snapshotless task starts, including the tasks that feed its target.
    ReservedLocalCompute = TLocalComputeLimits{light, heavy};
    for (auto& task : TasksGraph.GetTasks()) {
        task.Meta.ExpectedNodeId = ExecuterId.NodeId();
    }
    return true;
}

// optimizeProtoForLocalExecution - if we want to execute compute actor locally and don't want to serialize & then deserialize proto message
// instead we just give ptr to proto message and after that we swap/copy it
std::unique_ptr<IEventHandle> TKqpPlanner::ExecuteDataComputeTask(ui64 taskId, ui32 computeTasksSize,
    NYql::NDqProto::TDqTask* taskDesc, NScheduler::TSchedulableMemory* initialMemory)
{
    auto& task = TasksGraph.GetTask(taskId);
    if (!taskDesc) {
        taskDesc = PrepareTaskForExecution(task);
    }

    EnsureQueryQuotaManager();

    const ui64 initialMemoryLimit = ReservedLocalCompute
        ? ReservedLocalCompute->Light : CaFactory_->MkqlLightProgramMemoryLimit.load();
    const ui64 heavyMemoryLimit = ReservedLocalCompute
        ? ReservedLocalCompute->Heavy : CaFactory_->MkqlHeavyProgramMemoryLimit.load();
    const auto elasticMemory = EstimateTaskElasticMemory(*taskDesc, initialMemoryLimit, initialMemoryLimit, heavyMemoryLimit);

    // the task starts with it and returns it when its compute actor terminates
    if (!ReservedLocalCompute) {
        auto rmResult = QueryQuotaManager->AllocateTasks(1, initialMemoryLimit, elasticMemory, initialMemory);
        if (!rmResult) {
            return MakeActorStartFailureError(ExecuterId, rmResult.GetFailReason(), NYql::NDqProto::StatusIds::OVERLOADED);
        }
    }

    TActorId actorId;
    try {
        if (!ArrowQuotaManager) {
            ArrowQuotaManager = CreateArrowQuotaManager(QueryQuotaManager);
        }
        actorId = CaFactory_->CreateKqpComputeActor({
            .ExecuterId = ExecuterId,
            .TxId = TxId,
            .LockTxId = TasksGraph.GetMeta().LockTxId,
            .LockNodeId = TasksGraph.GetMeta().LockNodeId,
            .LockMode = TasksGraph.GetMeta().LockMode,
            .Task = NDq::TDqTaskSettings(taskDesc, TasksGraph.GetMeta().GetArenaIntrusivePtr()),
            .TxInfo = QueryQuotaManager->GetTx(),
            .TaskQuotaManager = CreateTaskQuotaManager(QueryQuotaManager, taskId, initialMemoryLimit),
            .ChannelQuotaManager = nullptr,
            .ArrowQuotaManager = ArrowQuotaManager,
            .ReportStatsSettings = StatsReportingSettings.LocalReportStatsSettings,
            .TraceId = NWilson::TTraceId(ExecuterSpan.GetTraceId()),
            .SerializedGUCSettings = SerializedGUCSettings,
            .NumberOfTasks = computeTasksSize,
            .OutputChunkMaxSize = OutputChunkMaxSize,
            .WithSpilling = TasksGraph.GetMeta().AllowWithSpilling,
            .StatsMode = GetDqStatsMode(StatsMode),
            .WithProgressStats = StatsReportingSettings.WithProgressStats,
            // Compute actor should not arm a timeout timer: in case of timeout it will receive
            // TEvAbortExecution from the executer (driven by gRPC client deadline / cancel ->
            // session actor -> executer). Matches the remote path in kqp_query_control_plane.cpp.
            .Deadline = TInstant(),
            .ShareMailbox = (computeTasksSize <= 1),
            .RlPath = Nothing(),
            .BlockTrackingMode = BlockTrackingMode,
            .QueryQuotaManager = QueryQuotaManager,
            .InitialMemoryLimit = initialMemoryLimit,
            .ElasticMemory = elasticMemory,
            .UserToken = UserToken,
            .Database = Database,
            .Query = Query,
            .UseBatchPool = UserRequestContext->UseBatchPool,
        });
    } catch (...) {
        const TString message = TStringBuilder() << "Failed to create compute actor for task " << taskId
            << ": " << CurrentExceptionMessage();
        YDB_LOG_ERROR("Compute actor creation failed",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"taskId", taskId},
            {"message", message});
        QueryQuotaManager->FreeTasks(1, initialMemoryLimit, elasticMemory);
        return MakeActorStartFailureError(ExecuterId, message, NYql::NDqProto::StatusIds::INTERNAL_ERROR);
    }

    Y_ABORT_UNLESS(AcknowledgeCA(taskId, actorId, nullptr));

    for (auto& output : task.Outputs) {
        for (auto channelId : output.Channels) {
            auto& channel = TasksGraph.GetChannel(channelId);
            if (!channel.DstTask) {
                ResultChannels.emplace(channelId, task.ComputeActorId);
            }
        }
    }

    THashMap<TActorId, THashSet<ui64>> updates;
    CollectTaskChannelsUpdates(task, updates);
    PropagateChannelsUpdates(updates);
    return {};
}

std::unique_ptr<IEventHandle> TKqpPlanner::PlanExecution() {
    if (auto err = AssignTasksToNodes()) {
        return err;
    }

    const auto scanTasksCount = TasksGraph.GetTasks().size() - UnassignedTasks.size();

    YDB_LOG_DEBUG("Task placement snapshot after planning",
        {"txId", TxId},
        {"ctx", *UserRequestContext},
        {"tasks", TasksGraph.GetTasks().size()},
        {"readOnly", true},
        {"scanTasksCount", scanTasksCount},
        {"tasksPerNodeCount", TasksPerNode.size()},
        {"localComputeTasks", TasksGraph.GetMeta().LocalComputeTasks},
        {"mayRunTasksLocally", TasksGraph.GetMeta().MayRunTasksLocally},
        {"snapshotTxId", GetSnapshot().TxId},
        {"snapshotStep", GetSnapshot().Step});

    PrepareCheckpoints();

    auto executeLocalTasks = [this](const TVector<ui64>& tasks) -> std::unique_ptr<IEventHandle> {
        if (ReservedLocalCompute || !Query || tasks.size() <= 1 || !NScheduler::IsMemoryScheduled()) {
            for (ui64 taskId : tasks) {
                if (auto error = ExecuteDataComputeTask(taskId, tasks.size())) {
                    return error;
                }
            }
            return nullptr;
        }

        ui64 lightLimit = 0;
        ui64 heavyLimit = 0;
        if (CaFactory_) {
            lightLimit = CaFactory_->MkqlLightProgramMemoryLimit;
            heavyLimit = CaFactory_->MkqlHeavyProgramMemoryLimit;
        }
        TVector<std::pair<ui64, NYql::NDqProto::TDqTask*>> prepared;
        prepared.reserve(tasks.size());
        ui64 totalInitialDemand = 0;
        for (ui64 taskId : tasks) {
            auto* desc = PrepareTaskForExecution(TasksGraph.GetTask(taskId));
            totalInitialDemand += lightLimit + EstimateTaskElasticMemory(*desc, lightLimit, lightLimit, heavyLimit);
            prepared.emplace_back(taskId, desc);
        }

        NScheduler::TSchedulableMemoryPtr initialMemory;
        if (totalInitialDemand > 0) {
            initialMemory = std::make_shared<NScheduler::TSchedulableMemory>(Query);
            initialMemory->IncreaseDemand(totalInitialDemand);
        }
        for (const auto& [taskId, desc] : prepared) {
            if (auto error = ExecuteDataComputeTask(taskId, tasks.size(), desc, initialMemory.get())) {
                return error;
            }
        }
        return nullptr;
    };

    if (!LocalComputeAdmissionFailed && UnassignedTasks.empty() && TasksPerNode.size() == 1
            && (AsyncIoFactory != nullptr) && TasksGraph.GetMeta().SinglePartitionOptAllowed) {
        // query affects a single key or shard, so it might be more effective
        // to execute this task locally so we can avoid useless overhead for remote task launching.
        for (auto& [shardId, tasks]: TasksPerNode) {
            if (auto error = executeLocalTasks(tasks)) {
                return error;
            }
        }

    } else {
        for (ui64 taskId : UnassignedTasks) {
            PendingComputeTasks.insert(taskId);
        }

        for (auto& [nodeId, tasks] : TasksPerNode) {
            for (ui64 taskId : tasks) {
                PendingComputeTasks.insert(taskId);
            }
        }

        if (TasksGraph.GetMeta().MayRunTasksLocally) {
            // temporary flag until common ca factory is implemented.
            auto tasksOnNodeIt = TasksPerNode.find(ExecuterId.NodeId());
            if (tasksOnNodeIt != TasksPerNode.end()) {
                if (auto error = executeLocalTasks(tasksOnNodeIt->second)) {
                    return error;
                }
            }
        }

        for(auto& [nodeId, tasks] : TasksPerNode) {
            if (TasksGraph.GetMeta().MayRunTasksLocally && ExecuterId.NodeId() == nodeId) {
                continue;
            }

            SortUnique(tasks);
            auto& request = Requests.emplace_back(std::move(tasks), CalcSendMessageFlagsForNode(nodeId), nodeId);
            request.SerializedRequest = SerializeRequest(request);
            auto ev = CheckRequestSize(TxId, UserRequestContext, nodeId, *request.SerializedRequest);
            if (ev != nullptr) {
                // Submit is skipped for all nodes. Started local actors are tracked in PendingComputeActors.
                PendingComputeTasks.clear();
                return std::make_unique<IEventHandle>(ExecuterId, ExecuterId, ev.release());
            }
        }
    }

    return nullptr;
}

void TKqpPlanner::PrepareCheckpoints() {
    const auto isStreamingQuery = UserRequestContext && UserRequestContext->IsStreamingQuery;
    const auto enableCheckpoints = isStreamingQuery && EnableCheckpoints;
    TasksGraph.BuildCheckpointingAndWatermarksMode(enableCheckpoints, EnableWatermarks);

    if (!enableCheckpoints) {
        return;
    }

    bool hasStreamingIngress = false;
    for (const auto& dqTask : TasksGraph.GetTasks()) {
        auto* taskDesc = TasksGraph.ArenaSerializeTaskToProto(dqTask, true);
        auto settings = NDq::TDqTaskSettings(taskDesc, TasksGraph.GetMeta().GetArenaIntrusivePtr());
        const bool enabledCheckpoints = NDq::GetTaskCheckpointingMode(settings) != NDqProto::CHECKPOINTING_MODE_DISABLED;
        const bool isIngress = NDq::IsIngress(settings);
        if (enabledCheckpoints && isIngress) {
            hasStreamingIngress = true;
            break;
        }
    }

    YDB_LOG_DEBUG("PrepareCheckpoints: checked streaming ingress",
        {"txId", TxId},
        {"ctx", *UserRequestContext},
        {"hasStreamingIngress", hasStreamingIngress});

    if (!hasStreamingIngress) {
        EnableCheckpoints = false;
        return;
    }

    TasksGraph.GetMeta().CreateSuspended = hasStreamingIngress;
}

TString TKqpPlanner::GetEstimationsInfo() const {
    TStringStream ss;
    ss << "ComputeTasks:" << UnassignedTasks.size() << ";NodeTasks:";
    if (auto it = TasksPerNode.find(ExecuterId.NodeId()); it != TasksPerNode.end()) {
        ss << it->second.size() << ";";
    } else {
        ss << "0;";
    }
    return ss.Str();
}

void TKqpPlanner::Unsubscribe() {
    for (ui64 nodeId: TrackingNodes) {
        TlsActivationContext->Send(NActors::IEventHandle::Create(
            TActivationContext::InterconnectProxy(nodeId), ExecuterId, NActors::NewEvent<TEvents::TEvUnsubscribe>()));
    }
}

bool TKqpPlanner::AcknowledgeCA(ui64 taskId, TActorId computeActor, const NYql::NDqProto::TEvComputeActorState* state) {
    auto& task = TasksGraph.GetTask(taskId);
    if (!task.ComputeActorId) {
        task.ComputeActorId = computeActor;
        AllComputeActors.emplace(computeActor);
        PendingComputeTasks.erase(taskId);
        auto [it, success] = PendingComputeActors.try_emplace(computeActor);
        YQL_ENSURE(success);
        if (state && state->HasStats()) {
            it->second.Set(state->GetStats());
        }

        if (PendingComputeTasks.empty() && StreamingQuery) {
            SendReadyState();
        }
        return true;
    }

    YQL_ENSURE(task.ComputeActorId == computeActor);
    auto it = PendingComputeActors.find(computeActor);
    if (!task.Meta.Completed) {
        YQL_ENSURE(it != PendingComputeActors.end());
    }

    if (it != PendingComputeActors.end() && state && state->HasStats()) {
        it->second.Set(state->GetStats());
    }

    return false;
}

bool TKqpPlanner::CompletedCA(ui64 taskId, TActorId computeActor) {
    auto& task = TasksGraph.GetTask(taskId);
    if (task.Meta.Completed) {
        YQL_ENSURE(!PendingComputeActors.contains(computeActor));
        return false;
    }

    task.Meta.Completed = true;
    auto it = PendingComputeActors.find(computeActor);
    YQL_ENSURE(it != PendingComputeActors.end());
    LastStats.emplace_back(std::move(it->second));
    PendingComputeActors.erase(it);

    YDB_LOG_INFO("Compute actor has finished",
        {"txId", TxId},
        {"ctx", *UserRequestContext},
        {"execution", computeActor});

    return true;
}

TMaybe<ui64> TKqpPlanner::GetActualNodeIdForTask(ui64 taskId) const {
    for (const auto& request : Requests) {
        for (ui64 tid : request.TaskIds) {
            if (tid == taskId) {
                return request.NodeId;
            }
        }
    }
    return Nothing();
}

void TKqpPlanner::TaskNotStarted(ui64 taskId) {
    // A start failure can include tasks whose actors already reported in.
    PendingComputeTasks.erase(taskId);
}

void TKqpPlanner::RequestNotStarted(ui64 requestId) {
    if (requestId < Requests.size()) {
        for (ui64 taskId : Requests[requestId].TaskIds) {
            TaskNotStarted(taskId);
        }
    }
}

TProgressStat::TEntry TKqpPlanner::CalculateConsumptionUpdate() {
    TProgressStat::TEntry consumption;

    for (const auto& p : PendingComputeActors) {
        const auto& t = p.second.GetLastUsage();
        consumption += t;
    }

    for (const auto& p : LastStats) {
        const auto& t = p.GetLastUsage();
        consumption += t;
    }

    return consumption;
}

void TKqpPlanner::ShiftConsumption() {
    for (auto& p : PendingComputeActors) {
        p.second.Update();
    }

    for (auto& p : LastStats) {
        p.Update();
    }
}

const THashSet<TActorId>& TKqpPlanner::GetAllComputeActors() const {
    return AllComputeActors;
}

const THashMap<TActorId, TProgressStat>& TKqpPlanner::GetPendingComputeActors() const {
    return PendingComputeActors;
}

const THashSet<ui64>& TKqpPlanner::GetPendingComputeTasks() const {
    return PendingComputeTasks;
}

void TKqpPlanner::PrepareToProcess() {
    ui32 tasksCount = UnassignedTasks.size();
    for (auto& [shardId, tasks] : TasksPerNode) {
        tasksCount += tasks.size();
    }

    ResourceEstimations.resize(tasksCount);
    LocalRunMemoryEst = 0;

    for (size_t i = 0; i < UnassignedTasks.size(); ++i) {
        BuildInitialTaskResources(TasksGraph, UnassignedTasks[i], ResourceEstimations[i]);
        ResourceManager_->EstimateTaskResources(ResourceEstimations[i], UnassignedTasks.size());
        LocalRunMemoryEst += ResourceEstimations[i].TotalMemoryLimit;
    }

    ui32 currentEst = UnassignedTasks.size();
    for(auto& [nodeId, tasks] : TasksPerNode) {
        for (ui64 taskId: tasks) {
            BuildInitialTaskResources(TasksGraph, taskId, ResourceEstimations[currentEst]);
            ResourceManager_->EstimateTaskResources(ResourceEstimations[currentEst], tasks.size());
            LocalRunMemoryEst += ResourceEstimations[currentEst].TotalMemoryLimit;
            ++currentEst;
        }
    }
    Sort(ResourceEstimations, [](const auto& l, const auto& r) { return l.TotalMemoryLimit > r.TotalMemoryLimit; });
}

ui32 TKqpPlanner::CalcSendMessageFlagsForNode(ui32 nodeId) {
    ui32 flags = IEventHandle::FlagTrackDelivery;
    if (TrackingNodes.insert(nodeId).second) {
        flags |= IEventHandle::FlagSubscribeOnSession;
    }
    return flags;
}

void TKqpPlanner::PropagateChannelsUpdates(const THashMap<TActorId, THashSet<ui64>>& updates) {
    for (auto& pair : updates) {
        auto computeActorId = pair.first;
        auto& channelIds = pair.second;

        auto channelsInfoEv = MakeHolder<NYql::NDq::TEvDqCompute::TEvChannelsInfo>();
        auto& record = channelsInfoEv->Record;

        for (auto& channelId : channelIds) {
            TasksGraph.FillChannelDesc(*record.AddUpdate(), TasksGraph.GetChannel(channelId), TasksGraph.GetMeta().ChannelTransportVersion, false);
        }

        YDB_LOG_DEBUG("Sending channels info to compute",
            {"txId", TxId},
            {"ctx", *UserRequestContext},
            {"actor", computeActorId},
            {"channels", channelIds.size()});
        TlsActivationContext->Send(std::make_unique<NActors::IEventHandle>(computeActorId, ExecuterId, channelsInfoEv.Release()));
    }
}

void TKqpPlanner::CollectTaskChannelsUpdates(const TKqpTasksGraph::TTaskType& task, THashMap<TActorId, THashSet<ui64>>& updates) {
    YQL_ENSURE(task.ComputeActorId);

    YDB_LOG_DEBUG("Collecting channel updates for compute actor",
        {"txId", TxId},
        {"ctx", *UserRequestContext},
        {"taskId", task.Id},
        {"computeActorId", task.ComputeActorId});

    auto& selfUpdates = updates[task.ComputeActorId];

    for (auto& input : task.Inputs) {
        for (auto channelId : input.Channels) {
            auto& channel = TasksGraph.GetChannel(channelId);
            YQL_ENSURE(channel.DstTask == task.Id);
            YQL_ENSURE(channel.SrcTask);

            auto& srcTask = TasksGraph.GetTask(channel.SrcTask);
            if (srcTask.ComputeActorId) {
                updates[srcTask.ComputeActorId].emplace(channelId);
                selfUpdates.emplace(channelId);
            }

            YDB_LOG_DEBUG("Collecting input channel update for compute actor",
                {"txId", TxId},
                {"ctx", *UserRequestContext},
                {"taskId", task.Id},
                {"channelId", channelId},
                {"srcTaskId", channel.SrcTask},
                {"srcComputeActorId", srcTask.ComputeActorId});
        }
    }

    for (auto& output : task.Outputs) {
        for (auto channelId : output.Channels) {
            selfUpdates.emplace(channelId);

            auto& channel = TasksGraph.GetChannel(channelId);
            YQL_ENSURE(channel.SrcTask == task.Id);

            if (channel.DstTask) {
                auto& dstTask = TasksGraph.GetTask(channel.DstTask);
                if (dstTask.ComputeActorId) {
                    // not a optimal solution
                    updates[dstTask.ComputeActorId].emplace(channelId);
                }

                YDB_LOG_DEBUG("Collecting output channel update for compute actor",
                    {"txId", TxId},
                    {"ctx", *UserRequestContext},
                    {"taskId", task.Id},
                    {"channelId", channelId},
                    {"dstTaskId", channel.DstTask},
                    {"dstComputeActorId", dstTask.ComputeActorId});
            }
        }
    }
}

void TKqpPlanner::SendReadyState() {
    if (ReadyStateSent || ShuttingDown) {
        return;
    }

    TVector<IKqpStreamingQueryController::TTaskInfo> tasks;
    for (const auto& dqTask : TasksGraph.GetTasks()) {
        if (!dqTask.ComputeActorId) {
            YDB_LOG_WARN("Skip sending TEvReadyState: task has no compute actor id (node disconnected or task not started)",
                {"txId", TxId},
                {"ctx", *UserRequestContext},
                {"taskId", dqTask.Id});
            return;
        }

        auto* taskDesc = TasksGraph.ArenaSerializeTaskToProto(dqTask, true);
        auto settings = NDq::TDqTaskSettings(taskDesc, TasksGraph.GetMeta().GetArenaIntrusivePtr());
        tasks.push_back({
            .Id = dqTask.Id,
            .IsCheckpointingEnabled = NDq::GetTaskCheckpointingMode(settings) != NDqProto::CHECKPOINTING_MODE_DISABLED,
            .IsIngress = NDq::IsIngress(settings),
            .IsEgress = NDq::IsEgress(settings),
            .HasState = NDq::HasState(settings),
            .ActorId = dqTask.ComputeActorId,
        });
    }

    YDB_LOG_INFO("All compute actors started, notifying streaming query",
        {"txId", TxId},
        {"ctx", *UserRequestContext},
        {"enableCheckpoints", EnableCheckpoints});
    StreamingQuery->OnComputeActorsStarted(std::move(tasks), EnableCheckpoints);
    ReadyStateSent = true;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
std::unique_ptr<TKqpPlanner> CreateKqpPlanner(TKqpPlanner::TArgs args) {
    return std::make_unique<TKqpPlanner>(std::move(args));
}

} // namespace NKikimr::NKqp
