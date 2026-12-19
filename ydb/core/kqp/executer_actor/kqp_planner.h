#pragma once

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/kqp_user_request_context.h>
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


namespace NKikimr::NKqp {

class TKqpPlanner {

    struct TRequestData {
        TVector<ui64> TaskIds;
        ui32 Flag;
        ui64 NodeId;
        ui32 RetryNumber = 0;
        ui32 CurrentDelay = 0;
        // Set only after the event is handed to the mailbox. A rejected request
        // stays false, so shutdown can drop its tasks without waiting for them.
        bool Submitted = false;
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
        const bool WithProgressStats;
        const TMaybe<NKikimrKqp::TRlPath>& RlPath;
        NWilson::TSpan& ExecuterSpan;
        TVector<NKikimrKqp::TKqpNodeResources> ResourcesSnapshot;
        const NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig& ExecuterRetriesConfig;
        const bool LocalComputeTasks;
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
        const bool VerboseMemoryLimitException;
        NScheduler::NHdrf::NDynamic::TQueryPtr Query;
        const TActorId& CheckpointCoordinator;
        const bool EnableWatermarks;
    };

    enum class EStartKqpTasksSendStatus {
        Sent,
        NotSent,
        TooLarge,
    };

    TKqpPlanner(TKqpPlanner::TArgs&& args);
    EStartKqpTasksSendStatus SendStartKqpTasksRequest(ui32 requestId, const TActorId& target, bool isShutdown = false);
    std::unique_ptr<IEventHandle> PlanExecution();
    std::unique_ptr<IEventHandle> AssignTasksToNodes();
    bool AcknowledgeCA(ui64 taskId, TActorId computeActor, const NYql::NDqProto::TEvComputeActorState* state);
    bool CompletedCA(ui64 taskId, TActorId computeActor);
    void TaskNotStarted(ui64 taskId);
    TProgressStat::TEntry CalculateConsumptionUpdate();
    void ShiftConsumption();
    // Returns an abort event when a request that would leave this node does not
    // fit into the interconnect limit. Requests already handed to the mailbox
    // stay tracked; the rest stay pending until ReleaseTasksNeverSent().
    std::unique_ptr<IEventHandle> Submit();
    // Drops tasks whose start request was never sent. Tasks of a sent request
    // and already started actors stay, so shutdown still waits for them.
    void ReleaseTasksNeverSent();
    // ActorUnknown means this send never reached the node service. The tasks
    // are not running, so shutdown must not wait for them unless a retry is sent.
    void NoteStartRequestUndelivered(ui64 requestId);
    const TString& GetStartRequestLimitError() const {
        return StartRequestLimitError;
    }
    ui32 GetCurrentRetryDelay(ui32 requestId);
    void Unsubscribe();

    const THashMap<TActorId, TProgressStat>& GetPendingComputeActors();
    const THashSet<ui64>& GetPendingComputeTasks();
    TMaybe<ui64> GetActualNodeIdForTask(ui64 taskId) const;

    ui32 GetnScanTasks();
    ui32 GetnComputeTasks();

    void PropagateChannelsUpdates(const THashMap<TActorId, THashSet<ui64>>& updates);
    void CollectTaskChannelsUpdates(const TKqpTasksGraph::TTaskType& task, THashMap<TActorId, THashSet<ui64>>& updates);

private:

    const IKqpGateway::TKqpSnapshot& GetSnapshot() const;
    TString ExecuteDataComputeTask(ui64 taskId, ui32 computeTasksSize);
    void PrepareToProcess();
    TString GetEstimationsInfo() const;

    std::unique_ptr<TEvKqpNode::TEvStartKqpTasksRequest> SerializeRequest(const TRequestData& requestData);
    ui32 CalcSendMessageFlagsForNode(ui32 nodeId);
    TMaybe<ui32> NextSendNodeId(const TRequestData& requestData, ui32 requestedNodeId,
        const THashSet<ui32>& trackedNodes) const;
    bool RejectRemoteOversize(ui32 nodeId, TEvKqpNode::TEvStartKqpTasksRequest& request);
    std::unique_ptr<IEventHandle> MakeInterconnectLimitAbort(ui32 nodeId, ui64 serializedSize, ui64 limit);

    void LogMemoryStatistics(const TLogFunc& logFunc);
    void PrepareCheckpoints();
    void SendReadyStateToCheckpointCoordinator();

private:
    const ui64 TxId;
    const TActorId ExecuterId;
    TVector<ui64> ComputeTasks;
    THashMap<ui64, TVector<ui64>> TasksPerNode;
    TString Database;
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TInstant Deadline;
    const Ydb::Table::QueryStatsCollection::Mode StatsMode;
    const bool WithProgressStats;
    const TMaybe<NKikimrKqp::TRlPath> RlPath;
    THashSet<ui32> TrackingNodes;
    TVector<NKikimrKqp::TKqpNodeResources> ResourcesSnapshot;
    NWilson::TSpan& ExecuterSpan;
    const NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig& ExecuterRetriesConfig;
    ui64 LocalRunMemoryEst = 0;
    TVector<TTaskResourceEstimation> ResourceEstimations;
    TVector<TRequestData> Requests;
    TKqpTasksGraph& TasksGraph;
    ui64 MkqlMemoryLimit;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;
    ui32 nComputeTasks = 0;
    ui32 nScanTasks = 0;

    THashMap<TActorId, TProgressStat> PendingComputeActors; // Running compute actors (pure and DS)
    THashSet<ui64> PendingComputeTasks; // Not started yet, waiting resources
    TString StartRequestLimitError;

    const TIntrusivePtr<TUserRequestContext>& UserRequestContext;
    const std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    const ui64 OutputChunkMaxSize;
    const TGUCSettings::TPtr GUCSettings;
    TString SerializedGUCSettings;
    std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> ResourceManager_;
    std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
    TIntrusivePtr<NRm::TTxState> TxInfo;
    TVector<TProgressStat> LastStats;
    const NKikimrConfig::TTableServiceConfig::EBlockTrackingMode BlockTrackingMode;
    const TMaybe<ui8> ArrayBufferMinFillPercentage;
    const TMaybe<size_t> BufferPageAllocSize;
    const bool VerboseMemoryLimitException;
    NScheduler::NHdrf::NDynamic::TQueryPtr Query;
    TActorId CheckpointCoordinatorId;
    const bool EnableWatermarks;
    bool CheckpointsReadyStateSent = false;
public:
    static bool UseMockEmptyPlanner;  // for tests: if true then use TKqpMockEmptyPlanner that leads to the error
    THashMap<ui32, TActorId> ResultChannels;
};

std::unique_ptr<TKqpPlanner> CreateKqpPlanner(TKqpPlanner::TArgs args);

// Result of one pass over an already built TEvStartKqpTasksRequest.
// SerializedSize is the event size interconnect will send. Task sizes are the
// protobuf cached sizes filled by that same pass.
struct TStartRequestSizeCheck {
    bool TaskLimitExceeded = false;
    bool InterconnectLimitExceeded = false;
    ui64 SerializedSize = 0;
    ui32 LargestTaskSize = 0;
    ui64 LargestTaskId = 0;
    ui32 OffendingTaskSize = 0;
    ui64 OffendingTaskId = 0;
};

// Measures request once. When enforceInterconnectLimit is false, an oversized
// aggregate is not reported: delivery to the local node does not go through
// the interconnect serializer.
TStartRequestSizeCheck CheckStartRequestSize(TEvKqpNode::TEvStartKqpTasksRequest& request,
    bool enforceInterconnectLimit, ui64 maxTaskSize, ui64 maxSerializedSize);

// Node that will receive this send. When retries are exhausted, the first
// snapshot node absent from trackedNodes is chosen. Callers that check several
// requests must insert each chosen node before selecting the next one.
TMaybe<ui32> SelectKqpStartRequestNode(ui32 retryNumber, ui32 maxRetryNumber, ui32 requestedNodeId,
    const TVector<ui32>& snapshotNodeIds, const THashSet<ui32>& trackedNodes);

// Unittests only. The production limit is NActors::EventMaxByteSize.
void SetMaxSerializedStartRequestSizeForTest(ui64 size);
ui64 GetMaxSerializedStartRequestSize();

} // namespace NKikimr::NKqp
