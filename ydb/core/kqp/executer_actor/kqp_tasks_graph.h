#pragma once

#include "shard_key_ranges.h"

#include <memory>

#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>

#include <ydb/library/yql/dq/tasks/dq_connection_builder.h>
#include <ydb/library/yql/dq/tasks/dq_tasks_graph.h>

#include <regex>

namespace NKikimrKqp {
    class TKqpFullTextSourceSettings;
    class TKqpSysViewSourceSettings;
}

namespace NKikimr::NKqp {

class TMaxTasksGraph;
struct TQueryExecutionStats;

struct TPlacementParams {
    ui64 ExecuterNodeId = 0;                     // 0 == no local-node context: skip the local-node/DC heuristics.
    ui64 LocalMemory = 0;                        // executer node free memory (RM GetLocalResources) - for the "fits locally" test.
    ui32 LocalExecutionUnits = 0;                // executer node available compute actors.
    ui64 MaxNonParallelTasksExecutionLimit = 8;  // scan/default single-node threshold.
    ui64 MaxNonParallelDataQueryTasksLimit = 1000; // data-query single-node threshold (when MayRunTasksLocally).
    ui64 MaxNonParallelTopStageExecutionLimit = 1; // pin the top stage locally if it has no more tasks than this.
    bool PreferLocalDatacenterExecution = true;
    bool MayRunTasksLocally = false;
};

struct TColumnShardHashV1Params {
    ui64 SourceShardCount = 0;
    std::shared_ptr<TVector<NScheme::TTypeInfo>> SourceTableKeyColumnTypes = nullptr;
    std::shared_ptr<TVector<ui64>> TaskIndexByHash = nullptr; // hash belongs [0; ShardCount]

    TColumnShardHashV1Params DeepCopy() const {
        TColumnShardHashV1Params copy;
        copy.SourceShardCount = SourceShardCount;

        if (SourceTableKeyColumnTypes) {
            copy.SourceTableKeyColumnTypes = std::make_shared<TVector<NScheme::TTypeInfo>>(*SourceTableKeyColumnTypes);
        } else {
            copy.SourceTableKeyColumnTypes = nullptr;
        }

        if (TaskIndexByHash) {
            copy.TaskIndexByHash = std::make_shared<TVector<ui64>>(*TaskIndexByHash);
        } else {
            copy.TaskIndexByHash = nullptr;
        }

        return copy;
    }

    TString KeyTypesToString() const {
        if (SourceTableKeyColumnTypes == nullptr) {
            return "[ NULL ]";
        }

        const auto& keyColumnTypes = *SourceTableKeyColumnTypes;
        TVector<TString> stringNames;
        stringNames.reserve(keyColumnTypes.size());
        for (const auto& keyColumnType: keyColumnTypes) {
            stringNames.push_back(NYql::NProto::TypeIds_Name(keyColumnType.GetTypeId()));
        }

        return "[" + JoinSeq(",", stringNames) + "]";
    }
};

struct TStageInfoMeta {
    const IKqpGateway::TPhysicalTxData& Tx;

    // The physical plan protobuf numbers stages within each transaction independently, while TStageId::StageId is
    // unique across the whole tasks graph. This is the StageId of the first stage of this stage's transaction, so
    // `StageId - StageIdBase` is the index of the stage in Tx.Body.
    ui64 StageIdBase = 0;

    enum ETasksType : ui8 {
        UNKNOWN_TASKS = 0,
        SOURCE_TASKS,
        SYSVIEW_TASKS,
        COMPUTE_TASKS,
        SCAN_TASKS,
    };
    ETasksType TasksType = UNKNOWN_TASKS;

    TTableId TableId;
    TString TablePath;
    ETableKind TableKind{};
    TIntrusiveConstPtr<TTableConstInfo> TableConstInfo;
    TIntrusiveConstPtr<NKikimr::NSchemeCache::TSchemeCacheNavigate::TColumnTableInfo> ColumnTableInfoPtr;
    std::optional<NKikimrKqp::TKqpTableSinkSettings> ResolvedSinkSettings; // CTAS only
    bool IsCsWriteAffinity = false;
    std::unordered_map<TString, TActorId> ControlPlaneActors;

    TVector<bool> SkipNullKeys;

    THashSet<TKeyDesc::ERowOperation> AccessCheckOperations;
    THashSet<TKeyDesc::ERowOperation> ShardOperations;
    THolder<TKeyDesc> ShardKey;
    NSchemeCache::ETableKind ShardKind = NSchemeCache::ETableKind::KindUnknown;

    // If stage has only source then it's a single-element vector, otherwise the vector corresponds to TableOps.
    std::vector<TShardIdToInfoMap> PrunedPartitions;
    // Estimated row counts per table op (indexed as PrunedPartitions), from query optimizer statistics.
    std::vector<double> EstimatedRowsPerTableOp;

    // Used for single-partitioned stage and sequential inflight optimization.
    std::optional<TShardInfoWithId> VirtualPartition;

    // This stage's share of the query-wide sampled shard concurrency budget.
    ui32 SamplingMaxInFlightShards = 0;

    struct TIndexMeta {
        TTableId TableId;
        TString TablePath;
        TIntrusiveConstPtr<TTableConstInfo> TableConstInfo;

        THolder<TKeyDesc> ShardKey;
    };

    TVector<TIndexMeta> IndexMetas;

    ////////////////////////////////////////////////////////////////////////////////////////////////

    TColumnShardHashV1Params ColumnShardHashV1Params;
    THashMap<ui32, TColumnShardHashV1Params> HashParamsByOutput;
    THashMap<ui32, NKqpProto::TKqpPhyConnection> RepartitionedInputs;
    // Map inputs routed by bucket, outside the co-located copy group. The inner map counts channels per destination node.
    THashMap<ui32, THashMap<ui64, size_t>> PartitionMappedInputs;
    struct TScanTaskSlot {
        ui64 NodeId;
        size_t Slot;
    };
    THashMap<ui64, TScanTaskSlot> ScanTaskSlotsByShard;
    std::optional<NYql::NDq::TStageId> MapAlignmentAnchor;

    TColumnShardHashV1Params& GetColumnShardHashV1Params(ui32 outputIdx) {
        if (!HashParamsByOutput.contains(outputIdx)) {
            HashParamsByOutput[outputIdx] = ColumnShardHashV1Params.DeepCopy();
        }
        return HashParamsByOutput[outputIdx];
    }

    const TColumnShardHashV1Params& GetColumnShardHashV1Params(ui32 outputIdx) const {
        if (HashParamsByOutput.contains(outputIdx)) {
            return HashParamsByOutput.at(outputIdx);
        }
        return ColumnShardHashV1Params;
    }

    /*
     * We want to propogate params for hash func through the stages. In default sutiation we do it by only ColumnShardHashV1Params.
     * But challenges appear when there is CTE in plan. So we must store mapping from the outputStageIdx to params.
     * Otherwise, we will rewrite ColumnShardHashV1Params, when we will meet the same stage again during propogation.
     */

    ////////////////////////////////////////////////////////////////////////////////////////////////

    const NKqpProto::TKqpPhyStage& GetStage(const size_t idx) const {
        const auto& txBody = Tx.Body;
        YQL_ENSURE(idx < txBody->StagesSize());
        return txBody->GetStages(idx);
    }

    // Index of the stage in Tx.Body, see StageIdBase.
    template <class TStageIdExt>
    size_t GetStageIdx(const TStageIdExt& stageId) const {
        YQL_ENSURE(stageId.StageId >= StageIdBase);
        return stageId.StageId - StageIdBase;
    }

    template <class TStageIdExt>
    const NKqpProto::TKqpPhyStage& GetStage(const TStageIdExt& stageId) const {
        return GetStage(GetStageIdx(stageId));
    }

    bool HasReads() const {
        return ShardOperations.contains(TKeyDesc::ERowOperation::Read);
    }

    bool HasWrites() const {
        return ShardOperations.contains(TKeyDesc::ERowOperation::Update) ||
            ShardOperations.contains(TKeyDesc::ERowOperation::Erase);
    }

    explicit TStageInfoMeta(const IKqpGateway::TPhysicalTxData& tx)
        : Tx(tx)
        , TableKind(ETableKind::Unknown)
    {}

    bool IsDatashard() const {
        return TableKind == ETableKind::Datashard;
    }

    bool IsSysView() const {
        if (!ShardKey) {
            return false;
        }
        YQL_ENSURE((TableKind == ETableKind::SysView) == ShardKey->IsSystemView());
        return TableKind == ETableKind::SysView;
    }

    bool IsOlap() const {
        return TableKind == ETableKind::Olap;
    }

    bool IsCsWriteAffinitySink() const {
        return IsCsWriteAffinity;
    }

    TVector<ui64> GetColumnShardIds() const {
        YQL_ENSURE(ColumnTableInfoPtr != nullptr,
            "GetColumnShardIds: ColumnTableInfoPtr is nullptr");
        const auto& sharding = ColumnTableInfoPtr->Description.GetSharding();
        TVector<ui64> shardIds;
        shardIds.reserve(sharding.ColumnShardsSize());
        for (std::size_t si = 0; si < sharding.ColumnShardsSize(); ++si) {
            shardIds.push_back(sharding.GetColumnShards(si));
        }
        return shardIds;
    }
};

// things which are common for all tasks in the graph.
struct TGraphMeta {
    bool IsScan = false; // indicates that ScanExecuter is in use.
    bool IsRestored = false;
    IKqpGateway::TKqpSnapshot Snapshot;
    TMaybe<ui64> LockTxId;
    ui64 TxId = 0;
    ui32 LockNodeId = 0;
    NKqpProto::EIsolationLevel RequestIsolationLevel;
    TMaybe<NKikimrDataEvents::ELockMode> LockMode;
    bool DisablePessimisticLocks = false;
    std::unordered_map<ui64, TActorId> ResultChannelProxies;
    TActorId ExecuterId;
    bool UseFollowers = false;
    bool AllowInconsistentReads = false;
    bool AllowWithSpilling = false;
    bool SinglePartitionOptAllowed = false;
    bool LocalComputeTasks = false;
    bool MayRunTasksLocally = false;
    TIntrusivePtr<TProtoArenaHolder> Arena;
    TString Database;
    NKikimrConfig::TTableServiceConfig::EChannelTransportVersion ChannelTransportVersion;
    TIntrusivePtr<NKikimr::NKqp::TUserRequestContext> UserRequestContext;
    bool CreateSuspended = false;
    bool CheckDuplicateRows = false;
    TMaybe<ui64> MaxBatchSize;
    bool UnknownAffectedShardCount = false; // used by Data executer
    std::map<TString, TString> SecureParams;
    bool AllowOlapDataQuery = true; // used by Data executer - always true for Scan executer
    bool StreamResult = false;
    Ydb::Table::QueryStatsCollection::Mode StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
    bool CollectAffectedRows = false;
    bool AllowCheckpoints = false;

    // TODO: stuff about shards on nodes should be private or protected.
    using TShardToNodeMap = TMap<ui64 /* shardId */, ui64 /* nodeId */>;
    bool ShardsResolved = false;
    TShardToNodeMap ShardIdToNodeId;
    TMap<ui64 /* nodeId */, TVector<ui64 /* shardId */>> ShardsOnNode;

    ui32 DqChannelVersion = 1u;

    const TIntrusivePtr<TProtoArenaHolder>& GetArenaIntrusivePtr() const {
        return Arena;
    }

    template<typename TMessage>
    TMessage* Allocate() {
        return Arena->Allocate<TMessage>();
    }

    void SetSnapshot(ui64 step, ui64 txId) {
        Snapshot = IKqpGateway::TKqpSnapshot(step, txId);
    }

    void SetLockTxId(TMaybe<ui64> lockTxId) {
        LockTxId = lockTxId;
    }

    void SetLockNodeId(ui32 lockNodeId) {
        LockNodeId = lockNodeId;
    }

    void SetLockMode(NKikimrDataEvents::ELockMode lockMode) {
        LockMode = lockMode;
    }

    void SetDisablePessimisticLocks(bool disablePessimisticLocks) {
        DisablePessimisticLocks = disablePessimisticLocks;
    }

    void SetQuerySpanId(ui64 querySpanId) {
        QuerySpanId = querySpanId;
    }

    // Set per-transaction QuerySpanId (used for deferred effects)
    void SetTxQuerySpanId(ui32 txIndex, ui64 querySpanId) {
        if (querySpanId != 0) {
            TxQuerySpanIds[txIndex] = querySpanId;
        }
    }

    // Get QuerySpanId for a specific transaction index
    // Fast path: if no per-transaction IDs are stored, return global QuerySpanId directly
    ui64 GetTxQuerySpanId(ui32 txIndex) const {
        if (TxQuerySpanIds.empty()) {
            return QuerySpanId;
        }
        auto it = TxQuerySpanIds.find(txIndex);
        if (it != TxQuerySpanIds.end()) {
            return it->second;
        }
        return QuerySpanId;  // Fall back to global QuerySpanId
    }

    ui64 GetEffectiveQuerySpanId(ui64 spanId, const TString& tablePath) const {
        if (spanId == 0 || tablePath.empty()) {
            return spanId;
        }
        for (const auto& regex : IgnoredTliTableRegexes) {
            if (std::regex_match(tablePath.begin(), tablePath.end(), regex)) {
                return 0;
            }
        }
        return spanId;
    }

    bool AddIgnoredTliTableRegex(const TString& pattern) {
        try {
            IgnoredTliTableRegexes.emplace_back(std::string(pattern));
            return true;
        } catch (const std::regex_error&) {
            // Invalid regex pattern - silently ignore it
            // The pattern will not be added to the list, so no tables will be filtered by it
            return false;
        }
    }

    ui64 QuerySpanId = 0;
    THashMap<ui32, ui64> TxQuerySpanIds;  // Per-transaction QuerySpanIds (for deferred effects)
    TVector<std::regex> IgnoredTliTableRegexes;  // Pre-compiled regexes for ignored tables
};

struct TTaskInputMeta {
    // these message are allocated using the protobuf arena.
    NKikimrTxDataShard::TKqpReadRangesSourceSettings* SourceSettings = nullptr;
    NKikimrKqp::TKqpFullTextSourceSettings* FullTextSourceSettings = nullptr;
    NKikimrKqp::TKqpSysViewSourceSettings* SysViewSourceSettings = nullptr;
    NKikimrKqp::TKqpStreamLookupSettings* StreamLookupSettings = nullptr;
    NKikimrKqp::TKqpSequencerSettings* SequencerSettings = nullptr;
    NKikimrTxDataShard::TKqpVectorResolveSettings* VectorResolveSettings = nullptr;
    NKikimrTxDataShard::TKqpVectorSearchSettings* VectorSearchSettings = nullptr;
    // Fully-qualified table path for TLI filtering (vector resolve only;
    // stream lookup reads path from its proto settings directly).
    TString TablePath;
};

struct TTaskOutputMeta {
    bool SinkUsesBufferActor = false;
    THashMap<ui64, const TKeyDesc::TPartitionInfo*> ShardPartitions;
};

struct TTaskMeta {
    std::optional<ui64> ExpectedNodeId;
    bool ScanTask = false;
    TActorId ExecuterId;

    TActorId ResultChannelActorId;
    bool Completed = false;
    THashMap<TString, TString> TaskParams; // Params for sources/sinks
    TVector<TString> ReadRanges;           // Partitioning for sources
    THashMap<TString, TString> SecureParams;

    struct TColumn {
        ui32 Id = 0;
        NScheme::TTypeInfo Type;
        TString TypeMod;
        TString Name;
        bool NotNull;
        bool IsPrimary = false;
    };

    struct TShardInfo {
        TShardKeyRanges Ranges;
        TVector<TColumn> Columns;
        ui64 ShardId = 0;
    };

    struct TKqpOlapProgram {
        TString Program; // For OLAP scans with process pushdown
        std::set<TString> ParameterNames;
    };

    struct TReadInfo: public NYql::TSortingOperator<NYql::ERequestSorting::NONE> {
    public:
        enum class EReadType {
            Rows,
            Blocks
        };
        ui64 ItemsLimit = 0;
        bool RequireSortedRead = false;
        EReadType ReadType = EReadType::Rows;
        TKqpOlapProgram OlapProgram;
        TVector<NScheme::TTypeInfo> ResultColumnsTypes;
        std::vector<std::string> GroupByColumnNames;
    };

    TReadInfo ReadInfo;
    TMaybe<TVector<TShardInfo>> Reads; // if not set -> no reads
    TMaybe<TVector<TShardInfo>> Writes; // if not set -> no writes

    TString ToString(const TVector<NScheme::TTypeInfo>& keyTypes, const NScheme::TTypeRegistry& typeRegistry) const;

    YDB_OPT(bool, EnableShardsSequentialScan);
};

using TStageInfo = NYql::NDq::TStageInfo<TStageInfoMeta>;
using TTaskOutput = NYql::NDq::TTaskOutput<TTaskOutputMeta>;
using TTaskOutputType = NYql::NDq::TTaskOutputType;
using TTaskInput = NYql::NDq::TTaskInput<TTaskInputMeta>;
using TTask = NYql::NDq::TTask<TStageInfoMeta, TTaskMeta, TTaskInputMeta, TTaskOutputMeta>;

class TKqpTasksGraph : public NYql::NDq::TDqTasksGraph<TGraphMeta, TStageInfoMeta, TTaskMeta, TTaskInputMeta, TTaskOutputMeta> {
public:
    TKqpTasksGraph(
        const TString& database,
        const TVector<IKqpGateway::TPhysicalTxData>& transactions,
        const NKikimr::NKqp::TTxAllocatorState::TPtr& txAlloc,
        const NKikimrConfig::TTableServiceConfig::TResourceManager& resourceManagerConfig,
        const NKikimrConfig::TTableServiceConfig::TAggregationConfig& aggregationSettings,
        const TKqpRequestCounters::TPtr& counters,
        TActorId bufferActorId,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken,
        bool useKqpTasksGraphV2,
        bool enableRemoteColumnShardReadsForMap = true
    );
    ~TKqpTasksGraph();

    void ResolveShards(TGraphMeta::TShardToNodeMap&& shardsToNodes);

    size_t BuildAllTasks(std::optional<TLlvmSettings> llvmSettings, const TVector<NKikimrKqp::TKqpNodeResources>& resourcesSnapshot, TQueryExecutionStats* stats, const TPlacementParams& placementParams = {});
    void BuildLiteralTasks();
    NKikimrTxDataShard::TKqpVectorSearchSettings* CreateVectorSearchSettings(
        const TStageInfo& stageInfo, const NKqpProto::TKqpPhyCnVectorSearch& vectorSearch);


    NYql::NDqProto::TDqTask* ArenaSerializeTaskToProto(const TTask& task, bool serializeAsyncIoSettings,
        NYql::NDqProto::TDqTask* sharedProgram = nullptr);
    void PersistTasksGraphInfo(NKikimrKqp::TQueryPhysicalGraph& result) const;
    void RestoreTasksGraphInfo(const TVector<NKikimrKqp::TKqpNodeResources>& resourcesSnapshot, const NKikimrKqp::TQueryPhysicalGraph& graphInfo);

    // TODO: public used by TKqpPlanner - why?
    void FillChannelDesc(NYql::NDqProto::TChannel& channelDesc, const NYql::NDq::TChannel& channel,
        NKikimrConfig::TTableServiceConfig::EChannelTransportVersion channelTransportVersion, bool enableSpilling) const;

    TVector<TString> GetStageIntrospection(const NYql::NDq::TStageId& stageId) const;
    TString DumpToString() const;

    // The physical plan protobuf numbers stages within each transaction independently, while TStageId::StageId is
    // unique across the whole graph (see TStageInfoMeta::StageIdBase). Converts a transaction-local stage index
    // (NKqpProto::TKqpPhyConnection::StageIndex and the like) into the graph-wide stage id.
    NYql::NDq::TStageId MakeStageId(ui64 txIdx, ui64 stageIdx) const {
        return NYql::NDq::TStageId(txIdx, StageIdBases.at(txIdx) + stageIdx);
    }

    // StageId of the first stage of each transaction, indexed by transaction index.
    const TVector<ui64>& GetStageIdBases() const {
        return StageIdBases;
    }

    void FillExternalSourceSecureParams(THashMap<TString, TString>& secureParams, const NKqpProto::TKqpPhyStage& stage) const;

private:
    void FillStages();
    void AllocateSamplingShardBudget();

    // Groups the stage's already-placed tasks (stageInfo.Tasks) by their Meta.ExpectedNodeId. Used by Build* methods
    // that fill tasks per node. Every task must already have ExpectedNodeId set (done by the placement pipeline).
    THashMap<ui64, TVector<ui64>> GroupStageTasksByNode(const TStageInfo& stageInfo) const;

    void CountScanTasksFromSource(TStageInfo& stageInfo, bool limitTasksPerNode);
    void CountFullTextScanTasksFromSource(TStageInfo& stageInfo);
    void CountSysViewTasksFromSource(TStageInfo& stageInfo);
    void CountReadTasksFromSource(TStageInfo& stageInfo, size_t resourceSnapshotSize, ui32 scheduledTaskCount);
    void CountSysViewScanTasks(TStageInfo& stageInfo);
    void CountComputeTasks(TStageInfo& stageInfo, ui32 nodesCount);
    void CountScanTasksFromShards(TStageInfo& stageInfo, bool enableShuffleElimination);

    TMaybe<size_t> BuildScanTasksFromSource(TStageInfo& stageInfo, TQueryExecutionStats* stats);
    void BuildFullTextScanTasksFromSource(TStageInfo& stageInfo, TQueryExecutionStats* stats);
    void BuildSysViewTasksFromSource(TStageInfo& stageInfo);
    void BuildReadTasksFromSource(TStageInfo& stageInfo, const TVector<NKikimrKqp::TKqpNodeResources>& resourceSnapshot);
    void BuildSysViewScanTasks(TStageInfo& stageInfo);
    void BuildComputeTasks(TStageInfo& stageInfo);
    void BuildScanTasksFromShards(TStageInfo& stageInfo, bool enableShuffleElimination, TQueryExecutionStats* stats);

    void RestoreReadTasksFromSource(TStageInfo& stageInfo, const TVector<NKikimrKqp::TKqpNodeResources>& resourceSnapshot);

    void FillScanTaskLockTxId(NKikimrTxDataShard::TKqpReadRangesSourceSettings& settings);

    void BuildKqpStageChannels(TStageInfo& stageInfo, ui64 txId, bool enableSpilling, bool enableShuffleElimination);
    bool IsCrossShardChannel(const NYql::NDq::TChannel& channel) const;

    void BuildTransformChannels(const NYql::NDq::TTransform& transform, const TTaskInputMeta& meta, const TString& name,
        const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildSequencerChannels(const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex,
        const NKqpProto::TKqpPhyCnSequencer& sequencer, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildChannelBetweenTasks(const TStageInfo& stageInfo, const TStageInfo& inputStageInfo, ui64 originTaskId,
        ui64 targetTaskId, ui32 inputIndex, ui32 outputIndex, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc,
        TStringBuf logType = "ParallelUnionAll/Map");
    void BuildPartitionMapChannels(const TStageInfo& stageInfo, ui32 inputIndex, const TStageInfo& inputStageInfo,
        ui32 outputIndex, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildParallelUnionAllChannels(const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc, ui64& nextOriginTaskId);
    void BuildStreamLookupChannels(const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex,
        const NKqpProto::TKqpPhyCnStreamLookup& streamLookup, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildVectorResolveChannels(const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex,
        const NKqpProto::TKqpPhyCnVectorResolve& vectorResolve, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildVectorSearchChannels(const TStageInfo& stageInfo, ui32 inputIndex,
        const TStageInfo& inputStageInfo, ui32 outputIndex,
        const NKqpProto::TKqpPhyCnVectorSearch& vectorSearch, bool enableSpilling, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildDqSourceStreamLookupChannels(const TStageInfo& stageInfo, ui32 inputIndex, const TStageInfo& inputStageInfo,
        ui32 outputIndex, const NKqpProto::TKqpPhyCnDqSourceStreamLookup& dqSourceStreamLookup, const NYql::NDq::TChannelLogFunc& logFunc);
    void BuildResultChannels(const TKqpPhyTxHolder::TConstPtr& tx, ui64 txIdx);

    void FillOutputDesc(NYql::NDqProto::TTaskOutput& outputDesc, const TTaskOutput& output, ui32 outputIdx,
        bool enableSpilling, const TStageInfo& stageInfo) const;
    void FillInputDesc(NYql::NDqProto::TTaskInput& inputDesc, const TTaskInput& input,
        bool serializeAsyncIoSettings, bool& enableMetering) const;

    void SerializeTaskToProto(const TTask& task, NYql::NDqProto::TDqTask* result, bool serializeAsyncIoSettings,
        NYql::NDqProto::TDqTask* sharedProgram = nullptr) const;

    std::pair<ui32, TKqpTasksGraph::TTaskType::ECreateReason> GetMaxTasksAggregation(const TStageInfo& stageInfo, ui32 previousTasksCount, ui32 nodesCount);
    std::pair<ui32, TKqpTasksGraph::TTaskType::ECreateReason> GetScanTasksPerNode(const TStageInfo& stageInfo, bool isOlapScan, ui64 nodeId, bool enableShuffleElimination = false) const;

    void FillSecureParamsFromStage(THashMap<TString, TString>& secureParams, const NKqpProto::TKqpPhyStage& stage) const;

    bool StageNeedsLocalPlacement(const NKqpProto::TKqpPhyStage& stage, const TStageInfo& stageInfo) const;

    void BuildExternalSinks(const NKqpProto::TKqpSink& sink, TKqpTasksGraph::TTaskType& task) const;
    void BuildInternalSinks(const NKqpProto::TKqpSink& sink, const TStageInfo& stageInfo, const std::vector<std::pair<ui64, i64>>& internalSinksOrder, TKqpTasksGraph::TTaskType& task) const;
    void BuildInternalOutputTransform(const NKqpProto::TKqpOutputTransform& transform, const TStageInfo& stageInfo, const std::vector<std::pair<ui64, i64>>& internalSinksOrder, TKqpTasksGraph::TTaskType& task) const;
    void BuildSinks(const NKqpProto::TKqpPhyStage& stage, const TStageInfo& stageInfo, TKqpTasksGraph::TTaskType& task) const;
    void FillKqpTableSinkSettings(NKikimrKqp::TKqpTableSinkSettings& settings, const std::vector<std::pair<ui64, i64>>& internalSinksOrder, const TKqpTasksGraph::TTaskType& task) const;

    std::vector<std::pair<ui64, i64>> BuildInternalSinksPriorityOrder() const;
    TString ReplaceStructuredTokenReferences(const TString& token) const;

private:
    const TVector<IKqpGateway::TPhysicalTxData>& Transactions;
    TVector<ui64> StageIdBases; // filled by FillStages()
    NKikimr::NKqp::TTxAllocatorState::TPtr TxAlloc;
    const NKikimrConfig::TTableServiceConfig::TAggregationConfig AggregationSettings;
    TKqpRequestCounters::TPtr Counters;
    TActorId BufferActorId; // TODO: not sure if it belongs here
    const TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    std::unique_ptr<TMaxTasksGraph> MaxTasksGraph;
    const bool UseKqpTasksGraphV2;
};

} // namespace NKikimr::NKqp
