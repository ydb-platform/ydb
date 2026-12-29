/*
 * Test framework for TKqpTasksGraph::BuildAllTasks().
 *
 * Each test uses Y_UNIT_TEST_F with TKqpTasksGraphBuildFixture<N> (N = user-pool
 * thread count) and calls Execute() / BuildTasks() directly on the fixture.
 *
 * Initialization sequence inside TBuildTasksActor mirrors the real executer:
 *
 *  1. Compile the KQL query through the real KQP compile service
 *     → TPreparedQueryHolder (physical plan + TableConstInfoById).
 *
 *  2. Construct TKqpTasksGraph inside an actor context (required: the
 *     constructor calls LOG macros that dereference TlsActivationContext).
 *     FillStages() populates stageInfo.Meta for every stage.
 *
 *  3. Run TKqpTableResolver (real actor) against the running scheme cache
 *     → stageInfo.Meta.ShardKey: all shard IDs + key ranges for the table.
 *     No data needed — these are schema-level boundaries stored in SchemeShard.
 *
 *  4. Call TPartitionPruner::Prune() for each stage, mirroring
 *     kqp_executer_impl.h::HandleResolve():
 *       • kReadRangesSource  → Prune(source, stageInfo)
 *       • IsScan || IsOlap() → Prune(op, stageInfo) per TableOp
 *     Result: PrunedPartitions holds only shards overlapping the query range.
 *     (For UNIFORM_PARTITIONS=4, Uint64: boundaries ≈ UINT64_MAX/4 each.
 *      Key 42 → shard 0; SELECT * → all 4 shards.)
 *
 *  5. Build ShardToNode mapping.
 *     cfg.ShardToNode given → use verbatim.
 *     Otherwise: distribute shard IDs round-robin over cfg.NodeCount nodes
 *     (IDs 1..NodeCount).  MinPartitionsCount is auto-set to UNIFORM_PARTITIONS
 *     at table-creation time, so empty shards are never auto-merged.
 *
 *  6. TasksGraph.ResolveShards() → populates ShardIdToNodeId / ShardsOnNode.
 *
 *  7. BuildAllTasks() → task counts collected into TTaskDistribution.
 */

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/time_provider/time_provider.h>
#include <library/cpp/random_provider/random_provider.h>

#include <util/string/join.h>

#include <algorithm>

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/common/simple/query_id.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/settings.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/executer_actor/kqp_partition_helper.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/executer_actor/kqp_table_resolver.h>
#include <ydb/core/kqp/executer_actor/kqp_tasks_graph.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/lib/ydb_cli/common/format.h>
#include <yql/essentials/core/pg_settings/guc_settings.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr::NKqp {

using namespace NYql::NDq;

struct TTaskDistribution {
    THashMap<TStageId, ui32> TasksPerStage;
    THashMap<TStageId, THashMap<ui64 /* nodeId */, ui32>> TasksPerStageNode;
    ui32 UnplacedTasks = 0;

    // One entry per channel of a COPY-kind connection (Map/StreamLookup/Sequencer/VectorResolve) whose src and dst
    // tasks ended up on different nodes (or without a node at all). Should always be empty - these connection types
    // pair same-index tasks positionally, without checking node equality themselves (see BuildMapChannels /
    // BuildTransformChannels), relying entirely on the placement stage keeping copy-group columns co-located.
    TVector<TString> CrossNodeCopyChannels;
    ui32 CrossNodePartitionMapChannels = 0;
    ui32 RemoteTabletReads = 0;

    // ColumnShardHashV1 shuffle-elimination mapping check (see CheckShuffleEliminationHashMapping): one entry per
    // hash bucket routed to a task that does not read the matching shard. Should always be empty.
    TVector<TString> ShuffleEliminationHashErrors;

    // How many scan stages actually saved a ColumnShardHashV1 mapping - guards the check above from passing vacuously
    // on a query the optimizer decided not to shuffle-eliminate.
    ui32 ShuffleEliminationMappings = 0;

    // Of those, how many were checked in a configuration where the two node orderings involved actually differ (see
    // CheckShuffleEliminationHashMapping). When they coincide the check holds trivially and proves nothing, so a
    // test that means to cover the mapping must require this to be non-zero.
    ui32 ShuffleEliminationOrderSensitiveMappings = 0;

    // StageId of the first stage of each transaction, see TKqpTasksGraph::GetStageIdBases(). The tests address a
    // stage by its transaction-local index, while the graph keys stages by a graph-wide unique StageId.
    TVector<ui64> StageIdBases;

    THashMap<TStageId, TVector<NKikimrTxDataShard::TKqpReadRangesSourceSettings>> ReadRangesSources;

    // Stages with at least one HashShuffle input (their task count is chosen by GetMaxTasksAggregation) -> total
    // number of tasks of the stages feeding them through HashShuffle.
    THashMap<TStageId, ui32> HashShuffleInputTasks;
    THashMap<TStageId, THashMap<ui32, EHashShuffleFuncType>> OutputHashKinds;

    TStageId Key(ui32 txIdx, ui32 stageIdx) const {
        return TStageId(txIdx, StageIdBases.at(txIdx) + stageIdx);
    }

    ui32 Count(ui32 txIdx = 0, ui32 stageIdx = 0) const {
        auto it = TasksPerStage.find(Key(txIdx, stageIdx));
        return it != TasksPerStage.end() ? it->second : 0;
    }

    // Number of distinct nodes the stage's tasks landed on.
    ui32 NodesUsed(ui32 txIdx = 0, ui32 stageIdx = 0) const {
        auto it = TasksPerStageNode.find(Key(txIdx, stageIdx));
        return it != TasksPerStageNode.end() ? static_cast<ui32>(it->second.size()) : 0;
    }

    // Tasks of the stage placed on a given node.
    ui32 OnNode(ui64 nodeId, ui32 txIdx = 0, ui32 stageIdx = 0) const {
        auto it = TasksPerStageNode.find(Key(txIdx, stageIdx));
        if (it == TasksPerStageNode.end()) {
            return 0;
        }
        auto jt = it->second.find(nodeId);
        return jt != it->second.end() ? jt->second : 0;
    }

    // Total tasks per node across all stages.
    THashMap<ui64, ui32> TasksPerNode() const {
        THashMap<ui64, ui32> result;
        for (const auto& [_, perNode] : TasksPerStageNode) {
            for (const auto& [nodeId, cnt] : perNode) {
                result[nodeId] += cnt;
            }
        }
        return result;
    }

    // Node histogram of the stage: tasks-on-a-node -> number of nodes that host exactly that many tasks.
    // Node-count agnostic, so it stays compact and stable regardless of how many cluster nodes there are.
    THashMap<ui32, ui32> NodeHistogram(ui32 txIdx = 0, ui32 stageIdx = 0) const {
        THashMap<ui32, ui32> histogram;
        auto it = TasksPerStageNode.find(Key(txIdx, stageIdx));
        if (it != TasksPerStageNode.end()) {
            for (const auto& [_, tasks] : it->second) {
                histogram[tasks]++;
            }
        }
        return histogram;
    }

    ui32 Total() const {
        ui32 total = 0;
        for (const auto& [_, cnt] : TasksPerStage) {
            total += cnt;
        }
        return total;
    }
};

struct TBuildConfig {
    // Number of simulated cluster nodes.  Shards are distributed round-robin
    // across node IDs 1..NodeCount.  Ignored when ShardToNode is non-empty.
    ui32 NodeCount = 1;

    // Sampled sources are always collected; optionally inspect ordinary read-range sources too.
    bool CollectReadRangesSources = false;

    // Available memory per node (bytes), stored in TKqpNodeResources for
    // TKqpPlanner.  Does NOT affect BuildAllTasks() task counts.
    ui64 MemoryBytesPerNode = 8ULL << 30;

    // Explicit shard to node override.  When provided NodeCount is ignored.
    // Shard IDs are only known after table resolution, so prefer NodeCount
    // for simple scenarios.
    TGraphMeta::TShardToNodeMap ShardToNode;
    THashMap<TString, ui64> ColumnTableNodes;

    // Activates ScanExecuter mode (IsScan=true in graph meta).
    bool IsScan = false;

    ui64 NodeTotalMemoryBytes = 0;
    ui32 NodeComputeActors = 0;

    // Nodes in the resource snapshot that own no shards, like the compute-only nodes of a database. Get IDs right
    // after the shard-owning ones.
    ui32 ExtraNodeCount = 0;

    // Emit the resource snapshot in descending node-id order instead of ascending.
    //
    // The snapshot order becomes TMaxTasksGraph::NodeIdByIdx (AddNodes), which is the order PlaceTasks() lays tasks
    // into stageInfo.Tasks. By default this test builds the snapshot by walking ShardToNode - a TMap - so nodes come
    // out ascending, which happens to coincide with the THashMap<nodeId> traversal order used inside
    // BuildScanTasksFromShards, and any dependency on the difference between the two orders stays invisible. In
    // production the RM board delivers the snapshot in arbitrary order, so reversing it here is a legitimate
    // scenario - and the only way to make that difference observable.
    bool ReverseSnapshotNodeOrder = false;

    // Simulate an executer distinct from the node that owns a pruned shard.
    TPlacementParams Placement = {};
    bool UseKqpTasksGraphV2 = true;
    bool EnableRemoteColumnShardReadsForMap = NKikimrConfig::TTableServiceConfig{}.GetEnableRemoteColumnShardReadsForMap();
    ui32 MaxChannelsPerNode = 9000;
    ui32 AggregationComputeThreads = 0;
    ui32 ColumnScanThreadsPerNode = 0;
    TString ExpectedPlanningError;
};

namespace {

// Minimal IKqpResourceManager for driving TKqpPlanner placement in unit tests. Only the methods on the
// AssignTasksToNodes() path return meaningful values; everything else aborts if ever reached. GetLocalResources()
// returns zero so the planner always takes the cluster (greedy) placement path instead of collapsing to local.
class TStubResourceManager : public NRm::IKqpResourceManager {
public:
    const TIntrusivePtr<TKqpCounters>& GetCounters() const override {
        return Counters_;
    }

    NRm::TMemoryResourceCookies GetMemoryResourceCookies(const TString&, const TString&, double) override {
        return {};
    }

    NRm::TKqpRMAllocateResult AllocateResources(NRm::TTxState&, ui64, const NRm::TKqpResourcesRequest&) override {
        Y_ABORT("TStubResourceManager::AllocateResources is not used in tests");
    }

    NRm::TPlannerPlacingOptions GetPlacingOptions() override {
        return {};
    }

    TTaskResourceEstimation EstimateTaskResources(const NYql::NDqProto::TDqTask&, const ui32) override {
        Y_ABORT("TStubResourceManager::EstimateTaskResources(TDqTask) is not used in tests");
    }

    void EstimateTaskResources(TTaskResourceEstimation&, const ui32) override {
        // Leave TotalMemoryLimit as computed by BuildInitialTaskResources() - it is enough to drive the greedy planner.
    }

    void FreeResources(NRm::TTxState&, ui64, const NRm::TKqpResourcesRequest&) override {}
    void FinishTx(NRm::TTxState&) override {}
    void RequestClusterResourcesInfo(NRm::TOnResourcesSnapshotCallback&&) override {}

    TVector<NKikimrKqp::TKqpNodeResources> GetClusterResources() const override {
        return {};
    }

    NRm::TKqpLocalNodeResources GetLocalResources() const override {
        return {}; // zero: force the planner onto the cluster (greedy) path, never "run locally".
    }

    bool GetInitialBoardSyncDone() const override {
        return true;
    }

    TVector<ui32> GetInitialBoardNodeIds() const override {
        return {};
    }

    std::shared_ptr<NMiniKQL::TComputationPatternLRUCache> GetPatternCache() override {
        return nullptr;
    }

private:
    TIntrusivePtr<TKqpCounters> Counters_;
};

constexpr ui32 EvBuildTasksDone = EventSpaceBegin(NActors::TEvents::ES_USERSPACE) + 512;

struct TEvBuildTasksDone : NActors::TEventLocal<TEvBuildTasksDone, EvBuildTasksDone> {
    TString ErrorMessage;
    TTaskDistribution Result;
};

class TBuildTasksActor : public NActors::TActorBootstrapped<TBuildTasksActor> {
public:
    TBuildTasksActor(
        NActors::TActorId owner,
        std::shared_ptr<const TPreparedQueryHolder> plan,
        TBuildConfig cfg)
        : Owner(owner)
        , Plan(std::move(plan))
        , Config(std::move(cfg))
    {}

    void Bootstrap(const NActors::TActorContext& ctx) {
        TxAlloc = std::make_shared<TTxAllocatorState>(
            NKikimr::AppData()->FunctionRegistry,
            CreateDefaultTimeProvider(),
            CreateDefaultRandomProvider());

        for (const auto& tx : Plan->GetTransactions()) {
            auto params = std::make_shared<TQueryData>(TxAlloc);
            Transactions.emplace_back(tx, std::move(params));
        }

        NKikimrConfig::TTableServiceConfig::TResourceManager resources;
        resources.SetMaxChannelCountPerNode(Config.MaxChannelsPerNode);
        NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
        if (Config.AggregationComputeThreads) {
            aggregation.SetAggregationComputeThreads(Config.AggregationComputeThreads);
        }
        if (Config.ColumnScanThreadsPerNode) {
            aggregation.SetCSScanThreadsPerNode(Config.ColumnScanThreadsPerNode);
        }
        Graph = std::make_unique<TKqpTasksGraph>(
            "/Root", Transactions, TxAlloc,
            resources, aggregation,
            MakeIntrusive<TKqpRequestCounters>(),
            NActors::TActorId{}, nullptr, Config.UseKqpTasksGraphV2, Config.EnableRemoteColumnShardReadsForMap);

        Graph->GetMeta().IsScan             = Config.IsScan;
        Graph->GetMeta().AllowOlapDataQuery = true;
        if (Config.Placement.ExecuterNodeId) {
            Graph->GetMeta().ExecuterId = NActors::TActorId(Config.Placement.ExecuterNodeId, 0, 1, 0);
        }
        Graph->GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>(
            "test-build-tasks", "/Root", "test-session");

        ctx.Register(CreateKqpTableResolver(ctx.SelfID, 1, nullptr, *Graph, false));
        Become(&TBuildTasksActor::WaitingForResolve);
    }

    void HandleResolveStatus(TEvKqpExecuter::TEvTableResolveStatus::TPtr& ev, const NActors::TActorContext& ctx) {
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return ReplyError(ctx, TStringBuilder() << "Table resolver: " << ev->Get()->Issues.ToString());
        }

        // Mirrors kqp_executer_impl.h::HandleResolve() partition pruning.
        TPartitionPruner pruner(TxAlloc->HolderFactory, TxAlloc->TypeEnv);
        TSet<ui64> allShardIds;

        for (auto& [_, stageInfo] : Graph->GetStagesInfo()) {
            if (stageInfo.Meta.IsSysView()) {
                continue;
            }

            const auto& stage = stageInfo.Meta.GetStage(stageInfo.Id);
            if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                bool isFullScan = false;
                const auto& source = stage.GetSources(0).GetReadRangesSource();
                stageInfo.Meta.PrunedPartitions.emplace_back(pruner.Prune(source, stageInfo, isFullScan));
                const auto& partitions = stageInfo.Meta.PrunedPartitions.back();
                if (!partitions.empty() && (stage.GetIsSinglePartition()
                    || source.GetSequentialInFlightShards() > 0 && partitions.size() > source.GetSequentialInFlightShards()))
                {
                    auto [startShard, shardInfo] = pruner.MakeVirtualTablePartition(source, stageInfo);
                    stageInfo.Meta.VirtualPartition.emplace(startShard, std::move(shardInfo));
                }
            } else if (Graph->GetMeta().IsScan || stageInfo.Meta.IsOlap()) {
                for (const auto& op : stage.GetTableOps()) {
                    bool isFullScan = false;
                    stageInfo.Meta.PrunedPartitions.emplace_back(pruner.Prune(op, stageInfo, isFullScan));
                }
            }

            for (const auto& partMap : stageInfo.Meta.PrunedPartitions) {
                for (const auto& [shardId, _] : partMap) {
                    allShardIds.insert(shardId);
                }
            }
        }

        TGraphMeta::TShardToNodeMap shardToNode;
        if (!Config.ShardToNode.empty()) {
            shardToNode = Config.ShardToNode;
        } else {
            ui32 idx = 0;
            for (ui64 id : allShardIds) {
                shardToNode[id] = (idx++ % Config.NodeCount) + 1;
            }
        }
        for (const auto& [_, stageInfo] : Graph->GetStagesInfo()) {
            if (stageInfo.Meta.ColumnTableInfoPtr) {
                if (const auto* node = Config.ColumnTableNodes.FindPtr(stageInfo.Meta.TablePath)) {
                    for (const auto& [shard, _] : stageInfo.Meta.PrunedPartitions.at(0)) {
                        shardToNode.at(shard) = *node;
                    }
                }
            }
        }

        Graph->ResolveShards(TGraphMeta::TShardToNodeMap{shardToNode});

        // One snapshot entry per distinct node.  Memory is for TKqpPlanner;
        // GetUsableThreads() reads the actor-system pool, not the snapshot.
        TVector<NKikimrKqp::TKqpNodeResources> snapshot;
        {
            TVector<ui64> nodeIds;
            THashSet<ui64> seen;
            for (const auto& [_, nodeId] : shardToNode) {
                if (seen.insert(nodeId).second) {
                    nodeIds.push_back(nodeId);
                }
            }
            const ui64 maxNodeId = nodeIds.empty() ? 0 : *std::max_element(nodeIds.begin(), nodeIds.end());
            for (ui32 i = 1; i <= Config.ExtraNodeCount; ++i) {
                nodeIds.push_back(maxNodeId + i);
            }
            for (const ui64 nodeId : nodeIds) {
                auto& res = snapshot.emplace_back();
                res.SetNodeId(nodeId);
                if (Config.MemoryBytesPerNode > 0) {
                    auto* mem = res.AddMemory();
                    mem->SetPool(0);
                    mem->SetAvailable(Config.MemoryBytesPerNode);
                }
                if (Config.NodeTotalMemoryBytes > 0) {
                    res.SetTotalMemory(Config.NodeTotalMemoryBytes);
                }
                if (Config.NodeComputeActors > 0) {
                    res.SetAvailableComputeActors(Config.NodeComputeActors);
                }
            }
        }

        if (Config.ReverseSnapshotNodeOrder) {
            std::reverse(snapshot.begin(), snapshot.end());
        }

        try {
            Graph->BuildAllTasks({}, snapshot, nullptr, Config.Placement);
        } catch (const yexception& e) {
            return ReplyError(ctx, e.what());
        }

        // Mirror the executer's placement phase. On revisions where BuildAllTasks() does not assign nodes itself,
        // TKqpPlanner stamps Meta.ExpectedNodeId here; on revisions where BuildAllTasks() already placed every task
        // this is a no-op (UnassignedTasks stays empty, so AssignTasksToNodes() returns immediately). Either way the
        // per-node distribution below is read uniformly from Meta.ExpectedNodeId.
        RunPlannerPlacement(snapshot);

        YDB_LOG_DEBUG("Tasks graph after BuildAllTasks",
            {"tasksGraphDump", Graph->DumpToString()});

        auto reply = THolder(NActors::NewEvent<TEvBuildTasksDone>());
        reply->Result.StageIdBases = Graph->GetStageIdBases();
        for (const auto& [stageId, stageInfo] : Graph->GetStagesInfo()) {
            reply->Result.TasksPerStage[stageId] = static_cast<ui32>(stageInfo.Tasks.size());
            for (const auto& input : stageInfo.Meta.GetStage(stageId).GetInputs()) {
                if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kHashShuffle) {
                    const auto inputStageId = Graph->MakeStageId(stageId.TxId, input.GetStageIndex());
                    reply->Result.HashShuffleInputTasks[stageId] += static_cast<ui32>(Graph->GetStageInfo(inputStageId).Tasks.size());
                }
            }
            for (ui64 taskId : stageInfo.Tasks) {
                const auto& task = Graph->GetTask(taskId);
                for (ui32 output = 0; output < task.Outputs.size(); ++output) {
                    if (const auto kind = task.Outputs[output].HashKind) {
                        reply->Result.OutputHashKinds[stageId].emplace(output, *kind);
                    }
                }
                if (task.Meta.ExpectedNodeId) {
                    reply->Result.TasksPerStageNode[stageId][*task.Meta.ExpectedNodeId]++;
                    if (!stageInfo.Meta.ScanTaskSlotsByShard.empty() && task.Meta.Reads) {
                        for (const auto& read : *task.Meta.Reads) {
                            reply->Result.RemoteTabletReads += Graph->GetMeta().ShardIdToNodeId.at(read.ShardId) != *task.Meta.ExpectedNodeId;
                        }
                    }
                } else {
                    ++reply->Result.UnplacedTasks;
                }
                for (const auto& input : task.Inputs) {
                    if (input.Meta.SourceSettings && (Config.CollectReadRangesSources || input.Meta.SourceSettings->HasSampling())) {
                        reply->Result.ReadRangesSources[stageId].push_back(*input.Meta.SourceSettings);
                    }
                }
            }
        }
        CheckCopyChannels(reply->Result);
        CheckShuffleEliminationHashMapping(reply->Result);
        ctx.Send(Owner, reply.Release());
        Die(ctx);
    }

    STFUNC(WaitingForResolve) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvKqpExecuter::TEvTableResolveStatus, HandleResolveStatus);
        default: break;
        }
    }

private:
    // Runs TKqpPlanner's node-assignment path over the already-built graph. All planner dependencies are local to
    // this call (the planner lives only for its duration), so the reference members it holds stay valid throughout.
    void RunPlannerPlacement(const TVector<NKikimrKqp::TKqpNodeResources>& snapshot) {
        NWilson::TSpan executerSpan;
        NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig retriesConfig;
        TString database = "/Root";
        TIntrusiveConstPtr<NACLib::TUserToken> userToken;
        TMaybe<NKikimrKqp::TRlPath> rlPath;
        std::shared_ptr<NRm::IKqpResourceManager> resourceManager = std::make_shared<TStubResourceManager>();
        std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory; // unused on this path

        TKqpPlanner planner(TKqpPlanner::TArgs{
            .TasksGraph = *Graph,
            .TxId = 0,
            .Executer = Graph->GetMeta().ExecuterId,
            .Database = database,
            .UserToken = userToken,
            .Deadline = TInstant::Max(),
            .StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
            .StatsReportingSettings = {},
            .RlPath = rlPath,
            .ExecuterSpan = executerSpan,
            .ResourcesSnapshot = snapshot,
            .ExecuterRetriesConfig = retriesConfig,
            .MkqlMemoryLimit = 0,
            .AsyncIoFactory = nullptr,
            .AllowSinglePartitionOpt = false,
            .FederatedQuerySetup = std::nullopt,
            .OutputChunkMaxSize = 0,
            .GUCSettings = nullptr,
            .MayRunTasksLocally = false,
            .ResourceManager_ = resourceManager,
            .CaFactory_ = caFactory,
            .BlockTrackingMode = NKikimrConfig::TTableServiceConfig::EBlockTrackingMode{},
            .ArrayBufferMinFillPercentage = Nothing(),
            .BufferPageAllocSize = Nothing(),
            .Query = nullptr,
            .EnableCheckpoints = false,
            .EnableWatermarks = false,
        });

        planner.AssignTasksToNodes();
    }

    // Black-box channel-connectivity check, independent of TMaxTasksGraph's internal "copy group" concept: it
    // re-derives which connections require same-node placement straight from the compiled physical plan (the same
    // connection kinds TKqpTasksGraph::CountComputeTasks treats as COPY - Map/StreamLookup/Sequencer/VectorResolve),
    // then verifies every such channel's src and dst task actually landed on the same node. Guards against
    // regressions in either the placement logic or the channel-building logic (BuildMapChannels/BuildTransformChannels
    // pair same-index tasks across these connections without checking node equality themselves - see
    // kqp_tasks_graph.cpp), whichever one changes.
    void CheckCopyChannels(TTaskDistribution& result) const {
        const auto isCopyConnection = [](NKqpProto::TKqpPhyConnection::TypeCase type) {
            switch (type) {
                case NKqpProto::TKqpPhyConnection::kMap:
                case NKqpProto::TKqpPhyConnection::kStreamLookup:
                case NKqpProto::TKqpPhyConnection::kSequencer:
                case NKqpProto::TKqpPhyConnection::kVectorResolve:
                    return true;
                default:
                    return false;
            }
        };

        for (const auto& channel : Graph->GetChannels()) {
            if (channel.DstTask == 0) {
                continue; // result channel (BuildResultChannels): no stage input to classify, not a copy connection.
            }

            const auto& dstStageInfo = Graph->GetStageInfo(channel.DstStageId);
            const auto& dstStage = dstStageInfo.Meta.GetStage(dstStageInfo.Id);
            if (channel.DstInputIndex >= (ui32)dstStage.InputsSize()) {
                continue;
            }
            if (dstStageInfo.Meta.RepartitionedInputs.contains(channel.DstInputIndex) ||
                !isCopyConnection(dstStage.GetInputs(channel.DstInputIndex).GetTypeCase())) {
                continue;
            }

            const auto& srcTask = Graph->GetTask(channel.SrcTask);
            const auto& srcNode = srcTask.Meta.ExpectedNodeId;
            const auto& dstNode = Graph->GetTask(channel.DstTask).Meta.ExpectedNodeId;
            const auto& source = Graph->GetStageInfo(channel.SrcStageId);
            const bool partitionMap = dstStageInfo.Meta.PartitionMappedInputs.contains(channel.DstInputIndex);
            if (partitionMap || !source.Meta.ScanTaskSlotsByShard.empty()) {
                const auto& shards = source.Meta.ColumnTableInfoPtr->Description.GetSharding().GetColumnShards();
                const auto& mapping = *dstStageInfo.Meta.ColumnShardHashV1Params.TaskIndexByHash;
                UNIT_ASSERT(srcTask.Meta.Reads);
                for (const auto& read : *srcTask.Meta.Reads) {
                    const auto bucket = std::ranges::find(shards, read.ShardId);
                    UNIT_ASSERT(bucket != shards.end());
                    UNIT_ASSERT_VALUES_EQUAL(channel.DstTask, dstStageInfo.Tasks.at(mapping.at(bucket - shards.begin())));
                }
                if (partitionMap) {
                    UNIT_ASSERT(srcNode && dstNode);
                    result.CrossNodePartitionMapChannels += srcNode != dstNode;
                    continue;
                }
            }
            if (!srcNode || !dstNode || *srcNode != *dstNode) {
                result.CrossNodeCopyChannels.push_back(TStringBuilder()
                    << "channel " << channel.Id << ": " << channel.SrcStageId << " task " << channel.SrcTask
                    << " (node " << (srcNode ? ToString(*srcNode) : TString("<none>")) << ") -> "
                    << channel.DstStageId << " task " << channel.DstTask
                    << " (node " << (dstNode ? ToString(*dstNode) : TString("<none>")) << ")");
            }
        }
    }

    // ColumnShardHashV1 shuffle-elimination invariant.
    //
    // A scan stage over a column table whose shuffle was eliminated saves TaskIndexByHash: hash bucket -> task. At
    // runtime the shuffling stage's consumer (dq_output_consumer.cpp, TColumnShardHashV1::Finish) uses that value as
    // an *index into its output channel vector*, and those channels were created one per task of the destination
    // stage, walking stageInfo.Tasks in order (BuildHashShuffleChannels). So the saved value must be the position of
    // the reading task in stageInfo.Tasks - the placed, node-major order - and not a position in any other
    // enumeration of the same tasks.
    //
    // The check re-derives the expected mapping straight from what the tasks actually read: for every task at
    // position i of the stage and every shard it reads, TaskIndexByHash[hashOf(shard)] must be i. When it is not,
    // rows hash to a task that does not hold the matching shard - the value still fits the channel vector, so
    // nothing fires at runtime and the join silently returns wrong results.
    //
    // A caveat the first version of this check walked straight into: the invariant is only observable when the two
    // orderings involved actually differ. BuildScanTasksFromShards walks nodes through a THashMap<nodeId>, while
    // stageInfo.Tasks is node-major in TMaxTasksGraph::NodeIdByIdx order (the resource-snapshot order). With the
    // default test setup both come out ascending by node id and every enumeration of the tasks coincides, so the
    // check passes no matter what the mapping does. Hence OrderSensitive below: the stage counts as covered only
    // when the placed node order really differs from the hash-map traversal order, and the test asserts that at
    // least one such stage was seen (TBuildConfig::ReverseSnapshotNodeOrder arranges it).
    void CheckShuffleEliminationHashMapping(TTaskDistribution& result) const {
        auto& errors = result.ShuffleEliminationHashErrors;

        for (const auto& [stageId, stageInfo] : Graph->GetStagesInfo()) {
            const auto& params = stageInfo.Meta.ColumnShardHashV1Params;
            if (!stageInfo.Meta.ColumnTableInfoPtr || !params.TaskIndexByHash) {
                continue; // not a column-table scan stage, or this stage saved no mapping.
            }

            const auto& sharding = stageInfo.Meta.ColumnTableInfoPtr->Description.GetSharding();
            THashMap<ui64 /* shardId */, ui64 /* hash */> hashByShardId;
            for (std::size_t si = 0; si < sharding.ColumnShardsSize(); ++si) {
                hashByShardId[sharding.GetColumnShards(si)] = si;
            }

            THashMap<ui64 /* hash */, ui64 /* position in stageInfo.Tasks */> expected;
            for (std::size_t i = 0; i < stageInfo.Tasks.size(); ++i) {
                const auto& task = Graph->GetTask(stageInfo.Tasks[i]);
                if (!task.Meta.Reads) {
                    continue;
                }
                for (const auto& read : *task.Meta.Reads) {
                    auto it = hashByShardId.find(read.ShardId);
                    if (it != hashByShardId.end()) {
                        expected[it->second] = i;
                    }
                }
            }

            if (expected.empty()) {
                continue; // stage reads nothing from this table (fully pruned): nothing to compare against.
            }
            ++result.ShuffleEliminationMappings;

            // Node order as the tasks are laid out in the stage (first appearance) vs the order the same node ids
            // come out of a THashMap - the container BuildScanTasksFromShards groups shards by. Equal orders mean
            // the comparison below cannot tell a positional mapping from a traversal-order one.
            TVector<ui64> placedNodeOrder;
            THashMap<ui64 /* nodeId */, ui32> nodesProbe;
            for (ui64 taskId : stageInfo.Tasks) {
                const auto& node = Graph->GetTask(taskId).Meta.ExpectedNodeId;
                if (!node) {
                    continue;
                }
                if (nodesProbe[*node]++ == 0) {
                    placedNodeOrder.push_back(*node);
                }
            }
            TVector<ui64> hashedNodeOrder;
            hashedNodeOrder.reserve(nodesProbe.size());
            for (const auto& [nodeId, _] : nodesProbe) {
                hashedNodeOrder.push_back(nodeId);
            }
            if (placedNodeOrder != hashedNodeOrder) {
                ++result.ShuffleEliminationOrderSensitiveMappings;
            }

            const auto nodeOf = [&](ui64 position) -> TString {
                if (position >= stageInfo.Tasks.size()) {
                    return "<out of range>";
                }
                const auto& node = Graph->GetTask(stageInfo.Tasks[position]).Meta.ExpectedNodeId;
                return node ? ToString(*node) : TString("<none>");
            };

            for (const auto& [hash, expectedPosition] : expected) {
                if (hash >= params.TaskIndexByHash->size()) {
                    errors.push_back(TStringBuilder()
                        << "stage " << stageId << ": hash " << hash << " is out of TaskIndexByHash range "
                        << params.TaskIndexByHash->size());
                    continue;
                }

                const ui64 actualPosition = (*params.TaskIndexByHash)[hash];
                if (actualPosition != expectedPosition) {
                    errors.push_back(TStringBuilder()
                        << "stage " << stageId << ": shard " << sharding.GetColumnShards(hash) << " (hash " << hash
                        << ") is read by task at position " << expectedPosition << " (node " << nodeOf(expectedPosition)
                        << "), but TaskIndexByHash routes it to position " << actualPosition
                        << " (node " << nodeOf(actualPosition) << ")");
                }
            }
        }
    }

    void ReplyError(const NActors::TActorContext& ctx, TString msg) {
        auto reply = NActors::MakeEventUnique<TEvBuildTasksDone>();
        reply->ErrorMessage = std::move(msg);
        ctx.Send(Owner, reply.release());
        Die(ctx);
    }

    NActors::TActorId Owner;
    std::shared_ptr<const TPreparedQueryHolder> Plan;
    TBuildConfig Config;

    TTxAllocatorState::TPtr TxAlloc;
    TVector<IKqpGateway::TPhysicalTxData> Transactions; // must outlive Graph
    std::unique_ptr<TKqpTasksGraph> Graph;
};

} // namespace

// N = 0: GetUsableThreads() reads the real actor-system user-pool size
//        (falls back to NSystemInfo::NumberOfCpus() if pool is unset).
// N > 0: actor-system user pool is pinned to N threads so that
//        TStagePredictor::GetUsableThreads() returns exactly N.
//        Path: GetUsableThreads()
//          → ActorSystem::GetPoolThreadsCount(AppData()->UserPoolId)
//          → Executors[UserPoolId]->GetDefaultThreadCount()
//          → TBasicExecutorPool::DefaultFullThreadCount
//          → ActorSystemConfig.Executor[UserExecutor].Threads
//
// Always uses UseRealThreads=true: with UseRealThreads=false the simulated
// single-threaded dispatcher conflicts with the real pool threads created by
// a custom ActorSystemConfig, causing SysViews roster init to time out.
//
// Usage:
//   Y_UNIT_TEST_F(MyTest, TKqpTasksGraphBuildFixture<8>) { ... }
//   Y_UNIT_TEST_F(MyTest, TKqpTasksGraphBuildFixture<>)  { ... }
template<ui32 N = 0, bool BroadPrograms = false>
class TKqpTasksGraphBuildFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext& /* unused */) override {
        TKikimrSettings settings = TKikimrSettings()
            .SetWithSampleTables(false)
            .SetUseRealThreads(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableColumnStatistics(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        if constexpr (BroadPrograms) {
            settings.AppConfig.MutableTableServiceConfig()->SetEnableSimpleProgramsSinglePartitionOptimizationBroadPrograms(true);
        }

        if constexpr (N > 0) {
            using TExecutor = NKikimrConfig::TActorSystemConfig::TExecutor;
            auto& asCfg = *settings.AppConfig.MutableActorSystemConfig();
            asCfg.ClearExecutor();

            const auto addPool = [&](const TString& name, ui32 threads, TExecutor::EType type) {
                auto& e = *asCfg.AddExecutor();
                e.SetType(type);
                e.SetName(name);
                e.SetThreads(threads);
                if (type == TExecutor::BASIC) {
                    e.SetSpinThreshold(1);
                }
            };

            // Pools: 0=System, 1=User, 2=Batch, 3=IO
            addPool("System", 1, TExecutor::BASIC);  asCfg.SetSysExecutor(0);
            addPool("User",   N, TExecutor::BASIC);  asCfg.SetUserExecutor(1);
            addPool("Batch",  1, TExecutor::BASIC);  asCfg.SetBatchExecutor(2);
            addPool("IO",     1, TExecutor::IO);     asCfg.SetIoExecutor(3);
        }

        Kikimr.emplace(settings);
        Runtime = Kikimr->GetTestServer().GetRuntime();
        Runtime->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    }

    // Execute DDL / DML (CREATE TABLE, INSERT, …).
    void Execute(const TString& sql) {
        Kikimr->RunCall([&] {
            auto session = Kikimr->GetTableClient().CreateSession().GetValueSync().GetSession();
            auto res  = session.ExecuteSchemeQuery(sql).GetValueSync();
            UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
            return true;
        });
    }

    // Compile sql, run the full TKqpTasksGraph init sequence, return task counts.
    TTaskDistribution BuildTasks(const TString& sql, TBuildConfig cfg = {}) {
        auto plan = CompileQuery(sql);
        UNIT_ASSERT_C(plan, "Failed to compile: " << sql);

        DumpExplain(*plan);
        return BuildTasks(std::move(plan), std::move(cfg));
    }

    TTaskDistribution BuildTasks(std::shared_ptr<const TPreparedQueryHolder> plan, TBuildConfig cfg) {
        const auto expectedError = cfg.ExpectedPlanningError;
        auto edge = Runtime->AllocateEdgeActor();
        Runtime->Register(new TBuildTasksActor(edge, std::move(plan), std::move(cfg)));

        auto ev = Runtime->GrabEdgeEvent<TEvBuildTasksDone>(edge, TDuration::Seconds(30));
        UNIT_ASSERT_C(ev, "TBuildTasksActor timed out");
        if (expectedError.empty()) {
            UNIT_ASSERT_C(ev->Get()->ErrorMessage.empty(), ev->Get()->ErrorMessage);
        } else {
            UNIT_ASSERT_STRING_CONTAINS(ev->Get()->ErrorMessage, expectedError);
        }

        return ev->Get()->Result;
    }

private:
    static void DumpExplain(const TPreparedQueryHolder& plan) {
        const auto& physQuery = plan.GetPhysicalQuery();
        Cerr << "===== EXPLAIN plan (QueryPlan) =====" << Endl;
        Cerr << physQuery.GetQueryPlan() << Endl;
        Cerr << "====================================" << Endl;
        Cerr << "===== EXPLAIN ast (QueryAst) =====" << Endl;
        Cerr << physQuery.GetQueryAst() << Endl;
        Cerr << "==================================" << Endl;

        NYdb::NConsoleClient::TQueryPlanPrinter queryPlanPrinter(
            NYdb::NConsoleClient::EDataFormat::PrettyTable,
            false, Cerr, 0
        );
        queryPlanPrinter.Print(physQuery.GetQueryPlan());
    }

protected:
    std::shared_ptr<const TPreparedQueryHolder> CompileQuery(const TString& sql) {
        auto result = CompileQueryFull(sql);
        return result ? result->PreparedQuery : nullptr;
    }

    // Sends TEvCompileRequest directly to the compile service and returns the
    // full TKqpCompileResult (including the prepared physical query).
    // AddObserver cannot be used here: with UseRealThreads=true, actor-to-actor
    // sends bypass the test-runtime observer hook.
    TKqpCompileResult::TConstPtr CompileQueryFull(const TString& sql) {
        const ui32 nodeIdx = 0;
        auto edgeActor      = Runtime->AllocateEdgeActor(nodeIdx);
        auto compileService = MakeKqpCompileServiceID(Runtime->GetNodeId(nodeIdx));

        TKqpQuerySettings querySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        querySettings.DocumentApiRestricted = false;

        TKqpQueryId queryId(
            TString(DefaultKikimrPublicClusterName), "/Root", /*databaseId*/ "",
            sql, querySettings, /*paramTypes*/ nullptr, TGUCSettings{});

        // Compile service unconditionally dereferences UserToken.
        TIntrusiveConstPtr<NACLib::TUserToken> anonToken =
            new NACLib::TUserToken(TVector<NACLib::TSID>{});

        Runtime->Send(IEventHandle::Create(compileService, edgeActor,
            NActors::NewEvent<TEvKqp::TEvCompileRequest>(
                anonToken, /*clientAddress*/ "", /*uid*/ Nothing(),
                TMaybe<TKqpQueryId>(std::move(queryId)),
                /*keepInCache*/          true,
                /*isQueryActionPrepare*/ false,
                /*deadline*/             TInstant::Max(),
                /*dbCounters*/           nullptr,
                // GUCSettings must be non-null: compile actor calls ->ExportToJson().
                /*gUCSettings*/          std::make_shared<TGUCSettings>(),
                /*applicationName*/      Nothing(),
                /*intrestedInResult*/    std::make_shared<std::atomic<bool>>(true),
                MakeIntrusive<TUserRequestContext>("test-compile", "/Root", "test-session-compile"))));

        auto ev = Runtime->GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edgeActor, TDuration::Seconds(30));
        UNIT_ASSERT_C(ev, "Compile request timed out");
        UNIT_ASSERT_C(ev->Get()->CompileResult, "CompileResult is null");
        UNIT_ASSERT_VALUES_EQUAL_C(
            ev->Get()->CompileResult->Status, Ydb::StatusIds::SUCCESS,
            ev->Get()->CompileResult->Issues.ToString());
        return ev->Get()->CompileResult;
    }

private:
    std::optional<TKikimrRunner> Kikimr;
    TTestActorRuntime* Runtime = nullptr;
};

class TKqpTasksGraphTpchFixture : public TKqpTasksGraphBuildFixture<32> {
public:
    void SetUp(NUnitTest::TTestContext& ctx) override {
        TKqpTasksGraphBuildFixture::SetUp(ctx);
        Execute(TString(CreateTables));
    }

    TTaskDistribution BuildTasks(const TString& query, bool reverseSnapshotNodeOrder = false) {
        TBuildConfig cfg;
        cfg.NodeCount = NODE_COUNT;
        cfg.NodeComputeActors = 1u << 20;
        cfg.NodeTotalMemoryBytes = 256ULL << 30;
        cfg.ReverseSnapshotNodeOrder = reverseSnapshotNodeOrder;

        return TKqpTasksGraphBuildFixture::BuildTasks(OptimizerHints + query, cfg);
    }

    static constexpr ui32 NODE_COUNT = 120;

private:
    static constexpr TStringBuf CreateTables = R"(
        CREATE TABLE customer ( `c_acctbal` Decimal (12, 2) NOT NULL, `c_address` Utf8 NOT NULL, `c_comment` Utf8 NOT NULL, `c_custkey` Int64 NOT NULL, `c_mktsegment` Utf8 NOT NULL, `c_name` Utf8 NOT NULL, `c_nationkey` Int32 NOT NULL, `c_phone` Utf8 NOT NULL, PRIMARY KEY (`c_custkey`) ) PARTITION BY HASH (`c_custkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
        CREATE TABLE lineitem ( `l_comment` Utf8 NOT NULL, `l_commitdate` Date32 NOT NULL, `l_discount` Decimal (12, 2) NOT NULL, `l_extendedprice` Decimal (12, 2) NOT NULL, `l_linenumber` Int32 NOT NULL, `l_linestatus` Utf8 NOT NULL, `l_orderkey` Int64 NOT NULL, `l_partkey` Int64 NOT NULL, `l_quantity` Decimal (12, 2) NOT NULL, `l_receiptdate` Date32 NOT NULL, `l_returnflag` Utf8 NOT NULL, `l_shipdate` Date32 NOT NULL, `l_shipinstruct` Utf8 NOT NULL, `l_shipmode` Utf8 NOT NULL, `l_suppkey` Int64 NOT NULL, `l_tax` Decimal (12, 2) NOT NULL, PRIMARY KEY (`l_orderkey`, `l_linenumber`) ) PARTITION BY HASH (`l_orderkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
        CREATE TABLE nation ( `n_comment` Utf8 NOT NULL, `n_name` Utf8 NOT NULL, `n_nationkey` Int32 NOT NULL, `n_regionkey` Int32 NOT NULL, PRIMARY KEY (`n_nationkey`) ) PARTITION BY HASH (`n_nationkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1 );
        CREATE TABLE orders ( `o_clerk` Utf8 NOT NULL, `o_comment` Utf8 NOT NULL, `o_custkey` Int64 NOT NULL, `o_orderdate` Date32 NOT NULL, `o_orderkey` Int64 NOT NULL, `o_orderpriority` Utf8 NOT NULL, `o_orderstatus` Utf8 NOT NULL, `o_shippriority` Int32 NOT NULL, `o_totalprice` Decimal (12, 2) NOT NULL, PRIMARY KEY (`o_orderkey`) ) PARTITION BY HASH (`o_orderkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
        CREATE TABLE part ( `p_brand` Utf8 NOT NULL, `p_comment` Utf8 NOT NULL, `p_container` Utf8 NOT NULL, `p_mfgr` Utf8 NOT NULL, `p_name` Utf8 NOT NULL, `p_partkey` Int64 NOT NULL, `p_retailprice` Decimal (12, 2) NOT NULL, `p_size` Int32 NOT NULL, `p_type` Utf8 NOT NULL, PRIMARY KEY (`p_partkey`) ) PARTITION BY HASH (`p_partkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
        CREATE TABLE partsupp ( `ps_availqty` Int32 NOT NULL, `ps_comment` Utf8 NOT NULL, `ps_partkey` Int64 NOT NULL, `ps_suppkey` Int64 NOT NULL, `ps_supplycost` Decimal (12, 2) NOT NULL, PRIMARY KEY (`ps_partkey`, `ps_suppkey`) ) PARTITION BY HASH (`ps_partkey`, `ps_suppkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
        CREATE TABLE region ( `r_comment` Utf8 NOT NULL, `r_name` Utf8 NOT NULL, `r_regionkey` Int32 NOT NULL, PRIMARY KEY (`r_regionkey`) ) PARTITION BY HASH (`r_regionkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1 );
        CREATE TABLE supplier ( `s_acctbal` Decimal (12, 2) NOT NULL, `s_address` Utf8 NOT NULL, `s_comment` Utf8 NOT NULL, `s_name` Utf8 NOT NULL, `s_nationkey` Int32 NOT NULL, `s_phone` Utf8 NOT NULL, `s_suppkey` Int64 NOT NULL, PRIMARY KEY (`s_suppkey`) ) PARTITION BY HASH (`s_suppkey`) WITH ( STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 256 );
    )";

    static constexpr TStringBuf OptimizerHints = R"(
        PRAGMA ydb.OptimizerHints = '
            Rows(customer # 1.5e9 )
            Rows(lineitem #   6e10)
            Rows(nation   #    25 )
            Rows(orders   # 1.5e10)
            Rows(part     #   2e9 )
            Rows(partsupp #   8e9 )
            Rows(region   #     5 )
            Rows(supplier #   1e8 )

            Bytes(customer # 156e9 )
            Bytes(lineitem #   4e12)
            Bytes(nation   #   2e3 )
            Bytes(orders   # 969e9 )
            Bytes(part     # 142e9 )
            Bytes(partsupp # 524e9 )
            Bytes(region   #   1e3 )
            Bytes(supplier #   9e9 )
        ';
    )";
};

// Verifies the per-stage node histogram against an expected table indexed by stageId, each entry mapping
// tasks-on-a-node -> number of nodes with that many tasks. The check is exhaustive and loop-based: every stage's
// set of histogram buckets and every bucket's node count must match exactly. Node-count agnostic and black-box
// (reads only dist.NodeHistogram), so it stays valid across the placement refactoring - fill the tables from a run
// on the reference revision and compare before/after.
inline void AssertNodeDistribution(const TTaskDistribution& dist, ui32 txId,
    const TVector<THashMap<ui32, ui32>>& expectedPerStage)
{
    for (ui32 stage = 0; stage < expectedPerStage.size(); ++stage) {
        const auto& expected = expectedPerStage[stage];
        const auto actual = dist.NodeHistogram(txId, stage);
        for (const auto& [tasksOnNode, nodeCount] : actual) {
            TStringStream ss;
            ss << "stage (" << txId << ", " << stage << ") tasks count " << tasksOnNode << " on " << nodeCount << " nodes" << Endl;
            Cerr << ss.Str();
        }
        UNIT_ASSERT_VALUES_EQUAL_C(actual.size(), expected.size(),
            "stage (" << txId << ", " << stage << ") histogram bucket count");
        for (const auto& [tasksOnNode, nodeCount] : expected) {
            auto it = actual.find(tasksOnNode);
            UNIT_ASSERT_VALUES_EQUAL_C(it != actual.end() ? it->second : 0, nodeCount,
                "stage (" << txId << ", " << stage << "): number of nodes with " << tasksOnNode << " tasks");
        }
    }
}

// Blanket invariant, the same for every query: a copy-connection channel (Map/StreamLookup/Sequencer/VectorResolve)
// must never cross nodes. Unlike AssertNodeDistribution there is no per-query expected table - this must hold
// regardless of query shape, so every test can call it unconditionally.
inline void AssertNoCrossNodeCopyChannels(const TTaskDistribution& dist) {
    UNIT_ASSERT_C(dist.CrossNodeCopyChannels.empty(), JoinSeq("\n", dist.CrossNodeCopyChannels));
}

// Blanket invariant for queries with shuffle elimination over column tables: every hash bucket must be routed to the
// task that actually reads the matching shard (see CheckShuffleEliminationHashMapping). minMappings guards against
// the check going vacuous if the optimizer stops eliminating the shuffle for the query.
inline void AssertShuffleEliminationHashMapping(const TTaskDistribution& dist, ui32 minMappings = 1) {
    UNIT_ASSERT_C(dist.ShuffleEliminationMappings >= minMappings,
        "expected at least " << minMappings << " shuffle-eliminated scan stage(s) with a ColumnShardHashV1 mapping, got "
            << dist.ShuffleEliminationMappings << ": the query no longer covers the invariant");
    // Without this the check below is satisfied by any mapping at all - see CheckShuffleEliminationHashMapping.
    UNIT_ASSERT_C(dist.ShuffleEliminationOrderSensitiveMappings >= minMappings,
        "expected at least " << minMappings << " shuffle-eliminated scan stage(s) placed in a node order that differs"
            " from the THashMap<nodeId> traversal order, got " << dist.ShuffleEliminationOrderSensitiveMappings
            << " (of " << dist.ShuffleEliminationMappings << " mapping(s)): the scenario cannot observe the invariant");
    UNIT_ASSERT_C(dist.ShuffleEliminationHashErrors.empty(),
        "\n" << JoinSeq("\n", dist.ShuffleEliminationHashErrors));
}

// ============================================================================
// Tests
// ============================================================================

Y_UNIT_TEST_SUITE(TKqpTasksGraphBuild) {

    // SPI-243286: the only pruned shard is assigned to node 1. Node 2 owns no
    // shards and runs the executer. Check the source itself, not just the result stage.
    template<bool BroadPrograms>
    void CheckPointLookupPlacement(TKqpTasksGraphBuildFixture<4, BroadPrograms>& fixture) {
        fixture.Execute(R"(
            CREATE TABLE `/Root/Lookup` (Key Uint64 NOT NULL, Value String, PRIMARY KEY (Key))
            WITH (STORE = ROW, UNIFORM_PARTITIONS = 4);
        )");
        TBuildConfig config;
        config.ExtraNodeCount = 1;
        config.CollectReadRangesSources = true;
        config.Placement.ExecuterNodeId = 2;
        config.Placement.LocalMemory = config.MemoryBytesPerNode;
        config.Placement.LocalExecutionUnits = 8;

        auto check = [&](TStringBuf projection) {
            const TString sql = TStringBuilder() << "SELECT " << projection << " FROM `/Root/Lookup` WHERE Key = 42ul;";
            const auto dist = fixture.BuildTasks(sql, config);
            UNIT_ASSERT_VALUES_EQUAL_C(dist.ReadRangesSources.size(), 1, sql);
            const auto& [stage, sources] = *dist.ReadRangesSources.begin();
            UNIT_ASSERT_VALUES_EQUAL_C(sources.size(), 1, sql);
            UNIT_ASSERT_VALUES_EQUAL_C(dist.Total(), 1, sql);
            UNIT_ASSERT_VALUES_EQUAL_C(dist.TasksPerStageNode.at(stage).at(2), 1, sql);
        };
        check("Key");
        check("Key AS exist");
        check("1 AS exist");
    }

    Y_UNIT_TEST_F(PointLookupPlacement, TKqpTasksGraphBuildFixture<4>) {
        CheckPointLookupPlacement(*this);
    }

    using TBroadProgramsFixture = TKqpTasksGraphBuildFixture<4, true>;
    Y_UNIT_TEST_F(PointLookupPlacementBroadPrograms, TBroadProgramsFixture) {
        CheckPointLookupPlacement(*this);
    }

    Y_UNIT_TEST_F(ProjectionPreservesDistributedRead, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/Lookup` (Key Uint64 NOT NULL, Value String, PRIMARY KEY (Key))
            WITH (STORE = ROW, UNIFORM_PARTITIONS = 4);
        )");
        TBuildConfig config;
        config.NodeCount = 4;
        config.ExtraNodeCount = 1;
        config.Placement.ExecuterNodeId = 5;
        config.CollectReadRangesSources = true;
        const auto dist = BuildTasks("SELECT 1 AS exist FROM `/Root/Lookup`;", config);
        UNIT_ASSERT_VALUES_EQUAL(dist.ReadRangesSources.size(), 1);
        const auto& [stage, sources] = *dist.ReadRangesSources.begin();
        UNIT_ASSERT_VALUES_EQUAL(sources.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStageNode.at(stage).size(), 4);
    }

    Y_UNIT_TEST_F(AlignScanTasksThroughMapOrKeepShuffle, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE A (k Int64 NOT NULL, PRIMARY KEY (k)) PARTITION BY HASH(k)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
            CREATE TABLE B (k Int64 NOT NULL, PRIMARY KEY (k)) PARTITION BY HASH(k)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
            CREATE TABLE C (k Int64 NOT NULL, PRIMARY KEY (k)) PARTITION BY HASH(k)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )");
        const auto readStage = [&](const TString& query) {
            const auto plan = CompileQuery(query);
            UNIT_ASSERT(plan);
            for (const auto& tx : plan->GetPhysicalQuery().GetTransactions()) {
                for (const auto& stage : tx.GetStages()) {
                    if (stage.TableOpsSize()) {
                        return std::pair{stage, tx.GetTables()};
                    }
                }
            }
            ythrow yexception() << "No table scan stage in " << query;
        };
        const auto [anchor, anchorTables] = readStage("SELECT k FROM A");
        const auto [candidate, candidateTables] = readStage("SELECT k FROM B");
        const auto [incompatible, incompatibleTables] = readStage("SELECT k FROM C");
        for (const auto& [anchorTasks, scanTasks, keepShuffle, differentNodes] : {
            std::tuple{4u, 0u, false, false}, std::tuple{4u, 2u, false, false}, std::tuple{2u, 4u, false, false},
            std::tuple{4u, 2u, true, false}, std::tuple{4u, 2u, false, true}, std::tuple{2u, 4u, false, true},
            std::tuple{4u, 2u, true, true}
        }) {
            auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
            auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
            tx.SetEnableShuffleElimination(true);
            tx.MutableTables()->CopyFrom(anchorTables);
            tx.MutableTables()->MergeFrom(keepShuffle ? incompatibleTables : candidateTables);
            tx.AddStages()->CopyFrom(anchor);
            tx.AddStages()->CopyFrom(keepShuffle ? incompatible : candidate);
            for (auto& scan : *tx.MutableStages()) {
                scan.SetIsShuffleEliminated(true);
                scan.SetOutputsCount(1);
            }
            tx.MutableStages(0)->SetTaskCount(anchorTasks);
            if (scanTasks) {
                tx.MutableStages(1)->SetTaskCount(scanTasks);
            }

            auto* intermediate = tx.AddStages();
            intermediate->SetOutputsCount(1);
            intermediate->AddInputs()->MutableMap();
            auto* joined = tx.AddStages();
            joined->SetOutputsCount(1);
            auto* mapped = joined->AddInputs();
            mapped->SetStageIndex(2);
            mapped->MutableMap();
            auto* scanInput = joined->AddInputs();
            scanInput->SetInputIndex(1);
            scanInput->SetStageIndex(1);
            auto* map = scanInput->MutableMap();
            map->SetAlignScanToExistingMap(true);
            map->AddRepartitionKeyColumns("k");
            map->AddRepartitionKeyColumnTypes(NScheme::NTypeIds::Int64);

            TBuildConfig cfg;
            cfg.ColumnScanThreadsPerNode = 1;
            if (differentNodes) {
                cfg.ColumnTableNodes = {{"/Root/A", 1}, {"/Root/B", 2}, {"/Root/C", 2}};
            }
            const auto joinedTasks = differentNodes ? anchorTasks : 4;
            for (const bool useV2 : {false, true}) {
                cfg.UseKqpTasksGraphV2 = useV2;
                for (const bool remoteReads : {true, false}) {
                    cfg.EnableRemoteColumnShardReadsForMap = remoteReads;
                    const auto dist = BuildTasks(std::make_shared<TPreparedQueryHolder>(new NKikimrKqp::TPreparedQuery(*prepared), nullptr), cfg);
                    const bool relocateScan = differentNodes && !keepShuffle && remoteReads && scanTasks <= anchorTasks;
                    UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), joinedTasks);
                    UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 1), keepShuffle ? 2 : 4);
                    UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 2), joinedTasks);
                    UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 3), joinedTasks);
                    UNIT_ASSERT_VALUES_EQUAL(dist.OutputHashKinds.contains(dist.Key(0, 1)), keepShuffle);
                    UNIT_ASSERT_VALUES_EQUAL(dist.CrossNodePartitionMapChannels, differentNodes && !keepShuffle && !relocateScan ? 4 : 0);
                    UNIT_ASSERT_VALUES_EQUAL(dist.RemoteTabletReads, relocateScan ? 4 : 0);
                    if (relocateScan) {
                        UNIT_ASSERT_VALUES_EQUAL(dist.OnNode(1, 0, 1), joinedTasks);
                    }
                    AssertNoCrossNodeCopyChannels(dist);
                }
            }
        }
    }

    Y_UNIT_TEST_F(MultipleMapInputsStopAtHashShuffle, TKqpTasksGraphBuildFixture<4>) {
        for (const bool useV2 : {false, true}) {
            auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
            auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
            for (ui32 i = 0; i < 5; ++i) {
                tx.AddStages()->SetOutputsCount(1);
            }
            tx.MutableStages(0)->SetOutputsCount(3);
            auto& shuffledStage = *tx.MutableStages(1);
            auto& shuffle = *shuffledStage.AddInputs();
            shuffle.SetStageIndex(0);
            shuffle.MutableHashShuffle()->MutableHashV2();
            for (ui32 stage = 2; stage < 4; ++stage) {
                auto& broadcast = *tx.MutableStages(stage)->AddInputs();
                broadcast.SetStageIndex(0);
                broadcast.SetOutputIndex(stage - 1);
                broadcast.MutableBroadcast();
            }
            for (ui32 source = 1; source < 4; ++source) {
                auto& map = *tx.MutableStages(4)->AddInputs();
                map.SetStageIndex(source);
                map.SetInputIndex(source - 1);
                map.MutableMap();
            }

            TBuildConfig cfg;
            cfg.UseKqpTasksGraphV2 = useV2;
            cfg.ExtraNodeCount = 1;
            cfg.AggregationComputeThreads = 3;
            cfg.MaxChannelsPerNode = 24;
            cfg.NodeComputeActors = 32;
            cfg.NodeTotalMemoryBytes = 256ULL << 30;
            auto result = BuildTasks(std::make_shared<TPreparedQueryHolder>(prepared.Release(), nullptr), cfg);
            UNIT_ASSERT_VALUES_EQUAL(result.Count(0, 0), 1);
            const auto mappedTasks = result.Count(0, 4);
            UNIT_ASSERT_VALUES_EQUAL(mappedTasks, useV2 ? 2 : 3);
            for (ui32 stage = 1; stage < 5; ++stage) {
                UNIT_ASSERT_VALUES_EQUAL(result.Count(0, stage), mappedTasks);
            }
        }
    }

    Y_UNIT_TEST_F(MultipleMapInputsPreserveSharedAndFixedProducers, TKqpTasksGraphBuildFixture<4>) {
        for (const bool withKeys : {true, false}) {
            auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
            auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
            for (ui32 i = 0; i < 8; ++i) {
                tx.AddStages()->SetOutputsCount(1);
            }
            tx.MutableStages(0)->SetOutputsCount(3);
            tx.MutableStages(2)->SetOutputsCount(2);
            auto& broadcast = *tx.MutableStages(2)->AddInputs();
            broadcast.SetStageIndex(0);
            broadcast.SetOutputIndex(2);
            broadcast.MutableBroadcast();
            tx.MutableStages(4)->AddSources()->MutableExternalSource();
            tx.MutableStages(5)->SetIsSinglePartition(true);
            for (const auto& [stage, count, output] : {std::tuple{1, 3, 0}, std::tuple{3, 5, 1}}) {
                tx.MutableStages(stage)->SetTaskCount(count);
                auto& edge = *tx.MutableStages(stage)->AddInputs();
                edge.SetStageIndex(0);
                edge.SetOutputIndex(output);
                edge.MutableHashShuffle()->MutableHashV2();
            }
            const auto map = [&](ui32 source, ui32 target, ui32 output, bool addKeys) {
                auto* stage = tx.MutableStages(target);
                auto& edge = *stage->AddInputs();
                edge.SetInputIndex(stage->InputsSize() - 1);
                edge.SetStageIndex(source);
                edge.SetOutputIndex(output);
                auto& settings = *edge.MutableMap();
                if (addKeys) {
                    settings.AddRepartitionKeyColumns("Key");
                    settings.AddRepartitionKeyColumnTypes(NScheme::NTypeIds::Uint64);
                }
            };
            map(1, 6, 0, false);
            map(2, 6, 0, true);
            map(4, 6, 0, false);
            map(5, 6, 0, withKeys);
            map(3, 7, 0, false);
            map(2, 7, 1, false);

            TBuildConfig cfg;
            cfg.ExtraNodeCount = 1;
            if (!withKeys) {
                cfg.ExpectedPlanningError = "no verified repartition keys";
            }
            const auto result = BuildTasks(std::make_shared<TPreparedQueryHolder>(prepared.Release(), nullptr), cfg);
            if (withKeys) {
                const TVector<ui32> expected{1, 3, 5, 5, 0, 1, 3, 5};
                for (ui32 stage = 0; stage < expected.size(); ++stage) {
                    UNIT_ASSERT_VALUES_EQUAL(result.Count(0, stage), expected[stage]);
                }
                AssertNoCrossNodeCopyChannels(result);
            }
        }
    }

    Y_UNIT_TEST_F(MultipleMapInputsRepartitionAfterUnkeyedChain, TKqpTasksGraphBuildFixture<4>) {
        for (const ui32 count : {1u, 3u}) {
            auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
            auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
            for (ui32 i = 0; i < 6; ++i) {
                tx.AddStages()->SetOutputsCount(1);
            }
            tx.MutableStages(0)->SetOutputsCount(3);
            const auto connect = [&](ui32 source, ui32 target, ui32 output = 0) -> NKqpProto::TKqpPhyConnection& {
                auto& stage = *tx.MutableStages(target);
                auto& edge = *stage.AddInputs();
                edge.SetStageIndex(source);
                edge.SetOutputIndex(output);
                edge.SetInputIndex(stage.InputsSize() - 1);
                return edge;
            };
            // Stages 1 and 2 must follow the single task at stage 0. Of the two
            // keyed Maps downstream, only 2 -> 3 should change when counts differ.
            connect(0, 1).MutableMap();
            connect(0, 1, 1).MutableBroadcast();
            connect(1, 2).MutableMap();
            tx.MutableStages(4)->SetTaskCount(count);
            connect(0, 4, 2).MutableHashShuffle()->MutableHashV2();
            for (const auto& [source, target] : {std::pair{2, 3}, std::pair{3, 5}, std::pair{4, 5}}) {
                auto& map = *connect(source, target).MutableMap();
                map.AddRepartitionKeyColumns("Key");
                map.AddRepartitionKeyColumnTypes(NScheme::NTypeIds::Uint64);
            }

            TBuildConfig cfg;
            cfg.ExtraNodeCount = 1;
            const auto result = BuildTasks(std::make_shared<TPreparedQueryHolder>(prepared.Release(), nullptr), cfg);
            for (ui32 stage = 0; stage < 6; ++stage) {
                UNIT_ASSERT_VALUES_EQUAL(result.Count(0, stage), stage < 3 ? 1u : count);
            }
            UNIT_ASSERT_VALUES_EQUAL(result.OutputHashKinds.contains(result.Key(0, 2)), count != 1);
            UNIT_ASSERT(!result.OutputHashKinds.contains(result.Key(0, 3)));
            AssertNoCrossNodeCopyChannels(result);
        }
    }

    Y_UNIT_TEST_F(MultipleMapInputsPreserveGatherAndOverrideThenPropagateHash, TKqpTasksGraphBuildFixture<4>) {
        for (const bool merge : {false, true}) {
            auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
            auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
            tx.SetEnableShuffleElimination(true);
            for (ui32 stage = 0; stage < 8; ++stage) {
                tx.AddStages()->SetOutputsCount(1);
            }
            tx.MutableStages(0)->SetOutputsCount(3);
            const auto connect = [&](ui32 source, ui32 target, ui32 output = 0) -> NKqpProto::TKqpPhyConnection& {
                auto& stage = *tx.MutableStages(target);
                auto& edge = *stage.AddInputs();
                edge.SetStageIndex(source);
                edge.SetOutputIndex(output);
                edge.SetInputIndex(stage.InputsSize() - 1);
                return edge;
            };
            tx.MutableStages(1)->SetTaskCount(3);
            tx.MutableStages(2)->SetTaskCount(5);
            connect(0, 1, 0).MutableHashShuffle()->MutableHashV1();
            connect(0, 2, 1).MutableHashShuffle()->MutableHashV1();
            auto& gather = connect(0, 3, 2);
            if (merge) {
                gather.MutableMerge();
            } else {
                gather.MutableUnionAll();
            }
            for (const ui32 source : {1, 2, 3}) {
                auto& map = *connect(source, 4).MutableMap();
                map.AddRepartitionKeyColumns("Key");
                map.AddRepartitionKeyColumnTypes(NScheme::NTypeIds::Uint64);
            }
            connect(4, 5).MutableMap();
            connect(5, 7).MutableMap();
            auto& sibling = *connect(6, 7).MutableHashShuffle();
            sibling.AddKeyColumns("Key");
            sibling.MutableColumnShardHashV1()->AddKeyColumnTypes(NScheme::NTypeIds::Uint64);

            TBuildConfig cfg;
            cfg.ExtraNodeCount = 1;
            const auto result = BuildTasks(std::make_shared<TPreparedQueryHolder>(prepared.Release(), nullptr), cfg);
            const TVector<ui32> expected{1, 3, 5, 1, 5, 5, 1, 5};
            for (ui32 stage = 0; stage < expected.size(); ++stage) {
                UNIT_ASSERT_VALUES_EQUAL(result.Count(0, stage), expected[stage]);
            }
            for (const ui32 source : {1, 3, 6}) {
                UNIT_ASSERT(result.OutputHashKinds.at(result.Key(0, source)).at(0) == EHashShuffleFuncType::HashV1);
            }
            AssertNoCrossNodeCopyChannels(result);
        }
    }

    Y_UNIT_TEST_F(MultipleMapInputsPreserveInputlessProducerAndTransformChain, TKqpTasksGraphBuildFixture<4>) {
        auto prepared = MakeHolder<NKikimrKqp::TPreparedQuery>();
        auto& tx = *prepared->MutablePhysicalQuery()->AddTransactions();
        tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
        for (ui32 stage = 0; stage < 6; ++stage) {
            tx.AddStages()->SetOutputsCount(1);
        }
        tx.MutableStages(0)->SetOutputsCount(3);
        const auto connect = [&](ui32 source, ui32 target, ui32 output = 0) -> NKqpProto::TKqpPhyConnection& {
            auto& stage = *tx.MutableStages(target);
            auto& edge = *stage.AddInputs();
            edge.SetStageIndex(source);
            edge.SetOutputIndex(output);
            edge.SetInputIndex(stage.InputsSize() - 1);
            return edge;
        };
        tx.MutableStages(1)->SetTaskCount(2);
        tx.MutableStages(4)->SetTaskCount(8);
        auto& table = *tx.AddTables();
        table.SetKind(NKqpProto::TABLE_KIND_DS);
        table.MutableId()->SetPath("/Root/SequenceTarget");
        table.MutableId()->SetOwnerId(1);
        table.MutableId()->SetTableId(2);
        connect(0, 1, 0).MutableHashShuffle()->MutableHashV1();
        connect(1, 2).MutableSequencer()->MutableTable()->CopyFrom(table.GetId());
        connect(2, 3).MutableSequencer()->MutableTable()->CopyFrom(table.GetId());
        connect(0, 4, 1).MutableHashShuffle()->MutableHashV1();
        for (const ui32 source : {0, 3, 4}) {
            auto& map = *connect(source, 5, source == 0 ? 2 : 0).MutableMap();
            map.AddRepartitionKeyColumns("Key");
            map.AddRepartitionKeyColumnTypes(NScheme::NTypeIds::Uint64);
        }

        TBuildConfig cfg;
        cfg.ExtraNodeCount = 1;
        const auto result = BuildTasks(std::make_shared<TPreparedQueryHolder>(prepared.Release(), nullptr), cfg);
        const TVector<ui32> expected{1, 2, 2, 2, 8, 8};
        for (ui32 stage = 0; stage < expected.size(); ++stage) {
            UNIT_ASSERT_VALUES_EQUAL(result.Count(0, stage), expected[stage]);
        }
        UNIT_ASSERT(result.OutputHashKinds.at(result.Key(0, 0)).at(2) == EHashShuffleFuncType::HashV1);
        UNIT_ASSERT(result.OutputHashKinds.at(result.Key(0, 3)).at(0) == EHashShuffleFuncType::HashV1);
        UNIT_ASSERT(result.TasksPerStageNode.at(result.Key(0, 1)) == result.TasksPerStageNode.at(result.Key(0, 3)));
    }

    Y_UNIT_TEST_F(ReadRangesSourceScanTaskOverride, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/ScanOverride` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (STORE = ROW, UNIFORM_PARTITIONS = 16, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);
        )");
        TBuildConfig config;
        config.NodeCount = 4;
        const TString query = R"(
            PRAGMA ydb.OverridePlanner = @@[{"tx":0,"stage":0,"tasks":8}]@@;
            SELECT SUM(Value) FROM `/Root/ScanOverride` WITH (sampling_rate="0.5", sampling_seed="42");
        )";
        const auto checkScan = [&](const TString& sql, ui32 expectedTasks) {
            const auto dist = BuildTasks(sql, config);
            UNIT_ASSERT_VALUES_EQUAL(dist.ReadRangesSources.size(), 1);
            const auto& sources = dist.ReadRangesSources.at(dist.Key(0, 0));
            UNIT_ASSERT_VALUES_EQUAL(sources.size(), expectedTasks);
            const auto histogram = dist.NodeHistogram(0, 0);
            UNIT_ASSERT_VALUES_EQUAL(histogram.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(histogram.at(expectedTasks / config.NodeCount), config.NodeCount);

            THashSet<TString> ranges;
            for (const auto& source : sources) {
                for (const auto& range : source.GetRanges().GetKeyRanges()) {
                    UNIT_ASSERT(ranges.insert(range.SerializeAsString()).second);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 16);
        };
        checkScan(query, 8);
        checkScan(TStringBuilder() << "PRAGMA ydb.MaxTasksPerStage = \"4\";\n" << query, 4);
    }

    Y_UNIT_TEST_F(OrdinaryReadRangesSourceScanTaskOverride, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/ScanOverride` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (STORE = ROW, UNIFORM_PARTITIONS = 16, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);
        )");
        TBuildConfig config;
        config.NodeCount = 3;
        config.CollectReadRangesSources = true;
        const auto dist = BuildTasks(R"(
            PRAGMA ydb.OverridePlanner = @@[{"tx":0,"stage":0,"tasks":8}]@@;
            PRAGMA ydb.MaxTasksPerStage = "5";
            SELECT SUM(Value) FROM `/Root/ScanOverride`;
        )", config);

        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), 5);
        const auto histogram = dist.NodeHistogram(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(histogram.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(histogram.at(1), 1);
        UNIT_ASSERT_VALUES_EQUAL(histogram.at(2), 2);

        const auto& sources = dist.ReadRangesSources.at(dist.Key(0, 0));
        UNIT_ASSERT_VALUES_EQUAL(sources.size(), 5);
        THashSet<TString> ranges;
        for (const auto& source : sources) {
            UNIT_ASSERT(!source.HasSampling());
            UNIT_ASSERT(source.GetRanges().KeyRangesSize() > 0);
            for (const auto& range : source.GetRanges().GetKeyRanges()) {
                UNIT_ASSERT(ranges.insert(range.SerializeAsString()).second);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 16);
    }

    Y_UNIT_TEST_F(SamplingBudgetAcrossNodes, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/Sampled` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 32, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 32);
        )");
        TBuildConfig config;
        config.NodeCount = 32;
        const auto dist = BuildTasks(R"(
            SELECT SUM(Value) FROM `/Root/Sampled`
            WITH (sampling_rate="0.5", sampling_seed="42", sampling_memtable_stride="16");
        )", config);

        UNIT_ASSERT_VALUES_EQUAL(dist.ReadRangesSources.size(), 1);
        const auto& [stageId, sources] = *dist.ReadRangesSources.begin();
        UNIT_ASSERT(sources.size() > 1);
        UNIT_ASSERT(sources.size() <= 12);
        UNIT_ASSERT(dist.TasksPerStageNode.at(stageId).size() > 1);
        ui64 slots = 0;
        ui32 ranges = 0;
        for (const auto& source : sources) {
            UNIT_ASSERT(source.GetMaxInFlightShards() > 0);
            slots += source.GetMaxInFlightShards();
            ranges += source.GetRanges().KeyRangesSize();
            UNIT_ASSERT_VALUES_EQUAL(source.GetSampling().GetRate(), 0.5);
            UNIT_ASSERT_VALUES_EQUAL(source.GetSampling().GetSeed(), 42);
            UNIT_ASSERT_VALUES_EQUAL(source.GetSampling().GetMemtableStride(), 16);
        }
        UNIT_ASSERT_VALUES_EQUAL(slots, 12);
        UNIT_ASSERT_VALUES_EQUAL(ranges, 32);
    }

    Y_UNIT_TEST_F(SamplingBudgetSharedBySources, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/SampledA` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 16, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);
            CREATE TABLE `/Root/SampledB` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 16, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);
        )");
        TBuildConfig config;
        config.NodeCount = 16;
        const auto dist = BuildTasks(R"(
            SELECT SUM(Value) FROM `/Root/SampledA` WITH (sampling_rate="0.5", sampling_seed="42")
            UNION ALL
            SELECT SUM(Value) FROM `/Root/SampledB` WITH (sampling_rate="0.5", sampling_seed="43");
        )", config);

        UNIT_ASSERT_VALUES_EQUAL(dist.ReadRangesSources.size(), 2);
        ui64 slots = 0;
        ui32 actors = 0;
        ui32 ranges = 0;
        for (const auto& [_, sources] : dist.ReadRangesSources) {
            UNIT_ASSERT(!sources.empty());
            actors += sources.size();
            for (const auto& source : sources) {
                UNIT_ASSERT(source.GetMaxInFlightShards() > 0);
                slots += source.GetMaxInFlightShards();
                ranges += source.GetRanges().KeyRangesSize();
            }
        }
        UNIT_ASSERT(actors <= 12);
        UNIT_ASSERT_VALUES_EQUAL(slots, 12);
        UNIT_ASSERT_VALUES_EQUAL(ranges, 32);
    }

    Y_UNIT_TEST_F(SamplingBudgetAllowsSplitChildren, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/Sampled` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 2, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )");
        const auto dist = BuildTasks(R"(
            SELECT SUM(Value) FROM `/Root/Sampled` WITH (sampling_rate="0.5", sampling_seed="42");
        )");

        UNIT_ASSERT_VALUES_EQUAL(dist.ReadRangesSources.size(), 1);
        const auto& sources = dist.ReadRangesSources.begin()->second;
        UNIT_ASSERT(!sources.empty());
        UNIT_ASSERT(sources.size() <= 2);
        ui64 slots = 0;
        for (const auto& source : sources) {
            UNIT_ASSERT(source.GetMaxInFlightShards() > 1);
            slots += source.GetMaxInFlightShards();
        }
        UNIT_ASSERT_VALUES_EQUAL(slots, 12);
    }

    Y_UNIT_TEST_F(MaxTasksPerStageLimitsHashShuffle, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/Shuffled` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 16, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);
        )");
        TBuildConfig config;
        config.NodeCount = 8;
        const TString query = R"(
            SELECT Value, COUNT(*) FROM `/Root/Shuffled` GROUP BY Value;
        )";
        constexpr ui32 maxTasksPerStage = 3;

        const auto unlimited = BuildTasks(query, config);
        UNIT_ASSERT_VALUES_EQUAL(unlimited.HashShuffleInputTasks.size(), 1);
        const auto& unlimitedStage = unlimited.HashShuffleInputTasks.begin()->first;
        UNIT_ASSERT_GT_C(unlimited.TasksPerStage.at(unlimitedStage), maxTasksPerStage,
            "without the pragma the shuffle stage must get more tasks, otherwise the limit is not checked");

        const auto limited = BuildTasks(TStringBuilder()
            << "PRAGMA ydb.MaxTasksPerStage = \"" << maxTasksPerStage << "\";" << query, config);
        AssertNoCrossNodeCopyChannels(limited);
        UNIT_ASSERT_VALUES_EQUAL(limited.UnplacedTasks, 0);
        UNIT_ASSERT_VALUES_EQUAL(limited.HashShuffleInputTasks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(limited.TasksPerStage.at(limited.HashShuffleInputTasks.begin()->first), maxTasksPerStage);
    }

    // The database has more nodes than the stage before HashShuffle has tasks (as with a streaming query reading a
    // topic with few partitions): the shuffle stage must not get a task on every node of the database.
    Y_UNIT_TEST_F(HashShuffleTasksLimitedByInputTasks, TKqpTasksGraphBuildFixture<4>) {
        Execute(R"(
            CREATE TABLE `/Root/Shuffled` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 4, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
        )");
        TBuildConfig config;
        config.NodeCount = 4;
        config.ExtraNodeCount = 12;
        const auto dist = BuildTasks(R"(
            SELECT Value, COUNT(*) FROM `/Root/Shuffled` GROUP BY Value;
        )", config);
        AssertNoCrossNodeCopyChannels(dist);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        UNIT_ASSERT_VALUES_EQUAL(dist.HashShuffleInputTasks.size(), 1);
        const auto& [stageId, inputTasks] = *dist.HashShuffleInputTasks.begin();
        UNIT_ASSERT_C(inputTasks > 0 && inputTasks < config.NodeCount + config.ExtraNodeCount,
            "input tasks " << inputTasks << " must be fewer than nodes, otherwise the case is not checked");
        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.at(stageId), inputTasks);
    }

    Y_UNIT_TEST_F(TpchQuery01, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            select
                l_returnflag,
                l_linestatus,
                sum(l_quantity) as sum_qty,
                sum(l_extendedprice) as sum_base_price,
                sum(l_extendedprice * ($z1_12 - l_discount)) as sum_disc_price,
                sum(l_extendedprice * ($z1_12 - l_discount) * ($z1_12 + l_tax)) as sum_charge,
                avg(l_quantity) as avg_qty,
                avg(l_extendedprice) as avg_price,
                avg(l_discount) as avg_disc,
                count(*) as count_order
            from
                `/Root/lineitem`
            where
                l_shipdate <= Date('1998-12-01') - Interval("P90D")
            group by
                l_returnflag,
                l_linestatus
            order by
                l_returnflag,
                l_linestatus;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), 780);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 1), 585);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 2), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {6, 60}, {7, 60} },
            /* stage 1 */ { {4, 15}, {5, 105} },
            /* stage 2 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery02, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $r = (
            select
                r_regionkey
            from
                `/Root/region`
            where
                r_name='EUROPE'
            );
            $n = (
            select
                n_name,
                n_nationkey
            from
                `/Root/nation` as n
            left semi join
                $r as r
            on
                n.n_regionkey = r.r_regionkey
            );
            $s1 = (
            select
  	    s_suppkey
            from
                `/Root/supplier` as s
            left semi join
                $n as n
            on
                s.s_nationkey = n.n_nationkey
            );
            $min_ps_supplycost = (
            select
                min(ps_supplycost) as min_ps_supplycost,
                ps.ps_partkey as ps_partkey
            from
                `/Root/partsupp` as ps
            left semi join
                $s1 as s
            on
                ps.ps_suppkey = s.s_suppkey
            group by
                ps.ps_partkey
            );
            $p = (
            select
                p_partkey,
                p_mfgr
            from
                `/Root/part`
            where
                p_size = 15
                and p_type like '%BRASS'
            );
            $ps = (
            select
                ps.ps_partkey as ps_partkey,
                p.p_mfgr as p_mfgr,
                ps.ps_supplycost as ps_supplycost,
                ps.ps_suppkey as ps_suppkey
            from
                `/Root/partsupp` as ps
            join
                $p as p
            on
                p.p_partkey = ps.ps_partkey
            );
            $s2 = (
            select
                s_acctbal,
                s_name,
                s_address,
                s_phone,
                s_comment,
                s_suppkey,
                n_name
            from
                `/Root/supplier` as s
            join
                $n as n
            on
                s.s_nationkey = n.n_nationkey
            );
            $jp =(
            select
                ps_partkey,
                ps_supplycost,
                p_mfgr,
                s_acctbal,
                s_name,
                s_address,
                s_phone,
                s_comment,
                n_name
            from
                $ps as ps
            join
                $s2 as s
            on
                ps.ps_suppkey = s.s_suppkey
            );
            select
                s_acctbal,
                s_name,
                n_name,
                jp.ps_partkey as p_partkey,
                p_mfgr,
                s_address,
                s_phone,
                s_comment
            from
                $jp as jp
            join
                $min_ps_supplycost as m
            on
                jp.ps_partkey = m.ps_partkey
            where
                min_ps_supplycost = ps_supplycost
            order by
                s_acctbal desc,
                n_name,
                s_name,
                p_partkey
            limit 100;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 12u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), 390);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 1), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 2), 3);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 3), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 4), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 5), 390);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 6), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 8), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 9), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 390);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 11), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage  0 */ { {3, 90}, {4, 30} },
            /* stage  1 */ { {2, 104}, {3, 16} },
            /* stage  2 */ { {3, 1} },
            /* stage  3 */ { {1, 1} },
            /* stage  4 */ { {1, 1} },
            /* stage  5 */ { {3, 90}, {4, 30} },
            /* stage  6 */ { {2, 104}, {3, 16} },
            /* stage  7 */ { {2, 104}, {3, 16} },
            /* stage  8 */ { {2, 104}, {3, 16} },
            /* stage  9 */ { {1, 1} },
            /* stage 10 */ { {2, 1}, {3, 84}, {4, 34} },
            /* stage 11 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery03, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $round = ($x,$y) -> {return $x;};
            $c = (
            select
                c_custkey
            from
                `/Root/customer`
            where
                c_mktsegment = 'BUILDING'
            );
            $o = (
            select
                o_orderdate,
                o_shippriority,
                o_orderkey
            from
                `/Root/orders` as o
            left semi join
                $c as c
            on
                c.c_custkey = o.o_custkey
            where
                o_orderdate < Date('1995-03-15')
            );
            $join2 = (
            select
                o.o_orderdate as o_orderdate,
                o.o_shippriority as o_shippriority,
                l.l_orderkey as l_orderkey,
                l.l_discount as l_discount,
                l.l_extendedprice as l_extendedprice
            from
                `/Root/lineitem` as l
            join
                $o as o
            on
                l.l_orderkey = o.o_orderkey
            where
                l_shipdate > Date('1995-03-15')
            );
            select
                l_orderkey,
                $round(sum(l_extendedprice * ($z1_12 - l_discount)), -3) as revenue,
                o_orderdate,
                o_shippriority
            from
                $join2
            group by
                l_orderkey,
                o_orderdate,
                o_shippriority
            order by
                revenue desc,
                o_orderdate,
                l_orderkey
            limit 10;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 1), 1200);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 5), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 6), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        const TVector<THashMap<ui32, ui32>> expected = { // index = stageId, value = {tasksOnNode -> nodeCount}
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {10, 120} },
            /* stage 2 */ { {2, 104}, {3, 16} }, // was: { {2, 105}, {3, 14}, {4, 1} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {1, 32}, {2, 56}, {3, 32} }, // was: { {1, 6}, {2, 108}, {3, 6} },
            /* stage 6 */ { {1, 1} },
        };
        AssertNodeDistribution(dist, 0, expected);
    }

    Y_UNIT_TEST_F(TpchQuery04, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $border = Date("1993-07-01");
            $o = (
            select
                o_orderpriority,
                o_orderkey
            from
                `/Root/orders`
            where
                o_orderdate >= $border
                and o_orderdate < DateTime::MakeDate(DateTime::ShiftMonths($border, 3))
            );
            $l = (
            select
                distinct l_orderkey
            from
                `/Root/lineitem`
            where
                l_commitdate < l_receiptdate
            );
            select
                o.o_orderpriority as o_orderpriority,
                count(*) as order_count
            from
                $o as o
            join
                $l as l
            on
                o.o_orderkey = l.l_orderkey
            group by
                o.o_orderpriority
            order by
                o_orderpriority;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 6u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 1), 570);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 2), 570);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 4), 71);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 5), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {4, 30}, {5, 90} },
            /* stage 2 */ { {4, 30}, {5, 90} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {1, 71} },
            /* stage 5 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery05, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $border = Date("1994-01-01");
            $j1 = (
            select
                n.n_name as n_name,
                n.n_nationkey as n_nationkey
            from
                `/Root/nation` as n
            join
                `/Root/region` as r
            on
                n.n_regionkey = r.r_regionkey
            where
                r_name = 'ASIA'
            );
            $j2 = (
            select
                j.n_name as n_name,
                j.n_nationkey as n_nationkey,
                s.s_suppkey as s_suppkey
            from
                `/Root/supplier` as s
            join
                $j1 as j
            on
                j.n_nationkey = s.s_nationkey
            );
            $j3 = (
            select
                j.n_name as n_name,
                j.n_nationkey as n_nationkey,
                l.l_extendedprice as l_extendedprice,
                l.l_discount as l_discount,
                l.l_orderkey as l_orderkey
            from
                `/Root/lineitem` as l
            join
                $j2 as j
            on
                l.l_suppkey = j.s_suppkey
            );
            $j4 = (
            select
                o.o_orderkey as o_orderkey,
                c.c_nationkey as c_nationkey
            from
                `/Root/orders` as o
            join
                `/Root/customer` as c
            on
                c.c_custkey = o.o_custkey
            where
                o.o_orderdate >= $border
                and o.o_orderdate < ($border + Interval("P365D"))
            );
            $j5 = (
            select
                j3.n_name as n_name,
                j3.l_extendedprice as l_extendedprice,
                j3.l_discount as l_discount
            from
                $j3 as j3
            join
                $j4 as j4
            on
                j3.n_nationkey = j4.c_nationkey
                and j3.l_orderkey = j4.o_orderkey
            );
            select
                n_name,
                sum(l_extendedprice * ($z1_12 - l_discount)) as revenue
            from
                $j5
            group by
                n_name
            order by
                revenue desc;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 11u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 930);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 7);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 9);
        // Stage 8 reuses the 256 customer partitions from stage 7.
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 232);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {7, 30}, {8, 90} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {7, 1} },
            /* stage 6 */ { {9, 1} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 104}, {3, 16} },
            /* stage 9 */ { {1, 30}, {2, 8}, {3, 62} },
            /* stage 10 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery06, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z0_0100001_12 = cast("0.0100001" as decimal(12,2));
            $z0_06_12 = cast("0.06" as decimal(12,2));
            $border = Date("1994-01-01");
            select
                sum(l_extendedprice * l_discount) as revenue
            from
                `/Root/lineitem`
            where
                l_shipdate >= $border
                and l_shipdate < ($border + Interval("P365D"))
                and l_discount between $z0_06_12 - $z0_0100001_12 and $z0_06_12 + $z0_0100001_12
                and l_quantity < 24;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 3840);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {32, 120} },
            /* stage 1 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery07, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $n = select n_name, n_nationkey from `/Root/nation` as n
                where n_name = 'FRANCE' or n_name = 'GERMANY';
            $l = select
                l_orderkey, l_suppkey,
                DateTime::GetYear(cast(l_shipdate as timestamp)) as l_year,
                l_extendedprice * ($z1_12 - l_discount) as volume
            from
                `/Root/lineitem` as l
            where
                l.l_shipdate between Date('1995-01-01') and Date('1996-12-31');
            $j1 = select
                n_name as supp_nation,
                s_suppkey
            from
                `/Root/supplier` as supplier
            join
                $n as n1
            on
                supplier.s_nationkey = n1.n_nationkey;
            $j2 = select
                n_name as cust_nation,
                c_custkey
            from
                `/Root/customer` as customer
            join
                $n as n2
            on
                customer.c_nationkey = n2.n_nationkey;
            $j3 = select
                cust_nation, o_orderkey
            from
                `/Root/orders` as orders
            join
                $j2 as customer
            on
                orders.o_custkey = customer.c_custkey;
            $j4 = select
                cust_nation,
                l_orderkey, l_suppkey,
                l_year,
                volume
            from
                $l as lineitem
            join
                $j3 as orders
            on
                lineitem.l_orderkey = orders.o_orderkey;
            $j5 = select
                supp_nation, cust_nation,
                l_year, volume
            from
                $j4 as lineitem
            join
                $j1 as supplier
            on
                lineitem.l_suppkey = supplier.s_suppkey
            where (supp_nation = 'FRANCE' and cust_nation = 'GERMANY')
                OR (supp_nation = 'GERMANY' and cust_nation = 'FRANCE');
            select
                supp_nation,
                cust_nation,
                l_year,
                sum(volume) as revenue
            from
                $j5 as shipping
            group by
                supp_nation,
                cust_nation,
                l_year
            order by
                supp_nation,
                cust_nation,
                l_year;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 825);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 6);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 165);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {6, 15}, {7, 105} },
            /* stage 2 */ { {6, 1} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {2, 104}, {3, 16} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {1, 23}, {2, 71} },
            /* stage 9 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery08, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z0_12 = cast(0 as decimal(12,2));
            $z1_12 = cast(1 as decimal(12,2));
            $join1 = (
            select
                l.l_extendedprice * ($z1_12 - l.l_discount) as volume,
                l.l_suppkey as l_suppkey,
                l.l_orderkey as l_orderkey
            from
                `/Root/part` as p
            join
                `/Root/lineitem` as l
            on
                p.p_partkey = l.l_partkey
            where
                p.p_type = 'ECONOMY ANODIZED STEEL'
            );
            $join2 = (
            select
                j.volume as volume,
                j.l_orderkey as l_orderkey,
                s.s_nationkey as s_nationkey
            from
                $join1 as j
            join
                `/Root/supplier` as s
            on
                s.s_suppkey = j.l_suppkey
            );
            $join3 = (
            select
                j.volume as volume,
                j.l_orderkey as l_orderkey,
                n.n_name as nation
            from
                $join2 as j
            join
                `/Root/nation` as n
            on
                n.n_nationkey = j.s_nationkey
            );
            $join4 = (
            select
                j.volume as volume,
                j.nation as nation,
                DateTime::GetYear(cast(o.o_orderdate as Timestamp)) as o_year,
                o.o_custkey as o_custkey
            from
                $join3 as j
            join
                `/Root/orders` as o
            on
                o.o_orderkey = j.l_orderkey
            where o_orderdate between Date('1995-01-01') and Date('1996-12-31')
            );
            $join5 = (
            select
                j.volume as volume,
                j.nation as nation,
                j.o_year as o_year,
                c.c_nationkey as c_nationkey
            from
                $join4 as j
            join
                `/Root/customer` as c
            on
                c.c_custkey = j.o_custkey
            );
            $join6 = (
            select
                j.volume as volume,
                j.nation as nation,
                j.o_year as o_year,
                n.n_regionkey as n_regionkey
            from
                $join5 as j
            join
                `/Root/nation` as n
            on
                n.n_nationkey = j.c_nationkey
            );
            $join7 = (
            select
                j.volume as volume,
                j.nation as nation,
                j.o_year as o_year
            from
                $join6 as j
            join
                `/Root/region` as r
            on
                r.r_regionkey = j.n_regionkey
            where
                r.r_name = 'AMERICA'
            );
            select
                o_year,
                sum(case
                    when nation = 'BRAZIL' then volume
                    else $z0_12
                end) / sum(volume) as mkt_share
            from
                $join7 as all_nations
            group by
                o_year
            order by
                o_year;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 14u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 720);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 6);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 11), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 12), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 13), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {6, 120} },
            /* stage 2 */ { {1, 1} },
            /* stage 3 */ { {6, 1} },
            /* stage 4 */ { {1, 1} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {2, 104}, {3, 16} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 104}, {3, 16} },
            /* stage 9 */ { {2, 104}, {3, 16} },
            /* stage 10 */ { {2, 104}, {3, 16} },
            /* stage 11 */ { {2, 104}, {3, 16} },
            /* stage 12 */ { {1, 52}, {2, 13}, {3, 54} },
            /* stage 13 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery09, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $p = (select p_partkey, p_name
            from
                `/Root/part`
            where p_name like '%green%');
            $j1 = (select ps_partkey, ps_suppkey, ps_supplycost
            from
                `/Root/partsupp` as ps
            join $p as p
            on ps.ps_partkey = p.p_partkey);
            $j2 = (select l_suppkey, l_partkey, l_orderkey, l_extendedprice, l_discount, ps_supplycost, l_quantity
            from
                `/Root/lineitem` as l
            join $j1 as j
            on l.l_suppkey = j.ps_suppkey AND l.l_partkey = j.ps_partkey);
            $j3 = (select l_orderkey, s_nationkey, l_extendedprice, l_discount, ps_supplycost, l_quantity
            from
                `/Root/supplier` as s
            join $j2 as j
            on j.l_suppkey = s.s_suppkey);
            $j4 = (select o_orderdate, l_extendedprice, l_discount, ps_supplycost, l_quantity, s_nationkey
            from
                `/Root/orders` as o
            join $j3 as j
            on o.o_orderkey = j.l_orderkey);
            $j5 = (select n_name, o_orderdate, l_extendedprice, l_discount, ps_supplycost, l_quantity
            from
                `/Root/nation` as n
            join $j4 as j
            on j.s_nationkey = n.n_nationkey
            );
            $profit = (select
                n_name as nation,
                DateTime::GetYear(cast(o_orderdate as timestamp)) as o_year,
                l_extendedprice * ($z1_12 - l_discount) - ps_supplycost * l_quantity as amount
            from $j5);
            select
                nation,
                o_year,
                sum(amount) as sum_profit
            from $profit
            group by
                nation,
                o_year
            order by
                nation,
                o_year desc;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 13u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 600);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 600);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 600);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 1);
        // Stage 8 joins lineitem using stage 7's partitioning by supplier.
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 11), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 12), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {5, 120} },
            /* stage 1 */ { {5, 120} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {1, 1} },
            /* stage 5 */ { {5, 120} },
            /* stage 6 */ { {1, 1} },
            /* stage 7 */ { {1, 16}, {2, 88}, {3, 16} },
            /* stage 8 */ { {1, 16}, {2, 88}, {3, 16} },
            /* stage 9 */ { {2, 104}, {3, 16} },
            /* stage 10 */ { {2, 104}, {3, 16} },
            /* stage 11 */ { {1, 33}, {2, 54}, {3, 33} },
            /* stage 12 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery10, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $border = Date("1993-10-01");
            $join1 = (
            select
                c.c_custkey as c_custkey,
                c.c_name as c_name,
                c.c_acctbal as c_acctbal,
                c.c_address as c_address,
                c.c_phone as c_phone,
                c.c_comment as c_comment,
                c.c_nationkey as c_nationkey,
                o.o_orderkey as o_orderkey
            from
                `/Root/customer` as c
            join
                `/Root/orders` as o
            on
                c.c_custkey = o.o_custkey
            where
                o.o_orderdate >= $border
                and o.o_orderdate < ($border + Interval("P92D"))
            );
            $join2 = (
            select
                j.c_custkey as c_custkey,
                j.c_name as c_name,
                j.c_acctbal as c_acctbal,
                j.c_address as c_address,
                j.c_phone as c_phone,
                j.c_comment as c_comment,
                j.c_nationkey as c_nationkey,
                l.l_extendedprice as l_extendedprice,
                l.l_discount as l_discount
            from
                $join1 as j
            join
                `/Root/lineitem` as l
            on
                l.l_orderkey = j.o_orderkey
            where
                l.l_returnflag = 'R'
            );
            $join3 = (
            select
                j.c_custkey as c_custkey,
                j.c_name as c_name,
                j.c_acctbal as c_acctbal,
                j.c_address as c_address,
                j.c_phone as c_phone,
                j.c_comment as c_comment,
                j.c_nationkey as c_nationkey,
                j.l_extendedprice as l_extendedprice,
                j.l_discount as l_discount,
                n.n_name as n_name
            from
                $join2 as j
            join
                `/Root/nation` as n
            on
                n.n_nationkey = j.c_nationkey
            );
            select
                c_custkey,
                c_name,
                sum(l_extendedprice * ($z1_12 - l_discount)) as revenue,
                c_acctbal,
                n_name,
                c_address,
                c_phone,
                c_comment
            from
                $join3
            group by
                c_custkey,
                c_name,
                c_acctbal,
                c_phone,
                n_name,
                c_address,
                c_comment
            order by
                revenue desc
            limit 20;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 8u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1162);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 9);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 232);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {9, 38}, {10, 82} },
            /* stage 2 */ { {9, 1} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {2, 29}, {3, 58} },
            /* stage 7 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery11, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $scale_factor = cast('10000' as decimal(35,2));
            $j1 = (
            select
                s.s_suppkey as s_suppkey
            from
                `/Root/supplier` as s
            join
                `/Root/nation` as n
            on
                n.n_nationkey = s.s_nationkey
            where
                n.n_name = 'GERMANY'
            );
            $j2 = (
            select
                ps.ps_partkey as ps_partkey,
                ps.ps_supplycost as ps_supplycost,
                ps.ps_availqty as ps_availqty
            from
                `/Root/partsupp` as ps
            join
                $j1 as j
            on
                ps.ps_suppkey = j.s_suppkey
            );
            $threshold = (
            select
                sum(ps_supplycost * ps_availqty) / 10000 / $scale_factor as threshold
            from
                $j2
            );
            $values = (
            select
                ps_partkey,
                sum(ps_supplycost * ps_availqty) as value
            from
                $j2
            group by
                ps_partkey
            );
            select
                v.ps_partkey as ps_partkey,
                v.value as value
            from
                $values as v
            cross join
                $threshold as t
            where
                v.value > t.threshold
            order by
                value desc;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 11u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 705);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 5);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  0), 705);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  1), 5);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  4), 88);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  5), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {5, 15}, {6, 105} },
            /* stage 1 */ { {5, 1} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {1, 1} },
        });
        AssertNodeDistribution(dist, 1, {
            /* stage 5 */ { {5, 15}, {6, 105} },
            /* stage 6 */ { {5, 1} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 104}, {3, 16} },
            /* stage 9 */ { {1, 88} },
            /* stage 10 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery12, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $join = (
                select
                    l.l_shipmode as l_shipmode,
                    o.o_orderpriority as o_orderpriority,
                    l.l_commitdate as l_commitdate,
                    l.l_shipdate as l_shipdate,
                    l.l_receiptdate as l_receiptdate
                from
                    `/Root/orders` as o
                    join `/Root/lineitem` as l
                    on o.o_orderkey = l.l_orderkey
            );
            $border = Date("1994-01-01");
            select
                l_shipmode,
                sum(case
                    when o_orderpriority = '1-URGENT'
                        or o_orderpriority = '2-HIGH'
                        then 1
                    else 0
                end) as high_line_count,
                sum(case
                    when o_orderpriority <> '1-URGENT'
                        and o_orderpriority <> '2-HIGH'
                        then 1
                    else 0
                end) as low_line_count
            from $join
            where
                (l_shipmode = 'MAIL' or l_shipmode = 'SHIP')
                and l_commitdate < l_receiptdate
                and l_shipdate < l_commitdate
                and l_receiptdate >= $border
                and l_receiptdate < ($border + Interval("P365D"))
            group by
                l_shipmode
            order by
                l_shipmode;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 1560);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 195);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {13, 120} },
            /* stage 1 */ { {2, 104}, {3, 16} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 45}, {2, 75} },
            /* stage 4 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery13, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $orders = (
                select
                    o_orderkey,
                    o_custkey
                from
                    `/Root/orders`
                where
                    o_comment NOT LIKE "%special%requests%"
            );
            select
                c_count as c_count,
                count(*) as custdist
            from
                (
                    select
                        c.c_custkey as c_custkey,
                        count(o.o_orderkey) as c_count
                    from
                        `/Root/customer` as c left outer join $orders as o on
                            c.c_custkey = o.o_custkey
                    group by
                        c.c_custkey
                ) as c_orders
            group by
                c_count
            order by
                custdist desc,
                c_count desc;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 6u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1440);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 180);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 180);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {12, 120} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 60}, {2, 60} },
            /* stage 4 */ { {1, 60}, {2, 60} },
            /* stage 5 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery14, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z100_35 = cast(100 as decimal(35,2));
            $z0_12 = cast(0 as decimal(12,2));
            $z1_12 = cast(1 as decimal(12,2));
            $border = Date("1995-09-01");
            select
                $z100_35 * sum(case
                    when p.p_type like 'PROMO%'
                        then l.l_extendedprice * ($z1_12 - l.l_discount)
                    else $z0_12
                end) / sum(l.l_extendedprice * ($z1_12 - l.l_discount)) as promo_revenue
            from
                `/Root/lineitem` as l
            join
                `/Root/part` as p
            on
                l.l_partkey = p.p_partkey
            where
                l.l_shipdate >= $border
                and l.l_shipdate < ($border + Interval("P30D"));
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 5u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1680);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  0), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {14, 120} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 1} },
        });
        AssertNodeDistribution(dist, 1, {
            /* stage 4 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery15, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            $round = ($x,$y) -> {return $x;};
            $border = Date("1996-01-01");
            $revenue0 = (
                select
                    l_suppkey as supplier_no,
                    $round(sum(l_extendedprice * ($z1_12 - l_discount)), -8) as total_revenue
                from
                    `/Root/lineitem`
                where
                    l_shipdate  >= $border
                    and l_shipdate < ($border + Interval("P91D"))
                group by
                    l_suppkey
            );
            $max_revenue = (
            select
                max(total_revenue) as max_revenue
            from
                $revenue0
            );
            $join1 = (
            select
                s.s_suppkey as s_suppkey,
                s.s_name as s_name,
                s.s_address as s_address,
                s.s_phone as s_phone,
                r.total_revenue as total_revenue
            from
                `/Root/supplier` as s
            join
                $revenue0 as r
            on
                s.s_suppkey = r.supplier_no
            );
            select
                j.s_suppkey as s_suppkey,
                j.s_name as s_name,
                j.s_address as s_address,
                j.s_phone as s_phone,
                j.total_revenue as total_revenue
            from
                $join1 as j
            join
                $max_revenue as m
            on
                j.total_revenue = m.max_revenue
            order by
                s_suppkey;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 10u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 690);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 517);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  0), 215);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  1), 215);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  2), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  3), 215);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  6), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {5, 30}, {6, 90} },
            /* stage 1 */ { {4, 83}, {5, 37} },
            /* stage 2 */ { {1, 1} },
        });
        AssertNodeDistribution(dist, 1, {
            /* stage 3 */ { {1, 25}, {2, 95} },
            /* stage 4 */ { {1, 25}, {2, 95} },
            /* stage 5 */ { {1, 1} },
            /* stage 6 */ { {1, 25}, {2, 95} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 104}, {3, 16} },
            /* stage 9 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery16, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $p = (
            select
                p.p_brand as p_brand,
                p.p_type as p_type,
                p.p_size as p_size,
                ps.ps_suppkey as ps_suppkey
            from
                `/Root/part` as p
            join
                `/Root/partsupp` as ps
            on
                p.p_partkey = ps.ps_partkey
            where
                p.p_brand <> 'Brand#45'
                and p.p_type not like 'MEDIUM POLISHED%'
                and (p.p_size = 49 or p.p_size = 14 or p.p_size = 23 or p.p_size = 45 or p.p_size = 19 or p.p_size = 3 or p.p_size = 36 or p.p_size = 9)
            );
            $s = (
            select
                s_suppkey
            from
                `/Root/supplier`
            where
                s_comment like "%Customer%Complaints%"
            );
            $j = (
            select
                p.p_brand as p_brand,
                p.p_type as p_type,
                p.p_size as p_size,
                p.ps_suppkey as ps_suppkey
            from
                $p as p
            left only join
                $s as s
            on
                p.ps_suppkey = s.s_suppkey
            );
            select
                j.p_brand as p_brand,
                j.p_type as p_type,
                j.p_size as p_size,
                count(distinct j.ps_suppkey) as supplier_cnt
            from
                $j as j
            group by
                j.p_brand,
                j.p_type,
                j.p_size
            order by
                supplier_cnt desc,
                p_brand,
                p_type,
                p_size
            ;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 8u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 1200);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {10, 120} },
            /* stage 1 */ { {2, 104}, {3, 16} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {1, 32}, {2, 56}, {3, 32} },
            /* stage 6 */ { {2, 120} },
            /* stage 7 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery17, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z7_35 = cast("7." as decimal(35,2));
            $z0_2_12 = cast("0.2" as decimal(12,2));
            $p = select p_partkey from `/Root/part`
            where
                p_brand = 'Brand#23'
                and p_container = 'MED BOX'
            ;
            $threshold = (
            select
                $z0_2_12 * avg(l_quantity) as threshold,
                l.l_partkey as l_partkey
            from
                `/Root/lineitem` as l
            left semi join
                $p as p
            on
                p.p_partkey = l.l_partkey
            group by
                l.l_partkey
            );
            $l = select l.l_partkey as l_partkey, l.l_quantity as l_quantity, l.l_extendedprice as l_extendedprice
            from
                `/Root/lineitem` as l
            join
                $p as p
            on
                p.p_partkey = l.l_partkey;
            select
                sum(l.l_extendedprice) / $z7_35 as avg_yearly
            from
                $l as l
            join
                $threshold as t
            on
                t.l_partkey = l.l_partkey
            where
                l.l_quantity < t.threshold;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 8u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 240);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  0), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {2, 104}, {3, 16} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 1}, {2, 22}, {3, 65} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {1, 1} },
        });
        AssertNodeDistribution(dist, 1, {
            /* stage 7 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery18, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $in = (
            select
                l_orderkey,
                sum(l_quantity) as sum_l_quantity
            from
                `/Root/lineitem`
            group by
                l_orderkey having
                    sum(l_quantity) > 300
            );
            $join1 = (
            select
                c.c_name as c_name,
                c.c_custkey as c_custkey,
                o.o_orderkey as o_orderkey,
                o.o_orderdate as o_orderdate,
                o.o_totalprice as o_totalprice
            from
                `/Root/customer` as c
            join
                `/Root/orders` as o
            on
                c.c_custkey = o.o_custkey
            );
            select
                j.c_name as c_name,
                j.c_custkey as c_custkey,
                j.o_orderkey as o_orderkey,
                j.o_orderdate as o_orderdate,
                j.o_totalprice as o_totalprice,
                sum(i.sum_l_quantity) as sum_l_quantity
            from
                $join1 as j
            join
                $in as i
            on
                i.l_orderkey = j.o_orderkey
            group by
                j.c_name,
                j.c_custkey,
                j.o_orderkey,
                j.o_orderdate,
                j.o_totalprice
            order by
                o_totalprice desc,
                o_orderdate,
                o_orderkey
            limit 100;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 8u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 487);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 487);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 97);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {4, 113}, {5, 7} },
            /* stage 2 */ { {3, 32}, {4, 49}, {5, 39} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {1, 97} },
            /* stage 7 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery19, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z1_12 = cast(1 as decimal(12,2));
            select
                sum(l.l_extendedprice* ($z1_12 - l.l_discount)) as revenue
            from
                `/Root/lineitem` as l
            join
                `/Root/part` as p
            on
                p.p_partkey = l.l_partkey
            where
                (
                    p.p_brand = 'Brand#12'
                    and (p.p_container = 'SM CASE' or p.p_container = 'SM BOX' or p.p_container = 'SM PACK' or p.p_container = 'SM PKG')
                    and l.l_quantity >= 1 and l.l_quantity <= 1 + 10
                    and p.p_size between 1 and 5
                    and (l.l_shipmode = 'AIR' or l.l_shipmode = 'AIR REG')
                    and l.l_shipinstruct = 'DELIVER IN PERSON'
                )
                or
                (
                    p.p_brand = 'Brand#23'
                    and (p.p_container = 'MED BAG' or p.p_container = 'MED BOX' or p.p_container = 'MED PKG' or p.p_container = 'MED PACK')
                    and l.l_quantity >= 10 and l.l_quantity <= 10 + 10
                    and p.p_size between 1 and 10
                    and (l.l_shipmode = 'AIR' or l.l_shipmode = 'AIR REG')
                    and l.l_shipinstruct = 'DELIVER IN PERSON'
                )
                or
                (
                    p.p_brand = 'Brand#34'
                    and (p.p_container = 'LG CASE' or p.p_container = 'LG BOX' or p.p_container = 'LG PACK' or p.p_container = 'LG PKG')
                    and l.l_quantity >= 20 and l.l_quantity <= 20 + 10
                    and p.p_size between 1 and 15
                    and (l.l_shipmode = 'AIR' or l.l_shipmode = 'AIR REG')
                    and l.l_shipinstruct = 'DELIVER IN PERSON'
                );
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1680);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {14, 120} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery20, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z0_5_35 = cast("0.5" as decimal(35,2));
            $border = Date("1994-01-01");
            $threshold = (
            select
                $z0_5_35 * sum(l_quantity) as threshold,
                l_partkey as l_partkey,
                l_suppkey as l_suppkey
            from
                `/Root/lineitem`
            where
                l_shipdate >= $border
                and l_shipdate < ($border + Interval("P365D"))
            group by
                l_partkey, l_suppkey
            );
            $parts = (
            select
                p_partkey
            from
                `/Root/part`
            where
                p_name like 'forest%'
            );
            $join1 = (
            select
                ps.ps_suppkey as ps_suppkey,
                ps.ps_availqty as ps_availqty,
                ps.ps_partkey as ps_partkey
            from
                `/Root/partsupp` as ps
            join any
                $parts as p
            on
                ps.ps_partkey = p.p_partkey
            );
            $join2 = (
            select
                distinct(j.ps_suppkey) as ps_suppkey
            from
                $join1 as j
            join any
                $threshold as t
            on
                j.ps_partkey = t.l_partkey and j.ps_suppkey = t.l_suppkey
            where
                j.ps_availqty > t.threshold
            );
            $join3 = (
            select
                j.ps_suppkey as ps_suppkey,
                s.s_name as s_name,
                s.s_address as s_address,
                s.s_nationkey as s_nationkey
            from
                $join2 as j
            join any
                `/Root/supplier` as s
            on
                j.ps_suppkey = s.s_suppkey
            );
            select
                j.s_name as s_name,
                j.s_address as s_address
            from
                $join3 as j
            join
                `/Root/nation` as n
            on
                j.s_nationkey = n.n_nationkey
            where
                n.n_name = 'CANADA'
            order by
                s_name;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 11u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 315);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 315);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 315);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 315);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 315);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 2);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 45}, {3, 75} },
            /* stage 1 */ { {1, 1}, {2, 43}, {3, 76} },
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {2, 45}, {3, 75} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {1, 1}, {2, 43}, {3, 76} },
            /* stage 6 */ { {2, 45}, {3, 75} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 1} },
            /* stage 9 */ { {2, 104}, {3, 16} },
            /* stage 10 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery20ScanTaskOverride, TKqpTasksGraphTpchFixture) {
        const TString overrideQuery = R"(
            PRAGMA ydb.OverridePlanner = @@[{"tx":0,"stage":0,"tasks":251}]@@;
            $z0_5_35 = cast("0.5" as decimal(35,2));
            $border = Date("1994-01-01");
            $threshold = (
            select
                $z0_5_35 * sum(l_quantity) as threshold,
                l_partkey as l_partkey,
                l_suppkey as l_suppkey
            from
                `/Root/lineitem`
            where
                l_shipdate >= $border
                and l_shipdate < ($border + Interval("P365D"))
            group by
                l_partkey, l_suppkey
            );
            $parts = (
            select
                p_partkey
            from
                `/Root/part`
            where
                p_name like 'forest%'
            );
            $join1 = (
            select
                ps.ps_suppkey as ps_suppkey,
                ps.ps_availqty as ps_availqty,
                ps.ps_partkey as ps_partkey
            from
                `/Root/partsupp` as ps
            join any
                $parts as p
            on
                ps.ps_partkey = p.p_partkey
            );
            $join2 = (
            select
                distinct(j.ps_suppkey) as ps_suppkey
            from
                $join1 as j
            join any
                $threshold as t
            on
                j.ps_partkey = t.l_partkey and j.ps_suppkey = t.l_suppkey
            where
                j.ps_availqty > t.threshold
            );
            $join3 = (
            select
                j.ps_suppkey as ps_suppkey,
                s.s_name as s_name,
                s.s_address as s_address,
                s.s_nationkey as s_nationkey
            from
                $join2 as j
            join any
                `/Root/supplier` as s
            on
                j.ps_suppkey = s.s_suppkey
            );
            select
                j.s_name as s_name,
                j.s_address as s_address
            from
                $join3 as j
            join
                `/Root/nation` as n
            on
                j.s_nationkey = n.n_nationkey
            where
                n.n_name = 'CANADA'
            order by
                s_name;
        )";
        const auto checkScan = [&](const TString& query, ui32 expected) {
            const auto distribution = BuildTasks(query);
            UNIT_ASSERT_VALUES_EQUAL(distribution.Count(0, 0), expected);
            const auto histogram = distribution.NodeHistogram(0, 0);
            const ui32 perNode = expected / NODE_COUNT;
            const ui32 remainder = expected % NODE_COUNT;
            UNIT_ASSERT_VALUES_EQUAL(histogram.at(perNode), NODE_COUNT - remainder);
            UNIT_ASSERT_VALUES_EQUAL(histogram.at(perNode + 1), remainder);
        };
        checkScan(overrideQuery, 251);
        checkScan(TStringBuilder() << "PRAGMA ydb.MaxTasksPerStage = \"230\";\n" << overrideQuery, 230);
    }

    Y_UNIT_TEST_F(TpchQuery21, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $n = select n_nationkey from `/Root/nation`
            where n_name = 'SAUDI ARABIA';
            $s = select s_name, s_suppkey from `/Root/supplier` as supplier
            join $n as nation
            on supplier.s_nationkey = nation.n_nationkey;
            $l = select l_suppkey, l_orderkey from `/Root/lineitem`
            where l_receiptdate > l_commitdate;
            $j1 = select s_name, l_suppkey, l_orderkey from $l as l1
            join $s as supplier
            on l1.l_suppkey = supplier.s_suppkey;
            $j2 = select l1.l_orderkey as l_orderkey, l1.l_suppkey as l_suppkey, l1.s_name as s_name, l2.l_receiptdate as l_receiptdate, l2.l_commitdate as l_commitdate from $j1 as l1
            join `/Root/lineitem` as l2
            on l1.l_orderkey = l2.l_orderkey
            where l2.l_suppkey <> l1.l_suppkey;
            $j2_1 = select s_name, l1.l_suppkey as l_suppkey, l1.l_orderkey as l_orderkey from $j1 as l1
            left semi join $j2 as l2
            on l1.l_orderkey = l2.l_orderkey;
            $j2_2 = select l_orderkey from $j2 where l_receiptdate > l_commitdate;
            $j3 = select s_name, l_suppkey, l_orderkey from $j2_1 as l1
            left only join $j2_2 as l3
            on l1.l_orderkey = l3.l_orderkey;
            $j4 = select s_name from $j3 as l1
            join `/Root/orders` as orders
            on orders.o_orderkey = l1.l_orderkey
            where o_orderstatus = 'F';
            select s_name,
                count(*) as numwait from $j4
            group by
                s_name
            order by
                numwait desc,
                s_name
            limit 100;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 11u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 225);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 270);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 270);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 270);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {1, 15}, {2, 105} },
            /* stage 2 */ { {1, 1} },
            /* stage 3 */ { {2, 104}, {3, 16} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 104}, {3, 16} },
            /* stage 6 */ { {2, 90}, {3, 30} },
            /* stage 7 */ { {2, 104}, {3, 16} },
            /* stage 8 */ { {2, 90}, {3, 30} },
            /* stage 9 */ { {2, 90}, {3, 30} },
            /* stage 10 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(TpchQuery22, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $z0_12 = cast(0 as decimal(12,2));
            $customers = (
            select
                c_acctbal,
                c_custkey,
                Substring(CAST(c_phone AS STRING), 0u, 2u) as cntrycode
            from
                `/Root/customer`
            );
            $c = (
            select
                c_acctbal,
                c_custkey,
                cntrycode
            from
                $customers
            where
                cntrycode = '13' or cntrycode = '31' or cntrycode = '23' or cntrycode = '29' or cntrycode = '30' or cntrycode = '18' or cntrycode = '17'
            );
            $avg = (
            select
                avg(c_acctbal) as a
            from
                $c
            where
                c_acctbal > $z0_12
            );
            $join1 = (
            select
                c.c_acctbal as c_acctbal,
                c.c_custkey as c_custkey,
                c.cntrycode as cntrycode
            from
                $c as c
            cross join
                $avg as a
            where
                c.c_acctbal > a.a
            );
            $join2 = (
            select
                j.cntrycode as cntrycode,
                c_custkey,
                j.c_acctbal as c_acctbal
            from
                $join1 as j
            left only join
                `/Root/orders` as o
            on
                o.o_custkey = j.c_custkey
            );
            select
                cntrycode,
                count(*) as numcust,
                sum(c_acctbal) as totacctbal
            from
                $join2 as custsale
            group by
                cntrycode
            order by
                cntrycode;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 9u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 1110);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  1), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  2), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  3), 346);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  4), 416);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  5), 416);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(1,  6), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {9, 90}, {10, 30} },
            /* stage 1 */ { {1, 1} },
        });
        AssertNodeDistribution(dist, 1, {
            /* stage 2 */ { {2, 104}, {3, 16} },
            /* stage 3 */ { {1, 1} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {2, 14}, {3, 106} },
            /* stage 6 */ { {3, 64}, {4, 56} },
            /* stage 7 */ { {3, 64}, {4, 56} },
            /* stage 8 */ { {1, 1} },
        });
    }

    Y_UNIT_TEST_F(CustomQuery01, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            $step1 = (
                SELECT
                    l.l_orderkey  AS l_orderkey,
                    l.l_suppkey   AS l_suppkey,
                    l.l_partkey   AS l_partkey,
                    SUM(CAST(l.l_extendedprice AS Double) * (1.0 - CAST(l.l_discount AS Double))) AS line_revenue,
                    SUM(CAST(l.l_quantity AS Double)) AS line_qty
                FROM `/Root/lineitem` AS l
                WHERE l.l_shipdate >= Date("1993-01-01")
                AND l.l_shipdate <  Date("1997-01-01")
                GROUP BY l.l_orderkey, l.l_suppkey, l.l_partkey
            );

            $step2 = (
                SELECT
                    s1.l_suppkey  AS l_suppkey,
                    s1.l_partkey  AS l_partkey,
                    o.o_custkey   AS o_custkey,
                    SUM(s1.line_revenue) AS supp_cust_revenue,
                    COUNT(DISTINCT s1.l_orderkey) AS supp_cust_orders
                FROM $step1 AS s1
                INNER JOIN `/Root/orders` AS o
                    ON s1.l_orderkey = o.o_orderkey
                GROUP BY s1.l_suppkey, s1.l_partkey, o.o_custkey
            );

            $step3 = (
                SELECT
                    s2.l_suppkey     AS l_suppkey,
                    c.c_nationkey    AS cust_nationkey,
                    SUM(s2.supp_cust_revenue)      AS supp_nation_revenue,
                    SUM(CAST(s2.supp_cust_orders AS Int64)) AS supp_nation_orders,
                    COUNT(DISTINCT c.c_custkey)    AS unique_customers
                FROM $step2 AS s2
                INNER JOIN `/Root/customer` AS c
                    ON s2.o_custkey = c.c_custkey
                GROUP BY s2.l_suppkey, c.c_nationkey
            );

            $step4 = (
                SELECT
                    s.s_nationkey     AS supp_nationkey,
                    s3.cust_nationkey AS cust_nationkey,
                    SUM(s3.supp_nation_revenue)        AS bilateral_revenue,
                    SUM(CAST(s3.unique_customers AS Int64)) AS bilateral_customers,
                    COUNT(DISTINCT s.s_suppkey)        AS bilateral_suppliers
                FROM $step3 AS s3
                INNER JOIN `/Root/supplier` AS s
                    ON s3.l_suppkey = s.s_suppkey
                GROUP BY s.s_nationkey, s3.cust_nationkey
            );

            $step5_supp = (
                SELECT
                    t.supp_nationkey           AS supp_nationkey,
                    SUM(t.bilateral_revenue)   AS total_export,
                    SUM(CAST(t.bilateral_suppliers AS Int64)) AS total_suppliers
                FROM $step4 AS t
                GROUP BY t.supp_nationkey
            );

            $step5_cust = (
                SELECT
                    t.cust_nationkey            AS cust_nationkey,
                    SUM(t.bilateral_revenue)    AS total_import,
                    SUM(CAST(t.bilateral_customers AS Int64)) AS total_customers
                FROM $step4 AS t
                GROUP BY t.cust_nationkey
            );

            SELECT
                sn.n_name                  AS supplier_nation,
                sr.r_name                  AS supplier_region,
                cn.n_name                  AS customer_nation,
                cr.r_name                  AS customer_region,
                s4.bilateral_revenue       AS bilateral_revenue,
                s4.bilateral_customers     AS bilateral_customers,
                s4.bilateral_suppliers     AS bilateral_suppliers,
                s4.bilateral_revenue   / s5s.total_export  AS share_of_export,
                s4.bilateral_revenue   / s5c.total_import  AS share_of_import,
                s5s.total_export - s5c.total_import        AS trade_balance
            FROM $step4 AS s4
            INNER JOIN $step5_supp AS s5s
                ON s4.supp_nationkey = s5s.supp_nationkey
            INNER JOIN $step5_cust AS s5c
                ON s4.cust_nationkey = s5c.cust_nationkey
            INNER JOIN `/Root/nation` AS sn
                ON s4.supp_nationkey = sn.n_nationkey
            INNER JOIN `/Root/region` AS sr
                ON sn.n_regionkey = sr.r_regionkey
            INNER JOIN `/Root/nation` AS cn
                ON s4.cust_nationkey = cn.n_nationkey
            INNER JOIN `/Root/region` AS cr
                ON cn.n_regionkey = cr.r_regionkey
            ORDER BY s4.bilateral_revenue DESC
            LIMIT 100;
        )";

        auto dist = BuildTasks(queryText);
        AssertNoCrossNodeCopyChannels(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.TasksPerStage.size(), 25u);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  0), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  1), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  2), 234);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  3), 234);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  4), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  5), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  6), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  7), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  8), 100);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0,  9), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 10), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 11), 256);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 12), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 13), 100);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 14), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 15), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 16), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 17), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 18), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 19), 1);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 20), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 21), 187);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 22), 93);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 23), 281);
        UNIT_ASSERT_VALUES_EQUAL(dist.Count(0, 24), 1);

        UNIT_ASSERT_VALUES_EQUAL(dist.NodesUsed(), NODE_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);

        AssertNodeDistribution(dist, 0, {
            /* stage 0 */ { {2, 104}, {3, 16} },
            /* stage 1 */ { {2, 104}, {3, 16} },
            /* stage 2 */ { {1, 6}, {2, 114} },
            /* stage 3 */ { {1, 6}, {2, 114} },
            /* stage 4 */ { {2, 104}, {3, 16} },
            /* stage 5 */ { {1, 93} },
            /* stage 6 */ { {2, 104}, {3, 16} },
            /* stage 7 */ { {1, 93} },
            /* stage 8 */ { {1, 100} },
            /* stage 9 */ { {1, 93} },
            /* stage 10 */ { {2, 104}, {3, 16} },
            /* stage 11 */ { {2, 104}, {3, 16} },
            /* stage 12 */ { {1, 93} },
            /* stage 13 */ { {1, 100} },
            /* stage 14 */ { {1, 93} },
            /* stage 15 */ { {1, 1} },
            /* stage 16 */ { {1, 1} },
            /* stage 17 */ { {1, 1} },
            /* stage 18 */ { {1, 93} },
            /* stage 19 */ { {1, 1} },
            /* stage 20 */ { {1, 93} },
            /* stage 21 */ { {1, 53}, {2, 67} },
            /* stage 22 */ { {1, 93} },
            /* stage 23 */ { {2, 79}, {3, 41} },
            /* stage 24 */ { {1, 1} },
        });
    }

    // Two column tables joined on the sharding key of the probe side: the optimizer eliminates the shuffle on
    // `lineitem` and shuffles `orders` into lineitem's shards with ColumnShardHashV1. The mapping saved by the scan
    // stage must address tasks by their position in the placed stageInfo.Tasks vector - the same order the shuffle's
    // output channels are created in.
    //
    // The resource snapshot is reversed on purpose: it is what fixes NodeIdByIdx and therefore the order PlaceTasks()
    // lays the tasks out in, and with the default (ascending) snapshot that order coincides with the THashMap<nodeId>
    // traversal inside BuildScanTasksFromShards, leaving the mapping untestable. AssertShuffleEliminationHashMapping
    // re-checks that the two orders really did diverge, so the test cannot go quietly vacuous again.
    Y_UNIT_TEST_F(ShuffleEliminationHashMapping, TKqpTasksGraphTpchFixture) {
        const TString& queryText = R"(
            select
                l.l_orderkey as l_orderkey,
                o.o_orderdate as o_orderdate,
                l.l_extendedprice as l_extendedprice
            from
                `/Root/lineitem` as l
            inner join
                `/Root/orders` as o
            on l.l_orderkey = o.o_orderkey
            where
                o.o_orderdate >= Date('1995-01-01');
        )";

        auto dist = BuildTasks(queryText, /* reverseSnapshotNodeOrder */ true);
        AssertNoCrossNodeCopyChannels(dist);
        AssertShuffleEliminationHashMapping(dist);

        UNIT_ASSERT_VALUES_EQUAL(dist.UnplacedTasks, 0);
    }

} // Y_UNIT_TEST_SUITE(TKqpTasksGraphBuild)

} // namespace NKikimr::NKqp
