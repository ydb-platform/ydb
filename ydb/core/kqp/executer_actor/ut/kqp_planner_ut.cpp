#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

namespace NKikimr::NKqp {
namespace {

struct TTestStreamingQueryController : IKqpStreamingQueryController {
    bool NeedsPrepare() const override {
        return false;
    }

    void StartPrepare(TVector<TPqTopicResolverSource>, THashMap<TString, TString>) override {}

    std::shared_ptr<const NKikimrKqp::TQueryPhysicalGraph> GetGraphToRestore(
        const TVector<NKikimrKqp::TKqpNodeResources>&, ui32) override {
        return nullptr;
    }

    TStartedActors Start(std::shared_ptr<const NKikimrKqp::TQueryPhysicalGraph>, const TKqpTasksGraph&) override {
        return {};
    }

    void OnComputeActorsStarted(TVector<TTaskInfo> tasks, bool) override {
        ReadyTasks = std::move(tasks);
        ++ReadyCalls;
    }

    bool IsOwnEvent(const NActors::IEventHandle&) const override {
        return false;
    }

    void Handle(TAutoPtr<NActors::IEventHandle>&) override {}

    void Terminate() override {}

    TVector<TTaskInfo> ReadyTasks;
    ui32 ReadyCalls = 0;
};

} // namespace

Y_UNIT_TEST_SUITE(KqpPlanner) {
    Y_UNIT_TEST_TWIN(PartialQueryExecutionActivation, RegisterFirst) {
        using NYql::NDq::TEvDqCompute::TEvRun;
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto producer = runtime.AllocateEdgeActor();
        const TString database = "/Root";
        const NKikimrConfig::TTableServiceConfig config;
        for (const bool shuttingDown : {false, true}) {
            const auto consumer = runtime.AllocateEdgeActor();
            runtime.RunCall([&] {
                NKqpProto::TKqpPhyTx proto;
                proto.SetEnablePartialQueryExecution(true);
                proto.AddStages();
                auto* aggregate = proto.AddStages();
                aggregate->SetPipelineBreaker(NKqpProto::TKqpPhyStage::FINAL_AGGREGATION);
                aggregate->AddInputs()->SetStageIndex(0);
                proto.AddStages()->AddInputs()->SetStageIndex(1);
                auto holder = std::make_shared<TKqpPhyTxHolder>(nullptr, &proto, nullptr, nullptr);
                proto.AddResults()->MutableConnection()->SetStageIndex(2);
                const IKqpGateway::TPhysicalTxData tx(holder, nullptr);
                const TVector<IKqpGateway::TPhysicalTxData> transactions;
                TKqpTasksGraph graph(database, transactions, nullptr, config.GetResourceManager(),
                    config.GetAggregationConfig(), nullptr, {}, nullptr, false);
                graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
                for (ui32 i = 0; i < 3; ++i) {
                    const NYql::NDq::TStageId id(0, i);
                    graph.AddStageInfo(TStageInfo(id, 0, 0, TStageInfoMeta(tx)));
                    graph.AddTask(graph.GetStageInfo(id)).Meta.ExpectedNodeId = executer.NodeId();
                }
                NWilson::TSpan span;
                TKqpPlanner planner({
                    .TasksGraph = graph,
                    .TxId = 1,
                    .Executer = executer,
                    .Database = database,
                    .UserToken = {},
                    .Deadline = {},
                    .StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                    .StatsReportingSettings = {},
                    .RlPath = {},
                    .ExecuterSpan = span,
                    .ExecuterRetriesConfig = config.GetExecuterRetriesConfig(),
                    .MkqlMemoryLimit = 0,
                    .AsyncIoFactory = nullptr,
                    .AllowSinglePartitionOpt = false,
                    .FederatedQuerySetup = std::nullopt,
                    .ResourceManager_ = {},
                    .CaFactory_ = {},
                    .BlockTrackingMode = {},
                    .ArrayBufferMinFillPercentage = {},
                    .BufferPageAllocSize = {},
                    .EnableCheckpoints = false,
                    .EnableWatermarks = false,
                });
                UNIT_ASSERT(!planner.PlanExecution());
                UNIT_ASSERT(!graph.ArenaSerializeTaskToProto(graph.GetTask(2), true)->GetCreateSuspended());
                UNIT_ASSERT(graph.ArenaSerializeTaskToProto(graph.GetTask(3), true)->GetCreateSuspended());
                UNIT_ASSERT(planner.AcknowledgeCA(1, producer, nullptr));
                if (RegisterFirst) {
                    UNIT_ASSERT(planner.AcknowledgeCA(3, consumer, nullptr));
                }
                if (shuttingDown) {
                    planner.BeginShutdown();
                }
                UNIT_ASSERT(planner.CompletedCA(1, producer, true));
                UNIT_ASSERT(!planner.CompletedCA(1, producer, true));
                UNIT_ASSERT_VALUES_EQUAL(planner.AcknowledgeCA(3, consumer, nullptr), !RegisterFirst);
                UNIT_ASSERT(!planner.AcknowledgeCA(3, consumer, nullptr));
                return true;
            });
            if (!shuttingDown) {
                auto run = runtime.GrabEdgeEventRethrow<TEvRun>(consumer, TDuration::Seconds(1));
                UNIT_ASSERT(run);
                UNIT_ASSERT_EQUAL(run->Sender, executer);
            }
            UNIT_ASSERT(!runtime.GrabEdgeEventRethrow<TEvRun>(consumer, TDuration::MilliSeconds(100)));
        }
    }

    Y_UNIT_TEST_TWIN(NoStreamingReadinessDuringShutdown, ComputeStateFirst) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto firstActor = runtime.AllocateEdgeActor();
        const auto lastActor = runtime.AllocateEdgeActor();
        const TString database = "/Root";
        const NKikimrConfig::TTableServiceConfig config;

        runtime.RunCall([&] {
            for (const bool shuttingDown : {false, true}) {
                NKqpProto::TKqpPhyTx txProto;
                txProto.AddStages();
                auto txHolder = std::make_shared<TKqpPhyTxHolder>(nullptr, &txProto, nullptr, nullptr);
                const IKqpGateway::TPhysicalTxData tx(txHolder, nullptr);
                const TVector<IKqpGateway::TPhysicalTxData> transactions;
                TKqpTasksGraph graph(database, transactions, nullptr, config.GetResourceManager(),
                    config.GetAggregationConfig(), nullptr, {}, nullptr, false);
                graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
                graph.GetMeta().UserRequestContext->IsStreamingQuery = true;
                const NYql::NDq::TStageId stageId(0, 0);
                graph.AddStageInfo(TStageInfo(stageId, 0, 0, TStageInfoMeta(tx)));
                auto& stage = graph.GetStageInfo(stageId);
                auto addTask = [&] {
                    auto& task = graph.AddTask(stage);
                    task.Meta.ExpectedNodeId = executer.NodeId();
                    return task.Id;
                };
                const auto firstTaskId = addTask();
                const auto lastTaskId = addTask();

                TTestStreamingQueryController controller;
                NWilson::TSpan span;
                TKqpPlanner planner({
                    .TasksGraph = graph,
                    .TxId = 1,
                    .Executer = executer,
                    .Database = database,
                    .UserToken = {},
                    .Deadline = {},
                    .StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                    .StatsReportingSettings = {},
                    .RlPath = {},
                    .ExecuterSpan = span,
                    .ExecuterRetriesConfig = config.GetExecuterRetriesConfig(),
                    .MkqlMemoryLimit = 0,
                    .AsyncIoFactory = nullptr,
                    .AllowSinglePartitionOpt = false,
                    .FederatedQuerySetup = std::nullopt,
                    .ResourceManager_ = {},
                    .CaFactory_ = {},
                    .BlockTrackingMode = {},
                    .ArrayBufferMinFillPercentage = {},
                    .BufferPageAllocSize = {},
                    .EnableCheckpoints = false,
                    .EnableWatermarks = false,
                    .StreamingQuery = &controller,
                });
                UNIT_ASSERT(!planner.PlanExecution());
                UNIT_ASSERT_VALUES_EQUAL(planner.GetPendingComputeTasks().size(), 2);
                UNIT_ASSERT(planner.AcknowledgeCA(firstTaskId, firstActor, nullptr));
                UNIT_ASSERT_VALUES_EQUAL(controller.ReadyCalls, 0);

                if (shuttingDown) {
                    planner.BeginShutdown();
                }
                NYql::NDqProto::TEvComputeActorState state;
                state.SetTaskId(lastTaskId);
                state.SetState(NYql::NDqProto::COMPUTE_STATE_EXECUTING);
                UNIT_ASSERT(planner.AcknowledgeCA(lastTaskId, lastActor, ComputeStateFirst ? &state : nullptr));
                UNIT_ASSERT(!planner.AcknowledgeCA(lastTaskId, lastActor, ComputeStateFirst ? nullptr : &state));

                UNIT_ASSERT_VALUES_EQUAL(controller.ReadyCalls, shuttingDown ? 0 : 1);
                UNIT_ASSERT_VALUES_EQUAL(controller.ReadyTasks.size(), shuttingDown ? 0 : 2);
                UNIT_ASSERT(planner.GetPendingComputeTasks().empty());
                UNIT_ASSERT(planner.GetPendingComputeActors().contains(lastActor));
                UNIT_ASSERT(planner.CompletedCA(lastTaskId, lastActor));
                UNIT_ASSERT(planner.CompletedCA(firstTaskId, firstActor));
                UNIT_ASSERT(planner.GetPendingComputeActors().empty());
            }
            return true;
        });
    }
}

} // namespace NKikimr::NKqp
