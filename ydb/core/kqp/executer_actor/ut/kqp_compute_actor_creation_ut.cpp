#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/executer_actor/kqp_executer_stats.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/node_service/kqp_query_control_plane.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/rm_service/kqp_resource_estimation.h>
#include <ydb/core/kqp/arrow_memory_pool/kqp_arrow_memory_pool.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/library/plan2svg/plan2svg.h>
#include <ydb/library/yql/dq/comp_nodes/operator_memory_quota/dq_operator_memory_quota.h>

namespace NKikimr::NKqp {
namespace {

constexpr ui64 TxId = 42;
constexpr ui64 InitialMemory = 1_MB;
constexpr TStringBuf CreationError = "injected compute actor creation failure";

struct TCreationState {
    ui32 Attempts = 0;
    ui32 Aborted = 0;
    TVector<TActorId> StartedActors;
    std::weak_ptr<IQueryQuotaManager> QueryQuota;
    NYql::NDq::IMemoryQuotaManager::TWeakPtr ArrowQuota;
    bool SharedArrowQuota = true;
    TIntrusivePtr<NRm::TTxState> Tx;
};

class TTestComputeActor : public TActor<TTestComputeActor> {
public:
    TTestComputeActor(const NComputeActor::IKqpNodeComputeActorFactory::TCreateArgs& args,
        std::shared_ptr<TCreationState> creationState)
        : TActor(&TThis::StateFunc)
        , Executer(args.ExecuterId)
        , TaskId(args.Task.GetId())
        , InitialMemoryLimit(args.InitialMemoryLimit)
        , QueryQuota(args.QueryQuotaManager)
        , NodeState(args.State)
        , CreationState(std::move(creationState))
    {}

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvKqp::TEvAbortExecution, Handle);
        }
    }

    void Handle(TEvKqp::TEvAbortExecution::TPtr&) {
        QueryQuota->FreeTasks(1, InitialMemoryLimit);
        if (NodeState) {
            NodeState->OnTaskFinished(TxId, Executer, TaskId, false);
        }
        ++CreationState->Aborted;
        PassAway();
    }

private:
    const TActorId Executer;
    const ui64 TaskId;
    const ui64 InitialMemoryLimit;
    const TQueryQuotaManagerPtr QueryQuota;
    const std::shared_ptr<TNodeState> NodeState;
    const std::shared_ptr<TCreationState> CreationState;
};

class TThrowingComputeActorFactory : public NComputeActor::IKqpNodeComputeActorFactory {
public:
    TThrowingComputeActorFactory(ui32 failOnAttempt, bool unknownException)
        : FailOnAttempt(failOnAttempt)
        , UnknownException(unknownException)
    {
        MkqlLightProgramMemoryLimit = InitialMemory;
        MkqlHeavyProgramMemoryLimit = InitialMemory;
    }

    TActorId CreateKqpComputeActor(TCreateArgs&& args) override {
        CreationState->QueryQuota = args.QueryQuotaManager;
        if (!CreationState->Attempts) {
            CreationState->ArrowQuota = args.ArrowQuotaManager;
        }
        if (!args.ArrowQuotaManager || args.ArrowQuotaManager != CreationState->ArrowQuota.lock()) {
            CreationState->SharedArrowQuota = false;
        }
        CreationState->Tx = args.TxInfo;
        if (++CreationState->Attempts == FailOnAttempt) {
            if (UnknownException) {
                throw 42;
            }
            ythrow yexception() << CreationError;
        }
        auto actor = TlsActivationContext->Register(new TTestComputeActor(args, CreationState));
        CreationState->StartedActors.push_back(actor);
        return actor;
    }

    void ApplyConfig(const NKikimrConfig::TTableServiceConfig::TResourceManager&) override {}
    bool GetVerboseMemoryLimitException() override { return false; }
    TShardsScanningPolicy GetShardsScanningPolicy() override { return {}; }

    const std::shared_ptr<TCreationState> CreationState = std::make_shared<TCreationState>();

private:
    const ui32 FailOnAttempt;
    const bool UnknownException;
};

void CheckResourcesReleased(TTestActorRuntime& runtime, const TCreationState& state, ui32 startedTasks) {
    runtime.WaitFor("compute actor creation cleanup", [&] {
        return state.Aborted == startedTasks && state.QueryQuota.expired();
    });
    UNIT_ASSERT(state.SharedArrowQuota);
    UNIT_ASSERT(state.ArrowQuota.expired());
    UNIT_ASSERT(state.Tx);
    UNIT_ASSERT_VALUES_EQUAL(state.Tx->TxExecutionUnits.load(), 0);
    UNIT_ASSERT_VALUES_EQUAL(state.Tx->TxScanQueryMemory.load(), 0);
    // the memory of the queries is accounted by the compute scheduler
    if (const auto& scheduler = runtime.GetAppData().KqpComputeScheduler) {
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(KqpComputeActorCreation) {
    Y_UNIT_TEST(TaskParamsOverrideStageDefaults) {
        TEvKqpNode::TEvStartKqpTasksRequest start;
        auto& shared = (*start.Record.MutableStagePrograms())[7];
        (*shared.MutableTaskParams())["partition"] = "default";
        for (bool overridePartition : {false, true}) {
            auto* task = start.Record.AddTasks();
            task->SetStageId(7);
            if (overridePartition) {
                (*task->MutableTaskParams())["partition"] = "custom";
            }
            auto settings = start.GetTaskSettings(*task);
            const auto* partition = settings.FindTaskParam("partition");
            UNIT_ASSERT(partition);
            UNIT_ASSERT_VALUES_EQUAL(*partition, overridePartition ? "custom" : "default");
            THashMap<TString, TString> params;
            settings.CopyTaskParamsTo(params);
            UNIT_ASSERT_VALUES_EQUAL(params.at("partition"), *partition);
        }
    }

    Y_UNIT_TEST(SharedProgramSurvivesStartRequest) {
        class TCaptureFactory final : public TThrowingComputeActorFactory {
        public:
            TCaptureFactory()
                : TThrowingComputeActorFactory(3, false)
            {
                MkqlHeavyProgramMemoryLimit = 2 * InitialMemory;
            }

            TActorId CreateKqpComputeActor(TCreateArgs&& args) override {
                Tasks.push_back(args.Task);
                Limits.push_back(args.InitialMemoryLimit);
                return TThrowingComputeActorFactory::CreateKqpComputeActor(std::move(args));
            }

            TVector<NYql::NDq::TDqTaskSettings> Tasks;
            TVector<ui64> Limits;
        };

        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        auto state = std::make_shared<TNodeState>();
        auto rm = GetKqpResourceManager(runtime.GetNodeId());
        auto factory = std::make_shared<TCaptureFactory>();
        std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory = factory;
        const auto manager = runtime.Register(CreateKqpQueryManager(counters, state, rm, caFactory, false, false));
        bool cancelled = false;
        TActorId registeredManager;
        UNIT_ASSERT(state->AddRequest(executer, manager, cancelled, registeredManager));

        auto& app = runtime.GetAppData();
        TQueryData data(app.FunctionRegistry, app.TimeProvider, app.RandomProvider);
        Ydb::TypedValue param;
        param.mutable_type()->set_type_id(Ydb::Type::STRING);
        param.mutable_value()->set_bytes_value("shared parameter");
        UNIT_ASSERT(data.AddTypedValueParam("$p", param));
        auto start = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
        start->Record.SetTxId(TxId);
        auto& shared = (*start->Record.MutableStagePrograms())[7];
        shared.MutableProgram()->SetRaw(TString(64_KB, 'p'));
        shared.MutableProgram()->MutableSettings()->SetHasMapJoin(true);
        (*shared.MutableParameters())["$p"] = data.SerializeParamValue("$p");
        for (ui64 id : {1u, 2u, 3u}) {
            auto* task = start->Record.AddTasks();
            task->SetId(id);
            task->SetStageId(id == 3 ? 8 : 7);
            (*task->MutableTaskParams())["partition"] = ToString(id);
            if (id == 3) {
                task->MutableProgram()->SetRaw("inline");
            }
        }
        const auto* program = &shared.GetProgram();
        const auto* parameters = &shared.GetParameters();
        runtime.Send(new IEventHandle(manager, executer, start.Release()));
        auto reply = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksResponse>(executer, TDuration::Seconds(5));
        UNIT_ASSERT(reply);
        // Failure on the third start tears down the request and both actors. Only
        // the settings retained by the factory should be needed to read the data.
        CheckResourcesReleased(runtime, *factory->CreationState, 2);
        UNIT_ASSERT_VALUES_EQUAL(factory->Tasks.size(), 3);
        for (size_t i = 0; i < 2; ++i) {
            const auto& task = factory->Tasks[i];
            UNIT_ASSERT(!task.GetTask()->HasProgram());
            UNIT_ASSERT(task.GetTask()->GetParameters().empty());
            UNIT_ASSERT(&task.GetProgram() == program);
            UNIT_ASSERT(&task.GetParameters() == parameters);
            UNIT_ASSERT_VALUES_EQUAL(task.GetProgram().GetRaw().size(), 64_KB);
            UNIT_ASSERT_VALUES_EQUAL(factory->Limits[i], 2 * InitialMemory);
            UNIT_ASSERT(BuildInitialTaskResources(*task.GetTask(), task.GetProgram()).HeavyProgram);
            UNIT_ASSERT(task.FindTaskParam("partition"));
            UNIT_ASSERT_VALUES_EQUAL(*task.FindTaskParam("partition"), ToString(i + 1));
            auto guard = data.TypeEnv().BindAllocator();
            NUdf::TUnboxedValue value;
            task.GetParameterValue("$p", data.GetParameterType("$p"), data.TypeEnv(), data.HolderFactory(), value);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(value.AsStringRef()), "shared parameter");
        }
        UNIT_ASSERT_VALUES_EQUAL(factory->Tasks[2].GetProgram().GetRaw(), "inline");
        UNIT_ASSERT_VALUES_EQUAL(factory->Limits[2], InitialMemory);
    }

    Y_UNIT_TEST(CancelledBeforeActorCreation) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto nodeService = runtime.GetLocalServiceId(MakeKqpNodeServiceID(runtime.GetNodeId()));
        TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> forwarded(runtime, [&](const auto& ev) {
            return ev->Sender == executer && ev->GetRecipientRewrite() != nodeService;
        });
        auto sendStart = [&](ui64 taskId) {
            auto start = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
            start->Record.SetTxId(TxId);
            start->Record.SetStartAllOrFail(true);
            start->Record.AddTasks()->SetId(taskId);
            runtime.Send(new IEventHandle(nodeService, executer, start.Release()));
        };
        auto checkRejection = [&](TActorId sender, ui64 taskId) {
            auto reply = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksResponse>(executer, TDuration::Seconds(5));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Sender, sender);
            const auto& record = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.StartedTasksSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(record.NotStartedTasksSize(), 1);
            const auto& task = record.GetNotStartedTasks(0);
            UNIT_ASSERT_VALUES_EQUAL(task.GetTaskId(), taskId);
            UNIT_ASSERT_EQUAL(task.GetReason(), NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR);
        };

        sendStart(1);
        runtime.WaitFor("start request forwarded to the query manager", [&] { return !forwarded.empty(); }, TDuration::Seconds(5));
        const auto queryManager = forwarded.front()->GetRecipientRewrite();
        auto cancel = MakeHolder<TEvKqpNode::TEvCancelKqpTasksRequest>();
        cancel->Record.SetTxId(TxId);
        runtime.Send(new IEventHandle(nodeService, executer, cancel.Release()));

        sendStart(2);
        checkRejection(nodeService, 2);
        forwarded.Stop().Unblock();
        checkRejection(queryManager, 1);
    }

    Y_UNIT_TEST(ArrowReservationInQueryPlan) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        auto state = std::make_shared<TNodeState>();
        auto rm = GetKqpResourceManager(runtime.GetNodeId());
        auto factory = std::make_shared<TThrowingComputeActorFactory>(0, false);
        std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory = factory;
        const auto manager = runtime.Register(CreateKqpQueryManager(counters, state, rm, caFactory, false, false));
        bool cancelled = false;
        TActorId registeredManager;
        UNIT_ASSERT(state->AddRequest(executer, manager, cancelled, registeredManager));

        auto start = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
        start->Record.SetTxId(TxId);
        start->Record.SetStartAllOrFail(true);
        start->Record.MutableRuntimeSettings()->SetStatsMode(NYql::NDqProto::DQ_STATS_MODE_FULL);
        start->Record.AddTasks()->SetId(1);
        runtime.Send(new IEventHandle(manager, executer, start.Release()));
        using TReport = NYql::NDq::TEvDqCompute::TEvNodeState;
        auto initial = runtime.GrabEdgeEventRethrow<TReport>(executer, TDuration::Seconds(5));
        UNIT_ASSERT(initial && initial->Get()->Record.HasQueryMemory());
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Record.GetQueryMemory().GetArrowMemoryBytes(), 0);

        // Bind the manager supplied to the compute actor and sample after a real pool allocation.
        auto* pool = NMiniKQL::GetQuotedArrowMemoryPool();
        uint8_t* buffer = nullptr;
        {
            NYql::NDq::TDqArrowMemoryQuotaScope scope(factory->CreationState->ArrowQuota.lock());
            UNIT_ASSERT(pool->Allocate(2_MB + 1, &buffer).ok());
        }
        runtime.Send(new IEventHandle(manager, executer, new TEvents::TEvWakeup()));
        auto report = runtime.GrabEdgeEventRethrow<TReport>(executer, TDuration::Seconds(5));
        pool->Free(buffer, 2_MB + 1);
        UNIT_ASSERT(report);
        UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetQueryMemory().GetArrowMemoryBytes(), 3_MB);

        const TVector<IKqpGateway::TPhysicalTxData> transactions;
        const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
        TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL, &graph, nullptr, 0);
        NYql::NDqProto::TDqExecutionStats result;
        runtime.RunCall([&] {
            stats.UpdateNodeStats(report->Sender, report->Get()->Record);
            stats.ExportExecStats(result);
            return true;
        });
        const auto text = AddExecStatsToTxPlan(R"({"Plans":[{"Node Type":"ResultSet"}]})", result, false);
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(text, &plan, true));
        UNIT_ASSERT_VALUES_EQUAL(plan["Plans"][0]["QueryMemoryUsageMB"]["ArrowMemoryMB"][0].GetUIntegerSafe(), 3);
        NPlan2Svg::TPlanVisualizer viz;
        viz.LoadPlans(plan);
        UNIT_ASSERT_STRING_CONTAINS(viz.PrintSvg(), "Arrow peak 3.00MB");

        runtime.Send(new IEventHandle(factory->CreationState->StartedActors.at(0), executer,
            new TEvKqp::TEvAbortExecution(NYql::NDqProto::StatusIds::ABORTED, "Test cleanup")));
        CheckResourcesReleased(runtime, *factory->CreationState, 1);
    }

    Y_UNIT_TEST_TWIN(NodeServiceFailure, UnknownException) {
        for (ui32 failOnAttempt : {1u, 2u, 3u}) {
            TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            const auto executer = runtime.AllocateEdgeActor();
            auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
            auto nodeState = std::make_shared<TNodeState>();
            auto resourceManager = GetKqpResourceManager(runtime.GetNodeId());
            auto factory = std::make_shared<TThrowingComputeActorFactory>(failOnAttempt, UnknownException);
            std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory = factory;
            const auto manager = runtime.Register(CreateKqpQueryManager(counters, nodeState, resourceManager, caFactory, true, true));
            bool cancelled = false;
            TActorId registeredManager;
            UNIT_ASSERT(nodeState->AddRequest(executer, manager, cancelled, registeredManager));

            // Also cover aborting tasks started by an earlier request for the same executer.
            if (failOnAttempt == 3) {
                auto earlierStart = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
                earlierStart->Record.SetTxId(TxId);
                earlierStart->Record.SetStartAllOrFail(true);
                earlierStart->Record.AddTasks()->SetId(1);
                earlierStart->Record.AddTasks()->SetId(2);
                runtime.Send(new IEventHandle(manager, executer, earlierStart.Release()));
                auto earlierReply = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksResponse>(executer);
                UNIT_ASSERT_VALUES_EQUAL(earlierReply->Get()->Record.StartedTasksSize(), 2);
            }
            const ui64 firstTaskId = failOnAttempt == 3 ? 3 : 1;
            auto start = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
            start->Record.SetTxId(TxId);
            start->Record.SetStartAllOrFail(true);
            for (ui64 taskId = firstTaskId; taskId < firstTaskId + 3; ++taskId) {
                start->Record.AddTasks()->SetId(taskId);
            }
            constexpr ui64 requestId = 123;
            runtime.Send(new IEventHandle(manager, executer, start.Release(), 0, requestId));
            auto reply = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksResponse>(executer);
            const auto& record = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), TxId);
            const ui32 startedTasks = failOnAttempt == 3 ? 0 : failOnAttempt - 1;
            UNIT_ASSERT_VALUES_EQUAL(record.StartedTasksSize(), startedTasks);
            for (ui32 i = 0; i < startedTasks; ++i) {
                const auto& task = record.GetStartedTasks(i);
                UNIT_ASSERT_VALUES_EQUAL(task.GetTaskId(), firstTaskId + i);
                UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(task.GetActorId()), factory->CreationState->StartedActors.at(i));
            }
            UNIT_ASSERT_VALUES_EQUAL(record.NotStartedTasksSize(), 3 - startedTasks);
            for (ui32 i = 0; i < 3 - startedTasks; ++i) {
                const auto& task = record.GetNotStartedTasks(i);
                UNIT_ASSERT_VALUES_EQUAL(task.GetTaskId(), firstTaskId + startedTasks + i);
                UNIT_ASSERT_VALUES_EQUAL(task.GetRequestId(), requestId);
                UNIT_ASSERT_EQUAL(task.GetReason(), NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR);
                UNIT_ASSERT_STRING_CONTAINS(task.GetMessage(), "Failed to create compute actor");
                if (!UnknownException) {
                    UNIT_ASSERT_STRING_CONTAINS(task.GetMessage(), CreationError);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(factory->CreationState->Attempts, failOnAttempt);
            CheckResourcesReleased(runtime, *factory->CreationState, failOnAttempt - 1);
            TActorId foundExecuter;
            UNIT_ASSERT(!nodeState->ValidateKqpExecuterId(ToString(executer), foundExecuter));
        }
    }

    Y_UNIT_TEST_TWIN(PlannerFailure, UnknownException) {
        for (ui32 failOnAttempt : {1u, 2u}) {
            TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            const auto executer = runtime.AllocateEdgeActor();
            auto resourceManager = GetKqpResourceManager(runtime.GetNodeId());
            auto factory = std::make_shared<TThrowingComputeActorFactory>(failOnAttempt, UnknownException);
            std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> caFactory = factory;

            runtime.RunCall([&] {
                NKqpProto::TKqpPhyTx txProto;
                txProto.AddStages();
                auto txHolder = std::make_shared<TKqpPhyTxHolder>(nullptr, &txProto, nullptr, nullptr);
                const IKqpGateway::TPhysicalTxData tx(txHolder, nullptr);
                const TVector<IKqpGateway::TPhysicalTxData> transactions;
                const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
                TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
                graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
                graph.GetMeta().MayRunTasksLocally = true;
                const NYql::NDq::TStageId stageId(0, 0);
                graph.AddStageInfo(TStageInfo(stageId, 0, 0, TStageInfoMeta(tx)));
                auto& stage = graph.GetStageInfo(stageId);
                for (ui32 i = 0; i < 3; ++i) {
                    auto& task = graph.AddTask(stage);
                    task.Meta.ExpectedNodeId = executer.NodeId();
                }

                NWilson::TSpan span;
                NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig retries;
                TKqpPlanner planner({
                    .TasksGraph = graph,
                    .TxId = TxId,
                    .Executer = executer,
                    .Database = "/Root",
                    .UserToken = {},
                    .Deadline = {},
                    .StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                    .StatsReportingSettings = {},
                    .RlPath = {},
                    .ExecuterSpan = span,
                    .ExecuterRetriesConfig = retries,
                    .MkqlMemoryLimit = 0,
                    .AsyncIoFactory = nullptr,
                    .AllowSinglePartitionOpt = false,
                    .FederatedQuerySetup = std::nullopt,
                    .ResourceManager_ = resourceManager,
                    .CaFactory_ = caFactory,
                    .BlockTrackingMode = {},
                    .ArrayBufferMinFillPercentage = {},
                    .BufferPageAllocSize = {},
                    .EnableCheckpoints = false,
                    .EnableWatermarks = false,
                });
                auto error = planner.PlanExecution();
                UNIT_ASSERT(error);
                UNIT_ASSERT(error->Recipient == executer);
                auto* abort = error->Get<TEvKqp::TEvAbortExecution>();
                UNIT_ASSERT_EQUAL(abort->Record.GetStatusCode(), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
                if (!UnknownException) {
                    UNIT_ASSERT_STRING_CONTAINS(abort->GetIssues().ToString(), CreationError);
                }
                UNIT_ASSERT_VALUES_EQUAL(planner.GetAllComputeActors().size(), failOnAttempt - 1);
                // The executer uses the planner's acknowledged actors to abort tasks after receiving this error.
                for (const auto& actorId : planner.GetAllComputeActors()) {
                    runtime.Send(new IEventHandle(actorId, executer,
                        new TEvKqp::TEvAbortExecution(abort->Record.GetStatusCode(), abort->GetIssues())));
                }
                return true;
            });
            UNIT_ASSERT_VALUES_EQUAL(factory->CreationState->Attempts, failOnAttempt);
            CheckResourcesReleased(runtime, *factory->CreationState, failOnAttempt - 1);
        }
    }
}

Y_UNIT_TEST_SUITE(KqpTaskPlacement) {
    enum class ELocalSnapshot {
        Current,
        StaleMemory,
        StaleExecutionUnits,
    };

    struct TPlacementScenario {
        ELocalSnapshot LocalSnapshot = ELocalSnapshot::Current;
        bool PinResultStage = false;
        ui32 PeerExecutionUnits = 1;
    };

    void CheckLocalCapacityPlacement(const TPlacementScenario& scenario) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false).SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->MutableResourceManager()->SetComputeActorsCount(1);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        auto rm = GetKqpResourceManager(executer.NodeId());

        runtime.RunCall([&] {
            const auto live = rm->GetLocalResources();
            UNIT_ASSERT_VALUES_EQUAL(live.ExecutionUnits, 1u);
            // One live local slot makes the local fast path unavailable for the two tasks.
            TVector<NKikimrKqp::TKqpNodeResources> snapshot(2);
            const ui32 peerId = executer.NodeId() + 1;
            snapshot[0].SetNodeId(executer.NodeId());
            snapshot[0].SetTotalMemory(live.Memory);
            snapshot[0].SetUsedMemory(scenario.LocalSnapshot == ELocalSnapshot::StaleMemory ? live.Memory : 0);
            snapshot[0].SetAvailableComputeActors(scenario.LocalSnapshot == ELocalSnapshot::StaleExecutionUnits ? 0 : live.ExecutionUnits);
            snapshot[1].SetNodeId(peerId);
            snapshot[1].SetTotalMemory(live.Memory / 2);
            snapshot[1].SetAvailableComputeActors(scenario.PeerExecutionUnits);

            NKqpProto::TKqpPhyTx txProto;
            txProto.AddStages()->MutableProgram()->MutableSettings()->SetHasMapJoin(scenario.PinResultStage);
            if (scenario.PinResultStage) {
                txProto.AddStages()->MutableProgram()->MutableSettings()->SetStageLevel(1);
            }
            const IKqpGateway::TPhysicalTxData tx(std::make_shared<TKqpPhyTxHolder>(nullptr, &txProto, nullptr, nullptr), nullptr);
            const TVector<IKqpGateway::TPhysicalTxData> transactions;
            const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
            TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
            graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
            const NYql::NDq::TStageId rootStageId(0, 0);
            const NYql::NDq::TStageId resultStageId(0, scenario.PinResultStage ? 1 : 0);
            graph.AddStageInfo(TStageInfo(rootStageId, 0, 0, TStageInfoMeta(tx)));
            if (scenario.PinResultStage) {
                graph.AddStageInfo(TStageInfo(resultStageId, 0, 0, TStageInfoMeta(tx)));
            }
            const ui64 rootTaskId = graph.AddTask(graph.GetStageInfo(rootStageId)).Id;
            const ui64 resultTaskId = graph.AddTask(graph.GetStageInfo(resultStageId)).Id;

            NWilson::TSpan span;
            NKikimrConfig::TTableServiceConfig::TExecuterRetriesConfig retries;
            TKqpPlanner planner({
                .TasksGraph = graph,
                .TxId = TxId,
                .Executer = executer,
                .Database = "/Root",
                .UserToken = {},
                .Deadline = {},
                .StatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                .StatsReportingSettings = {},
                .RlPath = {},
                .ExecuterSpan = span,
                .ResourcesSnapshot = std::move(snapshot),
                .ExecuterRetriesConfig = retries,
                .MkqlMemoryLimit = 0,
                .AsyncIoFactory = nullptr,
                .AllowSinglePartitionOpt = false,
                .FederatedQuerySetup = std::nullopt,
                .ResourceManager_ = rm,
                .CaFactory_ = {},
                .BlockTrackingMode = {},
                .ArrayBufferMinFillPercentage = {},
                .BufferPageAllocSize = {},
                .EnableCheckpoints = false,
                .EnableWatermarks = false,
            });
            if (auto error = planner.AssignTasksToNodes()) {
                UNIT_FAIL(error->Get<TEvKqp::TEvAbortExecution>()->GetIssues().ToString());
            }
            const auto rootNode = graph.GetTask(rootTaskId).Meta.ExpectedNodeId.value();
            const auto resultNode = graph.GetTask(resultTaskId).Meta.ExpectedNodeId.value();
            if (scenario.PinResultStage) {
                UNIT_ASSERT_VALUES_EQUAL(resultNode, executer.NodeId());
                UNIT_ASSERT_VALUES_EQUAL(rootNode, peerId);
            } else if (scenario.PeerExecutionUnits == 2) {
                UNIT_ASSERT_VALUES_EQUAL(resultNode, peerId);
                UNIT_ASSERT_VALUES_EQUAL(rootNode, peerId);
            } else {
                const auto localId = executer.NodeId();
                UNIT_ASSERT((rootNode == localId && resultNode == peerId) || (rootNode == peerId && resultNode == localId));
            }
            return true;
        });
    }

    Y_UNIT_TEST(ReservePinnedResultOnSnapshot) {
        CheckLocalCapacityPlacement({.PinResultStage = true});
    }

    Y_UNIT_TEST_TWIN(StaleLocalCapacity, StaleMemory) {
        CheckLocalCapacityPlacement({.LocalSnapshot = StaleMemory ? ELocalSnapshot::StaleMemory : ELocalSnapshot::StaleExecutionUnits});
    }

    Y_UNIT_TEST(PreserveSuccessfulSnapshotPlacement) {
        // The original plan fits both unpinned tasks on the peer despite the stale local entry.
        CheckLocalCapacityPlacement({.LocalSnapshot = ELocalSnapshot::StaleExecutionUnits, .PeerExecutionUnits = 2});
    }
}

} // namespace NKikimr::NKqp
