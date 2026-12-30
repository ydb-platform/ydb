#include <ydb/core/kqp/common/control.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/scope.h>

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
        using TMode = NKqpProto::TPartialQueryExecution;
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto producer = runtime.AllocateEdgeActor();
        const TString database = "/Root";
        const NKikimrConfig::TTableServiceConfig config;
        auto check = [&](TMode::EMode mode, bool shuttingDown) {
            const auto consumer = runtime.AllocateEdgeActor();
            runtime.RunCall([&] {
                NKqpProto::TKqpPhyTx proto;
                proto.SetEnablePartialQueryExecution(mode);
                proto.AddStages();
                auto* aggregate = proto.AddStages();
                aggregate->SetPipelineBreaker(NKqpProto::TKqpPhyStage::FINAL_AGGREGATION);
                aggregate->AddInputs()->SetStageIndex(0);
                if (mode == TMode::LOOKAHEAD) {
                    // Task 3 scans the probe. It should receive Run when the
                    // aggregate can feed the join, before the aggregate finishes.
                    proto.AddStages()->AddTableOps()->MutableReadOlapRange();
                    auto* join = proto.AddStages();
                    join->SetPipelineBreaker(NKqpProto::TKqpPhyStage::JOIN_BUILD);
                    join->AddInputs()->SetStageIndex(1);
                    auto* probe = join->AddInputs();
                    probe->SetInputIndex(1);
                    probe->SetStageIndex(2);
                    join->AddBuildInputIndices(0);
                } else {
                    proto.AddStages()->AddInputs()->SetStageIndex(1);
                }
                auto holder = std::make_shared<TKqpPhyTxHolder>(nullptr, &proto, nullptr, nullptr);
                proto.AddResults()->MutableConnection()->SetStageIndex(proto.StagesSize() - 1);
                const IKqpGateway::TPhysicalTxData tx(holder, nullptr);
                const TVector<IKqpGateway::TPhysicalTxData> transactions;
                TKqpTasksGraph graph(database, transactions, nullptr, config.GetResourceManager(),
                    config.GetAggregationConfig(), nullptr, {}, nullptr, false);
                graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
                for (ui32 i = 0; i < proto.StagesSize(); ++i) {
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
        };
        for (bool shuttingDown : {false, true}) {
            check(TMode::PIPELINED, shuttingDown);
            check(TMode::LOOKAHEAD, shuttingDown);
        }
    }

    static void SendStartRequest(TKqpPlanner& planner, const TActorId& target) {
        auto [sent, error] = planner.SendStartKqpTasksRequest(0, target);
        UNIT_ASSERT(!error);
        UNIT_ASSERT(sent);
    }

    static void WithStageProgramPlanner(const TActorId& executer, const TActorId& target,
        const TVector<ui32>& taskStages, const TString& program, const TString& value, const auto& check) {
        const TString database = "/Root";
        const NKikimrConfig::TTableServiceConfig config;
        NKqpProto::TKqpPhyTx txProto;
        auto* first = txProto.AddStages();
        first->MutableProgram()->SetRaw(program);
        first->AddProgramParameters("$param");
        first->AddWasmUdfModules("module");
        txProto.AddStages()->MutableProgram()->SetRaw("singleton");
        auto params = std::make_shared<TQueryData>(AppData()->FunctionRegistry, AppData()->TimeProvider, AppData()->RandomProvider);
        Ydb::TypedValue param;
        param.mutable_type()->set_type_id(Ydb::Type::STRING);
        param.mutable_value()->set_bytes_value(value);
        UNIT_ASSERT(params->AddTypedValueParam("$param", param));
        const IKqpGateway::TPhysicalTxData tx(std::make_shared<TKqpPhyTxHolder>(nullptr, &txProto, nullptr, nullptr), params);
        const TVector<IKqpGateway::TPhysicalTxData> transactions;
        TKqpTasksGraph graph(database, transactions, nullptr, config.GetResourceManager(),
            config.GetAggregationConfig(), nullptr, {}, nullptr, false);
        graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
        for (ui32 i : {0u, 1u}) {
            graph.AddStageInfo(TStageInfo(NYql::NDq::TStageId(0, i), 0, 0, TStageInfoMeta(tx)));
        }
        for (ui32 i : taskStages) {
            auto& task = graph.AddTask(graph.GetStageInfo(NYql::NDq::TStageId(0, i)));
            task.Meta.ExpectedNodeId = target.NodeId();
            task.Meta.TaskParams.emplace("partition", ToString(task.Id));
        }

        NWilson::TSpan span;
        auto makePlanner = [&](ui32 channelVersion = 1u, TMaybe<ui8> minFillPercentage = {}, TMaybe<size_t> pageAllocSize = {}) {
            graph.GetMeta().DqChannelVersion = channelVersion;
            return TKqpPlanner({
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
                .ArrayBufferMinFillPercentage = minFillPercentage,
                .BufferPageAllocSize = pageAllocSize,
                .EnableCheckpoints = false,
                .EnableWatermarks = false,
            });
        };
        check(makePlanner);
    }

    Y_UNIT_TEST_TWIN(TaskChannelSettingsOnStartAndRetry, ChannelsV2) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        const ui32 channelVersion = ChannelsV2 ? 2u : 1u;
        const auto packerVersion = ChannelsV2 ? NYql::NDqProto::VALUE_PACKER_VERSION_V1
                                             : NYql::NDqProto::VALUE_PACKER_VERSION_UNSPECIFIED;

        runtime.RunCall([&] {
            AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(true);
            WithStageProgramPlanner(executer, target, {0, 1, 0}, "program", "value", [&](const auto& makePlanner) {
                auto planner = makePlanner(channelVersion, 75, 8_KB);
                UNIT_ASSERT(!planner.PlanExecution());
                SendStartRequest(planner, target);
                SendStartRequest(planner, target);
            });
            return true;
        });

        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            auto ev = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksRequest>(target, TDuration::Seconds(5));
            UNIT_ASSERT(ev);
            const auto& request = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(request.TasksSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(request.GetStagePrograms().size(), 1);
            for (const auto& task : request.GetTasks()) {
                UNIT_ASSERT_VALUES_EQUAL(task.GetDqChannelVersion(), channelVersion);
                UNIT_ASSERT_EQUAL(task.GetValuePackerVersion(), packerVersion);
                UNIT_ASSERT_VALUES_EQUAL(task.GetArrayBufferMinFillPercentage(), 75u);
                UNIT_ASSERT_VALUES_EQUAL(task.GetBufferPageAllocSize(), 8_KB);
            }
        }
    }

    Y_UNIT_TEST(StageProgramWireSizeScaling) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        auto wireSize = [&](ui32 tasks, bool share, size_t programSize, size_t paramSize) -> size_t {
            runtime.RunCall([&] {
                AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(share);
                WithStageProgramPlanner(executer, target, TVector<ui32>(tasks, 0),
                    TString(programSize, 'p'), TString(paramSize, 'v'), [&](const auto& makePlanner) {
                        auto planner = makePlanner();
                        UNIT_ASSERT(!planner.PlanExecution());
                        SendStartRequest(planner, target);
                    });
                return true;
            });
            auto ev = runtime.GrabEdgeEventRethrow<TEvKqpNode::TEvStartKqpTasksRequest>(target, TDuration::Seconds(5));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.TasksSize(), tasks);
            return ev->Get()->CalculateSerializedSize();
        };

        // Subtract requests with identical task metadata. Keep all protobuf length
        // prefixes the same width so the delta counts only added payload bytes.
        constexpr size_t base = 32_KB;
        constexpr size_t delta = 4_KB;
        for (ui32 tasks : {1u, 2u, 8u, 32u}) {
            // TODO(KIKIMR-27292): Remove the legacy case after rollout; keep the constant-size assertions.
            for (bool share : {false, true}) {
                const auto baseline = wireSize(tasks, share, base, base);
                const auto expected = baseline + delta * (share ? 1 : tasks);
                UNIT_ASSERT_VALUES_EQUAL(wireSize(tasks, share, base + delta, base), expected);
                UNIT_ASSERT_VALUES_EQUAL(wireSize(tasks, share, base, base + delta), expected);
            }
        }
    }

    Y_UNIT_TEST(ShareStageProgramOnStartAndRetry) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        const TString program(64_KB, 'p');
        const TString value(32_KB, 'v');

        runtime.RunCall([&] {
            WithStageProgramPlanner(executer, target, {0, 1, 0, 0}, program, value, [&](const auto& makePlanner) {
                // TODO(KIKIMR-27292): Replace the legacy reference request with explicit field checks after rollout.
                AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(false);
                auto legacy = makePlanner();
                UNIT_ASSERT(!legacy.PlanExecution());
                SendStartRequest(legacy, target);

                AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(true);
                auto planner = makePlanner();
                UNIT_ASSERT(!planner.PlanExecution());
                SendStartRequest(planner, target);
                SendStartRequest(planner, target);

                const auto limit = GetMaxTaskSize();
                Y_DEFER { SetMaxTaskSize(limit); };
                SetMaxTaskSize(program.size() + value.size() / 2);
                auto error = makePlanner().PlanExecution();
                UNIT_ASSERT(error);
                UNIT_ASSERT_EQUAL(error->template Get<TEvKqp::TEvAbortExecution>()->Record.GetStatusCode(),
                    NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);
            });
            return true;
        });

        using TStart = TEvKqpNode::TEvStartKqpTasksRequest;
        auto legacy = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
        UNIT_ASSERT(legacy);
        const auto& original = legacy->Get()->Record;
        UNIT_ASSERT(original.GetStagePrograms().empty());
        UNIT_ASSERT_VALUES_EQUAL(original.TasksSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(original.GetTasks(0).GetParameters().size(), 1);
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            auto ev = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
            UNIT_ASSERT(ev);
            TStart decoded;
            UNIT_ASSERT(decoded.Record.ParseFromString(ev->Get()->Record.SerializeAsString()));
            UNIT_ASSERT_VALUES_EQUAL(decoded.Record.GetStagePrograms().size(), 1);
            UNIT_ASSERT(!decoded.Record.GetTasks(0).HasProgram());
            UNIT_ASSERT(decoded.Record.GetTasks(0).GetParameters().empty());
            UNIT_ASSERT_VALUES_EQUAL(decoded.Record.GetTasks(1).GetProgram().GetRaw(), "singleton");
            UNIT_ASSERT(decoded.CalculateSerializedSize() + program.size() + value.size() < original.ByteSizeLong());
            // Compare the effective task seen by the runner with the old wire format.
            for (size_t i = 0; i < original.TasksSize(); ++i) {
                auto task = decoded.GetTaskSettings(*decoded.Record.MutableTasks(i));
                NYql::NDqProto::TDqTask effective(*task.GetTask());
                effective.MutableProgram()->CopyFrom(task.GetProgram());
                *effective.MutableParameters() = task.GetParameters();
                THashMap<TString, TString> params;
                task.CopyTaskParamsTo(params);
                for (const auto& [key, val] : params) {
                    UNIT_ASSERT(task.FindTaskParam(key));
                    UNIT_ASSERT_VALUES_EQUAL(*task.FindTaskParam(key), val);
                    (*effective.MutableTaskParams())[key] = val;
                }
                UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(original.GetTasks(i), effective));
            }
        }
    }

    Y_UNIT_TEST(VectorScoreTasksKeepRemotePlacement) {
        TKikimrRunner kikimr(TKikimrSettings().SetNodeCount(2).SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto remoteNode = runtime.GetNodeId(1);
        const auto remoteService = MakeKqpNodeServiceID(remoteNode);
        NActors::TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> requests(runtime, [&](const auto& ev) {
            return ev->Sender == executer;
        });

        runtime.RunCall([&] {
            const TString database = "/Root";
            NKikimrConfig::TTableServiceConfig config;
            config.MutableExecuterRetriesConfig()->SetMaxRetryNumber(1);
            NKqpProto::TKqpPhyTx txProto;
            txProto.AddStages();
            auto txHolder = std::make_shared<TKqpPhyTxHolder>(nullptr, &txProto, nullptr, nullptr);
            const IKqpGateway::TPhysicalTxData tx(txHolder, nullptr);
            const TVector<IKqpGateway::TPhysicalTxData> transactions;
            TKqpTasksGraph graph(database, transactions, nullptr, config.GetResourceManager(),
                config.GetAggregationConfig(), nullptr, {}, nullptr, false);
            graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
            const NYql::NDq::TStageId stageId(0, 0);
            graph.AddStageInfo(TStageInfo(stageId, 1, 0, TStageInfoMeta(tx)));
            auto& task = graph.AddTask(graph.GetStageInfo(stageId));
            task.Meta.ExpectedNodeId = remoteNode;
            auto& input = task.Inputs.front();
            input.Transform.ConstructInPlace().Type = "VectorSearchInputTransformer";
            input.Meta.VectorSearchSettings = graph.GetMeta().Allocate<NKikimrTxDataShard::TKqpVectorSearchSettings>();
            input.Meta.VectorSearchSettings->SetScoreColumnIndex(0);

            NKikimrKqp::TKqpNodeResources localResources;
            localResources.SetNodeId(executer.NodeId());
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
                .ResourcesSnapshot = {localResources},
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
            UNIT_ASSERT_VALUES_EQUAL(task.Meta.ExpectedNodeId.value(), remoteNode);

            planner.Submit();
            const auto [retrySent, retryError] = planner.SendStartKqpTasksRequest(0, remoteService);
            UNIT_ASSERT(retrySent);
            UNIT_ASSERT(!retryError);
            const auto [extraRetrySent, extraRetryError] =
                planner.SendStartKqpTasksRequest(0, MakeKqpNodeServiceID(executer.NodeId()));
            UNIT_ASSERT(!extraRetrySent);
            UNIT_ASSERT(!extraRetryError);
            return true;
        });

        runtime.WaitFor("initial start and retry", [&] { return requests.size() == 2; }, TDuration::Seconds(5));
        UNIT_ASSERT(AnyOf(requests, [&](const auto& request) {
            return request->GetRecipientRewrite().NodeId() == remoteNode;
        }));
        UNIT_ASSERT(AnyOf(requests, [&](const auto& request) {
            return request->GetRecipientRewrite().NodeId() == executer.NodeId();
        }));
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
