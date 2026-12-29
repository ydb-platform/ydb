#include <ydb/core/kqp/common/control.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/executer_actor/kqp_partition_helper.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/query_data/kqp_query_data.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/scope.h>

namespace NKikimr::NKqp {
namespace {

using TStart = TEvKqpNode::TEvStartKqpTasksRequest;

struct TTaskSpec {
    ui32 Tx;
    ui32 Stage;
    ui64 Shard = 0;
};

TQueryData::TPtr MakeParams() {
    return std::make_shared<TQueryData>(AppData()->FunctionRegistry, AppData()->TimeProvider, AppData()->RandomProvider);
}

void AddTx(TVector<IKqpGateway::TPhysicalTxData>& transactions, NKqpProto::TKqpPhyTx& tx, const TQueryData::TPtr& params) {
    tx.SetType(NKqpProto::TKqpPhyTx::TYPE_DATA);
    transactions.emplace_back(std::make_shared<TKqpPhyTxHolder>(nullptr, &tx, nullptr, nullptr), params);
}

std::unique_ptr<IEventHandle> PlanAndSend(const TActorId& executer, const TActorId& target,
    const TVector<IKqpGateway::TPhysicalTxData>& transactions, const TVector<TTaskSpec>& tasks, ui32 attempts = 1)
{
    const TString database = "/Root";
    const NKikimrConfig::TTableServiceConfig config;
    TKqpTasksGraph graph(database, transactions, transactions.front().Params->GetAllocState(), {},
        config.GetAggregationConfig(), nullptr, {}, nullptr);
    graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
    for (const auto& spec : tasks) {
        auto& task = graph.AddTask(graph.GetStageInfo(NYql::NDq::TStageId(spec.Tx, spec.Stage)));
        // Pin tasks to one request without depending on the placement strategy.
        task.Meta.Type = TTaskMeta::Scan;
        task.Meta.NodeId = target.NodeId();
        task.Meta.ShardId = spec.Shard;
        task.Meta.TaskParams.emplace("partition", ToString(task.Id));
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
        .WithProgressStats = false,
        .RlPath = {},
        .ExecuterSpan = span,
        .ExecuterRetriesConfig = config.GetExecuterRetriesConfig(),
        .LocalComputeTasks = false,
        .MkqlMemoryLimit = 0,
        .AsyncIoFactory = nullptr,
        .AllowSinglePartitionOpt = false,
        .FederatedQuerySetup = std::nullopt,
        .ResourceManager_ = {},
        .CaFactory_ = {},
        .BlockTrackingMode = {},
        .ArrayBufferMinFillPercentage = {},
        .BufferPageAllocSize = {},
        .VerboseMemoryLimitException = false,
        .CheckpointCoordinator = {},
        .EnableWatermarks = false,
    });
    if (auto error = planner.PlanExecution()) {
        return error;
    }
    for (ui32 i = 0; i < attempts; ++i) {
        auto [sent, error] = planner.SendStartKqpTasksRequest(0, target);
        UNIT_ASSERT(!error);
        UNIT_ASSERT(sent);
    }
    return nullptr;
}

void AddStringParam(TQueryData& data, const TString& value) {
    Ydb::TypedValue param;
    param.mutable_type()->set_type_id(Ydb::Type::STRING);
    param.mutable_value()->set_bytes_value(value);
    UNIT_ASSERT(data.AddTypedValueParam("$param", param));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPlanner) {
    Y_UNIT_TEST(StageProgramWireSizeScaling) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        auto wireSize = [&](ui32 tasks, bool share, size_t programSize, size_t paramSize) {
            runtime.RunCall([&] {
                AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(share);
                NKqpProto::TKqpPhyTx tx;
                auto* stage = tx.AddStages();
                stage->MutableProgram()->SetRaw(TString(programSize, 'p'));
                stage->AddProgramParameters("$param");
                auto params = MakeParams();
                AddStringParam(*params, TString(paramSize, 'v'));
                TVector<IKqpGateway::TPhysicalTxData> transactions;
                AddTx(transactions, tx, params);
                UNIT_ASSERT(!PlanAndSend(executer, target, transactions, TVector<TTaskSpec>(tasks, TTaskSpec{0, 0})));
                return true;
            });
            auto ev = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.TasksSize(), tasks);
            return ev->Get()->Record.ByteSizeLong();
        };

        // Keep protobuf length prefixes the same width so the delta counts only added payload bytes.
        constexpr size_t base = 32_KB;
        constexpr size_t delta = 4_KB;
        for (ui32 tasks : {1u, 2u, 8u, 32u}) {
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
            NKqpProto::TKqpPhyTx tx;
            auto* first = tx.AddStages();
            first->MutableProgram()->SetRaw(program);
            first->MutableProgram()->MutableSettings()->SetHasMapJoin(true);
            first->AddProgramParameters("$param");
            tx.AddStages()->MutableProgram()->SetRaw("singleton");
            auto params = MakeParams();
            AddStringParam(*params, value);
            TVector<IKqpGateway::TPhysicalTxData> transactions;
            AddTx(transactions, tx, params);
            const TVector<TTaskSpec> tasks{{0, 0, 11}, {0, 1}, {0, 0, 22}, {0, 0, 33}};

            AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(false);
            UNIT_ASSERT(!PlanAndSend(executer, target, transactions, tasks));
            const auto limit = GetMaxStartKqpTasksRequestSize();
            Y_DEFER { SetMaxStartKqpTasksRequestSize(limit); };
            SetMaxStartKqpTasksRequestSize(128_KB);
            auto error = PlanAndSend(executer, target, transactions, tasks);
            UNIT_ASSERT(error);
            UNIT_ASSERT_EQUAL(error->Get<TEvKqp::TEvAbortExecution>()->Record.GetStatusCode(), NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);

            AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(true);
            UNIT_ASSERT(!PlanAndSend(executer, target, transactions, tasks, 2));
            SetMaxStartKqpTasksRequestSize(64_KB);
            error = PlanAndSend(executer, target, transactions, tasks);
            UNIT_ASSERT(error);
            UNIT_ASSERT_EQUAL(error->Get<TEvKqp::TEvAbortExecution>()->Record.GetStatusCode(), NYql::NDqProto::StatusIds::LIMIT_EXCEEDED);
            return true;
        });

        auto legacy = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
        UNIT_ASSERT(legacy);
        const auto& original = legacy->Get()->Record;
        UNIT_ASSERT(original.GetStagePrograms().empty());
        UNIT_ASSERT_VALUES_EQUAL(original.TasksSize(), 4);
        UNIT_ASSERT(original.ByteSizeLong() > 128_KB);

        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            TVector<NYql::NDq::TDqTaskSettings> settings;
            {
                auto ev = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
                UNIT_ASSERT(ev);
                TStart decoded;
                UNIT_ASSERT(decoded.Record.ParseFromString(ev->Get()->Record.SerializeAsString()));
                UNIT_ASSERT(decoded.Record.ByteSizeLong() < 128_KB);
                UNIT_ASSERT_VALUES_EQUAL(decoded.Record.GetStagePrograms().size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(decoded.Record.GetTasks(1).GetProgram().GetRaw(), "singleton");
                for (auto& task : *decoded.Record.MutableTasks()) {
                    if (task.GetStageId() == 0) {
                        UNIT_ASSERT(!task.HasProgram());
                        UNIT_ASSERT(task.GetParameters().empty());
                    }
                    settings.push_back(decoded.GetTaskSettings(task));
                }
            }

            // Only the settings retain the decoded arena. Both copies and moves must keep it alive.
            UNIT_ASSERT_VALUES_EQUAL(settings.size(), 4);
            const auto copy = settings.front();
            UNIT_ASSERT(&copy.GetProgram() == &settings[2].GetProgram());
            UNIT_ASSERT(&copy.GetParameters() == &settings[3].GetParameters());
            UNIT_ASSERT(BuildInitialTaskResources(*copy.GetTask(), copy.GetProgram()).HeavyProgram);
            for (size_t i = 0; i < settings.size(); ++i) {
                const auto& task = settings[i];
                NYql::NDqProto::TDqTask effective(*task.GetTask());
                effective.MutableProgram()->CopyFrom(task.GetProgram());
                *effective.MutableParameters() = task.GetParameters();
                UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(original.GetTasks(i), effective));
            }
            settings.clear();
            auto& app = runtime.GetAppData(0);
            TQueryData data(app.FunctionRegistry, app.TimeProvider, app.RandomProvider);
            auto guard = data.TypeEnv().BindAllocator();
            auto* type = NMiniKQL::TDataType::Create(NUdf::TDataType<char*>::Id, data.TypeEnv());
            NUdf::TUnboxedValue param;
            copy.GetParameterValue("$param", type, data.TypeEnv(), data.HolderFactory(), param);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(param.AsStringRef()), value);
        }
    }

    Y_UNIT_TEST(KeepCollidingStageIndexesInline) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        runtime.RunCall([&] {
            AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(true);
            NKqpProto::TKqpPhyTx a, b;
            for (auto* tx : {&a, &b}) {
                auto* stage = tx->AddStages();
                stage->MutableProgram()->SetRaw(tx == &a ? "A" : "B");
                stage->AddProgramParameters("$param");
            }
            a.AddStages()->MutableProgram()->SetRaw("shared");
            auto left = MakeParams();
            auto right = MakeParams();
            AddStringParam(*left, "left");
            AddStringParam(*right, "right");
            TVector<IKqpGateway::TPhysicalTxData> transactions;
            AddTx(transactions, a, left);
            AddTx(transactions, b, right);
            // A late collision must cancel sharing for all previously seen tasks of stage 0.
            UNIT_ASSERT(!PlanAndSend(executer, target, transactions,
                {{0, 0}, {0, 0}, {0, 1}, {0, 1}, {1, 0}}));
            return true;
        });
        auto ev = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
        UNIT_ASSERT(ev);
        const auto& request = ev->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(request.TasksSize(), 5);
        UNIT_ASSERT_VALUES_EQUAL(request.GetStagePrograms().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.GetStagePrograms().at(1).GetProgram().GetRaw(), "shared");
        UNIT_ASSERT_VALUES_EQUAL(request.GetTasks(0).GetProgram().GetRaw(), "A");
        UNIT_ASSERT_VALUES_EQUAL(request.GetTasks(1).GetProgram().GetRaw(), "A");
        UNIT_ASSERT_VALUES_EQUAL(request.GetTasks(4).GetProgram().GetRaw(), "B");
        UNIT_ASSERT(request.GetTasks(0).GetParameters().at("$param").GetRaw() !=
                    request.GetTasks(4).GetParameters().at("$param").GetRaw());
    }

    Y_UNIT_TEST(KeepShardParametersInline) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        NYql::NDqProto::TData full, partition;
        runtime.RunCall([&] {
            NKqpProto::TKqpPhyTx tx;
            auto* stage = tx.AddStages();
            stage->MutableProgram()->SetRaw("with shard parameter");
            stage->AddProgramParameters("$rows");
            auto params = MakeParams();
            Ydb::TypedValue rows;
            rows.mutable_type()->mutable_list_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
            rows.mutable_value()->add_items()->set_uint64_value(10);
            rows.mutable_value()->add_items()->set_uint64_value(20);
            UNIT_ASSERT(params->AddTypedValueParam("$rows", rows));
            {
                auto guard = params->TypeEnv().BindAllocator();
                auto* type = static_cast<NMiniKQL::TListType*>(params->GetParameterType("$rows"));
                NMiniKQL::TUnboxedValueVector values;
                values.emplace_back(NUdf::TUnboxedValuePod(ui64(20)));
                UNIT_ASSERT(params->AddShardParam(22, "$rows", type->GetItemType(), std::move(values)));
            }
            full = params->SerializeParamValue("$rows");
            partition = params->GetShardParam(22, "$rows");
            UNIT_ASSERT(full.GetRaw() != partition.GetRaw());
            TVector<IKqpGateway::TPhysicalTxData> transactions;
            AddTx(transactions, tx, params);
            for (bool share : {false, true}) {
                AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(share);
                UNIT_ASSERT(!PlanAndSend(executer, target, transactions, {{0, 0, 11}, {0, 0, 22}}));
            }
            return true;
        });
        for (ui32 i = 0; i < 2; ++i) {
            auto ev = runtime.GrabEdgeEventRethrow<TStart>(target, TDuration::Seconds(5));
            UNIT_ASSERT(ev);
            const auto& request = ev->Get()->Record;
            UNIT_ASSERT(request.GetStagePrograms().empty());
            UNIT_ASSERT_VALUES_EQUAL(request.TasksSize(), 2);
            UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(full, request.GetTasks(0).GetParameters().at("$rows")));
            UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(partition, request.GetTasks(1).GetParameters().at("$rows")));
        }
    }

    Y_UNIT_TEST(SharedProgramCountsTowardsTaskLimit) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto executer = runtime.AllocateEdgeActor();
        const auto target = runtime.AllocateEdgeActor();
        runtime.RunCall([&] {
            AppData()->FeatureFlags.SetEnableKqpStageProgramSharing(true);
            NKqpProto::TKqpPhyTx tx;
            tx.AddStages()->MutableProgram()->SetRaw(TString(48_MB, 'p'));
            TVector<IKqpGateway::TPhysicalTxData> transactions;
            AddTx(transactions, tx, MakeParams());
            auto error = PlanAndSend(executer, target, transactions, {{0, 0}, {0, 0}});
            UNIT_ASSERT(error);
            UNIT_ASSERT_EQUAL(error->Get<TEvKqp::TEvAbortExecution>()->Record.GetStatusCode(), NYql::NDqProto::StatusIds::ABORTED);
            return true;
        });
    }
}

} // namespace NKikimr::NKqp
