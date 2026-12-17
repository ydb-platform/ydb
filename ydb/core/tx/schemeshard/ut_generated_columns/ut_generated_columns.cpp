#include <ydb/core/base/counters.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/memory_controller/memory_controller.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tablet_flat/flat_exec_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/build_index/generated_column.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/buffer_data.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/datashard/change_record.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers_flags_n.h>
#include <ydb/core/tx/schemeshard/ut_helpers/mediator_timecast.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/library/generated_columns/row_program.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/lib/value/value.h>

#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/size_literals.h>
#include <util/string/printf.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

void EnableGeneratedColumns(TTestActorRuntime& runtime) {
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(true);
}

class TGeneratedTestMemoryInfo final : public NKikimr::NMemory::IProcessMemoryInfoProvider {
public:
    NKikimr::NMemory::TProcessMemoryInfo Get() const override {
        return {0, 0, {}, 8_GB, {}, {}};
    }
};

void StartGeneratedMemoryController(TTestActorRuntime& runtime) {
    const auto service = NKikimr::NMemory::MakeMemoryControllerId();
    for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
        if (runtime.GetLocalServiceId(service, node)) {
            continue;
        }
        NKikimrConfig::TMemoryControllerConfig config;
        config.SetHardLimitBytes(8_GB);
        NKikimr::NMemory::TResourceBrokerConfig resourceBrokerConfig;
        resourceBrokerConfig.LimitBytes = 1_GB;
        const auto controller = runtime.Register(NKikimr::NMemory::CreateMemoryController(TDuration::Seconds(1),
            MakeIntrusive<TGeneratedTestMemoryInfo>(), config, resourceBrokerConfig, runtime.GetAppData(node).Counters), node);
        runtime.RegisterService(service, controller, node);
        runtime.EnableScheduleForActor(controller);
    }
}

void EnableStoredGeneratedBackfill(TTestActorRuntime& runtime) {
    EnableGeneratedColumns(runtime);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
    StartGeneratedMemoryController(runtime);
}

auto GeneratedCounter(TTestActorRuntime& runtime, const TString& name) {
    return GetServiceCounters(runtime.GetAppData().Counters, "tablets")
        ->GetSubgroup("subsystem", "generated_column_backfill")->GetCounter(name);
}

void CheckGeneratedBrokerUsage(TTestActorRuntime& runtime, const TVector<ui64>& shards, ui64 running, ui64 waiting) {
    using NResourceBroker::TEvResourceBroker;
    const auto sender = runtime.AllocateEdgeActor();
    runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), sender, new TEvResourceBroker::TEvQueueUsageRequest()));
    const auto response = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvQueueUsageResponse>(sender);
    ui64 actualRunning = 0, actualWaiting = 0;
    for (const auto& queue : response->Get()->Queues) {
        if (queue.Name != "queue_build_index") continue;
        for (const auto& tablet : queue.Tablets) {
            if (Find(shards, tablet.TabletId) != shards.end()) {
                actualRunning += tablet.Running;
                actualWaiting += tablet.Waiting;
            }
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(actualRunning, running);
    UNIT_ASSERT_VALUES_EQUAL(actualWaiting, waiting);
}

bool IsGeneratedUpload(const TEvDataShard::TEvUploadRowsRequest::TPtr& event) {
    return event->Get()->Record.HasFillIfUnset();
}

auto CreateGeneratedSourceTable(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, TStringBuf sourceType) {
    TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
        Name: "Table"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "a" Type: ")" << sourceType << R"(" }
        KeyColumnNames: ["key"]
    )");
    env.TestWaitNotification(runtime, txId);
    return DescribePath(runtime, "/MyRoot/Table", true);
}

void SeedGeneratedInt32Rows(TTestActorRuntime& runtime, ui64 shard, ui32 count = 1) {
    TStringBuilder program;
    program << "((let row '('('a (Int32 '41)))) (return (AsList ";
    for (ui32 key = 1; key <= count; ++key) {
        program << "(UpdateRow '__user__Table '('('key (Uint32 '" << key << "))) row)";
    }
    program << ")))";
    NKikimrMiniKQL::TResult written;
    TString error;
    UNIT_ASSERT_VALUES_EQUAL_C(LocalMiniKQL(runtime, shard, program, written, error), NKikimrProto::OK, error);
    UNIT_ASSERT_C(error.empty(), error);
}

void CheckGeneratedInt32Values(TTestActorRuntime& runtime, ui64 shard, i32 expected) {
    const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
    const auto rows = NClient::TValue::Create(data)["Result"]["List"];
    UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 1u, data.DebugString());
    for (size_t i = 0; i < rows.Size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL_C(static_cast<i32>(rows[i]["g"]), expected, data.DebugString());
    }
}

void CheckGeneratedBuildMetadata(TTestActorRuntime& runtime, ui64 buildId, const TString& text,
    const TString& dependency, bool terminal, Ydb::Type::PrimitiveTypeId outputType = Ydb::Type::INT32)
{
    auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
    UNIT_ASSERT(ss);
    const auto& column = ss->IndexBuilds.at(TIndexBuildId(buildId))->BuildColumns.front();
    UNIT_ASSERT_VALUES_EQUAL(column.GeneratedProgram.empty(), terminal);
    const auto persisted = LocalMiniKQL(runtime, TTestTxConfig::SchemeShard, R"((
        (let range '('('Id (Null) (Void)) '('ColumnNo (Null) (Void))))
        (return (AsList (SetResult 'Result
            (SelectRange 'BuildColumnOperationSettings range '('Id 'GeneratedProgram 'DefaultFromExpression 'BuildColumnId) '()))))
    ))");
    const auto rows = NClient::TValue::Create(persisted)[0]["List"];
    UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[0]["Id"]), buildId);
    UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["GeneratedProgram"]).empty(), terminal);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["BuildColumnId"]), column.ColumnId);
    UNIT_ASSERT_VALUES_UNEQUAL(column.ColumnId, 0u);
    const auto schema = DescribePath(runtime, "/MyRoot/Table");
    for (const auto& liveColumn : schema.GetPathDescription().GetTable().GetColumns()) {
        if (liveColumn.GetName() == column.ColumnName) {
            UNIT_ASSERT_VALUES_EQUAL(liveColumn.GetId(), column.ColumnId);
            UNIT_ASSERT_VALUES_EQUAL(liveColumn.GetIsBuildInProgress(), !terminal);
        }
    }
    NKikimrSchemeOp::TDefaultExpressionColumnDescription persistedExpression;
    UNIT_ASSERT(persistedExpression.ParseFromString(TString(rows[0]["DefaultFromExpression"])));
    UNIT_ASSERT_VALUES_EQUAL(persistedExpression.GetExprText(), text);
    UNIT_ASSERT(column.DefaultFromExpression);
    const auto get = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
    const auto list = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
    UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
    for (const auto* build : {&get.GetIndexBuild(), &list.GetEntries(0)}) {
        const auto& operation = build->GetSettings().column_build_operation();
        UNIT_ASSERT_VALUES_EQUAL(operation.GetBuildIndexId(), buildId);
        UNIT_ASSERT_VALUES_EQUAL(operation.GetTable(), "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(operation.column_size(), 1);
        const auto& actual = operation.column(0);
        UNIT_ASSERT_C(actual.has_default_from_expression(), actual.DebugString());
        const auto& expression = actual.default_from_expression();
        UNIT_ASSERT_VALUES_EQUAL(expression.GetExprText(), text);
        UNIT_ASSERT_VALUES_EQUAL(expression.DependencyColumnNamesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(expression.GetDependencyColumnNames(0), dependency);
        UNIT_ASSERT(expression.GetStored());
        UNIT_ASSERT(!expression.HasWritable());
        UNIT_ASSERT(!expression.HasExprTextVersion());
        UNIT_ASSERT_VALUES_EQUAL(actual.GetColumnName(), "g");
        UNIT_ASSERT_VALUES_EQUAL(actual.GetColumnId(), column.ColumnId);
        UNIT_ASSERT(actual.HasColumnId());
        UNIT_ASSERT_VALUES_EQUAL(actual.GetNotNull(), column.NotNull);
        UNIT_ASSERT_VALUES_EQUAL(actual.GetFamily(), column.FamilyName);
        UNIT_ASSERT_VALUES_EQUAL(int(actual.default_from_literal().type().type_id()), int(outputType));
        UNIT_ASSERT(!actual.default_from_literal().has_value());
        UNIT_ASSERT(!actual.HasGeneratedProgram());
        UNIT_ASSERT(!actual.has_default_from_sequence());
    }
}

void CreateTableWithVirtualColumn(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId, const TString& tableName,
    const TString& tableDescription, const TString& virtualColumn, bool alterAddColumn)
{
    const TString nameField = TStringBuilder() << "Name: \"" << tableName << "\"\n";
    TestCreateTable(runtime, ++txId, "/MyRoot", nameField + tableDescription + (alterAddColumn ? TString() : virtualColumn));
    env.TestWaitNotification(runtime, txId);
    if (alterAddColumn) {
        TestAlterTable(runtime, ++txId, "/MyRoot", nameField + virtualColumn);
        env.TestWaitNotification(runtime, txId);
    }
}

const NKikimrSchemeOp::TColumnDescription* FindColumn(const NKikimrScheme::TEvDescribeSchemeResult& describe, const TString& name) {
    const auto& table = describe.GetPathDescription().GetTable();
    for (const auto& column : table.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

NKikimrSchemeOp::TTableDescription GetDataShardTableDescription(TTestActorRuntime& runtime, const TString& path) {
    auto describe = DescribePath(runtime, path, /* returnPartitioning */ true);
    const auto& partitions = describe.GetPathDescription().GetTablePartitions();
    UNIT_ASSERT_C(partitions.size() > 0, "no partitions for " << path);
    const ui64 datashardTabletId = partitions.Get(0).GetDatashardId();

    auto sender = runtime.AllocateEdgeActor();
    runtime.SendToPipe(datashardTabletId, sender, new TEvDataShard::TEvGetInfoRequest(), 0, GetPipeConfigWithRetries());

    TAutoPtr<IEventHandle> handle;
    auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(handle);

    const auto tableName = TStringBuf(path).RNextTok('/');
    for (const auto& table : response->Record.GetUserTables()) {
        if (table.GetName() == tableName) {
            return table.GetDescription();
        }
    }

    UNIT_FAIL("table " << path << " not found on datashard " << datashardTabletId);
    return {};
}

const NKikimrSchemeOp::TColumnDescription* FindDataShardColumn(
    const NKikimrSchemeOp::TTableDescription& description, const TString& name)
{
    for (const auto& column : description.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

void CheckGeneratedColumn(const NKikimrScheme::TEvDescribeSchemeResult& describe, const TString& name, const TString& expectedExprText,
    bool expectedStored, const TVector<TString>& expectedDependencies)
{
    const auto* column = FindColumn(describe, name);
    UNIT_ASSERT_C(column, "column '" << name << "' not found in describe result: " << describe.ShortDebugString());

    UNIT_ASSERT_C(column->HasDefaultFromExpression(), "column '" << name << "' is not generated: " << column->ShortDebugString());

    const auto& generated = column->GetDefaultFromExpression();
    UNIT_ASSERT_VALUES_EQUAL(generated.GetExprText(), expectedExprText);
    UNIT_ASSERT_VALUES_EQUAL(generated.GetStored(), expectedStored);
    UNIT_ASSERT(generated.HasExprTextVersion());
    UNIT_ASSERT_VALUES_EQUAL(generated.GetExprTextVersion(), 1u);

    TVector<TString> dependencies(generated.GetDependencyColumnNames().begin(), generated.GetDependencyColumnNames().end());
    UNIT_ASSERT_VALUES_EQUAL_C(dependencies.size(), expectedDependencies.size(), "dependency mismatch: " << generated.ShortDebugString());
    for (size_t i = 0; i < expectedDependencies.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(dependencies[i], expectedDependencies[i]);
    }
}

TString MakeStoredGeneratedTestProgram(TTestActorRuntime& runtime, TStringBuf dependency, NUdf::EDataSlot sourceType, TMaybe<i32> increment) {
    NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    NMiniKQL::TTypeEnvironment env(alloc);
    NMiniKQL::TProgramBuilder builder(env, *runtime.GetAppData().FunctionRegistry);
    auto* dependencyType = builder.NewOptionalType(builder.NewDataType(sourceType));
    const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(env).Add(dependency, dependencyType).Build());
    auto value = builder.Member(row, dependency);
    if (sourceType != NUdf::EDataSlot::Int32 && sourceType != NUdf::EDataSlot::String) {
        value = builder.Cast(value, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
    }
    if (increment) {
        value = builder.Add(value, builder.NewDataLiteral<i32>(*increment));
    }
    return NGeneratedColumns::SerializeRowProgram(row, value, env);
}

std::unique_ptr<TEvIndexBuilder::TEvCreateRequest> MakeStoredGeneratedBuildRequest(
    ui64 buildId, const TString& expr, const TString& dependency, TString program,
    Ydb::Type::PrimitiveTypeId outputType = Ydb::Type::INT32)
{
    Ydb::TypedValue type;
    type.mutable_type()->set_type_id(outputType);
    auto request = CreateBuildColumnRequest(buildId, "/MyRoot", "/MyRoot/Table", "g", type);
    auto* column = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0);
    auto* expression = column->mutable_default_from_expression();
    expression->SetExprText(expr);
    expression->SetStored(true);
    expression->AddDependencyColumnNames(dependency);
    column->SetGeneratedProgram(std::move(program));
    return request;
}

std::unique_ptr<TEvIndexBuilder::TEvCreateRequest> MakeStoredGeneratedIncrementRequest(TTestActorRuntime& runtime, ui64 buildId) {
    return MakeStoredGeneratedBuildRequest(buildId, "a + 1", "a", MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::Int32, 1));
}

NKikimrIndexBuilder::TEvCreateResponse SendStoredGeneratedBuildRequest(
    TTestActorRuntime& runtime, const TActorId& sender, std::unique_ptr<TEvIndexBuilder::TEvCreateRequest> request,
    Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS)
{
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
    const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
    const auto& record = response->Get()->Record;
    UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), expected, record.DebugString());
    return record;
}

auto CreateGeneratedPeerSource(TTestActorRuntime& runtime, TTestEnv& env, ui64& txId) {
    TestCreateTable(runtime, ++txId, "/MyRoot", R"(
        Name: "Table"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "a" Type: "Int32" }
        Columns { Name: "neighbor" Type: "Uint32" }
        KeyColumnNames: ["key"]
        SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 100 } } } }
    )");
    env.TestWaitNotification(runtime, txId);
    const auto describe = DescribePath(runtime, "/MyRoot/Table", true);
    UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().TablePartitionsSize(), 2);
    for (ui32 partition = 0; partition < 2; ++partition) {
        for (ui32 i = 1; i <= 4; ++i) {
            const ui32 key = partition * 100 + i;
            UploadRow(runtime, describe, partition, {FindColumn(describe, "key")->GetId()},
                {FindColumn(describe, "a")->GetId(), FindColumn(describe, "neighbor")->GetId()},
                {TCell::Make(key)}, {TCell::Make<i32>(41), TCell::Make(key)});
        }
    }
    auto& limits = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
    limits.SetMaxEvaluationBatchRows(1);
    limits.SetMaxEvaluationBatchBytes(1024);
    limits.SetMaxResultBatchBytes(1024);

    return describe;
}

ui64 WaitForGeneratedRowsCheckpoint(TTestActorRuntime& runtime) {
    ui64 total = 0;
    runtime.WaitFor("generated acknowledged rows persisted", [&] {
        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed"});
        const auto counters = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(counters.Size(), 2u);
        total = 0;
        for (size_t i = 0; i < counters.Size(); ++i) {
            if (!counters[i]["RowsProcessed"].IsNull()) {
                total += static_cast<ui64>(counters[i]["RowsProcessed"]);
            }
        }
        return total > 0;
    }, TDuration::Seconds(30));
    return total;
}

}   // namespace

Y_UNIT_TEST_SUITE(TSchemeShardGeneratedColumnsTest) {
    Y_UNIT_TEST_TWIN(GeneratedLockAcceptanceSurvivesRestart, Active) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = source.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        NKikimrScheme::TEvModifySchemeTransaction original;
        auto observe = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& event) {
            if (event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock) {
                if (original.GetTxId()) {
                    UNIT_ASSERT_VALUES_EQUAL(original.GetTxId(), event->Get()->Record.GetTxId());
                }
                original.CopyFrom(event->Get()->Record);
            }
        });
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return Active && original.GetTxId() && event->Get()->Record.GetTransaction().GetTxId() == original.GetTxId();
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return original.GetTxId() && event->Get()->Record.GetTxId() == original.GetTxId();
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alters(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        });
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        runtime.WaitFor("original lock accepted", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        const auto lockId = original.GetTxId();
        UNIT_ASSERT_VALUES_UNEQUAL(lockId, 0u);
        if (Active) {
            runtime.WaitFor("original lock before plan", [&] { return !plans.empty(); }, TDuration::Seconds(30));
            plans.clear();
        } else {
            env.TestWaitNotification(runtime, lockId);
        }
        replies.clear(); // Drop only the genuine Accepted, after the operation is durable.
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == lockId && event->Sender == event->Recipient;
        });
        SetSchemeshardReadOnlyMode(runtime, true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("original lock recovery", [&] { return !completion.empty() || !replies.empty(); }, TDuration::Seconds(30));
        auto getBuild = [&] {
            const auto reader = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, reader, GetBuildIndexRequest("/MyRoot", buildId));
            return runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(reader)->Get()->Record;
        };
        if (completion.empty()) {
            UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
            replies.Unblock();
            runtime.WaitFor("accepted lock recovered or build lost", [&] {
                return !completion.empty() || getBuild().GetStatus() != Ydb::StatusIds::SUCCESS;
            });
            UNIT_ASSERT_VALUES_EQUAL_C(getBuild().GetStatus(), Ydb::StatusIds::SUCCESS, "Accepted lock lost its durable build");
        }
        UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), lockId);
        const auto actor = completion.front()->Sender;
        completion.clear();
        auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(lockId, TTestTxConfig::SchemeShard);
        replay->Record.CopyFrom(original);
        runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        runtime.WaitFor("real read-only lock refusal", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
        replies.Stop().Unblock();
        runtime.WaitFor("original lock still awaited", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(getBuild().GetStatus(), Ydb::StatusIds::SUCCESS);
        SetSchemeshardReadOnlyMode(runtime, false);
        completion.clear();
        if (Active) {
            plans.clear();
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("original lock resumed completion", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        if (Active) {
            runtime.WaitFor("original lock resumed plan", [&] { return !plans.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(plans.front()->Get()->Record.GetTransaction().GetTxId(), lockId);
            plans.Stop().Unblock();
            env.TestWaitNotification(runtime, lockId);
        }
        completion.Stop().Unblock();
        runtime.WaitFor("generated ALTER after original lock", [&] { return !alters.empty(); }, TDuration::Seconds(30));
        alters.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        CheckGeneratedInt32Values(runtime, shard, 42);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }
    Y_UNIT_TEST_TWIN(GeneratedUnacceptedLockIsNotRecovered, ForeignOwner) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            return event->Sender == event->Recipient &&
                event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        runtime.WaitFor("unaccepted generated lock", [&] { return !locks.empty(); }, TDuration::Seconds(30));
        const auto lockId = locks.front()->Get()->Record.GetTxId();
        const auto foreignId = ++txId;
        if (ForeignOwner) {
            TestLock(runtime, foreignId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, foreignId);
            UNIT_ASSERT_VALUES_UNEQUAL(foreignId, lockId);
            locks.Stop().Unblock();
            const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        } else {
            SetSchemeshardReadOnlyMode(runtime, true);
            locks.clear();
            locks.Stop();
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [&](const auto& event) {
                return event->Get()->Record.GetTxId() == lockId;
            });
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            runtime.WaitFor("unaccepted lock read-only refusal", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(refusal.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
            refusal.Stop().Unblock();
        }
        runtime.WaitFor("unaccepted build forgotten", [&] {
            const auto reader = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, reader, GetBuildIndexRequest("/MyRoot", buildId));
            const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(reader);
            return missing->Get()->Record.GetStatus() != Ydb::StatusIds::SUCCESS;
        }, TDuration::Seconds(30));
        SetSchemeshardReadOnlyMode(runtime, false);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        if (ForeignOwner) {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "blocked" Type: "Uint32" })",
                {{NKikimrScheme::StatusMultipleModifications, TStringBuilder() << "has been locked by tx: " << foreignId}});
            TestUnlock(runtime, ++txId, foreignId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, txId);
        }
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }
    Y_UNIT_TEST_TWIN(GeneratedAlterAcceptanceSurvivesRestart, Active) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = source.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        const auto isAlter = [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        };
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alters(runtime, isAlter);
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated ALTER", [&] { return !alters.empty(); }, TDuration::Seconds(30));
        const auto original = alters.front()->Get()->Record;
        const auto alterTxId = original.GetTxId();
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return Active && event->Get()->Record.GetTransaction().GetTxId() == alterTxId;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == alterTxId;
        });
        alters.Stop().Unblock();
        runtime.WaitFor("accepted generated ALTER", [&] { return !accepted.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(accepted.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        if (Active) {
            runtime.WaitFor("active ALTER before plan", [&] { return !plans.empty(); }, TDuration::Seconds(30));
        } else {
            env.TestWaitNotification(runtime, alterTxId);
        }
        ui32 columnId = 0;
        if (!Active) {
            const auto hidden = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT(FindColumn(hidden, "g"));
            UNIT_ASSERT(FindColumn(hidden, "g")->GetIsBuildInProgress());
            columnId = FindColumn(hidden, "g")->GetId();
        }
        accepted.clear(); // Lose only the genuine Accepted; the original operation remains durable.
        accepted.Stop();
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == alterTxId && event->Sender == event->Recipient;
        });
        if (Active) {
            plans.clear();
            SetSchemeshardReadOnlyMode(runtime, true);
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("original ALTER completion subscription", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), alterTxId);
        if (Active) {
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [&](const auto& event) {
                return event->Get()->Record.GetTxId() == alterTxId;
            });
            const auto actor = completion.front()->Sender;
            auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(alterTxId, TTestTxConfig::SchemeShard);
            replay->Record.CopyFrom(original);
            completion.clear();
            runtime.Send(new IEventHandle(actor, actor, replay.Release()));
            runtime.WaitFor("real read-only ALTER refusal", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(refusal.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
            refusal.Stop().Unblock();
            runtime.WaitFor("accepted ALTER preserved after refusal", [&] { return !completion.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), alterTxId);
            SetSchemeshardReadOnlyMode(runtime, false);
            plans.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            runtime.WaitFor("resumed original ALTER plan", [&] { return !plans.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(plans.front()->Get()->Record.GetTransaction().GetTxId(), alterTxId);
            plans.Stop().Unblock();
            env.TestWaitNotification(runtime, alterTxId);
            const auto hidden = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT(FindColumn(hidden, "g"));
            UNIT_ASSERT(FindColumn(hidden, "g")->GetIsBuildInProgress());
            columnId = FindColumn(hidden, "g")->GetId();
        }
        completion.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        auto finalTable = DescribePath(runtime, "/MyRoot/Table");
        auto* column = FindColumn(finalTable, "g");
        UNIT_ASSERT_C(!column || !column->GetIsBuildInProgress(), "Terminal generated build left a hidden column: " << build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(column);
        UNIT_ASSERT_VALUES_UNEQUAL(column->GetId(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(column->GetId(), columnId);
        UNIT_ASSERT_VALUES_EQUAL(column->GetType(), "Int32");
        CheckGeneratedInt32Values(runtime, shard, 42);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }
    Y_UNIT_TEST_TWIN(GeneratedIgnoresLateAlterReply, ProposalReply) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        const auto buildId = ++txId;
        auto* coordinator = dynamic_cast<TSchemeShard*>(runtime.FindActor(schemeShard));
        UNIT_ASSERT(coordinator);
        const auto state = [&] {
            return coordinator->IndexBuilds.at(TIndexBuildId(buildId))->State;
        };

        ui64 alterId = 0;
        auto observeAlter = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() == schemeShard && record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable)
            {
                alterId = record.GetTxId();
            }
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> alterAccepted(runtime, [&](const auto& event) {
            return ProposalReply && alterId && event->Get()->Record.GetTxId() == alterId
                && event->GetRecipientRewrite() == schemeShard;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> alterCompleted(runtime, [&](const auto& event) {
            return !ProposalReply && alterId && event->Get()->Record.GetTxId() == alterId
                && event->GetRecipientRewrite() == schemeShard;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiate(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return event->GetRecipientRewrite() == schemeShard && record.TransactionSize() == 1
                && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnBuild;
        });

        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("first ALTER reply", [&] { return ProposalReply ? !alterAccepted.empty() : !alterCompleted.empty(); },
            TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(state(), TIndexBuildInfo::EState::AlterMainTable);
        if (ProposalReply) {
            UNIT_ASSERT_VALUES_EQUAL(alterAccepted.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        }
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        if (!ProposalReply) {
            runtime.WaitFor("second real completion of the same ALTER", [&] { return alterCompleted.size() >= 2; },
                TDuration::Seconds(30));
            alterCompleted.Unblock(1);
        }
        runtime.WaitFor("build advanced to Initiating", [&] { return !initiate.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(state(), TIndexBuildInfo::EState::Initiating);
        observeAlter.Remove();
        bool lateReplyDelivered = false;
        auto observeAccepted = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& event) {
            if (ProposalReply && event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetTxId() == alterId) {
                lateReplyDelivered = state() == TIndexBuildInfo::EState::Initiating;
            }
        });
        auto observeCompleted = runtime.AddObserver<TEvSchemeShard::TEvNotifyTxCompletionResult>([&](const auto& event) {
            if (!ProposalReply && event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetTxId() == alterId) {
                lateReplyDelivered = state() == TIndexBuildInfo::EState::Initiating;
            }
        });
        alterAccepted.Stop().Unblock();
        alterCompleted.Stop().Unblock();
        runtime.WaitFor("late ALTER reply delivered in Initiating", [&] { return lateReplyDelivered; }, TDuration::Seconds(30));
        initiate.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT_C(build.GetIndexBuild().GetIssues().empty(), build.DebugString());
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }

    Y_UNIT_TEST(GeneratedAlterDoesNotAdoptConflictingColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = source.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        runtime.WaitFor("registered build before table lock", [&] { return !locks.empty(); }, TDuration::Seconds(30));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "g" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
        const auto ordinary = DescribePath(runtime, "/MyRoot/Table");
        const auto columnId = FindColumn(ordinary, "g")->GetId();
        NKikimrMiniKQL::TResult written;
        TString error;
        const TString program = "((let row '('('g (Int32 '77)))) (return (AsList "
            "(UpdateRow '__user__Table '('('key (Uint32 '1))) row))))";
        UNIT_ASSERT_VALUES_EQUAL_C(LocalMiniKQL(runtime, shard, program, written, error), NKikimrProto::OK, error);
        UNIT_ASSERT_C(error.empty(), error);
        ui64 alterTxId = 0;
        auto alter = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& event) {
            if (event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable) {
                alterTxId = event->Get()->Record.GetTxId();
            }
        });
        NKikimrScheme::EStatus alterStatus = NKikimrScheme::StatusSuccess;
        auto result = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& event) {
            if (alterTxId && event->Get()->Record.GetTxId() == alterTxId) {
                alterStatus = event->Get()->Record.GetStatus();
            }
        });
        locks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_UNEQUAL(alterTxId, 0u);
        UNIT_ASSERT_VALUES_EQUAL(alterStatus, NKikimrScheme::StatusInvalidParameter);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        const auto preserved = DescribePath(runtime, "/MyRoot/Table");
        const auto* column = FindColumn(preserved, "g");
        UNIT_ASSERT(column);
        UNIT_ASSERT_VALUES_EQUAL(column->GetId(), columnId);
        UNIT_ASSERT_VALUES_EQUAL(column->GetType(), "Int32");
        UNIT_ASSERT(!column->GetIsBuildInProgress());
        UNIT_ASSERT(!column->HasDefaultFromExpression());
        CheckGeneratedInt32Values(runtime, shard, 77);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }

    Y_UNIT_TEST(AddStoredGeneratedRequiresSeparateFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableAddColumnGeneratedStored());

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            Columns { Name: "created" Type: "Int32"
                DefaultFromExpression { ExprText: "a + 1" Stored: true DependencyColumnNames: ["a"] } }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "created", "a + 1", true, {"a"});
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);

        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, ++txId),
            Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        UNIT_ASSERT(!FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "g"));

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
        StartGeneratedMemoryController(runtime);
        const auto buildId = ++txId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alter(runtime, [](const auto& event) {
            const auto& transactions = event->Get()->Record.GetTransaction();
            return transactions.size() == 1 && transactions[0].GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        });
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated column schema installation", [&] { return !alter.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(false);
        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(false);
        alter.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(after, "g", "a + 1", true, {"a"});
        UNIT_ASSERT(!FindColumn(after, "g")->GetIsBuildInProgress());
        CheckGeneratedInt32Values(runtime, shard, 42);
    }

    Y_UNIT_TEST(AddStoredGeneratedRejectsInvalidBuildSettings) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();

        auto writable = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
        auto* defaultExpression = writable->Record.MutableSettings()->mutable_column_build_operation()
            ->mutable_column(0)->mutable_default_from_expression();
        defaultExpression->SetWritable(true);
        defaultExpression->SetExprText("42");
        defaultExpression->ClearDependencyColumnNames();
        const auto rejected = SendStoredGeneratedBuildRequest(runtime, sender, std::move(writable), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "Column addition with a DEFAULT expression is not supported");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));

        const auto checkNotRegistered = [&](ui64 buildId) {
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", buildId));
            const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
                response->Get()->Record.DebugString());
        };

        Ydb::Type listType;
        listType.mutable_list_type()->mutable_item()->set_type_id(Ydb::Type::INT32);
        Ydb::Type unspecifiedType;
        unspecifiedType.set_type_id(Ydb::Type::PRIMITIVE_TYPE_ID_UNSPECIFIED);
        const Ydb::Type* invalidTypes[] = {nullptr, &listType, &unspecifiedType};
        for (const auto* invalidType : invalidTypes) {
            auto invalid = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
            auto* literal = invalid->Record.MutableSettings()->mutable_column_build_operation()
                ->mutable_column(0)->mutable_default_from_literal();
            if (invalidType) {
                *literal->mutable_type() = *invalidType;
            } else {
                literal->clear_type();
            }
            SendStoredGeneratedBuildRequest(runtime, sender, std::move(invalid), Ydb::StatusIds::BAD_REQUEST);
            checkNotRegistered(txId);
        }

        auto pg = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
        pg->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_literal()->mutable_type()->mutable_pg_type()->set_type_name("pgint4");
        const auto rejectedPg = SendStoredGeneratedBuildRequest(runtime, sender, std::move(pg), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(rejectedPg.DebugString(), "PostgreSQL types are not supported for STORED GENERATED columns");
        checkNotRegistered(txId);

        const auto missingProgramBuildId = ++txId;
        auto missingProgram = MakeStoredGeneratedIncrementRequest(runtime, missingProgramBuildId);
        missingProgram->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)->ClearGeneratedProgram();
        const auto missingProgramResponse = SendStoredGeneratedBuildRequest(runtime, sender,
            std::move(missingProgram), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(missingProgramResponse.DebugString(), "Missing MiniKQL program for STORED GENERATED column");
        checkNotRegistered(missingProgramBuildId);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST(GeneratedBuildRejectsMixedDefaultsAndUnknownDependencies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto sender = runtime.AllocateEdgeActor();
        for (ui32 variant = 0; variant < 6; ++variant) {
            auto request = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
            auto* settings = request->Record.MutableSettings()->mutable_column_build_operation();
            auto* column = settings->mutable_column(0);
            TString expected;
            if (variant == 0) {
                column->mutable_default_from_literal()->mutable_value()->set_int32_value(7);
                expected = "Expected a STORED GENERATED expression without DEFAULT or sequence";
            } else if (variant == 1) {
                column->set_default_from_sequence("/MyRoot/seq");
                expected = "Expected a STORED GENERATED expression without DEFAULT or sequence";
            } else if (variant == 2 || variant == 3 || variant == 4) {
                auto* added = settings->add_column();
                added->SetColumnName("extra");
                added->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::INT32);
                if (variant == 2 || variant == 4) added->mutable_default_from_literal()->mutable_value()->set_int32_value(7);
                else added->set_default_from_sequence("/MyRoot/seq");
                if (variant == 4) {
                    auto* sequence = settings->add_column();
                    sequence->SetColumnName("serial");
                    sequence->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::INT32);
                    sequence->set_default_from_sequence("/MyRoot/seq");
                }
                expected = "ADD GENERATED cannot be combined with other column additions";
            } else {
                column->mutable_default_from_expression()->AddDependencyColumnNames("absent");
                expected = "Generated expression references an unknown column: absent";
            }
            const auto rejected = SendStoredGeneratedBuildRequest(runtime, sender, std::move(request), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), expected);
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", txId));
            const auto get = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(get->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        }
        UNIT_ASSERT_VALUES_EQUAL(TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot").EntriesSize(), 0);
    }

    Y_UNIT_TEST_TWIN(GeneratedDuplicateDependenciesAndSequenceOptionContract, Duplicate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        auto request = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
        auto* column = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0);
        if (Duplicate) {
            column->mutable_default_from_expression()->AddDependencyColumnNames("a");
        } else {
            // The documented option transforms sequence values only. With no
            // sequence source it must not transform the generated result.
            column->set_bit_reverse_sequence_value(true);
        }
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Duplicate
            ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE);
        if (Duplicate) {
            UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "Generated column input schema has a different number of columns");
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        } else {
            CheckGeneratedInt32Values(runtime, shard, 42);
            UNIT_ASSERT(!build.GetIndexBuild().GetSettings().column_build_operation().column(0).has_bit_reverse_sequence_value());
        }
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildExpressionVersionContract, Unsupported) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        auto request = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->SetExprTextVersion(Unsupported ? 2 : 1);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Unsupported
            ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE);
        if (Unsupported) {
            UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "Unsupported expression text version 2");
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        } else {
            CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "g", "a + 1", true, {"a"});
            CheckGeneratedInt32Values(runtime, shard, 42);
        }
    }

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedKeepsProtocolWhenFeatureIsDisabled, EnableDefaults) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(EnableDefaults));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);

        const auto buildId = ++txId;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiation(runtime, [](const auto& event) {
            for (const auto& tx : event->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnBuild) {
                    return true;
                }
            }
            return false;
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated column build initiation", [&] { return !initiation.empty(); }, TDuration::Seconds(30));
        const auto during = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(during, "g"));
        UNIT_ASSERT(FindColumn(during, "g")->GetIsBuildInProgress());

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(false);
        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(false);
        const auto admitted = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId).GetIndexBuild();
        const auto checkAdmitted = [&] {
            const auto get = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            const auto list = TestListBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot");
            UNIT_ASSERT_VALUES_EQUAL(list.EntriesSize(), 1);
            for (const auto* info : {&get.GetIndexBuild(), &list.GetEntries(0)}) {
                // Restart may materialize already-effective scan defaults.
                UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equivalent(info->GetSettings(), admitted.GetSettings()));
                UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(info->GetSettings().column_build_operation(),
                    admitted.GetSettings().column_build_operation()));
            }
        };
        checkAdmitted();
        initiation.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("generated initiation recovered with flags disabled", [&] { return !initiation.empty(); });
        checkAdmitted();
        initiation.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);

        NKikimrMiniKQL::TResult snapshots;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let range '('IncFrom
                '('Oid (Uint64 '0) (Void))
                '('Tid (Uint64 '0) (Void))
                '('Step (Uint64 '0) (Void))
                '('TxId (Uint64 '0) (Void))))
            (let select '('Oid 'Tid 'Step 'TxId))
            (return (AsList
                (SetResult 'count (Length (Member (SelectRange 'Snapshots range select '()) 'List)))))
        ))", snapshots, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.GetValue().GetStruct(0).GetOptional().GetUint64(), 0);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(after, "g", "a + 1", true, {"a"});
        UNIT_ASSERT(!FindColumn(after, "g")->GetIsBuildInProgress());
        CheckGeneratedInt32Values(runtime, shard, 42);
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", true);
        auto next = MakeStoredGeneratedIncrementRequest(runtime, ++txId);
        next->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)->SetColumnName("g2");
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(next), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g2"));

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "by_a", {"a"});
        env.TestWaitNotification(runtime, txId);
        const auto index = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(index.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, index.DebugString());
    }

    Y_UNIT_TEST(RejectsSequenceDefaultAddedBeforeGeneratedBuildLocksTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateSequence(runtime, ++txId, "/MyRoot", R"(Name: "seq")");
        env.TestWaitNotification(runtime, txId);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        runtime.WaitFor("generated build lock request", [&] { return !locks.empty(); }, TDuration::Seconds(30));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "a" DefaultFromSequence: "/MyRoot/seq" }
        )");
        env.TestWaitNotification(runtime, txId);
        locks.Stop().Unblock();

        const auto accepted = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(accepted->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetIssues().size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().GetIssues(0).message(), "cannot depend on Serial column 'a'");
        const auto schema = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(FindColumn(schema, "a")->GetDefaultFromSequence(), "/MyRoot/seq");
        UNIT_ASSERT(!FindColumn(schema, "g"));
    }

    Y_UNIT_TEST(GeneratedInternalAlterChecksActualDescriptorAndLockOwner) {
        for (ui32 variant = 0; variant < 3; ++variant) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime);
            const auto timecast = AdvanceFakeMediatorSteps(runtime);
            EnableStoredGeneratedBackfill(runtime);
            ui64 txId = 100;
            CreateGeneratedSourceTable(runtime, env, txId, "Int32");
            TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alters(runtime, [](const auto& event) {
                return event->Get()->Record.TransactionSize()
                    && event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
            });
            const auto buildId = ++txId;
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
            runtime.WaitFor("real generated internal ALTER", [&] { return !alters.empty(); });
            auto& record = alters.front()->Get()->Record;
            const auto actualTxId = record.GetTxId();
            auto* tx = record.MutableTransaction(0);
            UNIT_ASSERT(tx->GetInternal());
            UNIT_ASSERT(tx->GetLockGuard().GetOwnerTxId());
            UNIT_ASSERT_VALUES_EQUAL(tx->GetAlterTable().ColumnsSize(), 1);
            if (variant == 0) {
                tx->MutableAlterTable()->MutableColumns(0)->MutableDefaultFromExpression()->SetExprText("a + 2");
            } else if (variant == 1) {
                tx->MutableAlterTable()->MutableColumns(0)->SetFamilyName("default");
            } else {
                tx->MutableLockGuard()->SetOwnerTxId(tx->GetLockGuard().GetOwnerTxId() + 1);
            }
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), actualTxId);
            alters.Stop().Unblock();
            env.TestWaitNotification(runtime, buildId);
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED,
                build.DebugString());
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            // Rejection cleans the original lock, so the unmodified next build works.
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, ++txId));
            env.TestWaitNotification(runtime, txId);
            UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId)
                .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        }
    }

    Y_UNIT_TEST(GeneratedDependencyDroppedBeforeLockIsRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            return event->Get()->Record.TransactionSize()
                && event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        runtime.WaitFor("generated lock before dependency drop", [&] { return !locks.empty(); });
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" DropColumns { Name: "a" })");
        env.TestWaitNotification(runtime, txId);
        locks.Stop().Unblock();
        const auto created = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "references an unknown column: a");
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(table, "a"));
        UNIT_ASSERT(!FindColumn(table, "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedScanEmptyOrPartialLastBatch, Empty) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchRows(4);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        if (!Empty) {
            for (ui32 key = 1; key <= 3; ++key) {
                UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                    {TCell::Make(key)}, {TCell::Make<i32>(41)});
            }
        }
        TVector<size_t> inputs;
        size_t acknowledgements = 0;
        auto input = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch>([&](const auto& event) {
            inputs.push_back(event->Get()->Rows.size());
        });
        auto ack = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvResultAck>([&](const auto&) {
            ++acknowledgements;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(inputs, (Empty ? TVector<size_t>{} : TVector<size_t>{3}));
        UNIT_ASSERT_VALUES_EQUAL(acknowledgements, 0u);
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), Empty ? 0u : 3u);
        for (size_t i = 0; i < rows.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 42);
        }
    }

    Y_UNIT_TEST_TWIN(GeneratedWorkerEvaluatesBeforeUploadAndReleasesMemory, Cancel) {
        using NResourceBroker::TEvResourceBroker;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchRows(2);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard, 5);

        auto counters = runtime.GetAppData().Counters;
        const TAlignedPagePoolCounters worker(counters, "generated_column_backfill");
        const auto uploadBufferBytes = GeneratedCounter(runtime, "UploadBufferBytes");
        TVector<size_t> batchSizes;
        TBlockEvents<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch> evaluations(runtime, [&](const auto& event) {
            batchSizes.push_back(event->Get()->Rows.size());
            const auto key = event->Get()->Rows.front().Key.GetCells().front().template AsValue<ui32>();
            return key == 1 || key == 3;
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        TBlockEvents<TEvResourceBroker::TEvSubmitTask> submissions(runtime, [&](const auto& event) {
            return event->Get()->Task.Type == "build_index" && event->Get()->Task.TabletId == shard;
        });
        TActorId executor;
        ui64 taskId = 0;
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> allocations(runtime, [&](const auto& event) {
            return executor && event->GetRecipientRewrite() == executor && event->Get()->TaskId == taskId;
        });
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");

        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("worker resource request", [&] { return !submissions.empty(); }, TDuration::Seconds(30));
        const auto& task = submissions.front()->Get()->Task;
        executor = submissions.front()->Sender;
        taskId = task.TaskId;
        UNIT_ASSERT_VALUES_EQUAL(task.TabletId, shard);
        UNIT_ASSERT_VALUES_EQUAL(task.RequiredResources[NKikimrResourceBroker::CPU], 1u);
        UNIT_ASSERT_VALUES_EQUAL(task.RequiredResources[NKikimrResourceBroker::MEMORY], 0u);
        submissions.Stop().Unblock();
        runtime.WaitFor("worker resource allocation", [&] { return !allocations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(worker.TotalBytesAllocatedCntr->Val(), 0);
        UNIT_ASSERT(evaluations.empty());
        UNIT_ASSERT(uploads.empty());
        allocations.Stop().Unblock();
        runtime.WaitFor("worker evaluation request", [&] { return !evaluations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_UNEQUAL(evaluations.front()->Sender, evaluations.front()->Recipient);
        UNIT_ASSERT(uploads.empty());
        UNIT_ASSERT_GT(worker.TotalBytesAllocatedCntr->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(uploadBufferBytes->Val(), 0);

        if (Cancel) {
            TBlockEvents<NDataShard::TEvGeneratedColumn::TEvResultBatch> results(runtime);
            evaluations.Unblock();
            runtime.WaitFor("worker result", [&] { return !results.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            env.TestWaitNotification(runtime, buildId);
            UNIT_ASSERT_GT(reserved->Val(), 0);
            results.Stop().Unblock();

            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED, build.DebugString());
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            runtime.WaitFor("worker memory and reservation released", [&] {
                return reserved->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0;
            }, TDuration::Seconds(30));
            UNIT_ASSERT(uploads.empty());
            UNIT_ASSERT_VALUES_EQUAL(uploadBufferBytes->Val(), 0);
            return;
        }

        evaluations.Unblock();
        runtime.WaitFor("first upload and next evaluation", [&] {
            return !uploads.empty() && !evaluations.empty();
        }, TDuration::Seconds(30));
        const auto& rows = uploads.front()->Get()->Record.GetRows();
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);
        ui64 bytes = 0;
        for (const auto& row : rows) {
            const TSerializedCellVec result(row.GetValueColumns());
            UNIT_ASSERT_VALUES_EQUAL(result.GetCells().front().AsValue<i32>(), 42);
            bytes += row.GetKeyColumns().size() + row.GetValueColumns().size();
        }
        UNIT_ASSERT_VALUES_EQUAL(uploadBufferBytes->Val(), bytes);

        // A write acknowledgement cannot resume the scan while the next evaluation is blocked.
        uploads.Stop().Unblock();
        runtime.WaitFor("first upload acknowledged", [&] { return uploadBufferBytes->Val() == 0; }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(batchSizes, (TVector<size_t>{2, 2}));
        UNIT_ASSERT_VALUES_EQUAL(evaluations.size(), 1u);
        const auto active = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(active.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
        evaluations.Unblock(1);
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(batchSizes, (TVector<size_t>{2, 2, 1}));
        runtime.WaitFor("backfill memory released", [&] {
            return reserved->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0 && uploadBufferBytes->Val() == 0;
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(GeneratedWorkerDiscardsPartialResultsOnError) {
        using TGeneratedEvents = NDataShard::TEvGeneratedColumn;
        using NResourceBroker::TEvResourceBroker;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxEvaluationBatchBytes(4096);

        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        const TString payload(96, 'x');
        const TCell value(payload.data(), payload.size());
        const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({value});
        config.SetMaxResultBatchBytes(3 * rowBytes);
        for (ui32 key = 1; key <= 2; ++key) {
            const TString rowPayload(key == 1 ? 96 : 1024, 'a' + key);
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)},
                {TCell(rowPayload.data(), rowPayload.size())});
        }

        const auto program = MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing());

        const auto queuedBytes = GeneratedCounter(runtime, "QueuedResultBytes");
        const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
        size_t errors = 0;
        size_t acknowledgements = 0;
        size_t uploads = 0;
        auto observeAcks = runtime.AddObserver<TGeneratedEvents::TEvResultAck>([&](const auto&) {
            ++acknowledgements;
        });
        auto observeUploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& event) {
            if (IsGeneratedUpload(event)) {
                ++uploads;
            }
        });
        auto observeResults = runtime.AddObserver<TGeneratedEvents::TEvResultBatch>([&](const auto& event) {
            UNIT_ASSERT(!event->Get()->Issues.Empty());
            UNIT_ASSERT(!event->Get()->HasMore);
            UNIT_ASSERT(event->Get()->Rows.empty());
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->ResultBytes, 0);
            ++errors;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender,
            MakeStoredGeneratedBuildRequest(buildId, "a", "a", program, Ydb::Type::STRING));
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(errors, 1u);
        UNIT_ASSERT_VALUES_EQUAL(acknowledgements, 0u);
        UNIT_ASSERT_VALUES_EQUAL(uploads, 0u);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        runtime.WaitFor("failed result released", [&] {
            return queuedBytes->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0;
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST_TWIN(GeneratedWorkerSplitsResultsAndWaitsForWrite, Cancel) {
        using TGeneratedEvents = NDataShard::TEvGeneratedColumn;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();

        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        const TString payload(96, 'x');
        const TCell value(payload.data(), payload.size());
        const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({value});
        config.SetMaxEvaluationBatchBytes(5 * rowBytes + 1);
        config.SetMaxResultBatchBytes(3 * rowBytes);
        for (ui32 key = 1; key <= 6; ++key) {
            const TString rowPayload(96, 'a' + key);
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)},
                {TCell(rowPayload.data(), rowPayload.size())});
        }

        const auto program = MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing());

        const auto targetTablet = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        TBlockEvents<TEvMediatorTimecast::TEvRegisterTabletResult> pendingRegistrations(runtime, [&](const auto& event) {
            return event->Get()->TabletId == targetTablet;
        });
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        TVector<size_t> evaluations;
        TVector<std::pair<ui32, bool>> results;
        TVector<ui32> ackedKeys;
        ui64 acknowledgedInputBytes = 0;
        ui64 acknowledgedOutputBytes = 0;
        const auto queuedBytes = GeneratedCounter(runtime, "QueuedResultBytes");
        const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        auto observeEvaluations = runtime.AddObserver<TGeneratedEvents::TEvEvaluateBatch>([&](const auto& event) {
            ui64 bytes = 0;
            for (const auto& row : event->Get()->Rows) {
                bytes += row.Key.GetBuffer().size() + row.Cells.size();
            }
            UNIT_ASSERT_LE(bytes, config.GetMaxEvaluationBatchBytes());
            evaluations.push_back(event->Get()->Rows.size());
        });
        auto observeResults = runtime.AddObserver<TGeneratedEvents::TEvResultBatch>([&](const auto& event) {
            const auto& result = *event->Get();
            UNIT_ASSERT(result.Issues.Empty());
            UNIT_ASSERT(!result.Rows.empty());
            ui64 bytes = 0;
            for (const auto& row : result.Rows) {
                bytes += row.Key.GetBuffer().size() + row.Value.size();
                const TSerializedCellVec cells(row.Value);
                const auto key = row.Key.GetCells().front().template AsValue<ui32>();
                // The chunk boundary row has already released its input cells, so it must retain its evaluated value.
                UNIT_ASSERT_VALUES_EQUAL(cells.GetCells().front().AsBuf(), TString(96, 'a' + key));
                results.emplace_back(row.Key.GetCells().front().template AsValue<ui32>(), result.HasMore);
            }
            UNIT_ASSERT_VALUES_EQUAL(result.ResultBytes, bytes);
            UNIT_ASSERT_LE(bytes, config.GetMaxResultBatchBytes());
        });
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->GetRecipientRewrite() != schemeShard) {
                return;
            }
            const auto& record = event->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS && record.HasLastKeyAck()) {
                UNIT_ASSERT(record.HasMeteringStats());
                UNIT_ASSERT_VALUES_EQUAL(record.GetMeteringStats().GetReadBytes() - acknowledgedInputBytes,
                    record.GetRowsDelta() * rowBytes);
                acknowledgedInputBytes = record.GetMeteringStats().GetReadBytes();
                acknowledgedOutputBytes = record.GetMeteringStats().GetUploadBytes();
                const TSerializedCellVec key(record.GetLastKeyAck());
                ackedKeys.push_back(key.GetCells().front().template AsValue<ui32>());
            }
        });
        TBlockEvents<TGeneratedEvents::TEvResultAck> acks(runtime);
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "a", "a", program, Ydb::Type::STRING);
        // Upload buffers flush after the strict > check, so a limit of 1 admits two rows.
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));

        runtime.WaitFor("result acknowledgement", [&] { return !acks.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 3u);
        UNIT_ASSERT_GT(reserved->Val(), 0);
        acks.Unblock(1);
        runtime.WaitFor("result queued behind the full upload buffers", [&] {
            return results.size() == 5 && queuedBytes->Val() != 0;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(queuedBytes->Val(), rowBytes);
        UNIT_ASSERT_GT(reserved->Val(), 0);
        const auto building = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(building.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_TRANSFERING_DATA);
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(evaluations, (TVector<size_t>{5}));
        UNIT_ASSERT(acks.empty());
        UNIT_ASSERT(ackedKeys.empty());
        UNIT_ASSERT_VALUES_EQUAL(acknowledgedInputBytes, 0);

        // Exercise the fake helper at the coordinator's existing bound while upload is held.
        const auto targetActor = ResolveTablet(runtime, targetTablet);
        const auto targetStep = env.GetCoordinatorStep();
        UNIT_ASSERT_GT(targetStep, 17u);
        bool waitedTarget = false;
        auto observeWait = runtime.AddObserver<TEvMediatorTimecast::TEvWaitPlanStep>([&](const auto& event) {
            if (event->Sender == targetActor && event->Get()->TabletId == targetTablet
                && event->Get()->PlanStep == targetStep) {
                waitedTarget = true;
            }
        });
        ui32 targetNode = 0;
        while (runtime.GetNodeId(targetNode) != targetActor.NodeId()) {
            ++targetNode;
        }
        TMediatorTimecastEntry::TCPtr registeredEntry;
        auto observeRegistration = runtime.AddObserver<TEvMediatorTimecast::TEvRegisterTabletResult>([&](const auto& event) {
            if (event->GetRecipientRewrite() == targetActor && event->Get()->TabletId == targetTablet) {
                registeredEntry = event->Get()->Entry;
            }
        });
        TBlockEvents<TEvMediatorTimecast::TEvNotifyPlanStep> notifications(runtime, [&](const auto& event) {
            return event->Get()->TabletId == targetTablet;
        });
        const auto proxy = runtime.GetLocalServiceId(MakeMediatorTimecastProxyID(), targetNode);
        runtime.Send(new IEventHandle(proxy, targetActor,
            new TEvMediatorTimecast::TEvRegisterTablet(targetTablet, {})), targetNode, true);
        runtime.WaitFor("held target registration", [&] { return !pendingRegistrations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!registeredEntry);
        UNIT_ASSERT(notifications.empty());

        // The shard can request its step before the registration result is delivered.
        const auto pendingStep = targetStep - 1;
        bool pendingWaitSeen = false;
        auto observePendingWait = runtime.AddObserver<TEvMediatorTimecast::TEvWaitPlanStep>([&](const auto& event) {
            pendingWaitSeen |= event->Sender == targetActor && event->Get()->TabletId == targetTablet
                && event->Get()->PlanStep == pendingStep;
        });
        const auto notificationsWhilePending = runtime.GetCounter(TEvMediatorTimecast::TEvNotifyPlanStep::EventType);
        runtime.Send(new IEventHandle(proxy, targetActor,
            new TEvMediatorTimecast::TEvWaitPlanStep(targetTablet, pendingStep)), targetNode, true);
        runtime.WaitFor("wait before registration", [&] { return pendingWaitSeen; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(runtime.GetCounter(TEvMediatorTimecast::TEvNotifyPlanStep::EventType), notificationsWhilePending);
        UNIT_ASSERT(notifications.empty());
        UNIT_ASSERT(!registeredEntry);

        pendingRegistrations.Stop().Unblock();
        runtime.WaitFor("target registration delivered", [&] { return bool(registeredEntry); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(registeredEntry->Get(targetTablet), pendingStep);
        runtime.WaitFor("replayed target notification", [&] { return !notifications.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(notifications.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(notifications.front()->GetRecipientRewrite(), targetActor);
        UNIT_ASSERT_VALUES_EQUAL(notifications.front()->Get()->TabletId, targetTablet);
        UNIT_ASSERT_VALUES_EQUAL(notifications.front()->Get()->PlanStep, pendingStep);
        notifications.Stop().Unblock();

        // An obsolete actor cannot advance the newly registered shard's entry.
        const auto staleActor = runtime.AllocateEdgeActor();
        bool staleWaitSeen = false;
        auto observeStaleWait = runtime.AddObserver<TEvMediatorTimecast::TEvWaitPlanStep>([&](const auto& event) {
            staleWaitSeen |= event->Sender == staleActor && event->Get()->TabletId == targetTablet;
        });
        runtime.Send(new IEventHandle(proxy, staleActor,
            new TEvMediatorTimecast::TEvWaitPlanStep(targetTablet, targetStep + 100)), targetNode, true);
        runtime.WaitFor("stale actor wait", [&] { return staleWaitSeen; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(registeredEntry->Get(targetTablet), pendingStep);

        // A subsequent active wait still follows the normal direct-notify path.
        const auto notificationsBefore = runtime.GetCounter(TEvMediatorTimecast::TEvNotifyPlanStep::EventType);
        runtime.Send(new IEventHandle(proxy, targetActor,
            new TEvMediatorTimecast::TEvWaitPlanStep(targetTablet, targetStep)), targetNode, true);
        runtime.WaitFor("target fake timecast wait", [&] { return waitedTarget; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(registeredEntry->Get(targetTablet), targetStep);
        UNIT_ASSERT_GT(runtime.GetCounter(TEvMediatorTimecast::TEvNotifyPlanStep::EventType), notificationsBefore);

        // The target's observed step must not raise MinStep for an unrelated transaction.
        const auto unrelatedSender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> unrelatedProposals(runtime, [&](const auto& event) {
            return event->Sender == unrelatedSender && event->Get()->Record.GetTransaction().GetTxId() == buildId + 1000;
        });
        auto unrelated = MakeHolder<TEvTxProxy::TEvProposeTransaction>(0, buildId + 1000, 0, 17, Max<ui64>());
        unrelated->Record.MutableTransaction()->AddAffectedSet()->SetTabletId(targetTablet);
        runtime.Send(new IEventHandle(ResolveTablet(runtime, TTestTxConfig::Coordinator), unrelatedSender,
            unrelated.Release()), 0, true);
        runtime.WaitFor("unrelated coordinator proposal", [&] { return !unrelatedProposals.empty(); }, TDuration::Seconds(30));
        const auto& unrelatedRecord = unrelatedProposals.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(unrelatedRecord.GetTransaction().GetMinStep(), 17u,
            "targetStep=" << targetStep << " " << unrelatedRecord.DebugString());

        if (Cancel) {
            const auto uploader = uploads.front()->Sender;
            bool uploaderStopped = false;
            auto observeUnlink = runtime.AddObserver<TEvPipeCache::TEvUnlink>([&](const auto& event) {
                if (event->Sender == uploader) {
                    uploaderStopped = true;
                }
            });
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            env.TestWaitNotification(runtime, buildId);
            const auto cancelled = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(cancelled.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED, cancelled.DebugString());
            runtime.WaitFor("backfill actors stopped", [&] {
                return uploaderStopped && queuedBytes->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0;
            }, TDuration::Seconds(30));
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
            UNIT_ASSERT_GT(reserved->Val(), 0);
            uploads.clear();
            runtime.WaitFor("upload reservation released", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
            return;
        }

        uploads.Stop().Unblock();
        acks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);

        const auto complete = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(complete.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, complete.DebugString());
        // The sixth input row carries into a second evaluation batch.
        UNIT_ASSERT_VALUES_EQUAL(evaluations, (TVector<size_t>{5, 1}));
        UNIT_ASSERT_VALUES_EQUAL(results, (TVector<std::pair<ui32, bool>>{{1, true}, {2, true}, {3, true}, {4, false}, {5, false}, {6, false}}));
        UNIT_ASSERT_VALUES_EQUAL(ackedKeys, (TVector<ui32>{2, 4, 6}));
        UNIT_ASSERT_VALUES_EQUAL(acknowledgedInputBytes, 6 * rowBytes);
        UNIT_ASSERT_VALUES_EQUAL(acknowledgedOutputBytes, 6 * rowBytes);
        runtime.WaitFor("completed result released", [&] {
            return reserved->Val() == 0 && queuedBytes->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0;
        }, TDuration::Seconds(30));
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 6u);
        for (size_t i = 0; i < rows.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), i + 1);
            UNIT_ASSERT_VALUES_EQUAL(TString(rows[i]["g"]), TString(96, 'a' + i + 1));
        }
    }

    Y_UNIT_TEST(GeneratedWorkerCancellationWhileWaitingForResultAck) {
        using TEvents = NDataShard::TEvGeneratedColumn;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard, 5);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        const ui64 rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(42)});
        config.SetMaxEvaluationBatchRows(5);
        config.SetMaxEvaluationBatchBytes(4096);
        config.SetMaxResultBatchBytes(2 * rowBytes);
        TActorId workerId, ownerId;
        size_t results = 0, evaluations = 0;
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        auto input = runtime.AddObserver<TEvents::TEvEvaluateBatch>([&](const auto& event) {
            if (!workerId || event->GetRecipientRewrite() == workerId) {
                workerId = event->GetRecipientRewrite();
                ownerId = event->Sender;
                UNIT_ASSERT_VALUES_EQUAL(event->Get()->Rows.size(), 5u);
                ++evaluations;
            }
        });
        auto result = runtime.AddObserver<TEvents::TEvResultBatch>([&](const auto& event) {
            if (event->Sender == workerId) {
                UNIT_ASSERT_VALUES_EQUAL(event->GetRecipientRewrite(), ownerId);
                UNIT_ASSERT(event->Get()->Issues.Empty());
                UNIT_ASSERT(event->Get()->HasMore);
                UNIT_ASSERT_VALUES_EQUAL(event->Get()->Rows.size(), 2u);
                UNIT_ASSERT_VALUES_EQUAL(event->Get()->ResultBytes, 2 * rowBytes);
                ++results;
            }
        });
        TBlockEvents<TEvents::TEvResultAck> acks(runtime, [&](const auto& event) {
            return workerId && event->GetRecipientRewrite() == workerId;
        });
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(10);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        runtime.WaitFor("first HasMore chunk acknowledged but Ack not delivered", [&] {
            return acks.size() == 1;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(acks.front()->Sender, ownerId);
        UNIT_ASSERT_VALUES_EQUAL(acks.front()->GetRecipientRewrite(), workerId);
        UNIT_ASSERT_VALUES_EQUAL(evaluations, 1u);
        UNIT_ASSERT_VALUES_EQUAL(results, 1u);
        UNIT_ASSERT_GT(reserved->Val(), 0);
        CheckGeneratedBrokerUsage(runtime, {shard}, 1, 0);
        // No Ack has reached the worker, so its five-row batch still has further chunks pending.
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
        runtime.WaitFor("waiting worker cancelled and all charged owners released", [&] {
            return reserved->Val() == 0 && worker.TotalBytesAllocatedCntr->Val() == 0
                && GeneratedCounter(runtime, "UploadBufferBytes")->Val() == 0
                && GeneratedCounter(runtime, "QueuedResultBytes")->Val() == 0;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(acks.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(results, 1u);
        CheckGeneratedBrokerUsage(runtime, {shard}, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        acks.Stop().Unblock();
        const auto following = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, following));
        env.TestWaitNotification(runtime, following);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        CheckGeneratedBrokerUsage(runtime, {shard}, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(results, 1u);
        UNIT_ASSERT_VALUES_EQUAL(evaluations, 1u);
    }

    Y_UNIT_TEST(GeneratedCancelledScanIgnoresLateCpuAllocation) {
        using NResourceBroker::TEvResourceBroker;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        SeedGeneratedInt32Rows(runtime, table.GetPathDescription().GetTablePartitions(0).GetDatashardId());
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        TActorId executor;
        ui64 taskId = 0;
        size_t ready = 0;
        auto submit = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            if (event->Get()->Task.Type == "build_index" && event->Get()->Task.TabletId == shard) {
                executor = event->Sender;
                taskId = event->Get()->Task.TaskId;
            }
        });
        auto observeReady = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvReady>([&](const auto&) {
            ++ready;
        });
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> allocations(runtime, [&](const auto& event) {
            return executor && event->GetRecipientRewrite() == executor && event->Get()->TaskId == taskId;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("real grant held before worker preparation", [&] { return !allocations.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        allocations.Stop().Unblock();
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        CheckGeneratedBrokerUsage(runtime, {shard}, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(ready, 0u);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "ReservedBytes")->Val(), 0);
        observeReady.Remove();
        submit.Remove();
        const auto following = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, following));
        env.TestWaitNotification(runtime, following);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
    }

    Y_UNIT_TEST(GeneratedBufferTransfersAccountLogicalBytes) {
        for (ui32 counters = 0; counters != 5; ++counters) {
            auto root = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            auto first = root->GetCounter("first");
            auto second = counters == 0 ? first : root->GetCounter("second");
            std::shared_ptr<NTxProxy::TUploadRows> retained;
            ui64 bytes = 0;
            {
                NDataShard::TBufferData source, destination;
                if (counters != 2 && counters != 4) source.TrackBufferBytes(first);
                if (counters != 3 && counters != 4) destination.TrackBufferBytes(second);
                const TVector<TCell> key{TCell::Make<ui32>(1)};
                const TVector<TCell> value{TCell::Make<i32>(41)};
                source.AddRow(key, value, key);
                source.AddReadBytes(123);
                bytes = source.GetBufferBytes();
                UNIT_ASSERT_GT(bytes, 0u);
                UNIT_ASSERT_VALUES_EQUAL(source.GetRowCellBytes(), 8u);
                retained = source.GetRowsData();
                source.FlushTo(destination);
                UNIT_ASSERT(source.IsEmpty());
                UNIT_ASSERT_VALUES_EQUAL(source.GetBufferBytes(), 0u);
                UNIT_ASSERT(destination.GetRowsData() == retained);
                UNIT_ASSERT_VALUES_EQUAL(destination.GetBufferBytes(), bytes);
                UNIT_ASSERT_VALUES_EQUAL(destination.GetRowCellBytes(), 8u);
                UNIT_ASSERT_VALUES_EQUAL(destination.GetReadBytes().value(), 123u);
                UNIT_ASSERT_VALUES_EQUAL(destination.GetLastKey().GetCells().front().AsValue<ui32>(), 1u);
                UNIT_ASSERT_VALUES_EQUAL(first->Val(), counters == 0 ? bytes : 0u);
                UNIT_ASSERT_VALUES_EQUAL(second->Val(), counters <= 2 ? bytes : 0u);
                // Destruction removes the logical buffer charge; a separate shared row object can survive it.
            }
            UNIT_ASSERT_VALUES_EQUAL(first->Val(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(second->Val(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(retained->size(), 1u);
            retained.reset();
            {
                NDataShard::TBufferData buffer;
                buffer.TrackBufferBytes(first);
                buffer.AddRow({TCell::Make<ui32>(2)}, {TCell::Make<i32>(42)}, {TCell::Make<ui32>(2)});
                buffer.AddReadBytes(123);
                buffer.Clear();
                buffer.Clear();
                UNIT_ASSERT_VALUES_EQUAL(first->Val(), 0u);
                UNIT_ASSERT_VALUES_EQUAL(buffer.GetBufferBytes(), 0u);
                UNIT_ASSERT(!buffer.GetReadBytes());
                UNIT_ASSERT(buffer.GetLastKey().GetCells().empty());
            }
            UNIT_ASSERT_VALUES_EQUAL(first->Val(), 0u);
        }
    }

    Y_UNIT_TEST(GeneratedWaitingForMemoryLetsOrdinaryIndexBuildAndCancels) {
        using NResourceBroker::TEvResourceBroker;
        using NTabletFlatExecutor::EWakeTag;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Other"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto other = DescribePath(runtime, "/MyRoot/Other", true);
        UploadRow(runtime, other, 0, {FindColumn(other, "key")->GetId()}, {FindColumn(other, "a")->GetId()},
            {TCell::Make<ui32>(1)}, {TCell::Make<i32>(41)});

        const auto sender = runtime.AllocateEdgeActor();
        auto configure = MakeHolder<TEvResourceBroker::TEvConfigure>();
        configure->Merge = true;
        auto* queue = configure->Record.AddQueues();
        queue->SetName("queue_build_index");
        queue->MutableLimit()->SetCpu(1);
        runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), sender, configure.Release()));
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(sender)->Get()->Record.GetSuccess());

        const auto demand = runtime.GetAppData().BeginGeneratedBackfillMemoryRequest();
        const auto quota = runtime.GetAppData().GetGeneratedBackfillMemoryQuota();
        runtime.WaitFor("generated memory quota initialized", [&] { return quota->GetQuota() > 0; }, TDuration::Seconds(30));
        auto held = runtime.GetAppData().TryAcquireGeneratedBackfillMemory(quota->GetQuota());
        UNIT_ASSERT(held);

        size_t submissions = 0;
        auto submit = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            const auto& task = event->Get()->Task;
            submissions += task.Type == "build_index" && task.TabletId == shard;
        });
        const auto* dataShard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, shard)));
        UNIT_ASSERT(dataShard);
        const auto executorId = dataShard->ExecutorID();
        TBlockEvents<TEvents::TEvWakeup> memoryRetries(runtime, [executorId](const auto& event) {
            return event->GetRecipientRewrite() == executorId && event->Get()->Tag == ui64(EWakeTag::ScanAdmission);
        });
        const auto buildId = ++txId;
        NKikimrTxDataShard::TEvBuildIndexCreateRequest scanRequest;
        auto observeRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            if (event->Get()->Record.GetId() == buildId) {
                scanRequest = event->Get()->Record;
            }
        });
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated scan waiting for memory", [&] { return !memoryRetries.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(scanRequest.GetId(), buildId);
        auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        duplicate->Record = scanRequest;
        runtime.SendToPipe(shard, sender, duplicate.Release(), 0, GetPipeConfigWithRetries());

        const auto ordinaryId = ++txId;
        TestBuildIndex(runtime, ordinaryId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Other", "by_a", {"a"});
        env.TestWaitNotification(runtime, ordinaryId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", ordinaryId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 0u);

        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        held.Reset();
        memoryRetries.Stop().Unblock();
        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        UNIT_ASSERT_VALUES_EQUAL(submissions, 0u);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "ReservedBytes")->Val(), 0u);

        const auto followingId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, followingId));
        env.TestWaitNotification(runtime, followingId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", followingId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildsShareNodeMemoryQuota, CancelFirst) {
        using NResourceBroker::TEvResourceBroker;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto first = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Other"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto second = DescribePath(runtime, "/MyRoot/Other", true);
        for (const auto* table : {&first, &second}) {
            UploadRow(runtime, *table, 0, {FindColumn(*table, "key")->GetId()}, {FindColumn(*table, "a")->GetId()},
                {TCell::Make<ui32>(1)}, {TCell::Make<i32>(41)});
        }

        const auto firstId = ++txId;
        const auto secondId = ++txId;
        const auto firstShard = first.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto secondShard = second.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        THashSet<ui64> cpuRequests;
        auto submit = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            const auto& task = event->Get()->Task;
            if (task.Type == "build_index" && task.RequiredResources[NKikimrResourceBroker::CPU] == 1
                && task.RequiredResources[NKikimrResourceBroker::MEMORY] == 0)
            {
                cpuRequests.insert(task.TabletId);
            }
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> firstUpload(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.HasFillIfUnset() && record.GetFillIfUnset().GetBuildIndexId() == firstId;
        });
        size_t secondUploads = 0;
        bool secondScanRequested = false;
        auto scanRequests = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            secondScanRequested |= event->Get()->Record.GetId() == secondId;
        });
        auto secondUpload = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            secondUploads += record.HasFillIfUnset() && record.GetFillIfUnset().GetBuildIndexId() == secondId;
        });

        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, firstId));
        runtime.WaitFor("first build upload held", [&] { return !firstUpload.empty(); }, TDuration::Seconds(30));
        const auto firstCharge = reserved->Val();
        UNIT_ASSERT_GT(firstCharge, 0);
        UNIT_ASSERT(cpuRequests.contains(firstShard));

        if (CancelFirst) {
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", firstId);
            env.TestWaitNotification(runtime, firstId);
            const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
            runtime.WaitFor("cancelled scan and worker drained", [&] {
                return worker.TotalBytesAllocatedCntr->Val() == 0
                    && GeneratedCounter(runtime, "UploadBufferBytes")->Val() == 0;
            }, TDuration::Seconds(30));
            CheckGeneratedBrokerUsage(runtime, {firstShard}, 0, 0);
            UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), firstCharge);
        }

        auto request = MakeStoredGeneratedIncrementRequest(runtime, secondId);
        request->Record.MutableSettings()->set_source_path("/MyRoot/Other");
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("second scan request", [&] { return secondScanRequested; }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(!cpuRequests.contains(secondShard));
        CheckGeneratedBrokerUsage(runtime, {secondShard}, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), firstCharge);
        UNIT_ASSERT_VALUES_EQUAL(secondUploads, 0);

        if (CancelFirst) {
            firstUpload.clear();
        } else {
            firstUpload.Stop().Unblock();
            env.TestWaitNotification(runtime, firstId);
        }
        env.TestWaitNotification(runtime, secondId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", secondId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(cpuRequests.contains(secondShard));
        UNIT_ASSERT_VALUES_EQUAL(secondUploads, 1);
        runtime.WaitFor("returned memory quota", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST_TWIN(GeneratedUploadRetryWaitsForRetainedRequest, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard, 1);

        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("first generated upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        const auto oldUploader = uploads.front()->Sender;
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        const auto originalCharge = reserved->Val();
        UNIT_ASSERT_GT(originalCharge, 0);

        const auto quota = runtime.GetAppData().GetGeneratedBackfillMemoryQuota();
        const auto freeBytes = quota->GetFreeQuota();
        auto saturation = runtime.GetAppData().TryAcquireGeneratedBackfillMemory(freeBytes);
        UNIT_ASSERT(saturation);
        UNIT_ASSERT_VALUES_EQUAL(quota->GetFreeQuota(), 0u);
        const auto saturatedCharge = originalCharge + freeBytes;

        const auto shardActor = uploads.front()->GetRecipientRewrite();
        const auto overloadSeqNo = uploads.front()->Get()->Record.GetOverloadSubscribe();
        UNIT_ASSERT(overloadSeqNo);
        auto overloaded = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(shard, NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
        overloaded->Record.SetOverloadSubscribed(overloadSeqNo);
        runtime.Send(new IEventHandle(oldUploader, shardActor, overloaded.Release()));
        runtime.Send(new IEventHandle(oldUploader, shardActor, new TEvDataShard::TEvOverloadReady(shard, overloadSeqNo)));
        runtime.SimulateSleep(TDuration::MilliSeconds(500));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);

        TActorId replacement;
        auto observeResolve = runtime.AddObserver<TEvTxProxySchemeCache::TEvResolveKeySetResult>([&](const auto& event) {
            const auto& results = event->Get()->Request->ResultSet;
            if (!replacement && event->GetRecipientRewrite() != oldUploader && results.size() == 1
                && results.front().KeyDescription->TableId.PathId.LocalPathId == table.GetPathId())
            {
                replacement = event->GetRecipientRewrite();
            }
        });
        runtime.Send(new IEventHandle(oldUploader, sender, new TEvPipeCache::TEvDeliveryProblem(shard, false)));
        runtime.WaitFor("replacement uploader resolved destination", [&] { return bool(replacement); }, TDuration::Seconds(30));
        runtime.SimulateSleep(TDuration::MilliSeconds(500));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), saturatedCharge);

        if (Cancel) {
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            env.TestWaitNotification(runtime, buildId);
            UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
                .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), saturatedCharge);
            uploads.clear();
            saturation.Reset();
            runtime.WaitFor("cancelled retry released its reservation", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
            runtime.SimulateSleep(TDuration::MilliSeconds(500));
            UNIT_ASSERT(uploads.empty());
            return;
        }

        uploads.clear();
        runtime.WaitFor("replacement upload after request release", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(uploads.front()->Sender, replacement);
        UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), saturatedCharge);
        uploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        saturation.Reset();
        runtime.WaitFor("successful retry released its reservation", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST_TWIN(GeneratedRetainedShardResultsOwnReservation, Shutdown) {
        using TEvents = NDataShard::TEvGeneratedColumn;
        struct TRetainer : TActor<TRetainer> {
            TRetainer(TEvents::TEvResultBatch::TPtr event, size_t& destroyed)
                : TActor<TRetainer>(&TRetainer::StateWork), Event(std::move(event)), Destroyed(destroyed) {}
            ~TRetainer() override { ++Destroyed; }
            STFUNC(StateWork) { Y_UNUSED(ev); }
            TEvents::TEvResultBatch::TPtr Event;
            size_t& Destroyed;
        };
        NMonitoring::TDynamicCounters::TCounterPtr reserved;
        size_t destroyed = 0;
        {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
            const auto timecast = AdvanceFakeMediatorSteps(runtime);
            EnableStoredGeneratedBackfill(runtime);
            auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
            config.SetProgramMemoryLimitBytes(1024 * 1024);
            config.SetMaxEvaluationBatchBytes(4096);
            config.SetMaxResultBatchBytes(4096);
            ui64 txId = 100;
            const auto table = CreateGeneratedPeerSource(runtime, env, txId);
            config.SetMaxEvaluationBatchRows(4);
            reserved = GeneratedCounter(runtime, "ReservedBytes");
            TBlockEvents<TEvents::TEvResultBatch> results(runtime, [](const auto&) { return Shutdown; });
            TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [](const auto& event) {
                return !Shutdown && IsGeneratedUpload(event);
            });
            const auto buildId = ++txId;
            auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
            request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(4);
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
            runtime.WaitFor("both shard payload owners retained", [&] {
                return Shutdown ? results.size() == 2 : uploads.size() == 2;
            }, TDuration::Seconds(30));
            const TVector<ui64> shards{table.GetPathDescription().GetTablePartitions(0).GetDatashardId(),
                table.GetPathDescription().GetTablePartitions(1).GetDatashardId()};
            const auto charge = reserved->Val();
            UNIT_ASSERT_GT(charge, 0);
            CheckGeneratedBrokerUsage(runtime, shards, 2, 0);
            for (const auto& result : results) {
                UNIT_ASSERT(result->Get()->MemoryLease);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Rows.size(), 4u);
                UNIT_ASSERT_GT(result->Get()->ResultBytes, 0u);
            }
            for (const auto& upload : uploads) {
                UNIT_ASSERT_VALUES_EQUAL(upload->Get()->Record.RowsSize(), 4);
            }
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            env.TestWaitNotification(runtime, buildId);
            const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
            runtime.WaitFor("cancelled workers and logical queues drained", [&] {
                return worker.TotalBytesAllocatedCntr->Val() == 0 && GeneratedCounter(runtime, "QueuedResultBytes")->Val() == 0
                    && GeneratedCounter(runtime, "UploadBufferBytes")->Val() == 0;
            }, TDuration::Seconds(30));
            CheckGeneratedBrokerUsage(runtime, shards, 0, 0);
            UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), charge);
            if (Shutdown) {
                // Mailbox cleanup releases retained events before ActorSystem destruction.
                while (!results.empty()) {
                    runtime.Register(new TRetainer(std::move(results.back()), destroyed));
                    results.pop_back();
                }
            } else {
                uploads.pop_back();
                UNIT_ASSERT_GT(reserved->Val(), 0);
                UNIT_ASSERT_LT(reserved->Val(), charge);
                uploads.clear();
                UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), 0);
                results.Stop();
                uploads.Stop();
                const auto following = ++txId;
                SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                    MakeStoredGeneratedIncrementRequest(runtime, following));
                env.TestWaitNotification(runtime, following);
                UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
                    .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
                UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), 0);
                CheckGeneratedBrokerUsage(runtime, shards, 0, 0);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(reserved->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(destroyed, Shutdown ? 2u : 0u);
    }

    Y_UNIT_TEST_TWIN(GeneratedWorkerYieldsWithinAnEvaluationBatch, Cancel) {
        using TGeneratedEvents = NDataShard::TEvGeneratedColumn;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        constexpr ui32 rowCount = 130;
        for (ui32 key = 1; key <= rowCount; ++key) {
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)}, {TCell::Make<i32>(41)});
        }

        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        TBlockEvents<TGeneratedEvents::TEvContinueEvaluation> continuations(runtime);
        TVector<size_t> inputs;
        TVector<size_t> outputs;
        auto observeInput = runtime.AddObserver<TGeneratedEvents::TEvEvaluateBatch>([&](const auto& event) {
            inputs.push_back(event->Get()->Rows.size());
        });
        auto observeOutput = runtime.AddObserver<TGeneratedEvents::TEvResultBatch>([&](const auto& event) {
            UNIT_ASSERT(event->Get()->Issues.Empty());
            UNIT_ASSERT(!event->Get()->HasMore);
            outputs.push_back(event->Get()->Rows.size());
        });

        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("worker yielded", [&] { return !continuations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(inputs, (TVector<size_t>{rowCount}));
        UNIT_ASSERT(outputs.empty());
        UNIT_ASSERT_GT(reserved->Val(), 0);

        continuations.Unblock(1);
        runtime.WaitFor("worker yielded again", [&] { return !continuations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(outputs.empty());
        if (Cancel) {
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            env.TestWaitNotification(runtime, buildId);
            continuations.Stop().Unblock();
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT(outputs.empty());
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            runtime.WaitFor("cancelled continuation lease finished", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
            return;
        }
        continuations.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(outputs, (TVector<size_t>{rowCount}));
        runtime.WaitFor("completed continuation lease finished", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST(GeneratedLimitBoundariesAndRecovery) {
        using TEvents = NDataShard::TEvGeneratedColumn;
        for (ui32 scenario = 0; scenario != 12; ++scenario) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime);
            const auto timecast = AdvanceFakeMediatorSteps(runtime);
            EnableStoredGeneratedBackfill(runtime);
            ui64 txId = 100;
            const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
            const TString payload(96, 'x');
            const TCell cell(payload.data(), payload.size());
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                {TCell::Make<ui32>(1)}, {cell});
            const auto program = MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing());
            auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
            const auto defaults = config;
            const ui64 bytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
                + TSerializedCellVec::SerializedSize({cell});
            TString issue;
            switch (scenario) {
                case 0: config.SetMaxProgramBytes(program.size()); break;
                case 1: config.SetMaxEvaluationBatchBytes(bytes); break;
                case 2: config.SetMaxEvaluationBatchBytes(bytes - 1); issue = "input exceeds"; break;
                case 3: config.SetMaxResultBatchBytes(bytes); break;
                case 4: config.SetMaxResultBatchBytes(bytes - 1); issue = "result exceeds"; break;
                case 5: config.SetMaxEvaluationBatchRows(0); issue = "limits must be positive"; break;
                case 6: config.SetMaxEvaluationBatchBytes(0); issue = "limits must be positive"; break;
                case 7: config.SetMaxResultBatchBytes(0); issue = "limits must be positive"; break;
                case 8: config.SetProgramMemoryLimitBytes(0); issue = "limits must be positive"; break;
                case 9: config.SetProgramMemoryLimitBytes(1); issue = "memory limit"; break;
                case 10: config.SetProgramMemoryLimitBytes(Max<ui64>()); issue = "reservation overflows"; break;
                case 11: config.SetProgramMemoryLimitBytes(1ULL << 40); issue = "Cannot reserve memory"; break;
            }
            ui32 chunks = 0;
            const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
            auto result = runtime.AddObserver<TEvents::TEvResultBatch>([&](const auto& event) {
                if (!event->Get()->Issues.Empty()) {
                    UNIT_ASSERT(event->Get()->Rows.empty());
                    UNIT_ASSERT_VALUES_EQUAL(event->Get()->ResultBytes, 0);
                    UNIT_ASSERT(!event->Get()->HasMore);
                } else ++chunks;
            });
            const auto buildId = ++txId;
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                MakeStoredGeneratedBuildRequest(buildId, "a", "a", program, Ydb::Type::STRING));
            env.TestWaitNotification(runtime, buildId);
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), issue.empty()
                ? Ydb::Table::IndexBuildState::STATE_DONE : Ydb::Table::IndexBuildState::STATE_REJECTED,
                "scenario=" << scenario << " " << build.DebugString());
            if (issue.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(chunks, 1);
                continue;
            }
            UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().DebugString(), issue);
            UNIT_ASSERT_VALUES_EQUAL(chunks, 0);
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            CheckGeneratedBuildMetadata(runtime, buildId, "a", "a", true, Ydb::Type::STRING);
            const TAlignedPagePoolCounters counters(runtime.GetAppData().Counters, "generated_column_backfill");
            runtime.WaitFor("failed worker memory released", [&] { return counters.TotalBytesAllocatedCntr->Val() == 0; });
            runtime.WaitFor("failed worker lease released", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
            CheckGeneratedBrokerUsage(runtime, {table.GetPathDescription().GetTablePartitions(0).GetDatashardId()}, 0, 0);
            config = defaults;
            const auto nextId = ++txId;
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                MakeStoredGeneratedBuildRequest(nextId, "a", "a", program, Ydb::Type::STRING));
            env.TestWaitNotification(runtime, nextId);
            const auto next = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", nextId);
            UNIT_ASSERT_VALUES_EQUAL_C(next.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, next.DebugString());
        }
    }

    Y_UNIT_TEST(GeneratedProgramAdmissionAndDataShardLimits) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);
        const auto program = MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::Int32, 1);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        for (const ui64 limit : {ui64(0), ui64(program.size() - 1)}) {
            config.SetMaxProgramBytes(limit);
            const auto response = SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                MakeStoredGeneratedIncrementRequest(runtime, ++txId), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "MiniKQL program for STORED GENERATED column exceeds");
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        }
        config.SetMaxProgramBytes(program.size());
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alter(runtime, [](const auto& event) {
            const auto& txs = event->Get()->Record.GetTransaction();
            return txs.size() == 1 && txs[0].GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("admitted program awaiting ALTER", [&] { return !alter.empty(); });
        config.SetMaxProgramBytes(program.size() - 1);
        alter.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "Generated column program exceeds the configured byte limit");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", true);
        config.SetMaxProgramBytes(program.size());
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, ++txId));
        env.TestWaitNotification(runtime, txId);
        const auto next = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(next.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        CheckGeneratedInt32Values(runtime, shard, 42);
    }

    Y_UNIT_TEST(GeneratedWriteCellBoundaryAndSkippedOversize) {
        for (ui32 scenario = 0; scenario != 4; ++scenario) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true).RunFakeConfigDispatcher(true).SetupKqpProxy(true));
            const auto timecast = AdvanceFakeMediatorSteps(runtime);
            EnableStoredGeneratedBackfill(runtime);
            runtime.GetAppData().TenantName = "/MyRoot";
            auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
            config.SetProgramMemoryLimitBytes(128ULL << 20);
            ui64 txId = 100;
            const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
            const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
            const ui64 writeLimit = NDataShard::NLimits::MaxWriteValueSize;
            const TString payload(writeLimit - (scenario == 0 ? 2 : 1), 'x');
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                {TCell::Make<ui32>(1)}, {TCell(payload.data(), payload.size())});
            const auto program = [&] {
                NMiniKQL::TScopedAlloc alloc(__LOCATION__);
                NMiniKQL::TTypeEnvironment types(alloc);
                NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
                const auto type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
                const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types).Add("a", type).Build());
                return NGeneratedColumns::SerializeRowProgram(row,
                    builder.Concat(builder.Member(row, "a"), builder.NewDataLiteral<NUdf::EDataSlot::String>("xx")), types);
            }();
            TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
            const auto buildId = ++txId;
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                MakeStoredGeneratedBuildRequest(buildId, "a || 'xx'", "a", program, Ydb::Type::STRING));
            runtime.WaitFor("actual generated upload", [&] { return !uploads.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1);
            const auto& record = uploads.front()->Get()->Record;
            UNIT_ASSERT(record.HasFillIfUnset());
            UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), 1);
            const auto& row = record.GetRows(0);
            const TSerializedCellVec value(row.GetValueColumns());
            UNIT_ASSERT_VALUES_EQUAL(value.GetCells().front().Size(), writeLimit + (scenario == 0 ? 0 : 1));
            UNIT_ASSERT_LE(row.GetKeyColumns().size() + row.GetValueColumns().size(), config.GetMaxResultBatchBytes());
            if (scenario >= 2) {
                auto request = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
                auto* query = request->Record.MutableRequest();
                query->SetDatabase("/MyRoot");
                query->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
                query->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
                query->SetQuery(scenario == 2 ? "DELETE FROM `/MyRoot/Table` WHERE key = 1u;"
                    : "UPDATE `/MyRoot/Table` SET a = 'kept' WHERE key = 1u;");
                query->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
                query->MutableTxControl()->set_commit_tx(true);
                const auto writer = runtime.AllocateEdgeActor();
                runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), writer, request.Release()));
                const auto response = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(writer);
                UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
                    response->Get()->Record.DebugString());
            }
            uploads.Stop().Unblock();
            env.TestWaitNotification(runtime, buildId);
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), scenario == 1
                ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
            if (scenario == 1) {
                UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "16777217 bytes is larger than the allowed threshold 16777216");
                UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
                CheckGeneratedBuildMetadata(runtime, buildId, "a || 'xx'", "a", true, Ydb::Type::STRING);
                SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedBuildRequest(++txId,
                    "a", "a", MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing()), Ydb::Type::STRING));
                env.TestWaitNotification(runtime, txId);
                const auto next = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
                UNIT_ASSERT_VALUES_EQUAL(next.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
            } else {
                const auto data = ReadTable(runtime, shard, "Table", {"key"},
                    scenario == 3 ? TVector<TString>{"key", "a", "g"} : TVector<TString>{"key", "g"});
                const auto rows = NClient::TValue::Create(data)["Result"]["List"];
                UNIT_ASSERT_VALUES_EQUAL(rows.Size(), scenario == 2 ? 0 : 1);
                if (scenario == 3) {
                    UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["a"]), "kept");
                    UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["g"]), "keptxx");
                } else if (scenario == 0) {
                    UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["g"]), payload + "xx");
                }
            }
        }
    }

    Y_UNIT_TEST(GeneratedExpressionFailureAfterSuccessfulUpload) {
        using TGenerated = NDataShard::TEvGeneratedColumn;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxEvaluationBatchRows(3);
        config.SetMaxResultBatchBytes(TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(41)}));
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        for (ui32 key = 1; key <= 3; ++key) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                {TCell::Make(key)}, {key == 3 ? TCell() : TCell::Make<i32>(41)});
        }
        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment types(alloc);
            NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
            const auto type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types).Add("a", type).Build());
            return NGeneratedColumns::SerializeRowProgram(row, builder.Unwrap(builder.Member(row, "a"),
                builder.NewDataLiteral<NUdf::EDataSlot::String>("task18 expression failed"), "task18", 1, 1), types);
        }();
        ui32 successfulUploads = 0, chunks = 0, errors = 0;
        auto upload = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& event) {
            if (event->Get()->Status == Ydb::StatusIds::SUCCESS) ++successfulUploads;
        });
        auto results = runtime.AddObserver<TGenerated::TEvResultBatch>([&](const auto& event) {
            const auto& result = *event->Get();
            if (result.Issues.Empty()) {
                UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), 1);
                UNIT_ASSERT(result.HasMore);
                ++chunks;
            } else {
                UNIT_ASSERT_VALUES_EQUAL(successfulUploads, 1);
                UNIT_ASSERT(result.Rows.empty());
                UNIT_ASSERT_VALUES_EQUAL(result.ResultBytes, 0);
                UNIT_ASSERT(!result.HasMore);
                ++errors;
            }
        });
        TBlockEvents<TGenerated::TEvResultAck> acks(runtime);
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "Unwrap(a)", "a", program);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchBytes(1);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        runtime.WaitFor("first successful upload before expression failure", [&] { return successfulUploads == 1 && !acks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(chunks, 1);
        UNIT_ASSERT_VALUES_EQUAL(errors, 0);
        acks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(errors, 1);
        UNIT_ASSERT_VALUES_EQUAL(chunks, 1);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "task18 expression failed");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        CheckGeneratedBuildMetadata(runtime, buildId, "Unwrap(a)", "a", true);
        const TAlignedPagePoolCounters counters(runtime.GetAppData().Counters, "generated_column_backfill");
        runtime.WaitFor("failed expression memory released", [&] { return counters.TotalBytesAllocatedCntr->Val() == 0; });
        // Identity preserves the third row's NULL and verifies that the next build can write normally.
        results.Remove();
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedBuildRequest(++txId,
            "a", "a", MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::Int32, Nothing())));
        env.TestWaitNotification(runtime, txId);
        const auto next = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(next.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 3);
        for (ui32 i = 0; i != 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), i + 1);
            if (i == 2) UNIT_ASSERT(rows[i]["g"].IsNull());
            else {
                UNIT_ASSERT_VALUES_EQUAL(rows[i]["g"].GetDataType(), NScheme::NTypeIds::Int32);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 41);
            }
        }
    }

    Y_UNIT_TEST(GeneratedReservationArithmetic) {
        ui64 memory = 0;
        const NKikimrConfig::TGeneratedColumnBuildConfig config;
        const auto calculate = [&](ui64 bytecode, ui64 program, ui64 input, ui64 result, ui64 upload) {
            return NDataShard::TryCalculateGeneratedColumnReservation(bytecode, program, input, result, upload, memory);
        };
        UNIT_ASSERT(calculate(17, config.GetProgramMemoryLimitBytes(), config.GetMaxEvaluationBatchBytes(),
            config.GetMaxResultBatchBytes(), 8ULL << 20));
        UNIT_ASSERT_VALUES_EQUAL(memory, (280ULL << 20) + 17);
        UNIT_ASSERT(calculate(Max<ui64>(), 0, 0, 0, 0));
        UNIT_ASSERT_VALUES_EQUAL(memory, Max<ui64>());
        UNIT_ASSERT(!calculate(Max<ui64>(), 1, 0, 0, 0));
        UNIT_ASSERT(!calculate(0, 0, Max<ui64>() / 2 + 1, 0, 0));
        UNIT_ASSERT(!calculate(0, 0, 0, Max<ui64>() / 2 + 1, 0));
        UNIT_ASSERT(!calculate(0, 0, 0, 1, Max<ui64>()));
        UNIT_ASSERT(!calculate(0, 0, 0, 0, Max<ui64>() / 3 + 1));
        UNIT_ASSERT(!calculate(0, Max<ui64>(), 1, 0, 0));
    }

    Y_UNIT_TEST(GeneratedBuildFailsWhenReservationExceedsNodeLimit) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetProgramMemoryLimitBytes(1ULL << 40);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch> evaluations(runtime);
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().DebugString(), "Cannot reserve memory for generated column backfill");
        UNIT_ASSERT(evaluations.empty());
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST(GeneratedWorkerRejectsOversizedInputBeforeEvaluation) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(64);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const ui32 key = 1;
        const TString payload(32, 'x');
        const TCell value(payload.data(), payload.size());
        for (const TString& column : {"a", "b"}) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, column)->GetId()}, {TCell::Make(key)}, {value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        size_t evaluations = 0;
        auto observeEvaluations = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch>([&](const auto&) { ++evaluations; });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        env.TestWaitNotification(runtime, buildId);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().DebugString(), "Generated column input exceeds the backfill row limit");
        UNIT_ASSERT_VALUES_EQUAL(evaluations, 0u);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedIndependentMeteringSurvivesReplayAndRestart, Expand) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxEvaluationBatchBytes(1200000);
        config.SetMaxResultBatchBytes(600000);
        ui64 txId = 100;
        ui64 owner = 0;
        TestCreateServerLessDb(runtime, env, txId, owner);
        const TString database = "/MyRoot/ServerLessDB";
        TestMkDir(runtime, owner, ++txId, database, "Nested");
        env.TestWaitNotification(runtime, txId, owner);
        TestCreateTable(runtime, owner, ++txId, database + "/Nested", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, owner);
        const auto table = DescribePath(runtime, owner, database + "/Nested/Table", true);
        const TString payload(131072, 'x');
        const TCell value(payload.data(), payload.size());
        for (ui32 key = 1; key <= 6; ++key) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()},
                {TCell::Make(key)}, {value, value});
        }
        const auto inputRowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({value, value});
        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto a = builder.Member(row, "a");
            const auto b = builder.Member(row, "b");
            const auto result = Expand ? builder.Concat(builder.Concat(a, b), builder.Concat(a, b))
                : builder.Cast(builder.Add(builder.Size(a), builder.Size(b)),
                    builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();
        ui64 resultChunks = 0;
        auto observeResults = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvResultBatch>([&](const auto&) {
            ++resultChunks;
        });
        auto observeRoute = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetDatabaseName(), database);
        });
        TVector<TString> bills;
        auto observeBills = runtime.AddObserver<NMetering::TEvMetering::TEvWriteMeteringJson>([&](const auto& event) {
            bills.push_back(event->Get()->MeteringJson);
        });
        TActorId billingSender;
        TBlockEvents<TEvPrivate::TEvIndexBuildingMakeABill> periodicBills(runtime, [&](const auto& event) {
            return event->Sender != billingSender && event->HasEvent()
                && dynamic_cast<const TEvPrivate::TEvIndexBuildingMakeABill*>(event->GetBase());
        });
        TActorId replayUploader;
        bool replayedUpload = false;
        auto observeReplay = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& event) {
            if (replayUploader && event->Sender == replayUploader) {
                replayedUpload = true;
            }
        });
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> responses(runtime, [&](const auto& event) {
            return event->Sender != replayUploader;
        });
        TString replayKey;
        auto schemeShard = ResolveTablet(runtime, owner);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> progress(runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS
                && event->Get()->Record.HasLastKeyAck()
                && event->Get()->Record.GetLastKeyAck() != replayKey;
        });
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, Expand ? "a || b || a || b" : "CAST(LENGTH(a) + LENGTH(b) AS Int32)",
            "a", program, Expand ? Ydb::Type::STRING : Ydb::Type::INT32);
        request->Record.SetDatabaseName(database);
        request->Record.MutableSettings()->set_source_path(database + "/Nested/Table");
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        const auto sender = runtime.AllocateEdgeActor();
        billingSender = sender;
        ForwardToTablet(runtime, owner, sender, request.release());
        const auto created = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("first upload response", [&] { return !responses.empty(); });
        UNIT_ASSERT(progress.empty());
        runtime.EnableScheduleForActor(responses.front()->GetRecipientRewrite());
        responses.front()->Get()->Status = Ydb::StatusIds::UNAVAILABLE;
        responses.Unblock(1);
        runtime.WaitFor("retry upload response", [&] { return !responses.empty(); });
        UNIT_ASSERT(progress.empty());
        const auto uploader = responses.front()->Sender;
        const auto scanner = responses.front()->GetRecipientRewrite();
        const auto uploadStatus = responses.front()->Get()->Status;
        const auto uploadIssues = responses.front()->Get()->Issues;
        responses.Unblock(1);
        runtime.WaitFor("first acknowledged key range", [&] { return !progress.empty(); });
        const auto first = progress.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(first.GetRowsDelta(), 2);
        UNIT_ASSERT_VALUES_EQUAL(first.GetMeteringStats().GetReadBytes(), 2 * inputRowBytes);
        const TString expanded = payload + payload + payload + payload;
        const TCell outputValue = Expand ? TCell(expanded.data(), expanded.size()) : TCell::Make<i32>(2 * payload.size());
        const auto outputRowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({outputValue});
        UNIT_ASSERT_VALUES_EQUAL(first.GetBytesDelta(), 2 * outputRowBytes);
        UNIT_ASSERT_VALUES_UNEQUAL(inputRowBytes, outputRowBytes);
        progress.Unblock(1);
        struct TTotals {
            ui64 Rows;
            ui64 InputBytes;
            ui64 OutputBytes;
            TString LastKey;
        };
        auto persisted = [&] {
            const auto data = ReadSystemTable(runtime, owner, "IndexBuildShardStatus", {"Id", "OwnerShardIdx", "LocalShardIdx"},
                {"LastKeyAck", "RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1);
            return TTotals{static_cast<ui64>(rows[0]["RowsProcessed"]), static_cast<ui64>(rows[0]["ReadBytesProcessed"]),
                static_cast<ui64>(rows[0]["BytesProcessed"]), TString(rows[0]["LastKeyAck"])};
        };
        auto partial = persisted();
        UNIT_ASSERT_VALUES_EQUAL(partial.InputBytes, 2 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(partial.OutputBytes, 2 * outputRowBytes);
        replayUploader = uploader;
        replayKey = first.GetLastKeyAck();
        runtime.Send(new IEventHandle(scanner, uploader, new TEvTxUserProxy::TEvUploadRowsResponse(uploadStatus, uploadIssues)), 0, true);
        runtime.WaitFor("replayed upload acknowledgement delivered", [&] { return replayedUpload; });
        auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexProgressResponse>();
        duplicate->Record = first;
        runtime.Send(new IEventHandle(schemeShard, sender, duplicate.Release()), 0, true);
        partial = persisted();
        UNIT_ASSERT_VALUES_EQUAL(partial.InputBytes, 2 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(partial.Rows, 2);
        runtime.Send(new IEventHandle(schemeShard, sender,
            new TEvPrivate::TEvIndexBuildingMakeABill(buildId, runtime.GetCurrentTime())), 0, true);
        runtime.WaitFor("controlled partial bill", [&] { return bills.size() == 1; });
        auto billedTotals = [&] {
            const auto data = ReadSystemTable(runtime, owner, "IndexBuild", {"Id"},
                {"ReadBytesBilled", "BytesBilled", "RowsBilled"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1);
            return TTotals{static_cast<ui64>(rows[0]["RowsBilled"]), static_cast<ui64>(rows[0]["ReadBytesBilled"]),
                static_cast<ui64>(rows[0]["BytesBilled"]), {}};
        };
        auto partialBill = billedTotals();
        UNIT_ASSERT_VALUES_EQUAL(partialBill.Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(partialBill.InputBytes, 2 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(partialBill.OutputBytes, 2 * outputRowBytes);
        RebootTablet(runtime, owner, sender);
        schemeShard = ResolveTablet(runtime, owner);
        partial = persisted();
        UNIT_ASSERT_VALUES_EQUAL(partial.LastKey, first.GetLastKeyAck());
        UNIT_ASSERT_VALUES_EQUAL(partial.InputBytes, 2 * inputRowBytes);
        partialBill = billedTotals();
        UNIT_ASSERT_VALUES_EQUAL(partialBill.Rows, 2);
        UNIT_ASSERT_VALUES_EQUAL(partialBill.InputBytes, 2 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(partialBill.OutputBytes, 2 * outputRowBytes);
        responses.Stop().Unblock();
        // Keep all remaining transient progress held: the real durable terminal must repair the suffix and final bill.
        env.TestWaitNotification(runtime, buildId, owner);
        progress.Stop().Unblock();
        const auto complete = TestGetBuildIndex(runtime, owner, database, buildId);
        UNIT_ASSERT_VALUES_EQUAL(complete.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto total = persisted();
        UNIT_ASSERT_VALUES_EQUAL(total.Rows, 6);
        UNIT_ASSERT_VALUES_EQUAL(total.InputBytes, 6 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(total.OutputBytes, 6 * outputRowBytes);
        const auto billingData = ReadSystemTable(runtime, owner, "IndexBuild", {"Id"},
            {"ReadBytesBilled", "BytesBilled", "RowsBilled"});
        const auto billed = NClient::TValue::Create(billingData)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(billed[0]["ReadBytesBilled"]), 6 * inputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(billed[0]["BytesBilled"]), 6 * outputRowBytes);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(billed[0]["RowsBilled"]), 6);
        UNIT_ASSERT_VALUES_EQUAL(bills.size(), 2);
        for (size_t i = 0; i < bills.size(); ++i) {
            const ui64 rows = i == 0 ? 2 : 4;
            TMeteringStats expected;
            expected.SetReadBytes(rows * inputRowBytes);
            expected.SetUploadBytes(rows * outputRowBytes);
            expected.SetUploadRows(rows);
            TString explain;
            const auto units = TRUCalculator::Calculate(expected, explain);
            UNIT_ASSERT_STRING_CONTAINS(bills[i], TStringBuilder() << "\"quantity\":" << units);
            const ui64 previous = i == 0 ? 0 : 2;
            const ui64 processed = i == 0 ? 2 : 6;
            UNIT_ASSERT_STRING_CONTAINS(bills[i], TStringBuilder()
                << "-" << previous << "-" << previous << "-" << previous * outputRowBytes << "-" << previous * inputRowBytes
                << "-" << processed << "-" << processed << "-" << processed * outputRowBytes << "-" << processed * inputRowBytes
                << "\"");
            UNIT_ASSERT_STRING_CONTAINS(bills[i], "\"cloud_id\":\"CLOUD_ID_VAL\"");
            UNIT_ASSERT_STRING_CONTAINS(bills[i], "\"folder_id\":\"FOLDER_ID_VAL\"");
            UNIT_ASSERT_STRING_CONTAINS(bills[i], "\"resource_id\":\"DATABASE_ID_VAL\"");
        }
        if (Expand) {
            UNIT_ASSERT_GT(resultChunks, 2);
        }
    }

    Y_UNIT_TEST_TWIN(GeneratedCompositeKeyProjectionAndLastRow, NotNull) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        const auto steps = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchRows(4);
        const ui64 fullRowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1), TCell::Make<ui32>(11)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(101), TCell::Make<i32>(1001)});
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(2 * fullRowBytes + 1);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "k1" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            Columns { Name: "k2" Type: "Uint32" }
            Columns { Name: "b" Type: "Int32" }
            KeyColumnNames: ["k1", "k2"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        for (ui32 k = 1; k <= 3; ++k) {
            UploadRow(runtime, table, 0, {FindColumn(table, "k1")->GetId(), FindColumn(table, "k2")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()},
                {TCell::Make(k), TCell::Make<ui32>(k + 10)},
                {TCell::Make<i32>(100 + k), k == 3 ? TCell() : TCell::Make<i32>(1000 + k)});
        }
        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment types(alloc);
            NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
            const auto integer = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32));
            const auto key = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types)
                .Add("b", integer).Add("k2", key).Add("a", integer).Add("k1", key).Build());
            const auto value = builder.Add(builder.Add(builder.Member(row, "b"),
                builder.Mul(builder.Cast(builder.Member(row, "k2"), integer), builder.NewDataLiteral<i32>(10))),
                builder.Add(builder.Mul(builder.Member(row, "a"), builder.NewDataLiteral<i32>(100)),
                    builder.Mul(builder.Cast(builder.Member(row, "k1"), integer), builder.NewDataLiteral<i32>(1000))));
            return NGeneratedColumns::SerializeRowProgram(row, value, types);
        }();
        auto request = MakeStoredGeneratedBuildRequest(++txId,
            "b + CAST(k2 AS Int32) * 10 + a * 100 + CAST(k1 AS Int32) * 1000", "b", program);
        auto* column = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0);
        column->SetNotNull(NotNull);
        for (const TString& name : {"k2", "a", "k1"}) {
            column->mutable_default_from_expression()->AddDependencyColumnNames(name);
        }
        TVector<TVector<ui32>> batches;
        auto observer = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch>([&](const auto& event) {
            TVector<ui32> keys;
            for (const auto& row : event->Get()->Rows) {
                // The two key fields are carried only in Key; ordinary input cells are a and b.
                UNIT_ASSERT_VALUES_EQUAL(row.Key.GetCells().size(), 2);
                keys.push_back(row.Key.GetCells()[0].template AsValue<ui32>());
                UNIT_ASSERT_VALUES_EQUAL(TSerializedCellVec(row.Cells).GetCells().size(), 2);
            }
            batches.push_back(keys);
        });
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), NotNull
            ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(batches, (TVector<TVector<ui32>>{{1, 2}, {3}}));
        if (NotNull) {
            UNIT_ASSERT_C(build.GetIndexBuild().IssuesSize() > 0, build.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().GetIssues(0).message(), "Generated column 'g' must be non-NULL");
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        } else {
            const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
            const auto data = ReadTable(runtime, shard, "Table", {"k1", "k2"}, {"k1", "k2", "g"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 3);
            for (ui32 k = 1; k <= 3; ++k) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[k - 1]["k1"]), k);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[k - 1]["k2"]), k + 10);
                if (k == 3) {
                    UNIT_ASSERT(rows[k - 1]["g"].IsNull());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(rows[k - 1]["g"].GetDataType(), NScheme::NTypeIds::Int32);
                    UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[k - 1]["g"]), 11100 + 1111 * k);
                }
            }
        }
    }

    Y_UNIT_TEST(GeneratedDecimalModifiersAndConstantValues) {
        for (const ui32 scale : {3u, 7u}) {
            TTestBasicRuntime runtime;
            TTestEnv env(runtime);
            const auto steps = AdvanceFakeMediatorSteps(runtime);
            EnableStoredGeneratedBackfill(runtime);
            ui64 txId = 100;
            const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
            const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
            SeedGeneratedInt32Rows(runtime, shard);
            const ui32 precision = scale == 3 ? 9 : 22;
            const auto program = [&] {
                NMiniKQL::TScopedAlloc alloc(__LOCATION__);
                NMiniKQL::TTypeEnvironment types(alloc);
                NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
                const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types).Build());
                return NGeneratedColumns::SerializeRowProgram(row, builder.NewDecimalLiteral(1234567, precision, scale), types);
            }();
            auto request = MakeStoredGeneratedBuildRequest(++txId,
                scale == 3 ? "CAST(1234.567 AS Decimal(9,3))" : "CAST(0.1234567 AS Decimal(22,7))", "", program);
            auto* column = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0);
            column->mutable_default_from_expression()->ClearDependencyColumnNames();
            auto* type = column->mutable_default_from_literal()->mutable_type();
            type->clear_type_id();
            type->mutable_decimal_type()->set_precision(precision);
            type->mutable_decimal_type()->set_scale(scale);
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
            env.TestWaitNotification(runtime, txId);
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
                build.DebugString());
            const auto schema = DescribePath(runtime, "/MyRoot/Table");
            const auto* generated = FindColumn(schema, "g");
            UNIT_ASSERT(generated);
            UNIT_ASSERT_VALUES_EQUAL(generated->GetTypeInfo().GetDecimalPrecision(), precision);
            UNIT_ASSERT_VALUES_EQUAL(generated->GetTypeInfo().GetDecimalScale(), scale);
            const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["key"]), 1);
            UNIT_ASSERT_VALUES_EQUAL(rows[0]["g"].GetDataType(), NScheme::NTypeIds::Decimal);
            UNIT_ASSERT_VALUES_EQUAL(rows[0]["g"].GetDataText(), scale == 3 ? "1234.567" : "0.1234567");
        }
    }

    Y_UNIT_TEST(GeneratedWideMixedProjection) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto steps = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        TStringBuilder schema;
        schema << "Name: \"Table\" Columns { Name: \"key\" Type: \"Uint32\" } ";
        TVector<TString> dependencies;
        for (ui32 i = 0; i < 64; ++i) {
            schema << "Columns { Name: \"c" << i << "\" Type: \"Uint32\" } ";
        }
        schema << "KeyColumnNames: [\"key\"]";
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", schema);
        env.TestWaitNotification(runtime, txId);
        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        TVector<ui32> ids;
        TVector<TCell> cells;
        TVector<ui32> values;
        values.reserve(64);
        for (ui32 i = 0; i < 64; ++i) {
            const TString name = TStringBuilder() << "c" << i;
            ids.push_back(FindColumn(table, name)->GetId());
            values.push_back(i + 1);
            cells.push_back(TCell::Make(values.back()));
            dependencies.push_back(TStringBuilder() << "c" << (63 - i));
        }
        dependencies.insert(dependencies.begin() + 17, "key");
        auto nullableCells = cells;
        nullableCells[32] = TCell();
        for (ui32 key = 1; key <= 6; ++key) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, ids, {TCell::Make(key)},
                key % 2 ? cells : nullableCells);
        }
        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment types(alloc);
            NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
            NMiniKQL::TStructTypeBuilder rowType(types);
            const auto type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32));
            for (const auto& name : dependencies) {
                rowType.Add(name, type);
            }
            const auto row = builder.Arg(rowType.Build());
            auto value = builder.Member(row, dependencies.front());
            for (size_t i = 1; i < dependencies.size(); ++i) {
                value = builder.Add(value,
                    builder.Mul(builder.Member(row, dependencies[i]), builder.NewDataLiteral<ui32>(i + 1)));
            }
            return NGeneratedColumns::SerializeRowProgram(row,
                builder.Cast(value, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32))), types);
        }();
        TStringBuilder sql;
        sql << "CAST(";
        for (size_t i = 0; i < dependencies.size(); ++i) {
            sql << (i ? " + " : "") << dependencies[i] << " * " << i + 1 << "u";
        }
        sql << " AS Int32)";
        auto request = MakeStoredGeneratedBuildRequest(++txId, sql, dependencies.front(), program);
        auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression();
        expression->ClearDependencyColumnNames();
        for (const auto& name : dependencies) {
            expression->AddDependencyColumnNames(name);
        }
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 6);
        for (ui32 key = 1; key <= 6; ++key) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[key - 1]["key"]), key);
            if (key % 2 == 0) {
                UNIT_ASSERT(rows[key - 1]["g"].IsNull());
                continue;
            }
            ui32 expected = 0;
            for (size_t i = 0; i < dependencies.size(); ++i) {
                const ui32 value = dependencies[i] == "key" ? key : 64 - (i < 17 ? i : i - 1);
                expected += (i + 1) * value;
            }
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[key - 1]["g"]), expected);
        }
    }

    Y_UNIT_TEST(GeneratedProjectionByteLimits) {
        // Start with the smallest successful empty projection so the regression fails on its behavior.
        for (const bool projected : {false, true}) {
            for (const bool constant : {false, true}) {
                const ui64 rowBytes = projected ? 20 : 10;
                for (const ui64 limit : {rowBytes, rowBytes - 1, rowBytes + 1, 2 * rowBytes - 1, 2 * rowBytes}) {
                    TTestBasicRuntime runtime;
                    TTestEnv env(runtime);
                    const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
                    EnableStoredGeneratedBackfill(runtime);
                    runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(limit);
                    ui64 txId = 100;
                    TestCreateTable(runtime, ++txId, "/MyRoot", R"(
                        Name: "Table"
                        Columns { Name: "key" Type: "Uint32" }
                        Columns { Name: "a" Type: "Uint32" }
                        KeyColumnNames: ["key"]
                    )");
                    env.TestWaitNotification(runtime, txId);
                    const auto table = DescribePath(runtime, "/MyRoot/Table", true);
                    for (ui32 key = 1; key <= 2; ++key) {
                        UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                            {TCell::Make(key)}, {TCell::Make<ui32>(7)});
                    }
                    const TString dependency = projected ? "a" : "key";
                    const auto program = [&] {
                        NMiniKQL::TScopedAlloc alloc(__LOCATION__);
                        NMiniKQL::TTypeEnvironment typeEnv(alloc);
                        NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
                        NMiniKQL::TStructTypeBuilder rowType(typeEnv);
                        if (!constant) {
                            rowType.Add(dependency, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32)));
                        }
                        const auto row = builder.Arg(rowType.Build());
                        const auto result = constant ? builder.NewDataLiteral<i32>(42)
                            : builder.Cast(builder.Member(row, dependency), builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
                        return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
                    }();
                    auto request = MakeStoredGeneratedBuildRequest(++txId, constant ? "42" : dependency, dependency, program);
                    if (constant) {
                        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
                            ->mutable_default_from_expression()->ClearDependencyColumnNames();
                    }
                    const ui64 expectedBytes = constant ? 10 : rowBytes;
                    TVector<TVector<ui32>> batches;
                    ui64 readBytes = 0;
                    auto evaluations = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch>([&](const auto& event) {
                        TVector<ui32> keys;
                        ui64 bytes = 0;
                        for (const auto& row : event->Get()->Rows) {
                            UNIT_ASSERT_VALUES_EQUAL(row.Key.GetBuffer().size(), 10);
                            UNIT_ASSERT_VALUES_EQUAL(row.Cells.size(), expectedBytes - 10);
                            UNIT_ASSERT_VALUES_EQUAL(row.ReadBytes, expectedBytes);
                            keys.push_back(row.Key.GetCells().front().template AsValue<ui32>());
                            bytes += row.Key.GetBuffer().size() + row.Cells.size();
                        }
                        UNIT_ASSERT_LE(bytes, limit);
                        batches.push_back(keys);
                    });
                    const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
                    auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
                        if (event->GetRecipientRewrite() == schemeShard && event->Get()->Record.HasMeteringStats()) {
                            readBytes = event->Get()->Record.GetMeteringStats().GetReadBytes();
                        }
                    });
                    SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
                    env.TestWaitNotification(runtime, txId);
                    const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
                    const bool fits = limit >= expectedBytes;
                    UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), fits
                        ? Ydb::Table::IndexBuildState::STATE_DONE : Ydb::Table::IndexBuildState::STATE_REJECTED,
                        "limit=" << limit << " projected=" << projected << " constant=" << constant << " " << build.DebugString());
                    const TVector<TVector<ui32>> expected = !fits ? TVector<TVector<ui32>>{}
                        : limit >= 2 * expectedBytes ? TVector<TVector<ui32>>{{1, 2}} : TVector<TVector<ui32>>{{1}, {2}};
                    UNIT_ASSERT_VALUES_EQUAL(batches, expected);
                    UNIT_ASSERT_VALUES_EQUAL(readBytes, fits ? 2 * expectedBytes : 0);
                    if (fits) {
                        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
                            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "ReadBytesProcessed"});
                        const auto counters = NClient::TValue::Create(data)[0]["List"];
                        UNIT_ASSERT_VALUES_EQUAL(counters.Size(), 1);
                        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["RowsProcessed"]), 2);
                        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["ReadBytesProcessed"]), 2 * expectedBytes);
                        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
                        const auto final = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
                        const auto rows = NClient::TValue::Create(final)["Result"]["List"];
                        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 2);
                        for (ui32 key = 1; key <= 2; ++key) {
                            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[key - 1]["key"]), key);
                            UNIT_ASSERT_VALUES_EQUAL(rows[key - 1]["g"].GetDataType(), NScheme::NTypeIds::Int32);
                            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[key - 1]["g"]), constant ? 42 : projected ? 7 : key);
                        }
                    }
                    Cerr << "projection=" << projected << " constant=" << constant << " limit=" << limit
                        << " state=" << build.GetIndexBuild().GetState() << " batches=" << batches.size()
                        << " read=" << readBytes << Endl;
                }
            }
        }
    }

    Y_UNIT_TEST(GeneratedReadBytesFollowAcknowledgedInput) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(65536);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const ui32 key = 1;
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        for (const TString& column : {"a", "b"}) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, column)->GetId()}, {TCell::Make(key)}, {value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        TString lastKeyAck;
        ui64 readBytes = 0;
        ui64 outputBytes = 0;
        ui64 rows = 0;
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->GetRecipientRewrite() != schemeShard) {
                return;
            }
            auto& record = event->Get()->Record;
            if (record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::DONE && lastKeyAck) {
                // Terminal replies still advance the build when they repeat the latest acknowledged key.
                record.SetLastKeyAck(lastKeyAck);
            }
            if (!record.HasLastKeyAck()) {
                return;
            }
            lastKeyAck = record.GetLastKeyAck();
            if (record.HasMeteringStats()) {
                readBytes = record.GetMeteringStats().GetReadBytes();
            } else {
                readBytes += record.GetBytesDelta();
            }
            outputBytes += record.GetBytesDelta();
            rows += record.GetRowsDelta();
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        env.TestWaitNotification(runtime, buildId);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto expectedInput = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({value, value});
        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(readBytes, expectedInput);
        UNIT_ASSERT_GT(readBytes, outputBytes);
    }

    Y_UNIT_TEST_TWIN(GeneratedMeteringSurvivesProgressReordering, TerminalFirst) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(65536);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const ui32 key = 1;
        const ui32 rowCount = TerminalFirst ? 1 : 4;
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        for (ui32 k = 1; k <= rowCount; ++k) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()}, {TCell::Make(k)}, {value, value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> delayed(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
                return false;
            }
            const TSerializedCellVec ack(record.GetLastKeyAck());
            return TerminalFirst || ack.GetCells().front().template AsValue<ui32>() == 2;
        });
        bool higherSeen = false;
        auto observeHigher = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() == schemeShard && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS) {
                const TSerializedCellVec ack(record.GetLastKeyAck());
                higherSeen |= ack.GetCells().front().template AsValue<ui32>() == 4;
            }
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> terminalBarrier(runtime, [&](const auto& event) {
            return !TerminalFirst && event->GetRecipientRewrite() == schemeShard
                && event->Get()->Record.GetStatus() == NKikimrIndexBuilder::DONE;
        });
        ui64 beforeLate = 0;
        ui64 afterLate = 0;
        auto readRows = [&] {
            const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
                {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed"});
            const auto counters = NClient::TValue::Create(data)["Result"]["List"];
            return static_cast<ui64>(counters[0]["RowsProcessed"]);
        };
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        if (!TerminalFirst) {
            runtime.WaitFor("higher same-round acknowledgement before terminal", [&] {
                return higherSeen && !terminalBarrier.empty();
            });
            UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 1);
            beforeLate = readRows();
            delayed.Stop().Unblock();
            afterLate = readRows();
            terminalBarrier.Stop().Unblock();
        }
        env.TestWaitNotification(runtime, buildId);
        if (TerminalFirst) {
            UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 1);
            delayed.Stop().Unblock();
        } else {
            UNIT_ASSERT_VALUES_EQUAL(beforeLate, rowCount);
            UNIT_ASSERT_VALUES_EQUAL(afterLate, rowCount);
        }
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto expectedInput = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({value, value});
        const auto outputRow = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(2 * payload.size())});
        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["RowsProcessed"]), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["ReadBytesProcessed"]), rowCount * expectedInput);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["BytesProcessed"]), rowCount * outputRow);
    }

    Y_UNIT_TEST_TWIN(GeneratedLostProgressBeforeDataShardRestart, HoldPrefix) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(65536);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const ui32 key = 1;
        const ui32 rowCount = 4;
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        for (ui32 k = 1; k <= rowCount; ++k) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()}, {TCell::Make(k)}, {value, value});
        }

        const auto expectedInput = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({value, value});
        const auto outputRow = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(2 * payload.size())});

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> delayed(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
                return false;
            }
            const TSerializedCellVec ack(record.GetLastKeyAck());
            return ack.GetCells().front().template AsValue<ui32>() == 2;
        });
        size_t uploadResponses = 0;
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> laterUploads(runtime, [&](const auto&) {
            return ++uploadResponses > 1;
        });
        ui64 firstRound = 0;
        ui64 firstGeneration = 0;
        TString checkpointFrom;
        bool restartedFromCheckpoint = false;
        auto observeRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (!firstRound) {
                firstRound = record.GetSeqNoRound();
                firstGeneration = record.GetSeqNoGeneration();
                checkpointFrom = record.GetKeyRange().GetFrom();
            } else if (record.GetSeqNoRound() > firstRound) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetSeqNoGeneration(), firstGeneration);
                UNIT_ASSERT_VALUES_EQUAL(record.GetKeyRange().GetFrom(), checkpointFrom);
                if (!HoldPrefix) {
                    UNIT_ASSERT(!record.GetKeyRange().GetFromInclusive());
                }
                restartedFromCheckpoint = true;
            }
        });
        auto observeAborted = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->Get()->Record.GetStatus() == NKikimrIndexBuilder::ABORTED) {
                UNIT_ASSERT(!event->Get()->Record.HasMeteringStats());
            }
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("uncheckpointed first upload", [&] { return !delayed.empty(); });
        if (!HoldPrefix) {
            checkpointFrom = delayed.front()->Get()->Record.GetLastKeyAck();
            delayed.Unblock(1);
            const auto prefixData = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
                {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed", "LastKeyAck"});
            const auto prefix = NClient::TValue::Create(prefixData)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(prefix[0]["RowsProcessed"]), 2);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(prefix[0]["ReadBytesProcessed"]), 2 * expectedInput);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(prefix[0]["BytesProcessed"]), 2 * outputRow);
            UNIT_ASSERT_VALUES_EQUAL(TString(prefix[0]["LastKeyAck"]), checkpointFrom);
        }
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        RebootTablet(runtime, shard, sender);
        laterUploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(restartedFromCheckpoint);
        if (HoldPrefix) {
            UNIT_ASSERT(!delayed.empty());
        }
        delayed.Stop().Unblock();
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["RowsProcessed"]), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["ReadBytesProcessed"]), rowCount * expectedInput);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["BytesProcessed"]), rowCount * outputRow);
    }

    Y_UNIT_TEST_TWIN(GeneratedRetainedTerminalSurvivesDataShardRestart, RestartSchemeShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& limits = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        limits.SetMaxEvaluationBatchBytes(32768);
        limits.SetMaxResultBatchBytes(1024);
        limits.SetMaxEvaluationBatchRows(1);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
            SplitBoundary { KeyPrefix { Tuple { Optional { Uint32: 100 } } } }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        UNIT_ASSERT_VALUES_EQUAL(table.GetPathDescription().TablePartitionsSize(), 2);
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const ui32 key = 1;
        const ui32 rowCount = 1;
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        for (ui32 partition = 0; partition < 2; ++partition) {
            const ui32 k = partition * 100 + 1;
            UploadRow(runtime, table, partition, {FindColumn(table, "key")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()}, {TCell::Make(k)}, {value, value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> delayed(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
                return false;
            }
            return true;
        });
        const auto peerShard = table.GetPathDescription().GetTablePartitions(1).GetDatashardId();
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> peerScan(runtime, [&](const auto& event) {
            return event->Get()->Record.GetId() == buildId && event->Get()->Record.GetTabletId() == peerShard;
        });
        NKikimrTxDataShard::TEvBuildIndexCreateRequest originalRequest;
        auto observeRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            if (!originalRequest.GetId() && event->Get()->Record.GetTabletId() == shard) {
                originalRequest = event->Get()->Record;
            }
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> reissues(runtime, [&](const auto& event) {
            return !RestartSchemeShard && originalRequest.GetId() && event->Get()->Record.GetTabletId() == shard
                && event->Get()->Record.GetSeqNoRound() > originalRequest.GetSeqNoRound();
        });
        const auto replaySender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> terminals(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() != buildId || record.GetTabletId() != shard || record.GetStatus() != NKikimrIndexBuilder::DONE) {
                return false;
            }
            const auto* recipient = dynamic_cast<TSchemeShard*>(runtime.FindActor(event->GetRecipientRewrite()));
            return recipient && recipient->TabletID() == TTestTxConfig::SchemeShard;
        });
        ui32 submissions = 0;
        auto broker = runtime.AddObserver<NResourceBroker::TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            const auto& task = event->Get()->Task;
            submissions += task.Type == "build_index" && (task.TabletId == shard || task.TabletId == peerShard);
        });
        bool peerDone = false;
        auto peerProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            const auto* recipient = dynamic_cast<TSchemeShard*>(runtime.FindActor(event->GetRecipientRewrite()));
            peerDone |= recipient && record.GetId() == buildId && record.GetTabletId() == peerShard
                && record.GetStatus() == NKikimrIndexBuilder::DONE;
        });
        ui32 evaluations = 0;
        ui32 uploads = 0;
        auto workers = runtime.AddObserver<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch>([&](const auto& event) {
            for (const auto& row : event->Get()->Rows) {
                evaluations += row.Key.GetCells().front().template AsValue<ui32>() == key;
            }
        });
        auto uploadRequests = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (IsGeneratedUpload(event) && record.RowsSize()) {
                const TSerializedCellVec keys(record.GetRows(0).GetKeyColumns());
                uploads += keys.GetCells().front().template AsValue<ui32>() == key;
            }
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("durable generated terminal", [&] { return !terminals.empty(); });
        const auto checkpoint = terminals.front()->Get()->Record;
        UNIT_ASSERT(checkpoint.HasMeteringStats());
        UNIT_ASSERT_VALUES_EQUAL(checkpoint.GetRowsDelta(), 0);
        UNIT_ASSERT_VALUES_EQUAL(checkpoint.GetBytesDelta(), 0);
        UNIT_ASSERT_VALUES_EQUAL(evaluations, 1u);
        UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
        UNIT_ASSERT(!peerScan.empty());
        auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        duplicate->Record = originalRequest;
        runtime.SendToPipe(shard, replaySender, duplicate.Release(), 0, GetPipeConfigWithRetries());
        const auto duplicateReply = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvBuildIndexProgressResponse>(replaySender);
        UNIT_ASSERT_VALUES_EQUAL(duplicateReply->Get()->Record.SerializeAsString(), checkpoint.SerializeAsString());
        peerScan.Stop().Unblock();
        runtime.WaitFor("peer durable completion while original target terminal remains held", [&] { return peerDone; },
            TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(submissions, 2u);
        UNIT_ASSERT_VALUES_EQUAL(evaluations, 1u);
        UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
        UNIT_ASSERT(!terminals.empty());
        // Keep SchemeShard in the completed round until the retained terminal is delivered.
        TBlockEvents<TEvTabletPipe::TEvClientDestroyed> retryBarrier(runtime, [&](const auto& event) {
            if (RestartSchemeShard || event->Get()->TabletId != shard) {
                return false;
            }
            const auto* recipient = dynamic_cast<TSchemeShard*>(runtime.FindActor(event->GetRecipientRewrite()));
            return recipient && recipient->IndexBuildPipes.Has(event->Get()->ClientId)
                && ui64(recipient->IndexBuildPipes.GetOwnerId(event->Get()->ClientId)) == buildId;
        });
        RebootTablet(runtime, RestartSchemeShard ? TTestTxConfig::SchemeShard : shard, sender);
        runtime.WaitFor("target terminal after tablet restart", [&] {
            return terminals.size() >= 2 && (!RestartSchemeShard
                || terminals.back()->Get()->Record.GetRequestSeqNoGeneration() > checkpoint.GetRequestSeqNoGeneration());
        }, TDuration::Seconds(30));
        const auto pending = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_UNEQUAL(pending.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto& replay = terminals.back()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(replay.GetStatus(), NKikimrIndexBuilder::DONE);
        if (!RestartSchemeShard) {
            UNIT_ASSERT_VALUES_EQUAL(replay.GetRequestSeqNoGeneration(), checkpoint.GetRequestSeqNoGeneration());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetRequestSeqNoRound(), checkpoint.GetRequestSeqNoRound());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetLastKeyAck(), checkpoint.GetLastKeyAck());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetMeteringStats().SerializeAsString(), checkpoint.GetMeteringStats().SerializeAsString());
        }
        terminals.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        if (!RestartSchemeShard) {
            UNIT_ASSERT_VALUES_EQUAL(evaluations, 1u);
            UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
            UNIT_ASSERT_VALUES_EQUAL(submissions, 2u);
            UNIT_ASSERT(!retryBarrier.empty());
            UNIT_ASSERT(reissues.empty());
        }
        reissues.Stop().Unblock();
        retryBarrier.Stop().Unblock();
        UNIT_ASSERT(!delayed.empty());
        delayed.Stop().Unblock();
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto expectedInput = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({value, value});
        const auto outputRow = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(2 * payload.size())});
        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(counters.Size(), 2u);
        for (size_t i = 0; i < counters.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["RowsProcessed"]), rowCount);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["ReadBytesProcessed"]), rowCount * expectedInput);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["BytesProcessed"]), rowCount * outputRow);
        }
        for (ui32 partition = 0; partition < 2; ++partition) {
            const auto tablet = table.GetPathDescription().GetTablePartitions(partition).GetDatashardId();
            const auto data = ReadTable(runtime, tablet, "Table", {"key"}, {"key", "a", "b", "g"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["key"]), partition * 100 + 1);
            UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["a"]), payload);
            UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["b"]), payload);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[0]["g"]), 2 * payload.size());
        }
    }

    Y_UNIT_TEST(GeneratedBuildErrorClosesPeerPipes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedPeerSource(runtime, env, txId);
        UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
            {TCell::Make<ui32>(1)}, {TCell()});
        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment types(alloc);
            NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
            const auto type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types).Add("a", type).Build());
            return NGeneratedColumns::SerializeRowProgram(row, builder.Unwrap(builder.Member(row, "a"),
                builder.NewDataLiteral<NUdf::EDataSlot::String>("shard evaluation failed"), "generated", 1, 1), types);
        }();

        const auto failedShard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto peerShard = table.GetPathDescription().GetTablePartitions(1).GetDatashardId();
        const auto buildId = ++txId;
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        auto* coordinator = dynamic_cast<TSchemeShard*>(runtime.FindActor(schemeShard));
        UNIT_ASSERT(coordinator);
        TActorId peerClient;
        auto observePipe = runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](const auto& event) {
            const auto& connected = *event->Get();
            if (event->GetRecipientRewrite() == schemeShard && connected.TabletId == peerShard
                && connected.Status == NKikimrProto::OK && coordinator->IndexBuildPipes.Has(connected.ClientId)
                && coordinator->IndexBuildPipes.GetOwnerId(connected.ClientId) == TIndexBuildId(buildId))
            {
                peerClient = connected.ClientId;
            }
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> failedScan(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetId() == buildId && record.GetTabletId() == failedShard;
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> peerDone(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return event->GetRecipientRewrite() == schemeShard && record.GetId() == buildId
                && record.GetTabletId() == peerShard && record.GetStatus() == NKikimrIndexBuilder::DONE;
        });
        auto request = MakeStoredGeneratedBuildRequest(buildId, "Unwrap(a)", "a", program);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        runtime.WaitFor("peer finished while the failing scan is held", [&] {
            return peerClient && !peerDone.empty() && !failedScan.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT(coordinator->IndexBuildPipes.Has(peerClient));

        failedScan.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "shard evaluation failed");
        UNIT_ASSERT_C(!coordinator->IndexBuildPipes.Has(peerClient), "Peer pipe still owned after rejecting the build");
        peerDone.Stop().Unblock();
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(!coordinator->IndexBuildPipes.Has(peerClient));
    }

    Y_UNIT_TEST_TWIN(GeneratedMeteringSurvivesBuildError, Serverless) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(65536);

        ui64 txId = 100;
        ui64 owner = TTestTxConfig::SchemeShard;
        if (Serverless) {
            TestCreateServerLessDb(runtime, env, txId, owner);
        }
        const TString database = Serverless ? "/MyRoot/ServerLessDB" : "/MyRoot";
        TestCreateTable(runtime, owner, ++txId, database, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, owner);

        const auto table = DescribePath(runtime, owner, database + "/Table", true);
        const ui32 key = 1;
        const ui32 rowCount = 3;
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchRows(1);
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        const TString oversized(70000, 'y');
        for (ui32 k = 1; k <= rowCount; ++k) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()},
                {FindColumn(table, "a")->GetId(), FindColumn(table, "b")->GetId()}, {TCell::Make(k)},
                k == 3 ? TVector<TCell>{TCell(payload.data(), payload.size()), TCell(oversized.data(), oversized.size())}
                    : TVector<TCell>{value, value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        request->Record.SetDatabaseName(database);
        request->Record.MutableSettings()->set_source_path(database + "/Table");
        const auto schemeShard = ResolveTablet(runtime, owner);
        TVector<TString> bills;
        auto observeBills = runtime.AddObserver<NMetering::TEvMetering::TEvWriteMeteringJson>([&](const auto& event) {
            bills.push_back(event->Get()->MeteringJson);
        });
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvPrivate::TEvIndexBuildingMakeABill> periodicBills(runtime, [&](const auto& event) {
            const auto* bill = event->HasEvent()
                ? dynamic_cast<const TEvPrivate::TEvIndexBuildingMakeABill*>(event->GetBase())
                : nullptr;
            return bill && bill->BuildId == buildId && event->Sender != sender;
        });
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(0);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> delayed(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
                return false;
            }
            return true;
        });
        size_t uploadResponses = 0;
        TBlockEvents<TEvTxUserProxy::TEvUploadRowsResponse> laterUploads(runtime, [&](const auto&) {
            return ++uploadResponses > 1;
        });
        ForwardToTablet(runtime, owner, sender, request.release());
        const auto created = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, buildId, owner);

        UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 1);
        delayed.Stop().Unblock();
        const auto build = TestGetBuildIndex(runtime, owner, database, buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        const auto expectedInput = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({value, value});
        const auto outputRow = TSerializedCellVec::SerializedSize({TCell::Make(key)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(2 * payload.size())});
        const auto data = ReadSystemTable(runtime, owner, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["RowsProcessed"]), 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["ReadBytesProcessed"]), expectedInput);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[0]["BytesProcessed"]), outputRow);

        if (Serverless) {
            auto checkBilled = [&] {
                const auto data = ReadSystemTable(runtime, owner, "IndexBuild", {"Id"},
                    {"ReadBytesBilled", "BytesBilled", "RowsBilled"});
                const auto billed = NClient::TValue::Create(data)["Result"]["List"];
                UNIT_ASSERT_VALUES_EQUAL(billed.Size(), 1);
                const auto rows = billed[0]["RowsBilled"];
                UNIT_ASSERT_VALUES_EQUAL_C(rows.IsNull() ? 0 : static_cast<ui64>(rows), 1u,
                    "Confirmed upload was lost from the final bill");
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(billed[0]["ReadBytesBilled"]), expectedInput);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(billed[0]["BytesBilled"]), outputRow);
            };
            checkBilled();
            runtime.WaitFor("final bill after build error", [&] { return !bills.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(bills.size(), 1);
            TMeteringStats expected;
            expected.SetReadRows(1);
            expected.SetReadBytes(expectedInput);
            expected.SetUploadRows(1);
            expected.SetUploadBytes(outputRow);
            TString explain;
            const auto units = TRUCalculator::Calculate(expected, explain);
            UNIT_ASSERT_STRING_CONTAINS(bills.front(), TStringBuilder() << "\"quantity\":" << units);
            runtime.Send(new IEventHandle(schemeShard, sender,
                new TEvPrivate::TEvIndexBuildingMakeABill(buildId, runtime.GetCurrentTime())), 0, true);
            checkBilled();
            RebootTablet(runtime, owner, sender);
            checkBilled();
            UNIT_ASSERT_VALUES_EQUAL(bills.size(), 1);
        }
    }

    Y_UNIT_TEST_TWIN(GeneratedReadDeltaCompatibility, ExplicitZero) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxEvaluationBatchBytes(65536);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "String" }
            Columns { Name: "b" Type: "String" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const auto table = DescribePath(runtime, "/MyRoot/Table", true);
        const ui32 key = 1;
        const TString payload(8192, 'x');
        const TCell value(payload.data(), payload.size());
        for (const TString& column : {"a", "b"}) {
            UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, column)->GetId()}, {TCell::Make(key)}, {value});
        }

        const auto program = [&] {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment typeEnv(alloc);
            NMiniKQL::TProgramBuilder builder(typeEnv, *runtime.GetAppData().FunctionRegistry);
            auto* type = builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String));
            const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(typeEnv).Add("a", type).Add("b", type).Build());
            const auto totalSize = builder.Add(builder.Size(builder.Member(row, "a")), builder.Size(builder.Member(row, "b")));
            const auto result = builder.Cast(totalSize, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Int32)));
            return NGeneratedColumns::SerializeRowProgram(row, result, typeEnv);
        }();

        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "CAST(LENGTH(a) + LENGTH(b) AS Int32)", "a", program);
        request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)
            ->mutable_default_from_expression()->AddDependencyColumnNames("b");

        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        ui64 readBytes = 0;
        ui64 outputBytes = 0;
        ui64 rows = 0;
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->GetRecipientRewrite() != schemeShard) {
                return;
            }
            auto& record = event->Get()->Record;
            if (ExplicitZero) {
                if (record.HasMeteringStats()) {
                    record.MutableMeteringStats()->SetReadBytes(0);
                }
            } else {
                // Model one older sender consistently for the entire round, including its terminal reply.
                record.ClearMeteringStats();
                if (record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
                    record.ClearLastKeyAck();
                }
            }
            if (!record.HasLastKeyAck()) {
                return;
            }
            if (record.HasMeteringStats()) {
                readBytes = record.GetMeteringStats().GetReadBytes();
            } else {
                readBytes += record.GetBytesDelta();
            }
            outputBytes += record.GetBytesDelta();
            rows += record.GetRowsDelta();
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        env.TestWaitNotification(runtime, buildId);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());

        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(readBytes, ExplicitZero ? 0 : outputBytes);
        const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"ReadBytesProcessed", "BytesProcessed"});
        const auto persisted = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(persisted[0]["ReadBytesProcessed"]), readBytes);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(persisted[0]["BytesProcessed"]), outputBytes);
    }

    Y_UNIT_TEST(RejectsColumnFamilyChangeDuringGeneratedBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
            PartitionConfig {
                ColumnFamilies { Id: 0 StorageConfig { SysLog {} Log {} } }
                ColumnFamilies { Name: "alt" }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard);

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated column upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));

        const TString familyChange = R"(
            Name: "Table"
            Columns { Name: "g" FamilyName: "alt" }
        )";
        TestAlterTable(runtime, ++txId, "/MyRoot", familyChange,
            {{NKikimrScheme::StatusMultipleModifications, "has been locked by tx"}});
        env.TestWaitNotification(runtime, txId);

        const auto building = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        const auto* buildingColumn = FindDataShardColumn(building, "g");
        UNIT_ASSERT(buildingColumn && buildingColumn->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(buildingColumn->GetBuildIndexId(), buildId);

        uploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());

        TestAlterTable(runtime, ++txId, "/MyRoot", familyChange);
        env.TestWaitNotification(runtime, txId);
        const auto ready = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        const auto* readyColumn = FindDataShardColumn(ready, "g");
        UNIT_ASSERT(readyColumn && !readyColumn->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_UNEQUAL(readyColumn->GetFamily(), buildingColumn->GetFamily());
        UNIT_ASSERT(!readyColumn->HasBuildIndexId());
        CheckGeneratedInt32Values(runtime, shard, 42);
    }

    Y_UNIT_TEST(CancelledGeneratedColumnUploadCannotWriteIntoNextBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (return (AsList (UpdateRow '__user__Table key '())))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);

        const auto sender = runtime.AllocateEdgeActor();
        const auto startBuild = [&](i32 increment) {
            const auto buildId = ++txId;
            const TString expr = TStringBuilder() << "CAST(key AS Int32) + " << increment;
            auto program = MakeStoredGeneratedTestProgram(runtime, "key", NUdf::EDataSlot::Uint32, increment);
            SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedBuildRequest(buildId, expr, "key", std::move(program)));
            return buildId;
        };
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        const auto firstBuild = startBuild(10);
        runtime.WaitFor("first generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        const auto firstScanRequest = scans.front()->Get()->Record;
        UNIT_ASSERT(!firstScanRequest.HasSnapshotStep());
        UNIT_ASSERT(!firstScanRequest.HasSnapshotTxId());
        scans.Unblock(1);
        runtime.WaitFor("first generated column upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        const auto firstRequest = uploads.front()->Get()->Record;
        const auto firstColumnId = firstRequest.GetFillIfUnset().GetColumnId();
        UNIT_ASSERT(firstColumnId);
        UNIT_ASSERT_VALUES_EQUAL(firstRequest.GetFillIfUnset().GetBuildIndexId(), firstBuild);
        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        for (const auto& row : uploads.front()->Get()->Record.GetRows()) {
            rows->emplace_back(TSerializedCellVec(row.GetKeyColumns()), row.GetValueColumns());
        }
        UNIT_ASSERT_VALUES_EQUAL(rows->size(), 1u);
        uploads.Stop();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", firstBuild);
        env.TestWaitNotification(runtime, firstBuild);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        // The replay checks use the saved protobuf. Drop the local request and its reservation.
        uploads.clear();
        scans.clear();
        RebootTablet(runtime, shard, sender);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        const auto secondBuild = startBuild(20);
        runtime.WaitFor("second generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        const auto secondScanRequest = scans.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(secondScanRequest.GetId(), secondBuild);
        const auto secondSchema = DescribePath(runtime, "/MyRoot/Table");
        const auto secondColumnId = FindColumn(secondSchema, "g")->GetId();
        UNIT_ASSERT_VALUES_UNEQUAL(firstColumnId, secondColumnId);
        RebootTablet(runtime, shard, sender);

        // Resolve the reused column name with the cancelled build's upload identity.
        auto types = std::make_shared<NTxProxy::TUploadTypes>();
        Ydb::Type keyType, valueType;
        keyType.set_type_id(Ydb::Type::UINT32);
        valueType.set_type_id(Ydb::Type::INT32);
        types->emplace_back("key", keyType);
        types->emplace_back("g", valueType);
        const auto uploadSender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> staleRequests(runtime, IsGeneratedUpload);
        runtime.Register(NTxProxy::CreateUploadColumnBuild(uploadSender, "/MyRoot", "/MyRoot/Table", types, rows,
            NTxProxy::TColumnBuildTarget{firstBuild, firstColumnId}));
        const auto staleUpload = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(uploadSender);
        UNIT_ASSERT_VALUES_UNEQUAL_C(staleUpload->Get()->Status, Ydb::StatusIds::SUCCESS,
            "a cancelled build must not fill the next build's column");
        UNIT_ASSERT(staleRequests.empty()); // reject retargeting before sending rows
        staleRequests.Stop();

        const auto checkDirectUploadRejected = [&](ui64 buildId, ui32 columnId, ui64 schemaVersion) {
            auto request = MakeHolder<TEvDataShard::TEvUploadRowsRequest>();
            request->Record = firstRequest;
            request->Record.SetSchemaVersion(schemaVersion);
            request->Record.ClearCancelDeadlineMs();
            request->Record.MutableRowScheme()->SetValueColumnIds(0, secondColumnId);
            auto& target = *request->Record.MutableFillIfUnset();
            target.SetBuildIndexId(buildId);
            target.SetColumnId(columnId);
            runtime.SendToPipe(shard, uploadSender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(uploadSender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::SCHEME_CHANGED),
                response->Get()->Record.DebugString());
        };
        const auto secondVersion = secondSchema.GetPathDescription().GetTable().GetTableSchemaVersion();
        // Send each stale identity directly to DataShard with the current schema version.
        checkDirectUploadRejected(firstBuild, secondColumnId, secondVersion);
        checkDirectUploadRejected(secondBuild, firstColumnId, secondVersion);
        checkDirectUploadRejected(0, secondColumnId, secondVersion);

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> secondUploads(runtime, IsGeneratedUpload);
        scans.Stop().Unblock();
        runtime.WaitFor("second build has an active scan", [&] { return !secondUploads.empty(); }, TDuration::Seconds(30));

        auto staleRound = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        staleRound->Record = secondScanRequest;
        staleRound->Record.SetSeqNoGeneration(0);
        staleRound->Record.SetSeqNoRound(0);
        runtime.SendToPipe(shard, uploadSender, staleRound.Release(), 0, GetPipeConfigWithRetries());

        auto staleScan = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        staleScan->Record = firstScanRequest;
        runtime.SendToPipe(shard, uploadSender, staleScan.Release(), 0, GetPipeConfigWithRetries());
        const auto rejectedScan = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvBuildIndexProgressResponse>(uploadSender);
        UNIT_ASSERT_VALUES_EQUAL(rejectedScan->Get()->Record.GetId(), firstBuild);
        UNIT_ASSERT_VALUES_EQUAL(rejectedScan->Get()->Record.GetStatus(), NKikimrIndexBuilder::EBuildStatus::BAD_REQUEST);
        secondUploads.Stop().Unblock();
        env.TestWaitNotification(runtime, secondBuild);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", secondBuild);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto checkSecondBuildValue = [&] {
            CheckGeneratedInt32Values(runtime, shard, 21);
        };
        checkSecondBuildValue();

        // A replay of the completed build's upload must leave the published value intact.
        const auto ready = DescribePath(runtime, "/MyRoot/Table");
        checkDirectUploadRejected(secondBuild, secondColumnId, ready.GetPathDescription().GetTable().GetTableSchemaVersion());
        checkSecondBuildValue();
    }

    Y_UNIT_TEST(GeneratedPeerProgressCancellationRollsBackBothShards) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedPeerSource(runtime, env, txId);
        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        TBlockEvents<NDataShard::TEvGeneratedColumn::TEvEvaluateBatch> peer(runtime, [](const auto& event) {
            const auto& rows = event->Get()->Rows;
            return !rows.empty() && rows.front().Key.GetCells().front().template AsValue<ui32>() > 100;
        });
        bool acknowledged = false;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            acknowledged |= record.GetId() == buildId && record.HasLastKeyAck() && record.GetRowsDelta() > 0;
        });
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("peer worker blocked after acknowledged rows", [&] {
            return acknowledged && !peer.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_GT(WaitForGeneratedRowsCheckpoint(runtime), 0u);
        const auto firstColumnId = FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g")->GetId();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        ui32 obsolete = 0;
        auto late = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            obsolete += event->Get()->Record.GetId() == buildId;
        });
        peer.Stop().Unblock();
        for (ui32 partitionNo = 0; partitionNo < 2; ++partitionNo) {
            const auto& partition = table.GetPathDescription().GetTablePartitions(partitionNo);
            const auto shard = partition.GetDatashardId();
            RebootTablet(runtime, shard, sender);
            runtime.SendToPipe(shard, sender, new TEvDataShard::TEvGetInfoRequest(), 0, GetPipeConfigWithRetries());
            const auto info = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(info->Get()->Record.UserTablesSize(), 1);
            for (const auto& actual : info->Get()->Record.GetUserTables()) {
                UNIT_ASSERT_VALUES_EQUAL(actual.GetName(), "Table");
                UNIT_ASSERT(!FindDataShardColumn(actual.GetDescription(), "g"));
            }
            const auto rowsData = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "neighbor"});
            const auto rows = NClient::TValue::Create(rowsData)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 4u);
            for (size_t i = 0; i < rows.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), partitionNo * 100 + i + 1);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["a"]), 41);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), static_cast<ui32>(rows[i]["neighbor"]));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(obsolete, 0u);
        const auto following = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, following));
        env.TestWaitNotification(runtime, following);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto published = DescribePath(runtime, "/MyRoot/Table");
        const auto* ready = FindColumn(published, "g");
        UNIT_ASSERT(ready);
        UNIT_ASSERT_VALUES_UNEQUAL(ready->GetId(), firstColumnId);
        UNIT_ASSERT_VALUES_UNEQUAL(ready->GetId(), 0u);
        for (ui32 partitionNo = 0; partitionNo < 2; ++partitionNo) {
            const auto shard = table.GetPathDescription().GetTablePartitions(partitionNo).GetDatashardId();
            const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g", "neighbor"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 4u);
            for (size_t i = 0; i < rows.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), partitionNo * 100 + i + 1);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["a"]), 41);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 42);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["neighbor"]), partitionNo * 100 + i + 1);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(obsolete, 0u);
    }

    Y_UNIT_TEST_TWIN(GeneratedColumnAssignmentTransactionRecovery, AfterInitiate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto describe = CreateGeneratedPeerSource(runtime, env, txId);

        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ui64 phaseTxId = 0;
        auto proposals = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransaction>([&](const auto& event) {
            for (const auto& operation : event->Get()->Record.GetTransaction()) {
                if (operation.GetOperationType() == (AfterInitiate
                    ? NKikimrSchemeOp::ESchemeOpCreateColumnBuild : NKikimrSchemeOp::ESchemeOpAlterTable)) {
                    phaseTxId = event->Get()->Record.GetTxId();
                }
            }
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> committed(runtime, [&](const auto& event) {
            return phaseTxId && event->Get()->Record.GetTxId() == phaseTxId;
        });
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("committed generated ALTER or Initiate before progress", [&] {
            return !committed.empty();
        }, TDuration::Seconds(30));
        const auto assigned = DescribePath(runtime, "/MyRoot/Table");
        const auto columnId = FindColumn(assigned, "g")->GetId();
        UNIT_ASSERT_VALUES_UNEQUAL(columnId, 0u);
        const auto checkAssigned = [&] {
            const auto persisted = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "BuildColumnOperationSettings",
                {"Id", "ColumnNo"}, {"BuildColumnId"});
            const auto columns = NClient::TValue::Create(persisted)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(columns.Size(), 1u);
            if (AfterInitiate) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(columns[0]["BuildColumnId"]), columnId);
                for (const auto& partition : describe.GetPathDescription().GetTablePartitions()) {
                    runtime.SendToPipe(partition.GetDatashardId(), sender, new TEvDataShard::TEvGetInfoRequest(),
                        0, GetPipeConfigWithRetries());
                    const auto info = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(sender);
                    const auto* actual = FindDataShardColumn(info->Get()->Record.GetUserTables(0).GetDescription(), "g");
                    UNIT_ASSERT(actual);
                    UNIT_ASSERT_VALUES_EQUAL(actual->GetId(), columnId);
                    UNIT_ASSERT_VALUES_EQUAL(actual->GetBuildIndexId(), buildId);
                    UNIT_ASSERT(actual->GetIsBuildInProgress());
                }
            } else {
                UNIT_ASSERT(columns[0]["BuildColumnId"].IsNull()
                    || static_cast<ui32>(columns[0]["BuildColumnId"]) == 0);
            }
        };
        checkAssigned();
        committed.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("recovered committed phase before generated progress", [&] {
            return !committed.empty();
        }, TDuration::Seconds(30));
        checkAssigned();
        UNIT_ASSERT_VALUES_EQUAL(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g")->GetId(), columnId);
        committed.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(after, "g", "a + 1", true, {"a"});
        UNIT_ASSERT(!FindColumn(after, "g")->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "g")->GetBuildIndexId(), 0u);
        for (ui32 partitionNo = 0; partitionNo < 2; ++partitionNo) {
            const auto& partition = describe.GetPathDescription().GetTablePartitions(partitionNo);
            const auto data = ReadTable(runtime, partition.GetDatashardId(), "Table", {"key"}, {"key", "a", "g", "neighbor"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 4u, data.DebugString());
            for (size_t i = 0; i < rows.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), partitionNo * 100 + i + 1);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["a"]), 41);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 42);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), static_cast<ui32>(rows[i]["neighbor"]));
            }
        }
        const auto accounting = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(accounting)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(counters.Size(), 2u);
        for (size_t i = 0; i < counters.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["RowsProcessed"]), 4u);
            const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
                + TSerializedCellVec::SerializedSize({TCell::Make<i32>(41)});
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["BytesProcessed"]), 4 * rowBytes);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["ReadBytesProcessed"]), 4 * rowBytes);
        }
    }

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedColumnSurvivesRestart, RestartDataShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto describe = CreateGeneratedPeerSource(runtime, env, txId);
        const auto shard = describe.GetPathDescription().GetTablePartitions(0).GetDatashardId();

        const auto buildId = ++txId;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "g", "a + 1", true, {"a"});
        const auto building = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(FindDataShardColumn(building, "g")->GetBuildIndexId(), buildId);
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", false);
        RebootTablet(runtime, RestartDataShard ? shard : TTestTxConfig::SchemeShard, sender);
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", false);
        const auto peerShard = describe.GetPathDescription().GetTablePartitions(1).GetDatashardId();
        UNIT_ASSERT_VALUES_UNEQUAL(shard, peerShard);
        THashMap<ui64, ui32> uploadReplies;
        THashSet<ui64> heldTablets;
        TBlockEvents<TEvDataShard::TEvUploadRowsResponse> pendingUploads(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            const auto tablet = record.GetTabletID();
            if (tablet != shard && tablet != peerShard) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
            if (++uploadReplies[tablet] > 1) {
                heldTablets.insert(tablet);
                return true;
            }
            return false;
        });
        THashMap<ui64, NKikimrTxDataShard::TEvBuildIndexCreateRequest> activeRequests;
        THashMap<ui64, NKikimrTxDataShard::TEvBuildIndexProgressResponse> prefixes;
        THashSet<ui64> recoveredTablets;
        bool recovering = false;
        const auto requestSequence = [](const auto& record) {
            return std::pair{record.GetSeqNoGeneration(), record.GetSeqNoRound()};
        };
        const auto rememberRequest = [&](const auto& record) {
            const auto tablet = record.GetTabletId();
            const auto it = activeRequests.find(tablet);
            if (it == activeRequests.end() || requestSequence(record) > requestSequence(it->second)) {
                activeRequests[tablet] = record;
                prefixes.erase(tablet);
            }
        };
        auto requests = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            const auto tablet = record.GetTabletId();
            if (record.GetId() != buildId || (tablet != shard && tablet != peerShard)) {
                return;
            }
            if (!recovering) {
                rememberRequest(record);
                return;
            }
            if (RestartDataShard && tablet != shard) {
                return;
            }
            const auto& original = activeRequests.at(tablet);
            if (requestSequence(record) <= requestSequence(original)) {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(record.GetId(), original.GetId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetTabletId(), original.GetTabletId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetOwnerId(), original.GetOwnerId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetPathId(), original.GetPathId());
            UNIT_ASSERT_VALUES_EQUAL(record.GetColumnBuildSettings().SerializeAsString(),
                original.GetColumnBuildSettings().SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(record.GetKeyRange().GetFrom(), prefixes.at(tablet).GetLastKeyAck());
            UNIT_ASSERT(!record.GetKeyRange().GetFromInclusive());
            if (RestartDataShard) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetSeqNoGeneration(), original.GetSeqNoGeneration());
                UNIT_ASSERT_GT(record.GetSeqNoRound(), original.GetSeqNoRound());
            } else {
                UNIT_ASSERT_GT(record.GetSeqNoGeneration(), original.GetSeqNoGeneration());
            }
            recoveredTablets.insert(tablet);
        });
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            const auto tablet = record.GetTabletId();
            if (!recovering && record.GetId() == buildId && (tablet == shard || tablet == peerShard)
                && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS && record.GetRowsDelta() > 0) {
                const auto& original = activeRequests.at(tablet);
                const auto sequence = std::pair{record.GetRequestSeqNoGeneration(), record.GetRequestSeqNoRound()};
                if (sequence < requestSequence(original)) {
                    return;
                }
                UNIT_ASSERT_VALUES_EQUAL(sequence.first, original.GetSeqNoGeneration());
                UNIT_ASSERT_VALUES_EQUAL(sequence.second, original.GetSeqNoRound());
                UNIT_ASSERT(record.HasLastKeyAck());
                UNIT_ASSERT_LT(record.GetRowsDelta(), 4u);
                prefixes[tablet] = record;
            }
        });
        // Seed the strongest requests before replay: delayed lower rounds may be delivered last.
        for (const auto& event : scans) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == buildId && (record.GetTabletId() == shard || record.GetTabletId() == peerShard)) {
                rememberRequest(record);
            }
        }
        scans.Stop().Unblock();
        runtime.WaitFor("both tablets acknowledged strict prefixes with their next upload held", [&] {
            return heldTablets.contains(shard) && heldTablets.contains(peerShard)
                && prefixes.contains(shard) && prefixes.contains(peerShard);
        }, TDuration::Seconds(30));
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        const THashMap<ui64, TShardIdx> shardIndices = {
            {shard, ss->MustGetShardIdx(TTabletId(shard))}, {peerShard, ss->MustGetShardIdx(TTabletId(peerShard))}};
        runtime.WaitFor("both exact generated shard checkpoints persisted", [&] {
            const auto data = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
                {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"Id", "OwnerShardIdx", "LocalShardIdx", "RowsProcessed", "LastKeyAck"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 2u);
            ui32 matched = 0;
            for (const auto& [tablet, index] : shardIndices) {
                for (size_t i = 0; i < rows.Size(); ++i) {
                    if (static_cast<ui64>(rows[i]["Id"]) == buildId
                        && static_cast<ui64>(rows[i]["OwnerShardIdx"]) == ui64(index.GetOwnerId())
                        && static_cast<ui64>(rows[i]["LocalShardIdx"]) == ui64(index.GetLocalId())) {
                        if (rows[i]["RowsProcessed"].IsNull() || rows[i]["LastKeyAck"].IsNull()) {
                            return false;
                        }
                        if (static_cast<ui64>(rows[i]["RowsProcessed"]) != prefixes.at(tablet).GetRowsDelta()
                            || TString(rows[i]["LastKeyAck"]) != prefixes.at(tablet).GetLastKeyAck()) {
                            return false;
                        }
                        ++matched;
                    }
                }
            }
            return matched == 2;
        }, TDuration::Seconds(30));
        recovering = true;
        RebootTablet(runtime, RestartDataShard ? shard : TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("recovered generated requests use each persisted exclusive checkpoint", [&] {
            return recoveredTablets.contains(shard) && (RestartDataShard || recoveredTablets.contains(peerShard));
        }, TDuration::Seconds(30));
        pendingUploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        CheckGeneratedBuildMetadata(runtime, buildId, "a + 1", "a", true);
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(after, "g", "a + 1", true, {"a"});
        UNIT_ASSERT(!FindColumn(after, "g")->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "g")->GetBuildIndexId(), 0u);
        for (ui32 partitionNo = 0; partitionNo < 2; ++partitionNo) {
            const auto& partition = describe.GetPathDescription().GetTablePartitions(partitionNo);
            const auto data = ReadTable(runtime, partition.GetDatashardId(), "Table", {"key"}, {"key", "a", "g", "neighbor"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 4u, data.DebugString());
            for (size_t i = 0; i < rows.Size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), partitionNo * 100 + i + 1);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["a"]), 41);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 42);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), static_cast<ui32>(rows[i]["neighbor"]));
            }
        }
        const auto accounting = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"RowsProcessed", "BytesProcessed", "ReadBytesProcessed"});
        const auto counters = NClient::TValue::Create(accounting)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(counters.Size(), 2u);
        for (size_t i = 0; i < counters.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["RowsProcessed"]), 4u);
            const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
                + TSerializedCellVec::SerializedSize({TCell::Make<i32>(41)});
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["BytesProcessed"]), 4 * rowBytes);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["ReadBytesProcessed"]), 4 * rowBytes);
        }
    }

    Y_UNIT_TEST_TWIN(RejectedGeneratedApplyReleasesScan, RejectCancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> applies(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cancels(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> unlocks(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        const auto shardId = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        LocalMiniKQL(runtime, shardId, R"((
            (let key '('('key (Uint32 '1))))
            (let row '('('a (Int32 '41))))
            (return (AsList (UpdateRow '__user__Table key row)))
        ))");
        ui32 done = 0;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == buildId && record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::DONE) {
                ++done;
            }
        });
        const auto scanCount = [&] {
            const auto result = LocalMiniKQL(runtime, shardId, R"((
                (let range '(
                    '('BuildId (Null) (Void))
                    '('SeqNoGeneration (Null) (Void))
                    '('SeqNoRound (Null) (Void))
                ))
                (return (AsList (SetResult 'Result (SelectRange 'IndexBuildScans range '('BuildId) '()))))
            ))");
            return NClient::TValue::Create(result)[0]["List"].Size();
        };
        const auto scanPresent = [&] {
            auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, shardId)));
            UNIT_ASSERT(shard);
            return shard->GetScanManager().Has(buildId);
        };
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated Apply", [&] { return !applies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_C(done > 0, "Apply must follow the final shard DONE");
        UNIT_ASSERT(scanPresent());
        UNIT_ASSERT_VALUES_EQUAL(scanCount(), 1u);
        const auto applyTxId = applies.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = applies.front()->Sender;
        auto rejected = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusInvalidParameter, applyTxId, TTestTxConfig::SchemeShard, "rejected generated Apply");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, rejected.Release()));
        applies.clear();
        applies.Stop();
        runtime.WaitFor("generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_UNEQUAL(cancels.front()->Get()->Record.GetTxId(), applyTxId);
        if (RejectCancel) {
            const auto cancelTxId = cancels.front()->Get()->Record.GetTxId();
            auto failedCancel = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
                NKikimrScheme::StatusResourceExhausted, cancelTxId, TTestTxConfig::SchemeShard, "first Cancel rejected");
            runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, failedCancel.Release()));
            cancels.clear();
            runtime.WaitFor("retried generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_UNEQUAL(cancels.front()->Get()->Record.GetTxId(), cancelTxId);
            const auto retryTxId = cancels.front()->Get()->Record.GetTxId();
            cancels.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            runtime.WaitFor("generated Cancel after restart", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(cancels.front()->Get()->Record.GetTxId(), retryTxId);
        }
        cancels.Stop().Unblock();
        runtime.WaitFor("generated cleanup before unlock", [&] { return !unlocks.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!scanPresent());
        UNIT_ASSERT_VALUES_EQUAL(scanCount(), 0u);
        unlocks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetIssues().size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().GetIssues(0).message(), "rejected generated Apply");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        UNIT_ASSERT(!scanPresent());
        UNIT_ASSERT_VALUES_EQUAL(scanCount(), 0u);

        // Reconnecting the SchemeShard pipe resends any pending in-memory final response.
        done = 0;
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(done, 0u);
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, ++txId));
        env.TestWaitNotification(runtime, txId);
        const auto next = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL(next.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(scanCount(), 0u);
        RebootTablet(runtime, shardId, sender);
        UNIT_ASSERT_VALUES_EQUAL(scanCount(), 0u); // Local query is also a DataShard startup barrier.
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(done, 0u);
    }

    Y_UNIT_TEST_TWIN(ActiveGeneratedFinalizeSurvivesReadOnlyRetry, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime, [](const auto&) { return Cancel; });
        const auto operation = Cancel ? NKikimrSchemeOp::ESchemeOpCancelIndexBuild : NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> finalize(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == operation;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        if (Cancel) {
            runtime.WaitFor("generated scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();
        runtime.WaitFor("generated finalize", [&] { return !finalize.empty(); }, TDuration::Seconds(30));
        const auto finalizeRecord = finalize.front()->Get()->Record;
        const auto finalizeTxId = finalizeRecord.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == finalizeTxId;
        });
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == finalizeTxId;
        });
        finalize.Stop().Unblock();
        runtime.WaitFor("accepted finalize before plan", [&] { return !replies.empty() && !plans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        const auto pending = DescribePath(runtime, "/MyRoot/Table");
        if (!Cancel) {
            UNIT_ASSERT(FindColumn(pending, "g"));
            UNIT_ASSERT(FindColumn(pending, "g")->GetIsBuildInProgress());
        }
        replies.clear(); // Lose Accepted while the genuine operation is durably active and unpublished.
        plans.clear();
        SetSchemeshardReadOnlyMode(runtime, true);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            const auto op = record.GetTransaction(0).GetOperationType();
            return op == NKikimrSchemeOp::ESchemeOpDropColumnBuild ||
                (op == NKikimrSchemeOp::ESchemeOpCancelIndexBuild && record.GetTxId() != finalizeTxId);
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == finalizeTxId;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        if (Cancel) {
            runtime.WaitFor("active Cancel subscription", [&] { return !completion.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT(replies.empty());
            UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), finalizeTxId);
            // Progress observes durable acceptance; replay the same proposal to exercise a genuine late ReadOnly refusal.
            const auto actor = completion.front()->Sender;
            auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(finalizeTxId, TTestTxConfig::SchemeShard);
            replay->Record.CopyFrom(finalizeRecord);
            runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        }
        runtime.WaitFor("read-only finalize refusal", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
        replies.Stop().Unblock();
        runtime.WaitFor("active finalize resolution", [&] { return !completion.empty() || !cleanup.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_C(cleanup.empty(), "Active generated finalize lost its transaction identity after a read-only retry");
        UNIT_ASSERT(!completion.empty());
        UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), finalizeTxId);
        SetSchemeshardReadOnlyMode(runtime, false);
        completion.Stop().Unblock();
        plans.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("resumed original finalize", [&] { return !plans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(plans.front()->Get()->Record.GetTransaction().GetTxId(), finalizeTxId);
        plans.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(cleanup.empty());
        cleanup.Stop();
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g") != nullptr, !Cancel);
    }

    Y_UNIT_TEST(CommittedGeneratedApplySurvivesRejectedReproposal) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto isApply = [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpApplyIndexBuild;
        };
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> applies(runtime, isApply);
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated Apply", [&] { return !applies.empty(); }, TDuration::Seconds(30));
        const auto applyTxId = applies.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == applyTxId;
        });
        applies.Stop().Unblock();
        runtime.WaitFor("accepted generated Apply", [&] { return !accepted.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(accepted.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        env.TestWaitNotification(runtime, applyTxId);
        const auto published = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(published, "g"));
        UNIT_ASSERT(!FindColumn(published, "g")->GetIsBuildInProgress());
        accepted.clear(); // Lose the real Accepted reply while retaining the committed schema transaction.
        accepted.Stop();

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> reproposals(runtime, isApply);
        bool unlocking = false;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [&](const auto& event) {
            const auto operation = event->Get()->Record.GetTransaction(0).GetOperationType();
            unlocking |= operation == NKikimrSchemeOp::ESchemeOpDropLock;
            return operation == NKikimrSchemeOp::ESchemeOpDropColumnBuild ||
                operation == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("generated Apply reproposal", [&] { return !reproposals.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(reproposals.front()->Get()->Record.GetTxId(), applyTxId);
        const auto schemeShardActor = reproposals.front()->Sender;
        auto rejected = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusInvalidParameter, applyTxId, TTestTxConfig::SchemeShard, "rejected committed Apply reproposal");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, rejected.Release()));
        reproposals.clear();
        reproposals.Stop();
        runtime.WaitFor("committed generated Apply resolution", [&] { return unlocking || !cleanup.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_C(cleanup.empty(), "Committed generated Apply started destructive cleanup after a rejected reproposal");
        cleanup.Stop();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST(ActiveGeneratedBackfillPreservesOrdinaryCommittedWrites) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true)
            .RunFakeConfigDispatcher(true).SetupKqpProxy(true));
        const auto mediator = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().TenantName = "/MyRoot";
        const auto sender = runtime.AllocateEdgeActor();
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            Columns { Name: "marker" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto execute = [&](const TString& sql) {
            auto request = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
            auto* query = request->Record.MutableRequest();
            query->SetDatabase("/MyRoot");
            query->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
            query->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
            query->SetQuery(sql);
            query->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
            query->MutableTxControl()->set_commit_tx(true);
            runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release()));
            const auto response = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
        };
        execute("UPSERT INTO `/MyRoot/Table` (key, a, marker) VALUES "
            "(1u,41,7),(2u,51,7),(3u,61,7),(4u,71,7),(5u,81,7),(6u,91,7),(10u,NULL,7);");
        size_t submissions = 0;
        const auto reserved = GeneratedCounter(runtime, "ReservedBytes");
        auto submitted = runtime.AddObserver<NResourceBroker::TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            const auto& task = event->Get()->Task;
            if (task.Type == "build_index" && task.TabletId == shard) {
                ++submissions;
            }
        });
        const auto buildId = ++txId;
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.HasFillIfUnset() && record.GetFillIfUnset().GetBuildIndexId() == buildId;
        });
        auto buildRequest = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        buildRequest->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(7);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(buildRequest));
        runtime.WaitFor("evaluated conditional backfill", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
        UNIT_ASSERT_GT(reserved->Val(), 0);
        const auto pending = uploads.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(pending.RowsSize(), 7);
        THashMap<ui32, i32> evaluated;
        for (const auto& row : pending.GetRows()) {
            const TSerializedCellVec key(row.GetKeyColumns());
            const TSerializedCellVec value(row.GetValueColumns());
            UNIT_ASSERT_VALUES_EQUAL(key.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(value.GetCells().size(), 1u);
            if (key.GetCells()[0].AsValue<ui32>() == 10) {
                UNIT_ASSERT(value.GetCells()[0].IsNull());
                continue;
            }
            UNIT_ASSERT(!value.GetCells()[0].IsNull());
            evaluated.emplace(key.GetCells()[0].AsValue<ui32>(), value.GetCells()[0].AsValue<i32>());
        }
        UNIT_ASSERT_VALUES_EQUAL(evaluated.size(), 6u);
        for (ui32 key = 1; key <= 6; ++key) {
            UNIT_ASSERT_VALUES_EQUAL(evaluated.at(key), i32(key * 10 + 32));
        }
        const auto check = [&] {
            const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g", "marker"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 7u, data.DebugString());
            THashSet<ui32> keys;
            for (size_t i = 0; i < rows.Size(); ++i) {
                const ui32 key = static_cast<ui32>(rows[i]["key"]);
                UNIT_ASSERT(keys.insert(key).second);
                UNIT_ASSERT(key == 1 || key == 2 || key == 4 || key == 5 || key == 6 || key == 7 || key == 10);
                const i32 expected = key == 1 ? 99 : key == 4 ? 170 : key == 7 ? 110 : i32(key * 10 + 31);
                if (key == 2 || key == 10) {
                    UNIT_ASSERT_C(rows[i]["a"].IsNull() && rows[i]["g"].IsNull(), data.DebugString());
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(rows[i]["a"].GetDataType(), NScheme::NTypeIds::Int32, data.DebugString());
                    UNIT_ASSERT_VALUES_EQUAL_C(static_cast<i32>(rows[i]["a"]), expected, data.DebugString());
                    UNIT_ASSERT_VALUES_EQUAL_C(rows[i]["g"].GetDataType(), NScheme::NTypeIds::Int32, data.DebugString());
                    UNIT_ASSERT_VALUES_EQUAL_C(static_cast<i32>(rows[i]["g"]), expected + 1, data.DebugString());
                }
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["marker"]), key == 6 ? 8 : 7);
            }
        };
        execute("UPDATE `/MyRoot/Table` SET a = 99 WHERE key = 1u;");
        const auto committed = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g"});
        const auto committedRows = NClient::TValue::Create(committed)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(committedRows.Size(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(committedRows[0]["key"]), 1u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(committedRows[0]["a"]), 99);
        UNIT_ASSERT_VALUES_EQUAL_C(committedRows[0]["g"].GetDataType(), NScheme::NTypeIds::Int32, committed.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(static_cast<i32>(committedRows[0]["g"]), 100, committed.DebugString());
        execute("UPDATE `/MyRoot/Table` SET a = NULL WHERE key = 2u;");
        execute("DELETE FROM `/MyRoot/Table` WHERE key IN (3u,4u);");
        execute("UPSERT INTO `/MyRoot/Table` (key,a,marker) VALUES (4u,170,7),(7u,110,7);");
        execute("UPDATE `/MyRoot/Table` SET marker = 8 WHERE key = 6u;");
        const auto beforeRelease = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g"});
        const auto beforeRows = NClient::TValue::Create(beforeRelease)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(beforeRows.Size(), 7u);
        THashSet<ui32> beforeKeys;
        for (size_t i = 0; i < beforeRows.Size(); ++i) {
            const ui32 key = static_cast<ui32>(beforeRows[i]["key"]);
            UNIT_ASSERT(beforeKeys.insert(key).second);
            if (key == 2 || key == 10) {
                UNIT_ASSERT(beforeRows[i]["a"].IsNull());
                UNIT_ASSERT(beforeRows[i]["g"].IsNull());
            } else if (key == 5) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(beforeRows[i]["a"]), 81);
                UNIT_ASSERT(beforeRows[i]["g"].IsNull());
            }
        }
        UNIT_ASSERT(beforeKeys.contains(2) && beforeKeys.contains(5));
        THashSet<TActorId> uploaders{uploads.front()->Sender};
        TBlockEvents<TEvDataShard::TEvUploadRowsResponse> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTabletID() == shard && uploaders.contains(event->GetRecipientRewrite());
        });
        uploads.Unblock(1);
        runtime.WaitFor("successful conditional upload reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        check();
        // A lost successful reply kills the uploader and makes the scan recreate its bounded upload attempt.
        const auto oldUploader = replies.front()->GetRecipientRewrite();
        runtime.Send(new IEventHandle(oldUploader, sender, new TEvPipeCache::TEvDeliveryProblem(shard, false)));
        runtime.WaitFor("same-build retry after lost reply", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
        UNIT_ASSERT_GT(reserved->Val(), 0);
        auto repeated = uploads.front()->Get()->Record;
        auto original = pending;
        repeated.ClearCancelDeadlineMs();
        original.ClearCancelDeadlineMs();
        UNIT_ASSERT_VALUES_EQUAL(repeated.SerializeAsString(), original.SerializeAsString());
        uploaders.insert(uploads.front()->Sender);
        const auto active = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(active, "g")->GetIsBuildInProgress());
        // Deliver the old success while the replacement attempt is still blocked.
        replies.Unblock(1);
        uploads.Stop().Unblock();
        runtime.WaitFor("same-build retry reply", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        check();
        replies.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        check();
        runtime.WaitFor("retry final owner released", [&] { return reserved->Val() == 0; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
        const TAlignedPagePoolCounters worker(runtime.GetAppData().Counters, "generated_column_backfill");
        UNIT_ASSERT_VALUES_EQUAL(worker.TotalBytesAllocatedCntr->Val(), 0u);
        CheckGeneratedBrokerUsage(runtime, {shard}, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "UploadBufferBytes")->Val(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "QueuedResultBytes")->Val(), 0u);

        // Compare the internal backfill boundary with the real SQL writer on equal typed inputs after publication.
        execute("UPSERT INTO `/MyRoot/Table` (key,a,marker) VALUES (8u,81,7),(9u,NULL,7);");
        execute("UPDATE `/MyRoot/Table` SET a = 81 WHERE key = 6u;");
        execute("UPDATE `/MyRoot/Table` SET a = NULL WHERE key = 7u;");
        const auto parity = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g"});
        const auto parityRows = NClient::TValue::Create(parity)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(parityRows.Size(), 9u);
        ui32 equalValues = 0;
        ui32 equalNulls = 0;
        for (size_t i = 0; i < parityRows.Size(); ++i) {
            const ui32 key = static_cast<ui32>(parityRows[i]["key"]);
            if (key == 5 || key == 6 || key == 8) {
                UNIT_ASSERT_VALUES_EQUAL_C(parityRows[i]["a"].GetDataType(), NScheme::NTypeIds::Int32, parity.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(parityRows[i]["g"].GetDataType(), NScheme::NTypeIds::Int32, parity.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(parityRows[i]["a"]), 81);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(parityRows[i]["g"]), 82);
                ++equalValues;
            } else if (key == 2 || key == 7 || key == 9 || key == 10) {
                UNIT_ASSERT_C(parityRows[i]["a"].IsNull() && parityRows[i]["g"].IsNull(), parity.DebugString());
                ++equalNulls;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(equalValues, 3u);
        UNIT_ASSERT_VALUES_EQUAL(equalNulls, 4u);
    }

    Y_UNIT_TEST(PublishedGeneratedColumnSurvivesUnlockAdmissionFailure) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true).RunFakeConfigDispatcher(true).SetupKqpProxy(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().TenantName = "/MyRoot";
        auto* limit = runtime.GetAppData().SchemeShardConfig.AddInFlightCounterConfig();
        limit->SetType(COUNTER_IN_FLIGHT_OPS_TxDropLock);
        limit->SetInFlightLimit(1);
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        ui64 txId = 100;
        for (const TString name : {"Table", "Other"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << "Name: \"" << name << R"("
                Columns { Name: "key" Type: "Uint32" }
                Columns { Name: "a" Type: "Int32" }
                KeyColumnNames: ["key"]
            )");
            env.TestWaitNotification(runtime, txId);
        }
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (let row '('('a (Int32 '41))))
            (return (AsList (UpdateRow '__user__Table key row)))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);
        TestCreateCdcStream(runtime, ++txId, "/MyRoot", R"(
            TableName: "Table"
            StreamDescription {
                Name: "Stream"
                Mode: ECdcStreamModeNewAndOldImages
                Format: ECdcStreamFormatJson
                SchemaChanges: true
            }
        )");
        env.TestWaitNotification(runtime, txId);
        THashSet<ui64> publishedRecords;
        ui32 publishedColumnId = 0;
        auto records = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvRecords>([&](auto& event) {
            for (const auto& record : event->Get()->Records) {
                const auto* change = dynamic_cast<const NDataShard::TChangeRecord*>(record.Get());
                if (!change || change->GetKind() != NDataShard::TChangeRecord::EKind::CdcSchemaChange) {
                    continue;
                }
                NKikimrSchemeOp::TTableDescription schema;
                change->GetSchema()->GetSchema(schema);
                for (const auto& column : schema.GetColumns()) {
                    if (column.GetName() == "g" && !column.GetIsBuildInProgress()) {
                        UNIT_ASSERT_VALUES_EQUAL(column.GetTypeId(), NScheme::NTypeIds::Int32);
                        if (publishedColumnId) {
                            UNIT_ASSERT_VALUES_EQUAL(column.GetId(), publishedColumnId);
                        }
                        publishedColumnId = column.GetId();
                        publishedRecords.insert(change->GetOrder());
                    }
                }
            }
        });
        TestLock(runtime, ++txId, "/MyRoot", "Other");
        const auto lockId = txId;
        env.TestWaitNotification(runtime, lockId);
        const auto otherUnlockId = ++txId;
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == otherUnlockId;
        });
        TestUnlock(runtime, otherUnlockId, lockId, "/MyRoot", "Other");
        runtime.WaitFor("unrelated unlock occupying admission slot", [&] { return !plans.empty(); });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> unlocks(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("published build awaiting unlock", [&] { return !unlocks.empty(); });
        const auto published = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(published, "g"));
        UNIT_ASSERT(!FindColumn(published, "g")->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(FindColumn(published, "g")->GetTypeId(), NScheme::NTypeIds::Int32);
        CheckGeneratedColumn(published, "g", "a + 1", true, {"a"});
        const auto checkValue = [&](i32 expected) {
            const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
            const auto rows = NClient::TValue::Create(data)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(rows.Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["key"]), 1u);
            UNIT_ASSERT_VALUES_EQUAL(rows[0]["g"].GetDataType(), NScheme::NTypeIds::Int32);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[0]["g"]), expected);
        };
        checkValue(42);
        auto request = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
        auto* query = request->Record.MutableRequest();
        query->SetDatabase("/MyRoot");
        query->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        query->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        query->SetQuery("UPDATE `/MyRoot/Table` SET a = 50 WHERE key = 1u;");
        query->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        query->MutableTxControl()->set_commit_tx(true);
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release()));
        const auto response = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
            response->Get()->Record.DebugString());
        checkValue(51);
        runtime.WaitFor("published CDC schema record", [&] { return !publishedRecords.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(publishedRecords.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(publishedColumnId, FindColumn(published, "g")->GetId());
        const auto firstUnlockId = unlocks.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == firstUnlockId;
        });
        unlocks.Unblock(1);
        runtime.WaitFor("real unlock admission rejection", [&] { return !replies.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusResourceExhausted);
        const auto delayedRejection = replies.front()->Get()->Record;
        plans.Stop().Unblock();
        env.TestWaitNotification(runtime, otherUnlockId);
        replies.Unblock(1);
        runtime.WaitFor("published unlock retry or destructive cleanup", [&] { return !unlocks.empty() || !cleanup.empty(); });
        UNIT_ASSERT_C(cleanup.empty(), "Published generated column entered destructive rollback after real unlock admission rejection");
        UNIT_ASSERT_VALUES_UNEQUAL(unlocks.front()->Get()->Record.GetTxId(), firstUnlockId);
        const auto retryId = unlocks.front()->Get()->Record.GetTxId();
        unlocks.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("unlock retry after restart", [&] { return !unlocks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(unlocks.front()->Get()->Record.GetTxId(), retryId);
        auto delayed = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>();
        delayed->Record = delayedRejection;
        runtime.Send(new IEventHandle(unlocks.front()->Sender, sender, delayed.Release()));
        replies.Stop().Unblock();
        unlocks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(cleanup.empty());
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        UNIT_ASSERT_VALUES_EQUAL(publishedRecords.size(), 1u);
        checkValue(51);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
        checkValue(51);
    }

    Y_UNIT_TEST(UnacceptedGeneratedUnlockCompletionRetainsIdentity) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> unlocks(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("published unlock", [&] { return !unlocks.empty(); });
        const auto unlockId = unlocks.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = unlocks.front()->Sender;
        unlocks.clear(); // The operation has not been accepted and its path lock remains.
        auto ambiguous = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusAlreadyExists, unlockId, TTestTxConfig::SchemeShard, "ambiguous unlock reply");
        runtime.Send(new IEventHandle(schemeShardActor, sender, ambiguous.Release()));
        // SchemeShard reports completion for an unknown tx too. This must resolve the
        // same identity, since neither the ambiguous reply nor completion proves release.
        runtime.WaitFor("same unlock after completion without release", [&] { return !unlocks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(unlocks.front()->Get()->Record.GetTxId(), unlockId);
        const auto pending = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_UNEQUAL(pending.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        unlocks.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(DeclinedGeneratedInitiateDropsHiddenColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiates(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnBuild;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("hidden column before Initiate", [&] { return !initiates.empty(); });
        const auto hidden = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(hidden, "g"));
        UNIT_ASSERT(FindColumn(hidden, "g")->GetIsBuildInProgress());
        const auto initiateId = initiates.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = initiates.front()->Sender;
        auto declined = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusInvalidParameter, initiateId, TTestTxConfig::SchemeShard, "declined Initiate after ALTER");
        initiates.clear();
        initiates.Stop();
        runtime.Send(new IEventHandle(schemeShardActor, sender, declined.Release()));
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_TWIN(PublishedGeneratedUnlockRechecksOwnerAfterRestart, Replacement) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> unlocks(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock &&
                event->Get()->Record.GetTxId() > 1000;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("published unlock", [&] { return !unlocks.empty(); });
        const auto lockId = unlocks.front()->Get()->Record.GetTransaction(0).GetLockGuard().GetOwnerTxId();
        const auto unlockId = unlocks.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = unlocks.front()->Sender;
        TBlockEvents<TEvTxAllocatorClient::TEvAllocateResult> allocations(runtime, [&](const auto& event) {
            return event->Cookie == buildId;
        });
        auto declined = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusInvalidParameter, unlockId, TTestTxConfig::SchemeShard, "declined unlock before allocation");
        unlocks.clear();
        runtime.Send(new IEventHandle(schemeShardActor, sender, declined.Release()));
        runtime.WaitFor("fresh unlock id allocation", [&] { return !allocations.empty(); });
        TestUnlock(runtime, ++txId, lockId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        if (Replacement) {
            TestLock(runtime, ++txId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, txId);
        }
        const auto replacementLockId = txId;
        if (Replacement) {
            allocations.clear();
            RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        } else {
            allocations.Stop().Unblock();
        }
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_C(unlocks.empty(), "Recovery proposed an unlock without the build's lock");
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto published = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(published, "g"));
        UNIT_ASSERT(!FindColumn(published, "g")->GetIsBuildInProgress());
        if (Replacement) {
            TestUnlock(runtime, ++txId, replacementLockId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, txId);
        }
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_TWIN(ActiveGeneratedUnlockSurvivesRestart, AcceptedReply) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> unlocks(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("published unlock", [&] { return !unlocks.empty(); });
        const auto unlockId = unlocks.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == unlockId;
        });
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == unlockId;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == unlockId;
        });
        unlocks.Unblock(1);
        runtime.WaitFor("active unlock before plan", [&] { return !replies.empty() && !plans.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        if (AcceptedReply) {
            replies.Unblock(1);
            runtime.WaitFor("accepted unlock subscription", [&] { return !completion.empty(); });
        }
        replies.clear();
        completion.clear();
        plans.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("active unlock recovery subscription", [&] { return !completion.empty() || !unlocks.empty(); });
        UNIT_ASSERT_C(unlocks.empty(), "Active unlock lost its accepted identity after releasing the lock entry");
        const auto pending = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_UNEQUAL(pending.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        runtime.WaitFor("restored original unlock plan", [&] { return !plans.empty(); });
        plans.Stop().Unblock();
        completion.Stop().Unblock();
        replies.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(unlocks.empty());
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(RejectedGeneratedCancelRemainsCancelled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cancels(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        scans.Stop().Unblock();
        runtime.WaitFor("generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        const auto cancelTxId = cancels.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = cancels.front()->Sender;
        auto rejected = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusResourceExhausted, cancelTxId, TTestTxConfig::SchemeShard, "first Cancel rejected");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, rejected.Release()));
        cancels.clear();
        runtime.WaitFor("retried generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_UNEQUAL(cancels.front()->Get()->Record.GetTxId(), cancelTxId);
        cancels.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("generated Cancel after restart", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        cancels.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetIssues().size(), 0);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST(GeneratedCancelPermanentRefusalRecovers) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cancels(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        scans.Stop().Unblock();
        runtime.WaitFor("generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        const auto cancelTxId = cancels.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = cancels.front()->Sender;
        auto rejected = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusAccessDenied, cancelTxId, TTestTxConfig::SchemeShard, "first Cancel rejected");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, rejected.Release()));
        cancels.clear();
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT(cancels.empty());
        const auto blocked = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(blocked.DebugString().Contains("first Cancel rejected"));
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("retried generated Cancel", [&] { return !cancels.empty(); }, TDuration::Seconds(90));
        UNIT_ASSERT_VALUES_UNEQUAL(cancels.front()->Get()->Record.GetTxId(), cancelTxId);
        cancels.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("generated Cancel after restart", [&] { return !cancels.empty(); }, TDuration::Seconds(30));
        cancels.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(build.DebugString().Contains("first Cancel rejected"));
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedColumnRollsBack, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto buildId = ++txId;
        const TString expr = "CAST(key AS Int32)";
        TString program;
        if (Cancel) {
            program = MakeStoredGeneratedTestProgram(runtime, "key", NUdf::EDataSlot::Uint32, {});
        } else {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment env(alloc);
            NMiniKQL::TProgramBuilder builder(env, *runtime.GetAppData().FunctionRegistry);
            // Valid MiniKQL serialization without the row program envelope.
            program = NMiniKQL::SerializeRuntimeNode(builder.NewDataLiteral<i32>(0), env);
        }
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild;
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedBuildRequest(buildId, expr, "key", std::move(program)));
        if (Cancel) {
            runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();

        runtime.WaitFor("generated column cleanup", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        const auto dropTxId = drops.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = drops.front()->Sender;
        auto exhausted = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusResourceExhausted, dropTxId, TTestTxConfig::SchemeShard);
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, exhausted.Release()));
        drops.clear();

        runtime.WaitFor("retried generated column cleanup", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_UNEQUAL(drops.front()->Get()->Record.GetTxId(), dropTxId);
        const auto pending = DescribePath(runtime, "/MyRoot/Table");
        const auto* pendingColumn = FindColumn(pending, "g");
        UNIT_ASSERT(pendingColumn && pendingColumn->GetIsBuildInProgress());
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        drops.Stop().Unblock();

        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        CheckGeneratedBuildMetadata(runtime, buildId, expr, "key", true);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        CheckGeneratedBuildMetadata(runtime, buildId, expr, "key", true);
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(after, "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedRollbackUnlockPermanentRefusalRecovers, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto buildId = ++txId;
        const TString expr = "CAST(key AS Int32)";
        TString program;
        if (Cancel) {
            program = MakeStoredGeneratedTestProgram(runtime, "key", NUdf::EDataSlot::Uint32, {});
        } else {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment env(alloc);
            NMiniKQL::TProgramBuilder builder(env, *runtime.GetAppData().FunctionRegistry);
            // Valid MiniKQL serialization without the row program envelope.
            program = NMiniKQL::SerializeRuntimeNode(builder.NewDataLiteral<i32>(0), env);
        }
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropLock;
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedBuildRequest(buildId, expr, "key", std::move(program)));
        if (Cancel) {
            runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();

        runtime.WaitFor("generated column cleanup", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        const auto dropTxId = drops.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = drops.front()->Sender;
        auto exhausted = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusAccessDenied, dropTxId, TTestTxConfig::SchemeShard, "rollback unlock denied");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, exhausted.Release()));
        drops.clear();

        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT(drops.empty());
        const auto blocked = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(blocked.DebugString().Contains("rollback unlock denied"));
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("rollback unlock recovery probe", [&] { return !drops.empty(); }, TDuration::Seconds(90));
        UNIT_ASSERT_VALUES_UNEQUAL(drops.front()->Get()->Record.GetTxId(), dropTxId);
        UNIT_ASSERT_VALUES_EQUAL(drops.size(), 1u);
        drops.Stop().Unblock();

        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(after, "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(GeneratedCleanupWaitsForLongCopy) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild;
        });
        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        runtime.WaitFor("cleanup proposal", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        const auto copyId = ++txId;
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> copyPlans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == copyId;
        });
        AsyncCreateTable(runtime, copyId, "/MyRoot", R"(
            Name: "Copy" CopyFromTable: "/MyRoot/Table" IsBackup: true
        )");
        TestModificationResult(runtime, copyId, NKikimrScheme::StatusAccepted);
        runtime.WaitFor("copy planning", [&] { return !copyPlans.empty(); }, TDuration::Seconds(30));
        const auto firstId = drops.front()->Get()->Record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == firstId;
        });
        TBlockEvents<TEvTxAllocatorClient::TEvAllocate> allocations(runtime, [&](const auto& event) {
            return event->Cookie == buildId;
        });
        drops.Stop().Unblock();
        runtime.WaitFor("copy conflicts with cleanup", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(refusal.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusMultipleModifications);
        refusal.Stop().Unblock();
        runtime.SimulateSleep(TDuration::Seconds(40));
        UNIT_ASSERT_C(allocations.empty(), "Copy dependency must not consume retry transaction ids");
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_C(allocations.empty(), "Copy dependency must be reconstructed after restart");
        copyPlans.Stop().Unblock();
        runtime.WaitFor("cleanup resumes after copy", [&] { return !allocations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(allocations.size(), 1u);
        allocations.Stop().Unblock();
        scans.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_TWIN(GeneratedCleanupRetriesTransientRefusals, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto buildId = ++txId;
        const TString expr = "CAST(key AS Int32)";
        TString program;
        if (Cancel) {
            program = MakeStoredGeneratedTestProgram(runtime, "key", NUdf::EDataSlot::Uint32, {});
        } else {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment env(alloc);
            NMiniKQL::TProgramBuilder builder(env, *runtime.GetAppData().FunctionRegistry);
            // Valid MiniKQL serialization without the row program envelope.
            program = NMiniKQL::SerializeRuntimeNode(builder.NewDataLiteral<i32>(0), env);
        }
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild;
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedBuildRequest(buildId, expr, "key", std::move(program)));
        if (Cancel) {
            runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();

        runtime.WaitFor("generated column cleanup", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        ui64 obsoleteId = 0;
        for (ui32 attempt = 0; attempt != 3; ++attempt) {
            UNIT_ASSERT_VALUES_EQUAL(drops.size(), 1u);
            obsoleteId = drops.front()->Get()->Record.GetTxId();
            const auto actor = drops.front()->Sender;
            const auto status = attempt == 1 ? NKikimrScheme::StatusNotAvailable : NKikimrScheme::StatusResourceExhausted;
            runtime.Send(new IEventHandle(actor, actor,
                new TEvSchemeShard::TEvModifySchemeTransactionResult(status, obsoleteId, TTestTxConfig::SchemeShard)));
            drops.clear();
            runtime.SimulateSleep(TDuration::MilliSeconds(500));
            UNIT_ASSERT_C(drops.empty(), "Retry must wait for backoff");
            if (attempt == 2) {
                RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
            }
            runtime.WaitFor("cleanup retry", [&] { return !drops.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_UNEQUAL(drops.front()->Get()->Record.GetTxId(), obsoleteId);
        }
        const auto currentId = drops.front()->Get()->Record.GetTxId();
        const auto currentActor = drops.front()->Sender;
        runtime.Send(new IEventHandle(currentActor, currentActor,
            new TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusAccessDenied, obsoleteId, TTestTxConfig::SchemeShard, "obsolete refusal")));
        const auto pending = DescribePath(runtime, "/MyRoot/Table");
        const auto* pendingColumn = FindColumn(pending, "g");
        UNIT_ASSERT(pendingColumn && pendingColumn->GetIsBuildInProgress());
        drops.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("allocated cleanup identity survives restart", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(drops.front()->Get()->Record.GetTxId(), currentId);
        const auto restartedActor = drops.front()->Sender;
        drops.Stop().Unblock();

        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(after, "g"));
        runtime.Send(new IEventHandle(restartedActor, restartedActor,
            new TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusAccessDenied, currentId, TTestTxConfig::SchemeShard, "late terminal refusal")));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
        const auto finished = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(!finished.DebugString().Contains("obsolete refusal"));
        UNIT_ASSERT(!finished.DebugString().Contains("late terminal refusal"));
    }

    Y_UNIT_TEST_TWIN(GeneratedCleanupPermanentRefusalIsObservable, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto buildId = ++txId;
        const TString expr = "CAST(key AS Int32)";
        TString program;
        if (Cancel) {
            program = MakeStoredGeneratedTestProgram(runtime, "key", NUdf::EDataSlot::Uint32, {});
        } else {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment env(alloc);
            NMiniKQL::TProgramBuilder builder(env, *runtime.GetAppData().FunctionRegistry);
            // Valid MiniKQL serialization without the row program envelope.
            program = NMiniKQL::SerializeRuntimeNode(builder.NewDataLiteral<i32>(0), env);
        }
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild;
        });
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedBuildRequest(buildId, expr, "key", std::move(program)));
        if (Cancel) {
            runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();

        runtime.WaitFor("generated column cleanup", [&] { return !drops.empty(); }, TDuration::Seconds(30));
        const auto dropTxId = drops.front()->Get()->Record.GetTxId();
        const auto schemeShardActor = drops.front()->Sender;
        auto exhausted = MakeHolder<TEvSchemeShard::TEvModifySchemeTransactionResult>(
            NKikimrScheme::StatusAccessDenied, dropTxId, TTestTxConfig::SchemeShard, "cleanup denied by policy");
        runtime.Send(new IEventHandle(schemeShardActor, schemeShardActor, exhausted.Release()));
        drops.clear();

        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(drops.empty(), "Permanent cleanup refusal must use a slow recovery probe");
        const auto refused = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_C(refused.DebugString().Contains("cleanup denied by policy"), refused.DebugString());
        runtime.WaitFor("cleanup recovery probe", [&] { return !drops.empty(); }, TDuration::Seconds(90));
        UNIT_ASSERT_VALUES_UNEQUAL(drops.front()->Get()->Record.GetTxId(), dropTxId);
        UNIT_ASSERT_VALUES_EQUAL(drops.size(), 1u);
        const auto retryId = drops.front()->Get()->Record.GetTxId();
        const auto retryActor = drops.front()->Sender;
        runtime.Send(new IEventHandle(retryActor, retryActor,
            new TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusAccessDenied, retryId, TTestTxConfig::SchemeShard, "cleanup denied by policy")));
        drops.clear();
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT(drops.empty());
        const auto repeated = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(repeated.GetIndexBuild().GetIssues(0).message(), refused.GetIndexBuild().GetIssues(0).message());
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("permanent cleanup recovery after restart", [&] { return !drops.empty(); }, TDuration::Seconds(90));
        UNIT_ASSERT_VALUES_EQUAL(drops.size(), 1u);
        const auto pending = DescribePath(runtime, "/MyRoot/Table");
        const auto* pendingColumn = FindColumn(pending, "g");
        UNIT_ASSERT(pendingColumn && pendingColumn->GetIsBuildInProgress());
        drops.Stop().Unblock();

        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(after, "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "after" Type: "Int32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(CreateTableWithStoredGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "sum",
            /* expr */ "a + b",
            /* stored */ true,
            /* dependencies */ { "a", "b" });

        // Non-generated columns keep no generated descriptor
        const auto* keyColumn = FindColumn(describe, "key");
        UNIT_ASSERT(keyColumn && !keyColumn->HasDefaultFromExpression());
    }

    Y_UNIT_TEST(CreateTableWithVirtualGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "first" Type: "Utf8"   }
              Columns { Name: "last"  Type: "Utf8"   }
              Columns {
                  Name: "full"
                  Type: "Utf8"
                  DefaultFromExpression {
                      ExprText: "first || \" \" || last"
                      Stored: false
                      DependencyColumnNames: ["first", "last"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "full",
            /* expr */ "first || \" \" || last",
            /* stored */ false,
            /* dependencies */ { "first", "last" });
    }

    Y_UNIT_TEST_FLAG(VirtualColumnAbsentFromDataShard, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", AlterAddColumn);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "diff", "a - 1", /* expectedStored */ false, { "a" });

        const auto datashardSchema = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "key"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "a"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "sum"));
        UNIT_ASSERT_C(!FindDataShardColumn(datashardSchema, "diff"),
            "virtual generated column leaked into the datashard schema");
    }

    Y_UNIT_TEST_FLAG(DropVirtualColumnDoesNotReachDataShard, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", AlterAddColumn);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "diff" }
        )");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "diff"));
        UNIT_ASSERT(!FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "diff"));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "b" Type: "Int32" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "b"));
    }

    Y_UNIT_TEST(CreateTableWithStoredSerialDependencyRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        TestCreateIndexedTable(runtime, 100, "/MyRoot", R"pb(
            TableDescription {
                Name: "Table"
                Columns { Name: "k" Type: "Int64" }
                Columns {
                    Name: "g"
                    Type: "Int64"
                    DefaultFromExpression { ExprText: "d * 10" Stored: true DependencyColumnNames: "d" }
                }
                Columns { Name: "d" Type: "Int64" DefaultFromSequence: "_serial_column_d" }
                KeyColumnNames: ["k"]
            }
            SequenceDescription { Name: "_serial_column_d" MinValue: 1 }
        )pb", {{NKikimrScheme::StatusPreconditionFailed, "STORED generated column 'g' cannot depend on Serial column 'd'"}});
    }

    Y_UNIT_TEST(GeneratedColumnSurvivesSchemeShardRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto checkSchema = [&]() {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
            CheckGeneratedColumn(describe, "diff", "a - b", /* expectedStored */ false, { "a", "b" });
        };

        checkSchema();

        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());

        checkSchema();
    }

    Y_UNIT_TEST(DropDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "it is used by generated column 'sum'" } });

        // The table is untouched: both the dependency and the generated column remain
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(describe, "a"));
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(DropGeneratedColumnAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "sum" }
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
        UNIT_ASSERT(FindColumn(describe, "a"));
        UNIT_ASSERT(FindColumn(describe, "b"));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )");
        env.TestWaitNotification(runtime, txId);

        describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
        UNIT_ASSERT(!FindColumn(describe, "a"));
        UNIT_ASSERT(FindColumn(describe, "b"));
    }

    Y_UNIT_TEST(AlterDependencyColumnSetNotNullRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: true }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set NotNull to true on column 'a'" } });

        // Schema untouched
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && !a->GetNotNull());
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(DropNotNullOnDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32" NotNull: true }
              Columns { Name: "b"   Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of column 'a': it is used by generated column 'sum'" } });

        // Dependency stays NOT NULL, generated column intact
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && a->GetNotNull());
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(SetAndDropDefaultOnDependencyColumnAllowed) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Set a literal default on the dependency column 'a'
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns {
                  Name: "a"
                  DefaultFromLiteral {
                      type { optional_type { item { type_id: INT32 } } }
                      value { items { int32_value: 42 } }
                  }
              }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->HasDefaultFromLiteral());
            // Generated column is unaffected
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
        }

        // Drop the default again
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" EmptyDefault: NULL_VALUE }
        )");
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && !a->HasDefaultFromLiteral());
            CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
        }
    }

    Y_UNIT_TEST(RenameTableWithGeneratedColumnPreserved) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestMoveTable(runtime, ++txId, "/MyRoot/Table", "/MyRoot/TableRenamed");
        env.TestWaitNotification(runtime, txId);

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), { NLs::PathNotExist });

        auto describe = DescribePath(runtime, "/MyRoot/TableRenamed");
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    constexpr const char* TableWithTtlCandidates = R"(
        Name: "Table"
        Columns { Name: "key" Type: "Uint32" }
        Columns { Name: "created" Type: "Timestamp" }
        Columns {
            Name: "expires" Type: "Timestamp"
            DefaultFromExpression { ExprText: "created" Stored: true DependencyColumnNames: ["created"] }
        }
        Columns {
            Name: "projected" Type: "Timestamp"
            DefaultFromExpression { ExprText: "created" Stored: false DependencyColumnNames: ["created"] }
        }
        KeyColumnNames: ["key"]
    )";

    Y_UNIT_TEST_FLAG(CreateTtlOnStoredColumnOrDependency, OnGenerated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);
        const char* column = OnGenerated ? "expires" : "created";

        TestCreateTable(runtime, 100, "/MyRoot", TStringBuilder() << TableWithTtlCandidates
            << "TTLSettings { Enabled { ColumnName: \"" << column << "\" ExpireAfterSeconds: 3600 } }");
        env.TestWaitNotification(runtime, 100);
        auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto& ttl = describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled();
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetColumnName(), column);
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetExpireAfterSeconds(), 3600u);
    }

    Y_UNIT_TEST(CreateTtlOnVirtualColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        TestCreateTable(runtime, 100, "/MyRoot", TStringBuilder() << TableWithTtlCandidates << R"(
            TTLSettings { Enabled { ColumnName: "projected" ExpireAfterSeconds: 3600 } }
        )", {{NKikimrScheme::StatusSchemeError, "Cannot enable TTL on virtual generated column: 'projected'"}});
    }

    Y_UNIT_TEST(AlterFamilyOnGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"   Type: "Uint32" }
              Columns { Name: "a"     Type: "Int32"  }
              Columns { Name: "b"     Type: "Int32"  }
              Columns {
                  Name: "sum_stored"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              Columns {
                  Name: "sum_virtual"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  StorageConfig { SysLog {} Log {} }
                }
                ColumnFamilies {
                  Name: "alt"
                }
              }
        )");
        env.TestWaitNotification(runtime, txId);

        // STORED: family change to the existing "alt" family is accepted
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum_stored" FamilyName: "alt" }
        )");
        env.TestWaitNotification(runtime, txId);

        // VIRTUAL: family change is rejected
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum_virtual" FamilyName: "alt" }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set column family for virtual generated column 'sum_virtual'" } });
    }

    Y_UNIT_TEST(CreateFamilyOnGeneratedColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        const char* familyConfig = R"(
              PartitionConfig {
                ColumnFamilies {
                  Id: 0
                  StorageConfig { SysLog {} Log {} }
                }
                ColumnFamilies {
                  Name: "alt"
                }
              }
        )";

        // STORED generated column in a non-default family: accepted
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "StoredTable"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  FamilyName: "alt"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )" << familyConfig);
        env.TestWaitNotification(runtime, txId);

        {
            auto describe = DescribePath(runtime, "/MyRoot/StoredTable");
            const auto* sum = FindColumn(describe, "sum");
            UNIT_ASSERT(sum && sum->HasDefaultFromExpression() && sum->GetDefaultFromExpression().GetStored());
            UNIT_ASSERT_VALUES_UNEQUAL(sum->GetFamily(), 0u);
        }

        // VIRTUAL generated column in a non-default family: rejected
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "VirtualTable"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  FamilyName: "alt"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: false
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )" << familyConfig,
            { { NKikimrScheme::StatusSchemeError, "Cannot set column family for virtual generated column 'sum'" } });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/VirtualTable"), { NLs::PathNotExist });
    }

    Y_UNIT_TEST(AlterGeneratedColumnNotNullRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns { Name: "b"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // SET NOT NULL: caught by the general "NotNull only via the dedicated flow" guard
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum" NotNull: true }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Cannot set NotNull to true on column 'sum'" } });

        // DROP NOT NULL: caught by the generated-column guard
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "sum" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of generated column 'sum'" } });

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "sum", "a + b", /* expectedStored */ true, { "a", "b" });
    }

    Y_UNIT_TEST(AlterDependencyNotNullAllowedAfterDropGenerated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32" NotNull: true }
              Columns { Name: "b"   Type: "Int32" }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + b"
                      Stored: true
                      DependencyColumnNames: ["a", "b"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // While the generated column exists, DROP NOT NULL on the dependency is rejected
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "Can't change nullability of column 'a': it is used by generated column 'sum'" } });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "sum" }
        )");
        env.TestWaitNotification(runtime, txId);

        // After the drop, DROP NOT NULL on the former dependency succeeds
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "a" NotNull: false }
        )");
        env.TestWaitNotification(runtime, txId);
        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && !a->GetNotNull());
        }

        // SET NOT NULL (bypassing the general guard via an internal transaction) also succeeds now
        AsyncSend(runtime, TTestTxConfig::SchemeShard, InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
                  Name: "Table"
                  Columns { Name: "a" NotNull: true }
            )")));
        TestModificationResults(runtime, txId, { { NKikimrScheme::StatusAccepted } });
        env.TestWaitNotification(runtime, txId);
        {
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->GetNotNull());
        }
    }

    Y_UNIT_TEST(AlterTtlOnStoredColumnOrDependency) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", TableWithTtlCandidates);
        env.TestWaitNotification(runtime, txId);

        for (const char* column : {"created", "expires"}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", Sprintf(R"(
                Name: "Table"
                TTLSettings { Enabled { ColumnName: "%s" ExpireAfterSeconds: 3600 } }
            )", column));
            env.TestWaitNotification(runtime, txId);
            auto describe = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled().GetColumnName(), column);
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            TTLSettings { Enabled { ColumnName: "projected" ExpireAfterSeconds: 3600 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "Cannot enable TTL on virtual generated column: 'projected'"}});
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            TTLSettings { Enabled { ColumnName: "expires" ColumnUnit: UNIT_SECONDS ExpireAfterSeconds: 3600 } }
        )", {{NKikimrScheme::StatusInvalidParameter, "'DateTypeColumnModeSettings' should be specified"}});

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled().GetColumnName(), "expires");
    }

    Y_UNIT_TEST(StoredGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )",
            { { NKikimrScheme::StatusSchemeError, "STORED GENERATED columns are disabled" } });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), { NLs::PathNotExist });
    }

    Y_UNIT_TEST_FLAGS_N(VirtualGeneratedColumnFeatureFlags, bool enableVirtual, bool enableAddVirtual, bool enableStored, bool enableAddStored) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& flags = runtime.GetAppData().FeatureFlags;
        flags.SetEnableGeneratedVirtual(enableVirtual);
        flags.SetEnableAddColumnGeneratedVirtual(enableAddVirtual);
        flags.SetEnableGeneratedStored(enableStored);
        flags.SetEnableAddColumnGeneratedStored(enableAddStored);

        const TString schema = R"(
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )";
        const TString virtualColumn = R"(
            Columns {
                Name: "v"
                Type: "Uint32"
                DefaultFromExpression {
                    ExprText: "key + 1u"
                    Stored: false
                    DependencyColumnNames: ["key"]
                }
            }
        )";
        const TString create = R"(Name: "WithVirtual")" + schema + virtualColumn;
        const TString tableName = R"(Name: "Table")";
        const TString disabled = "VIRTUAL GENERATED columns are disabled";

        ui64 txId = 100;
        if (enableVirtual) {
            TestCreateTable(runtime, ++txId, "/MyRoot", create);
            env.TestWaitNotification(runtime, txId);
            CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/WithVirtual"), "v", "key + 1u", false, {"key"});
        } else {
            TestCreateTable(runtime, ++txId, "/MyRoot", create, {{NKikimrScheme::StatusSchemeError, disabled}});
            TestDescribeResult(DescribePath(runtime, "/MyRoot/WithVirtual"), {NLs::PathNotExist});
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", tableName + schema);
        env.TestWaitNotification(runtime, txId);
        const TString alter = tableName + virtualColumn;
        if (enableVirtual && enableAddVirtual) {
            TestAlterTable(runtime, ++txId, "/MyRoot", alter);
            env.TestWaitNotification(runtime, txId);
            CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "key + 1u", false, {"key"});
        } else {
            const TString error = enableVirtual ? "EnableAddColumnGeneratedVirtual" : disabled;
            TestAlterTable(runtime, ++txId, "/MyRoot", alter, {{NKikimrScheme::StatusInvalidParameter, error}});
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
        }
    }

    Y_UNIT_TEST(AlterAddVirtualColumnRequiresExistingDependencies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        const TString table = "Name: \"Table\"\n";
        TestCreateTable(runtime, ++txId, "/MyRoot", table + R"(
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TString generated = R"(
            Columns {
                Name: "v"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "d"
                    Stored: false
                    DependencyColumnNames: ["d"]
                }
            }
        )";
        const TString dependency = R"(Columns { Name: "d" Type: "Int32" })";

        for (const auto& columns : {generated + dependency, dependency + generated}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", table + columns,
                {{NKikimrScheme::StatusInvalidParameter, "references an unknown column: d"}});

            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            UNIT_ASSERT(!FindColumn(describe, "d"));
            UNIT_ASSERT(!FindColumn(describe, "v"));
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", table + dependency);
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", table + generated);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "d", false, {"d"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnWithDependencyNullabilityChangeRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        const TString table = "Name: \"Table\"\n";
        TestCreateTable(runtime, ++txId, "/MyRoot", table + R"(
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" NotNull: true }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TString generated = R"(
            Columns {
                Name: "v"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "a"
                    Stored: false
                    DependencyColumnNames: ["a"]
                }
            }
        )";
        const TString dependency = R"(Columns { Name: "a" NotNull: false })";

        for (const auto& columns : {generated + dependency, dependency + generated}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", table + columns,
                {{NKikimrScheme::StatusInvalidParameter, "dependency 'a' has a pending change"}});

            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            const auto* a = FindColumn(describe, "a");
            UNIT_ASSERT(a && a->GetNotNull());
            UNIT_ASSERT(!FindColumn(describe, "v"));
        }

        TestAlterTable(runtime, ++txId, "/MyRoot", table + dependency);
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", table + generated);
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* a = FindColumn(describe, "a");
        UNIT_ASSERT(a && !a->GetNotNull());
        CheckGeneratedColumn(describe, "v", "a", false, {"a"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnValidatesDependencies) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns { Name: "b" Type: "Int32" }
              Columns { Name: "building" Type: "Int32" IsBuildInProgress: true }
              Columns { Name: "setting_not_null" Type: "Int32" SetNotNullInProgress: true }
              Columns {
                  Name: "existing"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        const TVector<std::pair<TString, TString>> cases = {
            {"v", "can not reference itself"},
            {"missing", "references an unknown column"},
            {"existing", "references another generated column"},
            {"building", "dependency 'building' has a pending change"},
            {"setting_not_null", "dependency 'setting_not_null' has a pending change"},
        };

        for (const auto& [dependency, error] : cases) {
            TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
                  Name: "Table"
                  Columns {
                      Name: "v"
                      Type: "Int32"
                      DefaultFromExpression {
                          ExprText: "a + 2"
                          Stored: false
                          DependencyColumnNames: [")" << dependency << R"("]
                      }
                  }
            )", {{NKikimrScheme::StatusInvalidParameter, error}});

            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
        }

        const TString addVirtualColumn = R"(
              Name: "Table"
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "b + 1"
                      Stored: false
                      DependencyColumnNames: ["b"]
                  }
              }
        )";
        for (const auto* change : {R"(DropColumns { Name: "b" })", R"(Columns { Name: "b" EmptyDefault: NULL_VALUE })"}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", addVirtualColumn + change,
                {{NKikimrScheme::StatusInvalidParameter, "dependency 'b' has a pending change"}});
        }

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(describe, "b"));
        UNIT_ASSERT(!FindColumn(describe, "v"));
    }

    Y_UNIT_TEST_FLAG(GeneratedColumnTrustsSuppliedDependencies, AlterAddColumn) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns { Name: "b" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["b"]
                  }
              }
        )", AlterAddColumn);

        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "a + 1", false, {"b"});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "b" }
        )", {{NKikimrScheme::StatusInvalidParameter, "used by generated column"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )");
        env.TestWaitNotification(runtime, txId);

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "a"));
    }

    Y_UNIT_TEST(AlterAddVirtualGeneratedColumnFeatureFlags) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);
        runtime.GetAppData().FeatureFlags.ClearEnableAddColumnGeneratedVirtual();
        UNIT_ASSERT(!runtime.GetAppData().FeatureFlags.GetEnableAddColumnGeneratedVirtual());

        ui64 txId = 100;
        const TString virtualColumn = R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )";
        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )" << virtualColumn);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "v", "a + 1", false, {"a"});

        const TString addition = R"(
              Name: "Table"
              Columns {
                  Name: "added"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )";
        TestAlterTable(runtime, ++txId, "/MyRoot", addition,
            {{NKikimrScheme::StatusInvalidParameter, "EnableAddColumnGeneratedVirtual"}});
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "added"));

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(true);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", addition,
            {{NKikimrScheme::StatusInvalidParameter, "VIRTUAL GENERATED columns are disabled"}});

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
        TestAlterTable(runtime, ++txId, "/MyRoot", addition);
        env.TestWaitNotification(runtime, txId);
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "added", "a - 1", false, {"a"});

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(false);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "b" Type: "Int32" }
        )");
        env.TestWaitNotification(runtime, txId);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "added" }
        )");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "added"));
    }

    Y_UNIT_TEST_FLAG(AlterAddVirtualColumnOnTtlDependency, DisableTtl) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "ts" Type: "Timestamp" }
              KeyColumnNames: ["key"]
              TTLSettings { Enabled { ColumnName: "ts" ExpireAfterSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"(
              Name: "Table"
              Columns {
                  Name: "v"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "ts"
                      Stored: false
                      DependencyColumnNames: ["ts"]
                  }
              }
        )" << (DisableTtl ? "TTLSettings { Disabled {} }" : ""));
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "v", "ts", false, {"ts"});
        const auto& ttl = describe.GetPathDescription().GetTable().GetTTLSettings();
        if (DisableTtl) {
            UNIT_ASSERT(ttl.HasDisabled());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetColumnName(), "ts");
            UNIT_ASSERT_VALUES_EQUAL(ttl.GetEnabled().GetExpireAfterSeconds(), 3600u);
        }
    }

    Y_UNIT_TEST(AlterAddVirtualColumnChecksMigratedTableVersion) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(Name: "Tenant")");
        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomain(runtime, ++txId, "/MyRoot", "Tenant");
        env.TestWaitNotification(runtime, txId);

        TestUpgradeSubDomainDecision(runtime, ++txId, "/MyRoot", "Tenant", NKikimrSchemeOp::TUpgradeSubDomain::Commit);
        env.TestWaitNotification(runtime, txId);

        ui64 tenantSchemeShard = 0;
        TestDescribeResult(DescribePath(runtime, "/MyRoot/Tenant"), {
            NLs::IsExternalSubDomain("Tenant"),
            NLs::ExtractTenantSchemeshard(&tenantSchemeShard),
        });
        const auto describe = DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table");
        const auto& table = describe.GetPathDescription().GetTable();
        const auto& self = describe.GetPathDescription().GetSelf();
        const TPathId pathId(self.GetSchemeshardId(), self.GetPathId());
        UNIT_ASSERT_VALUES_EQUAL(pathId.OwnerId, TTestTxConfig::SchemeShard);
        UNIT_ASSERT_VALUES_UNEQUAL(pathId.OwnerId, tenantSchemeShard);

        const auto sendAlter = [&](ui64 expectedVersion, bool explicitOwner) {
            auto* request = AlterTableRequest(tenantSchemeShard, ++txId, "/MyRoot/Tenant", R"(
                Name: "Table"
                Columns {
                    Name: "v"
                    Type: "Uint64"
                    DefaultFromExpression {
                        ExprText: "key"
                        DependencyColumnNames: ["key"]
                    }
                }
            )");
            auto& tx = *request->Record.MutableTransaction(0);
            pathId.ToProto(tx.MutableAlterTable()->MutablePathId());
            auto& applyIf = *tx.AddApplyIf();
            applyIf.SetPathId(pathId.LocalPathId);
            if (explicitOwner) {
                applyIf.SetPathOwnerId(pathId.OwnerId);
            }
            applyIf.SetPathVersion(expectedVersion);
            applyIf.SetCheckEntityVersion(true);
            AsyncSend(runtime, tenantSchemeShard, request);
        };

        const auto version = table.GetTableSchemaVersion();
        sendAlter(version, false);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, "no path with id"}});

        sendAlter(version + 1, true);
        TestModificationResults(runtime, txId, {{NKikimrScheme::StatusPreconditionFailed, "path version mistmach"}});

        sendAlter(version, true);
        TestModificationResult(runtime, txId);
        env.TestWaitNotification(runtime, txId, tenantSchemeShard);
        CheckGeneratedColumn(DescribePath(runtime, tenantSchemeShard, "/MyRoot/Tenant/Table"), "v", "key", false, {"key"});
    }

    Y_UNIT_TEST(AlterAddVirtualColumnKeepsExistingTtlAfterQuotaChange) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
        )");
        env.TestWaitNotification(runtime, txId);

        const auto ttlRunInterval = TDuration::Minutes(15);
        const TString ttlSettings = Sprintf(R"(
            TTLSettings {
                Enabled {
                    ColumnName: "ts"
                    ExpireAfterSeconds: 3600
                    SysSettings { RunInterval: %)" PRIu64 R"( }
                }
            }
        )", ttlRunInterval.GetValue());

        TestCreateTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint64" }
            Columns { Name: "ts" Type: "Timestamp" }
            KeyColumnNames: ["key"]
        )" + ttlSettings);
        env.TestWaitNotification(runtime, txId);

        TestAlterSubDomain(runtime, ++txId, "/MyRoot", R"(
            Name: "Tenant"
            DatabaseQuotas { ttl_min_run_internal_seconds: 1800 }
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
        )" + ttlSettings, {{NKikimrScheme::StatusInvalidParameter, "TTL run interval cannot be less than limit: 1800"}});

        TestAlterTable(runtime, ++txId, "/MyRoot/Tenant", R"(
            Name: "Table"
            Columns {
                Name: "v"
                Type: "Uint64"
                DefaultFromExpression {
                    ExprText: "key"
                    DependencyColumnNames: ["key"]
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Tenant/Table");
        CheckGeneratedColumn(describe, "v", "key", false, {"key"});
        const auto& ttl = describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled();
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetColumnName(), "ts");
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetSysSettings().GetRunInterval(), ttlRunInterval.GetValue());
    }

    Y_UNIT_TEST(AlterAddNotNullVirtualColumnSurvivesRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        CreateTableWithVirtualColumn(runtime, env, txId, "Table", R"(
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              KeyColumnNames: ["key"]
        )", R"(
              Columns {
                  Name: "v"
                  Type: "Int32"
                  NotNull: true
                  DefaultFromExpression {
                      ExprText: "COALESCE(a, 0) + 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
        )", /* alterAddColumn */ true);

        const auto checkSchema = [&]() {
            const auto describe = DescribePath(runtime, "/MyRoot/Table");
            CheckGeneratedColumn(describe, "v", "COALESCE(a, 0) + 1", false, {"a"});
            UNIT_ASSERT(FindColumn(describe, "v")->GetNotNull());
            const auto datashard = GetDataShardTableDescription(runtime, "/MyRoot/Table");
            UNIT_ASSERT(!FindDataShardColumn(datashard, "v"));
        };
        checkSchema();

        GracefulRestartTablet(runtime, TTestTxConfig::SchemeShard, runtime.AllocateEdgeActor());
        checkSchema();

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "a" }
        )", {{NKikimrScheme::StatusInvalidParameter, "used by generated column 'v'"}});
    }

    Y_UNIT_TEST(VirtualColumnRejectsPgResultTypes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableTablePgTypes(true).DisablePgCompatibility(false));
        EnableGeneratedColumns(runtime);

        const TString table = R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "payload" Type: "pgint4" }
            KeyColumnNames: ["key"]
        )";
        const auto virtualColumn = [](bool notNull) -> TString {
            return TStringBuilder() << R"(
                Columns {
                    Name: "v"
                    Type: "pgint4"
                    NotNull: )" << (notNull ? "true" : "false") << R"(
                    DefaultFromExpression {
                        ExprText: "payload"
                        Stored: false
                        DependencyColumnNames: ["payload"]
                    }
                }
            )";
        };
        const TString error = "PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions: v";

        ui64 txId = 100;
        for (const bool notNull : {false, true}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", table + virtualColumn(notNull), {{NKikimrScheme::StatusSchemeError, error}});
        }

        TestCreateTable(runtime, ++txId, "/MyRoot", table);
        env.TestWaitNotification(runtime, txId);

        for (const bool notNull : {false, true}) {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table")" + virtualColumn(notNull), {{NKikimrScheme::StatusInvalidParameter, error}});
        }

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "v"));
    }

    Y_UNIT_TEST(VirtualColumnRejectsFulltextRowId) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        EnableGeneratedColumns(runtime);

        const TString table = R"(
            Name: "Table"
            SystemColumnNamesAllowed: true
        )";
        const TString key = R"(
            Columns { Name: "key" Type: "Utf8" }
            KeyColumnNames: ["key"]
        )";
        const TString virtualRowId = R"(
            Columns {
                Name: "__ydb_row_id"
                Type: "Uint64"
                NotNull: true
                DefaultFromExpression { ExprText: "1ul" Stored: false }
            }
        )";
        const TString error = "Column '__ydb_row_id' cannot be VIRTUAL GENERATED";

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", table + key + virtualRowId, {{NKikimrScheme::StatusSchemeError, error}});
        TestCreateTable(runtime, ++txId, "/MyRoot", table + key);
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", table + virtualRowId, {{NKikimrScheme::StatusInvalidParameter, error}});
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "__ydb_row_id"));
    }

    Y_UNIT_TEST(AlterCannotAddStoredGeneratedColumnWithoutBackfill) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns {
                Name: "sum"
                Type: "Int32"
                DefaultFromExpression {
                    ExprText: "a + 1"
                    Stored: true
                    DependencyColumnNames: ["a"]
                }
            }
        )", {{NKikimrScheme::StatusInvalidParameter, "Adding a STORED GENERATED column requires a column build operation"}});

        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "sum"));
    }

    Y_UNIT_TEST(AlterAddStoredGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint32" }
              Columns { Name: "a"   Type: "Int32"  }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(false);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns {
                  Name: "sum"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a + 1"
                      Stored: true
                      DependencyColumnNames: ["a"]
                  }
              }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "STORED GENERATED columns are disabled" } });

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(describe, "sum"));
    }

    Y_UNIT_TEST(AlterAddStoredGeneratedColumnRequiresActiveBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto* request = InternalTransaction(AlterTableRequest(++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "g" Type: "Int32" IsBuildInProgress: true
                DefaultFromExpression { ExprText: "a + 1" Stored: true DependencyColumnNames: ["a"] } }
        )"));
        AsyncSend(runtime, TTestTxConfig::SchemeShard, request);
        TestModificationResults(runtime, txId, {
            {NKikimrScheme::StatusInvalidParameter, "Adding a STORED GENERATED column requires a column build operation"}
        });
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST_FLAG(AlterSetSequenceDefaultOnGeneratedDependencyRejected, Stored) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateSequence(runtime, ++txId, "/MyRoot", R"pb(Name: "seq")pb");
        env.TestWaitNotification(runtime, txId);

        TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder() << R"pb(
            Name: "Table"
            Columns { Name: "k" Type: "Int64" }
            Columns { Name: "d" Type: "Int64" }
            Columns {
                Name: "g"
                Type: "Int64"
                DefaultFromExpression {
                    ExprText: "d * 10"
                    Stored: )pb" << (Stored ? "true" : "false") << R"pb(
                    DependencyColumnNames: ["d"]
                }
            }
            KeyColumnNames: ["k"]
        )pb");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "d" DefaultFromSequence: "/MyRoot/seq" }
        )pb", {{NKikimrScheme::StatusInvalidParameter, "Cannot set sequence default for column 'd': it is used by generated column 'g'"}});

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns { Name: "d" DefaultFromSequence: "/MyRoot/seq" }
            DropColumns { Name: "g" }
        )pb");
        env.TestWaitNotification(runtime, txId);

        const auto describe = DescribePath(runtime, "/MyRoot/Table");
        const auto* column = FindColumn(describe, "d");
        UNIT_ASSERT(column && column->HasDefaultFromSequence());
        UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromSequence(), "/MyRoot/seq");
        UNIT_ASSERT(!FindColumn(describe, "g"));
    }

    Y_UNIT_TEST(AlterAddVirtualColumnWithSerialDependency) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;
        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"pb(
            TableDescription {
                Name: "Table"
                Columns { Name: "k" Type: "Int64" }
                Columns { Name: "d" Type: "Int64" DefaultFromSequence: "_serial_column_d" }
                KeyColumnNames: ["k"]
            }
            SequenceDescription { Name: "_serial_column_d" MinValue: 1 }
        )pb");
        env.TestWaitNotification(runtime, txId);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"pb(
            Name: "Table"
            Columns {
                Name: "g"
                Type: "Int64"
                DefaultFromExpression {
                    ExprText: "d * 10"
                    DependencyColumnNames: ["d"]
                }
            }
        )pb");
        env.TestWaitNotification(runtime, txId);

        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "g", "d * 10", false, {"d"});
    }
}
