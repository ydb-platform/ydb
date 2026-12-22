#include <ydb/core/base/counters.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/service_import.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/tx/schemeshard/schemeshard_billing_helpers.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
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
#include <ydb/public/api/protos/ydb_import.pb.h>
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

class TImportDataFacility : public NGRpcService::IFacilityProvider {
public:
    explicit TImportDataFacility(TTestActorRuntime& runtime)
        : Runtime(runtime)
    {}

    ui64 GetChannelBufferSize() const override {
        return 0;
    }

    TActorId RegisterActor(IActor* actor) const override {
        return Runtime.Register(actor);
    }

private:
    TTestActorRuntime& Runtime;
};

auto ImportGeneratedTestData(TTestActorRuntime& runtime, TString data, std::initializer_list<TString> columns) {
    using TRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Import::ImportDataRequest, Ydb::Import::ImportDataResponse>;
    using TCallback = NRpcService::TPromiseWrapper<Ydb::Import::ImportDataResponse>;
    Ydb::Import::ImportDataRequest request;
    request.set_path("/MyRoot/Table");
    request.set_data(std::move(data));
    for (const auto& column : columns) {
        request.mutable_ydb_dump()->add_columns(column);
    }
    request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
    auto promise = NThreading::NewPromise<Ydb::Import::ImportDataResponse>();
    NGRpcService::DoImportDataRequest(std::make_unique<NRpcService::TLocalRpcCtx<TRpc, TCallback>>(
        std::move(request), TCallback(promise), "/MyRoot", Nothing(), Nothing(), false), TImportDataFacility(runtime));
    return promise.GetFuture();
}

void EnableGeneratedColumns(TTestActorRuntime& runtime) {
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedVirtual(true);
}

void EnableStoredGeneratedBackfill(TTestActorRuntime& runtime) {
    EnableGeneratedColumns(runtime);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
}

auto GeneratedCounter(TTestActorRuntime& runtime, const TString& name) {
    return GetServiceCounters(runtime.GetAppData().Counters, "tablets")
        ->GetSubgroup("subsystem", "generated_column_backfill")->GetCounter(name);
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

const NKikimrSchemeOp::TColumnDescription* FindColumn(const NKikimrSchemeOp::TTableDescription& table, const TString& name) {
    for (const auto& column : table.GetColumns()) {
        if (column.GetName() == name) {
            return &column;
        }
    }
    return nullptr;
}

const NKikimrSchemeOp::TColumnDescription* FindColumn(const NKikimrScheme::TEvDescribeSchemeResult& describe, const TString& name) {
    return FindColumn(describe.GetPathDescription().GetTable(), name);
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

void ForwardStoredGeneratedBuildRequest(TTestActorRuntime& runtime, ui64 schemeShard,
    const TActorId& sender, std::unique_ptr<TEvIndexBuilder::TEvCreateRequest> request)
{
    auto& settings = *request->Record.MutableSettings();
    if (!settings.HasAlterMainTablePayload()) {
        const auto described = DescribePath(runtime, schemeShard, settings.source_path());
        UNIT_ASSERT_VALUES_EQUAL(described.GetStatus(), NKikimrScheme::StatusSuccess);
        const auto& description = described.GetPathDescription();
        NKikimrSchemeOp::TModifyScheme alter;
        auto& guard = *alter.AddApplyIf();
        guard.SetPathOwnerId(description.GetSelf().GetSchemeshardId());
        guard.SetPathId(description.GetSelf().GetPathId());
        guard.SetPathVersion(description.GetTable().GetTableSchemaVersion());
        guard.SetCheckEntityVersion(true);
        settings.MutableAlterMainTablePayload()->PackFrom(alter);
    }
    ForwardToTablet(runtime, schemeShard, sender, request.release());
}

NKikimrIndexBuilder::TEvCreateResponse SendStoredGeneratedBuildRequest(
    TTestActorRuntime& runtime, const TActorId& sender, std::unique_ptr<TEvIndexBuilder::TEvCreateRequest> request,
    Ydb::StatusIds::StatusCode expected = Ydb::StatusIds::SUCCESS)
{
    ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, std::move(request));
    const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
    const auto& record = response->Get()->Record;
    UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), expected, record.DebugString());
    return record;
}

void CheckStoredGeneratedBuildRejectedBeforeLock(TTestActorRuntime& runtime, const TActorId& sender, ui64 buildId) {
    const auto rejected = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL_C(rejected->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
        rejected->Get()->Record.DebugString());
    UNIT_ASSERT_STRING_CONTAINS(rejected->Get()->Record.DebugString(), "ApplyIf");
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", buildId));
    const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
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
    limits.SetMaxInputRowBytes(1024);
    limits.SetMaxResultRowBytes(1024);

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
    Y_UNIT_TEST(FinishedGeneratedBuildForgetsAllStateAfterTableDropAndRestart) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto& self = table.GetPathDescription().GetSelf();
        const TPathId id(self.GetSchemeshardId(), self.GetPathId());
        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        env.TestWaitNotification(runtime, buildId);
        TestDropTable(runtime, ++txId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);
        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(30);
        while (true) {
            auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
            UNIT_ASSERT(ss);
            if (!ss->PathsById.contains(id)) {
                break;
            }
            UNIT_ASSERT(runtime.GetCurrentTime() < deadline);
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetSettings().source_path(), "/MyRoot/Table");
        const auto& operation = build.GetIndexBuild().GetSettings().column_build_operation();
        UNIT_ASSERT_VALUES_EQUAL(operation.column_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(operation.column(0).GetColumnName(), "g");
        UNIT_ASSERT(operation.column(0).has_default_from_expression());
        UNIT_ASSERT_VALUES_EQUAL(operation.column(0).default_from_expression().GetExprText(), "a + 1");
        TestForgetBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        const auto columns = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "BuildColumnOperationSettings",
            {"Id", "ColumnNo"}, {"Id", "ColumnName"});
        const auto shards = ReadSystemTable(runtime, TTestTxConfig::SchemeShard, "IndexBuildShardStatus",
            {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"Id"});
        UNIT_ASSERT_VALUES_EQUAL_C(NClient::TValue::Create(columns)["Result"]["List"].Size(), 0u,
            columns.ShortDebugString() << shards.ShortDebugString() << build.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(NClient::TValue::Create(shards)["Result"]["List"].Size(), 0u);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", buildId));
        const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(StoredGeneratedBuildRequiresSchemaGuard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId).release());
        CheckStoredGeneratedBuildRejectedBeforeLock(runtime, sender, buildId);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedSchemaGuardSurvivesRestartBeforeLock, ReplaceTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto& description = source.GetPathDescription();
        const auto schemaVersion = description.GetTable().GetTableSchemaVersion();
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        NKikimrSchemeOp::TModifyScheme alter;
        auto& guard = *alter.AddApplyIf();
        guard.SetPathOwnerId(description.GetSelf().GetSchemeshardId());
        guard.SetPathId(description.GetSelf().GetPathId());
        guard.SetPathVersion(schemaVersion);
        guard.SetCheckEntityVersion(true);
        request->Record.MutableSettings()->MutableAlterMainTablePayload()->PackFrom(alter);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
        runtime.WaitFor("generated build lock proposed", [&] { return !locks.empty(); }, TDuration::Seconds(30));
        const auto lockId = locks.front()->Get()->Record.GetTxId();

        TPathId replacementId;
        if (ReplaceTable) {
            const TPathId originalId(description.GetSelf().GetSchemeshardId(), description.GetSelf().GetPathId());
            TestDropTable(runtime, ++txId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, txId);
            const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(30);
            while (true) {
                const auto reader = runtime.AllocateEdgeActor();
                ForwardToTablet(runtime, TTestTxConfig::SchemeShard, reader, new TEvSchemeShard::TEvDescribeScheme(originalId));
                const auto result = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvDescribeSchemeResult>(reader);
                const auto& record = result->Get()->GetRecord();
                if (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist
                    && record.GetReason().Contains("path is empty"))
                {
                    break;
                }
                UNIT_ASSERT_C(runtime.GetCurrentTime() < deadline, record.DebugString());
                runtime.SimulateSleep(TDuration::MilliSeconds(100));
            }
            const auto replacement = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
            const auto& self = replacement.GetPathDescription().GetSelf();
            replacementId = TPathId(self.GetSchemeshardId(), self.GetPathId());
            UNIT_ASSERT_UNEQUAL(replacementId, originalId);
        } else {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" DropColumns { Name: "a" })");
            env.TestWaitNotification(runtime, txId);
        }
        locks.clear();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == lockId;
        });
        if (ReplaceTable) {
            locks.Stop();
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        if (!ReplaceTable) {
            runtime.WaitFor("recovered generated build lock proposal", [&] { return !locks.empty(); }, TDuration::Seconds(30));
            const auto& recovered = locks.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTxId(), lockId);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTransaction(0).ApplyIfSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTransaction(0).GetApplyIf(0).GetPathVersion(), schemaVersion);
            locks.Stop().Unblock();
        }
        runtime.WaitFor("recovered generated build lock refused", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(refusal.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed);
        if (ReplaceTable) {
            const auto pending = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL(pending.GetIndexBuild().GetSettings().source_path(), "/MyRoot/Table");
        }
        refusal.Stop().Unblock();
        runtime.WaitFor("unaccepted generated build forgotten", [&] {
            const auto reader = runtime.AllocateEdgeActor();
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, reader, GetBuildIndexRequest("/MyRoot", buildId));
            const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(reader);
            return missing->Get()->Record.GetStatus() != Ydb::StatusIds::SUCCESS;
        }, TDuration::Seconds(30));
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        if (ReplaceTable) {
            const auto& self = table.GetPathDescription().GetSelf();
            UNIT_ASSERT_EQUAL(TPathId(self.GetSchemeshardId(), self.GetPathId()), replacementId);
            UNIT_ASSERT(FindColumn(table, "a"));
        } else {
            UNIT_ASSERT(!FindColumn(table, "a"));
        }
        UNIT_ASSERT(!FindColumn(table, "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
    }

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
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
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
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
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
    enum class EExpressionBackfill {
        Generated,
        DefaultRowProgram,
        DefaultLiteral,
    };

    void CheckExpressionAlterAcceptanceSurvivesRestart(bool active, EExpressionBackfill kind) {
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
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        if (kind != EExpressionBackfill::Generated) {
            runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
            auto* buildColumn = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0);
            auto* expression = buildColumn->mutable_default_from_expression();
            expression->SetExprText("CAST(RandomNumber(TableRow()) % 1ul + 42ul AS Int32)");
            expression->SetWritable(true);
            expression->ClearDependencyColumnNames();

            if (kind == EExpressionBackfill::DefaultLiteral) {
                expression->SetExprText("CAST(RandomNumber(1) % 1ul + 42ul AS Int32)");
                buildColumn->ClearGeneratedProgram();
                buildColumn->mutable_default_from_literal()->mutable_value()->set_int32_value(42);
            } else {
                NMiniKQL::TScopedAlloc alloc(__LOCATION__);
                NMiniKQL::TTypeEnvironment types(alloc);
                NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
                const auto row = builder.Arg(NMiniKQL::TStructTypeBuilder(types).Build());
                buildColumn->SetGeneratedProgram(NGeneratedColumns::SerializeRowProgram(row,
                    builder.NewDataLiteral<i32>(42), types));
            }
        }
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("generated ALTER", [&] { return !alters.empty(); }, TDuration::Seconds(30));
        const auto original = alters.front()->Get()->Record;
        const auto alterTxId = original.GetTxId();
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return active && event->Get()->Record.GetTransaction().GetTxId() == alterTxId;
        });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> accepted(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == alterTxId;
        });
        alters.Stop().Unblock();
        runtime.WaitFor("accepted generated ALTER", [&] { return !accepted.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(accepted.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        if (active) {
            runtime.WaitFor("active ALTER before plan", [&] { return !plans.empty(); }, TDuration::Seconds(30));
        } else {
            env.TestWaitNotification(runtime, alterTxId);
        }
        ui32 columnId = 0;
        if (!active) {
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
        if (active) {
            plans.clear();
            SetSchemeshardReadOnlyMode(runtime, true);
        }
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("original ALTER completion subscription", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), alterTxId);
        if (active) {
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
        UNIT_ASSERT_VALUES_EQUAL(column->GetDefaultFromExpression().GetWritable(), kind != EExpressionBackfill::Generated);
        CheckGeneratedInt32Values(runtime, shard, 42);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }

    Y_UNIT_TEST_TWIN(GeneratedAlterAcceptanceSurvivesRestart, Active) {
        CheckExpressionAlterAcceptanceSurvivesRestart(Active, EExpressionBackfill::Generated);
    }

    Y_UNIT_TEST_TWIN(DefaultExpressionAlterAcceptanceSurvivesRestart, UseRowProgram) {
        CheckExpressionAlterAcceptanceSurvivesRestart(true,
            UseRowProgram ? EExpressionBackfill::DefaultRowProgram : EExpressionBackfill::DefaultLiteral);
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
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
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
        locks.Stop().Unblock();
        CheckStoredGeneratedBuildRejectedBeforeLock(runtime, sender, buildId);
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
        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
        const auto rejected = SendStoredGeneratedBuildRequest(runtime, sender, std::move(writable), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(rejected.DebugString(), "DEFAULT expressions cannot reference columns");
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
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated build lock request", [&] { return !locks.empty(); }, TDuration::Seconds(30));

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "a" DefaultFromSequence: "/MyRoot/seq" }
        )");
        env.TestWaitNotification(runtime, txId);
        locks.Stop().Unblock();

        CheckStoredGeneratedBuildRejectedBeforeLock(runtime, sender, buildId);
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
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated lock before dependency drop", [&] { return !locks.empty(); });
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" DropColumns { Name: "a" })");
        env.TestWaitNotification(runtime, txId);
        locks.Stop().Unblock();
        CheckStoredGeneratedBuildRejectedBeforeLock(runtime, sender, buildId);
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(table, "a"));
        UNIT_ASSERT(!FindColumn(table, "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedScanEmptyOrPartialLastBatch, Empty) {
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
        if (!Empty) {
            for (ui32 key = 1; key <= 3; ++key) {
                UploadRow(runtime, table, 0, {FindColumn(table, "key")->GetId()}, {FindColumn(table, "a")->GetId()},
                    {TCell::Make(key)}, {TCell::Make<i32>(41)});
            }
        }
        TVector<ui32> uploadedKeys;
        auto observeUpload = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& event) {
            if (IsGeneratedUpload(event)) {
                for (const auto& row : event->Get()->Record.GetRows()) {
                    const TSerializedCellVec key(row.GetKeyColumns());
                    uploadedKeys.push_back(key.GetCells().front().AsValue<ui32>());
                }
            }
        });
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(4);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(uploadedKeys, (Empty ? TVector<ui32>{} : TVector<ui32>{1, 2, 3}));
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(rows.Size(), Empty ? 0u : 3u);
        for (size_t i = 0; i < rows.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), 42);
        }
    }

    Y_UNIT_TEST(GeneratedOversizedResultRejectsBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxInputRowBytes(4096);

        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        const TString payload(96, 'x');
        const TCell value(payload.data(), payload.size());
        const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({value});
        config.SetMaxResultRowBytes(3 * rowBytes);
        for (ui32 key = 1; key <= 2; ++key) {
            const TString rowPayload(key == 1 ? 96 : 1024, 'a' + key);
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)},
                {TCell(rowPayload.data(), rowPayload.size())});
        }

        const auto program = MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing());

        const auto bufferBytes = GeneratedCounter(runtime, "UploadBufferBytes");
        const TAlignedPagePoolCounters allocator(runtime.GetAppData().Counters, "generated_column_backfill");
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender,
            MakeStoredGeneratedBuildRequest(buildId, "a", "a", program, Ydb::Type::STRING));
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "result exceeds");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        runtime.WaitFor("failed result released", [&] {
            return bufferBytes->Val() == 0 && allocator.TotalBytesAllocatedCntr->Val() == 0;
        }, TDuration::Seconds(30));
    }

    Y_UNIT_TEST_TWIN(GeneratedTwoUploadBuffersPreserveBoundaryRows, ByBytes) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "String");
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        const TString payload(96, 'x');
        const auto rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({TCell(payload.data(), payload.size())});
        for (ui32 key = 1; key <= 5; ++key) {
            const TString value(96, 'a' + key);
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)}, {TCell(value.data(), value.size())});
        }

        const auto bufferBytes = GeneratedCounter(runtime, "UploadBufferBytes");
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        TVector<ui32> ackedKeys;
        ui64 acknowledgedBytes = 0;
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS
                || !record.HasLastKeyAck()) {
                return;
            }
            acknowledgedBytes += record.GetRowsDelta() * rowBytes;
            UNIT_ASSERT_VALUES_EQUAL(record.GetMeteringStats().GetReadBytes(), acknowledgedBytes);
            UNIT_ASSERT_VALUES_EQUAL(record.GetMeteringStats().GetUploadBytes(), acknowledgedBytes);
            const TSerializedCellVec key(record.GetLastKeyAck());
            ackedKeys.push_back(key.GetCells().front().AsValue<ui32>());
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        auto request = MakeStoredGeneratedBuildRequest(++txId, "a", "a",
            MakeStoredGeneratedTestProgram(runtime, "a", NUdf::EDataSlot::String, Nothing()), Ydb::Type::STRING);
        auto* scan = request->Record.MutableSettings()->MutableScanSettings();
        scan->SetMaxBatchRows(ByBytes ? 5 : 1);
        if (ByBytes) {
            scan->SetMaxBatchBytes(rowBytes);
        }
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        runtime.WaitFor("second upload buffer full while first request is held", [&] {
            return uploads.size() == 1 && bufferBytes->Val() == static_cast<i64>(4 * rowBytes);
        }, TDuration::Seconds(30));
        UNIT_ASSERT(ackedKeys.empty());
        auto release = [&](ui32 firstKey, ui32 count) {
            runtime.WaitFor("generated upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
            const auto& rows = uploads.front()->Get()->Record.GetRows();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), count);
            for (ui32 i = 0; i < count; ++i) {
                const TSerializedCellVec key(rows[i].GetKeyColumns());
                const TSerializedCellVec value(rows[i].GetValueColumns());
                UNIT_ASSERT_VALUES_EQUAL(key.GetCells().front().AsValue<ui32>(), firstKey + i);
                UNIT_ASSERT_VALUES_EQUAL(value.GetCells().front().AsBuf(), TString(96, 'a' + firstKey + i));
            }
            uploads.Unblock(1);
        };
        release(1, 2);
        release(3, 2);
        release(5, 1);
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT_VALUES_EQUAL(ackedKeys, (TVector<ui32>{2, 4, 5}));
        UNIT_ASSERT_VALUES_EQUAL(bufferBytes->Val(), 0);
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
        ui32 submissions = 0;
        auto submit = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            if (event->Get()->Task.Type == "build_index" && event->Get()->Task.TabletId == shard) {
                executor = event->Sender;
                taskId = event->Get()->Task.TaskId;
                ++submissions;
            }
        });
        bool released = false;
        auto release = runtime.AddObserver<TEvResourceBroker::TEvFinishTask>([&](const auto& event) {
            released |= event->Sender == executor && event->Get()->TaskId == taskId;
        });
        const auto buildId = ++txId;
        NKikimrTxDataShard::TEvBuildIndexCreateRequest scanRequest;
        auto observeRequest = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            if (event->Get()->Record.GetId() == buildId) {
                scanRequest = event->Get()->Record;
            }
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [&](const auto& event) {
            return IsGeneratedUpload(event) && event->Get()->Record.GetFillIfUnset().GetBuildIndexId() == buildId;
        });
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> allocations(runtime, [&](const auto& event) {
            return executor && event->GetRecipientRewrite() == executor && event->Get()->TaskId == taskId;
        });
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("real grant held before scan preparation", [&] { return !allocations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(scanRequest.GetId(), buildId);
        auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        duplicate->Record = scanRequest;
        runtime.SendToPipe(shard, runtime.AllocateEdgeActor(), duplicate.Release(), 0, GetPipeConfigWithRetries());
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1);
        const TAlignedPagePoolCounters allocator(runtime.GetAppData().Counters, "generated_column_backfill");
        UNIT_ASSERT_VALUES_EQUAL(allocator.TotalBytesAllocatedCntr->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "UploadBufferBytes")->Val(), 0);
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(!released);
        allocations.Stop().Unblock();
        runtime.WaitFor("cancelled late grant released", [&] { return released; });
        UNIT_ASSERT(uploads.empty());
        submit.Remove();
        const auto following = ++txId;
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), MakeStoredGeneratedIncrementRequest(runtime, following));
        env.TestWaitNotification(runtime, following);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(uploads.empty());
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
                source.AddRow(TSerializedCellVec(key), TSerializedCellVec::Serialize(value), 8, 123);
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

    Y_UNIT_TEST_TWIN(GeneratedBuildsShareStockScanQueue, CancelFirst) {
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

        // Configure the shared stock queue to admit one scan at a time.
        const auto sender = runtime.AllocateEdgeActor();
        auto configure = MakeHolder<TEvResourceBroker::TEvConfigure>();
        configure->Merge = true;
        auto* queue = configure->Record.AddQueues();
        queue->SetName("queue_build_index");
        queue->MutableLimit()->SetCpu(1);
        const auto broker = runtime.GetLocalServiceId(NResourceBroker::MakeResourceBrokerID());
        UNIT_ASSERT(broker);
        runtime.Send(new IEventHandle(broker, sender, configure.Release()));
        const auto configured = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(sender);
        UNIT_ASSERT(configured->Get()->Record.GetSuccess());

        const auto firstId = ++txId;
        const auto secondId = ++txId;
        const auto firstShard = first.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        const auto secondShard = second.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        THashMap<ui64, std::pair<TActorId, ui64>> submissions;
        THashSet<ui64> grants;
        ui32 firstSubmissions = 0;
        auto submit = runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            const auto& task = event->Get()->Task;
            if (task.Type == "build_index" && task.RequiredResources[NKikimrResourceBroker::CPU] == 1
                && task.RequiredResources[NKikimrResourceBroker::MEMORY] == 0)
            {
                submissions[task.TabletId] = {event->Sender, task.TaskId};
                firstSubmissions += task.TabletId == firstShard;
            }
        });
        auto allocated = runtime.AddObserver<TEvResourceBroker::TEvResourceAllocated>([&](const auto& event) {
            for (const auto& [shard, task] : submissions) {
                if (task.first == event->GetRecipientRewrite() && task.second == event->Get()->TaskId) {
                    grants.insert(shard);
                }
            }
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> firstUpload(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.HasFillIfUnset() && record.GetFillIfUnset().GetBuildIndexId() == firstId;
        });
        size_t secondRows = 0;
        bool secondScanRequested = false;
        NKikimrTxDataShard::TEvBuildIndexCreateRequest firstScanRequest;
        auto scanRequests = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            secondScanRequested |= record.GetId() == secondId;
            if (record.GetId() == firstId) {
                firstScanRequest = record;
            }
        });
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        auto secondProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == secondId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS
                && event->GetRecipientRewrite() == schemeShard)
            {
                secondRows += record.GetRowsDelta();
            }
        });

        auto firstRequest = MakeStoredGeneratedIncrementRequest(runtime, firstId);
        firstRequest->Record.MutableSettings()->MutableScanSettings()->ClearMaxBatchRows();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(firstRequest));
        runtime.WaitFor("first build upload held", [&] { return !firstUpload.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(grants.contains(firstShard));
        UNIT_ASSERT_VALUES_EQUAL(firstScanRequest.GetId(), firstId);
        auto duplicate = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        duplicate->Record = firstScanRequest;
        runtime.SendToPipe(firstShard, sender, duplicate.Release(), 0, GetPipeConfigWithRetries());

        if (CancelFirst) {
            auto request = MakeStoredGeneratedIncrementRequest(runtime, secondId);
            request->Record.MutableSettings()->set_source_path("/MyRoot/Other");
            request->Record.MutableSettings()->MutableScanSettings()->ClearMaxBatchRows();
            request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRetries(1);
            SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        } else {
            TestBuildIndex(runtime, secondId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Other", "by_a", {"a"});
        }
        runtime.WaitFor("second broker submission", [&] { return submissions.contains(secondShard); }, TDuration::Seconds(30));
        UNIT_ASSERT(secondScanRequested);
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT(!grants.contains(secondShard));
        UNIT_ASSERT_VALUES_EQUAL(firstSubmissions, 1);
        UNIT_ASSERT_VALUES_EQUAL(secondRows, 0);

        if (CancelFirst) {
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", firstId);
            env.TestWaitNotification(runtime, firstId);
            UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", firstId)
                .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        } else {
            firstUpload.Stop().Unblock();
            env.TestWaitNotification(runtime, firstId);
        }
        env.TestWaitNotification(runtime, secondId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", secondId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        UNIT_ASSERT(grants.contains(secondShard));
        UNIT_ASSERT_VALUES_EQUAL(secondRows, 1);
        firstUpload.clear();
        if (CancelFirst) {
            firstUpload.Stop();
            const auto following = ++txId;
            SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, following));
            env.TestWaitNotification(runtime, following);
            UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", following)
                .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        }
    }

    Y_UNIT_TEST(GeneratedSuccessfulProgressDropsDiagnosticsFromRetriedBatches) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        SeedGeneratedInt32Rows(runtime, shard, 5);

        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        TVector<ui32> ackedKeys;
        bool done = false;
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() != schemeShard || record.GetId() != buildId || !record.HasLastKeyAck()) {
                return;
            }
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS) {
                UNIT_ASSERT_VALUES_EQUAL(record.IssuesSize(), 0);
                ackedKeys.push_back(TSerializedCellVec(record.GetLastKeyAck()).GetCells().front().AsValue<ui32>());
            } else if (record.GetStatus() == NKikimrIndexBuilder::DONE) {
                UNIT_ASSERT_VALUES_EQUAL(record.IssuesSize(), 0);
                done = true;
            }
        });
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));

        for (ui32 lastKey : {2, 4, 5}) {
            runtime.WaitFor("batch awaiting first upload", [&] { return !uploads.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1);
            const auto previousUploader = uploads.front()->Sender;
            const auto originalRows = uploads.front()->Get()->Record.GetRows();
            uploads.clear();
            runtime.Send(new IEventHandle(previousUploader, sender, new TEvPipeCache::TEvDeliveryProblem(shard, false)));
            runtime.WaitFor("retried batch upload", [&] { return !uploads.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1);
            UNIT_ASSERT_VALUES_UNEQUAL(uploads.front()->Sender, previousUploader);
            const auto& rows = uploads.front()->Get()->Record.GetRows();
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), originalRows.size());
            for (int i = 0; i < rows.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(rows[i].GetKeyColumns(), originalRows[i].GetKeyColumns());
                UNIT_ASSERT_VALUES_EQUAL(rows[i].GetValueColumns(), originalRows[i].GetValueColumns());
            }
            uploads.Unblock(1);
            runtime.WaitFor("retried batch acknowledged", [&] { return !ackedKeys.empty() && ackedKeys.back() == lastKey; });
        }
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(done);
        UNIT_ASSERT_VALUES_EQUAL(ackedKeys, (TVector<ui32>{2, 4, 5}));
    }

    Y_UNIT_TEST(GeneratedLimitBoundariesAndRecovery) {
        for (ui32 scenario = 0; scenario != 9; ++scenario) {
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
            const auto buildId = ++txId;
            TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(runtime, [buildId](const auto& event) {
                return event->Get()->Record.GetId() == buildId;
            });
            SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(),
                MakeStoredGeneratedBuildRequest(buildId, "a", "a", program, Ydb::Type::STRING));
            runtime.WaitFor("accepted build ready to start its DataShard scan", [&] { return !scan.empty(); });

            // Change the scan limits after SchemeShard has validated the program.
            TString issue;
            switch (scenario) {
                case 0: config.SetMaxProgramBytes(program.size()); break;
                case 1: config.SetMaxInputRowBytes(bytes); break;
                case 2: config.SetMaxInputRowBytes(bytes - 1); issue = "input exceeds"; break;
                case 3: config.SetMaxResultRowBytes(bytes); break;
                case 4: config.SetMaxResultRowBytes(bytes - 1); issue = "result exceeds"; break;
                case 5: config.SetMaxInputRowBytes(0); issue = "limits must be positive"; break;
                case 6: config.SetMaxResultRowBytes(0); issue = "limits must be positive"; break;
                case 7: config.SetProgramMemoryLimitBytes(0); issue = "limits must be positive"; break;
                case 8: config.SetProgramMemoryLimitBytes(1); issue = "memory limit"; break;
            }
            ui32 uploads = 0;
            auto observeUploads = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& event) {
                uploads += IsGeneratedUpload(event);
            });
            scan.Stop().Unblock();
            env.TestWaitNotification(runtime, buildId);
            const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
            UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), issue.empty()
                ? Ydb::Table::IndexBuildState::STATE_DONE : Ydb::Table::IndexBuildState::STATE_REJECTED,
                "scenario=" << scenario << " " << build.DebugString());
            if (issue.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(uploads, 1);
                continue;
            }
            UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().DebugString(), issue);
            UNIT_ASSERT_VALUES_EQUAL(uploads, 0);
            UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
            CheckGeneratedBuildMetadata(runtime, buildId, "a", "a", true, Ydb::Type::STRING);
            const TAlignedPagePoolCounters counters(runtime.GetAppData().Counters, "generated_column_backfill");
            runtime.WaitFor("failed evaluator memory released", [&] { return counters.TotalBytesAllocatedCntr->Val() == 0; });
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
            UNIT_ASSERT_LE(row.GetKeyColumns().size() + row.GetValueColumns().size(), config.GetMaxResultRowBytes());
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
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxResultRowBytes(TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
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
        ui32 acknowledgedRows = 0;
        const auto schemeShard = ResolveTablet(runtime, TTestTxConfig::SchemeShard);
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            if (event->GetRecipientRewrite() == schemeShard && event->Get()->Record.HasLastKeyAck()) {
                acknowledgedRows = event->Get()->Record.GetMeteringStats().GetUploadRows();
            }
        });
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedBuildRequest(buildId, "Unwrap(a)", "a", program);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchBytes(1);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_GE(acknowledgedRows, 1u);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED);
        UNIT_ASSERT_STRING_CONTAINS(build.DebugString(), "task18 expression failed");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        CheckGeneratedBuildMetadata(runtime, buildId, "Unwrap(a)", "a", true);
        const TAlignedPagePoolCounters counters(runtime.GetAppData().Counters, "generated_column_backfill");
        runtime.WaitFor("failed expression memory released", [&] { return counters.TotalBytesAllocatedCntr->Val() == 0; });
        // Identity preserves the third row's NULL and verifies that the next build can write normally.
        progress.Remove();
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

    Y_UNIT_TEST(GeneratedScanRejectsOversizedProjectedRow) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(64);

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

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        env.TestWaitNotification(runtime, buildId);

        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(build.GetIndexBuild().DebugString(), "Generated column input exceeds the backfill row limit");
        UNIT_ASSERT(uploads.empty());
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
    }

    Y_UNIT_TEST_TWIN(GeneratedIndependentMeteringSurvivesReplayAndRestart, Expand) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
        config.SetMaxInputRowBytes(1200000);
        config.SetMaxResultRowBytes(600000);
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
        ForwardStoredGeneratedBuildRequest(runtime, owner, sender, std::move(request));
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
    }

    Y_UNIT_TEST_TWIN(GeneratedCompositeKeyProjectionAndLastRow, NotNull) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableNotNullDataColumns(true));
        const auto steps = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        const ui64 fullRowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1), TCell::Make<ui32>(11)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(101), TCell::Make<i32>(1001)});
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(fullRowBytes);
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
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), NotNull
            ? Ydb::Table::IndexBuildState::STATE_REJECTED : Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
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
        for (const bool projected : {false, true}) {
            for (const bool constant : {false, true}) {
                const ui64 rowBytes = projected ? 20 : 10;
                for (const ui64 limit : {rowBytes - 1, rowBytes, rowBytes + 1}) {
                    TTestBasicRuntime runtime;
                    TTestEnv env(runtime);
                    const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
                    EnableStoredGeneratedBackfill(runtime);
                    runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(limit);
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
                    ui64 readBytes = 0;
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
                }
            }
        }
    }

    Y_UNIT_TEST(GeneratedReadBytesFollowAcknowledgedInput) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(65536);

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
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(65536);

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
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(65536);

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
        limits.SetMaxInputRowBytes(32768);
        limits.SetMaxResultRowBytes(1024);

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
        ui32 uploads = 0;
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
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(65536);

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
        ForwardStoredGeneratedBuildRequest(runtime, owner, sender, std::move(request));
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
        runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild()->SetMaxInputRowBytes(65536);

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
        // Hold the cancelled request while the next build proceeds.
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
        uploads.clear();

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
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> peer(runtime, [](const auto& event) {
            if (!IsGeneratedUpload(event) || !event->Get()->Record.RowsSize()) {
                return false;
            }
            const TSerializedCellVec key(event->Get()->Record.GetRows(0).GetKeyColumns());
            return key.GetCells().front().AsValue<ui32>() > 100;
        });
        bool acknowledged = false;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            acknowledged |= record.GetId() == buildId && record.HasLastKeyAck() && record.GetRowsDelta() > 0;
        });
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("peer upload blocked after acknowledged rows", [&] {
            return acknowledged && !peer.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_GT(WaitForGeneratedRowsCheckpoint(runtime), 0u);
        const auto bufferBytes = GeneratedCounter(runtime, "UploadBufferBytes");
        UNIT_ASSERT_GT(bufferBytes->Val(), 0);
        const auto firstColumnId = FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g")->GetId();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        const TAlignedPagePoolCounters allocator(runtime.GetAppData().Counters, "generated_column_backfill");
        runtime.WaitFor("cancelled evaluators and upload buffers released", [&] {
            return allocator.TotalBytesAllocatedCntr->Val() == 0 && bufferBytes->Val() == 0;
        }, TDuration::Seconds(30));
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

    Y_UNIT_TEST_TWIN(CompletedGeneratedPhaseCannotAdmitLateProposal, Initiate) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto timecast = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime, [](const auto&) { return !Initiate; });
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> proposals(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == (Initiate
                ? NKikimrSchemeOp::ESchemeOpCreateColumnBuild : NKikimrSchemeOp::ESchemeOpCancelIndexBuild);
        });
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("before cancellation", [&] { return Initiate ? !proposals.empty() : !scans.empty(); }, TDuration::Seconds(30));
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        scans.Stop().Unblock();
        runtime.WaitFor("generated phase proposals", [&] { return proposals.size() >= (Initiate ? 2u : 1u); }, TDuration::Seconds(30));
        const auto record = proposals.front()->Get()->Record;
        const auto phase = record.GetTxId();
        const auto actor = proposals.front()->Sender;
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletionResult> committed(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == phase && event->GetRecipientRewrite() == actor;
        });
        proposals.Unblock(1);
        runtime.WaitFor("original operation completed", [&] { return !committed.empty(); }, TDuration::Seconds(30));
        const auto before = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable().GetTableSchemaVersion();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == phase;
        });
        ui32 duplicatePrepares = 0;
        auto observe = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](const auto& event) {
            duplicatePrepares += event->Get()->Record.GetTxId() == phase;
        });
        if (Initiate) {
            UNIT_ASSERT_VALUES_EQUAL(proposals.front()->Get()->Record.GetTxId(), phase);
            proposals.Stop().Unblock();
        } else {
            proposals.Stop();
            auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(phase, TTestTxConfig::SchemeShard);
            replay->Record.CopyFrom(record);
            runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        }
        runtime.WaitFor("late proposal response", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusInvalidParameter,
            replies.front()->Get()->Record.ShortDebugString());
        UNIT_ASSERT(!committed.empty());
        const auto after = DescribePath(runtime, "/MyRoot/Table").GetPathDescription().GetTable().GetTableSchemaVersion();
        UNIT_ASSERT_VALUES_EQUAL_C(duplicatePrepares, 0u,
            replies.front()->Get()->Record.ShortDebugString() << " version before " << before << " after " << after);
        UNIT_ASSERT_VALUES_EQUAL(before, after);
        replies.Stop().Unblock();
        committed.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
    }

    Y_UNIT_TEST(ActiveGeneratedInitiateSurvivesReadOnlyRetry) {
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
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiate(runtime, [](const auto& event) {
            return event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnBuild;
        });
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated Initiate", [&] { return !initiate.empty(); }, TDuration::Seconds(30));
        const auto record = initiate.front()->Get()->Record;
        const auto initiateTxId = record.GetTxId();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> replies(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == initiateTxId;
        });
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> plans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == initiateTxId;
        });
        initiate.Stop().Unblock();
        runtime.WaitFor("accepted Initiate before plan", [&] { return !replies.empty() && !plans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted);
        replies.clear();
        plans.clear();
        SetSchemeshardReadOnlyMode(runtime, true);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [](const auto& event) {
            const auto operation = event->Get()->Record.GetTransaction(0).GetOperationType();
            return operation == NKikimrSchemeOp::ESchemeOpDropColumnBuild || operation == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == initiateTxId;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("active Initiate resolution", [&] {
            return !completion.empty() || !cleanup.empty() || !replies.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(replies.empty(), "Accepted Initiate was reproposed instead of observed to completion");
        UNIT_ASSERT_C(cleanup.empty(), "Active generated Initiate lost its transaction identity after restart");
        UNIT_ASSERT(!completion.empty());
        const auto actor = completion.front()->Sender;
        auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(initiateTxId, TTestTxConfig::SchemeShard);
        replay->Record.CopyFrom(record);
        runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        runtime.WaitFor("read-only Initiate refusal", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
        completion.clear();
        replies.Stop().Unblock();
        runtime.WaitFor("accepted Initiate still awaited", [&] {
            return !completion.empty() || !cleanup.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(cleanup.empty(), "A late refusal revoked the accepted generated Initiate");
        SetSchemeshardReadOnlyMode(runtime, false);
        completion.Stop().Unblock();
        plans.clear();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("resumed original Initiate", [&] { return !plans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(plans.front()->Get()->Record.GetTransaction().GetTxId(), initiateTxId);
        plans.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(cleanup.empty());
        cleanup.Stop();
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto table = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(table, "g"));
        UNIT_ASSERT(!FindColumn(table, "g")->GetIsBuildInProgress());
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
        runtime.WaitFor("active finalize subscription", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(replies.empty());
        UNIT_ASSERT_VALUES_EQUAL(completion.front()->Get()->Record.GetTxId(), finalizeTxId);
        // Replay the real proposal to exercise a late ReadOnly refusal after durable acceptance.
        const auto actor = completion.front()->Sender;
        auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(finalizeTxId, TTestTxConfig::SchemeShard);
        replay->Record.CopyFrom(finalizeRecord);
        runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        runtime.WaitFor("read-only finalize refusal", [&] { return !replies.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusReadOnly);
        completion.clear();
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

    Y_UNIT_TEST(CommittedGeneratedApplySurvivesActualRetry) {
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
        const auto applyRecord = applies.front()->Get()->Record;
        const auto applyTxId = applyRecord.GetTxId();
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

        ui32 duplicatePrepares = 0;
        auto prepares = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](const auto& event) {
            duplicatePrepares += event->Get()->Record.GetTxId() == applyTxId;
        });
        TString schemaError;
        auto observe = runtime.AddObserver<TEvDataShard::TEvProposeTransactionResult>([&](const auto& event) {
            const auto& result = event->Get()->Record;
            if (result.GetTxId() == applyTxId && result.GetStatus() == NKikimrTxDataShard::TEvProposeTransactionResult::ERROR) {
                schemaError = result.ShortDebugString();
            }
        });
        bool unlocking = false;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> cleanup(runtime, [&](const auto& event) {
            const auto operation = event->Get()->Record.GetTransaction(0).GetOperationType();
            unlocking |= operation == NKikimrSchemeOp::ESchemeOpDropLock;
            return operation == NKikimrSchemeOp::ESchemeOpDropColumnBuild ||
                operation == NKikimrSchemeOp::ESchemeOpCancelIndexBuild;
        });
        TBlockEvents<TEvSchemeShard::TEvNotifyTxCompletion> completion(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == applyTxId;
        });
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("committed Apply subscription", [&] { return !completion.empty(); }, TDuration::Seconds(30));
        // A proposal already queued before an upgrade may arrive after publication.
        const auto actor = completion.front()->Sender;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> retried(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == applyTxId;
        });
        auto replay = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(applyTxId, TTestTxConfig::SchemeShard);
        replay->Record.CopyFrom(applyRecord);
        runtime.Send(new IEventHandle(actor, actor, replay.Release()));
        runtime.WaitFor("published Apply retry refused", [&] { return !retried.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(retried.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusInvalidParameter);
        retried.Stop().Unblock();
        completion.Stop().Unblock();
        runtime.WaitFor("committed generated Apply resolution", [&] {
            return unlocking || !cleanup.empty() || !schemaError.empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(schemaError.empty(), schemaError);
        UNIT_ASSERT_C(cleanup.empty(), "Committed generated Apply started destructive cleanup after a rejected reproposal");
        cleanup.Stop();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto finished = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(finished, "g"));
        UNIT_ASSERT(!FindColumn(finished, "g")->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(finished.GetPathDescription().GetTable().GetTableSchemaVersion(),
            published.GetPathDescription().GetTable().GetTableSchemaVersion());
        UNIT_ASSERT_VALUES_EQUAL(duplicatePrepares, 0u);
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildPreparePreservesIdentity, Initiate) {
        using TSchemeTx = NKikimrTxDataShard::TFlatSchemeTransaction;
        using TResult = NKikimrTxDataShard::TEvProposeTransactionResult;
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto mediator = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto describe = DescribePath(runtime, "/MyRoot/Table", true);
        const auto shard = describe.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        UploadRow(runtime, describe, 0, {FindColumn(describe, "key")->GetId()}, {FindColumn(describe, "a")->GetId()},
            {TCell::Make<ui32>(10)}, {TCell::Make<i32>(10)});

        TBlockEvents<TEvDataShard::TEvProposeTransaction> proposals(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return false;
            }
            TSchemeTx tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            return Initiate ? tx.HasInitiateBuildIndex() : tx.HasFinalizeBuildIndex();
        });
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated build proposal", [&] { return !proposals.empty(); }, TDuration::Seconds(30));
        const auto proposal = proposals.front()->Get()->Record;
        TSchemeTx valid;
        UNIT_ASSERT(valid.ParseFromString(proposal.GetTxBody()));
        const auto before = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        const auto* column = FindColumn(before, "g");
        UNIT_ASSERT(column && column->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(column->GetBuildIndexId(), Initiate ? 0u : buildId);

        const auto propose = [&](const TSchemeTx& body, ui64 txId) {
            auto event = MakeHolder<TEvDataShard::TEvProposeTransaction>();
            event->Record = proposal;
            event->Record.SetTxId(txId);
            event->Record.SetTxBody(body.SerializeAsString());
            runtime.SendToPipe(shard, sender, event.Release(), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(sender)->Get()->Record;
        };
        const auto checkRejected = [&](const TResult& rejected, TStringBuf reason) {
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), TResult::ERROR, rejected.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(rejected.ErrorSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rejected.GetError(0).GetKind(), NKikimrTxDataShard::TError::SCHEME_CHANGED);
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetError(0).GetReason(), reason);
        };
        auto wrongPath = valid;
        auto wrongVersion = valid;
        auto wrongColumn = valid;
        auto wrongBuild = valid;
        auto mixedIndex = valid;
        auto mixedSnapshot = valid;
        auto legacy = valid;
        if (Initiate) {
            wrongPath.MutableInitiateBuildIndex()->MutablePathId()->SetOwnerId(1);
            wrongVersion.MutableInitiateBuildIndex()->SetTableSchemaVersion(before.GetTableSchemaVersion() + 2);
            wrongColumn.MutableInitiateBuildIndex()->SetBuildColumnId(before.GetKeyColumnIds(0));
            wrongBuild.MutableInitiateBuildIndex()->SetBuildIndexId(buildId + 1);
            mixedIndex.MutableInitiateBuildIndex()->MutableIndexDescription();
            mixedSnapshot.MutableInitiateBuildIndex()->SetSnapshotName("Snapshot0");
            legacy.MutableInitiateBuildIndex()->ClearBuildColumnId();
            legacy.MutableInitiateBuildIndex()->ClearBuildIndexId();
            legacy.MutableInitiateBuildIndex()->SetSnapshotName("Snapshot0");
        } else {
            const auto& finalize = valid.GetFinalizeBuildIndex();
            UNIT_ASSERT(!finalize.HasSnapshotStep() && !finalize.HasSnapshotTxId());
            wrongPath.MutableFinalizeBuildIndex()->MutablePathId()->SetOwnerId(1);
            wrongVersion.MutableFinalizeBuildIndex()->SetTableSchemaVersion(before.GetTableSchemaVersion() + 2);
            wrongColumn.MutableFinalizeBuildIndex()->SetBuildColumnId(before.GetKeyColumnIds(0));
            wrongBuild.MutableFinalizeBuildIndex()->SetBuildIndexId(buildId + 1);
            wrongBuild.MutableFinalizeBuildIndex()->ClearOutcome();
            mixedIndex.MutableFinalizeBuildIndex()->MutableOutcome()->MutableApply()->MutableIndexPathId()->SetLocalId(1);
            mixedSnapshot.MutableFinalizeBuildIndex()->SetSnapshotStep(1);
            // Without the new fields, the legacy branch still requires a snapshot.
            legacy.MutableFinalizeBuildIndex()->ClearBuildColumnId();
            legacy.MutableFinalizeBuildIndex()->ClearOutcome();
        }

        proposals.Stop();
        for (const auto* body : {&wrongPath, &wrongVersion, &wrongColumn, &mixedIndex, &mixedSnapshot}) {
            checkRejected(propose(*body, proposal.GetTxId()), "build identity");
        }
        if (!Initiate) {
            checkRejected(propose(wrongBuild, proposal.GetTxId()), "build identity");
            const auto noSnapshot = propose(legacy, proposal.GetTxId());
            UNIT_ASSERT_VALUES_EQUAL_C(noSnapshot.GetStatus(), TResult::ERROR, noSnapshot.DebugString());
        }

        TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetTabletID() == shard && AnyOf(record.GetTransactions(), [&](const auto& tx) {
                return tx.GetTxId() == proposal.GetTxId();
            });
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        proposals.Unblock();
        runtime.WaitFor("valid generated proposal prepared", [&] { return !plans.empty(); }, TDuration::Seconds(30));

        auto exact = valid;
        if (!Initiate) {
            exact.MutableSeqNo()->SetRound(valid.GetSeqNo().GetRound() + 1);
        }
        for (auto* body : {&wrongBuild, &wrongPath, &wrongVersion, &wrongColumn, &mixedIndex, &mixedSnapshot, &legacy}) {
            *body->MutableSeqNo() = exact.GetSeqNo();
        }
        for (bool reboot : {false, true}) {
            if (reboot) {
                RebootTablet(runtime, shard, sender);
            }
            for (const auto* body : {&wrongBuild, &wrongPath, &wrongVersion, &wrongColumn, &mixedIndex, &mixedSnapshot, &legacy}) {
                checkRejected(propose(*body, proposal.GetTxId()), "prepared generated column build");
            }
            const auto identical = propose(exact, proposal.GetTxId());
            UNIT_ASSERT_VALUES_EQUAL_C(identical.GetStatus(), TResult::PREPARED, identical.DebugString());
            UNIT_ASSERT(google::protobuf::util::MessageDifferencer::Equals(
                GetDataShardTableDescription(runtime, "/MyRoot/Table"), before));
        }

        plans.Stop().Unblock();
        if (Initiate) {
            runtime.WaitFor("original build owns the column", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            const auto initiated = GetDataShardTableDescription(runtime, "/MyRoot/Table");
            UNIT_ASSERT_VALUES_EQUAL(FindColumn(initiated, "g")->GetBuildIndexId(), buildId);
            wrongBuild.MutableInitiateBuildIndex()->SetTableSchemaVersion(initiated.GetTableSchemaVersion() + 1);
            wrongBuild.MutableSeqNo()->SetGeneration(exact.GetSeqNo().GetGeneration() + 1);
            checkRejected(propose(wrongBuild, Max<ui64>() - 1), "build identity");
        }
        scans.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto published = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(published, "g")->GetIsBuildInProgress());
    }

    Y_UNIT_TEST(OldSchemaImportCannotRaceGeneratedBackfill) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto mediator = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        const auto sender = runtime.AllocateEdgeActor();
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
        const auto finishImport = [&](const auto& import) {
            runtime.WaitFor("ImportData response", [&] { return import.HasValue(); }, TDuration::Seconds(30));
            return import.GetValue().operation();
        };
        const auto checkImport = [&](const auto& import, auto expectedStatus) {
            const auto operation = finishImport(import);
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), expectedStatus, operation.DebugString());
        };
        checkImport(ImportGeneratedTestData(runtime, "10,10\n20,20\n30,30\n40,40\n", {"key", "a"}),
            Ydb::StatusIds::SUCCESS);

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> imports(runtime, [](const auto& event) {
            return !IsGeneratedUpload(event);
        });
        const auto update = ImportGeneratedTestData(runtime, "10,100\n", {"key", "a"});
        runtime.WaitFor("old-schema update upload", [&] { return imports.size() == 1; }, TDuration::Seconds(30));
        const auto insert = ImportGeneratedTestData(runtime, "5,150\n", {"key", "a"});
        runtime.WaitFor("old-schema insert upload", [&] { return imports.size() == 2; }, TDuration::Seconds(30));
        const auto afterPublication = ImportGeneratedTestData(runtime, "10,1000\n", {"key", "a"});
        runtime.WaitFor("old-schema delayed upload", [&] { return imports.size() == 3; }, TDuration::Seconds(30));
        for (const auto& event : imports) {
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetRowScheme().ValueColumnIdsSize(), 1);
        }

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> backfill(runtime, IsGeneratedUpload);
        const auto buildId = ++txId;
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        SendStoredGeneratedBuildRequest(runtime, sender, std::move(request));
        runtime.WaitFor("backfill computed using the original value", [&] { return !backfill.empty(); }, TDuration::Seconds(30));
        const auto& first = backfill.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(TSerializedCellVec(first.GetRows(0).GetValueColumns()).GetCells()[0].AsValue<i32>(), 11);

        imports.Unblock(1);
        const auto updateResult = finishImport(update);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> checkpoint(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetId() == buildId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS
                && !record.GetLastKeyAck().empty();
        });
        backfill.Unblock(1);
        runtime.WaitFor("first successful backfill checkpoint", [&] { return !checkpoint.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_GE(TSerializedCellVec(checkpoint.front()->Get()->Record.GetLastKeyAck()).GetCells()[0].AsValue<ui32>(), 10u);
        checkpoint.Stop().Unblock();

        imports.Unblock(1);
        const auto insertResult = finishImport(insert);
        backfill.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 4u, data.DebugString());
        for (size_t i = 0; i < rows.Size(); ++i) {
            const auto key = static_cast<i32>((i + 1) * 10);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[i]["key"]), static_cast<ui32>(key));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["a"]), key);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[i]["g"]), key + 1);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(updateResult.status(), Ydb::StatusIds::SCHEME_ERROR, updateResult.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(insertResult.status(), Ydb::StatusIds::SCHEME_ERROR, insertResult.DebugString());
        imports.Stop().Unblock();
        checkImport(afterPublication, Ydb::StatusIds::SCHEME_ERROR);

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "other" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        RebootTablet(runtime, shard, sender);
        checkImport(ImportGeneratedTestData(runtime, "10,200\n", {"key", "a"}), Ydb::StatusIds::BAD_REQUEST);
        checkImport(ImportGeneratedTestData(runtime, "10,200,201\n", {"key", "a", "g"}), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(GeneratedUploadPreservesCommittedShardWrites) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto mediator = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto table = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto keyId = FindColumn(table, "key")->GetId();
        const auto valueId = FindColumn(table, "a")->GetId();
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        for (ui32 key = 1; key <= 4; ++key) {
            UploadRow(runtime, table, 0, {keyId}, {valueId}, {TCell::Make(key)}, {TCell::Make<i32>(41)});
        }

        const auto buildId = ++txId;
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(4);
        SendStoredGeneratedBuildRequest(runtime, runtime.AllocateEdgeActor(), std::move(request));
        runtime.WaitFor("generated upload evaluated before concurrent writes", [&] { return !uploads.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        const auto& pending = uploads.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(pending.RowsSize(), 4);
        for (ui32 key = 1; key <= 4; ++key) {
            const auto& row = pending.GetRows(key - 1);
            const TSerializedCellVec keyCells(row.GetKeyColumns());
            const TSerializedCellVec valueCells(row.GetValueColumns());
            UNIT_ASSERT_VALUES_EQUAL(keyCells.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(valueCells.GetCells().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(keyCells.GetCells().front().AsValue<ui32>(), key);
            UNIT_ASSERT_VALUES_EQUAL(valueCells.GetCells().front().AsValue<i32>(), 42);
        }

        const auto active = DescribePath(runtime, "/MyRoot/Table", true);
        const auto* generated = FindColumn(active, "g");
        UNIT_ASSERT(generated && generated->GetIsBuildInProgress());
        const auto upsert = [&](ui32 key, const TCell& value, const TCell& result) {
            WriteOp(runtime, TTestTxConfig::SchemeShard, ++txId, "/MyRoot/Table", 0,
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT, {keyId, valueId, generated->GetId()},
                TSerializedCellMatrix({TCell::Make(key), value, result}, 1, 3), true);
        };
        upsert(1, TCell::Make<i32>(99), TCell::Make<i32>(100));
        DeleteRow(runtime, ++txId, "/MyRoot/Table", 0, 2);
        DeleteRow(runtime, ++txId, "/MyRoot/Table", 0, 3);
        upsert(3, TCell(), TCell());

        uploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            build.DebugString());

        Ydb::TypedValue defaultValue;
        defaultValue.mutable_type()->set_type_id(Ydb::Type::UINT64);
        defaultValue.mutable_value()->set_uint64_value(1111);
        TestBuildColumn(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table",
            "default_value", defaultValue, Ydb::StatusIds::SUCCESS);
        env.TestWaitNotification(runtime, txId);
        const auto defaultBuild = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(defaultBuild.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE,
            defaultBuild.DebugString());

        const auto data = ReadTable(runtime, shard, "Table", {"key"}, {"key", "a", "g", "default_value"});
        const auto rows = NClient::TValue::Create(data)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL_C(rows.Size(), 3u, data.DebugString());
        for (size_t i = 0; i < rows.Size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(rows[i]["default_value"]), 1111);
        }
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[0]["key"]), 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[0]["a"]), 99);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[0]["g"]), 100);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[1]["key"]), 3);
        UNIT_ASSERT(rows[1]["a"].IsNull() && rows[1]["g"].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(rows[2]["key"]), 4);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[2]["a"]), 41);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(rows[2]["g"]), 42);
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
        // A lost successful reply kills the uploader and makes the scan retry its batch.
        const auto oldUploader = replies.front()->GetRecipientRewrite();
        runtime.Send(new IEventHandle(oldUploader, sender, new TEvPipeCache::TEvDeliveryProblem(shard, false)));
        runtime.WaitFor("same-build retry after lost reply", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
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
        UNIT_ASSERT_VALUES_EQUAL(submissions, 1u);
        const TAlignedPagePoolCounters allocator(runtime.GetAppData().Counters, "generated_column_backfill");
        UNIT_ASSERT_VALUES_EQUAL(allocator.TotalBytesAllocatedCntr->Val(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(GeneratedCounter(runtime, "UploadBufferBytes")->Val(), 0u);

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

    Y_UNIT_TEST(GeneratedAlterCopyRetryRetiresTransactionRouting) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alters(runtime, [](const auto& event) {
            const auto& tx = event->Get()->Record.GetTransaction(0);
            return tx.GetInternal() && tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        });
        const auto sender = runtime.AllocateEdgeActor();
        const auto buildId = ++txId;
        SendStoredGeneratedBuildRequest(runtime, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("hidden ALTER", [&] { return !alters.empty(); }, TDuration::Seconds(30));
        const auto oldAlterId = alters.front()->Get()->Record.GetTxId();
        const auto copyId = ++txId;
        TBlockEvents<TEvTxProxy::TEvProposeTransaction> copyPlans(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTransaction().GetTxId() == copyId;
        });
        AsyncCreateTable(runtime, copyId, "/MyRoot", R"(
            Name: "Copy" CopyFromTable: "/MyRoot/Table" IsBackup: true
        )");
        TestModificationResult(runtime, copyId, NKikimrScheme::StatusAccepted);
        runtime.WaitFor("copy planning", [&] { return !copyPlans.empty(); }, TDuration::Seconds(30));
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> refusal(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == oldAlterId;
        });
        TBlockEvents<TEvTxAllocatorClient::TEvAllocate> allocations(runtime, [&](const auto& event) {
            return event->Cookie == buildId;
        });
        alters.Stop().Unblock();
        runtime.WaitFor("copy conflicts with ALTER", [&] { return !refusal.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(refusal.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusMultipleModifications);
        refusal.Stop().Unblock();
        auto* ss = dynamic_cast<TSchemeShard*>(runtime.FindActor(ResolveTablet(runtime, TTestTxConfig::SchemeShard)));
        UNIT_ASSERT(ss);
        runtime.WaitFor("ALTER retry retires id", [&] {
            return !ss->IndexBuilds.at(TIndexBuildId(buildId))->AlterMainTableTxId;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(!ss->TxIdToIndexBuilds.contains(TTxId(oldAlterId)), "Refused ALTER retained stale build routing");
        runtime.SimulateSleep(TDuration::Seconds(40));
        UNIT_ASSERT_C(allocations.empty(), "Copy dependency must not consume retry transaction ids");
        copyPlans.Stop().Unblock();
        runtime.WaitFor("ALTER resumes after copy", [&] { return !allocations.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(allocations.size(), 1u);
        allocations.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        TestForgetBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT(!ss->TxIdToIndexBuilds.contains(TTxId(oldAlterId)));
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

    Y_UNIT_TEST_TWIN(GeneratedSchemaGuardRejectsDuplicateAfterBuildRemoval, ReplaceTable) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("generated build lock proposed", [&] { return !locks.empty(); }, TDuration::Seconds(30));
        const auto lockId = locks.front()->Get()->Record.GetTxId();

        // Cancellation progresses Locking again before the first proposal is accepted.
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        runtime.WaitFor("duplicate generated build lock proposed", [&] { return locks.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(locks.back()->Get()->Record.GetTxId(), lockId);
        UNIT_ASSERT_VALUES_EQUAL(locks.back()->Get()->Record.GetTransaction(0).DebugString(),
            locks.front()->Get()->Record.GetTransaction(0).DebugString());

        if (ReplaceTable) {
            TestDropTable(runtime, ++txId, "/MyRoot", "Table");
            env.TestWaitNotification(runtime, txId);
            const auto replacement = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
            UNIT_ASSERT_VALUES_UNEQUAL(replacement.GetPathDescription().GetSelf().GetPathId(),
                source.GetPathDescription().GetSelf().GetPathId());
        } else {
            TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" DropColumns { Name: "a" })");
            env.TestWaitNotification(runtime, txId);
        }

        TVector<NKikimrScheme::TEvModifySchemeTransactionResult> replies;
        auto observe = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& event) {
            if (event->Get()->Record.GetTxId() == lockId) {
                replies.push_back(event->Get()->Record);
            }
        });
        locks.Unblock(1);
        const auto rejected = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(rejected->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
            rejected->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(rejected->Get()->Record.DebugString(), "ApplyIf");
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", buildId));
        const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL_C(replies.front().GetStatus(), NKikimrScheme::StatusPreconditionFailed, replies.front().DebugString());

        // The build and its transaction routing have gone, but the delayed request still has its guard.
        locks.Stop().Unblock();
        runtime.WaitFor("duplicate generated build lock refused", [&] { return replies.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(replies.back().GetStatus(), NKikimrScheme::StatusPreconditionFailed, replies.back().DebugString());
        UNIT_ASSERT_STRING_CONTAINS(replies.back().DebugString(), "ApplyIf");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Table"), "next"));
    }

    Y_UNIT_TEST(DelayedGeneratedLockCannotOutliveRefusedBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableStoredGeneratedBackfill(runtime);
        ui64 txId = 100;
        CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        const auto buildId = ++txId;
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> locks(runtime, [](const auto& event) {
            return event->Sender == event->Recipient &&
                event->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
        });
        ForwardStoredGeneratedBuildRequest(runtime, TTestTxConfig::SchemeShard, sender, MakeStoredGeneratedIncrementRequest(runtime, buildId));
        runtime.WaitFor("original lock", [&] { return !locks.empty(); }, TDuration::Seconds(30));
        const auto lockId = locks.front()->Get()->Record.GetTxId();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        runtime.WaitFor("second lock", [&] { return locks.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(locks.back()->Get()->Record.GetTxId(), lockId);

        const auto foreignId = ++txId;
        TestLock(runtime, foreignId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, foreignId);
        locks.Unblock(1);
        const auto refused = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(refused->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", buildId));
        const auto missing = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        TestUnlock(runtime, ++txId, foreignId, "/MyRoot", "Table");
        env.TestWaitNotification(runtime, txId);

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransactionResult> delayed(runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == lockId;
        });
        locks.Stop().Unblock();
        runtime.WaitFor("delayed lock result", [&] { return !delayed.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_UNEQUAL_C(delayed.front()->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            delayed.front()->Get()->Record.DebugString());
        delayed.Stop().Unblock();
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Table" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
    }

    Y_UNIT_TEST(GeneratedLockSchemaGuardBindsTargetWithoutBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        ui64 txId = 100;
        const auto source = CreateGeneratedSourceTable(runtime, env, txId, "Int32");
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Other"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(++txId, TTestTxConfig::SchemeShard);
        auto& lock = *request->Record.AddTransaction();
        lock.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateLock);
        lock.SetInternal(true);
        lock.SetWorkingDir("/MyRoot");
        lock.MutableLockConfig()->SetName("Other");
        auto& guard = *lock.AddApplyIf();
        guard.SetPathOwnerId(source.GetPathDescription().GetSelf().GetSchemeshardId());
        guard.SetPathId(source.GetPathDescription().GetSelf().GetPathId());
        guard.SetPathVersion(source.GetPathDescription().GetTable().GetTableSchemaVersion());
        guard.SetCheckEntityVersion(true);
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
        const auto reply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvModifySchemeTransactionResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Record.GetStatus(), NKikimrScheme::StatusPreconditionFailed,
            reply->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.DebugString(), "ApplyIf");
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(Name: "Other" Columns { Name: "next" Type: "Uint32" })");
        env.TestWaitNotification(runtime, txId);
        UNIT_ASSERT(FindColumn(DescribePath(runtime, "/MyRoot/Other"), "next"));
    }
}
