#include <ydb/core/base/blobstorage.h>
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

    Y_UNIT_TEST_TWIN(GeneratedAbortPreservesAcknowledgedProgress, DeliverProgress) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        const auto planStepObservers = AdvanceFakeMediatorSteps(runtime);
        EnableStoredGeneratedBackfill(runtime);

        ui64 txId = 100;
        ui64 owner = 0;
        TestCreateServerLessDb(runtime, env, txId, owner);
        const TString database = "/MyRoot/ServerLessDB";
        const TString path = database + "/Table";
        TestCreateTable(runtime, owner, ++txId, database, R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            Columns { Name: "a" Type: "Int32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId, owner);
        const auto table = DescribePath(runtime, owner, path, true);
        const auto shard = table.GetPathDescription().GetTablePartitions(0).GetDatashardId();
        constexpr ui32 rowCount = 4;
        SeedGeneratedInt32Rows(runtime, shard, rowCount);

        const auto schemeShard = ResolveTablet(runtime, owner);
        const auto buildId = ++txId;
        TActorId scanner;
        auto observeScanner = runtime.AddObserver<TEvents::TEvBootstrap>([&](const auto& event) {
            const auto actor = event->GetRecipientRewrite();
            if (!scanner && runtime.FindActorName(actor) == "TABLET_OPS_HOST_A") {
                scanner = actor;
            }
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, IsGeneratedUpload);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> reports(runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetId() == buildId;
        });
        auto request = MakeStoredGeneratedIncrementRequest(runtime, buildId);
        request->Record.SetDatabaseName(database);
        request->Record.MutableSettings()->set_source_path(path);
        request->Record.MutableSettings()->MutableScanSettings()->SetMaxBatchRows(1);
        const auto client = runtime.AllocateEdgeActor();
        ForwardStoredGeneratedBuildRequest(runtime, owner, client, std::move(request));
        const auto created = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(client);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("first upload and scan actor", [&] { return !uploads.empty() && scanner; });
        uploads.Unblock(1);
        runtime.WaitFor("first acknowledgement", [&] { return !reports.empty(); });
        const auto prefix = reports.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(prefix.GetStatus(), NKikimrIndexBuilder::IN_PROGRESS);
        UNIT_ASSERT_VALUES_EQUAL(prefix.GetMeteringStats().GetUploadRows(), 2u);

        if (DeliverProgress) {
            reports.Unblock(1);
            const auto stats = ReadSystemTable(runtime, owner, "IndexBuildShardStatus",
                {"Id", "OwnerShardIdx", "LocalShardIdx"}, {"LastKeyAck"});
            const auto rows = NClient::TValue::Create(stats)["Result"]["List"];
            UNIT_ASSERT_VALUES_EQUAL(TString(rows[0]["LastKeyAck"]), prefix.GetLastKeyAck());
        } else {
            reports.clear();
        }

        runtime.Send(new IEventHandle(scanner, client, new TEvBlobStorage::TEvGetResult(NKikimrProto::ERROR, 0, 0)), 0, true);
        runtime.WaitFor("scan storage abort", [&] { return !reports.empty(); });
        const auto& abort = reports.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(abort.GetStatus(), NKikimrIndexBuilder::ABORTED);
        UNIT_ASSERT(abort.HasMeteringStats());
        UNIT_ASSERT_VALUES_EQUAL(abort.GetLastKeyAck(), prefix.GetLastKeyAck());
        UNIT_ASSERT_VALUES_EQUAL(abort.GetMeteringStats().SerializeAsString(), prefix.GetMeteringStats().SerializeAsString());
        uploads.Stop().clear();

        TString retryFrom;
        bool retryInclusive = true;
        ui64 retryRound = 0;
        auto observeRetry = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == buildId) {
                retryFrom = record.GetKeyRange().GetFrom();
                retryInclusive = record.GetKeyRange().GetFromInclusive();
                retryRound = record.GetSeqNoRound();
            }
        });
        reports.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId, owner);
        UNIT_ASSERT_GT(retryRound, prefix.GetRequestSeqNoRound());
        UNIT_ASSERT_VALUES_EQUAL(retryFrom, prefix.GetLastKeyAck());
        UNIT_ASSERT(!retryInclusive);

        const auto build = TestGetBuildIndex(runtime, owner, database, buildId);
        UNIT_ASSERT_VALUES_EQUAL(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        const ui64 rowBytes = TSerializedCellVec::SerializedSize({TCell::Make<ui32>(1)})
            + TSerializedCellVec::SerializedSize({TCell::Make<i32>(41)});
        const auto billing = ReadSystemTable(runtime, owner, "IndexBuild", {"Id"},
            {"RowsBilled", "ReadRowsBilled", "BytesBilled", "ReadBytesBilled"});
        const auto totals = NClient::TValue::Create(billing)["Result"]["List"];
        UNIT_ASSERT_VALUES_EQUAL(totals.Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(totals[0]["RowsBilled"]), ui64(rowCount));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(totals[0]["ReadRowsBilled"]), ui64(rowCount));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(totals[0]["BytesBilled"]), rowCount * rowBytes);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(totals[0]["ReadBytesBilled"]), rowCount * (sizeof(ui32) + sizeof(i32)));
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
        const auto expectedInput = sizeof(key) + 2 * value.Size();
        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
        UNIT_ASSERT_VALUES_EQUAL(readBytes, expectedInput);
        UNIT_ASSERT_GT(readBytes, outputBytes);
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
        UNIT_ASSERT_VALUES_EQUAL(firstRequest.GetRowScheme().ValueColumnIdsSize(), 1);
        const auto firstColumnId = firstRequest.GetRowScheme().GetValueColumnIds(0);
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
        UNIT_ASSERT_VALUES_EQUAL(scans.front()->Get()->Record.GetId(), secondBuild);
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
            NTxProxy::TColumnBuildTarget{firstBuild, {firstColumnId}}));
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
            request->Record.MutableRowScheme()->SetValueColumnIds(0, columnId);
            request->Record.MutableFillIfUnset()->SetBuildIndexId(buildId);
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
        const auto firstColumnId = FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g")->GetId();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT_VALUES_EQUAL(TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId)
            .GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_CANCELLED);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        const TAlignedPagePoolCounters allocator(runtime.GetAppData().Counters, "generated_column_backfill");
        runtime.WaitFor("cancelled evaluators released", [&] {
            return allocator.TotalBytesAllocatedCntr->Val() == 0;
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
        const auto* buildingColumn = FindDataShardColumn(building, "g");
        UNIT_ASSERT(buildingColumn);
        UNIT_ASSERT_VALUES_EQUAL(buildingColumn->GetBuildIndexId(), buildId);
        const auto columnId = buildingColumn->GetId();
        UNIT_ASSERT_VALUES_UNEQUAL(columnId, 0u);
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
        THashSet<TActorId> finalizedShards;
        auto finalizations = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (!tx.HasFinalizeBuildIndex() || tx.GetFinalizeBuildIndex().GetBuildIndexId() != buildId) {
                return;
            }
            const auto& finalize = tx.GetFinalizeBuildIndex();
            UNIT_ASSERT_VALUES_EQUAL(finalize.BuildColumnIdsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(finalize.GetBuildColumnIds(0), columnId);
            UNIT_ASSERT(finalize.GetOutcome().HasApply());
            UNIT_ASSERT(!finalize.GetOutcome().GetApply().HasIndexPathId());
            UNIT_ASSERT(!finalize.HasSnapshotStep() && !finalize.HasSnapshotTxId());
            UNIT_ASSERT(!finalize.HasExtraSnapshotStep() && !finalize.HasExtraSnapshotTxId());
            finalizedShards.insert(event->GetRecipientRewrite());
        });
        pendingUploads.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        UNIT_ASSERT(finalizedShards.contains(ResolveTablet(runtime, shard)));
        UNIT_ASSERT(finalizedShards.contains(ResolveTablet(runtime, peerShard)));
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
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(counters[i]["ReadBytesProcessed"]), 4 * (sizeof(ui32) + sizeof(i32)));
        }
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
        checkImport(ImportGeneratedTestData(runtime, "10,200\n", {"key", "a"}), Ydb::StatusIds::SCHEME_ERROR);
        checkImport(ImportGeneratedTestData(runtime, "10,200,201\n", {"key", "a", "g"}), Ydb::StatusIds::SUCCESS);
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
