#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/core/tx/schemeshard/ut_helpers/mediator_timecast.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/library/testlib/helpers.h>

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

void EnableGeneratedColumns(TTestActorRuntime& runtime) {
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);
    runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
    runtime.GetAppData().FeatureFlags.SetEnableGeneratedVirtual(true);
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

    TVector<TString> dependencies(generated.GetDependencyColumnNames().begin(), generated.GetDependencyColumnNames().end());
    UNIT_ASSERT_VALUES_EQUAL_C(dependencies.size(), expectedDependencies.size(), "dependency mismatch: " << generated.ShortDebugString());
    for (size_t i = 0; i < expectedDependencies.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(dependencies[i], expectedDependencies[i]);
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TSchemeShardGeneratedColumnsTest) {
    Y_UNIT_TEST(AddStoredGeneratedRequiresSeparateFeatureFlag) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto planSteps = AdvanceFakeMediatorSteps(runtime);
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
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (let row '('('a (Int32 '41))))
            (return (AsList (UpdateRow '__user__Table key row)))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);

        Ydb::TypedValue type;
        type.mutable_type()->set_type_id(Ydb::Type::INT32);
        const auto sender = runtime.AllocateEdgeActor();
        const auto makeRequest = [&](ui64 id) {
            auto request = CreateBuildColumnRequest(id, "/MyRoot", "/MyRoot/Table", "g", type);
            auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()
                ->mutable_column(0)->mutable_default_from_expression();
            expression->SetExprText("a + 1");
            expression->SetStored(true);
            expression->AddDependencyColumnNames("a");
            return request;
        };

        auto disabled = makeRequest(++txId);
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, disabled.release());
        auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
            response->Get()->Record.DebugString());
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        UNIT_ASSERT(!FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "g"));

        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(true);
        runtime.GetAppData().FeatureFlags.SetEnableDefaultFromExpression(true);
        auto writable = makeRequest(++txId);
        auto* defaultExpression = writable->Record.MutableSettings()->mutable_column_build_operation()
            ->mutable_column(0)->mutable_default_from_expression();
        defaultExpression->SetWritable(true);
        defaultExpression->SetExprText("42");
        defaultExpression->ClearDependencyColumnNames();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, writable.release());
        response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST,
            response->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.DebugString(),
            "Column addition with a DEFAULT expression is not supported");
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));

        Ydb::Type listType;
        *listType.mutable_list_type()->mutable_item() = type.type();
        Ydb::Type unspecifiedType;
        unspecifiedType.set_type_id(Ydb::Type::PRIMITIVE_TYPE_ID_UNSPECIFIED);
        const Ydb::Type* invalidTypes[] = {nullptr, &listType, &unspecifiedType};
        for (const auto* invalidType : invalidTypes) {
            auto invalid = makeRequest(++txId);
            auto* literal = invalid->Record.MutableSettings()->mutable_column_build_operation()
                ->mutable_column(0)->mutable_default_from_literal();
            if (invalidType) {
                *literal->mutable_type() = *invalidType;
            } else {
                literal->clear_type();
            }
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, invalid.release());
            response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST,
                response->Get()->Record.DebugString());
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, GetBuildIndexRequest("/MyRoot", txId));
            const auto get = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(get->Get()->Record.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED,
                get->Get()->Record.DebugString());
        }
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));

        const auto buildId = ++txId;
        auto enabled = makeRequest(buildId);
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> alter(runtime, [](const auto& event) {
            const auto& transactions = event->Get()->Record.GetTransaction();
            return transactions.size() == 1 && transactions[0].GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
        });
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, enabled.release());
        response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            response->Get()->Record.DebugString());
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
        UNIT_ASSERT_STRING_CONTAINS(ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"}).DebugString(), "Int32: 42");
    }

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedKeepsProtocolWhenFeatureIsDisabled, EnableDefaults) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(EnableDefaults));
        auto planSteps = AdvanceFakeMediatorSteps(runtime);
        EnableGeneratedColumns(runtime);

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
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (let row '('('a (Int32 '41))))
            (return (AsList (UpdateRow '__user__Table key row)))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);

        Ydb::TypedValue type;
        type.mutable_type()->set_type_id(Ydb::Type::INT32);
        const auto buildId = ++txId;
        auto request = CreateBuildColumnRequest(buildId, "/MyRoot", "/MyRoot/Table", "g", type);
        auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()
            ->mutable_column(0)->mutable_default_from_expression();
        expression->SetExprText("a + 1");
        expression->SetStored(true);
        expression->AddDependencyColumnNames("a");

        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> initiation(runtime, [](const auto& event) {
            for (const auto& tx : event->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateColumnBuild) {
                    return true;
                }
            }
            return false;
        });
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
        auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            response->Get()->Record.DebugString());
        runtime.WaitFor("generated column build initiation", [&] { return !initiation.empty(); }, TDuration::Seconds(30));
        const auto during = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindColumn(during, "g"));
        UNIT_ASSERT(FindColumn(during, "g")->GetIsBuildInProgress());

        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(false);
        runtime.GetAppData().FeatureFlags.SetEnableAddColumnGeneratedStored(false);
        initiation.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);

        NKikimrMiniKQL::TResult snapshots;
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
        UNIT_ASSERT_STRING_CONTAINS(ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"}).DebugString(), "Int32: 42");

        TestBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", "/MyRoot/Table", "by_a", {"a"});
        env.TestWaitNotification(runtime, txId);
        const auto index = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(index.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, index.DebugString());
    }


    Y_UNIT_TEST(CancelledGeneratedColumnUploadCannotWriteIntoNextBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto planSteps = AdvanceFakeMediatorSteps(runtime);
        EnableGeneratedColumns(runtime);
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
        const auto startBuild = [&](const TString& expr) {
            Ydb::TypedValue type;
            type.mutable_type()->set_type_id(Ydb::Type::INT32);
            auto request = CreateBuildColumnRequest(++txId, "/MyRoot", "/MyRoot/Table", "g", type);
            auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()
                ->mutable_column(0)->mutable_default_from_expression();
            expression->SetExprText(expr);
            expression->SetStored(true);
            expression->AddDependencyColumnNames("key");
            ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
            const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.DebugString());
            return txId;
        };
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.GetFillIfUnset();
        });
        const auto firstBuild = startBuild("CAST(key AS Int32) + 10");
        runtime.WaitFor("first generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!scans.front()->Get()->Record.HasSnapshotStep());
        UNIT_ASSERT(!scans.front()->Get()->Record.HasSnapshotTxId());
        /* Backlog: https://github.com/ydb-platform/ydb/issues/59562
        const auto firstScan = scans.front()->Get()->Record;
        */
        scans.Unblock(1);
        runtime.WaitFor("first generated column upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        const auto firstRequest = uploads.front()->Get()->Record;
        const auto firstColumnId = firstRequest.GetFillIfUnsetColumnId();
        UNIT_ASSERT(firstColumnId);
        UNIT_ASSERT_VALUES_EQUAL(firstRequest.GetFillIfUnsetBuildIndexId(), firstBuild);
        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        for (const auto& row : uploads.front()->Get()->Record.GetRows()) {
            rows->emplace_back(TSerializedCellVec(row.GetKeyColumns()), row.GetValueColumns());
        }
        UNIT_ASSERT_VALUES_EQUAL(rows->size(), 1u);
        uploads.Stop();
        TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", firstBuild);
        env.TestWaitNotification(runtime, firstBuild);
        UNIT_ASSERT(!FindColumn(DescribePath(runtime, "/MyRoot/Table"), "g"));
        scans.clear();
        RebootTablet(runtime, shard, sender);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        const auto secondBuild = startBuild("CAST(key AS Int32) + 20");
        runtime.WaitFor("second generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(scans.front()->Get()->Record.GetId(), secondBuild);
        const auto secondSchema = DescribePath(runtime, "/MyRoot/Table");
        const auto secondColumnId = FindColumn(secondSchema, "g")->GetId();
        UNIT_ASSERT_VALUES_UNEQUAL(firstColumnId, secondColumnId);
        RebootTablet(runtime, shard, sender);
        // Model an old uploader whose first name resolution completes after cancellation:
        // it sees the new column id/schema version, but still carries the old scan's rows.
        auto types = std::make_shared<NTxProxy::TUploadTypes>();
        Ydb::Type keyType, valueType;
        keyType.set_type_id(Ydb::Type::UINT32);
        valueType.set_type_id(Ydb::Type::INT32);
        types->emplace_back("key", keyType);
        types->emplace_back("g", valueType);
        const auto uploadSender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> staleRequests(runtime, [](const auto& event) {
            return event->Get()->Record.GetFillIfUnset();
        });
        runtime.Register(NTxProxy::CreateUploadColumnBuild(uploadSender, "/MyRoot", "/MyRoot/Table", types, rows,
            NTxProxy::TColumnBuildTarget{firstBuild, firstColumnId}));
        const auto staleUpload = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(uploadSender);
        UNIT_ASSERT_VALUES_UNEQUAL_C(staleUpload->Get()->Status, Ydb::StatusIds::SUCCESS,
            "a cancelled build must not fill the next build's column");
        UNIT_ASSERT(staleRequests.empty()); // reject retargeting before sending rows
        staleRequests.Stop();

        const auto sendDirect = [&](ui64 buildId, ui32 columnId, ui64 schemaVersion) {
            auto request = MakeHolder<TEvDataShard::TEvUploadRowsRequest>();
            request->Record = firstRequest;
            request->Record.SetSchemaVersion(schemaVersion);
            request->Record.ClearCancelDeadlineMs();
            request->Record.MutableRowScheme()->SetValueColumnIds(0, secondColumnId);
            request->Record.SetFillIfUnsetBuildIndexId(buildId);
            request->Record.SetFillIfUnsetColumnId(columnId);
            runtime.SendToPipe(shard, uploadSender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(uploadSender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::SCHEME_CHANGED),
                response->Get()->Record.DebugString());
        };
        const auto secondVersion = secondSchema.GetPathDescription().GetTable().GetTableSchemaVersion();
        // DataShard checks both identities independently, even after reboot and
        // even when an uploader has obtained the current schema version.
        sendDirect(firstBuild, secondColumnId, secondVersion);
        sendDirect(secondBuild, firstColumnId, secondVersion);
        sendDirect(0, secondColumnId, secondVersion);
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> secondUploads(runtime, [](const auto& event) {
            return event->Get()->Record.GetFillIfUnset();
        });
        scans.Stop().Unblock();
        runtime.WaitFor("second build has an active scan", [&] { return !secondUploads.empty(); }, TDuration::Seconds(30));
        /* Backlog: https://github.com/ydb-platform/ydb/issues/59562
        // A delayed duplicate from the cancelled build must also be rejected
        // while the scan manager belongs to the next build.
        auto delayedScan = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        delayedScan->Record = firstScan;
        runtime.SendToPipe(shard, uploadSender, delayedScan.Release(), 0, GetPipeConfigWithRetries());
        const auto delayed = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvBuildIndexProgressResponse>(uploadSender);
        UNIT_ASSERT_VALUES_EQUAL_C(delayed->Get()->Record.GetStatus(), NKikimrIndexBuilder::BAD_REQUEST,
            delayed->Get()->Record.DebugString());
        */
        secondUploads.Stop().Unblock();
        env.TestWaitNotification(runtime, secondBuild);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", secondBuild);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto result = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        UNIT_ASSERT_STRING_CONTAINS(result.DebugString(), "Int32: 21");
        const auto ready = DescribePath(runtime, "/MyRoot/Table");
        sendDirect(secondBuild, secondColumnId, ready.GetPathDescription().GetTable().GetTableSchemaVersion());
        UNIT_ASSERT_STRING_CONTAINS(ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"}).DebugString(), "Int32: 21");
    }

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedColumnSurvivesRestart, RestartDataShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        auto planSteps = AdvanceFakeMediatorSteps(runtime);
        EnableGeneratedColumns(runtime);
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
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (let row '('('a (Int32 '41))))
            (return (AsList (UpdateRow '__user__Table key row)))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);

        Ydb::TypedValue type;
        type.mutable_type()->set_type_id(Ydb::Type::INT32);
        auto request = CreateBuildColumnRequest(++txId, "/MyRoot", "/MyRoot/Table", "g", type);
        auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)->mutable_default_from_expression();
        expression->SetExprText("a + 1");
        expression->SetStored(true);
        expression->AddDependencyColumnNames("a");
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
        auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        CheckGeneratedColumn(DescribePath(runtime, "/MyRoot/Table"), "g", "a + 1", true, {"a"});
        const auto building = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(FindDataShardColumn(building, "g")->GetBuildIndexId(), txId);
        RebootTablet(runtime, RestartDataShard ? shard : TTestTxConfig::SchemeShard, sender);
        scans.Stop().Unblock();
        env.TestWaitNotification(runtime, txId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", txId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE, build.DebugString());
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(after, "g", "a + 1", true, {"a"});
        UNIT_ASSERT(!FindColumn(after, "g")->GetIsBuildInProgress());
        UNIT_ASSERT_VALUES_EQUAL(FindDataShardColumn(GetDataShardTableDescription(runtime, "/MyRoot/Table"), "g")->GetBuildIndexId(), 0u);
        const auto rows = ReadTable(runtime, shard, "Table", {"key"}, {"key", "g"});
        UNIT_ASSERT_STRING_CONTAINS(rows.DebugString(), "Int32: 42");
    }

    /* Backlog: https://github.com/ydb-platform/ydb/issues/59901
    Y_UNIT_TEST_TWIN(BuildStoredGeneratedColumnRollbackWaitsForBusySchemeShard, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        auto planSteps = AdvanceFakeMediatorSteps(runtime);
        EnableGeneratedColumns(runtime);
        ui64 txId = 100;
        for (const TString name : {"Table", "Blocker"}) {
            TestCreateTable(runtime, ++txId, "/MyRoot", TStringBuilder()
                << "Name: \"" << name << "\" Columns { Name: \"key\" Type: \"Uint32\" } Columns { Name: \"a\" Type: \"Uint32\" } KeyColumnNames: [\"key\"]");
            env.TestWaitNotification(runtime, txId);
        }
        const auto shard = DescribePath(runtime, "/MyRoot/Table", true)
            .GetPathDescription().GetTablePartitions(0).GetDatashardId();
        NKikimrMiniKQL::TResult written;
        TString error;
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (return (AsList (UpdateRow '__user__Table key '('('a (Uint32 '41))))))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);
        const auto snapshot = CreateVolatileSnapshot(runtime, {"/MyRoot/Table"}, TDuration::Hours(1));
        UNIT_ASSERT_VALUES_EQUAL(LocalMiniKQL(runtime, shard, R"((
            (let key '('('key (Uint32 '1))))
            (return (AsList (UpdateRow '__user__Table key '('('a (Uint32 '43))))))
        ))", written, error), NKikimrProto::OK);
        UNIT_ASSERT_C(error.empty(), error);
        ui64 readId = 0;
        const auto checkOldRead = [&] {
            const auto description = DescribePath(runtime, "/MyRoot/Table").GetPathDescription();
            auto request = MakeHolder<TEvDataShard::TEvRead>();
            auto& record = request->Record;
            record.SetReadId(++readId);
            record.MutableTableId()->SetOwnerId(description.GetSelf().GetSchemeshardId());
            record.MutableTableId()->SetTableId(description.GetSelf().GetPathId());
            record.MutableTableId()->SetSchemaVersion(description.GetTable().GetTableSchemaVersion());
            for (const auto& column : description.GetTable().GetColumns()) {
                if (column.GetName() == "a") {
                    record.AddColumns(column.GetId());
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(record.ColumnsSize(), 1);
            snapshot.ToProto(record.MutableSnapshot());
            record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);
            const auto edge = TSerializedCellVec::Serialize(TVector<TCell>{});
            request->Ranges.emplace_back(edge, edge, true, true);
            const auto reader = runtime.AllocateEdgeActor();
            runtime.SendToPipe(shard, reader, request.Release());
            const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus().GetCode(),
                Ydb::StatusIds::SUCCESS, response->Get()->Record.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetRowsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetCells(0)[0].AsValue<ui32>(), 41u);
        };
        auto* limit = runtime.GetAppData().SchemeShardConfig.AddInFlightCounterConfig();
        limit->SetType(COUNTER_IN_FLIGHT_OPS_TxAlterTable);
        limit->SetInFlightLimit(1);
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        Ydb::TypedValue type;
        type.mutable_type()->set_type_id(Ydb::Type::INT32);
        const auto buildId = ++txId;
        auto request = CreateBuildColumnRequest(buildId, "/MyRoot", "/MyRoot/Table", "g", type);
        auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()
            ->mutable_column(0)->mutable_default_from_expression();
        expression->SetExprText(Cancel ? "CAST(key AS Int32)" : "unknown_function(key)");
        expression->SetStored(true);
        expression->AddDependencyColumnNames("key");
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
        const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("generated column installed before scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));

        checkOldRead();
        ui32 finalizes = 0;
        auto finalization = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](const auto& event) {
            if (event->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                NKikimrTxDataShard::TFlatSchemeTransaction tx;
                UNIT_ASSERT(tx.ParseFromString(event->Get()->Record.GetTxBody()));
                finalizes += tx.HasFinalizeBuildIndex();
            }
        });
        TBlockEvents<TEvDataShard::TEvProposeTransaction> blocker(runtime, [](const auto& event) {
            if (event->Get()->Record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return false;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(event->Get()->Record.GetTxBody()));
            return tx.HasAlterTable() && tx.GetAlterTable().GetName() == "Blocker";
        });
        const auto blockerTxId = ++txId;
        TestAlterTable(runtime, blockerTxId, "/MyRoot", R"(
            Name: "Blocker" Columns { Name: "b" Type: "Uint32" }
        )");
        runtime.WaitFor("another ALTER occupies the only slot", [&] { return !blocker.empty(); }, TDuration::Seconds(30));

        THashSet<ui64> dropTxIds;
        ui32 dropAttempts = 0;
        TBlockEvents<TEvSchemeShard::TEvModifySchemeTransaction> drops(runtime, [&](const auto& event) {
            for (const auto& tx : event->Get()->Record.GetTransaction()) {
                if (tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpDropColumnBuild) {
                    dropTxIds.insert(event->Get()->Record.GetTxId());
                    return ++dropAttempts > 1;
                }
            }
            return false;
        });
        ui32 rejectedDrops = 0;
        auto failures = runtime.AddObserver<TEvSchemeShard::TEvModifySchemeTransactionResult>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (dropTxIds.contains(record.GetTxId()) && record.GetStatus() == NKikimrScheme::StatusResourceExhausted) {
                ++rejectedDrops;
            }
        });
        if (Cancel) {
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        } else {
            scans.Stop().Unblock();
        }
        runtime.WaitFor("cleanup rejected by the real in-flight limit", [&] { return rejectedDrops > 0; }, TDuration::Seconds(30));
        runtime.WaitFor("cleanup retry or unsafe finalization", [&] { return !drops.empty() || finalizes > 0; }, TDuration::Seconds(30));
        if (finalizes) {
            env.TestWaitNotification(runtime, buildId);
        }
        const auto pending = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL_C(finalizes, 0u, "cleanup failure must not publish g: " << pending.DebugString());
        const auto* column = FindColumn(pending, "g");
        UNIT_ASSERT(column && column->GetIsBuildInProgress());

        checkOldRead();
        const auto held = drops.size();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        runtime.WaitFor("pending cleanup restored after restart", [&] { return drops.size() > held; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(finalizes, 0u);
        const auto recovered = DescribePath(runtime, "/MyRoot/Table");
        const auto* recoveredColumn = FindColumn(recovered, "g");
        UNIT_ASSERT_C(recoveredColumn && recoveredColumn->GetIsBuildInProgress(), recovered.DebugString());
        checkOldRead();
        blocker.Stop().Unblock();
        env.TestWaitNotification(runtime, blockerTxId);
        drops.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
        checkOldRead();
        const auto after = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindColumn(after, "g"));
        const auto local = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT(!FindDataShardColumn(local, "g"));
    }

    */

    Y_UNIT_TEST_TWIN(BuildStoredGeneratedColumnRollsBack, Cancel) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime, TTestEnvOptions().EnableAddColumsWithDefaults(true));
        EnableGeneratedColumns(runtime);
        ui64 txId = 100;
        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "Table"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);
        Ydb::TypedValue type;
        type.mutable_type()->set_type_id(Ydb::Type::INT32);
        auto request = CreateBuildColumnRequest(++txId, "/MyRoot", "/MyRoot/Table", "g", type);
        auto* expression = request->Record.MutableSettings()->mutable_column_build_operation()->mutable_column(0)->mutable_default_from_expression();
        expression->SetExprText(Cancel ? "CAST(key AS Int32)" : "unknown_function(key)");
        expression->SetStored(true);
        expression->AddDependencyColumnNames("key");
        const auto buildId = txId;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.release());
        auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvCreateResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        if (Cancel) {
            runtime.WaitFor("generated column scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
            TestCancelBuildIndex(runtime, ++txId, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        }
        scans.Stop().Unblock();
        env.TestWaitNotification(runtime, buildId);
        const auto build = TestGetBuildIndex(runtime, TTestTxConfig::SchemeShard, "/MyRoot", buildId);
        UNIT_ASSERT_VALUES_EQUAL_C(build.GetIndexBuild().GetState(), Cancel
            ? Ydb::Table::IndexBuildState::STATE_CANCELLED : Ydb::Table::IndexBuildState::STATE_REJECTED, build.DebugString());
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

    Y_UNIT_TEST(VirtualColumnAbsentFromDataShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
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
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        CheckGeneratedColumn(describe, "diff", "a - 1", /* expectedStored */ false, { "a" });

        const auto datashardSchema = GetDataShardTableDescription(runtime, "/MyRoot/Table");
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "key"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "a"));
        UNIT_ASSERT(FindDataShardColumn(datashardSchema, "sum"));
        UNIT_ASSERT_C(!FindDataShardColumn(datashardSchema, "diff"),
            "virtual generated column leaked into the datashard schema");
    }

    Y_UNIT_TEST(DropVirtualColumnDoesNotReachDataShard) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key" Type: "Uint64" }
              Columns { Name: "a" Type: "Int32" }
              Columns {
                  Name: "diff"
                  Type: "Int32"
                  DefaultFromExpression {
                      ExprText: "a - 1"
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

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

    Y_UNIT_TEST(TtlOnGeneratedColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
              TTLSettings {
                  Enabled { ColumnName: "expires" ExpireAfterSeconds: 3600 }
              }
        )",
            { { NKikimrScheme::StatusSchemeError, "Cannot enable TTL on generated column: 'expires'" } });
    }

    Y_UNIT_TEST(TtlOnDependencyColumnRejected) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
              TTLSettings {
                  Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 }
              }
        )",
            { { NKikimrScheme::StatusSchemeError, "it is used by generated column 'expires'" } });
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

    Y_UNIT_TEST(AddTtlOnDependencyAllowedAfterDropGenerated) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              Columns { Name: "key"     Type: "Uint32"    }
              Columns { Name: "created" Type: "Timestamp" }
              Columns {
                  Name: "expires"
                  Type: "Timestamp"
                  DefaultFromExpression {
                      ExprText: "created"
                      Stored: true
                      DependencyColumnNames: ["created"]
                  }
              }
              KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // Rejected while the generated column depends on "created"
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              TTLSettings { Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 } }
        )",
            { { NKikimrScheme::StatusInvalidParameter, "it is used by generated column 'expires'" } });

        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              DropColumns { Name: "expires" }
        )");
        env.TestWaitNotification(runtime, txId);

        // Allowed after the generated column is gone
        TestAlterTable(runtime, ++txId, "/MyRoot", R"(
              Name: "Table"
              TTLSettings { Enabled { ColumnName: "created" ExpireAfterSeconds: 3600 } }
        )");
        env.TestWaitNotification(runtime, txId);

        auto describe = DescribePath(runtime, "/MyRoot/Table");
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPathDescription().GetTable().GetTTLSettings().GetEnabled().GetColumnName(), "created");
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

    Y_UNIT_TEST(VirtualGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableGeneratedStored(true);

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
                      Stored: false
                      DependencyColumnNames: ["a"]
                  }
              }
              KeyColumnNames: ["key"]
        )",
            { { NKikimrScheme::StatusSchemeError, "VIRTUAL GENERATED columns are disabled" } });

        TestDescribeResult(DescribePath(runtime, "/MyRoot/Table"), { NLs::PathNotExist });
    }

    Y_UNIT_TEST(AlterAddStoredGeneratedColumnRequiresActiveBuild) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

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

    Y_UNIT_TEST(AlterAddStoredGeneratedColumnFeatureFlagDisabled) {
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        EnableGeneratedColumns(runtime);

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
}
