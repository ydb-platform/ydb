#include "kqp_script_executions.h"
#include "kqp_script_executions_impl.h"

#include <ydb/core/base/backtrace.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/fq/libs/checkpoint_storage/events/events.h>
#include <ydb/core/kqp/script_executions/common/kqp_script_execution_compression.h>
#include <ydb/core/kqp/script_executions/common/kqp_script_execution_retries.h>
#include <ydb/core/kqp/script_executions/common/kqp_script_executions.h>
#include <ydb/core/kqp/script_executions/finalization/kqp_finalize_script_service.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/util/proto_duration.h>

#include <ydb/library/table_creator/table_creator.h>
#include <ydb/library/testlib/common/test_utils.h>
#include <ydb/library/yql/dq/actors/compute/dq_checkpoints.h>
#include <ydb/library/yql/providers/common/http_gateway/ut_helpers/http_gateway_holder.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/services/ydb/ydb_common_ut.h>

#include <fmt/format.h>
#include <library/cpp/protobuf/interop/cast.h>
#include <library/cpp/protobuf/json/proto2json.h>

namespace NKikimr::NKqp {

using namespace Tests;
using namespace NSchemeShard;
using namespace fmt::literals;

namespace {

constexpr TDuration TestLeaseDuration = TDuration::Seconds(1);
constexpr TDuration TestTimeout = TDuration::Seconds(10);
constexpr TDuration TestOperationTtl = TDuration::Minutes(1);
constexpr TDuration TestResultsTtl = TDuration::Minutes(1);
const TString TestDatabase = CanonizePath(TestDomainName);

NKikimrSchemeOp::TColumnDescription Col(const TString& columnName, const char* columnType) {
    NKikimrSchemeOp::TColumnDescription desc;
    desc.SetName(columnName);
    desc.SetType(columnType);
    return desc;
}

NKikimrSchemeOp::TColumnDescription Col(const TString& columnName, NScheme::TTypeId columnType) {
    return Col(columnName, NScheme::TypeName(columnType));
}

[[maybe_unused]] NKikimrSchemeOp::TTTLSettings TtlCol(const TString& columnName) {
    NKikimrSchemeOp::TTTLSettings settings;
    auto* deleteTier = settings.MutableEnabled()->AddTiers();
    deleteTier->MutableDelete();
    deleteTier->SetApplyAfterSeconds(TDuration::Minutes(20).Seconds());
    settings.MutableEnabled()->SetExpireAfterSeconds(TDuration::Minutes(20).Seconds());
    settings.MutableEnabled()->SetColumnName(columnName);
    settings.MutableEnabled()->MutableSysSettings()->SetRunInterval(TDuration::Minutes(60).MicroSeconds());
    return settings;
}

const TVector<NKikimrSchemeOp::TColumnDescription> DEFAULT_COLUMNS = { Col("col1", NScheme::NTypeIds::Int32),
    Col("col2", NScheme::NTypeIds::Int32), Col("col3", NScheme::NTypeIds::String) };

const TVector<NKikimrSchemeOp::TColumnDescription> EXTENDED_COLUMNS = { Col("col1", NScheme::NTypeIds::Int32),
    Col("col2", NScheme::NTypeIds::Int32), Col("col3", NScheme::NTypeIds::String), Col("col4", NScheme::NTypeIds::JsonDocument),
    Col("col5", NScheme::NTypeIds::Interval) };

const TVector<TString> TEST_TABLE_PATH = { "test", "test_table" };

const TVector<TString> TEST_KEY_COLUMNS = { "col1" };

struct TScriptExecutionsYdbSetup {
    explicit TScriptExecutionsYdbSetup(
        bool enableScriptExecutionBackgroundChecks = false, bool secureScriptExecutions = false, bool enableFeatureFlagsConfigurator = false) {
        Init(enableScriptExecutionBackgroundChecks, secureScriptExecutions, enableFeatureFlagsConfigurator);
    }

    static void BackTraceSignalHandler(int signal) {
        NColorizer::TColors colors = NColorizer::AutoColors(Cerr);

        Cerr << colors.Red() << "======= " << signal << " call stack ========" << colors.Default() << Endl;
        FormatBackTrace(&Cerr);
        Cerr << colors.Red() << "===============================================" << colors.Default() << Endl;

        abort();
    }

    void Init(bool enableScriptExecutionBackgroundChecks, bool secureScriptExecutions, bool enableFeatureFlagsConfigurator) {
        EnableYDBBacktraceFormat();
        for (auto sig : { SIGILL, SIGSEGV }) {
            signal(sig, &TScriptExecutionsYdbSetup::BackTraceSignalHandler);
        }

        const auto& httpGatewayHolder = NYql::NTestHelpers::GetGlobalHttpGatewayHolder();

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableSecureScriptExecutions(secureScriptExecutions);

        MsgBusPort = PortManager.GetPort(2134);
        GrpcPort = PortManager.GetPort(2135);
        ServerSettings = MakeHolder<Tests::TServerSettings>(MsgBusPort);
        ServerSettings->SetEnableScriptExecutionOperations(true);
        ServerSettings->SetEnableScriptExecutionBackgroundChecks(enableScriptExecutionBackgroundChecks);
        ServerSettings->SetEnableSecureScriptExecutions(secureScriptExecutions);
        ServerSettings->SetEnableFeatureFlagsConfigurator(enableFeatureFlagsConfigurator);
        ServerSettings->SetGrpcPort(GrpcPort);
        ServerSettings->SetAppConfig(appConfig);
        ServerSettings->SetInitializeFederatedQuerySetupFactory(true);
        ServerSettings->SetKqpLoggerScope(httpGatewayHolder.LoggerScope);
        Server = MakeHolder<Tests::TServer>(*ServerSettings);
        Client = MakeHolder<Tests::TClient>(*ServerSettings);

        GetRuntime()->SetLogPriority(NKikimrServices::KQP_PROXY, NActors::NLog::PRI_DEBUG);
        GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
        GetRuntime()->SetDispatchTimeout(TestTimeout);
        Server->EnableGRpc(GrpcPort);
        Client->InitRootScheme();

        WaitInitScriptExecutionsTables();

        // Init sdk
        NYdb::TDriverConfig driverCfg;
        driverCfg.SetEndpoint(TStringBuilder() << "localhost:" << GrpcPort).SetDatabase(TestDatabase).SetAuthToken(BUILTIN_ACL_ROOT);
        YdbDriver = MakeHolder<NYdb::TDriver>(driverCfg);
        TableClient = MakeHolder<NYdb::NTable::TTableClient>(*YdbDriver);
        auto createSessionResult = TableClient->CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(createSessionResult.IsSuccess(), createSessionResult.GetIssues().ToString());
        TableClientSession = MakeHolder<NYdb::NTable::TSession>(createSessionResult.GetSession());

        const auto result = TableClientSession
                                ->ExecuteSchemeQuery(fmt::format(R"(
                GRANT ALL ON `/dc-1` TO `{user}`;
            )", "user"_a = BUILTIN_ACL_ROOT))
                                .ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToOneLineString());

        Cerr << "\n\n\n--------------------------- INIT FINISHED ---------------------------\n\n\n";
    }

    TTestActorRuntime* GetRuntime() {
        return Server->GetRuntime();
    }

    void WaitInitScriptExecutionsTables() {
        const auto timeout = TInstant::Now() + TestTimeout;
        while (!RunSelect42Script()) {
            if (TInstant::Now() > timeout) {
                UNIT_FAIL("Failed to init script executions tables");
            }
            Sleep(TDuration::MilliSeconds(10));
        }
    }

    bool RunSelect42Script() {
        const auto reply = RunQueryInDb("SELECT 42");
        if (reply->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return false;
        }

        WaitQueryFinish(reply->Get()->ExecutionId);
        return true;
    }

    TEvKqp::TEvScriptResponse::TPtr RunQueryInDb(const TString& query = "SELECT 42", TDuration resultsTtl = TestResultsTtl,
        const std::vector<NKikimrKqp::TScriptExecutionRetryState::TMapping> retryMapping = {}) {
        auto ev = THolder<TEvKqp::TEvScriptRequest>(NActors::NewEvent<TEvKqp::TEvScriptRequest>());
        ev->Record = GetQueryRequest(query);
        ev->ResultsTtl = resultsTtl;
        ev->RetryMapping = retryMapping;

        const auto edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Send(IEventHandle::Create(MakeKqpProxyID(GetRuntime()->GetNodeId()), edgeActor, ev.Release()));

        const auto reply = GetRuntime()->GrabEdgeEvent<TEvKqp::TEvScriptResponse>(edgeActor, TestTimeout);
        UNIT_ASSERT_C(reply, "CreateScript response is empty");

        return reply;
    }

    TString CheckRunQueryInDb(const TString& query = "SELECT 42", TDuration resultsTtl = TestResultsTtl,
        const std::vector<NKikimrKqp::TScriptExecutionRetryState::TMapping> retryMapping = {}) {
        const auto result = RunQueryInDb(query, resultsTtl, retryMapping);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        UNIT_ASSERT(result->Get()->ExecutionId);

        return result->Get()->ExecutionId;
    }

    // Creates query in db. Returns execution id
    TString CreateQueryInDb(const TString& query = "SELECT 42", TDuration leaseDuration = TestLeaseDuration,
        TDuration operationTtl = TestOperationTtl, TDuration resultsTtl = TestResultsTtl) {
        const TString executionId = CreateGuidAsString();

        NKikimrKqp::TScriptExecutionOperationMeta meta;
        SetDuration(leaseDuration, *meta.MutableLeaseDuration());
        SetDuration(operationTtl, *meta.MutableOperationTtl());
        SetDuration(resultsTtl, *meta.MutableResultsTtl());

        const auto edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Register(NPrivate::CreateCreateScriptOperationQueryActor(executionId, NActors::TActorId(), GetQueryRequest(query), meta),
            0, 0, TMailboxType::Simple, 0, edgeActor);

        const auto reply = GetRuntime()->GrabEdgeEvent<NPrivate::TEvPrivate::TEvCreateScriptOperationResponse>(edgeActor, TestTimeout);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(executionId, reply->Get()->ExecutionId);
        return reply->Get()->ExecutionId;
    }

    void CreateTableInDbSync(TVector<NKikimrSchemeOp::TColumnDescription> columns = DEFAULT_COLUMNS, i32 numberOfRequests = 1,
        TVector<TString> pathComponents = TEST_TABLE_PATH, TVector<TString> keyColumns = TEST_KEY_COLUMNS,
        TMaybe<NKikimrSchemeOp::TTTLSettings> ttlSettings = Nothing(), bool isSystemUser = false,
        TMaybe<NACLib::TDiffACL> tableAclDiff = Nothing())
    {
        TVector<TActorId> edgeActors;
        for (i32 i = 0; i < numberOfRequests; ++i) {
            edgeActors.push_back(CreateTableInDbAsync(columns, pathComponents, keyColumns, ttlSettings, isSystemUser, tableAclDiff));
        }
        WaitTableCreation(std::move(edgeActors));
    }

    TActorId CreateTableInDbAsync(TVector<NKikimrSchemeOp::TColumnDescription> columns = DEFAULT_COLUMNS,
        TVector<TString> pathComponents = TEST_TABLE_PATH, TVector<TString> keyColumns = TEST_KEY_COLUMNS,
        TMaybe<NKikimrSchemeOp::TTTLSettings> ttlSettings = Nothing(), bool isSystemUser = false,
        TMaybe<NACLib::TDiffACL> tableAclDiff = Nothing())
    {
        TActorId edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Register(
            CreateTableCreator(std::move(pathComponents), std::move(columns), std::move(keyColumns), NKikimrServices::KQP_PROXY,
                std::move(ttlSettings), {}, isSystemUser, {}, std::move(tableAclDiff)), 0, 0, TMailboxType::Simple, 0, edgeActor);
        return edgeActor;
    }

    void WaitTableCreation(TVector<TActorId> edgeActors) {
        for (const auto& actor : edgeActors) {
            const auto reply = GetRuntime()->GrabEdgeEvent<TEvTableCreator::TEvCreateTableResponse>(actor, TestTimeout);
            UNIT_ASSERT_C(reply, "CreateTable response is empty");
            UNIT_ASSERT_C(reply->Get()->Success, reply->Get()->Issues.ToOneLineString());
        }
    }

    void VerifyColumnsList(TVector<TString> pathComponents = TEST_TABLE_PATH,
        TVector<NKikimrSchemeOp::TColumnDescription> columns = DEFAULT_COLUMNS, bool isSystemUser = false,
        const std::optional<std::vector<NYdb::NScheme::TPermissions>>& effectivePermissions = std::nullopt)
    {
        NYdb::NTable::TTableClient client(*YdbDriver, NYdb::NTable::TClientSettings().AuthToken(""));
        const auto sessionResult = client.CreateSession().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(sessionResult.GetStatus(), NYdb::EStatus::SUCCESS, sessionResult.GetIssues().ToOneLineString());
        const auto result = sessionResult.GetSession().DescribeTable("/" + JoinPath({ "dc-1", JoinPath(pathComponents) })).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToOneLineString());

        const auto& tableDesc = result.GetTableDescription();
        const auto& existingColumns = tableDesc.GetColumns();
        UNIT_ASSERT_VALUES_EQUAL(existingColumns.size(), columns.size());

        THashSet<TString> existingNames;
        existingNames.reserve(existingColumns.size());
        for (const auto& col : existingColumns) {
            existingNames.emplace(col.Name);
        }

        for (const auto& col : columns) {
            UNIT_ASSERT_C(existingNames.contains(col.GetName()), "Column \"" << col.GetName() << "\" is not present");
        }

        if (effectivePermissions) {
            const auto& existingPermissions = tableDesc.GetEffectivePermissions();
            UNIT_ASSERT_VALUES_EQUAL(existingPermissions.size(), effectivePermissions->size());

            for (ui64 i = 0; i < existingPermissions.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(existingPermissions[i].Subject, effectivePermissions->at(i).Subject);
                UNIT_ASSERT_VALUES_EQUAL(existingPermissions[i].PermissionNames, effectivePermissions->at(i).PermissionNames);
            }
        }

        if (isSystemUser) {
            UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetOwner(), BUILTIN_ACL_METADATA);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(tableDesc.GetOwner(), BUILTIN_ACL_ROOT);
        }
    }

    void FinalizeScriptLease(TString executionId, bool entryExists = true) {
        constexpr ui32 node = 0;
        const auto& edgeActor = GetRuntime()->AllocateEdgeActor(node);
        GetRuntime()->Register(NPrivate::CreateFinalizeScriptLeaseActor(edgeActor, TestDatabase, std::move(executionId)), node);

        auto reply = GetRuntime()->GrabEdgeEvent<NPrivate::TEvPrivate::TEvFinalizeScriptLeaseResult>(edgeActor, TestTimeout);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, Ydb::StatusIds::SUCCESS, reply->Get()->Issues.ToOneLineString());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Info.ExecutionEntryExists, entryExists);
    }

    NPrivate::TEvPrivate::TEvLeaseCheckResult::TPtr CheckLeaseStatus(TString executionId) {
        FinalizeScriptLease(executionId);

        constexpr ui32 node = 0;
        const auto& edgeActor = GetRuntime()->AllocateEdgeActor(node);
        GetRuntime()->Register(
            NPrivate::CreateCheckLeaseStatusActor(TestDatabase, std::move(executionId)), node, 0, TMailboxType::Simple, 0, edgeActor);

        auto reply = GetRuntime()->GrabEdgeEvent<NPrivate::TEvPrivate::TEvLeaseCheckResult>(edgeActor, TestTimeout);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, Ydb::StatusIds::SUCCESS, reply->Get()->Issues.ToOneLineString());
        return reply;
    }

    void CheckLeaseExistence(const TString& executionId, bool expectedExistence, std::optional<i32> expectedOperationStatus,
        i64 leaseGeneration = 1, NPrivate::ELeaseState leaseStatus = NPrivate::ELeaseState::ScriptRunning) {
        const TString sql = R"(
            DECLARE $database As Utf8;
            DECLARE $execution_id As Utf8;

            SELECT
                COUNT(*) AS number_leases,
                SOME(lease_generation) AS lease_generation,
                SOME(lease_state) AS lease_state
            FROM `.metadata/script_execution_leases`
            WHERE database = $database AND execution_id = $execution_id;

            SELECT
                operation_status
            FROM `.metadata/script_executions`
            WHERE database = $database AND execution_id = $execution_id;
        )";

        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(TestDatabase).Build() .AddParam("$execution_id").Utf8(executionId).Build();

        const auto result =
            TableClientSession->ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params.Build()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        {   // Lease info
            NYdb::TResultSetParser rs = result.GetResultSetParser(0);
            UNIT_ASSERT(rs.TryNextRow());

            const auto count = rs.ColumnParser("number_leases").GetUint64();
            UNIT_ASSERT_VALUES_EQUAL(count, expectedExistence ? 1 : 0);

            if (expectedExistence) {
                const auto leaseGenerationInDatabase = rs.ColumnParser("lease_generation").GetOptionalInt64();
                UNIT_ASSERT(leaseGenerationInDatabase);
                UNIT_ASSERT_VALUES_EQUAL(*leaseGenerationInDatabase, leaseGeneration);

                const auto leaseStatusInDatabase = rs.ColumnParser("lease_state").GetOptionalInt32();
                UNIT_ASSERT(leaseStatusInDatabase);
                UNIT_ASSERT_VALUES_EQUAL(*leaseStatusInDatabase, static_cast<i32>(leaseStatus));
            }
        }

        {   // Execution info
            NYdb::TResultSetParser rs = result.GetResultSetParser(1);
            UNIT_ASSERT(rs.TryNextRow());

            UNIT_ASSERT(rs.ColumnParser("operation_status").GetOptionalInt32() == expectedOperationStatus);
        }
    }

    TEvScriptLeaseUpdateResponse::TPtr UpdateLease(const TString& executionId, TDuration leaseDuration, i64 leaseGeneration = 1) {
        const auto edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Register(CreateScriptLeaseUpdateActor(edgeActor, TestDatabase, executionId, leaseDuration, leaseGeneration));

        auto reply = GetRuntime()->GrabEdgeEvent<TEvScriptLeaseUpdateResponse>(edgeActor, TestTimeout);
        UNIT_ASSERT_C(reply, "ScriptLeaseUpdate response is empty");

        return reply;
    }

    TEvGetScriptExecutionOperationResponse::TPtr GetScriptExecutionOperation(const TString& executionId) {
        FinalizeScriptLease(executionId);

        const auto edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Send(MakeKqpProxyID(GetRuntime()->GetFirstNodeId()), edgeActor,
            NActors::NewEvent<TEvGetScriptExecutionOperation>(
                TestDatabase, NOperationId::TOperationId(ScriptExecutionOperationFromExecutionId(executionId)), BUILTIN_ACL_ROOT));

        auto reply = GetRuntime()->GrabEdgeEvent<TEvGetScriptExecutionOperationResponse>(edgeActor, TestTimeout);
        UNIT_ASSERT_C(reply, "GetScriptExecutionOperation response is empty");

        return reply;
    }

    TEvFetchScriptResultsResponse::TPtr FetchScriptResults(
        const TString& executionId, i32 resultSetId, i64 offset = 0, i64 rowsLimit = 0, std::optional<TString> userSID = BUILTIN_ACL_ROOT) {
        const auto edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Send(MakeKqpProxyID(GetRuntime()->GetFirstNodeId()), edgeActor,
            NActors::NewEvent<TEvFetchScriptResultsRequest>(TestDatabase, executionId, std::move(userSID), resultSetId, offset, rowsLimit, 0, TInstant::Max()));

        auto reply = GetRuntime()->GrabEdgeEvent<TEvFetchScriptResultsResponse>(edgeActor, TestTimeout);
        UNIT_ASSERT_C(reply, "FetchScriptResults response is empty");

        return reply;
    }

    void WaitQueryFinish(const TString& executionId, TDuration timeoutDuration = TestTimeout) {
        const auto timeout = TInstant::Now() + timeoutDuration;
        while (true) {
            const auto getOperation = GetScriptExecutionOperation(executionId);
            const auto& ev = *getOperation->Get();

            UNIT_ASSERT_VALUES_EQUAL_C(ev.Status, Ydb::StatusIds::SUCCESS, ev.Issues.ToString());
            UNIT_ASSERT_C(ev.Metadata, "Expected not empty metadata for success get operation");

            Ydb::Query::ExecuteScriptMetadata deserializedMeta;
            ev.Metadata->UnpackTo(&deserializedMeta);
            UNIT_ASSERT_VALUES_EQUAL(deserializedMeta.execution_id(), executionId);
            UNIT_ASSERT_C(
                deserializedMeta.exec_mode() == Ydb::Query::EXEC_MODE_EXECUTE, Ydb::Query::ExecMode_Name(deserializedMeta.exec_mode()));

            const auto execStatus = deserializedMeta.exec_status();
            if (ev.Ready) {
                UNIT_ASSERT_C(execStatus == Ydb::Query::EXEC_STATUS_COMPLETED, Ydb::Query::ExecStatus_Name(execStatus));
                break;
            }

            UNIT_ASSERT_C(IsIn({ Ydb::Query::EXEC_STATUS_STARTING, Ydb::Query::EXEC_STATUS_RUNNING }, execStatus),
                Ydb::Query::ExecStatus_Name(execStatus));

            if (TInstant::Now() > timeout) {
                UNIT_FAIL("Failed to wait for query to finish: " << executionId);
            }

            Sleep(TDuration::MilliSeconds(100));
        }
    }

    void WaitOperationStatus(const TString& executionId, i32 expectedOperationStatus, TDuration timeoutDuration = TestTimeout) {
        Ydb::StatusIds::StatusCode lastOperationStatus = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
        const auto timeout = TInstant::Now() + timeoutDuration;
        while (true) {
            const TString sql = R"(
                DECLARE $database As Utf8;
                DECLARE $execution_id As Utf8;

                SELECT
                    operation_status
                FROM `.metadata/script_executions`
                WHERE database = $database AND execution_id = $execution_id;
            )";

            NYdb::TParamsBuilder params;
            params.AddParam("$database").Utf8(TestDatabase).Build() .AddParam("$execution_id").Utf8(executionId).Build();

            const auto result =
                TableClientSession->ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params.Build()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            NYdb::TResultSetParser rs = result.GetResultSetParser(0);
            UNIT_ASSERT(rs.TryNextRow());

            if (const auto operationStatus = rs.ColumnParser("operation_status").GetOptionalInt32()) {
                if (operationStatus == expectedOperationStatus) {
                    return;
                }
                lastOperationStatus = static_cast<Ydb::StatusIds::StatusCode>(*operationStatus);
            }

            if (TInstant::Now() > timeout) {
                UNIT_FAIL("Failed to wait for operation status, last status: " << lastOperationStatus << ", execution id: " << executionId);
            }

            Sleep(TDuration::MilliSeconds(100));
        }
    }

    void SetAtomicUploadFinalizationInProgress(const TString& executionId, i64 leaseGeneration = 1) {
        const TString sql = R"(
            DECLARE $database AS Utf8;
            DECLARE $execution_id AS Utf8;
            DECLARE $operation_status AS Int32;
            DECLARE $execution_status AS Int32;
            DECLARE $finalization_status AS Int32;
            DECLARE $customer_supplied_id AS Utf8;
            DECLARE $script_sinks AS JsonDocument;
            DECLARE $lease_deadline AS Timestamp;
            DECLARE $lease_state AS Int32;
            DECLARE $lease_generation AS Int64;

            UPDATE `.metadata/script_executions`
            SET
                operation_status = $operation_status,
                execution_status = $execution_status,
                finalization_status = $finalization_status,
                customer_supplied_id = $customer_supplied_id,
                script_sinks = $script_sinks,
                end_ts = CurrentUtcTimestamp()
            WHERE database = $database AND execution_id = $execution_id;

            UPSERT INTO `.metadata/script_execution_leases` (
                database, execution_id, lease_deadline, lease_generation, lease_state
            ) VALUES (
                $database, $execution_id, $lease_deadline, $lease_generation, $lease_state
            );
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database")
                .Utf8(TestDatabase)
                .Build()
            .AddParam("$execution_id")
                .Utf8(executionId)
                .Build()
            .AddParam("$operation_status")
                .Int32(Ydb::StatusIds::SUCCESS)
                .Build()
            .AddParam("$execution_status")
                .Int32(Ydb::Query::EXEC_STATUS_COMPLETED)
                .Build()
            .AddParam("$finalization_status")
                .Int32(static_cast<i32>(EFinalizationStatus::FS_COMMIT))
                .Build()
            .AddParam("$customer_supplied_id")
                .Utf8("test_job_id")
                .Build()
            .AddParam("$script_sinks")
                .JsonDocument("[]")
                .Build()
            .AddParam("$lease_deadline")
                .Timestamp(TInstant::Now() + TestLeaseDuration)
                .Build()
            .AddParam("$lease_state")
                .Int32(static_cast<i32>(NPrivate::ELeaseState::ScriptFinalizing))
                .Build()
            .AddParam("$lease_generation")
                .Int64(leaseGeneration)
                .Build();
        // clang-format on

        const auto result =
            TableClientSession->ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params.Build()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
    }

    std::optional<i32> GetFinalizationStatus(const TString& executionId) {
        const TString sql = R"(
            DECLARE $database AS Utf8;
            DECLARE $execution_id AS Utf8;

            SELECT finalization_status
            FROM `.metadata/script_executions`
            WHERE database = $database AND execution_id = $execution_id;
        )";

        NYdb::TParamsBuilder params;
        params.AddParam("$database").Utf8(TestDatabase).Build() .AddParam("$execution_id").Utf8(executionId).Build();

        const auto result =
            TableClientSession->ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params.Build()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        NYdb::TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser("finalization_status").GetOptionalInt32();
    }

private:
    NKikimrKqp::TEvQueryRequest GetQueryRequest(const TString& query) {
        NKikimrKqp::TEvQueryRequest queryProto;
        queryProto.SetUserToken(
            NACLib::TUserToken(BUILTIN_ACL_ROOT, TVector<NACLib::TSID>{ GetRuntime()->GetAppData().AllAuthenticatedUsers }).SerializeAsString());

        auto& req = *queryProto.MutableRequest();
        req.SetDatabase(TestDatabase);
        req.SetQuery(query);
        req.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        req.SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT);

        return queryProto;
    }

public:
    TPortManager PortManager;
    ui16 MsgBusPort = 0;
    ui16 GrpcPort = 0;
    THolder<Tests::TServerSettings> ServerSettings;
    THolder<Tests::TServer> Server;
    THolder<Tests::TClient> Client;
    THolder<NYdb::TDriver> YdbDriver;
    THolder<NYdb::NTable::TTableClient> TableClient;
    THolder<NYdb::NTable::TSession> TableClientSession;
};

}   // anonymous namespace

Y_UNIT_TEST_SUITE(ScriptExecutionsTest) {
    Y_UNIT_TEST(FetchUnpublishedResultSet) {
        TScriptExecutionsYdbSetup ydb;
        const auto executionId = ydb.CreateQueryInDb();
        const auto initial = ydb.FetchScriptResults(executionId, /* resultSetId */ 0);
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(initial->Get()->ResultSetNotReady);
        UNIT_ASSERT_STRING_CONTAINS(initial->Get()->Issues.ToString(), "Result set index is invalid");

        auto* runtime = ydb.GetRuntime();
        const auto edge = runtime->AllocateEdgeActor();
        runtime->Register(CreateSaveScriptExecutionResultMetaActor(edge, TestDatabase, executionId, R"([{}])", /* leaseGeneration */ 1));
        const auto saved = runtime->GrabEdgeEvent<TEvSaveScriptResultMetaFinished>(edge, TestTimeout);
        UNIT_ASSERT(saved);
        UNIT_ASSERT_VALUES_EQUAL(saved->Get()->Status, Ydb::StatusIds::SUCCESS);

        const auto legacy = ydb.FetchScriptResults(executionId, /* resultSetId */ 0);
        UNIT_ASSERT_VALUES_EQUAL(legacy->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(legacy->Get()->ResultSetNotReady);
        UNIT_ASSERT_STRING_CONTAINS(legacy->Get()->Issues.ToString(), "Results are not ready");

        const auto unpublished = ydb.FetchScriptResults(executionId, /* resultSetId */ 1);
        UNIT_ASSERT_VALUES_EQUAL(unpublished->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(unpublished->Get()->ResultSetNotReady);

        const auto negative = ydb.FetchScriptResults(executionId, /* resultSetId */ -1);
        UNIT_ASSERT_VALUES_EQUAL(negative->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(!negative->Get()->ResultSetNotReady);
        UNIT_ASSERT_STRING_CONTAINS(negative->Get()->Issues.ToString(), "Result set index is invalid");
    }

    Y_UNIT_TEST(FetchScriptResultsThroughProxy) {
        TScriptExecutionsYdbSetup ydb(false, /* secureScriptExecutions */ true);
        const auto executionId =
            ydb.CheckRunQueryInDb("SELECT 1 AS value UNION ALL SELECT 2 AS value UNION ALL SELECT 3 AS value ORDER BY value");
        ydb.WaitQueryFinish(executionId);

        const auto result = ydb.FetchScriptResults(executionId, 0, 1, 1);
        const auto& response = *result->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(response.Status, Ydb::StatusIds::SUCCESS, response.Issues.ToString());
        UNIT_ASSERT(response.HasMoreResults);
        UNIT_ASSERT(response.ResultSet);
        UNIT_ASSERT_VALUES_EQUAL(response.ResultSet->rows_size(), 1);
        NYdb::TResultSetParser parser(*response.ResultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("value").GetInt32(), 2);

        const auto missing = ydb.FetchScriptResults(executionId, /* resultSetId */ 1);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT(!missing->Get()->ResultSetNotReady);

        const auto denied = ydb.FetchScriptResults(executionId, 0, 0, 1, "another-user");
        UNIT_ASSERT_VALUES_EQUAL(denied->Get()->Status, Ydb::StatusIds::UNAUTHORIZED);
    }

    Y_UNIT_TEST(RunCheckLeaseStatus) {
        TScriptExecutionsYdbSetup ydb;

        const TString executionId = ydb.CreateQueryInDb();
        UNIT_ASSERT(executionId);

        const TInstant startLeaseTime = TInstant::Now();
        ydb.CheckLeaseExistence(executionId, true, std::nullopt);

        if (const auto checkResult = ydb.CheckLeaseStatus(executionId); TInstant::Now() - startLeaseTime < TestLeaseDuration) {
            UNIT_ASSERT_VALUES_EQUAL(checkResult->Get()->OperationStatus, Nothing());
            ydb.CheckLeaseExistence(executionId, true, std::nullopt);
            SleepUntil(startLeaseTime + TestLeaseDuration);
        }

        const auto checkResult = ydb.CheckLeaseStatus(executionId);
        UNIT_ASSERT_VALUES_EQUAL(checkResult->Get()->OperationStatus, Ydb::StatusIds::UNAVAILABLE);
        ydb.CheckLeaseExistence(executionId, false, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(RecoverZeroCheckpointAfterRunnerLoss) {
        using TStorage = NFq::TEvCheckpointStorage;
        TScriptExecutionsYdbSetup ydb;
        auto& runtime = *ydb.GetRuntime();
        const auto storage = runtime.AllocateEdgeActor();
        runtime.RegisterService(NYql::NDq::MakeCheckpointStorageID(), storage);

        constexpr ui64 leaseGeneration = 2;
        const TString graphId = CreateGuidAsString();
        NKikimrKqp::TScriptExecutionOperationMeta meta;
        meta.SetCheckpointId(graphId);
        meta.SetStreamingQueryPath("/query");
        meta.SetSaveQueryPhysicalGraph(true);
        SetDuration(TestLeaseDuration, *meta.MutableLeaseDuration());

        NKikimrKqp::TScriptExecutionRetryState retries;
        auto* mapping = retries.AddRetryPolicyMapping();
        mapping->AddStatusCode(Ydb::StatusIds::UNAVAILABLE);
        mapping->MutableBackoffPolicy()->SetRetryRateLimit(5);
        mapping->MutableBackoffPolicy()->SetRetryPeriodMs(1000);
        mapping->MutableBackoffPolicy()->SetBackoffPeriodMs(60000);

        NKikimrKqp::TQueryPhysicalGraph originalGraph;
        originalGraph.AddTasks()->SetTxId(17);
        const TCompressor compressor("zstd_6");
        const auto [method, graphBytes] = compressor.Compress(originalGraph.SerializeAsString());
        const auto check = [&](NFq::TCheckpoints checkpoints, bool expectRetry) {
            const TString executionId = ydb.CreateQueryInDb();
            NYdb::TParamsBuilder params;
            params.AddParam("$database").Utf8(TestDatabase).Build();
            params.AddParam("$execution").Utf8(executionId).Build();
            params.AddParam("$generation").Int64(leaseGeneration).Build();
            params.AddParam("$meta").JsonDocument(SerializeBinaryProto(meta)).Build();
            params.AddParam("$retries").JsonDocument(NProtobufJson::Proto2Json(retries)).Build();
            params.AddParam("$graph").String(graphBytes).Build();
            params.AddParam("$method").Utf8(method).Build();
            const auto update = ydb.TableClientSession->ExecuteDataQuery(R"(
                DECLARE $database AS Text;
                DECLARE $execution AS Text;
                DECLARE $generation AS Int64;
                DECLARE $meta AS JsonDocument;
                DECLARE $retries AS JsonDocument;
                DECLARE $graph AS String;
                DECLARE $method AS Text;
                UPDATE `.metadata/script_executions`
                SET meta = $meta, retry_state = $retries, lease_generation = $generation, graph_compressed = $graph,
                    graph_compression_method = $method, streaming_disposition = Json('{}')
                WHERE database = $database AND execution_id = $execution;
                UPDATE `.metadata/script_execution_leases`
                SET lease_generation = $generation, lease_deadline = CurrentUtcTimestamp()
                WHERE database = $database AND execution_id = $execution;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx(),
                params.Build()).ExtractValueSync();
            UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues());

            const auto owner = runtime.AllocateEdgeActor();
            runtime.Register(NPrivate::CreateFinalizeScriptLeaseActor(owner, TestDatabase, executionId));
            const auto lookup = runtime.GrabEdgeEvent<TStorage::TEvGetCheckpointsMetadataRequest>(storage, TestTimeout);
            UNIT_ASSERT(lookup);
            UNIT_ASSERT_VALUES_EQUAL(lookup->Get()->GraphId, graphId);
            UNIT_ASSERT(lookup->Get()->Statuses ==
                        TVector<NFq::ECheckpointStatus>({ NFq::ECheckpointStatus::PendingCommit, NFq::ECheckpointStatus::Completed }));
            runtime.Send(lookup->Sender, storage, NActors::NewEvent<TStorage::TEvGetCheckpointsMetadataResponse>(std::move(checkpoints), NYql::TIssues{}));

            const auto finalized = runtime.GrabEdgeEvent<NPrivate::TEvPrivate::TEvFinalizeScriptLeaseResult>(owner, TestTimeout);
            UNIT_ASSERT(finalized);
            UNIT_ASSERT_VALUES_EQUAL_C(finalized->Get()->Status, Ydb::StatusIds::SUCCESS, finalized->Get()->Issues);
            ydb.CheckLeaseExistence(executionId, expectRetry, Ydb::StatusIds::UNAVAILABLE, leaseGeneration, NPrivate::ELeaseState::WaitRetry);

            NYdb::TParamsBuilder key;
            key.AddParam("$database").Utf8(TestDatabase).Build();
            key.AddParam("$execution").Utf8(executionId).Build();
            const auto saved = ydb.TableClientSession->ExecuteDataQuery(R"(
                DECLARE $database AS Text;
                DECLARE $execution AS Text;
                SELECT graph_compressed, graph_compression_method, streaming_disposition FROM `.metadata/script_executions`
                WHERE database = $database AND execution_id = $execution;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx(),
                key.Build()).ExtractValueSync();
            UNIT_ASSERT_C(saved.IsSuccess(), saved.GetIssues());
            auto row = saved.GetResultSetParser(0);
            UNIT_ASSERT(row.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("graph_compression_method").GetOptionalUtf8().value(), method);
            NKikimrKqp::TQueryPhysicalGraph savedGraph;
            UNIT_ASSERT(savedGraph.ParseFromString(compressor.Decompress(row.ColumnParser("graph_compressed").GetOptionalString().value())));
            UNIT_ASSERT_VALUES_EQUAL(savedGraph.GetZeroCheckpointSaved(), expectRetry);
            UNIT_ASSERT_VALUES_EQUAL(savedGraph.GetTasks(0).GetTxId(), originalGraph.GetTasks(0).GetTxId());
            UNIT_ASSERT_VALUES_EQUAL(!row.ColumnParser("streaming_disposition").GetOptionalJson(), expectRetry);
        };

        for (auto status : { NFq::ECheckpointStatus::PendingCommit, NFq::ECheckpointStatus::Completed }) {
            check({ { graphId, { leaseGeneration, /* seqNo */ 1 }, status, {}, {} } }, /* expectRetry */ true);
        }

        check({ { graphId, { leaseGeneration - 1, /* seqNo */ 1 }, NFq::ECheckpointStatus::Completed, {}, {} } }, /* expectRetry */ false);
        check({}, /* expectRetry */ false);
    }

    Y_UNIT_TEST(UpdatesLeaseAfterExpiring) {
        TScriptExecutionsYdbSetup ydb;

        const TString executionId = ydb.CreateQueryInDb();
        UNIT_ASSERT(executionId);

        TInstant startLeaseTime = TInstant::Now();

        ydb.CheckLeaseExistence(executionId, true, std::nullopt);
        SleepUntil(startLeaseTime + TestLeaseDuration);

        startLeaseTime = TInstant::Now();
        TDuration leaseDuration = TDuration::Seconds(10);
        const auto updateResponse = ydb.UpdateLease(executionId, leaseDuration);
        UNIT_ASSERT_VALUES_EQUAL_C(updateResponse->Get()->Status, Ydb::StatusIds::SUCCESS, updateResponse->Get()->Issues.ToString());
        UNIT_ASSERT(updateResponse->Get()->ExecutionEntryExists);

        ydb.CheckLeaseExistence(executionId, true, std::nullopt);
        auto checkResult = ydb.CheckLeaseStatus(executionId);

        if (TInstant::Now() - startLeaseTime < leaseDuration) {
            UNIT_ASSERT_VALUES_EQUAL(checkResult->Get()->OperationStatus, Nothing());
        }
    }

    Y_UNIT_TEST(AttemptToUpdateDeletedLease) {
        TScriptExecutionsYdbSetup ydb;

        const TString executionId = ydb.CreateQueryInDb();
        UNIT_ASSERT(executionId);
        ydb.CheckLeaseExistence(executionId, true, std::nullopt);

        Sleep(TestLeaseDuration);

        auto checkResult = ydb.CheckLeaseStatus(executionId);
        UNIT_ASSERT_VALUES_EQUAL(checkResult->Get()->OperationStatus, Ydb::StatusIds::UNAVAILABLE);
        ydb.CheckLeaseExistence(executionId, false, Ydb::StatusIds::UNAVAILABLE);

        const auto updateResponse = ydb.UpdateLease(executionId, TestLeaseDuration);
        UNIT_ASSERT(!updateResponse->Get()->ExecutionEntryExists);
    }

    TString ExecuteQueryToRetry(TScriptExecutionsYdbSetup & ydb, TDuration backoffDuration) {
        NKikimrKqp::TScriptExecutionRetryState::TMapping retryMapping;
        retryMapping.AddStatusCode(Ydb::StatusIds::SCHEME_ERROR);
        auto& policy = *retryMapping.MutableExponentialDelayPolicy();
        policy.SetBackoffMultiplier(1.5);
        *policy.MutableInitialBackoff() = NProtoInterop::CastToProto(backoffDuration);
        *policy.MutableMaxBackoff() = NProtoInterop::CastToProto(backoffDuration);

        constexpr char TABLE_NAME[] = "test_table";
        const auto executionId = ydb.CheckRunQueryInDb(TStringBuilder() << "SELECT * FROM " << TABLE_NAME, TestResultsTtl, { retryMapping });

        const auto timeout = TInstant::Now() + TestTimeout;
        while (true) {
            const auto getOperation = ydb.GetScriptExecutionOperation(executionId);
            const auto& ev = *getOperation->Get();

            UNIT_ASSERT_VALUES_EQUAL_C(ev.Status, Ydb::StatusIds::SUCCESS, ev.Issues.ToString());
            UNIT_ASSERT_C(!ev.Ready, "Operation unexpectedly finished");
            UNIT_ASSERT_C(ev.Metadata, "Expected not empty metadata for success get operation");

            Ydb::Query::ExecuteScriptMetadata deserializedMeta;
            ev.Metadata->UnpackTo(&deserializedMeta);
            UNIT_ASSERT_VALUES_EQUAL(deserializedMeta.execution_id(), executionId);
            UNIT_ASSERT_C(
                deserializedMeta.exec_mode() == Ydb::Query::EXEC_MODE_EXECUTE, Ydb::Query::ExecMode_Name(deserializedMeta.exec_mode()));

            const auto execStatus = deserializedMeta.exec_status();
            if (execStatus == Ydb::Query::EXEC_STATUS_FAILED) {
                UNIT_ASSERT_STRING_CONTAINS(
                    ev.Issues.ToString(), "Script execution operation failed with code SCHEME_ERROR and will be restarted");
                ydb.CheckLeaseExistence(executionId, true, Ydb::StatusIds::SCHEME_ERROR, 1, NPrivate::ELeaseState::WaitRetry);
                break;
            }

            UNIT_ASSERT_C(IsIn({ Ydb::Query::EXEC_STATUS_STARTING, Ydb::Query::EXEC_STATUS_RUNNING }, execStatus),
                Ydb::Query::ExecStatus_Name(execStatus));

            if (TInstant::Now() > timeout) {
                UNIT_FAIL("Failed to wait for query to finish (before retry)");
            }

            Sleep(TDuration::MilliSeconds(100));
        }

        ydb.WaitQueryFinish(ydb.CheckRunQueryInDb(TStringBuilder() << R"(
            CREATE TABLE )" << TABLE_NAME << R"( (
                PRIMARY KEY (Key)
            ) AS
                SELECT 42 AS Key, "Some-Val" AS Value
        )"));

        return executionId;
    }

    void CheckQueryResults(TScriptExecutionsYdbSetup & ydb, const TString& executionId) {
        const auto scriptResults = ydb.FetchScriptResults(executionId, 0);
        const auto& ev = *scriptResults->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(ev.Status, Ydb::StatusIds::SUCCESS, ev.Issues.ToString());
        UNIT_ASSERT(!ev.HasMoreResults);
        UNIT_ASSERT(ev.ResultSet);

        const auto& resultSet = *ev.ResultSet;
        UNIT_ASSERT_VALUES_EQUAL(resultSet.rows_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.columns_size(), 2);

        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Key").GetInt32(), 42);
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Value").GetString(), "Some-Val");
    }

    Y_UNIT_TEST(RestartQueryWithGetOperation) {
        constexpr TDuration BACKOFF_DURATION = TDuration::Seconds(5);

        TScriptExecutionsYdbSetup ydb;

        const auto executionId = ExecuteQueryToRetry(ydb, BACKOFF_DURATION);

        Sleep(BACKOFF_DURATION);
        ydb.WaitQueryFinish(executionId);

        CheckQueryResults(ydb, executionId);
    }

    Y_UNIT_TEST(BackgroundOperationRestart) {
        constexpr TDuration BACKOFF_DURATION = TDuration::Seconds(5);

        TScriptExecutionsYdbSetup ydb(/* enableScriptExecutionBackgroundChecks */ true);

        const auto executionId = ExecuteQueryToRetry(ydb, BACKOFF_DURATION);

        // Wait background retry
        Sleep(BACKOFF_DURATION);
        ydb.WaitOperationStatus(executionId, Ydb::StatusIds::SUCCESS);

        ydb.CheckLeaseExistence(executionId, false, Ydb::StatusIds::SUCCESS);
        CheckQueryResults(ydb, executionId);
    }

    Y_UNIT_TEST(BackgroundOperationFinalization) {
        TScriptExecutionsYdbSetup ydb(/* enableScriptExecutionBackgroundChecks */ true);

        const TString executionId = ydb.CreateQueryInDb();
        UNIT_ASSERT(executionId);

        ydb.CheckLeaseExistence(executionId, true, std::nullopt);

        // Wait background finalization
        Sleep(TestLeaseDuration);
        ydb.WaitOperationStatus(executionId, Ydb::StatusIds::UNAVAILABLE);

        ydb.CheckLeaseExistence(executionId, false, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(GetOperationDuringAtomicUploadFinalization) {
        TScriptExecutionsYdbSetup ydb;

        const TString executionId = ydb.CreateQueryInDb();
        ydb.SetAtomicUploadFinalizationInProgress(executionId);
        UNIT_ASSERT(ydb.GetFinalizationStatus(executionId));

        for (size_t i = 0; i < 3; ++i) {
            const auto response = ydb.GetScriptExecutionOperation(executionId);
            const auto& ev = *response->Get();

            UNIT_ASSERT_VALUES_EQUAL_C(ev.Status, Ydb::StatusIds::SUCCESS, ev.Issues.ToString());
            UNIT_ASSERT(!ev.Ready);
            UNIT_ASSERT(ev.Metadata);

            Ydb::Query::ExecuteScriptMetadata metadata;
            ev.Metadata->UnpackTo(&metadata);
            UNIT_ASSERT_C(metadata.exec_status() == Ydb::Query::EXEC_STATUS_RUNNING, Ydb::Query::ExecStatus_Name(metadata.exec_status()));
            UNIT_ASSERT_STRING_CONTAINS(ev.Issues.ToString(), "wait finalization");
            UNIT_ASSERT_STRING_CONTAINS(ev.Issues.ToString(), "Info:");
            UNIT_ASSERT_C(!ev.Issues.ToString().Contains("Finalization is not complete"), ev.Issues.ToString());
        }

        UNIT_ASSERT(ydb.GetFinalizationStatus(executionId));

        const auto leaseCheck = ydb.CheckLeaseStatus(executionId);
        UNIT_ASSERT_VALUES_EQUAL(leaseCheck->Get()->Status, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(leaseCheck->Get()->EntryExists);
        UNIT_ASSERT(leaseCheck->Get()->OperationStatus);
        UNIT_ASSERT_VALUES_EQUAL(*leaseCheck->Get()->OperationStatus, Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(leaseCheck->Get()->ExecutionStatus);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(*leaseCheck->Get()->ExecutionStatus), static_cast<i32>(Ydb::Query::EXEC_STATUS_COMPLETED));

        UNIT_ASSERT(ydb.GetFinalizationStatus(executionId));
    }

    Y_UNIT_TEST(BackgroundChecksStartAfterRestart) {
        TScriptExecutionsYdbSetup ydb(/* enableScriptExecutionBackgroundChecks */ false);

        const TString executionId = ydb.CreateQueryInDb();
        UNIT_ASSERT(executionId);

        ydb.CheckLeaseExistence(executionId, true, std::nullopt);

        // Wait background finalization
        Sleep(TestLeaseDuration);
        TKqpFederatedQuerySetup setup;
        setup.ScriptExecutionSettings = { .EnableBackgroundLeaseChecks = true, .LeaseCheckStartupTimeout = TDuration::Zero() };
        ydb.GetRuntime()->Register(CreateKqpFinalizeScriptService({}, setup, nullptr));
        ydb.WaitOperationStatus(executionId, Ydb::StatusIds::UNAVAILABLE);

        ydb.CheckLeaseExistence(executionId, false, Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(UpdatesExistingTablePermissionsOnConsoleFeatureFlagChange) {
        TScriptExecutionsYdbSetup ydb(
            /* enableScriptExecutionBackgroundChecks */ false, /* secureScriptExecutions */ false, /* enableFeatureFlagsConfigurator */ true);
        const auto interruptsInheritance = [&](const TString& path) {
            const auto result = ydb.TableClientSession->DescribeTable(path).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            return result.GetTableDescription().GetInterruptInheritance();
        };
        const TVector<TString> paths = { TestDatabase + "/.metadata/script_executions", TestDatabase + "/.metadata/script_execution_leases",
            TestDatabase + "/.metadata/result_sets" };
        for (const auto& path : paths) {
            UNIT_ASSERT_C(!interruptsInheritance(path), path);
        }

        auto& runtime = *ydb.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        auto configure = MakeHolder<NConsole::TEvConsole::TEvConfigureRequest>();
        auto* item = configure->Record.AddActions()->MutableAddConfigItem()->MutableConfigItem();
        item->SetKind(NKikimrConsole::TConfigItem::FeatureFlagsItem);
        item->MutableUsageScope()->MutableTenantAndNodeTypeFilter()->SetTenant(TestDatabase);
        item->MutableConfig()->MutableFeatureFlags()->SetEnableSecureScriptExecutions(true);
        runtime.SendToPipe(MakeConsoleID(), sender, configure.Release());
        const auto response = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigureResponse>(sender, TestTimeout);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL_C(
            response->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS, response->Get()->Record.DebugString());

        for (const auto& path : paths) {
            NTestUtils::WaitFor(TestTimeout, "ACL inheritance to be interrupted on " + path, [&] {
                return interruptsInheritance(path);
            });
        }
    }

    Y_UNIT_TEST(TestSecureScriptExecutions) {
        TScriptExecutionsYdbSetup ydb;
        auto& runtime = *ydb.GetRuntime();
        const TVector<TString> admins = { "operations@" BUILTIN_ACL_DOMAIN, "maintenance@" BUILTIN_ACL_DOMAIN };
        runtime.GetAppData().AdministrationAllowedSIDs = admins;
        const auto executeScript = [&]() {
            NYdb::NQuery::TQueryClient client(*ydb.YdbDriver);
            const auto operation = client.ExecuteScript("SELECT 42").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(operation.Status().GetStatus(), NYdb::EStatus::SUCCESS, operation.Status().GetIssues().ToString());
            return TString(operation.Metadata().ExecutionId);
        };
        const auto executionId = executeScript();
        ydb.WaitQueryFinish(executionId);

        constexpr char reader[] = "reader@" BUILTIN_ACL_DOMAIN;
        for (const auto* path : { "/dc-1", "/dc-1/.metadata" }) {
            const auto result =
                ydb.TableClientSession->ExecuteSchemeQuery(fmt::format("GRANT ALL ON `{path}` TO `{sid}`", "path"_a = path, "sid"_a = reader))
                    .ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        NYdb::NQuery::TQueryClient readerClient(*ydb.YdbDriver, NYdb::NQuery::TClientSettings().AuthToken(reader));
        NYdb::NOperation::TOperationClient readerOperations(*ydb.YdbDriver, NYdb::TCommonClientSettings().AuthToken(reader));
        const std::vector<TString> tables = { "script_executions", "script_execution_leases", "result_sets" };
        const auto checkInheritedAccess = [&](bool allowed) {
            for (const auto& table : tables) {
                const auto sql = fmt::format("SELECT COUNT(*) FROM `.metadata/{table}`", "table"_a = table);
                const auto result = readerClient.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(
                    result.GetStatus(), allowed ? NYdb::EStatus::SUCCESS : NYdb::EStatus::SCHEME_ERROR, result.GetIssues().ToString());

                if (!allowed) {
                    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Cannot find table");
                }
            }
        };
        const auto checkTableSecurity = [&](bool secure, bool expectAdminGrants) {
            TVector<TVector<TString>> paths;
            paths.reserve(tables.size());
            for (const auto& table : tables) {
                paths.push_back({ ".metadata", table });
            }

            auto request = NTableCreator::BuildSchemeCacheNavigateRequest(paths, TestDatabase);
            for (auto& entry : request->ResultSet) {
                entry.SyncVersion = true;
            }

            const auto edge = runtime.AllocateEdgeActor();
            runtime.Send(MakeSchemeCacheID(), edge, NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(request.Release()));
            const auto response = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(edge, TestTimeout);
            UNIT_ASSERT(response);

            for (const auto& entry : response->Get()->Request->ResultSet) {
                UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
                UNIT_ASSERT_VALUES_EQUAL(entry.Self->Info.GetOwner(), BUILTIN_ACL_ROOT);
                const NACLib::TACL acl(entry.Self->Info.GetACL());
                UNIT_ASSERT_VALUES_EQUAL(acl.GetInterruptInheritance(), secure);
                UNIT_ASSERT_VALUES_EQUAL(acl.ACESize(), expectAdminGrants ? admins.size() : 0);

                if (expectAdminGrants) {
                    for (const auto& sid : admins) {
                        const NACLib::TUserToken token(sid, {});
                        UNIT_ASSERT(entry.SecurityObject->CheckAccess(NACLib::GenericUse, token));
                    }
                }
            }
        };
        const auto switchAccess = [&](bool allowed) {
            runtime.GetAppData().FeatureFlags.SetEnableSecureScriptExecutions(!allowed);
            const auto proxy = MakeKqpProxyID(runtime.GetNodeId());
            const auto edgeActor = runtime.AllocateEdgeActor();
            runtime.Send(proxy, edgeActor, NActors::NewEvent<TEvFeatureFlags::TEvChanged>());
            runtime.Send(proxy, edgeActor, NActors::NewEvent<TEvEnsureScriptExecutionTables>());
            const auto response = runtime.GrabEdgeEvent<TEvScriptExecutionsTablesCreationFinished>(edgeActor, TestTimeout);
            UNIT_ASSERT(response);
            UNIT_ASSERT_C(response->Get()->Success, response->Get()->Issues.ToOneLineString());
            ydb.WaitQueryFinish(executeScript());
            checkTableSecurity(!allowed, /* expectAdminGrants */ true);
            checkInheritedAccess(allowed);

            const auto owner = ydb.GetScriptExecutionOperation(executionId);
            UNIT_ASSERT_VALUES_EQUAL(owner->Get()->Status, Ydb::StatusIds::SUCCESS);
            const auto results = ydb.FetchScriptResults(executionId, /* resultSetId */ 0);
            UNIT_ASSERT_VALUES_EQUAL(results->Get()->Status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(results->Get()->ResultSet);
            UNIT_ASSERT_VALUES_EQUAL(results->Get()->ResultSet->rows_size(), 1);
            const auto operationId = NOperationId::TOperationId(ScriptExecutionOperationFromExecutionId(executionId));
            const auto other = readerOperations.Get<NYdb::NQuery::TScriptExecutionOperation>(operationId).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(other.Status().GetStatus(), allowed ? NYdb::EStatus::SUCCESS : NYdb::EStatus::UNAUTHORIZED);
        };

        checkTableSecurity(/* secure */ false, /* expectAdminGrants */ false);
        checkInheritedAccess(/* allowed */ true);
        switchAccess(/* allowed */ false);
        NYdb::NQuery::TQueryClient adminClient(*ydb.YdbDriver, NYdb::NQuery::TClientSettings().AuthToken(admins.front()));
        const auto altered =
            adminClient.ExecuteQuery("ALTER TABLE `.metadata/result_sets` ADD COLUMN acl_probe Utf8", NYdb::NQuery::TTxControl::NoTx())
                .ExtractValueSync();
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        switchAccess(/* allowed */ true);
        switchAccess(/* allowed */ false);
    }
}

Y_UNIT_TEST_SUITE(TestScriptExecutionsUtils) {
    Y_UNIT_TEST(TestRetryPolicyItem) {
        NKikimrKqp::TScriptExecutionRetryState retryState;

        {
            auto& mapping = *retryState.AddRetryPolicyMapping();
            mapping.AddStatusCode(Ydb::StatusIds::SCHEME_ERROR);
            mapping.MutableBackoffPolicy()->SetRetryRateLimit(42);
        }

        {
            auto& mapping = *retryState.AddRetryPolicyMapping();
            mapping.AddStatusCode(Ydb::StatusIds::UNAVAILABLE);
            mapping.AddStatusCode(Ydb::StatusIds::INTERNAL_ERROR);

            auto& policy = *mapping.MutableExponentialDelayPolicy();
            policy.SetBackoffMultiplier(1.5);
            *policy.MutableInitialBackoff() = NProtoInterop::CastToProto(TDuration::Seconds(1));
        }

        const auto checkStatus = [&](Ydb::StatusIds::StatusCode status, bool expectedPolicy) {
            const auto policy = TRetryPolicyItem::FromProto(status, retryState);
            UNIT_ASSERT_VALUES_EQUAL_C(expectedPolicy, policy && policy->PolicyInitialized, status);
        };

        checkStatus(Ydb::StatusIds::SCHEME_ERROR, true);
        checkStatus(Ydb::StatusIds::UNAVAILABLE, true);
        checkStatus(Ydb::StatusIds::INTERNAL_ERROR, true);
        checkStatus(Ydb::StatusIds::BAD_REQUEST, false);
    }

    Y_UNIT_TEST(TestRetryLimiterWithLinearBackoff) {
        constexpr ui64 RETRY_COUNT = 10;
        TInstant now = TInstant::Now();

        TRetryLimiter limiter;
        limiter.Assign(RETRY_COUNT, now, 0.0);
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, RETRY_COUNT);
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCounterUpdatedAt, now);
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryRate, 0.0);

        constexpr TDuration RETRY_PERIOD = TDuration::Seconds(1);
        constexpr TDuration BACKOFF_DURATION = TDuration::Seconds(1);

        {   // Retry rate limit
            TRetryPolicyItem policy(RETRY_COUNT, 0, RETRY_PERIOD, BACKOFF_DURATION);

            for (ui64 i = 0; i < 2 * RETRY_COUNT; ++i) {
                now += RETRY_PERIOD / (2 * RETRY_COUNT);
                if (i + 1 < 2 * RETRY_COUNT) {
                    UNIT_ASSERT_C(limiter.UpdateOnRetry(now, policy, now), i << ": " << limiter.RetryRate << ", error=" << limiter.LastError);
                    UNIT_ASSERT_DOUBLES_EQUAL_C(limiter.Backoff.SecondsFloat(),
                        (1.0 + 0.5 * static_cast<double>(i + 1)) * BACKOFF_DURATION.SecondsFloat(), 0.1, i << ": " << limiter.RetryRate);
                } else {
                    UNIT_ASSERT_C(!limiter.UpdateOnRetry(now, policy, now), limiter.RetryRate);
                    UNIT_ASSERT_STRING_CONTAINS(
                        limiter.LastError, TStringBuilder() << "failure rate " << limiter.RetryRate << " exceeds limit of " << RETRY_COUNT);
                }
            }
        }

        {   // Retry count limit
            TRetryPolicyItem policy(8 * RETRY_COUNT, 4 * RETRY_COUNT, RETRY_PERIOD, BACKOFF_DURATION);

            for (ui64 i = 0; i <= RETRY_COUNT + 1; ++i) {
                if (i <= RETRY_COUNT) {
                    UNIT_ASSERT_C(limiter.UpdateOnRetry(now, policy, now),
                        i << ": rate=" << limiter.RetryRate << ", count=" << limiter.RetryCount << ", error=" << limiter.LastError);
                } else {
                    UNIT_ASSERT_C(!limiter.UpdateOnRetry(now, policy, now), limiter.RetryCount);
                    UNIT_ASSERT_STRING_CONTAINS(limiter.LastError, TStringBuilder() << "retry count reached limit of " << 4 * RETRY_COUNT);
                }
            }
        }
    }

    Y_UNIT_TEST(TestRetryLimiterWithExponentialBackoff) {
        TInstant now = TInstant::Now();
        TRetryLimiter limiter;
        NKikimrKqp::TScriptExecutionRetryState retryState;

        {
            auto& mapping = *retryState.AddRetryPolicyMapping();
            mapping.AddStatusCode(Ydb::StatusIds::UNAVAILABLE);

            auto& policy = *mapping.MutableExponentialDelayPolicy();
            policy.SetBackoffMultiplier(2);
            *policy.MutableInitialBackoff() = NProtoInterop::CastToProto(TDuration::Seconds(1));
            *policy.MutableMaxBackoff() = NProtoInterop::CastToProto(TDuration::Minutes(1));
            *policy.MutableQueryUptimeThreshold() = NProtoInterop::CastToProto(TDuration::Minutes(1));
            *policy.MutableResetBackoffThreshold() = NProtoInterop::CastToProto(TDuration::Hours(1));
        }

        const auto& policy = TRetryPolicyItem::FromProto(Ydb::StatusIds::UNAVAILABLE, retryState);
        UNIT_ASSERT(policy);

        // Immediate retry for uptime > 1m
        UNIT_ASSERT(limiter.UpdateOnRetry(now - TDuration::Minutes(2), now, *policy, now + TDuration::Seconds(1)));
        UNIT_ASSERT_VALUES_EQUAL(limiter.Backoff, TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCounterUpdatedAt, now += TDuration::Seconds(1));

        // Reset backoff for uptime > 1h
        UNIT_ASSERT(limiter.UpdateOnRetry(now, now, *policy, now));
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, 2);
        UNIT_ASSERT(limiter.UpdateOnRetry(now, now, *policy, now));
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, 3);
        UNIT_ASSERT(limiter.UpdateOnRetry(now - TDuration::Hours(2), now, *policy, now));
        UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(limiter.Backoff, TDuration::Zero());

        // Check retry backoff
        TDuration backoff = TDuration::Seconds(1);
        limiter.Assign(0, now, 0.0);
        for (ui64 i = 0; i < 10; ++i, backoff *= 2) {
            UNIT_ASSERT(limiter.UpdateOnRetry(now, now, *policy, now));
            UNIT_ASSERT_VALUES_EQUAL(limiter.RetryCount, i + 1);
            UNIT_ASSERT_VALUES_EQUAL(limiter.Backoff, std::min(backoff, TDuration::Minutes(1)));
        }

        limiter.SaveToProto(retryState);
        UNIT_ASSERT_VALUES_EQUAL(retryState.GetRetryCounter(), 10);
        UNIT_ASSERT_VALUES_EQUAL(NProtoInterop::CastFromProto(retryState.GetRetryCounterUpdatedAt()), now);
    }
}

Y_UNIT_TEST_SUITE(TableCreation) {
    Y_UNIT_TEST(SimpleTableCreation) {
        TScriptExecutionsYdbSetup ydb;

        ydb.CreateTableInDbSync();
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, false,
            std::vector<NYdb::NScheme::TPermissions>{ NYdb::NScheme::TPermissions(BUILTIN_ACL_ROOT, { "ydb.generic.full" }) });
    }

    Y_UNIT_TEST(TableCreationWithAcl) {
        TScriptExecutionsYdbSetup ydb;

        NACLib::TDiffACL acl;
        acl.ClearAccess();
        acl.SetInterruptInheritance(true);

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, true, acl);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, true, std::vector<NYdb::NScheme::TPermissions>());
    }

    Y_UNIT_TEST(ConcurrentTableCreation) {
        TScriptExecutionsYdbSetup ydb;

        constexpr i32 requests = 20;

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, requests);
        ydb.VerifyColumnsList();
    }

    Y_UNIT_TEST(MultipleTablesCreation) {
        TScriptExecutionsYdbSetup ydb;

        constexpr i32 requests = 2;

        auto uniqueTablePath = TEST_TABLE_PATH;
        TVector<TActorId> edgeActors;
        for (i32 i = 0; i < requests; ++i) {
            uniqueTablePath.back() = TEST_TABLE_PATH.back() + ToString(i);
            edgeActors.push_back(ydb.CreateTableInDbAsync(DEFAULT_COLUMNS, uniqueTablePath));
        }

        ydb.WaitTableCreation(std::move(edgeActors));

        for (i32 i = 0; i < requests; i++) {
            uniqueTablePath.back() = TEST_TABLE_PATH.back() + ToString(i);
            ydb.VerifyColumnsList(uniqueTablePath);
        }
    }

    Y_UNIT_TEST(ConcurrentMultipleTablesCreation) {
        TScriptExecutionsYdbSetup ydb;

        constexpr i32 tables = 2;
        constexpr i32 requests = 20;

        auto uniqueTablePath = TEST_TABLE_PATH;
        TVector<TActorId> edgeActors;
        for (i32 i = 0; i < tables; ++i) {
            uniqueTablePath.back() = TEST_TABLE_PATH.back() + ToString(i);
            for (i32 j = 0; j < requests; ++j) {
                edgeActors.push_back(ydb.CreateTableInDbAsync(DEFAULT_COLUMNS, uniqueTablePath));
            }
        }

        ydb.WaitTableCreation(std::move(edgeActors));

        for (i32 i = 0; i < tables; i++) {
            uniqueTablePath.back() = TEST_TABLE_PATH.back() + ToString(i);
            ydb.VerifyColumnsList(uniqueTablePath);
        }
    }

    Y_UNIT_TEST(ConcurrentTableCreationWithDifferentVersions) {
        TScriptExecutionsYdbSetup ydb;

        constexpr i32 requests = 10;

        TVector<TActorId> edgeActors;
        for (i32 i = 0; i < requests; ++i) {
            edgeActors.push_back(ydb.CreateTableInDbAsync(i % 2 ? EXTENDED_COLUMNS : DEFAULT_COLUMNS));
        }

        ydb.WaitTableCreation(edgeActors);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS);
    }

    Y_UNIT_TEST(SimpleUpdateTable) {
        TScriptExecutionsYdbSetup ydb;

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS);
        ydb.CreateTableInDbSync(EXTENDED_COLUMNS);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS);
    }

    Y_UNIT_TEST(UpdateTableWithAclModification) {
        TScriptExecutionsYdbSetup ydb;

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, false,
            std::vector<NYdb::NScheme::TPermissions>{ NYdb::NScheme::TPermissions(BUILTIN_ACL_ROOT, { "ydb.generic.full" }) });

        NACLib::TDiffACL acl;
        acl.ClearAccess();
        acl.SetInterruptInheritance(true);

        ydb.CreateTableInDbSync(EXTENDED_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, true, acl);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS, /* isSystemUser */ false, std::vector<NYdb::NScheme::TPermissions>());
    }

    Y_UNIT_TEST(UpdateTableWithAclRollback) {
        TScriptExecutionsYdbSetup ydb;

        NACLib::TDiffACL aclInterrupt;
        aclInterrupt.ClearAccess();
        aclInterrupt.SetInterruptInheritance(true);

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, true, aclInterrupt);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, true, std::vector<NYdb::NScheme::TPermissions>());

        NACLib::TDiffACL aclRollback;
        aclRollback.ClearAccess();
        aclRollback.SetInterruptInheritance(false);

        ydb.CreateTableInDbSync(EXTENDED_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, false, aclRollback);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS, true,
            std::vector<NYdb::NScheme::TPermissions>{ NYdb::NScheme::TPermissions(BUILTIN_ACL_ROOT, { "ydb.generic.full" }) });
    }

    Y_UNIT_TEST(UpdateTableAcl) {
        TScriptExecutionsYdbSetup ydb;

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, false,
            std::vector<NYdb::NScheme::TPermissions>{ NYdb::NScheme::TPermissions(BUILTIN_ACL_ROOT, { "ydb.generic.full" }) });

        NACLib::TDiffACL acl;
        acl.ClearAccess();
        acl.SetInterruptInheritance(true);

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, true, acl);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, /* isSystemUser */ false, std::vector<NYdb::NScheme::TPermissions>());
    }

    Y_UNIT_TEST(RollbackTableAcl) {
        TScriptExecutionsYdbSetup ydb;

        NACLib::TDiffACL aclInterrupt;
        aclInterrupt.ClearAccess();
        aclInterrupt.SetInterruptInheritance(true);

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, true, aclInterrupt);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, true, std::vector<NYdb::NScheme::TPermissions>());

        NACLib::TDiffACL aclRollback;
        aclRollback.ClearAccess();
        aclRollback.SetInterruptInheritance(false);

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS, 1, TEST_TABLE_PATH, TEST_KEY_COLUMNS, {}, false, aclRollback);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, DEFAULT_COLUMNS, true,
            std::vector<NYdb::NScheme::TPermissions>{ NYdb::NScheme::TPermissions(BUILTIN_ACL_ROOT, { "ydb.generic.full" }) });
    }

    Y_UNIT_TEST(ConcurrentUpdateTable) {
        TScriptExecutionsYdbSetup ydb;

        constexpr i32 requests = 10;

        ydb.CreateTableInDbSync(DEFAULT_COLUMNS);
        ydb.CreateTableInDbSync(EXTENDED_COLUMNS, requests);

        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS);
    }

    Y_UNIT_TEST(CreateOldTable) {
        TScriptExecutionsYdbSetup ydb;

        ydb.CreateTableInDbSync(EXTENDED_COLUMNS);
        ydb.CreateTableInDbSync(DEFAULT_COLUMNS);
        ydb.VerifyColumnsList(TEST_TABLE_PATH, EXTENDED_COLUMNS);
    }
}

}   // namespace NKikimr::NKqp
