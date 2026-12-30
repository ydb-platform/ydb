#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/control.h>
#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/common/simple/current_query_stats.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/compute_actor/kqp_scan_events.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/executer_actor/kqp_executer_stats.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/columnshard/common/portion.h>
#include <ydb/core/tx/datashard/datashard_failpoints.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <library/cpp/json/json_reader.h>
#include <array>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

enum class ELateRemoteTaskStart {
    ComputeState,
    StartResponse,
    InternalError,
    NotStarted,
    Undelivered,
};

TKikimrSettings RemoteTaskSettings(ui32 channelVersion) {
    auto settings = TKikimrSettings().SetUseRealThreads(false).SetNodeCount(2);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetDqChannelVersion(channelVersion);
    config->MutableResourceManager()->SetMaxNonParallelDataQueryTasksLimit(0);
    config->MutableResourceManager()->SetMaxNonParallelTasksExecutionLimit(0);
    config->MutableQueryLimits()->SetWaitCAStatsTimeoutMs(1000);
    return settings;
}

TActorId StartDistributedCount(TTestActorRuntime& runtime) {
    auto edge = runtime.AllocateEdgeActor();
    auto query = THolder(NActors::NewEvent<TEvKqp::TEvQueryRequest>());
    ActorIdToProto(edge, query->Record.MutableRequestActorId());
    auto& request = *query->Record.MutableRequest();
    request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
    request.SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
    request.SetDatabase("/Root");
    request.SetQuery("SELECT COUNT(*) FROM `/Root/EightShard`;");
    request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
    request.MutableTxControl()->set_commit_tx(true);
    NDataShard::NKqpHelpers::SendRequest(runtime, edge, std::move(query));
    return edge;
}

void TestLateRemoteTaskStart(ui32 channelVersion, ELateRemoteTaskStart outcome) {
    using NYql::NDq::TEvDqCompute::TEvState;
    using NYql::NDqProto::StatusIds;
    constexpr auto failureStatus = StatusIds::PRECONDITION_FAILED;
    const TString failureMessage = "Local compute actor failed";
    const bool startsRemoteActors = outcome == ELateRemoteTaskStart::ComputeState
        || outcome == ELateRemoteTaskStart::StartResponse;

    TKikimrRunner kikimr(RemoteTaskSettings(channelVersion));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();

    TActorId executer;
    TActorId localComputeActor;
    TActorId localExecuter;
    TInstant shutdownDeadline;
    TInstant responseTime;
    THashSet<TActorId> abortedRemoteActors;
    TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> startRequests(runtime, [&](const auto& ev) {
        return ev->Sender.NodeId() != ev->GetRecipientRewrite().NodeId();
    });
    TBlockEvents<TEvKqpNode::TEvStartKqpTasksResponse> startResponses(runtime, [&](const auto& ev) {
        return outcome == ELateRemoteTaskStart::ComputeState && ev->GetRecipientRewrite() == executer
            && ev->Sender.NodeId() != executer.NodeId();
    });
    const auto stateObserver = runtime.AddObserver<TEvState>([&](auto& ev) {
        const auto recipient = ev->GetRecipientRewrite();
        if (ev->Sender.NodeId() == recipient.NodeId()
            && ev->Get()->Record.GetState() == NYql::NDqProto::COMPUTE_STATE_EXECUTING && !localComputeActor) {
            localComputeActor = ev->Sender;
            localExecuter = recipient;
        }
    });
    TBlockEvents<TEvState> remoteHellos(runtime, [&](const auto& ev) {
        return outcome == ELateRemoteTaskStart::StartResponse && ev->GetRecipientRewrite() == executer
            && ev->Sender.NodeId() != executer.NodeId()
            && ev->Get()->Record.GetState() == NYql::NDqProto::COMPUTE_STATE_EXECUTING;
    });
    const auto abortObserver = runtime.AddObserver<TEvKqp::TEvAbortExecution>([&](auto& ev) {
        const auto recipient = ev->GetRecipientRewrite();
        if (ev->Sender == executer && recipient.NodeId() != executer.NodeId()) {
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(ev->Get()->Record.GetStatusCode()), static_cast<int>(failureStatus));
            UNIT_ASSERT(abortedRemoteActors.insert(recipient).second);
        }
    });
    const auto responseObserver = runtime.AddObserver<TEvKqpExecuter::TEvTxResponse>([&](auto& ev) {
        if (ev->Sender == executer) {
            responseTime = runtime.GetCurrentTime();
        }
    });
    TTestActorRuntimeBase::TScheduledEventFilter previousFilter;
    previousFilter = runtime.SetScheduledEventFilter([&](auto& actorRuntime, auto& ev, auto delay, auto& deadline) {
        if (executer && ev->GetTypeRewrite() == TEvents::TEvPoison::EventType
            && ev->Sender == executer && ev->GetRecipientRewrite() == executer) {
            shutdownDeadline = deadline;
            return false;
        }
        return previousFilter(actorRuntime, ev, delay, deadline);
    });
    Y_DEFER { runtime.SetScheduledEventFilter(previousFilter); };

    // Keep the compute actors alive until they receive an abort, even if a read could finish immediately.
    NDataShard::gSkipReadIteratorResultFailPoint.Enable(-1);
    Y_DEFER { NDataShard::gSkipReadIteratorResultFailPoint.Disable(); };

    const auto edge = StartDistributedCount(runtime);

    runtime.WaitFor("local compute actor and remote start request", [&] {
        return localComputeActor && !startRequests.empty();
    }, TDuration::Seconds(10));
    UNIT_ASSERT_VALUES_EQUAL(startRequests.size(), 1);
    auto& heldRequest = startRequests.front();
    executer = heldRequest->Sender;
    UNIT_ASSERT_VALUES_EQUAL(localExecuter, executer);
    const auto remoteNode = heldRequest->GetRecipientRewrite().NodeId();
    const auto remoteNodeIndex = remoteNode - runtime.GetFirstNodeId();
    const auto& start = heldRequest->Get()->Record;
    const auto remoteTaskCount = start.TasksSize();
    UNIT_ASSERT_GT(remoteTaskCount, 0);
    UNIT_ASSERT_VALUES_EQUAL(start.GetTasks(0).GetDqChannelVersion(), channelVersion);

    // The local actor reports a failure through the same path as a failing query expression.
    runtime.Send(new IEventHandle(localComputeActor, executer, new TEvKqp::TEvAbortExecution(failureStatus, failureMessage)),
        executer.NodeId() - runtime.GetFirstNodeId(), true);
    runtime.WaitFor("executer waiting for compute actors to shut down", [&] { return bool(shutdownDeadline); }, TDuration::Seconds(5));

    switch (outcome) {
        case ELateRemoteTaskStart::ComputeState:
        case ELateRemoteTaskStart::StartResponse:
            startRequests.Stop().Unblock();
            break;
        case ELateRemoteTaskStart::InternalError:
        case ELateRemoteTaskStart::NotStarted: {
            auto reply = MakeHolder<TEvKqpNode::TEvStartKqpTasksResponse>();
            reply->Record.SetTxId(start.GetTxId());
            const auto reason = outcome == ELateRemoteTaskStart::InternalError
                ? NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR : NKikimrKqp::TEvStartKqpTasksResponse::NODE_SHUTTING_DOWN;
            for (const auto& task : start.GetTasks()) {
                auto* notStarted = reply->Record.AddNotStartedTasks();
                notStarted->SetTaskId(task.GetId());
                notStarted->SetRequestId(heldRequest->Cookie);
                notStarted->SetReason(reason);
            }
            runtime.Send(new IEventHandle(executer, heldRequest->Recipient, reply.Release(), 0, heldRequest->Cookie),
                remoteNodeIndex, true);
            break;
        }
        case ELateRemoteTaskStart::Undelivered: {
            auto reply = MakeHolder<TEvents::TEvUndelivered>(TEvKqpNode::TEvStartKqpTasksRequest::EventType,
                TEvents::TEvUndelivered::ReasonActorUnknown);
            runtime.Send(new IEventHandle(executer, heldRequest->Recipient, reply.Release(), 0, heldRequest->Cookie),
                remoteNodeIndex, true);
            break;
        }
    }

    auto reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(reply);
    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
    UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetResponse().DebugString(), failureMessage);
    UNIT_ASSERT_C(responseTime && responseTime < shutdownDeadline, "Executer waited for the compute actor shutdown timeout");
    UNIT_ASSERT_VALUES_EQUAL(startRequests.size(), startsRemoteActors ? 0 : 1);
    if (startsRemoteActors) {
        UNIT_ASSERT_VALUES_EQUAL(abortedRemoteActors.size(), remoteTaskCount);
    }
}

void TestPartialQueryExecution(ui32 channelVersion, bool fixedBuildSide) {
    using TMode = NKqpProto::TPartialQueryExecution;
    auto settings = RemoteTaskSettings(channelVersion);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetEnablePartialQueryExecution(fixedBuildSide ? TMode::PIPELINED : TMode::DEFAULT);
    config->SetUseBlockHashJoin(fixedBuildSide);
    config->SetUseScalarHashJoin(fixedBuildSide && channelVersion == 1);
    config->SetEnableNewRBO(false);
    TKikimrRunner kikimr(settings);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });

    THashSet<TActorId> activated;
    const auto observer = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvRun>([&](auto& ev) {
        UNIT_ASSERT(activated.insert(ev->GetRecipientRewrite()).second);
    });
    auto run = [&](const TString& pragma, const TString& sql, bool expectRun) {
        activated.clear();
        auto query = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery(pragma + sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        auto result = runtime.WaitFuture(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(!activated.empty(), expectRun, pragma + sql);
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    };

    const TString enable = "PRAGMA ydb.EnablePartialQueryExecution = 'true';";
    const TString disable = "PRAGMA ydb.EnablePartialQueryExecution = 'false';";
    const TString lookahead = "PRAGMA ydb.EnablePartialQueryExecution = 'lookahead';";
    const TString join = R"(
        PRAGMA ydb.CostBasedOptimizationLevel = '0';
        PRAGMA ydb.HashJoinMode = 'grace';
        SELECT a.Key AS x, b.Key AS y FROM EightShard AS a
        INNER JOIN TwoShard AS b ON a.Data = b.Value2 ORDER BY x, y;
    )";
    const auto expected = run(disable, join, false);
    UNIT_ASSERT_VALUES_EQUAL(run("PRAGMA ydb.EnablePartialQueryExecution = 'default';", join, false), expected);
    UNIT_ASSERT_VALUES_EQUAL(run(enable, join, fixedBuildSide), expected);
    UNIT_ASSERT_VALUES_EQUAL(run("", join, fixedBuildSide), expected);
    if (!fixedBuildSide) {
        UNIT_ASSERT_VALUES_EQUAL(run(lookahead, join, false), expected);
    }

    const TString emptyBuild = R"(
        PRAGMA ydb.CostBasedOptimizationLevel = '0';
        PRAGMA ydb.HashJoinMode = 'grace';
        SELECT a.Key AS x, b.Key AS y FROM EightShard AS a
        INNER JOIN (SELECT * FROM TwoShard WHERE Value2 > 100) AS b ON a.Data = b.Value2;
    )";
    const auto emptyExpected = run(disable, emptyBuild, false);
    UNIT_ASSERT_VALUES_EQUAL(run(enable, emptyBuild, fixedBuildSide), emptyExpected);

    const TString mixed = R"(
        PRAGMA ydb.CostBasedOptimizationLevel = '0';
        PRAGMA ydb.HashJoinMode = 'grace';
        $totals = SELECT Data, SUM(Key) AS Total FROM EightShard GROUP BY Data;
        SELECT a.Total AS x, b.Key AS y FROM $totals AS a
        INNER JOIN TwoShard AS b ON a.Data = b.Value2 ORDER BY x, y;
    )";
    const auto mixedExpected = run(disable, mixed, false);
    UNIT_ASSERT_VALUES_EQUAL(run(enable, mixed, fixedBuildSide), mixedExpected);

    const TString aggregate = "SELECT Data, SUM(Key) AS Total FROM EightShard GROUP BY Data ORDER BY Data;";
    const auto totals = run(disable, aggregate, false);
    UNIT_ASSERT_VALUES_EQUAL(run(enable, aggregate, true), totals);
    UNIT_ASSERT_VALUES_EQUAL(run(lookahead, aggregate, true), totals);
    UNIT_ASSERT_VALUES_EQUAL(run("", aggregate, fixedBuildSide), totals);

    const auto invalid = kikimr.RunCall([&] {
        return db.ExecuteQuery("PRAGMA ydb.EnablePartialQueryExecution = 'bogus'; SELECT 1;",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    });
    UNIT_ASSERT(!invalid.IsSuccess());
    UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Expected default, pipelined or lookahead");
}

} // namespace

Y_UNIT_TEST_SUITE(KqpExecuter) {
    Y_UNIT_TEST(StageParallelismSettings) {
        using TMode = NKqpProto::TStageParallelism;
        auto settings = TKikimrSettings().SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetStageParallelism(TMode::MAXED_MINUS_ONE);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        std::shared_ptr<const TPreparedQueryHolder> plan;
        const auto observer = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
            plan = ev->Get()->CompileResult->PreparedQuery;
        });
        auto execute = [&](const TString& pragma) {
            plan.reset();
            return kikimr.RunCall([&] {
                return db.ExecuteQuery(pragma + "SELECT COUNT(*) FROM EightShard;",
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
        };
        auto check = [&](const TString& pragma, TMode::EMode mode) {
            const auto result = execute(pragma);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(plan && plan->GetPhysicalQuery().TransactionsSize());
            for (const auto& tx : plan->GetPhysicalQuery().GetTransactions()) {
                UNIT_ASSERT(tx.GetStageParallelism() == mode);
                UNIT_ASSERT(tx.GetEnablePartialQueryExecution() == NKqpProto::TPartialQueryExecution::DEFAULT);
            }
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };
        const auto expected = check("", TMode::MAXED_MINUS_ONE);
        UNIT_ASSERT_VALUES_EQUAL(check("PRAGMA ydb.StageParallelism = 'default';", TMode::DEFAULT), expected);
        UNIT_ASSERT_VALUES_EQUAL(check("PRAGMA ydb.StageParallelism = 'MAXED';", TMode::MAXED), expected);
        UNIT_ASSERT_VALUES_EQUAL(check("PRAGMA ydb.StageParallelism = 'maxed-2';", TMode::MAXED_MINUS_TWO), expected);
        const auto invalid = execute("PRAGMA ydb.StageParallelism = 'maxed-3';");
        UNIT_ASSERT(!invalid.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Expected default, maxed, maxed-1 or maxed-2");
    }

    static TKikimrSettings FusedJoinSettings() {
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetAllowOlapDataQuery(true);
        return settings;
    }

    static NYdb::NQuery::TQueryClient PrepareFusedJoinTables(TKikimrRunner& kikimr) {
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        for (const TString& table : {TString("ScanLeft"), TString("ScanRight")}) {
            const auto create = kikimr.RunCall([&] {
                return db.ExecuteQuery("CREATE TABLE " + table + " (k Int32 NOT NULL, v Int32 NOT NULL, PRIMARY KEY (k)) "
                    "PARTITION BY HASH(k) WITH (STORE = COLUMN, PARTITION_COUNT = 2);",
                    NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
            const auto insert = kikimr.RunCall([&] {
                return db.ExecuteQuery("INSERT INTO " + table + " (k, v) VALUES (1, 2), (2, 1);",
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        }
        return db;
    }

    Y_UNIT_TEST_TWIN(PartialQueryExecutionFusedBuildScan, LegacyWorker) {
        using NYql::NDq::TEvDqCompute::TEvState;
        TKikimrRunner kikimr{FusedJoinSettings()};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = PrepareFusedJoinTables(kikimr);

        const auto starts = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksResponse>([](auto& ev) {
            if (LegacyWorker) {
                ev->Get()->Record.ClearSupportsScanFinished();
            }
        });
        TBlockEvents<TEvState> scans(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetScanFinished();
        });
        THashSet<TActorId> resumed;
        const auto runs = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvRun>([&](auto& ev) {
            UNIT_ASSERT(resumed.insert(ev->GetRecipientRewrite()).second);
        });
        auto query = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery(R"(
                PRAGMA ydb.EnablePartialQueryExecution = 'pipelined';
                PRAGMA ydb.UseBlockHashJoin = 'true';
                PRAGMA ydb.OptShuffleElimination = 'true';
                PRAGMA ydb.CostBasedOptimizationLevel = '4';
                PRAGMA ydb.OptimizerHints = 'JoinType(a b Shuffle) JoinOrder(a b)';
                SELECT a.k, b.v FROM ScanLeft AS a JOIN ScanRight AS b ON a.v = b.k ORDER BY a.k;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        if (!LegacyWorker) {
            runtime.WaitFor("fused build scan", [&] {
                return !scans.empty() || query.HasValue() || query.HasException();
            }, TDuration::Seconds(10));
            UNIT_ASSERT(!scans.empty());
            UNIT_ASSERT(resumed.empty());
            // A single notification must suffice even if other scans are still running.
            scans.Unblock(1);
        }
        const auto result = runtime.WaitFuture(query, TDuration::Seconds(30));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(!resumed.empty());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1;1];[2;2]]");
    }

    Y_UNIT_TEST_TWIN(PartialQueryExecutionFusedProbeScan, Lookahead) {
        using NScanPrivate::TEvScanExchange;
        TKikimrRunner kikimr{FusedJoinSettings()};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = PrepareFusedJoinTables(kikimr);
        std::shared_ptr<const TPreparedQueryHolder> plan;
        const auto compile = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
            plan = ev->Get()->CompileResult->PreparedQuery;
        });
        THashSet<TString> tables;
        const auto scans = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (const auto* scan = dynamic_cast<TEvDataShard::TEvKqpScan*>(ev->Get()->Ev.get())) {
                tables.insert(scan->Record.GetTablePath());
            }
        });
        bool suspended = false;
        const auto acks = runtime.AddObserver<TEvScanExchange::TEvAckData>([&](auto& ev) {
            suspended |= !ev->Get()->GetFreeSpace();
        });
        // Let the build send rows but hold back end-of-stream. The fused probe
        // must register its fetcher without starting a tablet scan in pipelined mode.
        TBlockEvents<TEvScanExchange::TEvFetcherFinished> finishes(runtime);
        auto query = kikimr.RunInThreadPool([&] {
            const TString mode = Lookahead ? "lookahead" : "pipelined";
            return db.ExecuteQuery("PRAGMA ydb.EnablePartialQueryExecution = '" + mode + R"(';
                PRAGMA ydb.UseBlockHashJoin = 'true';
                PRAGMA ydb.OptShuffleElimination = 'true';
                PRAGMA ydb.CostBasedOptimizationLevel = '4';
                PRAGMA ydb.OptimizerHints = 'JoinType(a b Broadcast) JoinOrder(a b)';
                SELECT a.k, b.v FROM ScanLeft AS a JOIN ScanRight AS b ON a.v = b.k ORDER BY a.k;
            )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        runtime.WaitFor("broadcast build and probe registration", [&] {
            return (!finishes.empty() && ((!Lookahead && suspended) || tables.size() == 2))
                || query.HasValue() || query.HasException();
        }, TDuration::Seconds(10));
        const auto beforeFinish = tables;
        finishes.Stop().Unblock();
        const auto result = runtime.WaitFuture(query, TDuration::Seconds(30));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1;1];[2;2]]");
        UNIT_ASSERT(plan);
        UNIT_ASSERT_VALUES_EQUAL(plan->GetPhysicalQuery().TransactionsSize(), 1);
        const auto& stages = plan->GetPhysicalQuery().GetTransactions(0).GetStages();
        const auto join = FindIf(stages, [](const auto& stage) {
            return stage.GetPipelineBreaker() == NKqpProto::TKqpPhyStage::JOIN_BUILD;
        });
        UNIT_ASSERT_C(join != stages.end(), plan->GetPhysicalQuery().GetQueryAst());
        UNIT_ASSERT_VALUES_EQUAL(join->InputsSize(), 1);
        UNIT_ASSERT(join->GetInputs(0).HasBroadcast());
        UNIT_ASSERT_VALUES_EQUAL(join->TableOpsSize(), 1);
        UNIT_ASSERT(join->GetTableOps(0).HasReadOlapRange());
        UNIT_ASSERT(beforeFinish.contains("/Root/ScanRight"));
        UNIT_ASSERT_VALUES_EQUAL(beforeFinish.contains("/Root/ScanLeft"), Lookahead);
        UNIT_ASSERT(tables.contains("/Root/ScanLeft"));
    }

    Y_UNIT_TEST_TWIN(PartialQueryExecutionColumnScan, Separated) {
        using NScanPrivate::TEvScanExchange;
        using TMode = NKqpProto::TPartialQueryExecution;
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableSeparationComputeActorsFromRead(Separated);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(false);
        config->SetAllowOlapDataQuery(true);
        config->SetUseBlockHashJoin(true);
        config->SetUseScalarHashJoinForMap(false);
        config->SetEnablePartialQueryExecution(Separated ? TMode::LOOKAHEAD : TMode::DEFAULT);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto execute = [&](const TString& query, const NYdb::NQuery::TTxControl& tx) {
            auto result = kikimr.RunCall([&] { return db.ExecuteQuery(query, tx).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        for (const TString& table : {TString("ScanLeft"), TString("ScanRight"), TString("ScanBroadcast")}) {
            execute("CREATE TABLE " + table + " (k Uint64 NOT NULL, v Int32 NOT NULL, PRIMARY KEY (k)) "
                "PARTITION BY HASH(k) WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);",
                NYdb::NQuery::TTxControl::NoTx());
            execute("INSERT INTO " + table + " (k, v) VALUES (1u, 42), (2u, 43);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx());
        }

        THashSet<TActorId> resumed;
        THashSet<TActorId> suspendedFetchers;
        THashSet<TActorId> readyFetchers;
        THashMap<TActorId, bool> readyAtFirstScan;
        std::shared_ptr<const TPreparedQueryHolder> plan;
        const auto compile = runtime.AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
            plan = ev->Get()->CompileResult->PreparedQuery;
        });
        const auto runs = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvRun>([&](auto& ev) {
            resumed.insert(ev->GetRecipientRewrite());
        });
        const auto acks = runtime.AddObserver<TEvScanExchange::TEvAckData>([&](auto& ev) {
            const auto fetcher = ev->GetRecipientRewrite();
            if (!ev->Get()->GetFreeSpace()) {
                suspendedFetchers.insert(fetcher);
            } else if (resumed.contains(ev->Sender)) {
                readyFetchers.insert(fetcher);
            }
        });
        const auto scans = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (dynamic_cast<TEvDataShard::TEvKqpScan*>(ev->Get()->Ev.get())) {
                readyAtFirstScan.try_emplace(ev->Sender, readyFetchers.contains(ev->Sender));
            }
        });
        const TString join = R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '0';
            PRAGMA ydb.HashJoinMode = 'grace';
            SELECT a.k AS x, b.k AS y FROM ScanLeft AS a
            INNER JOIN ScanRight AS b ON a.v = b.v ORDER BY x, y;
        )";
        const auto result = execute("PRAGMA ydb.EnablePartialQueryExecution = 'pipelined';" + join,
            NYdb::NQuery::TTxControl::BeginTx().CommitTx());
        UNIT_ASSERT(plan);
        UNIT_ASSERT_VALUES_EQUAL(plan->GetPhysicalQuery().TransactionsSize(), 1);
        UNIT_ASSERT(plan->GetPhysicalQuery().GetTransactions(0).GetEnablePartialQueryExecution() == TMode::PIPELINED);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 2);
        UNIT_ASSERT(!suspendedFetchers.empty());
        for (const auto& fetcher : suspendedFetchers) {
            UNIT_ASSERT(readyAtFirstScan.contains(fetcher));
            UNIT_ASSERT(readyAtFirstScan.at(fetcher));
        }

        // With lookahead both scans must start before either can finish.
        plan.reset();
        suspendedFetchers.clear();
        THashSet<ui64> scanTables;
        TBlockEvents<TEvPipeCache::TEvForward> blocked(runtime, [&](const auto& ev) {
            if (const auto* scan = dynamic_cast<TEvDataShard::TEvKqpScan*>(ev->Get()->Ev.get())) {
                scanTables.insert(scan->Record.GetLocalPathId());
                return true;
            }
            return false;
        });
        auto ahead = kikimr.RunInThreadPool([&] {
            const TString sql = Separated ? join : "PRAGMA ydb.EnablePartialQueryExecution = 'lookahead';" + join;
            return db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        runtime.WaitFor("both lookahead scans", [&] {
            return scanTables.size() == 2 || ahead.HasValue() || ahead.HasException();
        }, TDuration::Seconds(10));
        blocked.Stop().Unblock();
        const auto concurrent = runtime.WaitFuture(ahead, TDuration::Seconds(30));
        UNIT_ASSERT_C(concurrent.IsSuccess(), concurrent.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(scanTables.size(), 2);
        UNIT_ASSERT(suspendedFetchers.empty());
        UNIT_ASSERT(plan);
        UNIT_ASSERT_VALUES_EQUAL(plan->GetPhysicalQuery().TransactionsSize(), 1);
        UNIT_ASSERT(plan->GetPhysicalQuery().GetTransactions(0).GetEnablePartialQueryExecution() == TMode::LOOKAHEAD);
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(concurrent.GetResultSet(0)),
            NYdb::FormatResultSetYson(result.GetResultSet(0)));

        auto checkMapJoin = [&](const TString& sql, TStringBuf expected, size_t inputCount) {
            plan.reset();
            resumed.clear();
            const auto joined = execute("PRAGMA ydb.EnablePartialQueryExecution = 'true';" + sql,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(joined.GetResultSet(0)), expected);
            UNIT_ASSERT(plan);
            const auto& query = plan->GetPhysicalQuery();
            UNIT_ASSERT_VALUES_EQUAL(query.TransactionsSize(), 1);
            UNIT_ASSERT(query.GetTransactions(0).GetEnablePartialQueryExecution() == TMode::PIPELINED);
            const auto& stages = query.GetTransactions(0).GetStages();
            const auto it = FindIf(stages, [](const auto& stage) {
                return TStringBuf(stage.GetProgramAst()).Contains("MapJoinCore");
            });
            UNIT_ASSERT_C(it != stages.end(), query.GetQueryAst());
            UNIT_ASSERT_VALUES_EQUAL_C(it->InputsSize(), inputCount, query.GetQueryAst());
            UNIT_ASSERT(it->GetPipelineBreaker() == NKqpProto::TKqpPhyStage::JOIN_BUILD);
            if (inputCount == 3) {
                UNIT_ASSERT_STRING_CONTAINS(it->GetProgramAst(), "BlockHashJoinCore");
                UNIT_ASSERT_VALUES_EQUAL(it->BuildInputIndicesSize(), 2);
                UNIT_ASSERT_UNEQUAL(it->GetBuildInputIndices(0), it->GetBuildInputIndices(1));
                for (auto index : it->GetBuildInputIndices()) {
                    UNIT_ASSERT(index == 1 || index == 2);
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(it->BuildInputIndicesSize(), 1);
                UNIT_ASSERT(it->GetInputs(it->GetBuildInputIndices(0)).HasBroadcast());
            }
            UNIT_ASSERT_C(!resumed.empty(), query.GetQueryAst());
        };

        // The probe read and the join can share a compute actor.
        checkMapJoin(R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '0';
            PRAGMA ydb.HashJoinMode = 'map';
            SELECT a.k AS x, b.k AS y FROM ScanLeft AS a
            INNER JOIN ScanBroadcast AS b ON a.v = b.v ORDER BY x, y;
        )", "[[1u;1u];[2u;2u]]", 1);

        // LIMIT keeps the probe scan in a separate stage from MapJoin.
        checkMapJoin(R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '0';
            PRAGMA ydb.HashJoinMode = 'map';
            SELECT a.k AS x, b.k AS y FROM (SELECT * FROM ScanLeft ORDER BY k LIMIT 1) AS a
            INNER JOIN ScanBroadcast AS b ON a.v = b.v ORDER BY x, y;
        )", "[[1u;1u]]", 2);

        // The shuffled and broadcast builds share a probe in the same stage.
        checkMapJoin(R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '4';
            PRAGMA ydb.HashJoinMode = 'grace';
            PRAGMA ydb.OptimizerHints = 'JoinType(a b Shuffle) JoinType(a b c Broadcast) JoinOrder((a b) c)';
            SELECT a.k AS x, b.k AS y, c.k AS z FROM ScanLeft AS a
            INNER JOIN ScanRight AS b ON a.v = b.v
            INNER JOIN ScanBroadcast AS c ON a.k = c.k ORDER BY x, y, z;
        )", "[[1u;1u;1u];[2u;2u;2u]]", 3);
    }


    Y_UNIT_TEST_TWIN(PartialQueryExecution, ChannelsV2) {
        TestPartialQueryExecution(ChannelsV2 ? 2 : 1, true);
    }

    Y_UNIT_TEST(PartialQueryExecutionGraceJoinFallback) {
        TestPartialQueryExecution(1, false);
    }

    Y_UNIT_TEST_TWIN(ExecuteSharedStageProgram, SourceRead) {
        auto settings = RemoteTaskSettings(2);
        settings.AppConfig.MutableFeatureFlags()->SetEnableKqpStageProgramSharing(true);
        auto* service = settings.AppConfig.MutableTableServiceConfig();
        service->SetEnableKqpScanQuerySourceRead(SourceRead);
        service->MutableAggregationConfig()->SetDSScanMinimalThreads(4);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        // A successful query alone would also pass if the optimizer selected a
        // single task or moved the parameter to an unrelated stage.
        bool sharedRead = false;
        const auto observer = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            if (ev->Sender.NodeId() == ev->GetRecipientRewrite().NodeId()) {
                return;
            }
            const NKikimrKqp::TEvStartKqpTasksRequest& request = ev->Get()->Record;
            for (const auto& [stageId, shared] : request.GetStagePrograms()) {
                if (shared.GetParameters().empty() || shared.GetProgram().GetRaw().empty()) {
                    continue;
                }
                size_t readers = 0;
                for (const auto& task : request.GetTasks()) {
                    if (task.GetStageId() != stageId) {
                        continue;
                    }
                    UNIT_ASSERT(!task.HasProgram());
                    UNIT_ASSERT(task.GetParameters().empty());
                    if (SourceRead) {
                        for (const auto& input : task.GetInputs()) {
                            if (input.GetSource().GetSettings().Is<NKikimrTxDataShard::TKqpReadRangesSourceSettings>()) {
                                ++readers;
                                break;
                            }
                        }
                    } else if (task.GetMeta().Is<NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta>()) {
                        ++readers;
                    }
                }
                sharedRead |= readers >= 2;
            }
        });

        const auto edge = runtime.AllocateEdgeActor();
        auto query = MakeHolder<TEvKqp::TEvQueryRequest>();
        ActorIdToProto(edge, query->Record.MutableRequestActorId());
        auto& request = *query->Record.MutableRequest();
        request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_SCAN);
        request.SetDatabase("/Root");
        request.SetQuery(R"(
            DECLARE $x AS Uint64;
            SELECT COUNT(*), COALESCE(SUM(Key + $x), 0ul)
            FROM `/Root/EightShard` WHERE Key >= $x;
        )");
        auto& x = (*request.MutableYdbParameters())["$x"];
        x.mutable_type()->set_type_id(Ydb::Type::UINT64);
        x.mutable_value()->set_uint64_value(102);
        NDataShard::NKqpHelpers::SendRequest(runtime, edge, std::move(query));

        size_t rows = 0;
        while (true) {
            TAutoPtr<IEventHandle> handle;
            auto [reply, data] = runtime.GrabEdgeEventsRethrow<TEvKqp::TEvQueryResponse, TEvKqpExecuter::TEvStreamData>(
                handle, TDuration::Seconds(10));
            if (reply) {
                UNIT_ASSERT_VALUES_EQUAL_C(reply->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS, reply->Record.DebugString());
                break;
            }
            UNIT_ASSERT(data);
            for (const auto& row : data->Record.resultset().rows()) {
                ++rows;
                UNIT_ASSERT_VALUES_EQUAL(row.items(0).uint64_value(), 23u);
                UNIT_ASSERT_VALUES_EQUAL(row.items(1).uint64_value(), 13093u);
            }
            auto ack = MakeHolder<TEvKqpExecuter::TEvStreamDataAck>(data->Record.GetSeqNo(), data->Record.GetChannelId());
            ack->Record.SetFreeSpace(1_MB);
            runtime.Send(new IEventHandle(handle->Sender, edge, ack.Release()));
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 1u);
        UNIT_ASSERT_C(sharedRead, "Expected multiple remote readers sharing a parameterized stage, SourceRead=" << SourceRead);
    }

    Y_UNIT_TEST_TWIN(LateRemoteTaskComputeStateDuringShutdown, ChannelsV2) {
        TestLateRemoteTaskStart(ChannelsV2 ? 2 : 1, ELateRemoteTaskStart::ComputeState);
    }

    Y_UNIT_TEST(LateRemoteTaskStartResponseDuringShutdown) {
        TestLateRemoteTaskStart(2, ELateRemoteTaskStart::StartResponse);
    }

    Y_UNIT_TEST(LateRemoteTaskInternalErrorDuringShutdown) {
        TestLateRemoteTaskStart(2, ELateRemoteTaskStart::InternalError);
    }

    Y_UNIT_TEST(LateRemoteTaskNotStartedDuringShutdown) {
        TestLateRemoteTaskStart(2, ELateRemoteTaskStart::NotStarted);
    }

    Y_UNIT_TEST(LateRemoteTaskUndeliveredDuringShutdown) {
        TestLateRemoteTaskStart(2, ELateRemoteTaskStart::Undelivered);
    }

    Y_UNIT_TEST(LateRemoteTaskMixedStartReplyTriggersShutdown) {
        TKikimrRunner kikimr(RemoteTaskSettings(2));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> starts(runtime, [](const auto& ev) {
            return ev->Sender.NodeId() != ev->GetRecipientRewrite().NodeId();
        });
        const auto client = StartDistributedCount(runtime);
        runtime.WaitFor("remote start request", [&] { return !starts.empty(); }, TDuration::Seconds(10));
        const auto& request = starts.front();
        const auto& tasks = request->Get()->Record.GetTasks();
        UNIT_ASSERT_GT(tasks.size(), 1);

        const auto executer = request->Sender;
        const auto nodeIndex = request->GetRecipientRewrite().NodeId() - runtime.GetFirstNodeId();
        const auto computeActor = runtime.AllocateEdgeActor(nodeIndex);
        auto reply = MakeHolder<TEvKqpNode::TEvStartKqpTasksResponse>();
        reply->Record.SetTxId(request->Get()->Record.GetTxId());
        auto* started = reply->Record.AddStartedTasks();
        started->SetTaskId(tasks[0].GetId());
        ActorIdToProto(computeActor, started->MutableActorId());
        for (int i = 1; i < tasks.size(); ++i) {
            auto* failed = reply->Record.AddNotStartedTasks();
            failed->SetTaskId(tasks[i].GetId());
            failed->SetReason(NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR);
            failed->SetRequestId(request->Cookie);
        }
        runtime.Send(new IEventHandle(executer, request->Recipient, reply.Release(), 0, request->Cookie), nodeIndex, true);

        auto abort = runtime.GrabEdgeEventRethrow<TEvKqp::TEvAbortExecution>(computeActor, TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(abort, "The executer must abort the actor from the mixed start reply");
        UNIT_ASSERT_VALUES_EQUAL(abort->Sender, executer);
        UNIT_ASSERT_EQUAL(abort->Get()->Record.GetStatusCode(), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_C(!runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(client, TDuration::MilliSeconds(100)),
            "The executer must wait for the started actor's final state");

        auto state = MakeHolder<NYql::NDq::TEvDqCompute::TEvState>();
        state->Record.SetTaskId(tasks[0].GetId());
        state->Record.SetState(NYql::NDqProto::COMPUTE_STATE_FAILURE);
        runtime.Send(new IEventHandle(executer, computeActor, state.Release()), nodeIndex, true);
        auto result = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(client, TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(result, "The executer waited for tasks that never started");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetYdbStatus(), Ydb::StatusIds::INTERNAL_ERROR);
    }

    /* Scenario:
        - Start query execution and receive TEvTxRequest.
        - When sending TEvAddQuery from executer to scheduler, immediately receive TEvAbortExecution.
        - Imitate receiving TEvQueryResponse before receiving self TEvPoison by executer.
        - Check that scheduler got TEvRemoveQuery.
        - Do not crash or get undefined behavior.
     */
    Y_UNIT_TEST(TestSuddenAbortAfterReady) {
        TKikimrSettings settings = TKikimrSettings().SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->MutableComputeSchedulerSettings()->SetAccountDefaultPool(true);

        TKikimrRunner kikimr(settings);
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); } );
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); } );

        TActorId executerId, targetId;
        ui8 queries = 0;
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            Cerr << (TStringBuilder() << "Got " << ev->GetTypeName() << " " << ev->Recipient << " " << ev->Sender << Endl);

            if (ev->GetTypeRewrite() == TEvKqpExecuter::TEvTxRequest::EventType) {
                targetId = ActorIdFromProto(ev->Get<TEvKqpExecuter::TEvTxRequest>()->Record.GetTarget());
            }

            if (ev->GetTypeRewrite() == NScheduler::TEvAddQuery::EventType) {
                ++queries;
                executerId = ev->Sender;
                auto* abortExecution = new TEvKqp::TEvAbortExecution(NYql::NDqProto::StatusIds::UNSPECIFIED, NYql::TIssues());
                runtime.Send(new IEventHandle(ev->Sender, targetId, abortExecution));
            }

            if (ev->GetTypeRewrite() == NActors::TEvents::TEvPoison::EventType && ev->Sender == executerId && ev->Recipient == executerId) {
                return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteDataQuery("SELECT COUNT(*) FROM `/Root/TwoShard`;", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });

        TDispatchOptions opts;
        opts.FinalEvents.emplace_back([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == NScheduler::TEvRemoveQuery::EventType) {
                --queries;
            }
            return (ev.GetTypeRewrite() == TEvKqpExecuter::TEvTxResponse::EventType || ev.GetTypeRewrite() == NScheduler::TEvRemoveQuery::EventType) && !queries;
        });
        runtime.DispatchEvents(opts);

        auto result = runtime.WaitFuture(future);
        UNIT_ASSERT(!result.IsSuccess());
    }

    Y_UNIT_TEST(ResultChannelFlowControlSmoke) {
        TKikimrSettings settings = TKikimrSettings().SetUseRealThreads(false);

        TKikimrRunner kikimr(settings);
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });

        auto result = kikimr.RunCall([&] {
            return db.ExecuteQuery("SELECT * FROM `/Root/EightShard`;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 24);
    }

    Y_UNIT_TEST_TWIN(ResultChannelFlowControlPauseResume, ClientStats) {
        TKikimrSettings settings = TKikimrSettings().SetUseRealThreads(false);
        settings.AppConfig.MutableFeatureFlags()->SetEnableKqpRuntimeStats(true);

        TKikimrRunner kikimr(settings);
        const ui32 totalRows = 2000;
        kikimr.RunCall([&] { CreateManyShardsTable(kikimr, totalRows, 50, 20); return true; });

        auto client = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        TActorId executerId;
        THashSet<ui32> pausedChannels;
        bool resuming = false;
        ui64 rowsWhilePaused = 0;
        ui64 rowsAfterResume = 0;
        auto streamSender = runtime.AllocateEdgeActor();
        ui64 queryStatsReports = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvKqp::TEvCurrentQueryStats::EventType) {
                const auto& msg = *ev->Get<TEvKqp::TEvCurrentQueryStats>();
                if (msg.SessionId == session.GetId().c_str()) {
                    ++queryStatsReports;
                }
            }
            if (ev->GetTypeRewrite() == TEvKqpExecuter::TEvStreamData::EventType && ev->Recipient == streamSender) {
                auto& record = ev->Get<TEvKqpExecuter::TEvStreamData>()->Record;
                auto resp = MakeHolder<TEvKqpExecuter::TEvStreamDataAck>(record.GetSeqNo(), record.GetChannelId());
                resp->Record.SetEnough(false);

                executerId = ev->Sender;
                if (!resuming) {
                    pausedChannels.insert(record.GetChannelId());
                    rowsWhilePaused += record.GetResultSet().rows().size();
                    resp->Record.SetFreeSpace(-1);
                } else {
                    rowsAfterResume += record.GetResultSet().rows().size();
                    resp->Record.SetFreeSpace(100_MB);
                }

                runtime.Send(new IEventHandle(ev->Sender, sender, resp.Release()));
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto request = NDataShard::NKqpHelpers::MakeStreamRequest(
            streamSender, "SELECT * FROM `/Root/ManyShardsTable`;", false);
        request->Record.MutableRequest()->SetSessionId(session.GetId().c_str());
        request->Record.MutableRequest()->SetDatabase("/Root");
        request->Record.MutableRequest()->SetKeepSession(true);
        if (ClientStats) {
            request->Record.MutableRequest()->SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC);
            request->SetProgressStatsPeriod(TDuration::MilliSeconds(1));
        }
        NDataShard::NKqpHelpers::SendRequest(runtime, streamSender, std::move(request));

        runtime.WaitFor("paused result channel", [&] { return !pausedChannels.empty(); });
        runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_GE(queryStatsReports, 1);
        runtime.SimulateSleep(TDuration::Seconds(33));
        UNIT_ASSERT_GE(queryStatsReports, 2);
        UNIT_ASSERT(!pausedChannels.empty());
        UNIT_ASSERT_LT_C(rowsWhilePaused, totalRows,
            "not all rows should be delivered while every result channel is paused");

        resuming = true;
        // StreamExecuteScanQuery historically resumes with ChannelId=0 while result channel ids start from 1.
        auto resumeAck = MakeHolder<TEvKqpExecuter::TEvStreamDataAck>(0, 0);
        resumeAck->Record.SetEnough(false);
        resumeAck->Record.SetFreeSpace(100_MB);
        runtime.Send(new IEventHandle(executerId, sender, resumeAck.Release()));

        auto reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(streamSender);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
            reply->Get()->Record.GetResponse().DebugString());

        UNIT_ASSERT_GT(rowsAfterResume, 0);
        UNIT_ASSERT_VALUES_EQUAL(rowsWhilePaused + rowsAfterResume, totalRows);
    }

    Y_UNIT_TEST(LocalCAsDelayFirstStatsReport) {
        using NYql::NDq::TEvDqCompute::TEvState;

        auto settings = RemoteTaskSettings(1);
        settings.AppConfig.MutableFeatureFlags()->SetEnableKqpRuntimeStats(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        // Keep the local compute actor waiting for input until its first stats report.
        TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> startRequests(runtime, [](const auto& ev) {
            return ev->Sender.NodeId() != ev->GetRecipientRewrite().NodeId();
        });
        THashMap<TActorId, TInstant> helloTimes;
        THashMap<TActorId, TInstant> firstReportTimes;
        const auto observer = runtime.AddObserver<TEvState>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetState() == NYql::NDqProto::COMPUTE_STATE_EXECUTING) {
                auto& times = record.HasStats() ? firstReportTimes : helloTimes;
                times.emplace(ev->Sender, runtime.GetCurrentTime());
            }
        });

        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto query = kikimr.RunInThreadPool([&] {
            return db.ExecuteQuery("SELECT COUNT(*) FROM `/Root/EightShard`;",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        runtime.WaitFor("remote task start request", [&] { return !startRequests.empty(); }, TDuration::Seconds(10));
        const auto& request = startRequests.front()->Get()->Record;
        const auto& channel = request.GetTasks(0).GetOutputs(0).GetChannels(0);
        const auto consumer = ActorIdFromProto(channel.GetDstEndpoint().GetActorId());
        UNIT_ASSERT_VALUES_EQUAL(consumer.NodeId(), startRequests.front()->Sender.NodeId());

        runtime.WaitFor("first stats from the idle local CA", [&] { return firstReportTimes.contains(consumer); },
            CurrentQueryStatsReportInterval + TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(firstReportTimes.at(consumer) - helloTimes.at(consumer), CurrentQueryStatsReportInterval);

        startRequests.Stop().Unblock();
        auto result = runtime.WaitFuture(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    // TODO: Test shard write shuffle.
    /*
    Y_UNIT_TEST(BlindWriteDistributed) {
        TKikimrRunner kikimr;
        auto gateway = MakeIcGateway(kikimr);

        TExprContext ctx;
        auto tx = BuildTxPlan(R"(
            DECLARE $items AS 'List<Struct<Key:Uint64?, Text:String?>>';

            $itemsSource = (
                SELECT Item.Key AS Key, Item.Text AS Text
                FROM (SELECT $items AS List) FLATTEN BY List AS Item
            );

            UPSERT INTO [Root/EightShard]
            SELECT * FROM $itemsSource;
        )", gateway, ctx, kikimr.GetTestServer().GetRuntime()->GetAnyNodeActorSystem());

        LogTxPlan(kikimr, tx);

        auto db = kikimr.GetTableClient();
        auto params = db.GetParamsBuilder()
            .AddParam("$items")
                .BeginList()
                .AddListItem()
                    .BeginStruct()
                    .AddMember("Key")
                        .OptionalUint64(205)
                    .AddMember("Text")
                        .OptionalString("New")
                    .EndStruct()
                .AddListItem()
                    .BeginStruct()
                    .AddMember("Key")
                        .OptionalUint64(505)
                    .AddMember("Text")
                        .OptionalString("New")
                    .EndStruct()
                .EndList()
                .Build()
            .Build();

        auto paramsMap = GetParamsMap(std::move(params));

        IKqpGateway::TExecPhysicalRequest request;
        request.Transactions.emplace_back(tx.Ref(), GetParamRefsMap(paramsMap));

        auto txResult = gateway->ExecutePhysical(std::move(request)).GetValueSync();
        UNIT_ASSERT(txResult.Success());

        UNIT_ASSERT_VALUES_EQUAL(txResult.ExecuterResult.GetStats().GetAffectedShards(), 2);

        auto session = db.CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteDataQuery(R"(
            SELECT * FROM [Root/EightShard] WHERE Text = "New" ORDER BY Key;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());

        CompareYson(R"(
            [
                [#;[205u];["New"]];
                [#;[505u];["New"]]
            ]
        )", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
    */
    Y_UNIT_TEST(OversizedStartKqpTasksRequestReturnsLimitExceeded) {
        auto settings = RemoteTaskSettings(2);
        const auto shutdownTimeout = TDuration::Seconds(5);
        settings.AppConfig.MutableTableServiceConfig()->MutableQueryLimits()->SetWaitCAStatsTimeoutMs(shutdownTimeout.MilliSeconds());
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t largestTask = 0;
        size_t remoteRequests = 0;
        const auto observer = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            if (ev->Sender.NodeId() != ev->GetRecipientRewrite().NodeId()) {
                ++remoteRequests;
                for (const auto& task : ev->Get()->Record.GetTasks()) {
                    largestTask = Max(largestTask, task.ByteSizeLong());
                }
            }
        });

        auto reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(StartDistributedCount(runtime), TDuration::Seconds(10));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_GT(largestTask, 0u);

        // Each task fits individually, but the complete request exceeds the test limit.
        const auto oldLimit = GetMaxStartKqpTasksRequestSize();
        SetMaxStartKqpTasksRequestSize(largestTask);
        Y_DEFER { SetMaxStartKqpTasksRequestSize(oldLimit); };
        remoteRequests = 0;
        const auto startedAt = runtime.GetCurrentTime();
        reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(StartDistributedCount(runtime), TDuration::Seconds(10));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_C(runtime.GetCurrentTime() - startedAt < shutdownTimeout, "Executer waited for the shutdown timer");
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetResponse().DebugString(), "TEvStartKqpTasksRequest size limit exceeded");
        UNIT_ASSERT_VALUES_EQUAL(remoteRequests, 0u);
    }

    Y_UNIT_TEST(OversizedStartKqpTasksRequestOnRetry) {
        TKikimrRunner kikimr(RemoteTaskSettings(2));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        TBlockEvents<TEvKqpNode::TEvStartKqpTasksRequest> starts(runtime, [](const auto& ev) {
            return ev->Sender.NodeId() != ev->GetRecipientRewrite().NodeId();
        });
        const auto client = StartDistributedCount(runtime);
        runtime.WaitFor("remote start request", [&] { return !starts.empty(); }, TDuration::Seconds(10));

        // Force only the rebuilt request to exceed the limit.
        const auto oldLimit = GetMaxStartKqpTasksRequestSize();
        SetMaxStartKqpTasksRequestSize(1);
        Y_DEFER { SetMaxStartKqpTasksRequestSize(oldLimit); };
        const auto& request = starts.front();
        const auto abortObserver = runtime.AddObserver<TEvKqp::TEvAbortExecution>([executer = request->Sender](auto& ev) {
            UNIT_ASSERT_C(ev->Sender != executer || ev->GetRecipientRewrite() != executer,
                "A queued FINISHED could complete the query before a self-sent abort");
        });
        const auto nodeIndex = request->GetRecipientRewrite().NodeId() - runtime.GetFirstNodeId();
        auto undelivered = MakeHolder<TEvents::TEvUndelivered>(TEvKqpNode::TEvStartKqpTasksRequest::EventType,
            TEvents::TEvUndelivered::ReasonActorUnknown);
        runtime.Send(new IEventHandle(request->Sender, request->Recipient, undelivered.Release(), 0, request->Cookie),
            nodeIndex, true);

        auto reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(client, TDuration::Seconds(5));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetResponse().DebugString(), "TEvStartKqpTasksRequest size limit exceeded");
        UNIT_ASSERT_VALUES_EQUAL(starts.size(), 1u);
    }

    Y_UNIT_TEST(OversizedTaskReturnsLimitExceeded) {
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings().SetKqpSettings({setting});
        serverSettings.SetNodeCount(2);
        TKikimrRunner kikimr(serverSettings);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        TString tableName = "/Root/TestLimitSize";
        const int column_count = 49;
        auto partitions =
            TExplicitPartitions().AppendSplitPoints(TValueBuilder()
                                                        .BeginTuple()
                                                        .AddElement()
                                                        .BeginOptional()
                                                        .Uint64(24)
                                                        .EndOptional()
                                                        .EndTuple()
                                                        .Build());

        { /* create table */
            auto tableBuilder = db.GetTableBuilder();
            tableBuilder.AddNonNullableColumn("Key", EPrimitiveType::Uint64);
            for (int i = 0; i < column_count; i++) {
                tableBuilder.AddNonNullableColumn(
                    TStringBuilder() << "Value" << i, EPrimitiveType::Uint64);
            }
            tableBuilder.SetPrimaryKeyColumns({"Key"}).SetPartitionAtKeys(
                partitions);
            auto result = session.CreateTable(tableName, tableBuilder.Build())
                              .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        { /* fill in the table */
            TValueBuilder rows;
            rows.BeginList();
            for (int i = 0; i < 50; ++i) {
                auto &rbuilder =
                    rows.AddListItem().BeginStruct().AddMember("Key").Uint64(i);
                for (int c = 0; c < column_count; c++) {
                    rbuilder.AddMember(TStringBuilder() << "Value" << c)
                        .Uint64(i + c);
                }
                rbuilder.EndStruct();
            }
            rows.EndList();

            auto res = db.BulkUpsert(tableName, rows.Build()).GetValueSync();
            Cerr << res.GetIssues().ToString();
            UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SUCCESS);
        }

        TStringBuilder query;
        query << "UPDATE `/Root/TestLimitSize` ON SELECT `Key`, ";
        for (int i = 0; i < column_count; i++) {
            if (i)
                query << ", ";
            query << "($s)->(CASE\n";
            for (int j = 0; j < column_count; j++) {
                query << "\tWHEN $s > " << j * 10 << " THEN " << j + 1 << "\n";
            }
            query << "\tELSE " << i << "\n";
            query << "END)(`Value" << i << "`) as `Value" << i << "`\n";
        }
        query << "FROM `/Root/TestLimitSize`;";

        ui64 oldSize = GetMaxTaskSize();
        SetMaxTaskSize(200_KB);
        Y_DEFER { SetMaxTaskSize(oldSize); };
        auto result =
            session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx())
                .ExtractValueSync();

        UNIT_ASSERT(!result.IsSuccess());
        // After the fix: NDqProto::LIMIT_EXCEEDED ->
        // Ydb::PRECONDITION_FAILED. Before the fix this would have been
        // EStatus::ABORTED.
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(),
                                   EStatus::PRECONDITION_FAILED,
                                   result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                                    "Datashard program size limit exceeded");
    }
}

Y_UNIT_TEST_SUITE(KqpCurrentExecutionStats) {

using namespace NYql::NDqProto;

    Y_UNIT_TEST(RuntimeStatsPreserveExistingReporting) {
        for (bool enabled : {false, true}) {
            for (bool streaming : {false, true}) {
                for (auto progressPeriod : {TDuration::Zero(), TDuration::MilliSeconds(1), TDuration::Seconds(1)}) {
                    TUserRequestContext context;
                    context.CurrentQueryStatsInterval = enabled ? TDuration::Seconds(30) : TDuration::Zero();
                    context.IsStreamingQuery = streaming;

                    const auto settings = MakeStatsReportingSettings(context, progressPeriod);
                    UNIT_ASSERT_VALUES_EQUAL(settings.CollectCurrentQueryStats, enabled);
                    UNIT_ASSERT_VALUES_EQUAL(settings.WithProgressStats, progressPeriod != TDuration::Zero());
                    UNIT_ASSERT_VALUES_EQUAL(settings.LocalReportStatsSettings.Defined(), enabled);
                    if (enabled) {
                        UNIT_ASSERT_VALUES_EQUAL(settings.LocalReportStatsSettings->MinInterval,
                            progressPeriod ? progressPeriod : TDuration::Seconds(30));
                        UNIT_ASSERT_VALUES_EQUAL(settings.LocalReportStatsSettings->MaxInterval, TDuration::Seconds(30));
                        UNIT_ASSERT(settings.LocalReportStatsSettings->DelayFirstReport);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(settings.RemoteReportStatsSettings.Defined(), streaming);
                    if (streaming) {
                        UNIT_ASSERT_VALUES_EQUAL(settings.RemoteReportStatsSettings->MinInterval, TDuration::Seconds(1));
                        UNIT_ASSERT_VALUES_EQUAL(settings.RemoteReportStatsSettings->MaxInterval, TDuration::Seconds(5));
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(CurrentQueryStatsPublisherReportsRateAndStaleness) {
        TCurrentQueryStatsPublisher publisher(TMonotonic::Seconds(10), TDuration::Seconds(30));
        TCurrentExecStatsReport report;
        report.Stats.ReadIngressBytes = 600;
        report.SequenceNo = 1;

        UNIT_ASSERT(publisher.Update(report));
        auto first = publisher.Publish(TMonotonic::Seconds(30));
        UNIT_ASSERT(first);
        UNIT_ASSERT(!first->Stats.ReadIngressBytesRate);
        UNIT_ASSERT(first->ScheduleNextPublish);

        auto stale = publisher.Publish(TMonotonic::Seconds(60));
        UNIT_ASSERT(stale);
        UNIT_ASSERT(!stale->Stats.ReadIngressBytesRate);
        UNIT_ASSERT(!stale->ScheduleNextPublish);

        report.SequenceNo = 2;
        UNIT_ASSERT(publisher.Update(report));
        auto zero = publisher.Publish(TMonotonic::Seconds(90));
        UNIT_ASSERT(zero);
        UNIT_ASSERT(zero->Stats.ReadIngressBytesRate);
        UNIT_ASSERT_VALUES_EQUAL(*zero->Stats.ReadIngressBytesRate, 0);

        report.Stats.ReadIngressBytes = 1200;
        report.SequenceNo = 3;
        UNIT_ASSERT(publisher.Update(report));
        auto rate = publisher.Publish(TMonotonic::Seconds(120));
        UNIT_ASSERT(rate);
        UNIT_ASSERT(rate->Stats.ReadIngressBytesRate);
        UNIT_ASSERT_VALUES_EQUAL(*rate->Stats.ReadIngressBytesRate, 20);
    }

TDqComputeActorStats MakeReport(ui64 taskId, ui64 cpu, ui64 memory, ui64 tableBytes, ui64 sourceBytes) {
    TDqComputeActorStats report;
    report.SetMemoryUsage(memory);
    auto& task = *report.AddTasks();
    task.SetTaskId(taskId);
    task.SetCpuTimeUs(cpu);
    task.SetIngressBytes(sourceBytes);
    auto& table = *task.AddTables();
    table.SetTablePath("/Root/Table");
    table.SetReadBytes(tableBytes);
    return report;
}

    void Init(TQueryExecutionStats& stats) {
    stats.TaskCount = 2;
    stats.TaskCount4 = 4;
    stats.ComputeCpuTimeUs.Resize(4);
    stats.StartTs = TInstant::Seconds(10);
    }

    Y_UNIT_TEST(RuntimeStatsAreDisabledByDefault) {
        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0);
        Init(stats);
        stats.UpdateTaskStats(1, 1, MakeReport(1, 100, 4096, 1000, 700), nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());

        const auto snapshot = stats.GetCurrentQueryResources();
        UNIT_ASSERT_VALUES_EQUAL(snapshot.CpuTimeUs, 100);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 0);
    }

    Y_UNIT_TEST(CollectWithoutFullProfile) {
        for (auto mode : {Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                          Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC}) {
            TQueryExecutionStats stats(mode, nullptr, nullptr, 0, true);
            Init(stats);
            auto first = MakeReport(1, 100, 4096, 1000, 700);
            auto second = MakeReport(2, 200, 8192, 2000, 1400);
            stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
            stats.UpdateTaskStats(2, 2, second, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
            stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
            stats.StorageCpuTimeUs = 50;
            auto snapshot = stats.GetCurrentQueryResources();
            UNIT_ASSERT_VALUES_EQUAL(snapshot.CpuTimeUs, 350);
            UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 12288);
            UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 2100);
            UNIT_ASSERT(stats.StageStats.empty());

            first.SetMemoryUsage(0);
            first.MutableTasks(0)->SetCpuTimeUs(150);
            stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
            snapshot = stats.GetCurrentQueryResources();
            UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 8192);
            UNIT_ASSERT_VALUES_EQUAL(snapshot.CpuTimeUs, 400);

            stats.UpdateTaskStats(2, 2, second, nullptr, COMPUTE_STATE_FINISHED, TDuration::Max());
            snapshot = stats.GetCurrentQueryResources();
            UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 0);
            UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 2100);
            UNIT_ASSERT_VALUES_EQUAL(snapshot.CpuTimeUs, 400);
        }
    }

    Y_UNIT_TEST(ScanIngressUsesExistingStats) {
        const TVector<IKqpGateway::TPhysicalTxData> transactions;
        const IKqpGateway::TPhysicalTxData tx(nullptr, nullptr);
        const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
        TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
        const NYql::NDq::TStageId stageId(0, 1);
        graph.AddStageInfo(TStageInfo(stageId, 0, 0, TStageInfoMeta(tx)));
        auto& stage = graph.GetStageInfo(stageId);
        stage.Meta.TablePath = "/Root/Table";
        auto& task = graph.AddTask(stage);

        for (auto kind : {ETableKind::Datashard, ETableKind::Olap, ETableKind::SysView}) {
            stage.Meta.TableKind = kind;
            for (bool scan : {false, true}) {
                task.Meta.ScanTask = scan;
                for (auto mode : {Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                                  Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC,
                                  Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL,
                                  Ydb::Table::QueryStatsCollection::STATS_COLLECTION_PROFILE}) {
                    TQueryExecutionStats stats(mode, &graph, nullptr, 0, true);
                    Init(stats);
                    const bool scanActor = scan && kind != ETableKind::SysView;
                    const ui64 sourceBytes = 700;
                    const ui64 scanBytes = scanActor ? 1000 : 0;
                    const auto ingressBytes = sourceBytes + (CollectFullStats(mode) ? scanBytes : 0);
                    auto report = MakeReport(task.Id, 100, 4096, 1000, ingressBytes);
                    auto& otherTable = *report.MutableTasks(0)->AddTables();
                    otherTable.SetTablePath("/Root/Other");
                    otherTable.SetReadBytes(sourceBytes);
                    stats.UpdateTaskStats(1, task.Id, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
                    stats.UpdateTaskStats(1, task.Id, report, nullptr, COMPUTE_STATE_FINISHED, TDuration::Max());
                    UNIT_ASSERT_VALUES_EQUAL(stats.GetCurrentQueryResources().ReadIngressBytes, sourceBytes + scanBytes);
                    UNIT_ASSERT_VALUES_EQUAL(stats.GetCurrentQueryResources().ComputeMemoryBytes, 0);
                    UNIT_ASSERT_VALUES_EQUAL(stats.Tables.at("/Root/Table").ReadBytes.Sum, 1000);
                    UNIT_ASSERT_VALUES_EQUAL(stats.Tables.at("/Root/Other").ReadBytes.Sum, sourceBytes);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(ScanStatsReachPlanInput, SimpleReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        const TString reader = SimpleReader ? "SIMPLE" : "TRIVIAL";
        settings.AppConfig.MutableColumnShardConfig()->SetReaderClassName(reader);
        settings.AppConfig.MutableFeatureFlags()->SetEnableColumnShardStats(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto db = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        kikimr.RunCall([&] {
            auto session = client.CreateSession().GetValueSync().GetSession();
            const auto create = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/CheckStats` (
                    id Uint64 NOT NULL, data Uint64, PRIMARY KEY (id)
                ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )").GetValueSync();
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
            const auto write = db.ExecuteQuery("UPSERT INTO `/Root/CheckStats` (id, data) VALUES (1u, 42u), (2u, 45u);",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            return true;
        });

        const TString query = "SELECT id, data FROM `/Root/CheckStats`;";
        TDqExecutionStats snapshot;
        const auto observer = runtime.AddObserver<TEvKqpExecuter::TEvTxResponse>([&](auto& ev) {
            const auto& stats = ev->Get()->Record.GetResponse().GetResult().GetStats();
            if (stats.TxPlansWithStatsSize() && stats.StagesSize()) {
                snapshot.CopyFrom(stats);
            }
        });
        const auto verify = [&](bool profile) {
            ui32 matchingStages = 0;
            for (const auto& stage : snapshot.GetStages()) {
                NKqpProto::TKqpStageExtraStats extra;
                stage.GetExtra().UnpackTo(&extra);
                bool readsTable = false;
                for (const auto& table : stage.GetTables()) {
                    readsTable |= table.GetTablePath() == "/Root/CheckStats";
                }
                if (!readsTable) {
                    UNIT_ASSERT(!extra.HasCsScanStats());
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(extra.HasCsScanStats(), profile, snapshot.DebugString());
                ui64 calls = 0;
                for (const auto& meta : extra.GetCsScanStats().GetMetasteps()) {
                    for (const auto& step : meta.GetSteps()) {
                        calls += step.GetCalls();
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(calls > 0, profile);
                UNIT_ASSERT(!stage.GetStageGuid().empty());
                for (const auto& text : snapshot.GetTxPlansWithStats()) {
                    if (text.empty()) {
                        continue;
                    }
                    NJson::TJsonValue plan;
                    UNIT_ASSERT(NJson::ReadJsonTree(text, &plan, true));
                    const auto node = FindPlanNodeByKv(plan, "StageGuid", stage.GetStageGuid());
                    if (node.IsDefined()) {
                        UNIT_ASSERT_C(node.GetValueByPath("Stats.PhysicalStageId"), text);
                        UNIT_ASSERT_VALUES_EQUAL(node["Stats"]["PhysicalStageId"].GetIntegerSafe(), stage.GetStageId());
                        UNIT_ASSERT_VALUES_EQUAL_C(node["Stats"].Has("CsScanStats"), profile, text);
                        if (profile) {
                            ui64 renderedCalls = 0;
                            for (const auto& meta : node["Stats"]["CsScanStats"]["Metasteps"].GetArraySafe()) {
                                for (const auto& step : meta["Steps"].GetArraySafe()) {
                                    renderedCalls += step["Calls"].GetUIntegerSafe();
                                }
                            }
                            UNIT_ASSERT_VALUES_EQUAL(renderedCalls, calls);
                        }
                        ++matchingStages;
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(matchingStages, 1, snapshot.DebugString());
            snapshot.Clear();
        };
        for (const bool profile : {false, true}) {
            const auto result = kikimr.RunCall([&] {
                NYdb::NQuery::TExecuteQuerySettings options;
                options.StatsMode(profile ? NYdb::NQuery::EStatsMode::Profile : NYdb::NQuery::EStatsMode::Full);
                return db.ExecuteQuery("SELECT data FROM `/Root/CheckStats` WHERE id = 1u;", NYdb::NQuery::TTxControl::NoTx(), options).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
            verify(profile);
            UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
            const auto text = *result.GetStats()->GetPlan();
            NJson::TJsonValue plan;
            UNIT_ASSERT(NJson::ReadJsonTree(text, &plan, true));
            const auto scans = FindPlanNodes(plan["Plan"], "CsScanStats");
            UNIT_ASSERT_VALUES_EQUAL_C(scans.size(), profile ? 1u : 0u, text);
            if (profile) {
                const auto scan = FindPlanNodeByKv(scans.front()["Metasteps"], "Name", "PK_FILTER");
                UNIT_ASSERT_C(scan.IsDefined(), text);
                const auto predicate = FindPlanNodeByKv(scan["Steps"], "Name", "PREDICATE");
                UNIT_ASSERT_C(predicate.IsDefined(), text);
                UNIT_ASSERT_VALUES_EQUAL_C(predicate["Details"]["Columns"][0].GetStringSafe(), "id", text);
                UNIT_ASSERT_C(!predicate["Details"].Has("Predicate"), text);
            }
        }
        kikimr.RunCall([&] {
            TStreamExecScanQuerySettings options;
            options.CollectQueryStats(ECollectQueryStatsMode::Profile);
            auto it = client.StreamExecuteScanQuery(query, options).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(CollectStreamResult(it).RowsCount, 2);
            return true;
        });
        verify(true);
    }

    Y_UNIT_TEST(CsScanColumnNamesUseStageSchema) {
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        NKqpProto::TKqpPhyTx tx;
        tx.SetType(NKqpProto::TKqpPhyTx::TYPE_GENERIC);
        for (ui64 version : {1u, 2u}) {
            tx.AddStages();
            auto* table = tx.AddTables();
            table->MutableId()->SetTableId(42);
            table->MutableId()->SetVersion(version);
            auto* column = (*table->MutableColumns())[1].MutableId();
            column->SetId(1);
            column->SetName(version == 1 ? "before" : "after");
        }
        TVector<IKqpGateway::TPhysicalTxData> transactions;
        transactions.emplace_back(std::make_shared<TKqpPhyTxHolder>(nullptr, &tx, nullptr, nullptr), nullptr);
        const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
        TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
        for (ui32 i = 0; i < tx.StagesSize(); ++i) {
            graph.GetStageInfo(graph.MakeStageId(0, i)).Meta.TableId = MakeTableId(tx.GetTables(i).GetId());
        }
        auto info = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TColumnTableInfo>();
        auto* shardingKey = info->Description.MutableSchema()->AddColumns();
        shardingKey->SetId(2);
        shardingKey->SetName("sharding_key");
        graph.GetStageInfo(graph.MakeStageId(0, 1)).Meta.ColumnTableInfoPtr = info;

        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_PROFILE, &graph, nullptr, 0);
        stats.Prepare();
        const auto makeResolver = stats.GetColumnResolverFactory();
        const auto first = makeResolver(0);
        const auto second = makeResolver(1);
        UNIT_ASSERT_VALUES_EQUAL(first(1), "before");
        UNIT_ASSERT_VALUES_EQUAL(second(1), "after");
        UNIT_ASSERT(first(2).empty());
        UNIT_ASSERT_VALUES_EQUAL(second(2), "sharding_key");
        UNIT_ASSERT_VALUES_EQUAL(second(NOlap::NPortion::TSpecialColumns::SPEC_COL_DELETE_FLAG_INDEX), "_yql_delete_flag");
    }

    Y_UNIT_TEST(ProfileExportsColumnShardScanStats) {
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        std::array<NKqpProto::TKqpPhyTx, 2> txProtos;
        TVector<IKqpGateway::TPhysicalTxData> transactions;
        for (auto& tx : txProtos) {
            tx.SetType(NKqpProto::TKqpPhyTx::TYPE_GENERIC);
            tx.AddStages()->SetStageGuid(TStringBuilder() << "scan-" << transactions.size());
            transactions.emplace_back(std::make_shared<TKqpPhyTxHolder>(nullptr, &tx, nullptr, nullptr), nullptr);
        }
        const NKikimrConfig::TTableServiceConfig::TAggregationConfig aggregation;
        TKqpTasksGraph graph("/Root", transactions, nullptr, {}, aggregation, nullptr, {}, nullptr, false);
        graph.GetMeta().UserRequestContext = MakeIntrusive<TUserRequestContext>();
        auto table = MakeIntrusive<TTableConstInfo>("/Root/Table");
        table->TableKind = ETableKind::Olap;
        for (size_t txIdx = 0; txIdx < transactions.size(); ++txIdx) {
            auto& stage = graph.GetStageInfo(graph.MakeStageId(txIdx, 0));
            stage.Meta.TablePath = table->Path;
            stage.Meta.TableKind = table->TableKind;
            stage.Meta.TableConstInfo = table;
            auto& task = graph.AddTask(stage);
            task.Meta.ScanTask = true;
            task.Meta.Reads.ConstructInPlace();

            const auto* serialized = graph.ArenaSerializeTaskToProto(task, false);
            UNIT_ASSERT_VALUES_EQUAL(serialized->GetStageId(), stage.Id.StageId);
        }

        const auto makeDelta = [](ui64 calls) {
            NColumnShard::TScanStats delta;
            auto& metastep = *delta.AddMetasteps();
            metastep.SetKind(NColumnShard::PREPARE_SOURCE);
            metastep.SetCalls(calls);
            auto& step = *metastep.AddSteps();
            step.SetName("INITIALIZE_SOURCE");
            step.SetCalls(calls);
            return delta;
        };

        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_PROFILE, &graph, nullptr, 0);
        stats.Prepare();
        stats.AddNodeShardsCount(1, 1, 3);
        const auto checkExport = [&](ui64 firstCalls, ui64 secondCalls) {
            TDqExecutionStats result;
            runtime.RunCall([&] {
                stats.ExportExecStats(result);
                return true;
            });
            UNIT_ASSERT_VALUES_EQUAL(result.StagesSize(), 2);
            const auto text = AddExecStatsToTxPlan(R"({"Plans":[{"StageGuid":"scan-0"},{"StageGuid":"scan-1"}]})", result, true,
                                                   stats.GetColumnResolverFactory());
            NJson::TJsonValue plan;
            UNIT_ASSERT(NJson::ReadJsonTree(text, &plan, true));
            for (const auto& stage : result.GetStages()) {
                const auto expectedCalls = stage.GetStageId() == 0 ? firstCalls : secondCalls;
                const auto& json = plan["Plans"][stage.GetStageId()]["Stats"];
                UNIT_ASSERT_VALUES_EQUAL_C(json.Has("CsScanStats"), expectedCalls != 0, text);
                NKqpProto::TKqpStageExtraStats extra;
                if (stage.HasExtra()) {
                    UNIT_ASSERT(stage.GetExtra().UnpackTo(&extra));
                }
                UNIT_ASSERT_VALUES_EQUAL(extra.NodeStatsSize(), stage.GetStageId() == 1 ? 1 : 0);
                if (stage.GetStageId() == 1) {
                    UNIT_ASSERT_VALUES_EQUAL(extra.GetNodeStats(0).GetNodeId(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(extra.GetNodeStats(0).GetShardsCount(), 3);
                }
                UNIT_ASSERT_VALUES_EQUAL(extra.HasCsScanStats(), expectedCalls != 0);
                if (expectedCalls) {
                    UNIT_ASSERT_VALUES_EQUAL(json["CsScanStats"]["SourcesCount"].GetUIntegerSafe(), expectedCalls);
                    UNIT_ASSERT_VALUES_EQUAL(extra.GetCsScanStats().MetastepsSize(), 1);
                    const auto& metastep = extra.GetCsScanStats().GetMetasteps(0);
                    UNIT_ASSERT(metastep.GetKind() == NColumnShard::PREPARE_SOURCE);
                    UNIT_ASSERT_VALUES_EQUAL(metastep.StepsSize(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(metastep.GetSteps(0).GetCalls(), expectedCalls);
                }
            }
        };

        // Fetcher deltas may arrive before the first compute actor report.
        const auto firstStage = graph.MakeStageId(0, 0).StageId;
        const auto secondStage = graph.MakeStageId(1, 0).StageId;
        UNIT_ASSERT_UNEQUAL(firstStage, secondStage);
        stats.AddCsScanStats(firstStage, {});
        stats.AddCsScanStats(secondStage + 1, makeDelta(100));
        stats.AddCsScanStats(secondStage, makeDelta(2));
        stats.AddCsScanStats(secondStage, makeDelta(7));
        checkExport(0, 9);
        stats.AddCsScanStats(firstStage, makeDelta(11));
        stats.AddCsScanStats(secondStage, makeDelta(5));
        checkExport(11, 14);
        checkExport(11, 14);

        TQueryExecutionStats full(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL, &graph, nullptr, 0);
        full.Prepare();
        full.AddCsScanStats(secondStage, makeDelta(5));
        UNIT_ASSERT(!full.StageStats.at(secondStage).CsScanStats);
    }

    Y_UNIT_TEST(UpdateTotalsFromPartialReports) {
        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(stats);
        auto first = MakeReport(1, 100, 4096, 1000, 700);
        auto* extra = first.MutableTasks(0)->AddTables();
        extra->SetTablePath("/Root/Other");
        extra->SetReadBytes(500);
        auto second = MakeReport(2, 200, 8192, 2000, 1400);
        stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        stats.UpdateTaskStats(2, 2, second, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());

        first.MutableTasks(0)->MutableTables()->RemoveLast();
        first.MutableTasks(0)->MutableTables(0)->SetReadBytes(1500);
        first.MutableTasks(0)->SetIngressBytes(900);
        first.SetMemoryUsage(2048);
        stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        auto snapshot = stats.GetCurrentQueryResources();
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 2300);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 10240);

        first.MutableTasks(0)->MutableTables(0)->SetReadBytes(0);
        first.MutableTasks(0)->SetIngressBytes(0);
        first.SetMemoryUsage(0);
        stats.UpdateTaskStats(1, 1, first, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        snapshot = stats.GetCurrentQueryResources();
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 2300);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 8192);

        auto storage = MakeReport(0, 0, 0, 300, 0);
        stats.UpdateTaskStats(1, 0, storage, nullptr, COMPUTE_STATE_FINISHED, TDuration::Max());
        stats.UpdateTaskStats(1, 0, storage, nullptr, COMPUTE_STATE_FINISHED, TDuration::Max());
        stats.UpdateTaskStats(2, 2, TDqComputeActorStats{}, nullptr, COMPUTE_STATE_FAILURE, TDuration::Max());
        snapshot = stats.GetCurrentQueryResources();
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 2300);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 0);
    }

    Y_UNIT_TEST(FinalReportReleasesMemoryWithoutProgressDelivery) {
        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(stats);
        auto report = MakeReport(1, 100, 4096, 1000, 700);
        stats.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        const auto progress = stats.TakeCurrentStats();
        stats.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_FINISHED, TDuration::Max());
        const auto final = stats.TakeCurrentStats(true);
        UNIT_ASSERT_GT(final.SequenceNo, progress.SequenceNo);
        TCurrentQueryStats query;
        TCurrentQueryStats::TSourceState source;
        query.Update(source, final);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->CpuTimeUs, 100);
    }

    Y_UNIT_TEST(AggregatePhysicalExecutions) {
        TCurrentQueryStats query;
        UNIT_ASSERT(!query.Get());
        TQueryExecutionStats first(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        TQueryExecutionStats second(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(first);
        Init(second);
        auto report = MakeReport(1, 100, 4096, 1000, 700);
        first.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        TCurrentQueryStats::TSourceState firstSource, secondSource, thirdSource;
        query.Update(firstSource, first.TakeCurrentStats());
        query.Update(firstSource, first.TakeCurrentStats());
        second.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        query.Update(secondSource, second.TakeCurrentStats());
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->CpuTimeUs, 200);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 8192);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ReadIngressBytes, 1400);
        query.Update(firstSource, first.TakeCurrentStats(true));
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 4096);
        query.Update(secondSource, second.TakeCurrentStats(true));
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->CpuTimeUs, 200);
        TQueryExecutionStats third(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(third);
        third.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        query.Update(thirdSource, third.TakeCurrentStats());
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->CpuTimeUs, 300);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 4096);
    }

    Y_UNIT_TEST(FinishedSourceAcceptsNewExecutionSequence) {
        TCurrentQueryStats query;
        TCurrentQueryStats::TSourceState source;

        TQueryExecutionStats first(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(first);
        auto report = MakeReport(1, 100, 4096, 1000, 700);
        first.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        UNIT_ASSERT(query.Update(source, first.TakeCurrentStats()));
        UNIT_ASSERT(query.Finish(source));

        TQueryExecutionStats second(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE, nullptr, nullptr, 0, true);
        Init(second);
        second.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        const auto next = second.TakeCurrentStats();
        UNIT_ASSERT_VALUES_EQUAL(next.SequenceNo, 1);
        UNIT_ASSERT(query.Update(source, next));
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->CpuTimeUs, 200);
        UNIT_ASSERT_VALUES_EQUAL(query.Get()->ComputeMemoryBytes, 4096);
    }

    Y_UNIT_TEST(FailureWithoutTaskStatsReleasesMemory) {
        TQueryExecutionStats stats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC, nullptr, nullptr, 0, true);
        Init(stats);
        auto report = MakeReport(1, 100, 4096, 1000, 700);
        stats.UpdateTaskStats(1, 1, report, nullptr, COMPUTE_STATE_EXECUTING, TDuration::Max());
        stats.UpdateTaskStats(1, 1, TDqComputeActorStats{}, nullptr, COMPUTE_STATE_FAILURE, TDuration::Max());
        const auto snapshot = stats.GetCurrentQueryResources();
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ComputeMemoryBytes, 0);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.CpuTimeUs, 100);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.ReadIngressBytes, 700);
    }
}

} // namespace NKikimr::NKqp
