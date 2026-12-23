#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/kqp/common/control.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/generic/scope.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

TKikimrSettings RemoteTaskSettings() {
    auto settings = TKikimrSettings().SetUseRealThreads(false).SetNodeCount(2);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetDqChannelVersion(2);
    config->MutableResourceManager()->SetMaxNonParallelDataQueryTasksLimit(0);
    config->MutableResourceManager()->SetMaxNonParallelTasksExecutionLimit(0);
    return settings;
}

TActorId StartDistributedCount(TTestActorRuntime& runtime) {
    auto edge = runtime.AllocateEdgeActor();
    auto query = MakeHolder<TEvKqp::TEvQueryRequest>();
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

} // namespace

Y_UNIT_TEST_SUITE(KqpExecuter) {

<<<<<<< HEAD
=======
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

>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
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
        auto settings = RemoteTaskSettings();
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
        const auto abortObserver = runtime.AddObserver<TEvKqp::TEvAbortExecution>([](auto& ev) {
            UNIT_ASSERT_C(ev->Sender != ev->GetRecipientRewrite() || ev->Get()->Record.GetStatusCode() != NYql::NDqProto::StatusIds::LIMIT_EXCEEDED,
                "A local actor could report EXECUTING before a self-sent planning error");
        });
        remoteRequests = 0;
        const auto startedAt = runtime.GetCurrentTime();
        reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(StartDistributedCount(runtime), TDuration::Seconds(10));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_C(runtime.GetCurrentTime() - startedAt < shutdownTimeout, "Executer waited for the shutdown timer");
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetResponse().DebugString(), "TEvStartKqpTasksRequest size limit exceeded");
        UNIT_ASSERT_VALUES_EQUAL(remoteRequests, 0u);
    }

    Y_UNIT_TEST(OversizedStartKqpTasksRequestScan) {
        TKikimrRunner kikimr(RemoteTaskSettings());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto oldLimit = GetMaxStartKqpTasksRequestSize();
        SetMaxStartKqpTasksRequestSize(1);
        Y_DEFER { SetMaxStartKqpTasksRequestSize(oldLimit); };

        // Scan has no local actors to keep CheckExecutionComplete from reporting premature success.
        const auto client = runtime.AllocateEdgeActor();
        auto query = NDataShard::NKqpHelpers::MakeStreamRequest(client, "SELECT COUNT(*) FROM `/Root/EightShard`;");
        NDataShard::NKqpHelpers::SendRequest(runtime, client, std::move(query));
        auto reply = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(client, TDuration::Seconds(5));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetYdbStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Record.GetResponse().DebugString(), "TEvStartKqpTasksRequest size limit exceeded");
    }

    Y_UNIT_TEST(OversizedStartKqpTasksRequestOnRetry) {
        TKikimrRunner kikimr(RemoteTaskSettings());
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
}

} // namespace NKikimr::NKqp
