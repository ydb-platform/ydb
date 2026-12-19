#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/base/hive.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/executer_actor/kqp_planner.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <util/generic/scope.h>

#include <utility>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(KqpExecuter) {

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

    Y_UNIT_TEST(OversizedRemoteStartRequestFailsScan) {
        // Observers run only while the simulated runtime dispatches events.
        TKikimrSettings settings;
        settings.SetNodeCount(2);
        settings.SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);

        auto* runtime = kikimr.GetTestServer().GetRuntime();
        const auto firstNodeId = runtime->GetFirstNodeId();
        auto tableClient = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto created = kikimr.RunCall([&] { return tableClient.CreateSession().GetValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(created.GetStatus(), EStatus::SUCCESS, created.GetIssues().ToString());
        auto session = created.GetSession();

        {
            auto sender = runtime->AllocateEdgeActor();
            runtime->SendToPipe(runtime->GetAppData().DomainsInfo->GetHive(), sender,
                new TEvHive::TEvDrainNode(firstNodeId), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            runtime->GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
        }

        {
            TDescribeTableSettings describeSettings = TDescribeTableSettings()
                .WithTableStatistics(true)
                .WithPartitionStatistics(true)
                .WithShardNodesInfo(true);
            bool moved = false;
            for (int i = 0; i < 10 && !moved; ++i) {
                auto described = kikimr.RunCall([&] {
                    return session.DescribeTable("/Root/TwoShard", describeSettings).ExtractValueSync();
                });
                UNIT_ASSERT_VALUES_EQUAL_C(described.GetStatus(), EStatus::SUCCESS, described.GetIssues().ToString());
                const auto& stats = described.GetTableDescription().GetPartitionStats();
                moved = !stats.empty();
                for (const auto& part : stats) {
                    if (part.LeaderNodeId != firstNodeId + 1) {
                        moved = false;
                    }
                }
                if (!moved) {
                    runtime->SimulateSleep(TDuration::Seconds(2));
                }
            }
            UNIT_ASSERT_C(moved, "TwoShard partitions did not move to the second node");
        }

        const auto savedLimit = GetMaxSerializedStartRequestSize();
        Y_DEFER {
            SetMaxSerializedStartRequestSizeForTest(savedLimit);
        };
        SetMaxSerializedStartRequestSizeForTest(1);

        int remoteStarts = 0;
        auto previousObserver = runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvKqpNode::TEvStartKqpTasksRequest::EventType
                && ev->Recipient.NodeId() != ev->Sender.NodeId())
            {
                ++remoteStarts;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER {
            runtime->SetObserverFunc(previousObserver);
        };

        auto runScan = [&] {
            return kikimr.RunCall([&] {
                TStreamExecScanQuerySettings scanSettings;
                scanSettings.ClientTimeout(TDuration::Seconds(30));
                auto it = tableClient.StreamExecuteScanQuery(R"(
                    SELECT * FROM `/Root/TwoShard`
                )", scanSettings).GetValueSync();
                if (!it.IsSuccess()) {
                    return std::pair<EStatus, TString>(it.GetStatus(), it.GetIssues().ToString());
                }
                for (;;) {
                    auto part = it.ReadNext().GetValueSync();
                    if (!part.IsSuccess()) {
                        if (part.EOS()) {
                            return std::pair<EStatus, TString>(EStatus::SUCCESS, TString());
                        }
                        return std::pair<EStatus, TString>(part.GetStatus(), part.GetIssues().ToString());
                    }
                }
            });
        };

        const auto failed = runScan();
        UNIT_ASSERT_VALUES_EQUAL_C(failed.first, EStatus::PRECONDITION_FAILED, failed.second);
        UNIT_ASSERT_C(failed.second.Contains("interconnect size limit"), failed.second);
        UNIT_ASSERT_VALUES_EQUAL(remoteStarts, 0);

        SetMaxSerializedStartRequestSizeForTest(savedLimit);
        remoteStarts = 0;
        const auto succeeded = runScan();
        UNIT_ASSERT_VALUES_EQUAL_C(succeeded.first, EStatus::SUCCESS, succeeded.second);
        UNIT_ASSERT_C(remoteStarts > 0, "successful remote scan sent no start request");
    }
}

} // namespace NKikimr::NKqp
